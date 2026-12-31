// Package proxy sits between a client and Postgres and forwards messages both ways.
package proxy

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/pgwire"
)

// Proxy is a running proxy.
type Proxy struct {
	listener net.Listener
	upstream string
	logf     func(string, ...any)

	mu     sync.Mutex
	open   map[*session]bool
	closed bool
	lastID int
	faults *fault.Injector
	wg     sync.WaitGroup
}

// Start listens on addr and forwards every connection to the Postgres at upstream. A nil logf means no log.
func Start(addr, upstream string, logf func(string, ...any)) (*Proxy, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	p := &Proxy{listener: l, upstream: upstream, logf: logf, open: map[*session]bool{}}
	p.wg.Add(1)
	go p.accept()
	return p, nil
}

func (p *Proxy) Addr() string { return p.listener.Addr().String() }

// Close stops listening, hangs up on everyone and waits until all is quiet.
func (p *Proxy) Close() {
	p.listener.Close()
	p.mu.Lock()
	p.closed = true
	for s := range p.open {
		s.hangUp()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

// Arm starts counting events and applying rules. Arm(nil) goes back to plain forwarding.
func (p *Proxy) Arm(in *fault.Injector) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.faults = in
}

func (p *Proxy) injector() *fault.Injector {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.faults
}

func (p *Proxy) accept() {
	defer p.wg.Done()
	for {
		c, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			c.Close()
			return
		}
		p.lastID++
		s := newSession(p, p.lastID, c)
		p.open[s] = true
		p.wg.Add(1)
		p.mu.Unlock()
		go func() {
			defer p.wg.Done()
			s.run()
			s.hangUp()
			p.mu.Lock()
			delete(p.open, s)
			p.mu.Unlock()
		}()
	}
}

// session is one client connection and the Postgres connection opened for it.
type session struct {
	p          *Proxy
	id         int
	client     net.Conn
	fromClient *pgwire.Reader

	mu     sync.Mutex
	server net.Conn
	done   chan struct{} // closed when the session is over
	over   bool

	left chan struct{} // closed when the client says goodbye or hangs up, not when the proxy does
	cut  atomic.Bool   // set by a reset: nothing more goes to Postgres
}

func newSession(p *Proxy, id int, client net.Conn) *session {
	return &session{p: p, id: id, client: client, fromClient: pgwire.NewReader(client), done: make(chan struct{}), left: make(chan struct{})}
}

func (s *session) log(format string, args ...any) {
	s.p.logf("conn %d  %s", s.id, fmt.Sprintf(format, args...))
}

// hangUp closes both sides. It is safe to call more than once.
func (s *session) hangUp() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.over {
		return
	}
	s.over = true
	close(s.done)
	s.client.Close()
	if s.server != nil {
		s.server.Close()
	}
}

func (s *session) dialUpstream() error {
	c, err := net.Dial("tcp", s.p.upstream)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.over {
		c.Close()
		return net.ErrClosed
	}
	s.server = c
	return nil
}

func (s *session) run() {
	if !s.login() {
		return
	}
	// One goroutine per direction. When either ends, the connection is over for both.
	var wg sync.WaitGroup
	wg.Go(func() { s.clientToServer(); s.hangUp() })
	wg.Go(func() { s.serverToClient(); s.hangUp() })
	wg.Wait()
	s.log("closed")
}

// login handles the untyped first packets. It returns true once a normal session has begun.
func (s *session) login() bool {
	for {
		m, err := s.fromClient.NextStartup()
		if err != nil {
			if err != io.EOF { // connecting and leaving is what health checks do
				s.log("bad first packet: %v", err)
			}
			return false
		}
		switch m.Code {
		case pgwire.SSLRequest, pgwire.GSSENCRequest:
			s.log("-> encryption request, answered N")
			if _, err := s.client.Write([]byte{'N'}); err != nil {
				return false
			}
			continue
		}
		if err := s.dialUpstream(); err != nil {
			s.log("can't reach Postgres: %v", err)
			return false
		}
		if _, err := s.server.Write(m.Raw); err != nil {
			return false
		}
		if m.Code == pgwire.CancelRequest {
			s.log("-> CancelRequest")
			io.Copy(io.Discard, s.server) // Postgres hangs up when it has handled it
			return false
		}
		s.log("-> Startup (protocol %d.%d)", m.Code>>16, m.Code&0xffff)
		return true
	}
}

func (s *session) clientToServer() {
	out := bufio.NewWriter(s.server)
	var commits pgwire.CommitSpotter // watches from the start, because a name given early can be used much later
	saidGoodbye := false
	for {
		m, err := s.fromClient.Next()
		if err != nil {
			// With net.ErrClosed or a malformed message it is the proxy that ends this. Anything else is the client leaving.
			if !saidGoodbye && !errors.Is(err, net.ErrClosed) && !errors.Is(err, pgwire.ErrMalformed) {
				close(s.left)
			}
			return
		}
		if s.cut.Load() {
			s.log("-> %s, not sent because of the reset", describe(clientNames, m))
			continue // keep reading, because the other direction still has to deliver its last reply
		}
		s.log("-> %s", describe(clientNames, m))
		if commits.IsCommit(m) {
			if rule, hit := s.p.injector().Saw(fault.CommitRequest, s.id); hit {
				s.log("** %s on COMMIT %d: not sent, closing", rule.Fault, rule.N)
				return
			}
		}
		ok := forward(out, m, s.fromClient)
		if m.Type == 'X' && !saidGoodbye { // Terminate. Some drivers send it and keep the socket open
			saidGoodbye = true
			close(s.left)
		}
		if !ok && !s.cut.Load() {
			return
		}
	}
}

// stopSending makes sure nothing more reaches Postgres. Closing only the sending half of the connection does that
// at once, even if the other goroutine is in the middle of a write, so no lock is needed and nothing can deadlock.
// What was forwarded before this moment can't be called back.
func (s *session) stopSending() {
	s.cut.Store(true) // first, so a write that fails because of the next line isn't taken for a broken connection
	if c, ok := s.server.(*net.TCPConn); ok {
		c.CloseWrite()
	}
}

func (s *session) serverToClient() {
	in, out := pgwire.NewReader(s.server), bufio.NewWriter(s.client)
	var statements pgwire.StatementSpotter
	reset := false
	for {
		m, err := in.Next()
		if err != nil {
			out.Flush()
			return
		}
		s.log("<- %s", describe(serverNames, m))

		if m.Type == 'C' && pgwire.CommandTag(m) == "COMMIT" {
			faults := s.p.injector()
			if rule, hit := faults.Saw(fault.CommitReply, s.id); hit {
				out.Flush() // what came before the COMMIT reply is not part of the fault
				if rule.Fault == fault.LostCommitReply {
					s.log("** %s on COMMIT %d: reply dropped, closing", rule.Fault, rule.N)
					return
				}
				s.log("** %s on COMMIT %d: holding the reply for %d ms", rule.Fault, rule.N, rule.HoldMS)
				select {
				case <-time.After(time.Duration(rule.HoldMS) * time.Millisecond):
				case <-s.left:
				case <-s.done:
				}
				// When the client leaves, left is closed before done. So this is right whichever one ended the wait.
				select {
				case <-s.left:
					s.log("** the client gave up before the reply was sent")
					faults.ClientGaveUp(rule)
					return
				default:
				}
			}
		}
		if statements.IsStatement(m) {
			if rule, hit := s.p.injector().Saw(fault.Statement, s.id); hit {
				s.log("** %s after statement %d: closing once it is answered", rule.Fault, rule.N)
				reset = true
			}
		}

		// ReadyForQuery ends the answer. Only then is the statement truly done, also outside a transaction.
		// It also tells the client to go on, so sending has to stop before it is passed on.
		if reset && m.Type == 'Z' {
			s.stopSending()
			out.Write(m.Raw)
			out.Flush()
			return
		}
		if !forward(out, m, in) {
			return
		}
	}
}

// forward passes a message on. If more has already arrived, it waits to send them together.
func forward(out *bufio.Writer, m pgwire.Message, in *pgwire.Reader) bool {
	if _, err := out.Write(m.Raw); err != nil {
		return false
	}
	return in.Buffered() > 0 || out.Flush() == nil
}
