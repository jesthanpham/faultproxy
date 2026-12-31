package proxy

import (
	"bytes"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/pgwire"
)

func recorded(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("../pgwire/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// fakePostgres accepts connections and hands each one to serve.
func fakePostgres(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return l.Addr().String()
}

func startProxy(t *testing.T, upstream string) *Proxy {
	t.Helper()
	p, err := Start("127.0.0.1:0", upstream, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func dial(t *testing.T, p *Proxy) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", p.Addr())
	if err != nil {
		t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { c.Close() })
	return c
}

func TestARecordedPsqlSessionPassesThroughUnchanged(t *testing.T) {
	const tlsRequest = 8
	client, server := recorded(t, "psql.client"), recorded(t, "psql.server")
	got := make(chan []byte, 1)
	addr := fakePostgres(t, func(c net.Conn) {
		buf := make([]byte, len(client)-tlsRequest)
		io.ReadFull(c, buf)
		got <- buf
		c.Write(server[1:])
		c.Close()
	})
	c := dial(t, startProxy(t, addr))
	c.Write(client)
	back, _ := io.ReadAll(c)
	// The proxy answers the TLS request itself with N. Everything after it must match byte for byte.
	if !bytes.Equal(<-got, client[tlsRequest:]) {
		t.Error("Postgres received different bytes than psql sent")
	}
	if !bytes.Equal(back, server) {
		t.Errorf("psql received %d bytes, want the %d recorded ones", len(back), len(server))
	}
}

func TestBothEncryptionRequestsAreRefusedWithN(t *testing.T) {
	c := dial(t, startProxy(t, "127.0.0.1:1"))
	for _, req := range [][]byte{{0, 0, 0, 8, 4, 210, 22, 48}, {0, 0, 0, 8, 4, 210, 22, 47}} { // GSSENC, then SSL
		c.Write(req)
		b := make([]byte, 1)
		if _, err := io.ReadFull(c, b); err != nil || b[0] != 'N' {
			t.Fatalf("got %q, %v", b, err)
		}
	}
}

func TestCancelRequestReachesPostgres(t *testing.T) {
	req := []byte{0, 0, 0, 16, 4, 210, 22, 46, 0, 0, 0, 1, 0, 0, 0, 2}
	got := make(chan []byte, 1)
	addr := fakePostgres(t, func(c net.Conn) {
		b := make([]byte, len(req))
		io.ReadFull(c, b)
		got <- b
		c.Close()
	})
	dial(t, startProxy(t, addr)).Write(req)
	select {
	case b := <-got:
		if !bytes.Equal(b, req) {
			t.Fatalf("got % x", b)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("never arrived")
	}
}

func TestClientHangingUpClosesTheUpstreamConnection(t *testing.T) {
	closed := make(chan bool, 1)
	addr := fakePostgres(t, func(c net.Conn) {
		io.ReadAll(c)
		closed <- true
	})
	c := dial(t, startProxy(t, addr))
	psql := recorded(t, "psql.client")
	c.Write(psql[:8+int(psql[11])]) // the TLS request and the whole startup packet, whose length ends at byte 11
	io.ReadFull(c, make([]byte, 1))
	c.Close()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Postgres still thinks the client is there")
	}
}

// message builds a server message. Bodies here are short, so one length byte is enough.
func message(kind byte, body string) string {
	return string([]byte{kind, 0, 0, 0, byte(len(body) + 4)}) + body
}

var plainStartup = []byte{0, 0, 0, 8, 0, 3, 0, 0}

func TestLostCommitReplyNeverReachesTheClient(t *testing.T) {
	begin, insert := message('C', "BEGIN\x00")+message('Z', "T"), message('C', "INSERT 0 1\x00")+message('Z', "T")
	commit := message('C', "COMMIT\x00") + message('Z', "I")
	addr := fakePostgres(t, func(c net.Conn) {
		io.ReadFull(c, make([]byte, len(plainStartup)))
		c.Write([]byte(begin + commit + begin + insert + commit + begin))
		io.ReadAll(c)
	})
	p := startProxy(t, addr)
	in := fault.New([]fault.Rule{{Fault: fault.LostCommitReply, N: 2}})
	p.Arm(in)
	c := dial(t, p)
	c.Write(plainStartup)
	got, _ := io.ReadAll(c)
	if want := begin + commit + begin + insert; string(got) != want {
		t.Errorf("client got %q\nwant %q", got, want)
	}
	if len(in.Fired()) != 1 {
		t.Error("the rule should be recorded as fired")
	}
}

// serveScript is a fake Postgres that sends one canned reply per client message group (ended by Sync or Query)
// and reports every byte it received.
func serveScript(t *testing.T, replies ...string) (string, chan string) {
	got := make(chan string, 1)
	return fakePostgres(t, func(c net.Conn) {
		io.ReadFull(c, make([]byte, len(plainStartup)))
		var all []byte
		r := pgwire.NewReader(c)
		for {
			m, err := r.Next()
			if err != nil {
				got <- string(all)
				c.Close()
				return
			}
			all = append(all, m.Raw...)
			if (m.Type == 'S' || m.Type == 'Q') && len(replies) > 0 {
				c.Write([]byte(replies[0]))
				replies = replies[1:]
			}
		}
	}), got
}

func TestLostCommitRequestNeverReachesPostgres(t *testing.T) {
	addr, got := serveScript(t, message('C', "INSERT 0 1\x00")+message('Z', "T"))
	p := startProxy(t, addr)
	p.Arm(fault.New([]fault.Rule{{Fault: fault.LostCommitRequest, N: 1}}))
	c := dial(t, p)
	insert := message('Q', "INSERT\x00")
	c.Write([]byte(string(plainStartup) + insert))
	io.ReadFull(c, make([]byte, 22))
	c.Write([]byte(message('Q', "COMMIT\x00")))
	if rest, _ := io.ReadAll(c); len(rest) > 0 {
		t.Errorf("client got %q after its COMMIT", rest)
	}
	if g := <-got; g != insert {
		t.Errorf("Postgres got %q, want only the insert", g)
	}
}

func TestResetComesAfterTheNthStatementIsAnswered(t *testing.T) {
	one := message('C', "BEGIN\x00") + message('Z', "T") + message('C', "INSERT 0 1\x00") + message('Z', "T")
	two := message('C', "UPDATE 1\x00") + message('Z', "T")
	addr, _ := serveScript(t, one, two, two)
	p := startProxy(t, addr)
	p.Arm(fault.New([]fault.Rule{{Fault: fault.ResetMidTransaction, N: 2}}))
	c := dial(t, p)
	c.Write([]byte(string(plainStartup) + message('Q', "a\x00") + message('Q', "b\x00") + message('Q', "c\x00")))
	if got, _ := io.ReadAll(c); string(got) != one+two {
		t.Errorf("client got %q, want everything up to statement 2", got)
	}
}

func TestLateReplyArrivesLate(t *testing.T) {
	commit := message('C', "COMMIT\x00") + message('Z', "I")
	addr, _ := serveScript(t, commit)
	p := startProxy(t, addr)
	in := fault.New([]fault.Rule{{Fault: fault.LateReply, N: 1, HoldMS: 300}})
	p.Arm(in)
	c := dial(t, p)
	start := time.Now()
	c.Write([]byte(string(plainStartup) + message('Q', "COMMIT\x00")))
	got := make([]byte, len(commit))
	if _, err := io.ReadFull(c, got); err != nil || string(got) != commit {
		t.Fatalf("got %q, %v", got, err)
	}
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Errorf("arrived after %v", d)
	}
	if in.Fired()[0].GaveUp {
		t.Error("this client waited")
	}
}

func TestLateReplyNotesAClientThatGaveUp(t *testing.T) {
	addr, _ := serveScript(t, message('C', "COMMIT\x00")+message('Z', "I"))
	p := startProxy(t, addr)
	in := fault.New([]fault.Rule{{Fault: fault.LateReply, N: 1, HoldMS: 60_000}})
	p.Arm(in)
	c := dial(t, p)
	c.Write([]byte(string(plainStartup) + message('Q', "COMMIT\x00")))
	for start := time.Now(); len(in.Fired()) == 0 && time.Since(start) < 5*time.Second; {
		time.Sleep(time.Millisecond)
	}
	c.Close()
	for start := time.Now(); time.Since(start) < 5*time.Second; time.Sleep(time.Millisecond) {
		if in.Fired()[0].GaveUp {
			return
		}
	}
	t.Error("the client hung up during the hold and nobody noticed")
}
