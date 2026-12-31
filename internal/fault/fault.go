// Package fault decides when to break a connection. It counts events and compares them with a list of rules.
// It knows nothing about networks: the proxy reports what it saw and does what the matching rule says.
package fault

import "sync"

// Kind is one of the ways to break a connection.
type Kind string

const (
	// LostCommitReply lets the COMMIT happen, drops the reply and closes the connection.
	LostCommitReply Kind = "lost_commit_reply"
	// LostCommitRequest closes the connection before the COMMIT reaches Postgres.
	LostCommitRequest Kind = "lost_commit_request"
	// ResetMidTransaction closes the connection after the Nth statement was done and answered.
	// It is an ordinary close, not a forced TCP reset.
	ResetMidTransaction Kind = "reset_mid_transaction"
	// LateReply holds the COMMIT reply for a while, then sends it.
	LateReply Kind = "late_reply"
)

// Kinds lists all four.
var Kinds = []Kind{LostCommitReply, LostCommitRequest, ResetMidTransaction, LateReply}

// Event is something the proxy can see happen and count.
type Event string

const (
	// CommitReply is Postgres answering CommandComplete with the tag COMMIT: the commit really happened.
	CommitReply Event = "commit_reply"
	// CommitRequest is a client asking Postgres to run a COMMIT.
	CommitRequest Event = "commit_request"
	// Statement is Postgres finishing a statement inside a transaction.
	Statement Event = "statement"
)

// each fault is triggered by its own kind of event
var trigger = map[Kind]Event{
	LostCommitReply:     CommitReply,
	LostCommitRequest:   CommitRequest,
	ResetMidTransaction: Statement,
	LateReply:           CommitReply,
}

// Rule says: when event number N happens, do Fault. It fires once.
type Rule struct {
	Fault Kind `json:"fault"`
	N     int  `json:"n"`
	// Conn limits counting to one connection, numbered in the order they reached the proxy.
	// Zero counts across all connections, which is what an app with a connection pool needs.
	Conn int `json:"conn,omitempty"`
	// HoldMS is how long LateReply holds the reply, in milliseconds.
	HoldMS int `json:"hold_ms,omitempty"`
}

// Fired records a rule that went off, and on which connection.
type Fired struct {
	Rule Rule `json:"rule"`
	Conn int  `json:"conn"`
	// GaveUp is set for LateReply when the client said goodbye or hung up before the reply was sent.
	GaveUp bool `json:"gave_up,omitempty"`
}

// Injector counts events for one run.
type Injector struct {
	mu    sync.Mutex
	rules []Rule
	seen  []int // how many matching events each rule has seen
	fired []Fired
}

func New(rules []Rule) *Injector {
	return &Injector{rules: rules, seen: make([]int, len(rules))}
}

// Saw counts one event and returns the rule it sets off, if any. A nil Injector never fires.
func (in *Injector) Saw(e Event, conn int) (Rule, bool) {
	if in == nil {
		return Rule{}, false
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	var hit Rule
	found := false
	for i, r := range in.rules {
		if trigger[r.Fault] != e || (r.Conn != 0 && r.Conn != conn) {
			continue
		}
		in.seen[i]++
		if in.seen[i] == r.N && !found {
			hit, found = r, true
			in.fired = append(in.fired, Fired{Rule: r, Conn: conn})
		}
	}
	return hit, found
}

// ClientGaveUp notes that the client hung up while this rule was holding its reply.
func (in *Injector) ClientGaveUp(r Rule) {
	in.mu.Lock()
	defer in.mu.Unlock()
	for i := range in.fired {
		if in.fired[i].Rule == r {
			in.fired[i].GaveUp = true
		}
	}
}

// Fired lists the rules that went off, in order.
func (in *Injector) Fired() []Fired {
	if in == nil {
		return nil
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]Fired(nil), in.fired...)
}
