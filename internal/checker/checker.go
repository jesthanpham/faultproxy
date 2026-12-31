// Package checker compares what the client was told with what Postgres really has.
package checker

import (
	"fmt"
	"sort"
)

// Transfer is one payment a client wants to make. Ref is the client's own name for it.
type Transfer struct {
	Ref    string `json:"ref"`
	From   string `json:"from"`
	To     string `json:"to"`
	Amount int64  `json:"amount"`
}

// Answer is what the client heard back from one attempt.
type Answer string

const (
	Succeeded Answer = "succeeded"
	Rejected  Answer = "rejected"  // a clear no, such as not enough money
	NoAnswer  Answer = "no_answer" // an error that leaves the outcome open
)

// Entry is one side of a stored transfer: money leaving (negative) or reaching (positive) an account.
type Entry struct {
	Ref     string
	Account string
	Amount  int64
}

// Snapshot is what Postgres has after a run, read directly and not through the proxy.
type Snapshot struct {
	Entries          []Entry
	WantTotal, Total int64
	// Opening and Balances are for ledgers that keep a balance next to the entries. Leave them empty otherwise.
	Opening, Balances map[string]int64
}

// Report is the verdict on one run.
type Report struct {
	OK         bool `json:"ok"`
	Tried      int  `json:"tried"`      // transfers, not attempts
	Attempts   int  `json:"attempts"`   // more than Tried when there were retries
	Told       int  `json:"told"`       // transfers the client was told succeeded
	Unanswered int  `json:"unanswered"` // transfers that never got a clear answer
	Stored     int  `json:"stored"`     // transfers found in Postgres at least once
	Lost       int  `json:"lost"`
	Duplicated int  `json:"duplicated"`
	Half       int  `json:"half"`
	// Unconfirmed is filled in by the harness: transfers that never got a clear yes, refused ones included.
	Unconfirmed int      `json:"unconfirmed"`
	Problems    []string `json:"problems"`
}

// Check compares the client's journal with the database.
func Check(j Journal, s Snapshot) Report {
	r := Report{Attempts: len(j.Attempts), Problems: []string{}}
	problem := func(format string, args ...any) { r.Problems = append(r.Problems, fmt.Sprintf(format, args...)) }

	type tally struct{ out, in, wrong int }
	found := map[string]*tally{}
	transfers, answers, order := j.byTransfer()
	for _, e := range s.Entries {
		t := found[e.Ref]
		if t == nil {
			t = &tally{}
			found[e.Ref] = t
		}
		want := transfers[e.Ref]
		switch {
		case e.Account == want.From && e.Amount == -want.Amount:
			t.out++
		case e.Account == want.To && e.Amount == want.Amount:
			t.in++
		default:
			t.wrong++
		}
	}

	for _, ref := range order {
		r.Tried++
		t := found[ref]
		if t == nil {
			t = &tally{}
		}
		delete(found, ref)
		told := answers[ref]
		switch told {
		case Succeeded:
			r.Told++
		case NoAnswer:
			r.Unanswered++
		}
		copies := max(t.out, t.in)
		if copies > 0 {
			r.Stored++
		}
		if t.wrong > 0 {
			problem("%s: stored with the wrong account or amount", ref)
		}
		if told == Succeeded && copies == 0 {
			r.Lost++
			problem("%s: the client was told it succeeded, but it is missing", ref)
		}
		if told == Rejected && copies > 0 {
			problem("%s: the client was refused, but it is stored", ref)
		}
		if copies > 1 {
			r.Duplicated++
			problem("%s: stored %d times", ref, copies)
		}
		if t.out != t.in {
			r.Half++
			problem("%s: half stored, money left %d times and arrived %d times", ref, t.out, t.in)
		}
	}

	for _, ref := range sortedKeys(found) {
		problem("%s: stored, but nobody asked for it", ref)
	}
	if s.Total != s.WantTotal {
		problem("total money changed from %d to %d", s.WantTotal, s.Total)
	}
	expected := map[string]int64{}
	for account, amount := range s.Opening {
		expected[account] = amount
	}
	for _, e := range s.Entries {
		expected[e.Account] += e.Amount
	}
	for _, account := range sortedKeys(s.Balances) {
		if s.Balances[account] != expected[account] {
			problem("account %s: balance is %d, but its entries add up to %d", account, s.Balances[account], expected[account])
		}
	}
	r.OK = len(r.Problems) == 0
	return r
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
