package checker

import (
	"path/filepath"
	"strings"
	"testing"
)

var pay = Transfer{Ref: "t1", From: "a", To: "b", Amount: 5}

func stored(copies int) []Entry {
	var e []Entry
	for range copies {
		e = append(e, Entry{"t1", "a", -5}, Entry{"t1", "b", 5})
	}
	return e
}

func TestCheck(t *testing.T) {
	half := []Entry{{"t1", "a", -5}}
	for _, c := range []struct {
		name    string
		answers []Answer
		entries []Entry
		total   int64
		problem string // empty means the run must pass
	}{
		{"told yes, stored once", []Answer{Succeeded}, stored(1), 100, ""},
		{"told yes, missing", []Answer{Succeeded}, nil, 100, "missing"},
		{"told yes, stored twice", []Answer{NoAnswer, Succeeded}, stored(2), 100, "2 times"},
		{"no answer, not stored", []Answer{NoAnswer}, nil, 100, ""},
		{"no answer, stored once", []Answer{NoAnswer}, stored(1), 100, ""},
		{"no answer, stored twice", []Answer{NoAnswer, NoAnswer}, stored(2), 100, "2 times"},
		{"half stored", []Answer{NoAnswer}, half, 95, "half stored"},
		{"refused but stored", []Answer{Rejected}, stored(1), 100, "refused"},
		{"refused after an unclear try", []Answer{NoAnswer, Rejected}, stored(1), 100, ""},
		{"money appeared", []Answer{Succeeded}, stored(1), 101, "total"},
		{"nobody asked for it", nil, stored(1), 100, "nobody"},
		{"wrong amount", []Answer{Succeeded}, []Entry{{"t1", "a", -6}, {"t1", "b", 6}}, 100, "wrong"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var j Journal
			for _, a := range c.answers {
				j.Attempts = append(j.Attempts, Attempt{Transfer: pay, Answer: a})
			}
			r := Check(j, Snapshot{Entries: c.entries, WantTotal: 100, Total: c.total})
			got := strings.Join(r.Problems, "; ")
			if r.OK != (c.problem == "") || !strings.Contains(got, c.problem) {
				t.Errorf("ok=%v problems=%q, want %q", r.OK, got, c.problem)
			}
		})
	}
}

func TestBalanceMustMatchTheEntries(t *testing.T) {
	j := Journal{Attempts: []Attempt{{Transfer: pay, Answer: Succeeded}}}
	s := Snapshot{Entries: stored(1), WantTotal: 100, Total: 100,
		Opening: map[string]int64{"a": 50, "b": 50}, Balances: map[string]int64{"a": 50, "b": 50}}
	if r := Check(j, s); r.OK {
		t.Error("the balances never moved")
	}
}

func TestCountsLostAndDuplicated(t *testing.T) {
	j := Journal{Attempts: []Attempt{{Transfer: pay, Answer: Succeeded}, {Transfer: Transfer{"t2", "a", "b", 7}, Answer: Succeeded}}}
	r := Check(j, Snapshot{Entries: stored(3)})
	if r.Tried != 2 || r.Lost != 1 || r.Duplicated != 1 {
		t.Errorf("%+v", r)
	}
}

func TestJournalSurvivesTheTripToDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.jsonl")
	w, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w.Try(pay, 1)
	w.Answer(pay, 1, NoAnswer, "connection reset")
	w.Try(pay, 2) // the client died here, so there is no answer line
	w.Close()
	j, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(j.Attempts) != 2 || j.Attempts[0].Detail != "connection reset" || j.Attempts[1].Answer != NoAnswer {
		t.Errorf("%+v", j.Attempts)
	}
}
