package fault

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestRuleFiresOnTheNthEventAndOnlyOnce(t *testing.T) {
	in := New([]Rule{{Fault: LostCommitReply, N: 3}})
	for i := 1; i <= 6; i++ {
		_, hit := in.Saw(CommitReply, 1)
		if hit != (i == 3) {
			t.Errorf("commit %d: hit=%v", i, hit)
		}
	}
	if f := in.Fired(); len(f) != 1 || f[0].Rule.N != 3 {
		t.Errorf("fired %+v", f)
	}
}

func TestCommitsAreCountedAcrossConnections(t *testing.T) {
	in := New([]Rule{{Fault: LostCommitReply, N: 3}})
	in.Saw(CommitReply, 1)
	in.Saw(CommitReply, 2)
	if _, hit := in.Saw(CommitReply, 3); !hit {
		t.Error("the third commit overall should be hit, whatever connection it is on")
	}
}

func TestRuleTiedToAConnectionIgnoresTheOthers(t *testing.T) {
	in := New([]Rule{{Fault: LostCommitReply, N: 2, Conn: 7}})
	in.Saw(CommitReply, 1)
	in.Saw(CommitReply, 7)
	if _, hit := in.Saw(CommitReply, 1); hit {
		t.Error("wrong connection")
	}
	if _, hit := in.Saw(CommitReply, 7); !hit {
		t.Error("second commit on connection 7 should be hit")
	}
}

func TestNoInjectorMeansNoFaults(t *testing.T) {
	var in *Injector
	if _, hit := in.Saw(CommitReply, 1); hit {
		t.Error("nil must be harmless")
	}
}

func TestEachFaultWaitsForItsOwnEvent(t *testing.T) {
	for kind, event := range map[Kind]Event{LostCommitReply: CommitReply, LateReply: CommitReply, LostCommitRequest: CommitRequest, ResetMidTransaction: Statement} {
		for _, e := range []Event{CommitReply, CommitRequest, Statement} {
			if _, hit := New([]Rule{{Fault: kind, N: 1}}).Saw(e, 1); hit != (e == event) {
				t.Errorf("%s on %s: hit=%v", kind, e, hit)
			}
		}
	}
}

func TestSameSeedSamePlan(t *testing.T) {
	size := Size{Rules: 3, Commits: 10, Statements: 30, HoldMS: 1500}
	different := false
	for seed := uint64(1); seed <= 200; seed++ {
		a, b := Generate(seed, Kinds, size), Generate(seed, Kinds, size)
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("seed %d gave two different plans", seed)
		}
		different = different || !reflect.DeepEqual(a, Generate(seed+1, Kinds, size))
		taken := map[string]bool{}
		for _, r := range a {
			limit := size.Commits
			if r.Fault == ResetMidTransaction {
				limit = size.Statements
			}
			if r.N < 1 || r.N > limit {
				t.Fatalf("seed %d: %+v is out of range", seed, r)
			}
			if (r.HoldMS > 0) != (r.Fault == LateReply) {
				t.Fatalf("seed %d: only late replies are held: %+v", seed, r)
			}
			slot := fmt.Sprint(trigger[r.Fault], r.N)
			if taken[slot] {
				t.Fatalf("seed %d: two rules on the same event: %+v", seed, a)
			}
			taken[slot] = true
		}
	}
	if !different {
		t.Fatal("every seed gave the same plan")
	}
}

func TestPlanSurvivesTheTripToDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plan.json")
	p := Plan{Seed: 7, Target: "broken", Bug: "no-key", Transfers: 5, Clients: 1, Rules: []Rule{{Fault: LateReply, N: 2, HoldMS: 1500}}}
	if err := p.Save(path); err != nil {
		t.Fatal(err)
	}
	back, err := LoadPlan(path)
	if err != nil || !reflect.DeepEqual(back, p) {
		t.Fatalf("got %+v, %v", back, err)
	}
}

func TestLoadRefusesABadPlan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plan.json")
	for _, body := range []string{`{"rules":[{"fault":"typo","n":1}]}`, `{"rules":[{"fault":"late_reply","n":0}]}`, `nope`} {
		os.WriteFile(path, []byte(body), 0o644)
		if _, err := LoadPlan(path); err == nil {
			t.Errorf("%s was accepted", body)
		}
	}
}
