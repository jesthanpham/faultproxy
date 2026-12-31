package fault

import "testing"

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
