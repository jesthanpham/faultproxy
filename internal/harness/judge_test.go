package harness

import (
	"strings"
	"testing"

	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
)

// A server that never says yes stores nothing, so no money is lost or doubled. The run must still fail.
func TestADeadLedgerFailsTheRun(t *testing.T) {
	for name, status := range map[string]int{"always 503": 503, "always 400": 400} {
		t.Run(name, func(t *testing.T) {
			url, _ := answers(t, status)
			r := Judge(sendOne(t, url, false), checker.Snapshot{})
			if r.OK || r.Unconfirmed != 1 || !strings.Contains(strings.Join(r.Problems, "; "), "t01: never got a clear yes") {
				t.Errorf("%+v", r)
			}
		})
	}
}

func TestAConfirmedTransferPasses(t *testing.T) {
	url, _ := answers(t, 503, 201)
	stored := []checker.Entry{{Ref: "t01", Account: "a", Amount: -5}, {Ref: "t01", Account: "b", Amount: 5}}
	if r := Judge(sendOne(t, url, false), checker.Snapshot{Entries: stored}); !r.OK {
		t.Errorf("%+v", r)
	}
}

func TestABrokenLedgerRunFailsWhenAPaymentRunsOutOfTries(t *testing.T) {
	db := labDB(t)
	var rules []fault.Rule
	for n := 1; n <= 6; n++ { // the client gives up after 6 tries
		rules = append(rules, fault.Rule{Fault: fault.LostCommitRequest, N: n})
	}
	plan := fault.Plan{Seed: 1, Target: "broken", Bug: "none", Transfers: 2, Clients: 1, Rules: rules}
	r, err := RunBroken(plan, db, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if r.Report.OK || r.Report.Unconfirmed != 1 || r.Report.Told != 1 {
		t.Errorf("%+v", r.Report)
	}
}
