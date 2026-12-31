package harness

import (
	"net"
	"net/url"
	"os"
	"os/exec"
	"testing"

	"github.com/jesthanpham/faultproxy/internal/fault"
)

// These tests need the Postgres from compose.yml: docker compose up -d --wait
// Without it they are skipped, unless REQUIRE_DB is set. Then a missing Postgres is a failure.
func labDB(t *testing.T) string {
	t.Helper()
	address := os.Getenv("LAB_DB")
	if address == "" {
		address = "postgres://lab@127.0.0.1:5544/lab"
	}
	u, _ := url.Parse(address)
	c, err := net.Dial("tcp", u.Host)
	if err != nil {
		missing := "no Postgres at " + u.Host + ", start it with: docker compose up -d --wait"
		if os.Getenv("REQUIRE_DB") != "" {
			t.Fatal(missing)
		}
		t.Skip(missing)
	}
	c.Close()
	return address
}

func TestEachFaultIsCaughtByTheBugMeantForItAndNotWithoutIt(t *testing.T) {
	db := labDB(t)
	for _, c := range []struct {
		rule fault.Rule
		bug  string
	}{
		{fault.Rule{Fault: fault.LostCommitReply, N: 2}, "no-key"},
		{fault.Rule{Fault: fault.LateReply, N: 2, HoldMS: brokenHoldMS}, "no-key"},
		{fault.Rule{Fault: fault.LostCommitRequest, N: 2}, "ignore-commit-error"},
		{fault.Rule{Fault: fault.ResetMidTransaction, N: 2}, "no-tx"},
	} {
		t.Run(string(c.rule.Fault), func(t *testing.T) {
			for _, bug := range []string{"none", c.bug} {
				plan := fault.Plan{Seed: 1, Target: "broken", Bug: bug, Transfers: 3, Clients: 1, Rules: []fault.Rule{c.rule}}
				r, err := RunBroken(plan, db, t.TempDir(), nil)
				if err != nil {
					t.Fatal(err)
				}
				if len(r.Fired) != 1 {
					t.Fatalf("bug %s: the fault never happened", bug)
				}
				if r.Report.OK != (bug == "none") {
					t.Errorf("bug %s: ok=%v %v", bug, r.Report.OK, r.Report.Problems)
				}
			}
		})
	}
}

func TestReplayOfASavedPlanEndsTheSame(t *testing.T) {
	db, dir := labDB(t), t.TempDir()
	first, err := RunBroken(BrokenPlan(3, "no-key", fault.Kinds, 6, 2), db, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := fault.LoadPlan(dir + "/plan.json")
	if err != nil {
		t.Fatal(err)
	}
	second, err := RunBroken(plan, db, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !Same(first, second) {
		t.Errorf("first  %+v\nsecond %+v", first, second)
	}
}

// Runs this test program again with a dead address, to see that REQUIRE_DB turns the skip into a failure.
func TestRequireDBTurnsTheSkipIntoAFailure(t *testing.T) {
	for _, c := range []struct {
		require string
		wantOK  bool
	}{{"", true}, {"1", false}} {
		cmd := exec.Command(os.Args[0], "-test.run=TestReplayOfASavedPlanEndsTheSame")
		cmd.Env = append(os.Environ(), "LAB_DB=postgres://lab@127.0.0.1:1/lab", "REQUIRE_DB="+c.require)
		out, err := cmd.CombinedOutput()
		if (err == nil) != c.wantOK {
			t.Errorf("REQUIRE_DB=%q: %v\n%s", c.require, err, out)
		}
	}
}
