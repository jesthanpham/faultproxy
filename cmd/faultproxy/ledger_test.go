package main

import (
	"strings"
	"testing"

	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/harness"
)

var (
	pass   = checker.Report{OK: true, Tried: 1, Told: 1}
	paid2x = checker.Report{Tried: 1, Told: 1, Duplicated: 1}
	lost   = checker.Report{Tried: 1, Told: 1, Lost: 1}
	half   = checker.Report{Tried: 1, Told: 1, Half: 1}
	silent = checker.Report{Tried: 1, Unconfirmed: 1}
)

// runBatch runs two seeds with one replay. The replay gets its own report, all other runs get first.
func runBatch(bug string, first, replay checker.Report) (bool, error) {
	b := batch{runs: 2, first: 7, replays: 1, transfers: 1, clients: 1, rules: 1, bug: bug, out: "out"}
	s := summary{Happened: map[fault.Kind]int{}}
	return b.run(&s, func(p fault.Plan, folder string) (harness.Result, error) {
		if strings.HasSuffix(folder, "-replay") {
			return harness.Result{Plan: p, Report: replay}, nil
		}
		return harness.Result{Plan: p, Report: first}, nil
	})
}

func TestBatch(t *testing.T) {
	differs := pass
	differs.Attempts = 2
	for _, c := range []struct {
		name, bug     string
		first, replay checker.Report
		wantErr       string // empty means the command must succeed
		wantKeep      bool
	}{
		{"all good", "", pass, pass, "", false},
		{"a run fails", "", paid2x, pass, "failed seed 7, saved in out/seed-7", true},
		{"a replay ends differently", "", pass, differs, "replay of seed 7 ended differently, saved in out/seed-7-replay", false},
		{"a replay fails its check", "", pass, paid2x, "failed the replay of seed 7, saved in out/seed-7-replay", true},
		{"sabotage is caught", "sabotage", paid2x, paid2x, "", false},
		{"sabotage replay differs", "sabotage", paid2x, pass, "replay of seed 7 ended differently", false},
		{"sabotage is not caught", "sabotage", pass, pass, "prove nothing", false},
		{"a dead ledger is not a caught sabotage", "sabotage", silent, silent, "never got a clear yes", true},
		{"a lost payment is not a caught sabotage", "sabotage", lost, lost, "seed 7: failed for another reason", true},
		{"a half stored payment is not either", "sabotage", half, half, "seed 7: failed for another reason", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			keep, err := runBatch(c.bug, c.first, c.replay)
			if c.wantErr == "" && err != nil || c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Errorf("got error %v, want %q", err, c.wantErr)
			}
			if keep != c.wantKeep {
				t.Errorf("keep=%v", keep)
			}
		})
	}
}

func TestAMatrixBoxOnlyCountsMoneyProblemsAsCaught(t *testing.T) {
	for name, c := range map[string]struct {
		report  checker.Report
		caught  bool
		wantErr bool
	}{"pass": {pass, false, false}, "paid twice": {paid2x, true, false}, "no answer": {silent, false, true}} {
		caught, err := caughtBug(harness.Result{Report: c.report}, "dir")
		if caught != c.caught || (err != nil) != c.wantErr {
			t.Errorf("%s: caught=%v err=%v", name, caught, err)
		}
	}
}
