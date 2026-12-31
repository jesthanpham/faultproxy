package harness

import (
	"context"
	"net/url"
	"path/filepath"
	"time"

	"github.com/jesthanpham/faultproxy/internal/brokenledger"
	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/proxy"
)

const (
	brokenTimeout = 750 * time.Millisecond
	brokenHoldMS  = 1500
)

// BrokenPlan makes a plan for the broken ledger. The faults are chosen from kinds.
func BrokenPlan(seed uint64, bug string, kinds []fault.Kind, transfers, rules int) fault.Plan {
	return fault.Plan{
		Seed: seed, Target: "broken", Bug: bug, Transfers: transfers, Clients: 1,
		// A payment here is at least 2 statements, so every reset lands inside the run.
		Rules: fault.Generate(seed, kinds, fault.Size{Rules: rules, Commits: transfers, Statements: 2 * transfers, HoldMS: brokenHoldMS}),
	}
}

// RunBroken runs a plan against the broken ledger on the Postgres at direct, and saves everything in dir.
func RunBroken(plan fault.Plan, direct, dir string, logf func(string, ...any)) (Result, error) {
	res := Result{Plan: plan}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	bugs, err := brokenledger.ParseBugs(plan.Bug)
	if err != nil {
		return res, err
	}
	if err := brokenledger.Reset(ctx, direct, brokenledger.Accounts); err != nil {
		return res, err
	}
	upstream, err := url.Parse(direct)
	if err != nil {
		return res, err
	}
	p, err := proxy.Start("127.0.0.1:0", upstream.Host, logf)
	if err != nil {
		return res, err
	}
	defer p.Close()
	through, err := withHost(direct, p.Addr())
	if err != nil {
		return res, err
	}
	journal, err := prepare(dir, plan)
	if err != nil {
		return res, err
	}

	faults := fault.New(plan.Rules)
	p.Arm(faults)
	ledger := &brokenledger.Ledger{URL: through, Bugs: bugs, Timeout: brokenTimeout}
	brokenledger.Send(ledger, brokenledger.Transfers(plan.Seed, plan.Transfers), journal)
	ledger.Close()
	p.Close()
	res.Fired = faults.Fired()
	if err := journal.Close(); err != nil {
		return res, err
	}

	wrote, err := checker.Load(filepath.Join(dir, journalFile))
	if err != nil {
		return res, err
	}
	snapshot, err := brokenledger.Snapshot(ctx, direct, len(brokenledger.Accounts))
	if err != nil {
		return res, err
	}
	res.Journal = wrote
	res.Report = Judge(wrote, snapshot)
	return res, res.save(dir)
}
