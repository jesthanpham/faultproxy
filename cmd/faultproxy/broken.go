package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jesthanpham/faultproxy/internal/brokenledger"
	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/harness"
)

const labDB = "postgres://lab@127.0.0.1:5544/lab"

func kindsFlag(value string) ([]fault.Kind, error) {
	if value == "all" {
		return fault.Kinds, nil
	}
	if !slices.Contains(fault.Kinds, fault.Kind(value)) {
		return nil, fmt.Errorf("unknown fault %q, want all or one of %v", value, fault.Kinds)
	}
	return []fault.Kind{fault.Kind(value)}, nil
}

// runCommand does one seeded run against the broken ledger.
func runCommand(args []string) error {
	f := flag.NewFlagSet("run", flag.ExitOnError)
	seed := f.Uint64("seed", 1, "the number the whole run is made from")
	bug := f.String("bug", "none", fmt.Sprintf("none or any of %v, comma-separated", brokenledger.BugNames))
	kind := f.String("fault", "all", fmt.Sprintf("all or one of %v", fault.Kinds))
	transfers := f.Int("transfers", 6, "payments to make")
	rules := f.Int("rules", 1, "faults per run")
	db := f.String("db", labDB, "Postgres itself, not the proxy")
	out := f.String("out", "", "folder for the saved run (default runs/broken-<bug>-<seed>)")
	verbose := f.Bool("v", false, "log every message")
	f.Parse(args)
	kinds, err := kindsFlag(*kind)
	if err != nil {
		return err
	}
	if *out == "" {
		*out = filepath.Join("runs", fmt.Sprintf("broken-%s-%d", strings.ReplaceAll(*bug, ",", "+"), *seed))
	}
	r, err := harness.RunBroken(harness.BrokenPlan(*seed, *bug, kinds, *transfers, *rules), *db, *out, logger(*verbose))
	if err != nil {
		return err
	}
	print(os.Stdout, r)
	fmt.Printf("saved in %s, run it again with: faultproxy replay %s\n", *out, *out)
	if !r.Report.OK {
		return errors.New("the checker found problems")
	}
	return nil
}

// replayCommand runs a saved plan again and compares the outcome.
func replayCommand(args []string) error {
	f := flag.NewFlagSet("replay", flag.ExitOnError)
	db := f.String("db", labDB, "Postgres itself, not the proxy")
	ledgerDir := f.String("ledger", "../payments-ledger", "the real ledger's folder, for a plan that was made for it")
	verbose := f.Bool("v", false, "log every message of a broken ledger run")
	f.Parse(args)
	if f.NArg() != 1 {
		return errors.New("usage: faultproxy replay [flags] <run folder>")
	}
	dir := f.Arg(0)
	plan, err := fault.LoadPlan(filepath.Join(dir, "plan.json"))
	if err != nil {
		return err
	}
	before, err := harness.LoadResult(dir)
	if err != nil {
		return err
	}
	var after harness.Result
	if plan.Target == "ledger" {
		var stack *harness.Stack
		stack, err = harness.StartStack(context.Background(), *ledgerDir, "ledger.override.yml")
		if err != nil {
			return err
		}
		defer stack.Stop()
		after, err = harness.RunLedger(context.Background(), plan, stack, dir+"-replay")
	} else {
		after, err = harness.RunBroken(plan, *db, dir+"-replay", logger(*verbose))
	}
	if err != nil {
		return err
	}
	print(os.Stdout, after)
	if !harness.Same(before, after) {
		return fmt.Errorf("different from the saved result in %s", dir)
	}
	fmt.Println("same result as the saved run")
	return nil
}

// matrixCommand runs every fault against every bug, over many seeds.
func matrixCommand(args []string) error {
	f := flag.NewFlagSet("matrix", flag.ExitOnError)
	seeds := f.Int("seeds", 10, "runs per box in the table")
	transfers := f.Int("transfers", 6, "payments per run")
	db := f.String("db", labDB, "Postgres itself, not the proxy")
	out := f.String("out", "runs/matrix", "folder for the saved runs")
	f.Parse(args)

	bugs := append([]string{"none"}, brokenledger.BugNames...)
	fmt.Printf("%-24s", "fault \\ bug")
	for _, b := range bugs {
		fmt.Printf("%-22s", b)
	}
	fmt.Println()
	detected, falseAlarms, replays, different := 0, 0, 0, 0
	for _, kind := range fault.Kinds {
		fmt.Printf("%-24s", kind)
		exposed := false
		for _, bug := range bugs {
			fails, fired := 0, 0
			for seed := 1; seed <= *seeds; seed++ {
				dir := filepath.Join(*out, fmt.Sprintf("%s-%s-%d", kind, bug, seed))
				plan := harness.BrokenPlan(uint64(seed), bug, []fault.Kind{kind}, *transfers, 1)
				r, err := harness.RunBroken(plan, *db, dir, nil)
				if err != nil {
					return err
				}
				caught, err := caughtBug(r, dir)
				if err != nil {
					return err
				}
				again, err := harness.RunBroken(plan, *db, dir+"-replay", nil)
				if err != nil {
					return err
				}
				replays++
				if !harness.Same(r, again) {
					different++
					fmt.Fprintf(os.Stderr, "\nthe replay of seed %d ended differently, saved in %s\n", seed, dir+"-replay")
				}
				if len(r.Fired) > 0 {
					fired++
				}
				if caught {
					fails++
				}
			}
			if bug == "none" {
				falseAlarms += fails
			} else if fails > 0 {
				exposed = true
			}
			if fired == 0 {
				fmt.Printf("%-22s", "fault can't happen")
			} else {
				fmt.Printf("%-22s", fmt.Sprintf("caught %d of %d", fails, fired))
			}
		}
		if exposed {
			detected++
		}
		fmt.Println()
	}
	fmt.Printf("\nfaults that exposed at least one bug: %d of %d\n", detected, len(fault.Kinds))
	fmt.Printf("false alarms with no bug switched on: %d\n", falseAlarms)
	fmt.Printf("replays that ended the same: %d of %d\n", replays-different, replays)
	if detected < len(fault.Kinds) || falseAlarms > 0 || different > 0 {
		return errors.New("the matrix is not what it should be")
	}
	return nil
}

// caughtBug says whether the checker found a money problem. A ledger that doesn't answer is not a caught bug.
func caughtBug(r harness.Result, dir string) (bool, error) {
	if r.Report.Unconfirmed > 0 {
		print(os.Stdout, r)
		return false, fmt.Errorf("a payment never got a clear yes, saved in %s", dir)
	}
	return !r.Report.OK, nil
}

func print(w io.Writer, r harness.Result) {
	fmt.Fprintf(w, "seed %d, %s ledger, bug: %s, %d payments\n", r.Plan.Seed, r.Plan.Target, cmp.Or(r.Plan.Bug, "none"), r.Plan.Transfers)
	for _, rule := range r.Plan.Rules {
		state := "never came up"
		for _, f := range r.Fired {
			if f.Rule == rule {
				state = "happened"
				if f.GaveUp {
					state += ", and the app gave up first"
				}
			}
		}
		fmt.Fprintf(w, "  fault: %s at number %d: %s\n", rule.Fault, rule.N, state)
	}
	p := r.Report
	fmt.Fprintf(w, "  %d told yes, %d without a clear answer, %d tries in total, %d stored\n", p.Told, p.Unanswered, p.Attempts, p.Stored)
	for _, problem := range p.Problems {
		fmt.Fprintln(w, "  FAIL:", problem)
	}
	if p.OK {
		fmt.Fprintln(w, "  PASS")
	}
}

func logger(verbose bool) func(string, ...any) {
	if verbose {
		return log.Printf
	}
	return nil
}
