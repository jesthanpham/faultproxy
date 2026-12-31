package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/harness"
)

// summary is the saved record of a batch. The README's numbers are copied from these files.
type summary struct {
	Command      string             `json:"command"`
	Date         string             `json:"date"`
	LedgerCommit string             `json:"ledger_commit"`
	Runs         int                `json:"runs"`
	Passed       int                `json:"passed"`
	Transfers    int                `json:"transfers"`
	Tries        int                `json:"tries"`
	ToldYes      int                `json:"told_yes"`
	Unanswered   int                `json:"never_got_a_clear_answer"`
	Lost         int                `json:"lost"`
	Duplicated   int                `json:"duplicated"`
	HalfStored   int                `json:"half_stored"`
	Planned      int                `json:"faults_planned"`
	Happened     map[fault.Kind]int `json:"faults_happened"`
	GaveUp       int                `json:"late_replies_where_the_app_gave_up_first"`
	Replayed     int                `json:"runs_replayed"`
	ReplayedSame int                `json:"replays_that_ended_the_same"`
	Seconds      int                `json:"seconds"`
}

// ledgerCommand runs many seeds against the real ledger and stops at the first run that fails the check.
func ledgerCommand(args []string) error {
	f := flag.NewFlagSet("ledger", flag.ExitOnError)
	runs := f.Int("runs", 300, "how many seeds to run")
	first := f.Uint64("seed", 1, "the first seed")
	transfers := f.Int("transfers", 10, "payments per run")
	clients := f.Int("clients", 1, "how many send at the same time. With 1, a replay sees the same order")
	rules := f.Int("rules", 3, "faults per run")
	replays := f.Int("replays", 0, "run this many of the runs a second time and compare")
	sabotage := f.Bool("sabotage", false, "retry with a new key each time. The ledger must then pay twice and the check must say so")
	dir := f.String("ledger", "../payments-ledger", "the real ledger's folder, only read")
	out := f.String("out", "", "folder for the saved runs (default runs/ledger-<clients>)")
	save := f.String("summary", "", "also write the totals to this file")
	f.Parse(args)
	bug, name := "", fmt.Sprintf("ledger-%d", *clients)
	if *sabotage {
		bug, name = harness.NewKeySabotage, "ledger-sabotage"
	}
	if *out == "" {
		*out = filepath.Join("runs", name)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	fmt.Println("starting the real ledger behind the proxy...")
	stack, err := harness.StartStack(ctx, *dir, "ledger.override.yml")
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			stack.Stop()
		}
	}()

	s := summary{Command: "faultproxy " + strings.Join(os.Args[1:], " "), Date: time.Now().Format("2006-01-02"), Happened: map[fault.Kind]int{}}
	if b, err := exec.Command("git", "-C", *dir, "rev-parse", "--short", "HEAD").Output(); err == nil {
		s.LedgerCommit = strings.TrimSpace(string(b))
	}
	start := time.Now()
	b := batch{runs: *runs, first: *first, replays: *replays, transfers: *transfers, clients: *clients, rules: *rules, bug: bug, out: *out}
	keep, err = b.run(&s, func(plan fault.Plan, folder string) (harness.Result, error) {
		if ctx.Err() != nil {
			return harness.Result{}, errors.New("interrupted")
		}
		return harness.RunLedger(ctx, plan, stack, folder)
	})
	if keep {
		fmt.Println("the ledger's containers are still up so you can look inside")
	}
	s.Seconds = int(time.Since(start).Seconds())
	s.print()
	if err != nil {
		return err
	}
	if *save != "" {
		b, err := json.MarshalIndent(s, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*save, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// batch is a list of seeds to run one after another.
type batch struct {
	runs, replays, transfers, clients, rules int
	first                                    uint64
	bug, out                                 string
}

// run does every seed and stops at the first one that ends badly. keep says a failed ledger is worth looking into.
func (b batch) run(s *summary, do func(fault.Plan, string) (harness.Result, error)) (keep bool, err error) {
	start := time.Now()
	for i := range b.runs {
		plan := harness.LedgerPlan(b.first+uint64(i), b.transfers, b.clients, b.rules, b.bug)
		folder := filepath.Join(b.out, fmt.Sprintf("seed-%d", plan.Seed))
		r, err := do(plan, folder)
		if err != nil {
			return false, fmt.Errorf("seed %d: %w", plan.Seed, err)
		}
		s.add(r)
		if !r.Report.OK && b.bug == "" {
			print(os.Stdout, r)
			return true, fmt.Errorf("the real ledger failed seed %d, saved in %s", plan.Seed, folder)
		}
		if r.Report.Unconfirmed > 0 { // sabotage should cause double payments. This is something else
			print(os.Stdout, r)
			return true, fmt.Errorf("seed %d: a transfer never got a clear yes, saved in %s", plan.Seed, folder)
		}
		if r.Report.Lost > 0 || r.Report.Half > 0 {
			print(os.Stdout, r)
			return true, fmt.Errorf("seed %d: failed for another reason than double payments, saved in %s", plan.Seed, folder)
		}
		if i < b.replays {
			again, err := do(plan, folder+"-replay")
			if err != nil {
				return false, fmt.Errorf("replay of seed %d: %w", plan.Seed, err)
			}
			s.Replayed++
			if !again.Report.OK && b.bug == "" {
				print(os.Stdout, again)
				return true, fmt.Errorf("the real ledger failed the replay of seed %d, saved in %s", plan.Seed, folder+"-replay")
			}
			if !harness.Same(r, again) {
				print(os.Stdout, again)
				return false, fmt.Errorf("the replay of seed %d ended differently, saved in %s", plan.Seed, folder+"-replay")
			}
			s.ReplayedSame++
		}
		if (i+1)%25 == 0 {
			fmt.Printf("%d runs, %d passed, %.0f s\n", s.Runs, s.Passed, time.Since(start).Seconds())
		}
	}
	if b.bug != "" && s.Duplicated == 0 {
		return false, errors.New("the client was sabotaged and nothing was caught, so these runs prove nothing")
	}
	return false, nil
}

func (s *summary) add(r harness.Result) {
	s.Runs++
	if r.Report.OK {
		s.Passed++
	}
	s.Transfers += r.Report.Tried
	s.Tries += r.Report.Attempts
	s.ToldYes += r.Report.Told
	s.Unanswered += r.Report.Unanswered
	s.Lost += r.Report.Lost
	s.Duplicated += r.Report.Duplicated
	s.HalfStored += r.Report.Half
	s.Planned += len(r.Plan.Rules)
	for _, f := range r.Fired {
		s.Happened[f.Rule.Fault]++
		if f.GaveUp {
			s.GaveUp++
		}
	}
}

func (s *summary) print() {
	total := 0
	for _, n := range s.Happened {
		total += n
	}
	fmt.Printf("\nruns passed              %d of %d\n", s.Passed, s.Runs)
	fmt.Printf("transfers                %d, in %d tries\n", s.Transfers, s.Tries)
	fmt.Printf("lost                     %d\n", s.Lost)
	fmt.Printf("duplicated               %d\n", s.Duplicated)
	fmt.Printf("half stored              %d\n", s.HalfStored)
	fmt.Printf("never got a clear answer %d\n", s.Unanswered)
	fmt.Printf("faults that happened     %d of %d planned\n", total, s.Planned)
	for _, k := range fault.Kinds {
		fmt.Printf("  %-22s%d\n", k, s.Happened[k])
	}
	fmt.Printf("late replies where the app gave up first: %d of %d\n", s.GaveUp, s.Happened[fault.LateReply])
	if s.Replayed > 0 {
		fmt.Printf("replays that ended the same: %d of %d\n", s.ReplayedSame, s.Replayed)
	}
	fmt.Printf("time                     %d s\n", s.Seconds)
}
