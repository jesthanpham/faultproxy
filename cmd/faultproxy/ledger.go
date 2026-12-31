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
	for i := range *runs {
		if ctx.Err() != nil {
			return errors.New("interrupted")
		}
		plan := harness.LedgerPlan(*first+uint64(i), *transfers, *clients, *rules, bug)
		folder := filepath.Join(*out, fmt.Sprintf("seed-%d", plan.Seed))
		r, err := harness.RunLedger(ctx, plan, stack, folder)
		if err != nil {
			return fmt.Errorf("seed %d: %w", plan.Seed, err)
		}
		s.add(r)
		if !r.Report.OK && !*sabotage {
			keep = true
			print(os.Stdout, r)
			return fmt.Errorf("the real ledger failed seed %d, saved in %s. Its containers are still up so you can look inside", plan.Seed, folder)
		}
		if i < *replays {
			again, err := harness.RunLedger(ctx, plan, stack, folder+"-replay")
			if err != nil {
				return fmt.Errorf("replay of seed %d: %w", plan.Seed, err)
			}
			s.Replayed++
			if harness.Same(r, again) {
				s.ReplayedSame++
			}
		}
		if (i+1)%25 == 0 {
			fmt.Printf("%d runs, %d passed, %.0f s\n", s.Runs, s.Passed, time.Since(start).Seconds())
		}
	}
	s.Seconds = int(time.Since(start).Seconds())
	s.print()
	if *save != "" {
		b, err := json.MarshalIndent(s, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*save, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	if *sabotage && s.Passed == s.Runs {
		return errors.New("the client was sabotaged and nothing was caught, so these runs prove nothing")
	}
	return nil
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
	fmt.Printf("never got a clear answer  %d\n", s.Unanswered)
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
