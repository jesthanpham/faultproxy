// faultproxy breaks the connection between an app and Postgres at chosen moments.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/proxy"
)

const usage = `usage: faultproxy <command> [flags]

  proxy    run the proxy by hand and point any Postgres client at it
  run      one seeded run against the broken ledger, then check
  replay   run a saved plan again and compare the outcome
  ledger   many seeded runs against the real ledger, stops at the first failure
  matrix   every fault against every bug, over many seeds

"faultproxy <command> -h" lists the flags of a command.
`

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	commands := map[string]func([]string) error{
		"proxy": proxyCommand, "run": runCommand, "replay": replayCommand, "matrix": matrixCommand,
		"ledger": ledgerCommand,
	}
	run, ok := commands[os.Args[1]]
	if !ok {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "faultproxy:", err)
		os.Exit(1)
	}
}

func proxyCommand(args []string) error {
	f := flag.NewFlagSet("proxy", flag.ExitOnError)
	listen := f.String("listen", "127.0.0.1:6543", "where clients connect")
	upstream := f.String("upstream", "127.0.0.1:5544", "where Postgres is")
	lose := f.Int("lose-commit-reply", 0, "let COMMIT number N happen, then drop its reply and close the connection")
	planPath := f.String("plan", "", "apply the rules in this plan file")
	quiet := f.Bool("quiet", false, "don't log every message")
	f.Parse(args)

	logf := log.Printf
	if *quiet {
		logf = nil
	}
	p, err := proxy.Start(*listen, *upstream, logf)
	if err != nil {
		return err
	}
	defer p.Close()
	var rules []fault.Rule
	if *planPath != "" {
		plan, err := fault.LoadPlan(*planPath)
		if err != nil {
			return err
		}
		rules = plan.Rules
	}
	if *lose > 0 {
		rules = append(rules, fault.Rule{Fault: fault.LostCommitReply, N: *lose})
	}
	p.Arm(fault.New(rules))
	log.Printf("listening on %s, forwarding to %s", p.Addr(), *upstream)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	return nil
}
