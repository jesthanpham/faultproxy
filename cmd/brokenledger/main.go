// brokenledger moves money between accounts in Postgres, with one switch per bug. "faultproxy run" does this and
// the checking in one go. This program is for trying the ledger by hand against any address.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/jesthanpham/faultproxy/internal/brokenledger"
	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/harness"
)

func main() {
	db := flag.String("db", "postgres://lab@127.0.0.1:6543/lab", "where the ledger connects, normally the proxy")
	direct := flag.String("direct", "postgres://lab@127.0.0.1:5544/lab", "Postgres itself, for setup and checking")
	bug := flag.String("bug", "none", fmt.Sprintf("none or any of %v, comma-separated", brokenledger.BugNames))
	seed := flag.Uint64("seed", 1, "picks accounts and amounts")
	n := flag.Int("transfers", 5, "how many payments to make")
	path := flag.String("journal", "journal.jsonl", "where the client writes down what it tried and heard")
	flag.Parse()

	ctx := context.Background()
	bugs, err := brokenledger.ParseBugs(*bug)
	check(err)
	check(brokenledger.Reset(ctx, *direct, brokenledger.Accounts))
	w, err := checker.Create(*path)
	check(err)
	ledger := &brokenledger.Ledger{URL: *db, Bugs: bugs, Timeout: 750 * time.Millisecond}
	brokenledger.Send(ledger, brokenledger.Transfers(*seed, *n), w)
	ledger.Close()
	check(w.Close())

	journal, err := checker.Load(*path)
	check(err)
	snapshot, err := brokenledger.Snapshot(ctx, *direct, len(brokenledger.Accounts))
	check(err)
	report := harness.Judge(journal, snapshot)
	for _, a := range journal.Attempts {
		fmt.Printf("%s try %d: %s\n", a.Ref, a.Try, a.Answer)
	}
	if report.OK {
		fmt.Println("PASS: every payment is accounted for")
		return
	}
	for _, p := range report.Problems {
		fmt.Println("FAIL:", p)
	}
	log.Fatal("the checker found problems")
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
