package brokenledger

import (
	"fmt"
	"math/rand/v2"

	"github.com/jesthanpham/faultproxy/internal/checker"
)

// Accounts used by every run.
var Accounts = []string{"alice", "bob", "carol"}

const maxTries = 6

// Transfers makes n payments from a seed: the same seed always gives the same list.
func Transfers(seed uint64, n int) []checker.Transfer {
	rng := rand.New(rand.NewPCG(seed, 1))
	list := make([]checker.Transfer, n)
	for i := range list {
		pair := rng.Perm(len(Accounts))
		list[i] = checker.Transfer{Ref: fmt.Sprintf("t%02d", i+1), From: Accounts[pair[0]], To: Accounts[pair[1]], Amount: 1 + rng.Int64N(5000)}
	}
	return list
}

// Send makes the payments one at a time, retries each until it gets a clear answer, and writes everything down.
func Send(l *Ledger, list []checker.Transfer, journal *checker.Writer) {
	for _, t := range list {
		for try := 1; try <= maxTries; try++ {
			journal.Try(t, try)
			err := l.Pay("key-"+t.Ref, t)
			if err == nil {
				journal.Answer(t, try, checker.Succeeded, "")
				break
			}
			journal.Answer(t, try, checker.NoAnswer, err.Error())
		}
	}
}
