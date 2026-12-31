package fault

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
)

// Plan is everything needed to do a run again: which faults, when, and against what.
type Plan struct {
	Seed      uint64 `json:"seed"`
	Target    string `json:"target"`        // "broken" or "ledger"
	Bug       string `json:"bug,omitempty"` // which bugs are on, for the broken ledger
	Transfers int    `json:"transfers"`
	Clients   int    `json:"clients"` // how many send at the same time
	Rules     []Rule `json:"rules"`
}

// Size tells Generate how big the run is, so that rules land inside it.
type Size struct {
	Rules      int
	Commits    int // commits expected in the run
	Statements int // statements expected inside transactions
	HoldMS     int // for LateReply, must be longer than the app's timeout
}

// Generate turns a seed into rules. The same seed and size always give the same rules.
func Generate(seed uint64, kinds []Kind, size Size) []Rule {
	rng := rand.New(rand.NewPCG(seed, 2))
	type slot struct {
		event Event
		n     int
	}
	taken := map[slot]bool{}
	var rules []Rule
	// The second condition stops the loop when a small run has no free events left.
	for tries := 0; len(rules) < size.Rules && tries < 1000; tries++ {
		r := Rule{Fault: kinds[rng.IntN(len(kinds))]}
		if r.Fault == ResetMidTransaction {
			r.N = 1 + rng.IntN(size.Statements)
		} else {
			r.N = 1 + rng.IntN(size.Commits)
		}
		if r.Fault == LateReply {
			r.HoldMS = size.HoldMS
		}
		s := slot{trigger[r.Fault], r.N}
		if !taken[s] {
			taken[s] = true
			rules = append(rules, r)
		}
	}
	return rules
}

func (p Plan) Save(path string) error {
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

func LoadPlan(path string) (Plan, error) {
	var p Plan
	b, err := os.ReadFile(path)
	if err != nil {
		return p, err
	}
	if err := json.Unmarshal(b, &p); err != nil {
		return p, fmt.Errorf("%s: %w", path, err)
	}
	for _, r := range p.Rules {
		if !slices.Contains(Kinds, r.Fault) || r.N < 1 {
			return p, fmt.Errorf("%s: bad rule %+v", path, r)
		}
	}
	return p, nil
}
