// Package harness does whole runs: set up, arm the proxy with a plan, send payments, check, save.
package harness

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"

	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
)

// Result is what one run produced.
type Result struct {
	Plan   fault.Plan     `json:"plan"`
	Fired  []fault.Fired  `json:"fired"` // rules that went off. A rule past the end of the run never does
	Report checker.Report `json:"report"`
}

// Files saved in every run folder.
const (
	planFile    = "plan.json"
	journalFile = "journal.jsonl"
	resultFile  = "result.json"
)

func (r Result) save(dir string) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, resultFile), append(b, '\n'), 0o644)
}

// LoadResult reads the result saved in a run folder.
func LoadResult(dir string) (Result, error) {
	var r Result
	b, err := os.ReadFile(filepath.Join(dir, resultFile))
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(b, &r)
}

// prepare makes the run folder and saves the plan before anything else, so a run that dies can still be replayed.
func prepare(dir string, plan fault.Plan) (*checker.Writer, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := plan.Save(filepath.Join(dir, planFile)); err != nil {
		return nil, err
	}
	return checker.Create(filepath.Join(dir, journalFile))
}

// Judge is the verdict on a run. The checker looks at money only, and a ledger that never answers loses none.
// But every transfer in these runs is a valid one, so one that never got a clear yes means the ledger didn't do its job.
func Judge(j checker.Journal, s checker.Snapshot) checker.Report {
	r := checker.Check(j, s)
	for _, ref := range j.Unconfirmed() {
		r.OK = false
		r.Unconfirmed++
		r.Problems = append(r.Problems, ref+": never got a clear yes")
	}
	return r
}

// Same says whether a replay ended like the original: same rules fired, same verdict, same details.
func Same(a, b Result) bool {
	if len(a.Fired) != len(b.Fired) || !reflect.DeepEqual(a.Report, b.Report) {
		return false
	}
	for i := range a.Fired { // the connection number may differ, the rule may not
		if a.Fired[i].Rule != b.Fired[i].Rule {
			return false
		}
	}
	return true
}

// withHost points a Postgres address at another host:port.
func withHost(address, host string) (string, error) {
	u, err := url.Parse(address)
	if err != nil {
		return "", fmt.Errorf("bad Postgres address: %w", err)
	}
	u.Host = host
	return u.String(), nil
}
