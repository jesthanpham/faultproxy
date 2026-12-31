// Package harness does whole runs: set up, arm the proxy with a plan, send payments, check, save.
package harness

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
)

// Result is what one run produced.
type Result struct {
	Plan   fault.Plan     `json:"plan"`
	Fired  []fault.Fired  `json:"fired"` // rules that went off. A rule past the end of the run never does
	Report checker.Report `json:"report"`
	// Journal is what the client tried and heard. It has its own file in the run folder.
	Journal checker.Journal `json:"-"`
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
	if err := json.Unmarshal(b, &r); err != nil {
		return r, err
	}
	r.Journal, err = checker.Load(filepath.Join(dir, journalFile))
	return r, err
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

// Same says whether a replay ended like the original: same rules fired, same verdict and, with one client,
// the same transfers hit at the same moments. With several clients the order can shift, so there it is not compared.
func Same(a, b Result) bool {
	a.Report.Problems, b.Report.Problems = withoutIDs(a.Report.Problems), withoutIDs(b.Report.Problems)
	if !reflect.DeepEqual(a.Report, b.Report) {
		return false
	}
	if a.Plan.Clients > 1 {
		return slices.Equal(sortedRules(a), sortedRules(b))
	}
	return slices.Equal(firedRules(a), firedRules(b)) && slices.EqualFunc(a.Journal.Attempts, b.Journal.Attempts, sameAttempt)
}

// firedRules lists what went off, in order. The connection number is left out, because it may differ.
func firedRules(r Result) []fault.Rule {
	var rules []fault.Rule
	for _, f := range r.Fired {
		rules = append(rules, f.Rule)
	}
	return rules
}

func sortedRules(r Result) []fault.Rule {
	rules := firedRules(r)
	slices.SortFunc(rules, func(a, b fault.Rule) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) })
	return rules
}

// The real ledger gives every account and transfer a random ID, which is new in each run.
var randomID = regexp.MustCompile(`[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}`)

func withoutIDs(problems []string) []string {
	out := make([]string, len(problems))
	for i, p := range problems {
		out[i] = randomID.ReplaceAllString(p, "<id>")
	}
	slices.Sort(out) // they were in the order of the IDs
	return out
}

// sameAttempt leaves out the error text and the account IDs, which can differ between two runs of one plan.
func sameAttempt(a, b checker.Attempt) bool {
	return a.Ref == b.Ref && a.Try == b.Try && a.Amount == b.Amount && a.Answer == b.Answer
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
