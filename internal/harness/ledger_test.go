package harness

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/jesthanpham/faultproxy/internal/checker"
)

// answers serves one canned HTTP status after another and remembers the idempotency keys it saw.
func answers(t *testing.T, statuses ...int) (string, *[]string) {
	t.Helper()
	var keys []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status := statuses[min(len(keys), len(statuses)-1)]
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		w.WriteHeader(status)
		w.Write([]byte(`{"id":"x","code":"SOME_CODE"}`))
	}))
	t.Cleanup(s.Close)
	return s.URL, &keys
}

func sendOne(t *testing.T, url string, newKeys bool) checker.Journal {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.jsonl")
	w, err := checker.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	api := ledgerAPI{base: url, client: http.DefaultClient}
	api.send("run", []checker.Transfer{{Ref: "t01", From: "a", To: "b", Amount: 5}}, 1, newKeys, w)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	j, err := checker.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestA503IsRetriedWithTheSameKey(t *testing.T) {
	url, keys := answers(t, 503, 503, 201)
	j := sendOne(t, url, false)
	if len(*keys) != 3 || (*keys)[0] == "" || (*keys)[0] != (*keys)[2] {
		t.Errorf("keys %q", *keys)
	}
	if len(j.Attempts) != 3 || j.Attempts[0].Answer != checker.NoAnswer || j.Attempts[2].Answer != checker.Succeeded {
		t.Errorf("%+v", j.Attempts)
	}
}

func TestSabotageUsesANewKeyEachTime(t *testing.T) {
	url, keys := answers(t, 503, 201)
	sendOne(t, url, true)
	if len(*keys) != 2 || (*keys)[0] == (*keys)[1] {
		t.Errorf("keys %q", *keys)
	}
}

func TestAClearNoIsNotRetried(t *testing.T) {
	url, keys := answers(t, 422)
	j := sendOne(t, url, false)
	if len(*keys) != 1 || j.Attempts[0].Answer != checker.Rejected {
		t.Errorf("%d tries, %+v", len(*keys), j.Attempts)
	}
}

func TestEveryTransferInARunHasItsOwnAmount(t *testing.T) {
	// The checker recognises a payment in the real ledger by its amount, so two must never be equal.
	for seed := uint64(1); seed <= 100; seed++ {
		seen := map[int64]bool{}
		for _, tr := range ledgerTransfers(seed, []string{"a", "b", "c"}, 50) {
			if seen[tr.Amount] || tr.From == tr.To || tr.Amount <= 0 {
				t.Fatalf("seed %d: %+v", seed, tr)
			}
			seen[tr.Amount] = true
		}
	}
}
