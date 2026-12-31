package harness

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
	"github.com/jesthanpham/faultproxy/internal/proxy"
)

// A server that never says yes stores nothing, so no money is lost or doubled. The run must still fail.
func TestADeadLedgerFailsTheRun(t *testing.T) {
	for name, status := range map[string]int{"always 503": 503, "always 400": 400} {
		t.Run(name, func(t *testing.T) {
			url, _ := answers(t, status)
			r := Judge(sendOne(t, url, false), checker.Snapshot{})
			if r.OK || r.Unconfirmed != 1 || !strings.Contains(strings.Join(r.Problems, "; "), "t01: never got a clear yes") {
				t.Errorf("%+v", r)
			}
		})
	}
}

// The same through RunLedger: a server that opens accounts but answers 503 to every transfer. The lab Postgres stands in
// for the ledger's database.
func TestARealLedgerRunFailsWhenEveryTransferGetsA503(t *testing.T) {
	db := labDB(t)
	conn, err := pgx.Connect(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	_, err = conn.Exec(t.Context(), `
		DROP SCHEMA IF EXISTS fake_ledger CASCADE;
		CREATE SCHEMA fake_ledger;
		CREATE TABLE fake_ledger.accounts (id text, balance_minor bigint);
		CREATE TABLE fake_ledger.transfers (id text, kind text, from_account_id text, to_account_id text, amount_minor bigint, created_at timestamptz);
		CREATE TABLE fake_ledger.entries (id bigint, transfer_id text, account_id text, amount_minor bigint);
		INSERT INTO fake_ledger.accounts VALUES ('acc1', 1000000), ('acc2', 1000000), ('acc3', 1000000)`)
	if err != nil {
		t.Fatal(err)
	}
	opened := 0
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/accounts":
			opened++
			w.WriteHeader(201)
			fmt.Fprintf(w, `{"id":"acc%d"}`, opened)
		case "/deposits":
			w.WriteHeader(201)
		default:
			w.WriteHeader(503)
		}
	}))
	defer app.Close()
	p, err := proxy.Start("127.0.0.1:0", "127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	stack := &Stack{Proxy: p, AppURL: app.URL, DirectDB: db + "?search_path=fake_ledger"}
	r, err := RunLedger(t.Context(), LedgerPlan(1, 1, 1, 1, ""), stack, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if r.Report.OK || r.Report.Unconfirmed != 1 || len(r.Report.Problems) != 1 {
		t.Errorf("%+v", r.Report)
	}
}

func TestAConfirmedTransferPasses(t *testing.T) {
	url, _ := answers(t, 503, 201)
	stored := []checker.Entry{{Ref: "t01", Account: "a", Amount: -5}, {Ref: "t01", Account: "b", Amount: 5}}
	if r := Judge(sendOne(t, url, false), checker.Snapshot{Entries: stored}); !r.OK {
		t.Errorf("%+v", r)
	}
}

func TestABrokenLedgerRunFailsWhenAPaymentRunsOutOfTries(t *testing.T) {
	db := labDB(t)
	var rules []fault.Rule
	for n := 1; n <= 6; n++ { // the client gives up after 6 tries
		rules = append(rules, fault.Rule{Fault: fault.LostCommitRequest, N: n})
	}
	plan := fault.Plan{Seed: 1, Target: "broken", Bug: "none", Transfers: 2, Clients: 1, Rules: rules}
	r, err := RunBroken(plan, db, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if r.Report.OK || r.Report.Unconfirmed != 1 || r.Report.Told != 1 {
		t.Errorf("%+v", r.Report)
	}
}
