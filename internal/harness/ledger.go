package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
)

const (
	// NewKeySabotage makes the client retry with a new key each time. The real ledger must then pay twice, which
	// shows that these runs are able to fail.
	NewKeySabotage = "client-sends-new-keys"

	ledgerHoldMS     = 3000 // longer than socketTimeout=2 in ledger.override.yml
	ledgerStatements = 9    // what one transfer runs inside its transaction, counted in a recording
	ledgerDeposit    = 1_000_000
	ledgerMaxTries   = 30
)

// LedgerPlan makes a plan for the real ledger.
func LedgerPlan(seed uint64, transfers, clients, rules int, bug string) fault.Plan {
	return fault.Plan{
		Seed: seed, Target: "ledger", Bug: bug, Transfers: transfers, Clients: clients,
		Rules: fault.Generate(seed, fault.Kinds, fault.Size{Rules: rules, Commits: transfers, Statements: ledgerStatements * transfers, HoldMS: ledgerHoldMS}),
	}
}

// ledgerTransfers makes payments with amounts that are all different. The real ledger doesn't store the client's
// name for a payment, so the amount is how the checker recognises it, without trusting the ledger's own key table.
func ledgerTransfers(seed uint64, accounts []string, n int) []checker.Transfer {
	rng := rand.New(rand.NewPCG(seed, 3))
	list := make([]checker.Transfer, n)
	for i := range list {
		pair := rng.Perm(len(accounts))
		list[i] = checker.Transfer{Ref: fmt.Sprintf("t%02d", i+1), From: accounts[pair[0]], To: accounts[pair[1]], Amount: int64(100*(i+1) + rng.IntN(100))}
	}
	return list
}

// RunLedger runs a plan against the real ledger in stack, and saves everything in dir.
func RunLedger(ctx context.Context, plan fault.Plan, stack *Stack, dir string) (Result, error) {
	res := Result{Plan: plan}
	// A replay uses the same seed again, so the name needs something new or the ledger would recognise the keys.
	run := fmt.Sprintf("%d-%d", plan.Seed, time.Now().UnixNano())
	api := ledgerAPI{base: stack.AppURL(), client: &http.Client{Timeout: 15 * time.Second}}

	// Setup goes through the proxy too, but with no faults armed.
	var accounts []string
	opening := map[string]int64{}
	for i := range 3 {
		id, err := api.openAccount(fmt.Sprintf("run-%s-%d", run, i))
		if err != nil {
			return res, fmt.Errorf("setup: %w", err)
		}
		accounts = append(accounts, id)
		opening[id] = ledgerDeposit
	}
	journal, err := prepare(dir, plan)
	if err != nil {
		return res, err
	}

	faults := fault.New(plan.Rules)
	stack.Proxy.Arm(faults)
	api.send(run, ledgerTransfers(plan.Seed, accounts, plan.Transfers), plan.Clients, plan.Bug == NewKeySabotage, journal)
	stack.Proxy.Arm(nil)
	res.Fired = faults.Fired()
	if err := journal.Close(); err != nil {
		return res, err
	}

	wrote, err := checker.Load(filepath.Join(dir, journalFile))
	if err != nil {
		return res, err
	}
	snapshot, err := ledgerSnapshot(ctx, stack.DirectDB(), accounts, wrote)
	if err != nil {
		return res, err
	}
	snapshot.Opening = opening
	snapshot.WantTotal = int64(len(accounts)) * ledgerDeposit
	res.Journal = wrote
	res.Report = Judge(wrote, snapshot)
	return res, res.save(dir)
}

// ledgerSnapshot reads what the real ledger stored for these accounts, straight from Postgres.
func ledgerSnapshot(ctx context.Context, url string, accounts []string, j checker.Journal) (checker.Snapshot, error) {
	s := checker.Snapshot{Balances: map[string]int64{}}
	names := map[int64]string{}
	for _, a := range j.Attempts {
		names[a.Amount] = a.Ref
	}
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return s, err
	}
	defer conn.Close(ctx)

	var id, account string
	var stated, amount int64
	// LEFT JOIN, so a transfer without any entries still shows up.
	rows, err := conn.Query(ctx, `
		SELECT t.id::text, t.amount_minor, COALESCE(e.account_id::text, 'no entry'), COALESCE(e.amount_minor, 0)
		FROM transfers t LEFT JOIN entries e ON e.transfer_id = t.id
		WHERE t.kind <> 'DEPOSIT' AND (t.from_account_id::text = ANY($1) OR t.to_account_id::text = ANY($1))
		ORDER BY t.created_at, e.id`, accounts)
	if err != nil {
		return s, err
	}
	_, err = pgx.ForEachRow(rows, []any{&id, &stated, &account, &amount}, func() error {
		ref, known := names[stated]
		if !known {
			ref = "transfer " + id
		}
		s.Entries = append(s.Entries, checker.Entry{Ref: ref, Account: account, Amount: amount})
		return nil
	})
	if err != nil {
		return s, err
	}
	rows, err = conn.Query(ctx, `SELECT id::text, balance_minor FROM accounts WHERE id::text = ANY($1)`, accounts)
	if err != nil {
		return s, err
	}
	_, err = pgx.ForEachRow(rows, []any{&account, &amount}, func() error {
		s.Balances[account] = amount
		s.Total += amount
		return nil
	})
	return s, err
}

// ledgerAPI talks to the real ledger over HTTP, like any client would.
type ledgerAPI struct {
	base   string
	client *http.Client
}

func (a ledgerAPI) post(path, key string, body any) (int, []byte, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequest("POST", a.base+path, bytes.NewReader(b))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	return resp.StatusCode, answer, err
}

func (a ledgerAPI) openAccount(name string) (string, error) {
	status, body, err := a.post("/accounts", "", map[string]any{"name": name, "currency": "CAD"})
	if err != nil || status != 201 {
		return "", fmt.Errorf("open account: HTTP %d %s (%v)", status, body, err)
	}
	var account struct{ ID string }
	if err := json.Unmarshal(body, &account); err != nil {
		return "", err
	}
	status, body, err = a.post("/deposits", "deposit-"+name, map[string]any{"accountId": account.ID, "amountMinor": ledgerDeposit, "currency": "CAD"})
	if err != nil || status != 201 {
		return "", fmt.Errorf("deposit: HTTP %d %s (%v)", status, body, err)
	}
	return account.ID, nil
}

// send makes the payments, with the given number of clients working at the same time. Each payment is retried until it gets a clear answer.
func (a ledgerAPI) send(run string, list []checker.Transfer, clients int, newKeys bool, journal *checker.Writer) {
	work := make(chan checker.Transfer)
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			for t := range work {
				a.pay(run, t, newKeys, journal)
			}
		})
	}
	for _, t := range list {
		work <- t
	}
	close(work)
	wg.Wait()
}

func (a ledgerAPI) pay(run string, t checker.Transfer, newKeys bool, journal *checker.Writer) {
	body := map[string]any{"fromAccountId": t.From, "toAccountId": t.To, "amountMinor": t.Amount, "currency": "CAD"}
	for try := 1; try <= ledgerMaxTries; try++ {
		key := run + "-" + t.Ref
		if newKeys {
			key = fmt.Sprintf("%s-try%d", key, try)
		}
		journal.Try(t, try)
		status, answer, err := a.post("/transfers", key, body)
		switch {
		case err != nil:
			journal.Answer(t, try, checker.NoAnswer, err.Error())
		case status >= 200 && status < 300:
			journal.Answer(t, try, checker.Succeeded, "")
			return
		case status >= 400 && status < 500:
			journal.Answer(t, try, checker.Rejected, fmt.Sprintf("HTTP %d %s", status, answer))
			return
		default: // 503 is how the ledger says "outcome unknown, ask again with the same key"
			journal.Answer(t, try, checker.NoAnswer, fmt.Sprintf("HTTP %d", status))
		}
		time.Sleep(50 * time.Millisecond)
	}
}
