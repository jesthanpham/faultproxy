// Package brokenledger is a tiny ledger with bugs that can be switched on. With every switch off it is correct.
// It exists to prove the checker can fail: a test that never fails proves nothing.
package brokenledger

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/jesthanpham/faultproxy/internal/checker"
)

// Bugs has one switch per bug.
type Bugs struct {
	NoKey             bool // retries don't carry an idempotency key, so a retry is a brand new payment
	NoTx              bool // the writes are saved one by one, with no transaction around them
	IgnoreCommitError bool // a COMMIT that got no answer is reported as a success
}

// BugNames are the names accepted by ParseBugs.
var BugNames = []string{"no-key", "no-tx", "ignore-commit-error"}

// ParseBugs reads a comma-separated list such as "no-key,no-tx". "none" or "" means no bugs.
func ParseBugs(s string) (Bugs, error) {
	var b Bugs
	for _, name := range strings.Split(s, ",") {
		switch strings.TrimSpace(name) {
		case "", "none":
		case "no-key":
			b.NoKey = true
		case "no-tx":
			b.NoTx = true
		case "ignore-commit-error":
			b.IgnoreCommitError = true
		default:
			return b, fmt.Errorf("unknown bug %q, want none or one of %v", name, BugNames)
		}
	}
	return b, nil
}

// OpeningBalance is what every account starts with, in cents.
const OpeningBalance = 100_000

// Reset creates empty tables and gives each account its opening balance. Money is never stored as a balance here:
// an account has whatever its entries add up to.
func Reset(ctx context.Context, url string, accounts []string) error {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, `
		DROP TABLE IF EXISTS entries, used_keys;
		CREATE TABLE entries (id bigserial PRIMARY KEY, ref text NOT NULL, account text NOT NULL, amount bigint NOT NULL);
		CREATE TABLE used_keys (key text PRIMARY KEY)`)
	for _, a := range accounts {
		if err == nil {
			_, err = conn.Exec(ctx, `INSERT INTO entries (ref, account, amount) VALUES ('opening', $1, $2)`, a, OpeningBalance)
		}
	}
	return err
}

// Snapshot reads the tables for the checker. Give it the direct address, not the proxy's.
func Snapshot(ctx context.Context, url string, accounts int) (checker.Snapshot, error) {
	s := checker.Snapshot{WantTotal: int64(accounts) * OpeningBalance}
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return s, err
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, `SELECT ref, account, amount FROM entries ORDER BY id`)
	if err != nil {
		return s, err
	}
	entries, err := pgx.CollectRows(rows, pgx.RowToStructByPos[checker.Entry])
	for _, e := range entries {
		s.Total += e.Amount
		if e.Ref != "opening" {
			s.Entries = append(s.Entries, e)
		}
	}
	return s, err
}

// Ledger makes payments over one connection, and opens a new one after an error.
type Ledger struct {
	URL     string
	Bugs    Bugs
	Timeout time.Duration // how long one attempt may take before the app gives up

	conn *pgx.Conn
}

// Pay tries once to make a payment. An error means the outcome is unknown and the caller should retry with the same key.
func (l *Ledger) Pay(key string, t checker.Transfer) error {
	ctx, cancel := context.WithTimeout(context.Background(), l.Timeout)
	defer cancel()
	err := l.pay(ctx, key, t)
	if err != nil {
		l.Close()
	}
	return err
}

// Close drops the connection. The next payment opens a new one.
func (l *Ledger) Close() {
	if l.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		l.conn.Close(ctx)
		l.conn = nil
	}
}

func (l *Ledger) pay(ctx context.Context, key string, t checker.Transfer) error {
	if l.conn == nil {
		conn, err := pgx.Connect(ctx, l.URL)
		if err != nil {
			return err
		}
		l.conn = conn
	}
	if l.Bugs.NoTx {
		return l.write(ctx, l.conn, key, t) // BUG: a crash between two writes leaves only the first
	}

	tx, err := l.conn.Begin(ctx)
	if err != nil {
		return err
	}
	if err := l.write(ctx, tx, key, t); err != nil {
		return err // the connection is dropped, and Postgres undoes the open transaction
	}
	err = tx.Commit(ctx)
	if err != nil && l.Bugs.IgnoreCommitError {
		l.Close()
		return nil // BUG: "it probably worked"
	}
	return err
}

// execer is what a plain connection and a transaction have in common.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (l *Ledger) write(ctx context.Context, db execer, key string, t checker.Transfer) error {
	if !l.Bugs.NoKey { // BUG when skipped: nothing remembers that this payment was already made
		tag, err := db.Exec(ctx, `INSERT INTO used_keys (key) VALUES ($1) ON CONFLICT DO NOTHING`, key)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil // already paid
		}
	}
	const move = `INSERT INTO entries (ref, account, amount) VALUES ($1, $2, $3)`
	if _, err := db.Exec(ctx, move, t.Ref, t.From, -t.Amount); err != nil {
		return err
	}
	_, err := db.Exec(ctx, move, t.Ref, t.To, t.Amount)
	return err
}
