# faultproxy

A proxy that sits between an app and Postgres and cuts the connection at exact, chosen moments. It answers one question:
**when the network fails at the worst time, does the app lose a payment, or pay it twice, without anyone noticing?**

> **Result:** my [payments ledger](https://github.com/jesthanpham/payments-ledger) passed 400 seeded runs with 1,200 injected faults:
> **0 lost and 0 duplicated** out of 4,000 transfers. A ledger I broke on purpose was caught under all 4 kinds of fault.

It's a simulation: no real money, and only throwaway databases.

## The problem

An app tells Postgres to save a payment by sending `COMMIT`. Then the connection dies before the answer arrives. Was the payment saved?

The app can't know. If it assumes no and pays again, the customer may pay twice. If it assumes yes, the payment may be lost. The safe way out is to ask again with
the same *idempotency key* (a unique ID for the payment), so the database can tell a retry from a new payment.

That moment lasts a few milliseconds, so killing servers at random rarely hits it. This proxy reads the messages going by and cuts exactly there.

## How it works

```mermaid
flowchart LR
  C[Test client] -- "transfers over HTTP, with retries" --> A[Ledger app]
  A -- "Postgres messages" --> P[faultproxy]
  P --> D[(Postgres)]
  S[Seed] --> F[Fault plan] --> P
  C -- "what it tried and heard" --> K[Checker]
  D -- "what is really stored, read directly" --> K
```

1. A *seed* (just a number) is turned into a *fault plan*, a small file with rules like "at COMMIT number 3, lose the reply".
2. The proxy forwards everything between the app and Postgres, counts what goes by, and breaks the connection when a rule says so.
3. The client writes down each transfer it tried and each answer it got.
4. The checker reads Postgres directly, around the proxy, and compares.

A run fails if a confirmed transfer is missing, a transfer is stored more than once, money left one account and never arrived, or the total changed. A transfer with no
clear answer may be stored zero times or once, never twice.

A run also fails if any transfer never got a clear yes, even after all its retries. Every transfer in these runs is a valid one, so a ledger that is down or refuses everything doesn't pass
just because no money moved.

## The four faults

| Fault | What the proxy does | What the app can't tell |
|---|---|---|
| Lost commit reply | Lets the `COMMIT` happen, drops the reply, closes the connection | It was saved, but the app isn't sure |
| Lost commit request | Closes the connection before the `COMMIT` reaches Postgres | It was not saved. Looks the same as the row above |
| Reset mid-transaction | Closes the connection after the Nth statement in a transaction. An ordinary close, not a forced TCP reset | Whether half the work was saved |
| Late reply | Holds the reply until the app has given up waiting | It was saved, but the app has moved on |

## Results

### The real ledger

Three faults in every run, 10 transfers per run. All numbers are from 2026-12-31, against ledger commit `3199ecd`.

| | One request at a time | 4 clients at once |
|---|---|---|
| Seeded runs passed | 300 of 300 | 100 of 100 |
| Transfers | 3,000 | 1,000 |
| Tries, counting retries | 3,900 | 1,300 |
| **Lost** | **0** | **0** |
| **Duplicated** | **0** | **0** |
| Half stored | 0 | 0 |
| Lost commit replies | 214 | 59 |
| Lost commit requests | 235 | 70 |
| Resets mid-transaction | 231 | 92 |
| Late replies (the app gave up first every time) | 220 | 79 |
| Saved report | [json](results/ledger-1-client.json) | [json](results/ledger-4-clients.json) |

**Can these runs fail at all?** Yes. With `-sabotage` the client retries with a *new* key each time, which throws away the ledger's protection. Then 18 of 20 runs failed,
with 27 transfers paid more than once ([json](results/ledger-sabotage.json)). The other 2 runs drew no fault that saves a payment and hides the answer.

### The broken ledger

A tiny ledger in this repo with one switch per bug. 10 seeds per box, one fault per run ([output](results/matrix.txt)):

| Fault | No bug | Retries carry no key | No transaction around the writes | Failed `COMMIT` reported as success |
|---|---|---|---|---|
| Lost commit reply | 0 of 10 | **10 of 10** | can't happen | 0 of 10 |
| Lost commit request | 0 of 10 | 0 of 10 | can't happen | **10 of 10** |
| Reset mid-transaction | 0 of 10 | 0 of 10 | **7 of 10** | **3 of 10** |
| Late reply | 0 of 10 | **10 of 10** | can't happen | 0 of 10 |

Each number is how often the checker caught a problem. "Can't happen" means that version never sends a `COMMIT`. A number between 0 and 10 means the cut sometimes landed where that bug does no harm.

## Run it

Needs Docker and Go 1.25+. The real ledger is expected next to this folder, in `../payments-ledger`. It's only read, never changed.

```bash
docker compose up -d --wait                             # a throwaway Postgres for the broken ledger
REQUIRE_DB=1 go test ./...                              # without REQUIRE_DB, a missing Postgres only skips tests
go run ./cmd/faultproxy matrix                          # the broken ledger table, about a minute
go run ./cmd/faultproxy ledger -runs 300 -replays 50    # the real ledger, about 10 minutes
go run ./cmd/faultproxy ledger -runs 100 -clients 4 -seed 1001
go run ./cmd/faultproxy ledger -runs 20 -sabotage
```

`go test` covers the proxy, the checker and the broken ledger. It never runs the real ledger. Only the `ledger` command does.

Or redo every number above with one command:

```bash
scripts/results.sh
```

Each run saves its plan, the client's journal and the result in `runs/`. To do one again and compare:

```bash
go run ./cmd/faultproxy replay runs/ledger-1/seed-1
```

To see one lost reply with your own eyes, run `scripts/lost-reply-demo.sh`. psql gets an error, and the row is in Postgres anyway.

## What is repeatable and what isn't

This is reproducible fault injection. The word has limits:

- **Repeatable:** a seed always gives the same plan and the same transfers. With one request at a time, the same fault hits the same transfer. All 160 broken ledger runs and the first 50 real ledger runs were done
  twice and ended the same: same faults, same verdict, and the same answer to every try, in the same order.
- **Not repeatable:** with several clients at once, the same rules fire, but which transfer is hit depends on who gets there first. Those runs show the ledger holds up under mixed
  traffic. They are not exact replays, so a replay of those only compares which rules fired and the totals.
- `COMMIT`s are counted across all connections, because the ledger's connection pool can put any request on any connection. A rule can also be tied to one connection.

## What this doesn't prove

- 400 passing runs are evidence, not a proof. They cover these four faults, on transfers only. The ledger's holds, reversals and withdrawals were not tested here.
- The proxy closes connections the ordinary way. It doesn't force TCP resets, drop single packets, corrupt data or slow the network down.
- A reset stops everything the client sends *after* it got the answer to the Nth statement. If a driver had already sent more without waiting (*pipelining*), those messages may
  have reached Postgres before the cut. The proxy can't call them back.
- Postgres stays up the whole time. Crashes of the app and the database are covered by the ledger's own crash test.
- It speaks to clients in plain text only, and it doesn't spot a `COMMIT` hidden inside a longer string of statements.
- It was run on one Mac with OrbStack (it runs Docker containers), Postgres 17 and the pgjdbc and pgx drivers.

## The code

| Folder | What's in it |
|---|---|
| `internal/pgwire` | Cuts the byte stream into Postgres messages. Tested on recorded psql and pgjdbc traffic |
| `internal/fault` | Counts events, decides when a rule fires, turns seeds into plans |
| `internal/proxy` | The proxy itself |
| `internal/checker` | The client's journal and the comparison with Postgres |
| `internal/brokenledger` | The ledger with bugs to switch on |
| `internal/harness` | Whole runs, against the broken or the real ledger |

One dependency: [pgx](https://github.com/jackc/pgx), a Postgres driver, because Go's standard library doesn't have one. The proxy itself uses only the standard library.
[NOTES.md](NOTES.md) explains why each part is built the way it is.
