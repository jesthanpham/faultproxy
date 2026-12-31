#!/bin/bash
# Shows one lost commit reply: the client gets an error, yet the row is in Postgres.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --wait 2>/dev/null
go build -o bin/faultproxy ./cmd/faultproxy
sql() { docker compose exec -T db psql -U lab lab "$@"; }
sql -qc "DROP TABLE IF EXISTS demo" -c "CREATE TABLE demo (note text)" 2>/dev/null

bin/faultproxy proxy -quiet -lose-commit-reply 2 &
trap 'kill $! 2>/dev/null' EXIT
sleep 1

echo; echo "== Two payments through the proxy. It drops the reply to the 2nd COMMIT."
sql -h host.docker.internal -p 6543 -e <<'SQL' || true
BEGIN;
INSERT INTO demo VALUES ('payment 1');
COMMIT;
BEGIN;
INSERT INTO demo VALUES ('payment 2');
COMMIT;
SQL
echo; echo "== What Postgres really has, asked directly:"
sql -c "TABLE demo"
