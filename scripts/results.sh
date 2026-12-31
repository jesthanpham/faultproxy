#!/bin/bash
# Redoes every run the README quotes and rewrites results/. Takes about 15 minutes. Needs Docker and Go.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/faultproxy ./cmd/faultproxy
docker compose up -d --wait
REQUIRE_DB=1 go test -race -count=1 ./...
bin/faultproxy matrix | tee results/matrix.txt
bin/faultproxy ledger -sabotage -runs 20 -summary results/ledger-sabotage.json
bin/faultproxy ledger -runs 300 -replays 50 -summary results/ledger-1-client.json
bin/faultproxy ledger -runs 100 -clients 4 -seed 1001 -summary results/ledger-4-clients.json
