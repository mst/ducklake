#!/usr/bin/env bash
# Reproduce the DuckLake orphan-reference bug:
# TCP RST between Postgres COMMIT and DuckLake receiving the ACK causes
# cleanup-on-error to delete an already-committed parquet from disk.
# Exit 0 = bug reproduced (orphan found). Exit 1 = not reproduced.
set -euo pipefail

SCHEMA=fault_test
PROXY_PORT=5434
COMMITTED_TABLES=2
KILL_AFTER=$((COMMITTED_TABLES + 1))
DATA_PATH=/tmp/ducklake_fault_data
PROXY_LOG=$(mktemp)

trap 'docker compose down -v --remove-orphans 2>/dev/null || true; rm -rf "$DATA_PATH"' EXIT

rm -rf "$DATA_PATH" && mkdir -p "$DATA_PATH"

docker compose up -d
until docker compose exec -T postgres pg_isready -U ducklake -d ducklake_test >/dev/null 2>&1; do sleep 1; done

python pg_fault_proxy.py \
    --listen-port "$PROXY_PORT" --schema "$SCHEMA" \
    --kill-after-inserts "$KILL_AFTER" >"$PROXY_LOG" 2>&1 &
PROXY_PID=$!
sleep 1

python synthetic_writer.py \
    --pg-port "$PROXY_PORT" --schema "$SCHEMA" --data-path "$DATA_PATH" \
    --committed-tables "$COMMITTED_TABLES" --doomed-rows 5000000 || true

wait "$PROXY_PID" || true
tail -10 "$PROXY_LOG"

if python assert_orphan.py --schema "$SCHEMA"; then
    echo "FAIL: no orphan — bug not reproduced"; exit 1
else
    echo "PASS: orphan confirmed"; exit 0
fi
