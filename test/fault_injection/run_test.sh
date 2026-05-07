#!/usr/bin/env bash
# Reproduce the DuckLake orphan-reference bug:
# TCP RST between Postgres COMMIT and DuckLake receiving the ACK causes
# cleanup-on-error to delete an already-committed parquet from S3.
# Exit 0 = bug reproduced (orphan found). Exit 1 = not reproduced.
set -euo pipefail

ACCOUNT_ID=1
PROXY_PORT=5434
COMMITTED_TABLES=2
KILL_AFTER=$((COMMITTED_TABLES + 1))
S3="AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=eu-west-1"
PROXY_LOG=$(mktemp)

trap 'docker compose down -v --remove-orphans 2>/dev/null || true' EXIT

docker compose up -d
until docker compose exec -T postgres pg_isready -U ducklake -d ducklake_test >/dev/null 2>&1; do sleep 1; done
sleep 5  # wait for LocalStack S3

env $S3 aws --endpoint-url http://localhost:4566 s3 mb s3://ducklake-fault-test 2>/dev/null || true

python pg_fault_proxy.py \
    --listen-port "$PROXY_PORT" --schema "account_${ACCOUNT_ID}" \
    --kill-after-inserts "$KILL_AFTER" >"$PROXY_LOG" 2>&1 &
PROXY_PID=$!
sleep 1

env $S3 python synthetic_writer.py \
    --account-id "$ACCOUNT_ID" --pg-port "$PROXY_PORT" \
    --committed-tables "$COMMITTED_TABLES" --doomed-rows 5000000 || true

wait "$PROXY_PID" || true
tail -10 "$PROXY_LOG"

if env $S3 python assert_orphan.py --account-id "$ACCOUNT_ID"; then
    echo "FAIL: no orphan — bug not reproduced"; exit 1
else
    echo "PASS: orphan confirmed"; exit 0
fi
