#!/usr/bin/env bash
# Reproduce the DuckLake orphan-reference bug caused by a TCP RST mid-COMMIT.
#
# The test passes when assert_orphan.py exits 1 (orphan found), which confirms
# the bug is present. Flip the logic once the fix lands: the test should then
# pass only when assert_orphan exits 0 (catalog and S3 are consistent).
#
# Requires: Docker, Python 3.11+, pip install -r requirements.txt
set -euo pipefail

ACCOUNT_ID=1
PG_DB=ducklake_test
BUCKET=ducklake-fault-test
PROXY_PORT=5434
COMMITTED_TABLES=2
COMMITTED_ROWS=50000
DOOMED_ROWS=5000000
KILL_AFTER=$((COMMITTED_TABLES + 1))
PROXY_LOG=$(mktemp)

cleanup() {
    docker compose down -v --remove-orphans 2>/dev/null || true
}
trap cleanup EXIT

echo "==> starting infrastructure"
docker compose up -d postgres localstack
until docker compose exec -T postgres pg_isready -U ducklake -d "$PG_DB" >/dev/null 2>&1; do sleep 1; done
sleep 5  # LocalStack S3 init

echo "==> starting fault proxy on port $PROXY_PORT (kill after $KILL_AFTER data_file inserts)"
python pg_fault_proxy.py \
    --listen-port "$PROXY_PORT" \
    --upstream-host 127.0.0.1 \
    --upstream-port 5432 \
    --pg-dbname "$PG_DB" \
    --schema "account_${ACCOUNT_ID}" \
    --kill-after-inserts "$KILL_AFTER" \
    --srv-delay-s 0.05 >"$PROXY_LOG" 2>&1 &
PROXY_PID=$!
sleep 1

echo "==> running synthetic writer (expected to fail mid-commit)"
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
AWS_DEFAULT_REGION=eu-west-1 \
python synthetic_writer.py \
    --account-id "$ACCOUNT_ID" \
    --pg-host 127.0.0.1 \
    --pg-port "$PROXY_PORT" \
    --pg-dbname "$PG_DB" \
    --s3-bucket "$BUCKET" \
    --s3-endpoint localhost:4566 \
    --committed-tables "$COMMITTED_TABLES" \
    --committed-rows "$COMMITTED_ROWS" \
    --doomed-rows "$DOOMED_ROWS" || true

wait "$PROXY_PID" || true

echo "==> proxy log:"
tail -15 "$PROXY_LOG"

echo "==> verifying catalog vs S3"
if AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
   python assert_orphan.py \
       --account-id "$ACCOUNT_ID" \
       --pgdatabase "$PG_DB" \
       --bucket "$BUCKET" \
       --s3-endpoint http://localhost:4566; then
    echo "FAIL: no orphan references — bug did NOT reproduce"
    exit 1
else
    echo "PASS: orphan reference confirmed — bug reproduced"
    exit 0
fi
