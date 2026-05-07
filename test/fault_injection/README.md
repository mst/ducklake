# Fault-injection test: orphan-reference bug

Reproduces the DuckLake orphan-reference bug that occurs when a TCP connection
is reset (RST) between Postgres committing a `ducklake_data_file` row and
DuckLake receiving the COMMIT acknowledgement.

## The bug

DuckLake's commit sequence:

1. Write parquet → S3
2. `INSERT INTO ducklake_data_file …` → Postgres
3. `COMMIT` → Postgres
4. Postgres sends COMMIT ACK → DuckLake

If the TCP connection is RST between steps 3 and 4 (e.g. Aurora failover,
network partition), DuckLake receives "server closed the connection
unexpectedly" with no indication of whether the commit succeeded.

DuckLake's cleanup-on-error then **deletes the parquet from S3** while the
`ducklake_data_file` row (written in step 2) remains in Postgres with
`end_snapshot IS NULL`. Any subsequent `ATTACH` that reads that row will fail
with a missing-file error — an orphan reference.

## How the test works

```
pg_fault_proxy.py  ←── DuckLake writer (synthetic_writer.py)
        │
        │  forwards all traffic normally
        ↓
   Postgres :5432
        │
        │  AFTER INSERT trigger on ducklake_data_file
        │  → pg_notify('ducklake_file_inserted', …)
        ↓
pg_fault_proxy (notify listener connection)
        │
        │  on N-th NOTIFY: set kill flag, RST-close all connections,
        │  drop the buffered COMMIT ACK (50ms server→client buffer)
```

The proxy holds each server→client chunk for 50ms. The NOTIFY arrives ~1ms
after commit, fires the kill flag, and the COMMIT ACK is dropped from the
buffer before DuckLake can read it. DuckLake's cleanup-on-error deletes the
parquet; the catalog row survives.

`assert_orphan.py` then queries `ducklake_data_file WHERE end_snapshot IS NULL`
and HEAD-checks each S3 key. Exit 1 = orphan found = bug reproduced.

## Requirements

- Docker
- Python 3.11+
- `pip install -r requirements.txt`

## Running

```bash
cd test/fault_injection
bash run_test.sh
```

Expected output (bug present):

```
==> verifying catalog vs S3
ERROR ORPHAN REFERENCES: 1
  file_id=2 table=doomed key=…
PASS: orphan reference confirmed — bug reproduced
```

Exit 0 = bug reproduced (test passes as a regression detector).  
Exit 1 = no orphan found (either bug is fixed or repro window was missed).

## Fix

Before deleting any parquet in cleanup-on-error, reconnect to Postgres and
check whether the corresponding `ducklake_data_file` row exists with
`end_snapshot IS NULL`. If it does, the COMMIT succeeded — skip the deletion.
