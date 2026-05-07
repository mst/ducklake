"""Synthetic DuckLake writer used to reproduce the orphan-reference bug.

Opens a DuckDB session against a DuckLake catalog (Postgres metadata +
local filesystem data), commits N small tables, then starts a large INSERT
that the sidecar proxy kills mid-commit. The cleanup-on-error path inside
DuckLake is what we're testing — if the bug fires it deletes parquets
backing already-committed ducklake_data_file rows.
"""
from __future__ import annotations

import argparse
import logging
import sys

import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stderr,
)
log = logging.getLogger("synthetic-writer")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pg-host", default="localhost")
    p.add_argument("--pg-port", type=int, default=5432)
    p.add_argument("--pg-user", default="ducklake")
    p.add_argument("--pg-password", default="ducklake")
    p.add_argument("--pg-dbname", default="ducklake_test")
    p.add_argument("--data-path", default="/tmp/ducklake_fault_data")
    p.add_argument("--schema", default="fault_test")
    p.add_argument("--committed-tables", type=int, default=2)
    p.add_argument("--committed-rows", type=int, default=50_000)
    p.add_argument("--doomed-rows", type=int, default=5_000_000)
    args = p.parse_args()

    dsn = (
        f"host={args.pg_host} port={args.pg_port} dbname={args.pg_dbname} "
        f"user={args.pg_user} password={args.pg_password}"
    )
    conn = duckdb.connect()
    for ext in ("ducklake", "postgres"):
        conn.execute(f"INSTALL {ext}; LOAD {ext}")
    conn.execute(
        f"ATTACH 'ducklake:postgres:{dsn}' AS lake "
        f"(METADATA_SCHEMA '{args.schema}', DATA_INLINING_ROW_LIMIT 0, "
        f"DATA_PATH '{args.data_path}')"
    )
    conn.execute("CREATE SCHEMA IF NOT EXISTS lake.synth")

    log.info(
        "writing %d committed tables x %d rows then doomed INSERT of %d rows",
        args.committed_tables, args.committed_rows, args.doomed_rows,
    )
    for i in range(args.committed_tables):
        log.info("  -> committed_%d", i)
        conn.execute(
            f"CREATE OR REPLACE TABLE lake.synth.committed_{i} AS "
            f"SELECT i AS id, i * 7 AS payload FROM range({args.committed_rows}) t(i)"
        )

    log.info("starting doomed INSERT — expect connection kill")
    conn.execute("CREATE OR REPLACE TABLE lake.synth.doomed (id BIGINT, payload BIGINT)")
    try:
        conn.execute(
            f"INSERT INTO lake.synth.doomed "
            f"SELECT i, i * 13 FROM range({args.doomed_rows}) t(i)"
        )
    except Exception as exc:
        log.warning("doomed INSERT raised: %s", exc)
        return 0
    log.warning("doomed INSERT finished without kill — repro window missed")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
