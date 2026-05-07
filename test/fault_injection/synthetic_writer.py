"""Synthetic DuckLake writer used to reproduce the orphan-reference bug.

Stripped-down stand-in for dbt-duckdb: opens a single DuckDB session against
the local DuckLake catalog (Postgres metadata + LocalStack S3), then commits
a sequence of small ``CREATE TABLE`` snapshots. After committing
``--committed-tables`` snapshots it begins one more long-running INSERT that
the sidecar killer is expected to abort. The cleanup-on-error path inside
DuckDB / DuckLake is what we're trying to provoke — if the bug fires it
deletes parquets backing already-committed ``ducklake_data_file`` rows.

Why no dbt? The bug is in DuckLake's transaction/cleanup logic, not in dbt.
Cutting dbt out of the loop makes the repro deterministic and small.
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


def _attach(
    conn: duckdb.DuckDBPyConnection,
    *,
    pg_host: str,
    pg_port: int,
    pg_user: str,
    pg_password: str,
    pg_dbname: str,
    metadata_schema: str,
    data_path: str,
    s3_endpoint: str,
) -> None:
    for ext in ("ducklake", "postgres", "httpfs", "aws"):
        conn.execute(f"INSTALL {ext}; LOAD {ext}")
    conn.execute(
        f"""
        CREATE OR REPLACE SECRET localstack (
            TYPE S3,
            ENDPOINT '{s3_endpoint}',
            KEY_ID 'test',
            SECRET 'test',
            REGION 'eu-west-1',
            URL_STYLE 'path',
            USE_SSL false
        )
        """
    )
    dsn = (
        f"host={pg_host} port={pg_port} dbname={pg_dbname} "
        f"user={pg_user} password={pg_password}"
    )
    conn.execute(
        f"ATTACH 'ducklake:postgres:{dsn}' AS lake "
        f"(METADATA_SCHEMA '{metadata_schema}', "
        f"META_SCHEMA '{metadata_schema}', "
        f"DATA_INLINING_ROW_LIMIT 0, "
        f"DATA_PATH '{data_path}')"
    )


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--account-id", default="1")
    p.add_argument("--pg-host", default="localhost")
    p.add_argument("--pg-port", type=int, default=5432)
    p.add_argument("--pg-user", default="ducklake")
    p.add_argument("--pg-password", default="ducklake")
    p.add_argument("--pg-dbname", default="ducklake_test")
    p.add_argument("--s3-bucket", default="ducklake-fault-test")
    p.add_argument("--s3-endpoint", default="localhost:4566")
    p.add_argument(
        "--committed-tables",
        type=int,
        default=3,
        help="Number of tables to fully commit before starting the doomed INSERT.",
    )
    p.add_argument(
        "--committed-rows",
        type=int,
        default=50_000,
        help="Rows per committed table (must be > DATA_INLINING_ROW_LIMIT to land on S3).",
    )
    p.add_argument(
        "--doomed-rows",
        type=int,
        default=20_000_000,
        help="Rows in the long INSERT the killer interrupts. Big enough to last seconds.",
    )
    args = p.parse_args()

    schema = f"account_{args.account_id}"
    data_path = f"s3://{args.s3_bucket}/insights/account_id={args.account_id}/"

    conn = duckdb.connect()
    _attach(
        conn,
        pg_host=args.pg_host,
        pg_port=args.pg_port,
        pg_user=args.pg_user,
        pg_password=args.pg_password,
        pg_dbname=args.pg_dbname,
        metadata_schema=schema,
        data_path=data_path,
        s3_endpoint=args.s3_endpoint,
    )
    conn.execute("CREATE SCHEMA IF NOT EXISTS lake.synth")

    log.info(
        "writing %d committed tables x %d rows then a doomed INSERT of %d rows",
        args.committed_tables,
        args.committed_rows,
        args.doomed_rows,
    )

    for i in range(args.committed_tables):
        tname = f"committed_{i}"
        log.info("  -> CREATE TABLE lake.synth.%s (%d rows)", tname, args.committed_rows)
        conn.execute(
            f"CREATE OR REPLACE TABLE lake.synth.{tname} AS "
            f"SELECT i AS id, i * 7 AS payload FROM range({args.committed_rows}) t(i)"
        )

    log.info("starting doomed INSERT — expect connection kill")
    conn.execute(
        "CREATE OR REPLACE TABLE lake.synth.doomed (id BIGINT, payload BIGINT)"
    )
    try:
        conn.execute(
            f"INSERT INTO lake.synth.doomed "
            f"SELECT i, i * 13 FROM range({args.doomed_rows}) t(i)"
        )
    except Exception as exc:
        log.warning("doomed INSERT raised: %s", exc)
        return 0
    log.warning("doomed INSERT finished without being killed — repro window missed")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
