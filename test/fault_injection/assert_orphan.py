"""Verify the DuckLake catalog is consistent with S3 contents.

For every active row in ``ducklake_data_file``, resolve the full S3 key
(catalog ``data_path`` + schema path + table path + file basename) and
issue a HEAD against the bucket. Exit 1 if any key is missing — that's the
orphan-reference state PR #264 is fixing.

Used by ``make e2e-fault`` to confirm the bug reproduces locally.
"""
from __future__ import annotations

import argparse
import logging
import sys
from typing import Final

import boto3
import psycopg2
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stderr,
)
log = logging.getLogger("assert-orphan")

_S3_PREFIX: Final[str] = "s3://"


def _resolve_prefix(data_path: str, fallback_bucket: str) -> tuple[str, str]:
    """Return (bucket, key_prefix) given a DuckLake ``data_path``."""
    if data_path.startswith(_S3_PREFIX):
        without = data_path[len(_S3_PREFIX) :]
        bucket, _, prefix = without.partition("/")
        return bucket, prefix.rstrip("/")
    return fallback_bucket, data_path.rstrip("/")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--account-id", default="1")
    p.add_argument("--pghost", default="localhost")
    p.add_argument("--pgport", type=int, default=5432)
    p.add_argument("--pguser", default="ducklake")
    p.add_argument("--pgpassword", default="ducklake")
    p.add_argument("--pgdatabase", default="ducklake_test")
    p.add_argument("--bucket", default="ducklake-fault-test")
    p.add_argument("--s3-endpoint", default="http://localhost:4566")
    args = p.parse_args()

    schema = f"account_{args.account_id}"
    conn = psycopg2.connect(
        host=args.pghost,
        port=args.pgport,
        user=args.pguser,
        password=args.pgpassword,
        dbname=args.pgdatabase,
    )
    cur = conn.cursor()

    cur.execute(
        f'SELECT value FROM "{schema}".ducklake_metadata WHERE key = %s',
        ("data_path",),
    )
    row = cur.fetchone()
    if not row:
        log.error("no data_path in %s.ducklake_metadata", schema)
        return 2
    data_path: str = row[0]
    bucket, prefix = _resolve_prefix(data_path, args.bucket)
    log.info("data_path=%s -> bucket=%s prefix=%s", data_path, bucket, prefix)

    cur.execute(
        f"""
        SELECT df.data_file_id,
               df.path        AS file_path,
               df.begin_snapshot,
               t.table_name,
               t.path         AS table_path,
               s.path         AS schema_path
        FROM "{schema}".ducklake_data_file df
        JOIN "{schema}".ducklake_table  t ON t.table_id = df.table_id
        JOIN "{schema}".ducklake_schema s ON s.schema_id = t.schema_id
        WHERE df.end_snapshot IS NULL
          AND t.end_snapshot  IS NULL
          AND s.end_snapshot  IS NULL
        ORDER BY df.data_file_id
        """
    )
    files = cur.fetchall()
    log.info("checking %d active data files", len(files))

    s3 = boto3.client(
        "s3",
        endpoint_url=args.s3_endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="eu-west-1",
    )

    missing: list[tuple[int, str, str]] = []
    for fid, fpath, _begin, tname, tpath, spath in files:
        parts = [
            seg.strip("/") for seg in [prefix, spath, tpath, fpath] if seg
        ]
        key = "/".join(parts)
        try:
            s3.head_object(Bucket=bucket, Key=key)
            status = "OK"
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "?")
            status = f"MISSING[{code}]"
            missing.append((fid, tname, key))
        log.info("file_id=%-4d table=%-32s -> %s  key=%s", fid, tname, status, key)

    if missing:
        log.error("=" * 60)
        log.error("ORPHAN REFERENCES: %d", len(missing))
        for fid, tname, key in missing:
            log.error("  file_id=%s table=%s key=%s", fid, tname, key)
        log.error("=" * 60)
        return 1

    log.info("clean: all %d active files exist in S3", len(files))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
