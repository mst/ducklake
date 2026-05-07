"""Verify the DuckLake catalog is consistent with local parquet files.

For every active row in ducklake_data_file, resolve the full local path
and check it exists on disk. Exit 1 if any are missing — that's the
orphan-reference state this test is designed to catch.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys

import psycopg2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stderr,
)
log = logging.getLogger("assert-orphan")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pghost", default="localhost")
    p.add_argument("--pgport", type=int, default=5432)
    p.add_argument("--pguser", default="ducklake")
    p.add_argument("--pgpassword", default="ducklake")
    p.add_argument("--pgdatabase", default="ducklake_test")
    p.add_argument("--schema", default="fault_test")
    args = p.parse_args()

    conn = psycopg2.connect(
        host=args.pghost, port=args.pgport,
        user=args.pguser, password=args.pgpassword, dbname=args.pgdatabase,
    )
    cur = conn.cursor()

    cur.execute(
        f'SELECT value FROM "{args.schema}".ducklake_metadata WHERE key = %s',
        ("data_path",),
    )
    row = cur.fetchone()
    if not row:
        log.error("no data_path in %s.ducklake_metadata", args.schema)
        return 2
    data_path: str = row[0].rstrip("/")

    cur.execute(
        f"""
        SELECT df.data_file_id, t.table_name,
               s.path AS schema_path, t.path AS table_path, df.path AS file_path
        FROM "{args.schema}".ducklake_data_file df
        JOIN "{args.schema}".ducklake_table  t ON t.table_id  = df.table_id
        JOIN "{args.schema}".ducklake_schema s ON s.schema_id = t.schema_id
        WHERE df.end_snapshot IS NULL
          AND t.end_snapshot  IS NULL
          AND s.end_snapshot  IS NULL
        ORDER BY df.data_file_id
        """
    )
    files = cur.fetchall()
    log.info("checking %d active data files", len(files))

    missing = []
    for fid, tname, spath, tpath, fpath in files:
        full = os.path.join(data_path, spath.strip("/"), tpath.strip("/"), fpath.strip("/"))
        exists = os.path.exists(full)
        log.info("file_id=%-4d table=%-20s -> %s", fid, tname, "OK" if exists else f"MISSING  {full}")
        if not exists:
            missing.append((fid, tname, full))

    if missing:
        log.error("=" * 60)
        log.error("ORPHAN REFERENCES: %d", len(missing))
        for fid, tname, path in missing:
            log.error("  file_id=%s table=%s path=%s", fid, tname, path)
        log.error("=" * 60)
        return 1

    log.info("clean: all %d active files exist on disk", len(files))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
