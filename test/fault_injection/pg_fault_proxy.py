"""Postgres proxy that RST-kills the client when a DuckLake data_file commits.

How it works
------------
DuckLake's commit sequence: write parquet → S3, then COMMIT → Postgres.
This proxy sits between DuckLake and Postgres.  It installs an AFTER INSERT
trigger on ducklake_data_file that fires pg_notify on each committed row.
When NOTIFY #N arrives the proxy:

  1. Sets a kill flag.
  2. Drops any server→client chunk currently held in the 50ms buffer window.
  3. RST-closes all active client sockets.

Result: Postgres has committed (ducklake_data_file row exists) but DuckLake
never received the COMMIT ACK → cleanup-on-error deletes the parquet from
S3 → orphan reference.

The 50ms server→client buffer is what makes the timing deterministic: the
NOTIFY arrives through a separate connection in ~1ms; the COMMIT ACK is
buffered for 50ms and dropped if the kill flag fires first.
"""
from __future__ import annotations

import argparse
import logging
import select
import socket
import struct
import sys
import threading
import time

import psycopg2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stderr,
)
log = logging.getLogger("pg-fault-proxy")

_kill_flag = threading.Event()
_active_pairs: list[tuple[socket.socket, socket.socket]] = []
_pairs_lock = threading.Lock()


def _rst_close(sock: socket.socket) -> None:
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


def _pipe_half(
    src: socket.socket,
    dst: socket.socket,
    stop: threading.Event,
    label: str,
    delay_s: float = 0.0,
) -> None:
    src.settimeout(0.02)
    while not stop.is_set() and not _kill_flag.is_set():
        try:
            data = src.recv(65536)
        except socket.timeout:
            continue
        except Exception:
            break
        if not data:
            break
        if delay_s > 0.0:
            # Hold the chunk; drop it if kill fires during the wait.
            if _kill_flag.wait(timeout=delay_s):
                log.warning("kill: %s dropping buffered chunk (%d bytes)", label, len(data))
                stop.set()
                return
        if _kill_flag.is_set():
            log.warning("kill: %s dropping %d bytes", label, len(data))
            break
        try:
            dst.sendall(data)
        except Exception:
            break
    stop.set()


def _handle_conn(client: socket.socket, upstream_host: str, upstream_port: int, srv_delay_s: float) -> None:
    try:
        server = socket.create_connection((upstream_host, upstream_port))
    except Exception as exc:
        log.error("upstream connect failed: %s", exc)
        client.close()
        return

    pair = (client, server)
    with _pairs_lock:
        _active_pairs.append(pair)

    stop = threading.Event()
    t1 = threading.Thread(target=_pipe_half, args=(client, server, stop, "cli→srv"), daemon=True)
    t2 = threading.Thread(target=_pipe_half, args=(server, client, stop, "srv→cli", srv_delay_s), daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    with _pairs_lock:
        try:
            _active_pairs.remove(pair)
        except ValueError:
            pass
    if not _kill_flag.is_set():
        for s in (client, server):
            try:
                s.close()
            except Exception:
                pass


def _notify_listener(host: str, port: int, user: str, password: str, dbname: str, schema: str, kill_after: int) -> None:
    """Install trigger, then LISTEN and RST after kill_after data_file commits."""
    conn = psycopg2.connect(host=host, port=port, user=user, password=password, dbname=dbname)
    conn.autocommit = True
    cur = conn.cursor()

    # Wait for DuckLake to create the schema and data_file table via ATTACH.
    log.info("waiting for %s.ducklake_data_file...", schema)
    for _ in range(600):
        cur.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=%s AND table_name='ducklake_data_file'",
            (schema,),
        )
        if cur.fetchone():
            break
        time.sleep(0.1)
    else:
        log.error("ducklake_data_file never appeared in %s", schema)
        return

    cur.execute(
        f"CREATE OR REPLACE FUNCTION {schema}.notify_file_insert() "
        "RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        "PERFORM pg_notify('ducklake_file_inserted', NEW.data_file_id::text); "
        "RETURN NEW; END; $$"
    )
    cur.execute(f'DROP TRIGGER IF EXISTS trg_notify_file ON "{schema}".ducklake_data_file')
    cur.execute(
        f'CREATE TRIGGER trg_notify_file AFTER INSERT ON "{schema}".ducklake_data_file '
        f"FOR EACH ROW EXECUTE FUNCTION {schema}.notify_file_insert()"
    )
    log.info("trigger installed; LISTEN ducklake_file_inserted (kill after %d)", kill_after)
    cur.execute("LISTEN ducklake_file_inserted")

    count = 0
    while not _kill_flag.is_set():
        if select.select([conn], [], [], 0.05) == ([], [], []):
            continue
        conn.poll()
        while conn.notifies:
            n = conn.notifies.pop(0)
            count += 1
            log.warning("NOTIFY #%d (data_file_id=%s)", count, n.payload)
            if count >= kill_after:
                log.warning("threshold reached — RST kill")
                _kill_flag.set()
                with _pairs_lock:
                    for client, server in list(_active_pairs):
                        _rst_close(client)
                        _rst_close(server)
                    _active_pairs.clear()
                return


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--listen-port", type=int, default=5434)
    p.add_argument("--upstream-host", default="127.0.0.1")
    p.add_argument("--upstream-port", type=int, default=5432)
    p.add_argument("--pg-user", default="ducklake")
    p.add_argument("--pg-password", default="ducklake")
    p.add_argument("--pg-dbname", default="ducklake_test")
    p.add_argument("--schema", default="fault_test")
    p.add_argument("--kill-after-inserts", type=int, default=3,
                   help="N+1 where N = committed tables before the doomed INSERT")
    p.add_argument("--srv-delay-s", type=float, default=0.05,
                   help="Buffer window (s) on server→client path; NOTIFY fires within this window")
    p.add_argument("--timeout", type=float, default=180.0)
    args = p.parse_args()

    threading.Thread(
        target=_notify_listener,
        args=(args.upstream_host, args.upstream_port, args.pg_user,
              args.pg_password, args.pg_dbname, args.schema, args.kill_after_inserts),
        daemon=True,
    ).start()

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", args.listen_port))
    srv.listen(20)
    srv.settimeout(1.0)
    log.info("proxy 127.0.0.1:%d → %s:%d  kill_after=%d  delay=%.3fs",
             args.listen_port, args.upstream_host, args.upstream_port,
             args.kill_after_inserts, args.srv_delay_s)

    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        try:
            client, addr = srv.accept()
        except socket.timeout:
            if _kill_flag.is_set():
                break
            continue
        threading.Thread(
            target=_handle_conn,
            args=(client, args.upstream_host, args.upstream_port, args.srv_delay_s),
            daemon=True,
        ).start()

    if _kill_flag.is_set():
        log.info("done")
        return 0
    log.error("timed out after %.1fs", args.timeout)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
