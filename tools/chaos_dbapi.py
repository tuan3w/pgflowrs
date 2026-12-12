"""Chaos: pgflowrs.dbapi under concurrent load, random ops and error injection.

Stresses the driver the way a real application does: many connections doing
random reads/writes at once, statements that fail, connections closed and
reopened mid-flight. Any crash, hang, wrong result or leaked connection is a
bug.

Usage:
    python tools/chaos_dbapi.py [--duration S] [--workers N] [--dsn URL]
"""

from __future__ import annotations

import argparse
import datetime
import decimal
import os
import random
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pgflowrs" / "src"))

import pgflowrs.dbapi as pg

DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")

# Values exercised by the chaos workers, one per column type.
VALUES = [
    ("i", "int4", lambda r: r.randint(-1000, 1000)),
    ("n", "numeric", lambda r: decimal.Decimal(r.randint(-10000, 10000)).scaleb(2)),
    ("t", "text", lambda r: "x" * r.randint(0, 20)),
    ("u", "uuid", lambda r: uuid.UUID(int=r.getrandbits(128))),
    (
        "d",
        "date",
        lambda r: (
            datetime.date(2020, 1, 1) + datetime.timedelta(days=r.randint(0, 2000))
        ),
    ),
    (
        "ts",
        "timestamp",
        lambda r: (
            datetime.datetime(2020, 1, 1) + datetime.timedelta(days=r.randint(0, 2000))
        ),
    ),
    ("b", "bytea", lambda r: bytes(r.randrange(256) for _ in range(r.randint(0, 10)))),
    ("j", "jsonb", lambda r: {"k": r.randint(0, 100)}),
]


def _setup(table: str, dsn: str) -> None:
    conn = pg.connect(dsn)
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {table}")
    cols = ", ".join(f"{name} {ddl}" for name, ddl, _ in VALUES)
    cur.execute(f"CREATE TABLE {table} ({cols})")
    conn.commit()
    conn.close()


def _worker(
    worker_id: int, table: str, dsn: str, stop: threading.Event, errors: list
) -> None:
    rng = random.Random(worker_id)
    conn = None
    ops = 0
    try:
        while not stop.is_set():
            try:
                if conn is None:
                    conn = pg.connect(dsn)
                cur = conn.cursor()
                choice = rng.random()
                if choice < 0.5:
                    # INSERT a random row.
                    vals = [gen(rng) for _, _, gen in VALUES]
                    ph = ", ".join(["%s"] * len(vals))
                    cur.execute(f"INSERT INTO {table} VALUES ({ph})", vals)
                    conn.commit()
                elif choice < 0.8:
                    # SELECT a random row.
                    cur.execute(f"SELECT * FROM {table} ORDER BY random() LIMIT 1")
                    cur.fetchone()
                elif choice < 0.9:
                    # A statement that fails: bad SQL.
                    try:
                        cur.execute("SELEC 1")
                        errors.append(f"w{worker_id}: SELEC 1 did not raise")
                    except pg.Error:
                        conn.rollback()
                else:
                    # A type error: bind a str to an int column.
                    try:
                        cur.execute(
                            f"UPDATE {table} SET i = %s WHERE false", ("not-an-int",)
                        )
                        errors.append(f"w{worker_id}: bad bind did not raise")
                    except pg.Error:
                        conn.rollback()
                ops += 1
                # Occasionally drop the connection and reconnect.
                if rng.random() < 0.05:
                    conn.close()
                    conn = None
            except pg.Error as e:
                errors.append(f"w{worker_id}: pg error {e}")
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:  # noqa: BLE001 - a failed rollback must not mask the pg error
                        conn = None
            except Exception as e:  # noqa: BLE001
                errors.append(f"w{worker_id}: unexpected {type(e).__name__}: {e}")
                conn = None
    finally:
        if conn is not None:
            conn.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=float, default=10.0)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--dsn", default=DSN)
    args = ap.parse_args()
    dsn = args.dsn

    table = f"_chaos_{int(time.time())}"
    _setup(table, dsn)

    stop = threading.Event()
    errors: list[str] = []
    threads = []
    for w in range(args.workers):
        t = threading.Thread(
            target=_worker, args=(w, table, dsn, stop, errors), daemon=True
        )
        t.start()
        threads.append(t)

    time.sleep(args.duration)
    stop.set()
    for t in threads:
        t.join(timeout=10)

    # Cleanup.
    try:
        conn = pg.connect(dsn)
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        conn.commit()
        conn.close()
    except pg.Error:
        pass

    if errors:
        print(f"FAIL: {len(errors)} errors")
        for e in errors[:30]:
            print("  ", e)
        return 1
    print(f"OK: {args.duration}s, {args.workers} workers, no errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())
