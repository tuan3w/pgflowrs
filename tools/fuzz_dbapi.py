"""Fuzz: pgflowrs.dbapi vs asyncpg over random values and random SQL.

For every generated value of a PostgreSQL type, insert it through pgflowrs
and read it back through both pgflowrs.dbapi and asyncpg, then compare the
decoded Python values. A divergence is a bug in the asyncpg-consistency
contract (the DBAPI must return what asyncpg returns).

Usage:
    python tools/fuzz_dbapi.py [--rounds N] [--seed S] [--dsn URL]

Requires: asyncpg, pgflowrs (src on sys.path), a reachable PostgreSQL.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import decimal
import os
import random
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pgflowrs" / "src"))

import asyncpg
import pgflowrs.dbapi as pg

DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")

# (type name, DDL type, random-value generator)
TYPES = [
    ("bool", "boolean", lambda r: r.choice([True, False])),
    ("int2", "int2", lambda r: r.randint(-32768, 32767)),
    ("int4", "int4", lambda r: r.randint(-(2**31), 2**31 - 1)),
    ("int8", "int8", lambda r: r.randint(-(2**63), 2**63 - 1)),
    ("float4", "float4", lambda r: r.uniform(-1e6, 1e6)),
    ("float8", "float8", lambda r: r.uniform(-1e15, 1e15)),
    (
        "numeric",
        "numeric",
        lambda r: decimal.Decimal(r.randint(-(10**12), 10**12)).scaleb(
            r.randint(-6, 6)
        ),
    ),
    (
        "text",
        "text",
        lambda r: "".join(
            r.choice("abcXYZ019 \t\n'\"\\%_") for _ in range(r.randint(0, 40))
        ),
    ),
    (
        "varchar",
        "varchar(50)",
        lambda r: "".join(r.choice("abcXYZ019") for _ in range(r.randint(0, 50))),
    ),
    (
        "bytea",
        "bytea",
        lambda r: bytes(r.randrange(256) for _ in range(r.randint(0, 30))),
    ),
    ("uuid", "uuid", lambda r: uuid.UUID(int=r.getrandbits(128))),
    (
        "date",
        "date",
        lambda r: (
            datetime.date(2000, 1, 1) + datetime.timedelta(days=r.randint(0, 20000))
        ),
    ),
    (
        "time",
        "time",
        lambda r: datetime.time(
            r.randrange(24), r.randrange(60), r.randrange(60), r.randrange(1000000)
        ),
    ),
    (
        "timestamp",
        "timestamp",
        lambda r: (
            datetime.datetime(2000, 1, 1)
            + datetime.timedelta(
                days=r.randint(0, 20000),
                hours=r.randrange(24),
                minutes=r.randrange(60),
                seconds=r.randrange(60),
                microseconds=r.randrange(1000000),
            )
        ),
    ),
    (
        "timestamptz",
        "timestamptz",
        lambda r: (
            datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)
            + datetime.timedelta(
                days=r.randint(0, 20000),
                hours=r.randrange(24),
                minutes=r.randrange(60),
                seconds=r.randrange(60),
                microseconds=r.randrange(1000000),
            )
        ),
    ),
    (
        "interval",
        "interval",
        lambda r: datetime.timedelta(
            days=r.randint(-3000, 3000),
            hours=r.randrange(24),
            minutes=r.randrange(60),
            seconds=r.randrange(60),
            microseconds=r.randrange(1000000),
        ),
    ),
    (
        "jsonb",
        "jsonb",
        lambda r: {
            "k": r.randint(0, 100),
            "s": "x" * r.randint(0, 5),
            "l": [r.randint(0, 9) for _ in range(r.randint(0, 3))],
        },
    ),
    ("json", "json", lambda r: {"k": r.randint(0, 100), "s": "x" * r.randint(0, 5)}),
]

ARRAY_TYPES = [
    (
        "int2[]",
        "int2[]",
        lambda r: [r.randint(-32768, 32767) for _ in range(r.randint(0, 5))],
    ),
    (
        "int4[]",
        "int4[]",
        lambda r: [r.randint(-(2**31), 2**31 - 1) for _ in range(r.randint(0, 5))],
    ),
    (
        "int8[]",
        "int8[]",
        lambda r: [r.randint(-(2**63), 2**63 - 1) for _ in range(r.randint(0, 5))],
    ),
    (
        "float4[]",
        "float4[]",
        lambda r: [r.uniform(-1e6, 1e6) for _ in range(r.randint(0, 5))],
    ),
    (
        "float8[]",
        "float8[]",
        lambda r: [r.uniform(-1e15, 1e15) for _ in range(r.randint(0, 5))],
    ),
    (
        "numeric[]",
        "numeric[]",
        lambda r: [
            decimal.Decimal(r.randint(-(10**9), 10**9)) for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "text[]",
        "text[]",
        lambda r: ["x" * r.randint(0, 8) for _ in range(r.randint(0, 5))],
    ),
    (
        "uuid[]",
        "uuid[]",
        lambda r: [uuid.UUID(int=r.getrandbits(128)) for _ in range(r.randint(0, 5))],
    ),
    (
        "date[]",
        "date[]",
        lambda r: [
            datetime.date(2000, 1, 1) + datetime.timedelta(days=r.randint(0, 20000))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "time[]",
        "time[]",
        lambda r: [
            datetime.time(r.randrange(24), r.randrange(60))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "timestamp[]",
        "timestamp[]",
        lambda r: [
            datetime.datetime(2000, 1, 1) + datetime.timedelta(days=r.randint(0, 20000))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "timestamptz[]",
        "timestamptz[]",
        lambda r: [
            datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)
            + datetime.timedelta(days=r.randint(0, 20000))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "interval[]",
        "interval[]",
        lambda r: [
            datetime.timedelta(days=r.randint(-1000, 1000))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "bytea[]",
        "bytea[]",
        lambda r: [
            bytes(r.randrange(256) for _ in range(r.randint(0, 8)))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "jsonb[]",
        "jsonb[]",
        lambda r: [{"k": r.randint(0, 9)} for _ in range(r.randint(0, 5))],
    ),
]

ALL = TYPES + ARRAY_TYPES


def _canon(v):
    """Normalise a decoded value to a comparable form (type-insensitive)."""
    if isinstance(v, decimal.Decimal):
        return ("decimal", str(v.normalize()))
    if isinstance(v, datetime.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(datetime.UTC)
            return ("datetime_utc", v.isoformat())
        return ("datetime", v.isoformat())
    if isinstance(v, datetime.date):
        return ("date", v.isoformat())
    if isinstance(v, datetime.time):
        return ("time", v.isoformat())
    if isinstance(v, datetime.timedelta):
        return ("timedelta", v.total_seconds())
    if isinstance(v, uuid.UUID):
        return ("uuid", str(v))
    if isinstance(v, bytes):
        return ("bytes", v.hex())
    if isinstance(v, list):
        return ("list", [_canon(x) for x in v])
    if isinstance(v, dict):
        return ("dict", {k: _canon(x) for k, x in sorted(v.items())})
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, int):
        return ("int", v)
    if isinstance(v, float):
        return ("float", round(v, 6))
    if v is None:
        return ("none", None)
    return ("str", str(v))


def _type_name(v):
    return type(v).__name__


async def fuzz_rounds(rounds: int, seed: int, dsn: str) -> list[str]:
    rng = random.Random(seed)
    failures: list[str] = []
    pg_conn = pg.connect(dsn)
    ap_conn = await asyncpg.connect(dsn)
    try:
        for i in range(rounds):
            # Pick a random subset of types for this round.
            chosen = rng.sample(ALL, k=rng.randint(3, min(8, len(ALL))))
            cols = ", ".join(f"c{j} {ddl}" for j, (_, ddl, _) in enumerate(chosen))
            table = f"_fuzz_{seed}_{i}"
            pg_cur = pg_conn.cursor()
            pg_cur.execute(f"DROP TABLE IF EXISTS {table}")
            pg_cur.execute(f"CREATE TABLE {table} ({cols})")
            pg_conn.commit()

            values = [gen(rng) for (_, _, gen) in chosen]
            # Insert through pgflowrs (pyformat %s).
            placeholders = ", ".join(["%s"] * len(values))
            pg_cur.execute(f"INSERT INTO {table} VALUES ({placeholders})", values)
            pg_conn.commit()

            # Read through both drivers.
            pg_cur.execute(f"SELECT * FROM {table}")
            pg_row = list(pg_cur.fetchone())
            ap_row = await ap_conn.fetchrow(f"SELECT * FROM {table}")
            ap_vals = [ap_row[k] for k in ap_row]

            for j, ((name, _, _), pv, av) in enumerate(zip(chosen, pg_row, ap_vals)):
                # JSON/JSONB is the one intentional divergence: asyncpg returns
                # the raw text, pgflowrs (like psycopg2, the PEP 249 reference)
                # returns the parsed object. Compare them by re-serialising.
                if name in ("json", "jsonb", "jsonb[]", "json[]"):
                    import json as _json

                    def _parse_json(v):
                        if isinstance(v, str):
                            return _json.loads(v)
                        if isinstance(v, list):
                            return [_parse_json(x) for x in v]
                        return v

                    pg_c = _canon(pv)
                    ap_c = _canon(_parse_json(av))
                    if pg_c != ap_c:
                        failures.append(
                            f"round {i} col {name}: pgflowrs {type(pv).__name__} {pv!r} "
                            f"!= asyncpg(parsed) {av!r}"
                        )
                    continue
                pc, ac = _canon(pv), _canon(av)
                if pc != ac:
                    failures.append(
                        f"round {i} col {name}: pgflowrs {type(pv).__name__} {pv!r} "
                        f"!= asyncpg {type(av).__name__} {av!r}"
                    )
                # Type-surface check: the Python type must match asyncpg's.
                if _type_name(pv) != _type_name(av):
                    failures.append(
                        f"round {i} col {name}: type pgflowrs={_type_name(pv)} "
                        f"asyncpg={_type_name(av)}"
                    )

            pg_cur.execute(f"DROP TABLE {table}")
            pg_conn.commit()
    finally:
        pg_conn.close()
        await ap_conn.close()
    return failures


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=50)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--dsn", default=DSN)
    args = ap.parse_args()
    failures = asyncio.run(fuzz_rounds(args.rounds, args.seed, args.dsn))
    if failures:
        print(f"FAIL: {len(failures)} divergences")
        for f in failures[:40]:
            print("  ", f)
        return 1
    print(f"OK: {args.rounds} rounds, no divergences")
    return 0


if __name__ == "__main__":
    sys.exit(main())
