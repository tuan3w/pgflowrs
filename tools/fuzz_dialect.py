"""Fuzz: the SQLAlchemy dialect round-trip vs asyncpg+SQLAlchemy.

Builds a table with random columns, inserts random values through the pgflowrs
dialect, reads them back through both the pgflowrs dialect and the asyncpg
dialect, and compares the ORM-visible values. A divergence is a bug in the
dialect's type surface.

Usage:
    python tools/fuzz_dialect.py [--rounds N] [--seed S] [--dsn URL]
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
from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Integer,
    Interval,
    LargeBinary,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    Text,
    Time,
    Uuid,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")

# (column name, SQLAlchemy type, random-value generator)
COLUMNS = [
    ("c_bool", Boolean, lambda r: r.choice([True, False])),
    ("c_int2", SmallInteger, lambda r: r.randint(-32768, 32767)),
    ("c_int4", Integer, lambda r: r.randint(-(2**31), 2**31 - 1)),
    ("c_int8", BigInteger, lambda r: r.randint(-(2**63), 2**63 - 1)),
    ("c_float4", Float, lambda r: round(r.uniform(-1e6, 1e6), 4)),
    (
        "c_numeric",
        Numeric,
        lambda r: decimal.Decimal(r.randint(-(10**9), 10**9)).scaleb(4),
    ),
    (
        "c_text",
        Text,
        lambda r: "".join(
            r.choice("abcXYZ019 \t\n'\"") for _ in range(r.randint(0, 30))
        ),
    ),
    (
        "c_varchar",
        String(40),
        lambda r: "".join(r.choice("abcXYZ019") for _ in range(r.randint(0, 40))),
    ),
    (
        "c_bytea",
        LargeBinary,
        lambda r: bytes(r.randrange(256) for _ in range(r.randint(0, 20))),
    ),
    ("c_uuid", Uuid, lambda r: uuid.UUID(int=r.getrandbits(128))),
    (
        "c_date",
        Date,
        lambda r: (
            datetime.date(2000, 1, 1) + datetime.timedelta(days=r.randint(0, 20000))
        ),
    ),
    (
        "c_time",
        Time,
        lambda r: datetime.time(r.randrange(24), r.randrange(60), r.randrange(60)),
    ),
    (
        "c_ts",
        DateTime,
        lambda r: (
            datetime.datetime(2000, 1, 1)
            + datetime.timedelta(
                days=r.randint(0, 20000),
                hours=r.randrange(24),
                minutes=r.randrange(60),
                seconds=r.randrange(60),
            )
        ),
    ),
    (
        "c_tstz",
        DateTime(timezone=True),
        lambda r: (
            datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)
            + datetime.timedelta(
                days=r.randint(0, 20000),
                hours=r.randrange(24),
                minutes=r.randrange(60),
                seconds=r.randrange(60),
            )
        ),
    ),
    (
        "c_interval",
        Interval,
        lambda r: datetime.timedelta(
            days=r.randint(-1000, 1000), hours=r.randrange(24), minutes=r.randrange(60)
        ),
    ),
    ("c_json", JSON, lambda r: {"k": r.randint(0, 100), "s": "x" * r.randint(0, 5)}),
    (
        "c_jsonb",
        JSONB,
        lambda r: {
            "k": r.randint(0, 100),
            "l": [r.randint(0, 9) for _ in range(r.randint(0, 3))],
        },
    ),
    (
        "c_int4_arr",
        ARRAY(Integer),
        lambda r: [r.randint(-1000, 1000) for _ in range(r.randint(0, 5))],
    ),
    (
        "c_numeric_arr",
        ARRAY(Numeric),
        lambda r: [
            decimal.Decimal(r.randint(-1000, 1000)) for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "c_text_arr",
        ARRAY(Text),
        lambda r: ["x" * r.randint(0, 6) for _ in range(r.randint(0, 5))],
    ),
    (
        "c_uuid_arr",
        ARRAY(Uuid),
        lambda r: [uuid.UUID(int=r.getrandbits(128)) for _ in range(r.randint(0, 5))],
    ),
    (
        "c_date_arr",
        ARRAY(Date),
        lambda r: [
            datetime.date(2000, 1, 1) + datetime.timedelta(days=r.randint(0, 20000))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "c_ts_arr",
        ARRAY(DateTime),
        lambda r: [
            datetime.datetime(2000, 1, 1) + datetime.timedelta(days=r.randint(0, 20000))
            for _ in range(r.randint(0, 5))
        ],
    ),
    (
        "c_tstz_arr",
        ARRAY(DateTime(timezone=True)),
        lambda r: [
            datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)
            + datetime.timedelta(days=r.randint(0, 20000))
            for _ in range(r.randint(0, 5))
        ],
    ),
]


def _canon(v):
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


async def _oracle_round(table: str, dsn: str) -> dict:
    """Read the table through asyncpg+SQLAlchemy (the reference surface)."""
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(f"SELECT * FROM {table}")
        if not rows:
            return {}
        row = rows[0]
        return {k: row[k] for k in row}
    finally:
        await conn.close()


def fuzz_rounds(rounds: int, seed: int, dsn: str) -> list[str]:
    rng = random.Random(seed)
    failures: list[str] = []
    pg_url = dsn.replace("postgresql://", "postgresql+pgflowrs://")
    eng = create_engine(pg_url)
    meta = MetaData()
    try:
        for i in range(rounds):
            chosen = rng.sample(COLUMNS, k=rng.randint(4, min(10, len(COLUMNS))))
            table = f"_dfuzz_{seed}_{i}"
            tbl = Table(table, meta, *[Column(n, t) for n, t, _ in chosen], schema=None)
            meta.create_all(eng, tables=[tbl])
            values = {name: gen(rng) for name, _, gen in chosen}
            with eng.begin() as conn:
                conn.execute(tbl.insert().values(**values))
            with eng.connect() as conn:
                row = conn.execute(tbl.select()).first()
            oracle = asyncio.run(_oracle_round(table, dsn))
            for name, _, _ in chosen:
                pv = row._mapping[name]
                av = oracle.get(name)
                # JSON is the one intentional divergence (asyncpg str vs parsed).
                if name in ("c_json", "c_jsonb"):
                    import json as _json

                    ap = _json.loads(av) if isinstance(av, str) else av
                    if _canon(pv) != _canon(ap):
                        failures.append(
                            f"round {i} {name}: pgflowrs {pv!r} != asyncpg {av!r}"
                        )
                    continue
                if _canon(pv) != _canon(av):
                    failures.append(
                        f"round {i} {name}: pgflowrs {pv!r} != asyncpg {av!r}"
                    )
            with eng.begin() as conn:
                conn.execute(text(f"DROP TABLE {table}"))
            meta.drop_all(eng, tables=[tbl], checkfirst=True)
    finally:
        eng.dispose()
    return failures


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=30)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--dsn", default=DSN)
    args = ap.parse_args()
    failures = fuzz_rounds(args.rounds, args.seed, args.dsn)
    if failures:
        print(f"FAIL: {len(failures)} divergences")
        for f in failures[:40]:
            print("  ", f)
        return 1
    print(f"OK: {args.rounds} rounds, no divergences")
    return 0


if __name__ == "__main__":
    sys.exit(main())
