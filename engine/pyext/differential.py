"""Differential check of the native record builder (``pgflowrs_native``) against the
pure-Python decoders, on both reply shapes the engine sends: rows and columns.

    PYTHONPATH=pgflowrs/src:<dir with pgflowrs_native.abi3.so> PGFLOWRS_LIB=<libsqlahydrate.so> \
        python engine/pyext/differential.py postgresql://user:password@host:port/database

One table covers every cell kind the builder has a native path for (float with NaN and
infinities, numeric with NaN, dates at year 1 and 9999, timestamps with and without
offsets, +05:30 offsets, enums and enum arrays, jsonb with escapes and numbers beyond 64
bits, NULL / empty / 2-D arrays, unicode text) and the same prepared statements are
sent in five modes, each answering the same questions with the same data:

    py-rows     no builder, the engine sends rows        (the reference)
    py-cols     no builder, the engine sends columns
    nat-rows    the builder, the engine sends rows
    nat-cols    the builder, the engine sends columns for every result
    nat-6       the builder, columns above six rows (what a statement does by itself)

for result sizes around the row-count crossover, empty and one-row results, projections
(one column, a few) and a result the builder must hand back (a number beyond 64 bits,
an infinite timestamp): every mode must return the same records - equal values of the
same types (NaN equal to NaN), the same record class and fields, the same UUID /
tzinfo details - or raise the same error. The builder must actually have built the
records in the ``nat-*`` modes except for the replies it is documented to decline.
"""

from __future__ import annotations

import asyncio
import datetime
import decimal
import math
import sys
import uuid
from typing import Any

import sqlalchemy as sa
from sqlalchemy import ARRAY, Enum, Uuid, bindparam, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

from sqlalchemy.dialects import registry

from pgflowrs import _native, asyncapi
from pgflowrs.prepared import _COLS_SHIFT, _COLUMNAR, PreparedQuery


registry.register("postgresql.pgflowrs_async", "pgflowrs.sqlalchemy_pgflowrs", "dialect_async")


class Base(DeclarativeBase):
    pass


class Mood(__import__("enum").Enum):
    happy = "happy"
    sad = "sad"
    odd = 'od"d,\\ é'


def _labels(members: Any) -> list[str]:
    return [member.value for member in members]


class Cell(Base):
    __tablename__ = "native_diff_cell"
    id = mapped_column(sa.Integer, primary_key=True)
    small = mapped_column(sa.SmallInteger)
    big = mapped_column(sa.BigInteger)
    f8 = mapped_column(sa.Float)
    f4 = mapped_column(sa.REAL)
    num = mapped_column(sa.Numeric)
    num2 = mapped_column(sa.Numeric(12, 2))
    flag = mapped_column(sa.Boolean)
    word = mapped_column(sa.String)
    note = mapped_column(sa.Text)
    ident = mapped_column(Uuid)
    born = mapped_column(sa.Date)
    at = mapped_column(sa.DateTime)
    atz = mapped_column(sa.DateTime(timezone=True))
    clock = mapped_column(sa.Time)
    mood = mapped_column(Enum(Mood, name="native_diff_mood", values_callable=_labels))
    moods = mapped_column(
        ARRAY(Enum(Mood, name="native_diff_mood", create_type=False, values_callable=_labels))
    )
    doc = mapped_column(JSONB)
    ints = mapped_column(ARRAY(sa.Integer))
    ints2 = mapped_column(ARRAY(sa.Integer, dimensions=2))
    words = mapped_column(ARRAY(sa.String))
    floats = mapped_column(ARRAY(sa.Float))
    dates = mapped_column(ARRAY(sa.Date))
    raw = mapped_column(sa.LargeBinary)
    span = mapped_column(sa.Interval)


class Rare(Base):
    """Values the builder or the Python decoders may decline or raise on."""

    __tablename__ = "native_diff_rare"
    id = mapped_column(sa.Integer, primary_key=True)
    at = mapped_column(sa.DateTime)
    atz = mapped_column(sa.DateTime(timezone=True))
    born = mapped_column(sa.Date)
    doc = mapped_column(JSONB)
    num = mapped_column(sa.Numeric)


SPECIAL = [
    # id, column -> SQL literal
    {"f8": "'NaN'", "f4": "'NaN'", "num": "'NaN'", "born": "'0001-01-01'",
     "at": "'0001-01-01 00:00:00'", "atz": "'0001-01-01 00:00:00+00'",
     "clock": "'00:00:00'"},
    {"f8": "'Infinity'", "f4": "'-Infinity'", "num": "'Infinity'", "born": "'9999-12-31'",
     "at": "'9999-12-31 23:59:59.999999'", "atz": "'9999-12-31 23:59:59.999999+00'",
     "clock": "'23:59:59.999999'"},
    {"f8": "'-Infinity'", "f4": "'Infinity'", "num": "'-Infinity'",
     "atz": "'2024-01-27 19:55:50.5+05:30'", "at": "'2024-01-27 19:55:50.000001'",
     "clock": "'08:23:52.000123'"},
    {"atz": "'2024-01-27 19:55:50-03:30'", "num": "'-0.000000000000000000001'",
     "num2": "'-0.00'", "f8": "'-0'", "born": "'2024-02-29'"},
    {"doc": "'{\"a\\\"b\\\\c\\u00e9\": \"line\\nbreak \\ud83d\\ude00 tab\\t\", \"n\": [1, 2.5, null, true, false]}'",
     "word": "E'quote\" back\\\\ new\\nline'", "note": "'caf\u00e9 \U0001f600 \u2713'"},
    {"doc": "'{\"big\": 123456789012345678901234567890, \"neg\": -9223372036854775808, \"u64\": 18446744073709551615, \"f\": 1.5e300, \"e\": []}'"},
    {"doc": "'[]'", "ints": "'{}'", "moods": "'{}'", "words": "'{}'", "floats": "'{}'"},
    {"doc": "'null'", "ints": "NULL", "moods": "'{happy,NULL,sad}'",
     "words": "'{\"a,b\",NULL,\"\\\"q\\\"\",\"\"}'", "floats": "'{NaN,Infinity,-Infinity,1.5,NULL}'"},
    {"ints2": "'{{1,2},{3,NULL}}'", "moods": "'{\"od\\\"d,\\\\ \u00e9\",happy}'",
     "dates": "'{0001-01-01,9999-12-31,NULL}'", "ints": "'{-2147483648,2147483647}'"},
    {"big": "-9223372036854775808", "small": "-32768", "raw": "'\\x00ff10'",
     "span": "'1 year 2 mons 3 days 04:05:06.789'"},
    {"big": "9223372036854775807", "small": "32767", "raw": "''", "flag": "false"},
]

COLUMNS = [c.name for c in Cell.__table__.columns]
SIZES = (0, 1, 2, 5, 6, 7, 8, 20, 100, 120)


def _same(a: Any, b: Any, path: str = "") -> str | None:
    """The first difference between two values (type and value), ``None`` if none."""
    if a.__class__ is not b.__class__:
        return f"{path}: type {a.__class__!r} != {b.__class__!r}"
    if isinstance(a, float):
        if math.isnan(a) and math.isnan(b):
            return None
        if a != b or math.copysign(1, a) != math.copysign(1, b):
            return f"{path}: {a!r} != {b!r}"
        return None
    if hasattr(a, "_fields") and isinstance(a, tuple):
        if a._fields != b._fields:
            return f"{path}: fields {a._fields} != {b._fields}"
        for name, x, y in zip(a._fields, a, b):
            diff = _same(x, y, f"{path}.{name}")
            if diff:
                return diff
        return None
    if isinstance(a, (list, tuple)):
        if len(a) != len(b):
            return f"{path}: length {len(a)} != {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            diff = _same(x, y, f"{path}[{i}]")
            if diff:
                return diff
        return None
    if isinstance(a, dict):
        if list(a) != list(b):
            return f"{path}: keys {list(a)} != {list(b)}"
        for k in a:
            diff = _same(a[k], b[k], f"{path}[{k!r}]")
            if diff:
                return diff
        return None
    if isinstance(a, decimal.Decimal):
        if str(a) != str(b) or a.as_tuple() != b.as_tuple():
            return f"{path}: decimal {a!r} != {b!r}"
        return None
    if a != b:
        return f"{path}: {a!r} != {b!r}"
    if isinstance(a, uuid.UUID) and (a.int != b.int or a.is_safe != b.is_safe or str(a) != str(b)):
        return f"{path}: uuid {a!r} != {b!r}"
    if isinstance(a, (datetime.datetime, datetime.time)):
        if a.tzinfo != b.tzinfo or a.utcoffset() != b.utcoffset() or a.fold != b.fold:
            return f"{path}: tz {a.tzinfo!r} != {b.tzinfo!r}"
    return None


MODES = ("py-rows", "py-cols", "nat-rows", "nat-cols", "nat-6")
engaged: dict[str, bool] = {}


def _hook() -> None:
    original = asyncapi._ConnState._parse

    def parse(self: Any, raw: Any, native: Any = None) -> Any:
        out = original(self, raw, native)
        engaged["native"] = isinstance(out, dict) and "records" in out
        engaged["asked"] = native is not None
        return out

    asyncapi._ConnState._parse = parse


def _set_mode(query: PreparedQuery, mode: str) -> None:
    sig = next(iter(query._by_sig))
    layout = query._by_sig[sig]
    if mode.startswith("py"):
        query._native = None
        query._native_ok = False
    else:
        query._native_ok = True
        query._native = layout.native
    if mode.endswith("rows"):
        query._sig = sig
    elif mode.endswith("cols"):
        query._sig = sig | _COLUMNAR | (0 << _COLS_SHIFT)
    else:
        query._sig = sig | _COLUMNAR | (6 << _COLS_SHIFT)


async def _run(query: PreparedQuery, n: int) -> Any:
    try:
        return await query.all(n=n)
    except Exception as exc:  # noqa: BLE001 - the error is what is compared
        return (type(exc).__name__, str(exc))


async def check(engine: Any, name: str, statement: Any, sizes: tuple[int, ...], failures: list[str]) -> int:
    query = PreparedQuery(engine, statement, native=True)
    for _ in range(3):  # the shape's second use makes its decoder
        await query.all(n=3) if name != "rare" else await _run(query, 3)
    if query._native is None and _native.available():
        failures.append(f"{name}: no native decoder was made")
        return 0
    checked = 0
    for n in sizes:
        reference = None
        for mode in MODES:
            _set_mode(query, mode)
            engaged.clear()
            got = await _run(query, n)
            if mode.startswith("nat") and _native.available():
                if not engaged.get("asked"):
                    failures.append(f"{name} n={n} {mode}: decoder not asked")
                elif not engaged.get("native") and not (isinstance(got, tuple) and isinstance(got[0], str)):
                    if name != "rare":
                        failures.append(f"{name} n={n} {mode}: builder declined the reply")
            if reference is None:
                reference = got
                continue
            checked += 1
            if isinstance(reference, tuple) and isinstance(got, tuple):
                if reference != got:
                    failures.append(f"{name} n={n} {mode}: {reference!r} != {got!r}")
                continue
            if isinstance(reference, tuple) != isinstance(got, tuple):
                failures.append(f"{name} n={n} {mode}: raised/returned mismatch {reference!r:.100} vs {got!r:.100}")
                continue
            if len(reference) != len(got):
                failures.append(f"{name} n={n} {mode}: {len(reference)} rows != {len(got)}")
                continue
            if type(reference) is not type(got):
                failures.append(f"{name} n={n} {mode}: container type")
            for i, (a, b) in enumerate(zip(reference, got)):
                diff = _same(a, b, f"row{i}")
                if diff:
                    failures.append(f"{name} n={n} {mode}: {diff}")
                    break
    return checked


async def main(dsn: str) -> int:
    if not _native.available():
        print("pgflowrs_native is not importable here: nothing to compare", file=sys.stderr)
        return 2
    _hook()
    url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)
    engine = create_async_engine(url, pool_size=2)
    sync_url = dsn.replace("postgresql://", "postgresql+psycopg2://", 1)
    setup = sa.create_engine(sync_url)
    Base.metadata.drop_all(setup)
    with setup.begin() as conn:
        conn.execute(text("DROP TYPE IF EXISTS native_diff_mood CASCADE"))
    Base.metadata.create_all(setup)
    with setup.begin() as conn:
        for i, special in enumerate(SPECIAL, start=1):
            names = ["id", *special]
            conn.execute(text(
                f"INSERT INTO native_diff_cell ({', '.join(names)}) VALUES ({i}, "
                + ", ".join(special.values()) + ")"
            ))
        conn.execute(text("""
            INSERT INTO native_diff_cell
              (id, small, big, f8, f4, num, num2, flag, word, note, ident, born, at, atz, clock,
               mood, moods, doc, ints, ints2, words, floats, dates, raw, span)
            SELECT g, (g % 100)::smallint, g * 1000003::bigint, g / 7.0, (g / 3.0)::real,
                   g * 1.0001, g / 4.0,
                   CASE WHEN g % 5 = 0 THEN NULL ELSE g % 2 = 0 END,
                   'w' || (g % 13), CASE WHEN g % 4 = 0 THEN NULL ELSE 'note ' || g END,
                   CASE WHEN g % 6 = 0 THEN NULL ELSE md5(g::text)::uuid END,
                   date '2020-01-01' + g, timestamp '2024-01-01' + g * interval '1 second 7 microseconds',
                   timestamptz '2024-01-01 00:00:00+00' + g * interval '1 hour 3 microseconds',
                   time '00:00:00' + g * interval '1 second 5 microseconds',
                   CASE g % 4 WHEN 0 THEN NULL WHEN 1 THEN 'happy' WHEN 2 THEN 'sad' ELSE E'od"d,\\\\ \u00e9' END::native_diff_mood,
                   CASE WHEN g % 3 = 0 THEN NULL ELSE ARRAY['happy','sad']::native_diff_mood[] END,
                   CASE WHEN g % 5 = 0 THEN NULL ELSE jsonb_build_object('i', g, 't', 'x' || g, 'n', NULL) END,
                   CASE WHEN g % 7 = 0 THEN NULL ELSE ARRAY[g, g + 1] END,
                   CASE WHEN g % 9 = 0 THEN NULL ELSE ARRAY[[g, 1], [2, g]] END,
                   CASE WHEN g % 8 = 0 THEN NULL ELSE ARRAY['a' || g, NULL, 'b'] END,
                   ARRAY[g / 8.0, 2.5], ARRAY[date '2020-01-01' + g],
                   decode(lpad(to_hex(g), 4, '0'), 'hex'), g * interval '1 minute'
            FROM generate_series(100, 220) g
        """))
        # ids 100.. are the filler; make the sizes below index them contiguously
        conn.execute(text("UPDATE native_diff_cell SET id = id - 88 WHERE id >= 100"))
        conn.execute(text("""
            INSERT INTO native_diff_rare (id, at, atz, born, doc, num) VALUES
              (1, 'infinity', 'infinity', 'infinity', '{"a": 1}', '1.5'),
              (2, '-infinity', '-infinity', '-infinity', '[1, 2, 3]', '-1.5'),
              (3, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '2024-01-01', '1e400', '1e1000'),
              (4, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '2024-01-01', '[18446744073709551616]', '0'),
              (5, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '2024-01-01', '"x"', '0')
        """))
    failures: list[str] = []
    total = 0
    c = Cell
    statements = {
        "all": select(c).where(c.id <= bindparam("n")).order_by(c.id),
        "few": select(c.id, c.atz, c.moods, c.doc).where(c.id <= bindparam("n")).order_by(c.id),
        "one": select(c.ident).where(c.id <= bindparam("n")).order_by(c.id),
        "numbers": select(c.id, c.f8, c.f4, c.num, c.num2, c.small, c.big, c.flag).where(c.id <= bindparam("n")).order_by(c.id),
        "times": select(c.born, c.at, c.atz, c.clock, c.dates).where(c.id <= bindparam("n")).order_by(c.id),
        "arrays": select(c.ints, c.ints2, c.words, c.floats, c.moods).where(c.id <= bindparam("n")).order_by(c.id),
    }
    for name, statement in statements.items():
        total += await check(engine, name, statement, SIZES, failures)
    # the shapes the builder or the Python side may decline or raise on
    r = Rare
    rare = {
        "rare": select(r.id, r.at, r.atz, r.born, r.doc, r.num).where(r.id <= bindparam("n")).order_by(r.id),
        "rare-times": select(r.at, r.atz, r.born).where(r.id <= bindparam("n")).order_by(r.id),
    }
    for name, statement in rare.items():
        total += await check(engine, "rare", statement, (1, 2, 3, 4, 5), failures)
    await engine.dispose()
    setup.dispose()
    for line in failures[:40]:
        print("FAIL", line)
    print(f"{total} comparisons, {len(failures)} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(asyncio.run(main(sys.argv[1])))
