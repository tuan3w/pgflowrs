"""pgflowrs.orm: ``find_json`` (the engine's JSON renderer) against two references.

``find_json`` renders its rows from the wire cells in the engine (``engine/src/jsonout.rs``)
once a plan has seen its result columns; the first call of a plan, and any result the
renderer cannot cover exactly (``24:00:00``, infinite or BC dates, intervals, ...), go
through ``find`` and ``orm/jsonenc.py``. Every table here is therefore read THREE times
with ``find_json`` (first call = general path, later calls = the engine) and each answer
must equal:

* the encoding of the records ``Orm.find`` returns for the same question, by the contract
  (int / float / bool / null native, str, UUID lowercase hyphenated, ``isoformat()`` of
  datetime / date / time, ``str(Decimal)``, Enum database label, JSONB / ARRAY nested,
  ``str(timedelta)`` and hex for the types the facade renders in its general path), and
* (where the driver's values agree with it) the same encoding of what a SQLAlchemy ORM
  ``Session`` over psycopg2 returns.

``json.loads`` of both sides are compared with exact types (bool is not int, a Decimal
is its text, NaN equals itself, ``-0.0`` is not ``0.0``) and the keys of every object
must come in table-column order and then the loaded relationships. Values come from fixed
edge lists and from seeded random generators (``SEEDS`` x ``PER_SEED`` rows per type; a
row id of ``seed * 1000 + i`` names the seed in a failure message). Everything runs on
asyncio and on uvloop; tables and types are called ``ojd_*``.
"""

import contextlib
import dataclasses
import datetime
import decimal
import enum
import json
import math
import random
import re
import struct
import uuid
import zlib
from collections.abc import Callable

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from sqlalchemy import (
    ARRAY,
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Enum,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    LargeBinary,
    Numeric,
    SmallInteger,
    String,
    Text,
    Time,
    Uuid,
    create_engine,
    insert,
    select,
)
from sqlalchemy.dialects import postgresql as pg
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import (
    DeclarativeBase,
    Session,
    mapped_column,
    relationship,
    selectinload,
)
from sqlalchemy.types import UserDefinedType

from pgflowrs.orm import Orm

SEEDS = (11, 22, 33)
PER_SEED = 200
CALLS = 3  # find_json calls per question: the general path first, then the engine
UTC = datetime.timezone.utc


# -- the reference: the contract's encoding of a Python value ---------------------------


class Unrenderable(Exception):
    """A value the contract (and the facade) gives no JSON form."""


def enc(value):
    """The contract's JSON form of the Python value a column type returns."""
    cls = value.__class__
    if value is None or cls in (bool, int, float, str):
        return value
    if isinstance(value, enum.Enum):
        return value.value  # the test's enums use the database label as value
    if isinstance(value, str):  # SQLAlchemy 2.1 returns bit strings as a str subclass
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, datetime.timedelta):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, (list, tuple)):
        return [enc(item) for item in value]
    if isinstance(value, dict):
        return {key: enc(item) for key, item in value.items()}
    raise Unrenderable(cls.__name__)


def reference(rows):
    """``json.loads`` of ``json.dumps`` of the encoded rows (dicts, relationships nested)."""
    return json.loads(json.dumps(enc(rows)))


def _f32(x):
    if math.isnan(x) or x in (math.inf, -math.inf):
        return x
    try:
        return struct.unpack("<f", struct.pack("<f", x))[0]
    except OverflowError:
        return math.copysign(math.inf, x)


def same(a, b, path="$", f32=False):
    """None when ``a`` and ``b`` are the same JSON document under exact type discipline,
    else the first difference."""
    if a.__class__ is not b.__class__:
        return f"{path}: {a.__class__.__name__} {a!r:.70} != {b.__class__.__name__} {b!r:.70}"
    if a.__class__ is float:
        if f32:
            a, b = _f32(a), _f32(b)
        if math.isnan(a):
            return None if math.isnan(b) else f"{path}: {a!r} != {b!r}"
        if a != b or math.copysign(1.0, a) != math.copysign(1.0, b):
            return f"{path}: {a!r} != {b!r}"
        return None
    if a.__class__ is list:
        if len(a) != len(b):
            return f"{path}: length {len(a)} != {len(b)}"
        for i, (x, y) in enumerate(zip(a, b, strict=True)):
            found = same(x, y, f"{path}[{i}]", f32)
            if found:
                return found
        return None
    if a.__class__ is dict:
        if a.keys() != b.keys():
            return f"{path}: keys {sorted(a.keys() ^ b.keys())[:5]!r} differ"
        for key in a:
            found = same(a[key], b[key], f"{path}.{key}", f32)
            if found:
                return found
        return None
    if a != b:
        return f"{path}: {a!r:.70} != {b!r:.70}"
    return None


def key_order(doc, ref, model, load, path="$"):
    """The keys of an object, and of every loaded relationship under it, must be the
    table columns in order and then the relationships."""
    columns = [column.key for column in model.__table__.columns]
    if list(doc) != list(ref) or list(doc)[: len(columns)] != columns:
        return f"{path}: key order {list(doc)[:12]!r}, expected {columns[:12]!r} + {list(load or ())}"
    for name, sub in (load or {}).items():
        target = model.__mapper__.relationships[name].mapper.class_
        d, r = doc[name], ref[name]
        pairs = (
            zip(d, r, strict=True)
            if r.__class__ is list
            else ([(d, r)] if r is not None else [])
        )
        for j, (dd, rr) in enumerate(pairs):
            found = key_order(dd, rr, target, sub, f"{path}.{name}[{j}]")
            if found:
                return found
    return None


# -- the oracle: SQLAlchemy ORM + psycopg2 ------------------------------------------------

_OPS = {
    "eq": lambda col, v: col == v,
    "ge": lambda col, v: col >= v,
    "lt": lambda col, v: col < v,
    "in": lambda col, v: col.in_(v),
}


def _oracle_dict(obj, model, load):
    out = {c.key: getattr(obj, c.key) for c in model.__table__.columns}
    for name, sub in (load or {}).items():
        prop = model.__mapper__.relationships[name]
        target = prop.mapper.class_
        value = getattr(obj, name)
        if prop.uselist:
            items = list(value)
            if not prop.order_by:
                items.sort(
                    key=lambda o: [
                        getattr(o, c.key) for c in target.__mapper__.primary_key
                    ]
                )
            out[name] = [_oracle_dict(o, target, sub) for o in items]
        else:
            out[name] = None if value is None else _oracle_dict(value, target, sub)
    return out


def _load_options(model, load):
    options = []
    for name, sub in (load or {}).items():
        option = selectinload(getattr(model, name))
        if sub:
            option = option.options(
                *_load_options(model.__mapper__.relationships[name].mapper.class_, sub)
            )
        options.append(option)
    return options


def oracle_rows(
    engine, model, where=None, order_by=None, limit=None, offset=None, load=None
):
    terms = []
    for name, spec in (where or {}).items():
        op, value = spec if isinstance(spec, tuple) else ("eq", spec)
        terms.append(_OPS[op](getattr(model, name), value))
    keys = [c.key for c in model.__mapper__.primary_key]
    order = []
    for item in order_by or []:
        col = getattr(model, item.lstrip("-"))
        order.append(col.desc() if item.startswith("-") else col)
    covered = {item.lstrip("-") for item in order_by or []}
    order += [getattr(model, k) for k in keys if k not in covered]
    stmt = (
        select(model)
        .where(*terms)
        .order_by(*order)
        .options(*_load_options(model, load))
    )
    if limit is not None:
        stmt = stmt.limit(limit)
    if offset is not None:
        stmt = stmt.offset(offset)
    with Session(engine) as session:
        return [_oracle_dict(obj, model, load) for obj in session.scalars(stmt).all()]


# -- environment ---------------------------------------------------------------------------


def _sync_url(dsn):
    return dsn.replace("postgresql://", "postgresql+psycopg2://", 1)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


@contextlib.asynccontextmanager
async def open_orm(dsn, pool_size=4):
    engine = create_async_engine(_async_url(dsn), pool_size=pool_size)
    orm = Orm(engine)
    try:
        yield orm
    finally:
        await orm.close()
        await engine.dispose()


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request, dsn):
    """``run(scenario)``: ``scenario(orm)`` on a fresh Orm in a fresh event loop."""

    def go(scenario, pool_size=4):
        async def main():
            async with open_orm(dsn, pool_size) as orm:
                return await scenario(orm)

        if request.param == "uvloop":
            uvloop = pytest.importorskip("uvloop")
            return uvloop.run(main())
        import asyncio

        return asyncio.run(main())

    return go


def _sweep(cur):
    cur.execute("SELECT tablename FROM pg_tables WHERE tablename LIKE 'ojd\\_%'")
    for (name,) in cur.fetchall():
        cur.execute(f'DROP TABLE IF EXISTS "{name}" CASCADE')
    cur.execute(
        "SELECT typname FROM pg_type WHERE typname LIKE 'ojd\\_%' AND typtype = 'e'"
    )
    for (name,) in cur.fetchall():
        cur.execute(f'DROP TYPE IF EXISTS "{name}" CASCADE')


# -- random value generators (PostgreSQL input text) --------------------------------------

SPECIAL = [
    '"', "\\", "\x01", "\x02", "\x08", "\x09", "\x0a", "\x0c", "\x0d", "\x1b", "\x1f", "\x7f", "'", "/",
    "<", "&", "é", "\u0080", "\u00a0", "\u2028", "\u2029", "\ufeff", "\ufffd", "日本語", "😀", "\U0010ffff",
]  # fmt: skip
PRINTABLE = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 ,.;:{}[]()-_=+*%@#!?"


def rand_text(rnd, limit=60):
    out = []
    for _ in range(rnd.choice([0, 1, 2, 5, 15, 16, 17, 31, 33, limit])):
        out.append(
            rnd.choice(SPECIAL) if rnd.random() < 0.25 else rnd.choice(PRINTABLE)
        )
    return "".join(out)


def escape_strings(subset=False):
    """Strings with a character that needs escaping (or UTF-8) at every offset 0..40, so
    that it falls on every position of the 16-byte blocks the escape scan reads."""
    chars = (
        ['"', "\\"] if subset else ['"', "\\", "\x01", "\x1f", "\n", "\x7f", "é", "😀"]
    )
    out = []
    for offset in range(41):
        for ch in chars:
            out.append("a" * offset + ch + "b" * (offset % 5))
    out += ["x" * n for n in (0, 1, 15, 16, 17, 31, 32, 33, 47, 48, 64, 255, 1000)]
    if not subset:
        out += [
            "".join(SPECIAL),
            "".join(SPECIAL) * 4,
            "\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f",
        ]
        out += [
            "".join(chr(c) for c in range(1, 32)),
            "".join(chr(c) for c in range(1, 128)) * 2,
        ]
    return out


def arr_lit(nested):
    """A PostgreSQL array literal (every element quoted) of nested lists of text / None."""
    if nested.__class__ is list:
        return "{" + ",".join(arr_lit(item) for item in nested) + "}"
    if nested is None:
        return "NULL"
    return '"' + nested.replace("\\", "\\\\").replace('"', '\\"') + '"'


def gen_int(lo, hi):
    def gen(rnd):
        pick = rnd.random()
        if pick < 0.1:
            return str(rnd.choice([lo, hi, 0, 1, -1]))
        if pick < 0.5:
            return str(rnd.randint(max(lo, -300), min(hi, 300)))
        return str(rnd.randint(lo, hi))

    return gen


def gen_float(bits):
    def gen(rnd):
        pick = rnd.random()
        if pick < 0.1:
            return rnd.choice(["NaN", "Infinity", "-Infinity", "-0", "0"])
        if pick < 0.5:
            raw = rnd.getrandbits(bits)
            x = struct.unpack(
                "<f" if bits == 32 else "<d", raw.to_bytes(bits // 8, "little")
            )[0]
            return repr(x) if math.isfinite(x) else "NaN"
        if pick < 0.75:
            x = rnd.uniform(-1e6, 1e6)
            return repr(_f32(x) if bits == 32 else x)
        x = rnd.randint(-(10**9), 10**9) * 10.0 ** rnd.randint(-30, 30)
        return (
            repr(_f32(x) if bits == 32 else x)
            if abs(x) < 3e38 or bits == 64
            else "1e30"
        )

    return gen


def _digits(rnd, n):
    return "".join(rnd.choice("0123456789") for _ in range(n))


def gen_numeric(precision=None, scale=None):
    def gen(rnd):
        sign = "-" if rnd.random() < 0.4 else ""
        if precision is None:
            if rnd.random() < 0.05:
                return rnd.choice(["NaN", "Infinity", "-Infinity"])
            whole = rnd.choice([0, 1, 1, 2, 3, 5, 10, 20, 40])
            frac = rnd.choice([0, 0, 1, 2, 3, 5, 7, 10, 30, 60])
        else:
            whole = rnd.randint(0, precision - scale)
            frac = rnd.choice([scale, scale, rnd.randint(0, scale)])
        head = str(int(_digits(rnd, whole) or "0")) if whole else "0"
        body = head + ("." + _digits(rnd, frac) if frac else "")
        if precision is None and rnd.random() < 0.15:
            body = f"{head}.{_digits(rnd, rnd.randint(1, 8))}e{rnd.randint(-12, 12)}"
        if precision is None and rnd.random() < 0.1:
            body = "0." + "0" * rnd.randint(0, 12) + _digits(rnd, rnd.randint(1, 4))
        return sign + body

    return gen


def gen_text(limit=60):
    return lambda rnd: rand_text(rnd, limit)


def gen_uuid(rnd):
    value = uuid.UUID(int=rnd.getrandbits(128))
    return rnd.choice(
        [str(value), str(value).upper(), value.hex, "{" + value.hex + "}"]
    )


def gen_date(rnd):
    day = datetime.date.fromordinal(
        rnd.choice([rnd.randint(1, 3652059), rnd.randint(700000, 760000)])
    )
    return day.isoformat()


def _micros(rnd):
    return rnd.choice([0, 0, 500000, 100000, rnd.randint(1, 999999), 1, 999999])


def gen_time(rnd):
    t = datetime.time(
        rnd.randint(0, 23), rnd.randint(0, 59), rnd.randint(0, 59), _micros(rnd)
    )
    return t.isoformat()


def gen_timestamp(rnd):
    day = datetime.date.fromordinal(
        rnd.choice([rnd.randint(1, 3652059), rnd.randint(700000, 760000)])
    )
    return f"{day.isoformat()} {gen_time(rnd)}"


def gen_timestamptz(rnd):
    offset = rnd.choice(["+00", "+05:30", "-03", "+14", "-11:30", "-00", "+01"])
    text = f"{gen_timestamp(rnd)}{offset}"
    return (
        text
        if not text.startswith(("0001-01-01", "9999-12-31"))
        else f"2001-01-01 00:00:00{offset}"
    )


def gen_timetz(rnd):
    sign = rnd.choice("+-")
    return (
        f"{gen_time(rnd)}{sign}{rnd.randint(0, 14):02d}:{rnd.choice([0, 30, 45]):02d}"
    )


def gen_interval(rnd):
    return (
        f"{rnd.choice(['', '-'])}{rnd.choice([0, 1, 30, rnd.randint(0, 500000)])} days "
        f"{rnd.choice(['', '-'])}{rnd.randint(0, 99)}:{rnd.randint(0, 59):02d}:{rnd.randint(0, 59):02d}"
        f".{rnd.randint(0, 999999):06d}"
    )


def gen_bytea(rnd):
    return (
        "\\x"
        + bytes(
            rnd.getrandbits(8) for _ in range(rnd.choice([0, 1, 2, 15, 16, 17, 40]))
        ).hex()
    )


def rand_json(rnd, depth=0):
    pick = rnd.random()
    if depth < 3 and pick < 0.25:
        return [rand_json(rnd, depth + 1) for _ in range(rnd.randint(0, 4))]
    if depth < 3 and pick < 0.5:
        return {
            rand_text(rnd, 8): rand_json(rnd, depth + 1)
            for _ in range(rnd.randint(0, 4))
        }
    pick = rnd.random()
    if pick < 0.1:
        return None
    if pick < 0.2:
        return rnd.random() < 0.5
    if pick < 0.4:
        return rnd.randint(-(2**62), 2**62)
    if pick < 0.5:
        return rnd.randint(-100, 100)
    if pick < 0.65:
        return rnd.uniform(-1e6, 1e6)
    if pick < 0.75:
        return rnd.choice([1, -1]) * rnd.random() * 10.0 ** rnd.randint(-300, 17)
    return rand_text(rnd, 40)


def gen_json(rnd):
    separators = rnd.choice([(",", ":"), (", ", ": "), (",\n", " : ")])
    text = json.dumps(
        rand_json(rnd), ensure_ascii=rnd.random() < 0.5, separators=separators
    )
    return rnd.choice(["", " ", "\n"]) + text + rnd.choice(["", " "])


def gen_jsonb(rnd):
    return json.dumps(rand_json(rnd), ensure_ascii=rnd.random() < 0.5)


KIND_LABELS = [
    "plain", "it's", "with space", "é✓", "back\\slash", 'dq"uote', "a,b", "{x}", "NULL", "日本語", "😀",
    "tab\tchar", "new\nline", "  lead", "trail  ", 'a\\"b', "%", "-", "a\x01b", "x" * 40,
]  # fmt: skip
Kind = enum.Enum("Kind", {f"m{i}": label for i, label in enumerate(KIND_LABELS)})


def kind_type(**kw):
    return Enum(
        Kind,
        name="ojd_kind",
        create_type=False,
        values_callable=lambda e: [m.value for m in e],
        **kw,
    )


def gen_kind(rnd):
    return rnd.choice(KIND_LABELS)


def array_gen(base_gen):
    def gen(rnd):
        def elem():
            return None if rnd.random() < 0.15 else base_gen(rnd)

        pick = rnd.random()
        if pick < 0.1:
            return "{}"
        if pick < 0.55:
            return arr_lit([elem() for _ in range(rnd.randint(1, 6))])
        if pick < 0.8:
            cols = rnd.randint(1, 4)
            return arr_lit(
                [[elem() for _ in range(cols)] for _ in range(rnd.randint(1, 4))]
            )
        if pick < 0.9:
            return arr_lit(
                [
                    [[elem() for _ in range(2)] for _ in range(2)]
                    for _ in range(rnd.randint(1, 3))
                ]
            )
        n = rnd.randint(1, 4)
        low = rnd.randint(-3, 5)
        return f"[{low}:{low + n - 1}]=" + arr_lit([elem() for _ in range(n)])

    return gen


def array_edges(edges):
    e = [x for x in edges if x is not None]
    pick = lambda i: e[i % len(e)]
    out = [
        "{}", arr_lit([None]), arr_lit([None, None]), arr_lit([pick(0)]),
        arr_lit([pick(0), None, pick(1)]), arr_lit([pick(i) for i in range(5)]),
        arr_lit([[pick(0), pick(1)], [pick(2), None]]),
        arr_lit([[[pick(0), pick(1)], [pick(2), pick(3)]], [[pick(4), None], [pick(5), pick(6)]]]),
        f"[2:3]={arr_lit([pick(0), pick(1)])}", f"[-1:0]={arr_lit([pick(2), None])}",
        f"[5:5]={arr_lit([pick(3)])}", f"[0:1][3:4]={arr_lit([[pick(0), pick(1)], [pick(2), pick(3)]])}",
        arr_lit([pick(i) for i in range(len(e))]),
    ]  # fmt: skip
    return out


# -- the type matrix ------------------------------------------------------------------------


class Name(UserDefinedType):
    cache_ok = True

    def get_col_spec(self, **kw):
        return "name"


@dataclasses.dataclass
class Case:
    key: str
    sql: str
    sa: Callable
    edge: list
    gen: Callable
    fallback: list = dataclasses.field(default_factory=list)
    f32: bool = False
    oracle: bool = True
    unrenderable: bool = False


def numeric_edges(p, s):
    nines = "9" * (p - s) or "0"
    frac = "." + "9" * s if s else ""
    unit = "0." + "0" * (s - 1) + "1" if s else "1"
    zero = "0." + "0" * s if s else "0"
    edges = [
        zero,
        "0",
        "1",
        "-1",
        nines + frac,
        "-" + nines + frac,
        unit,
        "-" + unit,
        "0.5",
        "10",
        "5",
        "-0.5",
    ]
    return [x for x in edges if abs(decimal.Decimal(x)) < 10 ** (p - s)]


def int_case(key, sql, sa_type, lo, hi, extra=()):
    edge = [
        str(lo),
        str(hi),
        "0",
        "1",
        "-1",
        "255",
        "256",
        "65535",
        "65536",
        "2147483647",
        "-2147483648",
        *extra,
    ]
    edge = [x for x in edge if lo <= int(x) <= hi]
    return Case(key, sql, sa_type, [*dict.fromkeys(edge), None], gen_int(lo, hi))


FIXED_PRECISIONS = (
    (10, 0),
    (1, 0),
    (10, 2),
    (18, 9),
    (30, 10),
    (38, 0),
    (5, 5),
    (12, 12),
    (4, 3),
    (38, 19),
)
_precision_rnd = random.Random(2024)
RANDOM_PRECISIONS = [
    ps
    for ps in dict.fromkeys(
        (p, _precision_rnd.randint(0, p))
        for p in [_precision_rnd.randint(2, 38) for _ in range(6)]
    )
    if ps not in FIXED_PRECISIONS
]


def build_scalar_cases():
    f4 = [
        "0", "-0", "0.1", "0.3", "1.5", "100", "1e38", "3.4028235e38", "-3.4028235e38", "1.17549435e-38",
        "1e-45", "16777216", "16777217", "12345.678", "1e-5", "NaN", "Infinity", "-Infinity", None,
    ]  # fmt: skip
    f8 = [
        "0", "-0", "0.1", "0.30000000000000004", "1e300", "-1e300", "5e-324", "1.7976931348623157e308",
        "2.2250738585072014e-308", "9007199254740993", "1e15", "1e16", "1e17", "123456789012345680", "1e21",
        "1e22", "1e-5", "1.5e-7", "100", "NaN", "Infinity", "-Infinity", None,
    ]  # fmt: skip
    numeric = [
        "0", "0.0", "0.00", "-0", "1", "-1", "0.1", "0.0000001", "0.000001", "0.00000012", "1e-7", "1.5e-7",
        "-1.5e-7", "0.0000000000000000000000000001", "0.1000000", "100", "1e10", "1.50", "10.0", "0.10",
        "100000000000000000000000000000.123456789", "-99999999999999999999999999999999999999",
        "1000000000000000000000000000000000000000000", "12345678901234567890.12345678901234567890", "0.00001",
        "0.0001", "10000", "9999", "99999999", "1e100", "0." + "0" * 120 + "1", "123456789" * 6, "7e-100",
        "NaN", "Infinity", "-Infinity", None,
    ]  # fmt: skip
    cases = {
        "ints": [
            Case(
                "bool",
                "boolean",
                Boolean,
                ["t", "f", "true", "false", "yes", "no", "1", "0", "on", "off", None],
                lambda rnd: rnd.choice(["t", "f"]),
            ),
            int_case("int2", "int2", SmallInteger, -(2**15), 2**15 - 1),
            int_case("int4", "int4", Integer, -(2**31), 2**31 - 1),
            int_case(
                "int8",
                "int8",
                BigInteger,
                -(2**63),
                2**63 - 1,
                (
                    "9007199254740992",
                    "9007199254740993",
                    "-9007199254740993",
                    "4294967296",
                    "100000000000000000",
                ),
            ),
            Case(
                "oid",
                "oid",
                pg.OID,
                ["0", "1", "4294967295", "2147483648", "2147483647", "16384", None],
                gen_int(0, 2**32 - 1),
            ),
        ],
        "floats": [
            Case("float4", "float4", pg.REAL, f4, gen_float(32), f32=True),
            Case("float8", "float8", pg.DOUBLE_PRECISION, f8, gen_float(64)),
        ],
        "numeric": [
            Case("numeric", "numeric", Numeric, numeric, gen_numeric()),
            *[
                Case(
                    f"numeric_{p}_{s}",
                    f"numeric({p},{s})",
                    lambda p=p, s=s: Numeric(p, s),
                    [*numeric_edges(p, s), None],
                    gen_numeric(p, s),
                )
                for p, s in (*FIXED_PRECISIONS, *RANDOM_PRECISIONS)
            ],
        ],
        "text": [
            Case(
                "text",
                "text",
                Text,
                [*escape_strings(), "", " ", "NULL", "'", "null", "é" * 20, None],
                gen_text(),
            ),
            Case(
                "varchar",
                "varchar",
                String,
                [*escape_strings(subset=True), "", "é✓", None],
                gen_text(),
            ),
            Case(
                "char8",
                "char(8)",
                lambda: pg.CHAR(8),
                ["", "a", "abcdefgh", "a b", "  x", "é", '"', "\\", "\x01", None],
                gen_text(8),
            ),
            Case(
                "name",
                "name",
                Name,
                ["a", '"', "é", "x" * 63, "a\\b", "\x01", None],
                gen_text(20),
            ),
        ],
        "uuid": [
            Case(
                "uuid",
                "uuid",
                Uuid,
                [
                    "00000000-0000-0000-0000-000000000000",
                    "ffffffff-ffff-ffff-ffff-ffffffffffff",
                    "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
                    "{a0eebc999c0b4ef8bb6d6bb9bd380a11}",
                    "a0eebc999c0b4ef8bb6d6bb9bd380a11",
                    "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
                    "00000001-0000-0000-0000-00000000000a",
                    None,
                ],
                gen_uuid,
            ),
        ],
        "datetime": [
            Case(
                "date",
                "date",
                Date,
                [
                    "0001-01-01",
                    "9999-12-31",
                    "2000-01-01",
                    "1999-12-31",
                    "2000-02-29",
                    "1900-02-28",
                    "1970-01-01",
                    "0044-03-15",
                    "2020-12-31",
                    "1582-10-14",
                    "0100-02-28",
                    "2400-02-29",
                    None,
                ],
                gen_date,
                fallback=[
                    "infinity",
                    "-infinity",
                    "0001-01-01 BC",
                    "4713-01-01 BC",
                    "10000-01-01",
                    "5874897-12-31",
                ],
            ),
            Case(
                "time",
                "time",
                Time,
                [
                    "00:00:00",
                    "23:59:59",
                    "23:59:59.999999",
                    "00:00:00.000001",
                    "12:00:00.5",
                    "12:00:00.500000",
                    "10:30",
                    "01:02:03.040506",
                    "00:00:00.1",
                    "00:00:00.100000",
                    "12:00:00.123450",
                    None,
                ],
                gen_time,
                fallback=["24:00:00"],
            ),
            Case(
                "timestamp",
                "timestamp",
                DateTime,
                [
                    "0001-01-01 00:00:00",
                    "9999-12-31 23:59:59.999999",
                    "2000-01-01 00:00:00",
                    "1999-12-31 23:59:59.999999",
                    "2020-02-29 12:00:00.5",
                    "1970-01-01 00:00:00",
                    "0100-01-01 00:00:00",
                    "1582-10-14 12:00",
                    "2000-01-01 00:00:00.000001",
                    "1600-02-29 00:00",
                    "2000-01-01 00:00:00.100000",
                    "1900-03-01 23:59:59.9",
                    None,
                ],
                gen_timestamp,
                fallback=[
                    "infinity",
                    "-infinity",
                    "0001-01-01 00:00:00 BC",
                    "4713-01-01 00:00:00 BC",
                    "10000-01-01 00:00:00",
                    "9999-12-31 24:00:00",
                    "0001-12-31 23:59:59 BC",
                ],
            ),
            Case(
                "timestamptz",
                "timestamptz",
                lambda: DateTime(timezone=True),
                [
                    "0001-01-01 00:00:00+00",
                    "9999-12-31 23:59:59.999999+00",
                    "2000-01-01 00:00:00+00",
                    "2000-01-01 00:00:00+05:30",
                    "1999-12-31 23:59:59.999999-08",
                    "2020-06-15 12:00:00-07",
                    "2020-02-29 12:00:00.5+14",
                    "0001-01-01 05:00:00+05",
                    "9999-12-31 18:59:59.999999-05",
                    "2000-01-01 00:00:00.000001+00",
                    "1970-01-01 00:00:00-00",
                    None,
                ],
                gen_timestamptz,
                fallback=[
                    "infinity",
                    "-infinity",
                    "0001-01-01 00:00:00+05",
                    "10000-01-01 00:00:00+00",
                    "9999-12-31 23:00:00-05",
                    "0001-12-31 23:59:59+00 BC",
                ],
            ),
        ],
        "json": [
            Case("jsonb", "jsonb", pg.JSONB, JSONB_EDGE, gen_jsonb),
            Case("json", "json", pg.JSON, JSON_EDGE, gen_json),
        ],
        "enum": [Case("enum", "ojd_kind", kind_type, [*KIND_LABELS, None], gen_kind)],
    }
    return cases


JSONB_EDGE = [
    "null", "true", "false", "0", "-0", "1", "-1", "1.0", "-1.5", "1e5", "1E5", "0.1e-3", '"s"', '""', "[]", "{}",
    "[1,2,3]", '{"a":1}', '{"a":1,"a":2}', '{"b":1,"a":2}', "[null,null]", '{"a":{"b":{"c":[1,[2,[3]]]}}}',
    '"\\u00e9"', '"\\ud83d\\ude00"', '"\\\\u0000"', "123456789012345678", "9007199254740993", "-9223372036854775808",
    "9223372036854775807", "12345678901234567.5", "[1.0,1,1e2,100.0]", '{"k":"v\\n"}', '{"é":"日本"}', "[true,false,null]",
    " [ 1 , 2 ] ", '{"a b":1,"":2,"\\"":3,"\\\\":4}', "0.0000001", "1e-7", "1e17", "1e18", "1.5e-300", "123.456e2",
    *[json.dumps(s) for s in escape_strings(subset=True)],
    *[json.dumps(s, ensure_ascii=False) for s in escape_strings(subset=True)[:90]], None,
]  # fmt: skip
JSON_EDGE = [
    "null", "true", "0", "-0.0", "1", "1.0", "1e5", "1E5", '"s"', "[]", "{}", '{"a":1,"a":2}', " [ 1 ] ", "[1,\n2]",
    '{"a" : 1}', '"\\u0000"', '"\\\\u0000"', '"a\\u0000b"', '{"\\u0000":1}', '"\\ud83d\\ude00"', "1e17", "123456789012345678",
    "[1.0,1,1e2,100.0]", '{"é":"日本","k":["\\n",null]}', "0.0000001", "1e-7", '"\\u00e9"',
    *[json.dumps(s) for s in escape_strings(subset=True)[:90]], None,
]  # fmt: skip
JSON_OOB = [
    "-0", "123456789012345678901234567890", "-123456789012345678901234567890", "18446744073709551615", "18446744073709551616",
    "9223372036854775808", "-9223372036854775809", "1e19", "1.5e30", "1e1000", "-1e1000", "[1e1000, 2]",
    '{"a": 123456789012345678901234567890, "b": [1e400]}', "1e308", "1.7976931348623157e308", "1e-400",
]  # fmt: skip


def build_fallback_cases():
    ok = [
        Case(
            "timetz",
            "timetz",
            lambda: Time(timezone=True),
            [
                "10:00:00+02",
                "00:00:00-05:30",
                "23:59:59.999999+14",
                "12:00:00+00",
                "01:02:03.5-03",
                "00:00:00.1+01",
                None,
            ],
            gen_timetz,
            fallback=["24:00:00+00", "24:00:00-05"],
        ),
        Case(
            "interval",
            "interval",
            pg.INTERVAL,
            [
                "1 day",
                "-1 day",
                "1 year 2 mons",
                "1 mon",
                "-1 mon 1 day",
                "00:00:00.000001",
                "100 days 23:59:59.999999",
                "-00:00:00.000001",
                "1 day 25:00:00",
                "00:00:00",
                "10 years",
                "-0.5 seconds",
                "999999999 days",
                "-999999999 days",
                None,
            ],
            gen_interval,
            fallback=["infinity", "-infinity", "1000000000 days", "100000 years"],
        ),
        Case(
            "bytea",
            "bytea",
            LargeBinary,
            [
                "\\x",
                "\\x00",
                "\\xff",
                "\\x00ff",
                "\\xdeadbeef",
                "\\x" + "ab" * 100,
                None,
            ],
            gen_bytea,
        ),
        Case(
            "money",
            "money",
            pg.MONEY,
            ["0", "1.20", "-1.20", "92233720368547758.07", "0.01", None],
            lambda rnd: f"{rnd.randint(-(10**9), 10**9) / 100:.2f}",
        ),
        Case(
            "macaddr",
            "macaddr",
            pg.MACADDR,
            ["08:00:2b:01:02:03", "ff:ff:ff:ff:ff:ff", "00:00:00:00:00:00", None],
            lambda rnd: ":".join(f"{rnd.getrandbits(8):02x}" for _ in range(6)),
        ),
        Case(
            "bit8",
            "bit(8)",
            lambda: pg.BIT(8),
            ["00000000", "11111111", "10100101", None],
            lambda rnd: "".join(rnd.choice("01") for _ in range(8)),
        ),
    ]
    odd = [
        Case(
            "inet",
            "inet",
            pg.INET,
            ["10.0.0.1", "10.0.0.1/24", "::1", "2001:db8::/32", "255.255.255.255"],
            lambda rnd: ".".join(str(rnd.randint(0, 255)) for _ in range(4)),
            unrenderable=True,
        ),
        Case(
            "cidr",
            "cidr",
            pg.CIDR,
            ["10.0.0.0/8", "2001:db8::/32", "0.0.0.0/0"],
            lambda rnd: f"{rnd.randint(1, 223)}.0.0.0/8",
            unrenderable=True,
        ),
        Case(
            "int4range",
            "int4range",
            pg.INT4RANGE,
            ["[1,5)", "empty", "(,)", "[1,)", "(,5]"],
            lambda rnd: f"[{rnd.randint(-9, 9)},{rnd.randint(10, 99)})",
            unrenderable=True,
        ),
        Case(
            "int8range",
            "int8range",
            pg.INT8RANGE,
            ["[1,5)", "empty", "[-9223372036854775808,9223372036854775807)"],
            lambda rnd: f"[{rnd.randint(-9, 9)},{rnd.randint(10, 99)})",
            unrenderable=True,
        ),
        Case(
            "daterange",
            "daterange",
            pg.DATERANGE,
            ["[2020-01-01,2020-02-01)", "empty", "[2020-01-01,)"],
            lambda rnd: f"[2020-01-0{rnd.randint(1, 9)},2020-02-01)",
            unrenderable=True,
        ),
        Case(
            "tstzrange",
            "tstzrange",
            pg.TSTZRANGE,
            ["[2020-01-01 00:00+00,2020-02-01 00:00+00)", "empty"],
            lambda rnd: f"[2020-01-0{rnd.randint(1, 9)} 00:00+00,2020-02-01 00:00+00)",
            unrenderable=True,
        ),
        Case(
            "numrange",
            "numrange",
            pg.NUMRANGE,
            ["[1.5,2.5]", "empty", "(,)"],
            lambda rnd: f"[{rnd.randint(1, 9)}.5,{rnd.randint(10, 99)}.5]",
            unrenderable=True,
        ),
    ]
    return ok, odd


def array_of(base, oracle=None, fallback=True, edge_override=None):
    edges = edge_override or base.edge
    sa_type = base.sa
    return Case(
        base.key + "_arr",
        base.sql + "[]",
        lambda: ARRAY(sa_type()),
        array_edges(edges),
        array_gen(base.gen),
        fallback=[arr_lit([f]) for f in base.fallback]
        + [arr_lit([next(x for x in edges if x), f]) for f in base.fallback[:2]]
        if fallback
        else [],
        f32=base.f32,
        oracle=base.oracle if oracle is None else oracle,
        unrenderable=base.unrenderable,
    )


def _text_array_edges():
    return ["", "NULL", "null", "a,b", "{x}", "[y]", " lead", "trail ", "a\"b", "a\\b", "é✓", "😀", "\n", "\t", "x" * 40,
            *escape_strings(subset=True)[:90]]  # fmt: skip


FAMILIES = build_scalar_cases()
FALLBACK_OK, UNRENDERABLE = build_fallback_cases()
ARRAY_FAMILIES = {}
for _family, _cases in FAMILIES.items():
    ARRAY_FAMILIES[_family] = []
    for _base in _cases:
        if _base.key in ("name",):
            continue  # psycopg2 returns name[] as text: no oracle value to compare with
        override = _text_array_edges() if _base.key in ("text", "varchar") else None
        ARRAY_FAMILIES[_family].append(array_of(_base, edge_override=override))
ARRAY_FAMILIES["fallback_ok"] = [
    array_of(c, oracle=False)
    for c in FALLBACK_OK
    if c.key in ("timetz", "interval", "bytea", "money")
]
ARRAY_FAMILIES["unrenderable"] = [
    array_of(c) for c in UNRENDERABLE if c.key in ("inet", "cidr")
]

SCALAR_FAMILIES = {**FAMILIES, "fallback_ok": FALLBACK_OK, "unrenderable": UNRENDERABLE}
ALL_CASES = [
    c for cases in (*SCALAR_FAMILIES.values(), *ARRAY_FAMILIES.values()) for c in cases
]
assert len({c.key for c in ALL_CASES}) == len(ALL_CASES)


# -- relationship models -------------------------------------------------------------------


class RB(DeclarativeBase):
    pass


class TypeBase(DeclarativeBase):
    pass


class Org(RB):
    __tablename__ = "ojd_org"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(Text)
    kind = mapped_column(kind_type())
    meta = mapped_column(pg.JSONB)
    created = mapped_column(DateTime(timezone=True))
    teams = relationship(
        "Team", order_by="Team.rank.desc(), Team.id", back_populates="org"
    )
    profile = relationship("Profile", uselist=False, back_populates="org")


class Profile(RB):
    __tablename__ = "ojd_profile"
    id = mapped_column(Uuid, primary_key=True)
    org_id = mapped_column(ForeignKey("ojd_org.id"), unique=True)
    bio = mapped_column(Text)
    score = mapped_column(Numeric(10, 3))
    org = relationship("Org", back_populates="profile")


class Team(RB):
    __tablename__ = "ojd_team"
    id = mapped_column(BigInteger, primary_key=True)
    org_id = mapped_column(ForeignKey("ojd_org.id"))
    rank = mapped_column(Integer)
    label = mapped_column(String)
    org = relationship("Org", back_populates="teams")
    members = relationship(
        "Member", order_by="Member.born, Member.id", back_populates="team"
    )


class Member(RB):
    __tablename__ = "ojd_member"
    id = mapped_column(Uuid, primary_key=True)
    team_id = mapped_column(ForeignKey("ojd_team.id"))
    born = mapped_column(Date)
    joined = mapped_column(DateTime(timezone=True))
    tags = mapped_column(ARRAY(Text))
    pay = mapped_column(Numeric(12, 4))
    team = relationship("Team", back_populates="members")
    badges = relationship("Badge", back_populates="member")


class Badge(RB):
    __tablename__ = "ojd_badge"
    id = mapped_column(Integer, primary_key=True)
    member_id = mapped_column(ForeignKey("ojd_member.id"))
    code = mapped_column(Text)
    member = relationship("Member", back_populates="badges")


class Shelf(RB):
    __tablename__ = "ojd_shelf"
    a = mapped_column(Integer, primary_key=True)
    b = mapped_column(Text, primary_key=True)
    note = mapped_column(Text)
    items = relationship("Item", back_populates="shelf")


class Item(RB):
    __tablename__ = "ojd_item"
    __table_args__ = (
        ForeignKeyConstraint(["shelf_a", "shelf_b"], ["ojd_shelf.a", "ojd_shelf.b"]),
    )
    id = mapped_column(Integer, primary_key=True)
    shelf_a = mapped_column(Integer)
    shelf_b = mapped_column(Text)
    qty = mapped_column(Numeric)
    shelf = relationship("Shelf", back_populates="items")


class Country(RB):
    __tablename__ = "ojd_country"
    code = mapped_column(Text, primary_key=True)
    name = mapped_column(Text)
    cities = relationship("City", back_populates="country")


class City(RB):
    __tablename__ = "ojd_city"
    id = mapped_column(Integer, primary_key=True)
    country_code = mapped_column(ForeignKey("ojd_country.code"))
    pop = mapped_column(BigInteger)
    country = relationship("Country", back_populates="cities")


class Account(RB):
    __tablename__ = "ojd_account"
    id = mapped_column(Uuid, primary_key=True)
    owner = mapped_column(Text)
    txns = relationship("Txn", back_populates="account")


class Txn(RB):
    __tablename__ = "ojd_txn"
    id = mapped_column(Integer, primary_key=True)
    account_id = mapped_column(ForeignKey("ojd_account.id"))
    amount = mapped_column(Numeric(14, 6))
    at = mapped_column(DateTime(timezone=True))
    account = relationship("Account", back_populates="txns")


class Day(RB):
    __tablename__ = "ojd_day"
    d = mapped_column(Date, primary_key=True)
    label = mapped_column(Text)
    events = relationship(
        "Event", back_populates="day", order_by="Event.title, Event.id"
    )


class Event(RB):
    __tablename__ = "ojd_event"
    id = mapped_column(Integer, primary_key=True)
    day_d = mapped_column(ForeignKey("ojd_day.d"))
    title = mapped_column(Text)
    day = relationship("Day", back_populates="events")


class Ghost(RB):
    """No foreign key in the database: ``ref_id`` may name an Org that does not exist."""

    __tablename__ = "ojd_ghost"
    id = mapped_column(Integer, primary_key=True)
    ref_id = mapped_column(Integer)
    ref = relationship(
        "Org",
        primaryjoin="Ghost.ref_id == Org.id",
        foreign_keys="Ghost.ref_id",
        viewonly=True,
    )


class Big(RB):
    __tablename__ = "ojd_big"
    id = mapped_column(Integer, primary_key=True)
    a = mapped_column(Integer)
    b = mapped_column(Text)
    c = mapped_column(Numeric(12, 3))
    d = mapped_column(DateTime(timezone=True))
    e = mapped_column(Uuid)
    f = mapped_column(pg.JSONB)
    g = mapped_column(ARRAY(Text))
    h = mapped_column(pg.DOUBLE_PRECISION)
    i = mapped_column(Boolean)
    j = mapped_column(Date)
    k = mapped_column(kind_type())


class Empty(RB):
    __tablename__ = "ojd_empty"
    id = mapped_column(Integer, primary_key=True)
    a = mapped_column(Text)
    b = mapped_column(Numeric)
    c = mapped_column(DateTime(timezone=True))
    kids = relationship("EmptyKid", back_populates="parent")


class EmptyKid(RB):
    __tablename__ = "ojd_empty_kid"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("ojd_empty.id"))
    parent = relationship("Empty", back_populates="kids")


def _rand_dt(rnd):
    base = datetime.datetime(1990, 1, 1, tzinfo=UTC)
    return base + datetime.timedelta(
        seconds=rnd.randint(0, 10**9), microseconds=_micros(rnd)
    )


def seed_graph(engine):
    rnd = random.Random(424242)
    orgs, profiles, teams, members, badges = [], [], [], [], []
    team_id = 2**40
    for oid in range(1, 26):
        orgs.append({
            "id": oid, "name": None if oid % 7 == 0 else rand_text(rnd, 12),
            "kind": None if oid % 5 == 0 else rnd.choice(list(Kind)),
            "meta": None if oid % 4 == 0 else rand_json(rnd, 1), "created": _rand_dt(rnd),
        })  # fmt: skip
        if oid % 3:
            profiles.append({
                "id": uuid.UUID(int=rnd.getrandbits(128)), "org_id": oid, "bio": rand_text(rnd, 20),
                "score": decimal.Decimal(rnd.randint(-(10**9), 10**9)) / 1000,
            })  # fmt: skip
        for _ in range(0 if oid % 6 == 0 else rnd.randint(1, 5)):
            team_id += rnd.randint(1, 7)
            teams.append(
                {
                    "id": team_id,
                    "org_id": oid,
                    "rank": rnd.choice([None, 1, 2, 2, 3]),
                    "label": rand_text(rnd, 10),
                }
            )
    for _ in range(3):
        team_id += 1
        teams.append({"id": team_id, "org_id": None, "rank": 1, "label": "orphan"})
    for team in teams:
        for _ in range(0 if team["id"] % 4 == 0 else rnd.randint(1, 4)):
            mid = uuid.UUID(int=rnd.getrandbits(128))
            members.append({
                "id": mid, "team_id": team["id"], "born": datetime.date(1950, 1, 1) + datetime.timedelta(days=rnd.randint(0, 20000) // 7 * 7),
                "joined": _rand_dt(rnd), "tags": [rand_text(rnd, 6) for _ in range(rnd.randint(0, 3))],
                "pay": decimal.Decimal(rnd.randint(-(10**9), 10**9)) / 10000,
            })  # fmt: skip
            for _ in range(rnd.randint(0, 3)):
                badges.append(
                    {"id": len(badges) + 1, "member_id": mid, "code": rand_text(rnd, 5)}
                )
    shelves = [
        {"a": a, "b": b, "note": None if a == 3 else rand_text(rnd, 5)}
        for a in range(1, 5)
        for b in ("x", 'y"z', "é", "")
    ]
    items = []
    for shelf in shelves:
        for _ in range(0 if shelf["a"] == 2 else rnd.randint(1, 3)):
            items.append(
                {
                    "id": len(items) + 1,
                    "shelf_a": shelf["a"],
                    "shelf_b": shelf["b"],
                    "qty": decimal.Decimal(rnd.randint(0, 10**6)) / 100,
                }
            )
    items += [
        {"id": 900, "shelf_a": None, "shelf_b": None, "qty": None},
        {"id": 901, "shelf_a": 1, "shelf_b": None, "qty": decimal.Decimal("0.0000001")},
    ]
    countries = [
        {"code": c, "name": rand_text(rnd, 8)} for c in ("VN", "US", "c'd", "é", "a b")
    ]
    cities = [
        {
            "id": i,
            "country_code": None
            if i % 9 == 0
            else rnd.choice(["VN", "US", "c'd", "é"]),
            "pop": rnd.randint(-(2**60), 2**60),
        }
        for i in range(1, 31)
    ]
    accounts = [
        {"id": uuid.UUID(int=rnd.getrandbits(128)), "owner": rand_text(rnd, 8)}
        for _ in range(8)
    ]
    txns = [
        {
            "id": i,
            "account_id": None if i % 11 == 0 else rnd.choice(accounts[:6])["id"],
            "amount": decimal.Decimal(rnd.randint(-(10**12), 10**12)) / 10**6,
            "at": _rand_dt(rnd),
        }
        for i in range(1, 41)
    ]
    days = [
        {"d": datetime.date.fromordinal(o), "label": rand_text(rnd, 5)}
        for o in (1, 730120, 730121, 3652059, 700000)
    ]
    events = [
        {
            "id": i,
            "day_d": None if i % 8 == 0 else rnd.choice(days[:4])["d"],
            "title": rand_text(rnd, 6),
        }
        for i in range(1, 25)
    ]
    ghosts = [
        {"id": i, "ref_id": rnd.choice([1, 2, 3, 9999, -5, None])} for i in range(1, 13)
    ]
    with engine.begin() as conn:
        for model, rows in (
            (Org, orgs), (Profile, profiles), (Team, teams), (Member, members), (Badge, badges), (Shelf, shelves),
            (Item, items), (Country, countries), (City, cities), (Account, accounts), (Txn, txns), (Day, days),
            (Event, events), (Ghost, ghosts),
        ):  # fmt: skip
            conn.execute(insert(model), rows)
        big = []
        for i in range(1, 5001):
            big.append({
                "id": i, "a": None if i % 13 == 0 else rnd.randint(-(2**31), 2**31 - 1), "b": None if i % 17 == 0 else rand_text(rnd, 30),
                "c": decimal.Decimal(rnd.randint(-(10**11), 10**11)) / 1000, "d": _rand_dt(rnd), "e": uuid.UUID(int=rnd.getrandbits(128)),
                "f": rand_json(rnd, 2) if i % 3 else None, "g": [rand_text(rnd, 8) for _ in range(rnd.randint(0, 3))],
                "h": rnd.uniform(-1e9, 1e9), "i": rnd.random() < 0.5, "j": datetime.date.fromordinal(rnd.randint(1, 3652059)),
                "k": rnd.choice(list(Kind)),
            })  # fmt: skip
        conn.execute(insert(Big), big)


# -- the database fixture -----------------------------------------------------------------


class Db:
    def __init__(self, dsn):
        self.dsn = dsn
        self.conn = psycopg2.connect(dsn)
        self.conn.autocommit = True
        self.cur = self.conn.cursor()
        self.engine = create_engine(
            _sync_url(dsn), connect_args={"options": "-c TimeZone=UTC"}
        )
        self.tables = {}
        self.models = {}
        self.literals = {}

    def close(self):
        self.engine.dispose()
        self.conn.close()

    def _insert(self, table, sql, rows):
        for start in range(0, len(rows), 100):
            chunk = rows[start : start + 100]
            args = b",".join(self.cur.mogrify(f"(%s, %s::{sql})", row) for row in chunk)
            self.cur.execute(f"INSERT INTO {table} VALUES ".encode() + args)

    def model(self, table, sa_type):
        if table not in self.models:
            self.models[table] = type(
                f"M_{table}",
                (TypeBase,),
                {
                    "__tablename__": table,
                    "id": mapped_column(Integer, primary_key=True),
                    "v": mapped_column(sa_type()),
                },
            )
        return self.models[table]

    def build(self, table, attrs):
        """A model of ``table`` with the columns ``attrs`` (made once: a test runs once per event loop)."""
        if table not in self.models:
            self.models[table] = type(
                f"M_{table}",
                (TypeBase,),
                {
                    "__tablename__": table,
                    "id": mapped_column(Integer, primary_key=True),
                    **attrs,
                },
            )
        return self.models[table]

    def fresh(self, table, ddl):
        self.cur.execute(f"DROP TABLE IF EXISTS {table}")
        self.cur.execute(f"CREATE TABLE {table} ({ddl})")

    def ensure(self, case):
        """The case's table: edge rows (ids 1..), seeded random rows (ids ``seed * 1000 + i``)
        and, for the values that need the general path, ``<table>_fb`` (id 0 is a value the
        engine renders, the rest are the fallback literals that the server accepts)."""
        table = f"ojd_ty_{case.key}"
        if table in self.tables:
            return self.tables[table]
        self.cur.execute(f"CREATE TABLE {table} (id int PRIMARY KEY, v {case.sql})")
        rows = list(enumerate(case.edge, 1))
        assert len(rows) < 1000
        for seed in SEEDS:
            rnd = random.Random(seed * 100003 + zlib.crc32(case.key.encode()))
            for i in range(PER_SEED):
                rows.append(
                    (seed * 1000 + i, None if rnd.random() < 0.1 else case.gen(rnd))
                )
        self._insert(table, case.sql, rows)
        self.literals[table] = dict(rows)
        fallback = {}
        if case.fallback:
            self.cur.execute(
                f"CREATE TABLE {table}_fb (id int PRIMARY KEY, v {case.sql})"
            )
            warm = next(x for x in case.edge if x is not None)
            self._insert(f"{table}_fb", case.sql, [(0, warm)])
            for i, literal in enumerate(case.fallback, 1):
                try:
                    self._insert(f"{table}_fb", case.sql, [(i, literal)])
                except psycopg2.Error:
                    continue  # this server does not know the value
                fallback[i] = literal
        self.tables[table] = fallback
        return fallback

    def case_model(self, case):
        return self.model(f"ojd_ty_{case.key}", case.sa)


@pytest.fixture(scope="module")
def db(dsn):
    handle = Db(dsn)
    _sweep(handle.cur)
    handle.cur.execute(
        "CREATE TYPE ojd_kind AS ENUM ("
        + ",".join("'" + x.replace("'", "''") + "'" for x in KIND_LABELS)
        + ")"
    )
    RB.metadata.create_all(handle.engine)
    seed_graph(handle.engine)
    try:
        yield handle
    finally:
        handle.close()
        cleaner = psycopg2.connect(dsn)
        cleaner.autocommit = True
        try:
            _sweep(cleaner.cursor())
        finally:
            cleaner.close()


# -- the check --------------------------------------------------------------------------------


async def attempt(coro):
    try:
        return await coro
    except Exception as error:  # noqa: BLE001 - compared by class
        return error


def tag(row_id, literals):
    where = f"seed {row_id // 1000}" if row_id >= 1000 else "edge"
    literal = literals.get(row_id) if literals else None
    return f"id={row_id} ({where}{'' if literal is None else f', literal {literal!r:.80}'})"


def row_problems(doc, ref, literals, limit=3):
    """The first ``limit`` rows (by id) where ``doc`` and ``ref`` differ."""
    out = []
    if len(doc) != len(ref):
        return [f"{len(doc)} rows, expected {len(ref)}"]
    for d, r in zip(doc, ref, strict=True):
        found = same(d, r)
        if found:
            out.append(f"{tag(r.get('id', -1), literals)}: {found}")
            if len(out) == limit:
                break
    return out


async def check(
    db,
    orm,
    model,
    label,
    *,
    load=None,
    oracle=True,
    f32=False,
    calls=CALLS,
    literals=None,
    skip_calls=0,
    **kw,
):
    """Problems (a list of strings) of ``find_json(model, load=load, **kw)`` called ``calls``
    times: each answer must equal the encoding of ``find``'s records, the keys must be in
    contract order, and the last answer must equal the oracle's rows (psycopg2). When
    ``find`` raises, every ``find_json`` must raise the same class; when a value has no
    JSON form every ``find_json`` must raise ``TypeError``."""
    problems = []
    expected_error = ref = records = None
    found = await attempt(orm.find(model, load=load, **kw))
    if isinstance(found, Exception):
        expected_error = found.__class__
    else:
        records = [record._asdict() for record in found]
        try:
            ref = reference(records)
        except Unrenderable:
            expected_error = TypeError
    outs = [await attempt(orm.find_json(model, load=load, **kw)) for _ in range(calls)]
    for call, out in enumerate(outs):
        if call < skip_calls:
            continue
        where = f"{label} call {call + 1}"
        if expected_error is not None:
            if out.__class__ is not expected_error:
                problems.append(
                    f"{where}: expected {expected_error.__name__}, got {out.__class__.__name__}"
                )
            continue
        if isinstance(out, Exception):
            problems.append(
                f"{where}: raised {out.__class__.__name__}: {str(out)[:100]}"
            )
            continue
        if out.__class__ is not bytes:
            problems.append(f"{where}: returned {out.__class__.__name__}")
            continue
        try:
            doc = json.loads(out.decode("utf-8"))
        except ValueError as error:
            problems.append(f"{where}: not JSON ({error}): {out[:80]!r}")
            continue
        for found_problem in row_problems(doc, ref, literals):
            problems.append(f"{where}: {found_problem}")
        if doc.__class__ is list and len(doc) == len(ref):
            for d, r in zip(doc, ref, strict=True):
                wrong = key_order(d, r, model, load)
                if wrong:
                    problems.append(f"{where}: {wrong}")
                    break
    last = outs[-1] if outs else None
    if oracle and expected_error is None and last.__class__ is bytes and not problems:
        try:
            expect = reference(
                oracle_rows(
                    db.engine,
                    model,
                    kw.get("where"),
                    kw.get("order_by"),
                    kw.get("limit"),
                    kw.get("offset"),
                    load,
                )
            )
        except Exception:  # noqa: BLE001 - psycopg2 cannot read this value: nothing to compare with
            return problems
        doc = json.loads(last)
        if len(doc) != len(expect):
            problems.append(
                f"{label} vs oracle: {len(doc)} rows, expected {len(expect)}"
            )
        else:
            for d, r in zip(doc, expect, strict=True):
                found_problem = same(d, r, f32=f32)
                if found_problem:
                    problems.append(
                        f"{label} vs oracle: {tag(r.get('id', -1), literals)}: {found_problem}"
                    )
                    break
    return problems


def report(problems):
    assert not problems, f"{len(problems)} problems:\n" + "\n".join(problems[:25])


# -- helper self-tests (no database) -----------------------------------------------------


def test_same_is_exact():
    assert (
        same({"a": [1, 2.5, "x", None, True]}, {"a": [1, 2.5, "x", None, True]}) is None
    )
    assert same(1, True) and same(True, 1) and same(1, 1.0) and same(1.0, 1)
    assert same(0.0, -0.0) and same(-0.0, 0.0)
    assert same(math.nan, math.nan) is None and same(math.nan, 1.0)
    assert same(math.inf, math.inf) is None and same(math.inf, -math.inf)
    assert same("1E-7", "0.0000001") and same("1E-7", "1E-7") is None
    assert (
        same([1], [1, 2])
        and same({"a": 1}, {"b": 1})
        and same(None, 0)
        and same("", None)
    )
    assert same(0.1, _f32(0.1)) and same(0.1, _f32(0.1), f32=True) is None


def test_reference_follows_the_contract():
    assert reference(
        [{
            "u": uuid.UUID("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"), "t": datetime.datetime(2020, 1, 1, tzinfo=UTC),
            "d": decimal.Decimal("1E-7"), "e": Kind.m1, "x": [datetime.time(1, 2, 3, 4), None, float("-inf")],
        }]
    ) == [{"u": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "t": "2020-01-01T00:00:00+00:00", "d": "1E-7", "e": "it's",
           "x": ["01:02:03.000004", None, float("-inf")]}]  # fmt: skip
    with pytest.raises(Unrenderable):
        reference([{"v": object()}])


def test_generated_literals_are_valid_array_literals():
    assert (
        arr_lit([["a", None], ['q"\\', "NULL"]]) == '{{"a",NULL},{"q\\"\\\\","NULL"}}'
    )
    assert arr_lit([]) == "{}"
    assert len(escape_strings()) > 300 and re.fullmatch(
        r"x+", escape_strings(subset=True)[-1]
    )


# -- the type matrix: edge lists and seeded random rows ---------------------------------------


async def run_cases(db, orm, cases):
    problems = []
    for case in cases:
        db.ensure(case)
        table = f"ojd_ty_{case.key}"
        problems += await check(
            db, orm, db.case_model(case), case.key, oracle=case.oracle and not case.unrenderable, f32=case.f32,
            literals=db.literals[table],
        )  # fmt: skip
    return problems


@pytest.mark.parametrize("family", list(FAMILIES))
def test_scalar_family(run, db, family):
    report(run(lambda orm: run_cases(db, orm, FAMILIES[family])))


@pytest.mark.parametrize("family", list(ARRAY_FAMILIES))
def test_array_family(run, db, family):
    report(run(lambda orm: run_cases(db, orm, ARRAY_FAMILIES[family])))


def test_types_the_general_path_renders(run, db):
    """interval, bytea, timetz, money... are not rendered by the engine: ``find_json`` answers
    from the records, as ``jsonenc`` documents (``str(timedelta)``, hex, ``isoformat()``)."""
    report(run(lambda orm: run_cases(db, orm, FALLBACK_OK)))


def test_types_without_a_json_form_raise_type_error_every_time(run, db):
    """The contract names no JSON form for inet / cidr / ranges: the facade raises ``TypeError``
    from the general path, on the first call and on every later one (the engine must not
    answer instead, nor change its mind)."""
    report(run(lambda orm: run_cases(db, orm, UNRENDERABLE)))


def engine_plans(orm):
    """The ``find_json`` plans whose result the engine renders (``spec`` is set once a plan has seen
    its columns and is empty when the engine cannot render the plan's result). Internals, read only
    to prove that the tests above exercise the engine and not just the general path."""
    return [plan for plan in orm._plans.values() if getattr(plan, "spec", None)]


@pytest.mark.parametrize("group", ["scalar", "array"])
def test_every_documented_type_is_rendered_by_the_engine(run, db, group):
    """The engine renders bool, ints, oid, floats, numeric, text, uuid, date, time, timestamp, jsonb,
    json, enums and arrays of them: after three calls the plan of each such table (values that need
    the general path are in other tables) must be on the engine's path. A type that silently stays
    on the general path would make every other test of this file prove nothing about the engine."""
    families = (
        FAMILIES
        if group == "scalar"
        else {
            k: v
            for k, v in ARRAY_FAMILIES.items()
            if k not in ("fallback_ok", "unrenderable")
        }
    )
    cases = [c for fam in families.values() for c in fam]

    async def scenario(orm):
        off = []
        for case in cases:
            db.ensure(case)
            model = db.case_model(case)
            for _ in range(CALLS):
                await orm.find_json(model, limit=5)
            if not engine_plans(orm):
                off.append(case.key)
            orm._plans.clear()
        return off

    off = run(scenario)
    assert not off, f"tables the engine did not render: {off}"


class Corrupting:
    """An ``Orm`` whose ``find_json`` answers are altered by ``mutate`` (to prove that ``check`` notices)."""

    def __init__(self, orm, mutate):
        self.orm, self.mutate = orm, mutate

    def find(self, *args, **kw):
        return self.orm.find(*args, **kw)

    async def find_json(self, *args, **kw):
        return json.dumps(
            self.mutate(json.loads(await self.orm.find_json(*args, **kw)))
        ).encode()


def _everywhere(doc, change):
    if doc.__class__ is list:
        return [_everywhere(x, change) for x in doc]
    if doc.__class__ is dict:
        return {k: _everywhere(v, change) for k, v in doc.items()}
    return change(doc)


@pytest.mark.parametrize(
    ("case_key", "mutate"),
    [
        (
            "numeric",
            lambda d: _everywhere(
                d, lambda v: v.replace("E-7", "e-7") if v.__class__ is str else v
            ),
        ),
        ("numeric", lambda d: _everywhere(d, lambda v: v + "0" if v == "1.50" else v)),
        (
            "bool",
            lambda d: _everywhere(d, lambda v: int(v) if v.__class__ is bool else v),
        ),
        (
            "int4",
            lambda d: _everywhere(
                d, lambda v: float(v) if v.__class__ is int and v > 100000 else v
            ),
        ),
        (
            "float8",
            lambda d: _everywhere(
                d, lambda v: 0.0 if v.__class__ is float and str(v) == "-0.0" else v
            ),
        ),
        (
            "float8",
            lambda d: _everywhere(
                d, lambda v: 5.0 if v.__class__ is float and math.isnan(v) else v
            ),
        ),
        (
            "uuid",
            lambda d: _everywhere(d, lambda v: v.upper() if v.__class__ is str else v),
        ),
        (
            "timestamptz",
            lambda d: _everywhere(
                d, lambda v: v.replace("+00:00", "Z") if v.__class__ is str else v
            ),
        ),
        ("timestamp", lambda d: d[:-1]),
        (
            "text",
            lambda d: _everywhere(
                d, lambda v: v.replace("\x7f", "\\u007f") if v.__class__ is str else v
            ),
        ),
        ("jsonb", lambda d: _everywhere(d, lambda v: 1 if v is True else v)),
        (
            "int4_arr",
            lambda d: [{**row, "v": row["v"] and row["v"][::-1]} for row in d],
        ),
        (
            "enum",
            lambda d: _everywhere(
                d, lambda v: v.replace(" ", "_") if v.__class__ is str else v
            ),
        ),
        ("int8", lambda d: [dict(reversed(list(row.items()))) for row in d]),
    ],
    ids=lambda x: x if isinstance(x, str) else "mutation",
)
def test_the_check_notices_a_wrong_renderer(run, db, case_key, mutate):
    case = next(c for c in ALL_CASES if c.key == case_key)
    db.ensure(case)

    async def scenario(orm):
        return await check(
            db,
            Corrupting(orm, mutate),
            db.case_model(case),
            case_key,
            oracle=False,
            literals=db.literals[f"ojd_ty_{case_key}"],
        )

    assert run(scenario), f"a corrupted {case_key} rendering went unnoticed"


# -- values that force the general path, each on a plan that has been using the engine ---------


def fallback_cases(cases):
    return [case for case in cases if case.fallback]


async def probe_fallbacks(db, dsn, cases):
    problems = []
    for case in cases:
        fallback = db.ensure(case)
        table = f"ojd_ty_{case.key}_fb"
        model = db.model(f"ojd_ty_{case.key}_fb", case.sa)
        for row_id, literal in fallback.items():
            async with open_orm(dsn) as orm:
                warm = await check(
                    db, orm, model, f"{case.key} warm-up", oracle=False, where={"id": 0}
                )
                problems += warm
                problems += await check(
                    db,
                    orm,
                    model,
                    f"{case.key} {literal!r}",
                    oracle=False,
                    literals={row_id: literal},
                    where={"id": row_id},
                )
            assert table
    return problems


@pytest.mark.parametrize("group", ["scalar", "array"])
def test_values_the_engine_cannot_render_fall_back_exactly(run, db, dsn, group):
    cases = fallback_cases(
        [
            c
            for fam in (FAMILIES if group == "scalar" else ARRAY_FAMILIES).values()
            for c in fam
        ]
        + (FALLBACK_OK if group == "scalar" else ARRAY_FAMILIES["fallback_ok"])
    )
    assert cases
    report(run(lambda orm: probe_fallbacks(db, dsn, cases)))


def test_fallback_value_appearing_after_the_engine_path_is_active(run, db, dsn):
    """A plan whose first answers came from the engine meets '24:00:00', an infinite date and an
    out-of-range timestamp: the answer is still the general path's, and so are the ones after."""
    for name, sql, good, late in (
        ("time", "time", ["10:00:00", "23:59:59.999999"], ["24:00:00"]),
        (
            "date",
            "date",
            ["2020-01-01", "0001-01-01"],
            ["infinity", "-infinity", "10000-01-01"],
        ),
        (
            "timestamp",
            "timestamp",
            ["2020-01-01 10:00:00", "9999-12-31 23:59:59.999999"],
            ["infinity", "-infinity", "10000-01-01 00:00:00"],
        ),
        (
            "timestamptz",
            "timestamptz",
            ["2020-01-01 10:00:00+00"],
            ["infinity", "-infinity", "9999-12-31 23:00:00-05"],
        ),
        ("interval", "interval", ["1 day"], ["infinity"]),
    ):
        db.fresh(f"ojd_late_{name}", f"id int PRIMARY KEY, v {sql}")
        db._insert(f"ojd_late_{name}", sql, list(enumerate(good, 1)))
    models = {
        "time": db.model("ojd_late_time", Time), "date": db.model("ojd_late_date", Date),
        "timestamp": db.model("ojd_late_timestamp", DateTime),
        "timestamptz": db.model("ojd_late_timestamptz", lambda: DateTime(timezone=True)),
        "interval": db.model("ojd_late_interval", pg.INTERVAL),
    }  # fmt: skip

    db.cur.execute("SHOW server_version_num")
    # infinite intervals exist only from PostgreSQL 17
    interval_late = ["infinity"] if int(db.cur.fetchone()[0]) >= 170000 else []

    async def scenario(orm):
        problems = []
        for name, late in (
            ("time", ["24:00:00"]), ("date", ["infinity", "-infinity", "10000-01-01"]),
            ("timestamp", ["infinity", "-infinity", "10000-01-01 00:00:00"]),
            ("timestamptz", ["infinity", "-infinity", "9999-12-31 23:00:00-05"]), ("interval", interval_late),
        ):  # fmt: skip
            model = models[name]
            problems += await check(db, orm, model, f"{name} before", oracle=False)
            for offset, literal in enumerate(late, 10):
                db.cur.execute(
                    f"INSERT INTO ojd_late_{name} VALUES (%s, %s)", (offset, literal)
                )
                problems += await check(
                    db, orm, model, f"{name} after {literal}", oracle=False
                )
            db.cur.execute(f"DELETE FROM ojd_late_{name} WHERE id >= 10")
            problems += await check(
                db, orm, model, f"{name} after delete", oracle=False
            )
        return problems

    report(run(scenario))


# -- one wide table of every engine-rendered type, random rows -----------------------------------


def test_wide_table_of_all_rendered_types_random_rows(run, db):
    engine_families = [
        fam
        for key, fam in {
            **FAMILIES,
            **{f"{k}[]": v for k, v in ARRAY_FAMILIES.items()},
        }.items()
        if not key.startswith(("fallback_ok", "unrenderable"))
    ]
    cases = [c for fam in engine_families for c in fam if c.key != "name"]
    # multi-dimensional enum arrays have their own test: they fail on the first call of a plan
    flat = lambda rnd: arr_lit(
        [
            None if rnd.random() < 0.15 else gen_kind(rnd)
            for _ in range(rnd.randint(0, 4))
        ]
    )
    gens = [flat if c.key == "enum_arr" else c.gen for c in cases]
    columns = {f"c{i}": mapped_column(c.sa()) for i, c in enumerate(cases)}
    model = db.build("ojd_wide", columns)
    db.fresh(
        "ojd_wide",
        "id int PRIMARY KEY, "
        + ", ".join(f"c{i} {c.sql}" for i, c in enumerate(cases)),
    )
    template = "(%s, " + ", ".join(f"%s::{c.sql}" for c in cases) + ")"
    rows = []
    for seed in SEEDS:
        rnd = random.Random(seed)
        for i in range(PER_SEED):
            rows.append(
                (
                    seed * 1000 + i,
                    *[None if rnd.random() < 0.15 else gen(rnd) for gen in gens],
                )
            )
    for start in range(0, len(rows), 50):
        args = b",".join(
            db.cur.mogrify(template, row) for row in rows[start : start + 50]
        )
        db.cur.execute(b"INSERT INTO ojd_wide VALUES " + args)

    async def scenario(orm):
        problems = await check(db, orm, model, "wide", oracle=False)
        problems += await check(
            db,
            orm,
            model,
            "wide page",
            oracle=False,
            order_by=["-id"],
            limit=37,
            offset=11,
        )
        # the oracle compares what psycopg2 can read of every column but float4 (exact widening)
        problems += await check(
            db,
            orm,
            model,
            "wide vs oracle",
            oracle=True,
            f32=True,
            where={"id": ("in", [rows[i][0] for i in range(0, len(rows), 13)])},
        )
        return problems

    report(run(scenario))


# -- relationships --------------------------------------------------------------------------------

LOADS = [
    (Org, {}),
    (Org, {"teams": {}}),
    (Org, {"teams": {"members": {"badges": {}}}}),
    (Org, {"profile": {}}),
    (Org, {"teams": {"members": {}}, "profile": {}}),
    (Team, {"org": {"profile": {}}, "members": {"badges": {}}}),
    (Team, {"org": {"teams": {"members": {}}}}),
    (Member, {"team": {"org": {}}, "badges": {}}),
    (Badge, {"member": {"team": {"org": {"teams": {}}}}}),
    (Profile, {"org": {"teams": {}}}),
    (Shelf, {"items": {}}),
    (Item, {"shelf": {"items": {}}}),
    (Country, {"cities": {}}),
    (City, {"country": {"cities": {}}}),
    (Account, {"txns": {}}),
    (Txn, {"account": {"txns": {}}}),
    (Day, {"events": {}}),
    (Event, {"day": {"events": {}}}),
    (Ghost, {"ref": {"teams": {"members": {}}}}),
]


def graph_kwargs(model):
    pk = [c.key for c in model.__mapper__.primary_key]
    return [
        {},
        {"limit": 6},
        {"limit": 4, "offset": 2, "order_by": ["-" + pk[0]]},
        {"offset": 3},
        {
            "where": {
                pk[0]: (
                    "ge",
                    {"Team": 2**40 + 20, "Member": uuid.UUID(int=2**127)}.get(
                        model.__name__, 3
                    ),
                )
            }
        }
        if pk[0] not in ("code", "d", "a")
        else {"limit": 2},
        {"where": {pk[0]: ("in", [])}},
    ]


@pytest.mark.parametrize("load_index", range(len(LOADS)))
def test_loaded_relationships(run, db, load_index):
    model, load = LOADS[load_index]

    async def scenario(orm):
        problems = []
        for kw in graph_kwargs(model):
            problems += await check(
                db, orm, model, f"{model.__name__} load={load} {kw}", load=load, **kw
            )
        return problems

    report(run(scenario))


def test_to_one_without_a_row_and_parents_without_children(run, db):
    async def scenario(orm):
        ghosts = json.loads(await orm.find_json(Ghost, load={"ref": {}}))
        orgs = json.loads(
            await orm.find_json(Org, where={"id": 6}, load={"teams": {}, "profile": {}})
        )
        again = json.loads(await orm.find_json(Ghost, load={"ref": {}}))
        return ghosts, again, orgs

    ghosts, again, orgs = run(scenario)
    assert ghosts == again
    assert any(
        g["ref"] is None and g["ref_id"] == 9999 for g in ghosts
    )  # a key that matches no row
    assert any(g["ref"] is None and g["ref_id"] is None for g in ghosts)
    assert any(g["ref"] is not None and g["ref"]["id"] == g["ref_id"] for g in ghosts)
    assert (
        orgs[0]["teams"] == [] and orgs[0]["profile"] is None
    )  # org 6: no children, no profile


def test_children_are_in_the_relationship_order(run, db):
    async def scenario(orm):
        for _ in range(3):
            docs = json.loads(await orm.find_json(Org, load={"teams": {"members": {}}}))
            for org in docs:
                # PostgreSQL: DESC puts NULLs first
                keys = [
                    (t["rank"] is not None, -(t["rank"] or 0), t["id"])
                    for t in org["teams"]
                ]
                assert keys == sorted(keys), (org["id"], keys)
                for team in org["teams"]:
                    born = [(m["born"], m["id"]) for m in team["members"]]
                    assert born == sorted(born)

    run(scenario)


# -- empty, big, new rows under an old plan ---------------------------------------------------------


def test_empty_table_is_an_empty_array(run, db):
    db.cur.execute("TRUNCATE ojd_empty, ojd_empty_kid")

    async def scenario(orm):
        out = []
        for load in (None, {"kids": {}}):
            for _ in range(CALLS):
                out.append(await orm.find_json(Empty, load=load))
        problems = await check(db, orm, Empty, "empty", load={"kids": {}})
        return out, problems

    out, problems = run(scenario)
    assert [json.loads(x) for x in out] == [[]] * len(out)
    assert all(x.__class__ is bytes for x in out)
    report(problems)


def test_plan_that_saw_no_rows_renders_rows_added_later(run, db):
    db.cur.execute("TRUNCATE ojd_empty, ojd_empty_kid")

    async def scenario(orm):
        load = {"kids": {}}
        problems = await check(db, orm, Empty, "before", load=load)
        db.cur.execute(
            "INSERT INTO ojd_empty VALUES (1, 'a\"b', 1.50, '2020-01-01 00:00:00.5+00'), (2, NULL, NULL, NULL), (3, 'é', 1e-7, '9999-12-31 23:59:59.999999+00')"
        )
        db.cur.execute(
            "INSERT INTO ojd_empty_kid VALUES (1, 1), (2, 1), (3, 3), (4, NULL)"
        )
        problems += await check(db, orm, Empty, "after insert", load=load)
        db.cur.execute("DELETE FROM ojd_empty_kid WHERE id = 1")
        problems += await check(
            db, orm, Empty, "after delete", load=load, where={"id": ("ne", 2)}
        )
        db.cur.execute("TRUNCATE ojd_empty, ojd_empty_kid")
        problems += await check(db, orm, Empty, "emptied again", load=load)
        return problems

    report(run(scenario))


def test_five_thousand_rows(run, db):
    async def scenario(orm):
        problems = await check(db, orm, Big, "5000 rows")
        problems += await check(
            db,
            orm,
            Big,
            "5000 rows desc page",
            order_by=["-d", "id"],
            limit=1234,
            offset=77,
        )
        problems += await check(
            db,
            orm,
            Big,
            "5000 rows filtered",
            where={"a": ("ge", 0), "i": True},
            order_by=["-k"],
        )
        return problems

    report(run(scenario))


def test_five_thousand_rows_have_the_right_size_and_order(run, db):
    async def scenario(orm):
        return [await orm.find_json(Big) for _ in range(3)]

    for body in run(scenario):
        docs = json.loads(body)
        assert [d["id"] for d in docs] == list(range(1, 5001))
        assert body.startswith(b"[{") and body.endswith(b"}]")


# -- the session time zone must not change a byte ----------------------------------------------------


@pytest.mark.parametrize(
    "zone", ["Asia/Kolkata", "America/Sao_Paulo", "Pacific/Kiritimati", "Etc/GMT+12"]
)
def test_session_time_zone_does_not_change_the_output(run, db, dsn, zone):
    cases = [c for c in FAMILIES["datetime"] if c.key != "date"] + [
        c for c in ARRAY_FAMILIES["datetime"] if c.key.startswith("timestamp")
    ]
    cases += [c for c in FALLBACK_OK if c.key == "timetz"]
    for case in cases:
        db.ensure(case)
    db.cur.execute("SELECT current_database()")
    database = db.cur.fetchone()[0]
    db.cur.execute(f"ALTER DATABASE \"{database}\" SET TimeZone TO '{zone}'")
    try:
        probe = psycopg2.connect(dsn)
        try:
            cursor = probe.cursor()
            cursor.execute("SHOW TimeZone")
            assert cursor.fetchone()[0] == zone
        finally:
            probe.close()
        problems = run(lambda orm: run_cases(db, orm, cases))

        async def suffixes(orm):
            tstz = db.case_model(next(c for c in cases if c.key == "timestamptz"))
            body = await orm.find_json(tstz)
            body = await orm.find_json(tstz)
            return [row["v"] for row in json.loads(body)]

        values = run(suffixes)
    finally:
        db.cur.execute(f'ALTER DATABASE "{database}" RESET TimeZone')
    report(problems)
    assert all(v is None or v.endswith("+00:00") for v in values)


# -- identifiers that need escaping in the object keys -------------------------------------------------


def test_column_names_that_need_json_escaping(run, db):
    names = [
        'we"ird',
        "back\\slash",
        "é✓",
        "new\nline",
        "tab\t",
        "sp ace",
        "a'b",
        "\x01ctl",
        "日本語",
        "😀",
        "x" * 40,
        "k,]}",
    ]
    attrs = {}
    for i, name in enumerate(names):
        attrs[name] = mapped_column(Text if i % 2 else Integer)
    model = db.build("ojd_names", {n: attrs[n] for n in names})
    db.fresh(
        "ojd_names",
        "id int primary key, "
        + ", ".join(
            '"' + n.replace('"', '""') + '" ' + ("text" if i % 2 else "int")
            for i, n in enumerate(names)
        ),
    )
    for k in range(1, 6):
        db.cur.execute(
            "INSERT INTO ojd_names VALUES ("
            + ",".join(["%s"] * (len(names) + 1))
            + ")",
            (k, *[(f't{k}"\\' if i % 2 else k) for i in range(len(names))]),
        )

    async def scenario(orm):
        problems = await check(db, orm, model, "names", oracle=False)
        docs = json.loads(await orm.find_json(model))
        return problems, docs

    problems, docs = run(scenario)
    report(problems)
    assert list(docs[0]) == ["id", *names]


# -- JSON numbers the driver's value of ``find`` cannot hold ----------------------------------------------


@dataclasses.dataclass
class OobProbe:
    first: list
    engine: list


async def oob_probe(db, dsn, case):
    db.ensure(case)
    table = f"ojd_ty_{case.key}"
    model = db.case_model(case)
    out = OobProbe([], [])
    for row_id, literal in db.literals[table].items():
        if row_id >= 1000:
            continue
        if literal is None:
            continue
        async with open_orm(dsn) as orm:
            answers = [
                await attempt(orm.find_json(model, where={"id": row_id}))
                for _ in range(3)
            ]
            expect = reference(oracle_rows(db.engine, model, {"id": row_id}))
        for call, answer in enumerate(answers):
            bucket = out.first if call == 0 else out.engine
            if isinstance(answer, Exception):
                bucket.append(f"{literal!r:.60}: call {call + 1} raised {answer!r:.80}")
                continue
            found = same(json.loads(answer), expect)
            if found:
                bucket.append(f"{literal!r:.60}: call {call + 1}: {found}")
    return out


OOB_CASES = [
    Case("jsonb_oob", "jsonb", pg.JSONB, JSON_OOB, gen_jsonb),
    Case("json_oob", "json", pg.JSON, JSON_OOB, gen_json),
]


@pytest.mark.parametrize("case", OOB_CASES, ids=lambda c: c.key)
def test_json_numbers_beyond_what_find_decodes_are_exact_in_the_engine_path(
    run, db, dsn, case
):
    """Integers past 64 bits and ``1e1000`` are valid JSON: the engine copies the number, and
    ``json.loads`` of that equals the oracle's value (psycopg2 + ``json``)."""
    report(run(lambda orm: oob_probe(db, dsn, case)).engine)


@pytest.mark.parametrize("case", OOB_CASES, ids=lambda c: c.key)
def test_json_numbers_beyond_what_find_decodes_are_exact_on_the_first_call(
    run, db, dsn, case
):
    """The same rows on the first call of a plan, which answers from ``find``'s records: the
    pgflowrs driver decodes a JSON number past 64 bits as a float and ``1e1000`` as None, so the
    first answer differs from every later one and from the oracle."""
    report(run(lambda orm: oob_probe(db, dsn, case)).first)


# -- enum arrays ---------------------------------------------------------------------------------------


def test_multidimensional_enum_arrays_on_the_first_call_of_a_plan(run, db, dsn):
    """``find_json`` of a two-dimensional enum[] column: the first call renders from records and
    labels every element (``jsonenc``); the later calls come from the engine. All must be the
    same nested arrays."""
    cur = db.cur
    db.fresh("ojd_enum2", "id int PRIMARY KEY, v ojd_kind[]")
    cur.execute(
        "INSERT INTO ojd_enum2 VALUES (1, %s), (2, %s), (3, NULL), (4, '{}'), (5, %s)",
        (
            arr_lit([["plain", "it's"], ["with space", None]]),
            arr_lit([[["é✓", "NULL"], ["a,b", "{x}"]], [["日本語", "😀"], ["%", "-"]]]),
            f"[2:3]={arr_lit(['plain', None])}",
        ),
    )
    model = db.model("ojd_enum2", lambda: ARRAY(kind_type()))

    async def scenario(orm):
        return await check(db, orm, model, "enum[][]")

    report(run(scenario))
