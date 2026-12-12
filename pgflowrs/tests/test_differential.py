"""Differential value tests: every pgflowrs surface against asyncpg.

For each PostgreSQL type, hypothesis draws values and

* ``SELECT CAST(<param> AS <type>)`` runs through the sync DBAPI, the asyncio
  driver, SQLAlchemy (sync and async dialects) and ``FastDB``, and each result must be
  what asyncpg returns for the same value (same Python type, same value, same
  sign of zero, same scale of a numeric);
* the values are inserted (one statement, ``executemany`` below and above the
  array-bind threshold) and read back through asyncpg, which must hold exactly
  what was sent.

The README states the contract: asyncpg's Python types, except JSON/JSONB, which
come back parsed. asyncpg is given a json codec so the two compare as objects;
every other deviation is either in ``ALLOWED`` below, with the reason, or is a
bug and is pinned by an ``xfail(strict=True)`` test at the bottom, so that fixing
it turns the test red until the marker is removed.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import datetime
import decimal
import json
import math
import os
import struct
import uuid
from collections.abc import Callable
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import qa_support
from pgflowrs import asyncapi, dbapi

asyncpg = pytest.importorskip("asyncpg")
sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import text  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402

from pgflowrs import sqlalchemy_pgflowrs  # noqa: E402,F401  (registers the dialects)
from pgflowrs.fast import FastDB  # noqa: E402

D = decimal.Decimal
UTC = datetime.timezone.utc

# -- differences from asyncpg that are intended or inherent (each with its reason) ----
#
# 1. numeric with trailing integral zeros: asyncpg returns Decimal('1E+3'), the
#    engine's text form gives Decimal('1000'). Same value, same scale for every
#    fractional number; only the exponent of a whole number differs.
# 2. timestamptz at the very edges of datetime's range: asyncpg returns a NAIVE
#    datetime there (it cannot add the zone), pgflowrs returns the UTC-aware one.
# 3. uuid: asyncpg's value is its own ``uuid.UUID`` subclass; pgflowrs returns plain
#    ``uuid.UUID``. Equal values, both ``isinstance(x, uuid.UUID)``.
# 4. JSON/JSONB: documented (README "Type surface"): parsed objects, asyncpg is
#    given a decoder so both sides are objects.
ALLOWED = (
    "numeric exponent of whole numbers",
    "timestamptz at datetime.min/max is naive in asyncpg, aware in pgflowrs",
    "uuid is a plain uuid.UUID, asyncpg's is a subclass",
    "JSON/JSONB parsed (README)",
)


# -- comparison --------------------------------------------------------------------------


def _float_bits(x: float) -> bytes:
    return b"nan" if math.isnan(x) else struct.pack(">d", x)


def same(got: Any, want: Any) -> bool:
    """Same type, same value; floats bit for bit, numerics value and scale."""
    if isinstance(want, list):
        return (
            isinstance(got, list)
            and len(got) == len(want)
            and all(same(g, w) for g, w in zip(got, want))
        )
    if isinstance(want, dict):
        return (
            isinstance(got, dict)
            and got.keys() == want.keys()
            and all(same(got[k], want[k]) for k in want)
        )
    if isinstance(want, uuid.UUID):
        # asyncpg returns its own UUID subclass; the value is what matters
        return isinstance(got, uuid.UUID) and got == want
    if type(got) is not type(want):
        return False
    if isinstance(want, float):
        return _float_bits(got) == _float_bits(want)
    if isinstance(want, D):
        if want.is_nan() or got.is_nan():
            return want.is_nan() and got.is_nan()
        if want.is_infinite() or got.is_infinite():
            return want == got
        if want != got:
            return False
        scale = lambda d: max(0, -d.as_tuple().exponent)  # noqa: E731
        return scale(got) == scale(want)
    if isinstance(want, datetime.datetime):
        return got == want and got.utcoffset() == want.utcoffset()
    return got == want


def describe(value: Any) -> str:
    return f"{type(value).__name__}:{value!r}"[:200]


# -- the drivers ------------------------------------------------------------------------


class Env:
    """All the connections of one event loop kind, driven from sync tests."""

    def __init__(self, dsn: str, loop_kind: str) -> None:
        self.dsn = dsn
        self.loop = qa_support.make_loop(loop_kind)
        self.loop_kind = loop_kind
        asyncio.set_event_loop(self.loop)
        self.sync = dbapi.connect(dsn)
        self.sa_url = dsn.replace("postgresql://", "postgresql+pgflowrs://", 1)
        self.sa_sync = sa.create_engine(self.sa_url, pool_size=1)
        self.go(self._open())

    async def _open(self) -> None:
        # no statement cache: qa_wide is dropped and re-created with other column
        # types between examples, and a cached INSERT would keep the old ones
        self.apg = await asyncpg.connect(self.dsn, statement_cache_size=0)
        for kind in ("json", "jsonb"):
            await self.apg.set_type_codec(
                kind, encoder=json.dumps, decoder=json.loads, schema="pg_catalog"
            )
        self.conn = await asyncapi.connect(self.dsn)
        url = self.dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)
        self.engine = create_async_engine(url, pool_size=2)
        self.fast = FastDB.from_engine(self.engine)

    def go(self, coro: Any, timeout: float = 60.0) -> Any:
        async def bounded() -> Any:
            return await asyncio.wait_for(coro, timeout)

        return self.loop.run_until_complete(bounded())

    def reset(self) -> None:
        """Leave no open transaction behind a failed test."""
        self.sync.rollback()
        self.go(self.conn.rollback())

    def close(self) -> None:
        async def shut() -> None:
            await self.fast.close()
            await self.engine.dispose()
            await self.conn.close()
            await self.apg.close()

        self.go(shut())
        self.sync.close()
        self.sa_sync.dispose()
        self.loop.close()
        asyncio.set_event_loop(None)

    def select(self, surface: str, ty: str, value: Any) -> Any:
        """One value out of ``SELECT CAST(<param> AS <ty>)`` on a surface."""
        return self.query(surface, f"SELECT CAST({{p}} AS {ty})", value)

    def query(self, surface: str, sql: str, value: Any) -> Any:
        """The first cell of ``sql`` (``{p}`` stands for the one parameter, bound
        in the surface's own placeholder style) with ``value`` bound."""
        if surface == "sync":
            cur = self.sync.cursor()
            try:
                cur.execute(sql.format(p="%s"), (value,))
                return cur.fetchone()[0]
            finally:
                self.sync.rollback()
        if surface == "sa_sync":
            with self.sa_sync.connect() as c:
                return c.execute(text(sql.format(p=":v")), {"v": value}).scalar()
        return self.go(self._query_async(surface, sql, value))

    async def _query_async(self, surface: str, sql: str, value: Any) -> Any:
        if surface == "async":
            cur = self.conn.cursor()
            try:
                await cur.execute(sql.format(p="%s"), (value,))
                return (await cur.fetchone())[0]
            finally:
                await self.conn.rollback()
        statement = text(sql.format(p=":v"))
        if surface == "sa_async":
            async with self.engine.connect() as c:
                return (await c.execute(statement, {"v": value})).scalar()
        if surface == "fast":
            return (await self.fast.execute(statement, {"v": value})).scalar()
        raise AssertionError(surface)

    def asyncpg_select(self, ty: str, value: Any) -> Any:
        async def one() -> Any:
            return (await self.apg.fetchrow(f"SELECT CAST($1 AS {ty})", value))[0]

        return self.go(one())

    def asyncpg_exec(self, sql: str, *args: Any) -> Any:
        return self.go(self.apg.execute(sql, *args))

    def asyncpg_fetch(self, sql: str, *args: Any) -> list[Any]:
        return self.go(self.apg.fetch(sql, *args))


SURFACES = ("sync", "async", "sa_sync", "sa_async", "fast")


def _loops() -> list[str]:
    kinds = os.environ.get("PGFLOWRS_QA_LOOPS", "asyncio,uvloop").split(",")
    out = []
    for kind in kinds:
        if kind == "uvloop":
            try:
                import uvloop  # noqa: F401
            except ImportError:
                continue
        out.append(kind)
    return out


@pytest.fixture(scope="module", params=_loops())
def env(request: pytest.FixtureRequest, dsn: str):
    e = Env(dsn, request.param)
    try:
        yield e
    finally:
        e.close()


@pytest.fixture(autouse=True)
def _clean_session(env: Env):
    yield
    env.reset()


# -- value strategies --------------------------------------------------------------------

_I2 = (-(2**15), 2**15 - 1)
_I4 = (-(2**31), 2**31 - 1)
_I8 = (-(2**63), 2**63 - 1)


def ints(lo: int, hi: int) -> st.SearchStrategy[int]:
    return st.one_of(st.integers(lo, hi), st.sampled_from([lo, hi, 0, 1, -1, lo + 1, hi - 1]))


def numerics() -> st.SearchStrategy[decimal.Decimal]:
    """Finite numerics: sign, up to 60 digits, scale from -60 to 120 (trailing
    zeros included, they are part of a numeric's display scale)."""
    return st.builds(
        lambda digits, sign, exp: D((sign, tuple(digits), exp)),
        st.lists(st.integers(0, 9), min_size=1, max_size=60),
        st.integers(0, 1),
        st.integers(-120, 60),
    )


_TEXT_ALPHABET = st.characters(blacklist_categories=("Cs",), blacklist_characters="\x00")
texts = st.one_of(
    st.text(_TEXT_ALPHABET, max_size=40),
    st.text(st.sampled_from("ab '\"\\\n\t%_,{}()éß€😀\u2028\u00a0\ufeff"), max_size=30),
    st.sampled_from(["", " ", "NULL", "null", "\\", "\\\\", "'", "''", '"', "{}", "{a,b}", "\\x00ff", "😀" * 5]),
)
_ZONES = st.builds(
    lambda minutes: datetime.timezone(datetime.timedelta(minutes=minutes)),
    st.integers(-23 * 60 - 59, 23 * 60 + 59),
)
timestamptz_values = st.datetimes(
    min_value=datetime.datetime(1, 1, 3),
    max_value=datetime.datetime(9999, 12, 29),
    timezones=st.one_of(st.just(UTC), _ZONES),
)
intervals = st.timedeltas(
    min_value=datetime.timedelta(days=-(10**8)), max_value=datetime.timedelta(days=10**8)
)
_JSON_NUM = st.one_of(
    st.integers(-(2**63), 2**64 - 1),
    st.floats(allow_nan=False, allow_infinity=False, min_value=-1e15, max_value=1e15).filter(
        lambda x: float(f"{x:.15g}") == x  # full-precision floats: see test_float8_full_precision
    ),
)
_JSON_TEXT = st.text(_TEXT_ALPHABET, max_size=12)
json_values = st.recursive(
    st.one_of(st.none(), st.booleans(), _JSON_NUM, _JSON_TEXT),
    lambda inner: st.one_of(
        st.lists(inner, max_size=4),
        st.dictionaries(_JSON_TEXT, inner, max_size=4),
    ),
    max_leaves=12,
)
# asyncpg reads a list inside a list as a further array dimension, so a jsonb[]
# element that is itself a JSON array cannot be handed to it: elements here are
# scalars and objects (arrays are covered by the jsonb column itself).
json_array_elements = st.one_of(
    st.booleans(),
    _JSON_NUM,
    _JSON_TEXT,
    st.dictionaries(_JSON_TEXT, json_values, max_size=3),
)


# Floats whose shortest repr has at most 15 significant digits parse exactly in any
# JSON parser; the engine's (serde_json without float_roundtrip) is off by one ulp
# on full-precision ones, pinned by test_float8_full_precision below.
_short_floats = st.floats(allow_nan=False, allow_infinity=False).filter(lambda x: float(f"{x:.15g}") == x)


@dataclasses.dataclass(frozen=True)
class Spec:
    name: str
    ty: str  # the SQL type
    values: st.SearchStrategy[Any]
    send: Callable[[Any], Any] = lambda v: v  # pgflowrs' parameter for a value
    bind: bool = True  # stored exactly as sent (False: padded, ...)
    column: str = ""  # DDL type when it differs

    @property
    def ddl(self) -> str:
        return self.column or self.ty


def _send_json(v: Any) -> Any:
    return json.dumps(v)


SCALARS = [
    Spec("int2", "int2", ints(*_I2)),
    Spec("int4", "int4", ints(*_I4)),
    Spec("int8", "int8", ints(*_I8)),
    Spec("float4", "float4", st.floats(width=32, allow_nan=False, allow_infinity=False)),
    Spec("float8", "float8", _short_floats),
    Spec("numeric", "numeric", numerics()),
    Spec("text", "text", texts),
    Spec("varchar", "varchar(40)", st.text(_TEXT_ALPHABET, max_size=40)),
    Spec("bpchar", "char(6)", st.text(st.characters(codec="ascii", categories=("L", "N")), max_size=6), bind=False),
    Spec("bytea", "bytea", st.binary(max_size=300)),
    Spec("bool", "bool", st.booleans()),
    Spec("uuid", "uuid", st.uuids()),
    Spec("date", "date", st.dates()),
    Spec("time", "time", st.times()),
    Spec("timestamp", "timestamp", st.datetimes()),
    Spec("timestamptz", "timestamptz", timestamptz_values),
    Spec("interval", "interval", intervals),
    Spec("jsonb", "jsonb", json_values, send=_send_json),
    Spec("json", "json", json_values, send=_send_json),
    Spec("oid", "oid", st.integers(0, 2**32 - 1)),
]

_ELEMENT_FOR_ARRAY = {
    "int2": SCALARS[0], "int4": SCALARS[1], "int8": SCALARS[2], "float4": SCALARS[3],
    "float8": SCALARS[4], "numeric": SCALARS[5], "text": SCALARS[6], "bytea": SCALARS[9],
    "bool": SCALARS[10], "uuid": SCALARS[11], "date": SCALARS[12], "time": SCALARS[13],
    "timestamp": SCALARS[14], "timestamptz": SCALARS[15], "interval": SCALARS[16],
    "jsonb": dataclasses.replace(SCALARS[17], values=json_array_elements),
}
ARRAYS = [
    Spec(
        f"{name}[]",
        f"{element.ty}[]",
        st.lists(st.one_of(st.none(), element.values), max_size=6),
        send=(lambda xs, send=element.send: [None if x is None else send(x) for x in xs]),
    )
    for name, element in _ELEMENT_FOR_ARRAY.items()
]


def _enum_labels() -> list[str]:
    return ["sad", "ok", "happy", "with space", "quo'te", "dq\"uote", "é😀", "UPPER", "a,b", "{x}"]


ENUM = Spec("enum", "qa_mood", st.sampled_from(_enum_labels()))
ENUM_ARRAY = Spec(
    "enum[]", "qa_mood[]", st.lists(st.one_of(st.none(), st.sampled_from(_enum_labels())), max_size=5)
)
DOMAIN = Spec("domain", "qa_posint", st.integers(1, 2**31 - 1))
DOMAIN_ARRAY = Spec(
    "domain[]", "qa_posint[]", st.lists(st.one_of(st.none(), st.integers(1, 2**31 - 1)), max_size=5)
)
USER_TYPES = [ENUM, ENUM_ARRAY, DOMAIN, DOMAIN_ARRAY]
ALL_SPECS = SCALARS + ARRAYS + USER_TYPES


@pytest.fixture(scope="module", autouse=True)
def user_types(dsn: str):
    """The enum and the domain the user-type specs use, and one table per spec
    for the insert round trip."""

    async def setup() -> None:
        c = await asyncpg.connect(dsn)
        try:
            await c.execute("DROP TYPE IF EXISTS qa_mood CASCADE; DROP DOMAIN IF EXISTS qa_posint CASCADE")
            labels = ", ".join("'" + label.replace("'", "''") + "'" for label in _enum_labels())
            await c.execute(f"CREATE TYPE qa_mood AS ENUM ({labels})")
            await c.execute("CREATE DOMAIN qa_posint AS int CHECK (value > 0)")
            for i, spec in enumerate(ALL_SPECS):
                await c.execute(f"DROP TABLE IF EXISTS qa_rt_{i}")
                await c.execute(f"CREATE TABLE qa_rt_{i} (i int PRIMARY KEY, v {spec.ddl})")
        finally:
            await c.close()

    async def teardown() -> None:
        c = await asyncpg.connect(dsn)
        try:
            for i in range(len(ALL_SPECS)):
                await c.execute(f"DROP TABLE IF EXISTS qa_rt_{i}")
            await c.execute("DROP DOMAIN IF EXISTS qa_posint CASCADE; DROP TYPE IF EXISTS qa_mood CASCADE")
        finally:
            await c.close()

    qa_support.run(setup())
    yield
    qa_support.run(teardown())


def _table(spec: Spec) -> str:
    return f"qa_rt_{ALL_SPECS.index(spec)}"


def _ids(spec: Spec) -> str:
    return spec.name


def _outcome(call: Callable[[], Any]) -> tuple[str, Any]:
    try:
        return "ok", call()
    except Exception as exc:  # noqa: BLE001 - the error type is part of the comparison
        return "error", f"{type(exc).__name__}: {str(exc)[:120]}"


# -- select direction ----------------------------------------------------------------------


@pytest.mark.parametrize("spec", ALL_SPECS, ids=_ids)
@given(data=st.data())
def test_select_equals_asyncpg(env: Env, spec: Spec, data: st.DataObject) -> None:
    value = data.draw(spec.values)
    want = env.asyncpg_select(spec.ty, value)
    for surface in SURFACES:
        kind, got = _outcome(lambda: env.select(surface, spec.ty, spec.send(value)))
        assert kind == "ok", (surface, spec.name, describe(value), got)
        assert same(got, want), (surface, spec.name, describe(value), describe(got), describe(want))


@given(data=st.data())
def test_select_null_is_none(env: Env, data: st.DataObject) -> None:
    spec = data.draw(st.sampled_from(ALL_SPECS))
    for surface in SURFACES:
        assert env.select(surface, spec.ty, None) is None, (surface, spec.name)


# -- insert direction ------------------------------------------------------------------------

_MODES = ("sync_one", "async_one", "sync_many", "async_many", "sa_async_many", "sa_sync_many")


def _insert(env: Env, mode: str, spec: Spec, values: list[Any]) -> None:
    try:
        _insert_rows(env, mode, spec, values)
    except BaseException:
        env.reset()
        raise


def _insert_rows(env: Env, mode: str, spec: Spec, values: list[Any]) -> None:
    table = _table(spec)
    sql = f"INSERT INTO {table} (i, v) VALUES (%s, %s)"
    rows = [(i, spec.send(v)) for i, v in enumerate(values)]
    if mode == "sync_one":
        cur = env.sync.cursor()
        for row in rows:
            cur.execute(sql, row)
        env.sync.commit()
    elif mode == "sync_many":
        env.sync.cursor().executemany(sql, rows)
        env.sync.commit()
    elif mode == "sa_sync_many":
        with env.sa_sync.begin() as c:
            c.execute(
                text(f"INSERT INTO {table} (i, v) VALUES (:i, :v)"),
                [{"i": i, "v": v} for i, v in rows],
            )
    else:

        async def go() -> None:
            if mode == "async_one":
                cur = env.conn.cursor()
                for row in rows:
                    await cur.execute(sql, row)
                await env.conn.commit()
            elif mode == "async_many":
                await env.conn.cursor().executemany(sql, rows)
                await env.conn.commit()
            else:
                async with env.engine.begin() as c:
                    await c.execute(
                        text(f"INSERT INTO {table} (i, v) VALUES (:i, :v)"),
                        [{"i": i, "v": v} for i, v in rows],
                    )

        env.go(go())


@pytest.mark.parametrize("spec", [s for s in ALL_SPECS if s.bind], ids=_ids)
@given(data=st.data())
def test_inserted_values_are_stored_exactly(env: Env, spec: Spec, data: st.DataObject) -> None:
    values = data.draw(st.lists(spec.values, min_size=1, max_size=20))
    mode = data.draw(st.sampled_from(_MODES))
    table = _table(spec)
    env.asyncpg_exec(f"TRUNCATE {table}")
    _insert(env, mode, spec, values)
    stored = [r["v"] for r in env.asyncpg_fetch(f"SELECT v FROM {table} ORDER BY i")]
    assert len(stored) == len(values), (mode, spec.name)
    for i, (got, sent) in enumerate(zip(stored, values)):
        assert same(got, _expected_store(spec, sent)), (mode, spec.name, i, describe(sent), describe(got))
    cur = env.sync.cursor()
    cur.execute(f"SELECT v FROM {table} ORDER BY i")
    read_back = [r[0] for r in cur.fetchall()]
    env.sync.rollback()
    assert same(read_back, stored), (mode, spec.name)


def _expected_store(spec: Spec, sent: Any) -> Any:
    """What asyncpg reads back for a value that was sent: the value itself, with
    the zone normalised for timestamptz (asyncpg returns UTC) and, for jsonb, the
    server's numeric (which has no negative zero) in place of -0.0."""
    if spec.ty == "timestamptz":
        return sent.astimezone(UTC)
    if spec.ty == "timestamptz[]":
        return [None if x is None else x.astimezone(UTC) for x in sent]
    if spec.ty in ("jsonb", "jsonb[]"):
        return _positive_zero(sent)
    return sent


def _positive_zero(value: Any) -> Any:
    if isinstance(value, float) and value == 0.0:
        return 0.0
    if isinstance(value, list):
        return [_positive_zero(v) for v in value]
    if isinstance(value, dict):
        return {k: _positive_zero(v) for k, v in value.items()}
    return value


@pytest.mark.parametrize("spec", [s for s in ALL_SPECS if s.bind], ids=_ids)
@given(data=st.data())
def test_pooled_async_insert_and_select(env: Env, spec: Spec, data: st.DataObject) -> None:
    """The same value through two statements on a ``Pool`` connection."""
    value = data.draw(spec.values)

    async def go() -> Any:
        pool = asyncapi.create_pool(env.dsn, max_size=2)
        try:
            async with pool.acquire() as c:
                cur = c.cursor()
                await cur.execute(f"SELECT CAST(%s AS {spec.ty})", (spec.send(value),))
                return (await cur.fetchone())[0]
        finally:
            await pool.close()

    got = env.go(go())
    assert same(got, env.asyncpg_select(spec.ty, value)), (spec.name, describe(value))


# -- allowed deviations, pinned ---------------------------------------------------------------


@pytest.mark.parametrize("value", [D("1E+3"), D("1E+100"), D("-5E+2"), D("100"), D("0E+5")])
def test_allowed_numeric_whole_number_exponent(env: Env, value: decimal.Decimal) -> None:
    """ALLOWED[0]: equal value, no fractional scale; only the exponent differs."""
    want = env.asyncpg_select("numeric", value)
    got = env.select("async", "numeric", value)
    assert got == want
    assert max(0, -got.as_tuple().exponent) == max(0, -want.as_tuple().exponent) == 0


@pytest.mark.parametrize(
    "value", [datetime.datetime(1, 1, 1, tzinfo=UTC), datetime.datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)]
)
def test_allowed_timestamptz_at_the_edge_of_datetime(env: Env, value: datetime.datetime) -> None:
    """ALLOWED[1]: pgflowrs keeps the UTC zone where asyncpg drops it."""
    want = env.asyncpg_select("timestamptz", value)
    got = env.select("async", "timestamptz", value)
    assert want.tzinfo is None and got.tzinfo is not None
    assert got.replace(tzinfo=None) == want


# -- directed edge values (documented behaviour, also run through every surface) ---------------


@pytest.mark.parametrize(
    ("ty", "value"),
    [
        ("int2", -32768), ("int2", 32767), ("int4", -(2**31)), ("int8", 2**63 - 1), ("int8", -(2**63)),
        ("float4", -0.0), ("float8", -0.0), ("float8", 5e-324), ("float8", 1.7976931348623157e308),
        ("float4", 1e-45), ("float4", 3.4028234663852886e38),
        ("numeric", D("-0.000")), ("numeric", D("0.000")), ("numeric", D("1E-100")), ("numeric", D("9" * 60 + "." + "9" * 60)),
        ("text", "\U0001f600\u0301\u200d\U0001f468"), ("text", "a\\b'c\"d\n\r\t"), ("text", "\ufffe\uffff"),
        ("bytea", b""), ("bytea", bytes(range(256))),
        ("uuid", uuid.UUID(int=0)), ("uuid", uuid.UUID(int=2**128 - 1)),
        ("date", datetime.date(1, 1, 1)), ("date", datetime.date(9999, 12, 31)),
        ("time", datetime.time(0, 0)), ("time", datetime.time(23, 59, 59, 999999)),
        ("timestamp", datetime.datetime(1, 1, 1)), ("timestamp", datetime.datetime(9999, 12, 31, 23, 59, 59, 999999)),
        ("timestamptz", datetime.datetime(2000, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=-12)))),
        ("interval", datetime.timedelta(0)), ("interval", datetime.timedelta(microseconds=1)),
        ("interval", datetime.timedelta.max), ("interval", datetime.timedelta.min),
        ("int4[]", []), ("int4[]", [None]), ("int4[]", [None, None]), ("text[]", ["NULL", None, "", "a,b", '"', "\\", "{}"]),
        ("numeric[]", [D("1.50"), None, D("-0.001")]),
    ],
)
def test_edge_values(env: Env, ty: str, value: Any) -> None:
    want = env.asyncpg_select(ty, value)
    for surface in SURFACES:
        got = env.select(surface, ty, value)
        assert same(got, want), (surface, ty, describe(value), describe(got), describe(want))


_INTERVAL_TEXTS = [
    "1 year", "-1 year", "1 year 2 mons 3 days 04:05:06.789", "-1 years -2 mons -3 days -04:05:06.789",
    "100 hours", "-100:00:00", "0.000001 sec", "-0.000001 sec", "1 mon 31 days", "-13 mons", "00:00:00",
    "13 months", "400 days", "-1 day +1 hour", "2 years -23 months", "-45 days 12:30:45.5",
]
_MIXED_SIGN_INTERVAL_TEXTS = ["-1 years -2 mons +3 days 04:05:06.7", "1 day -1 hour", "3 mons -3 days"]


_AS_INTERVAL = "SELECT CAST(CAST({p} AS text) AS interval)"


@pytest.mark.parametrize("literal", _INTERVAL_TEXTS)
def test_interval_text_forms(env: Env, literal: str) -> None:
    """Months and years (which a timedelta cannot be sent as) come back folded the
    way asyncpg folds them."""
    want = env.go(env.apg.fetchval("SELECT $1::text::interval", literal))
    for surface in SURFACES:
        got = env.query(surface, _AS_INTERVAL, literal)
        assert same(got, want), (surface, literal, describe(got), describe(want))


_PARTS = st.integers(0, 10**4)


@given(st.sampled_from([1, -1]), _PARTS, st.integers(0, 30), _PARTS, _PARTS, st.integers(0, 59), st.integers(0, 59), st.integers(0, 999999))
def test_interval_text_property(env: Env, sign: int, years: int, months: int, days: int, hours: int, minutes: int, seconds: int, micros: int) -> None:
    """Fields of one sign (a mixed-sign interval is pinned below)."""
    literal = (
        f"{sign * years} years {sign * months} months {sign * days} days {sign * hours} hours "
        f"{sign * minutes} minutes {'-' if sign < 0 else ''}{seconds}.{micros:06d} seconds"
    )
    want = env.go(env.apg.fetchval("SELECT $1::text::interval", literal))
    for surface in ("sync", "async", "fast"):
        got = env.query(surface, _AS_INTERVAL, literal)
        assert same(got, want), (surface, literal, describe(got), describe(want))


# -- ranges (read as text, built from text) ----------------------------------------------------


def _range_texts() -> st.SearchStrategy[str]:
    bound = st.integers(-1000, 1000)
    return st.one_of(
        st.just("empty"),
        st.builds(
            lambda lo, hi, lc, uc: f"{'[' if lc else '('}{'' if lo is None else lo},{'' if hi is None else hi}{']' if uc else ')'}",
            st.one_of(st.none(), bound), st.one_of(st.none(), bound), st.booleans(), st.booleans(),
        ),
    )


@given(st.data())
def test_range_text_round_trip(env: Env, data: st.DataObject) -> None:
    kind = data.draw(st.sampled_from(["int4range", "int8range", "numrange"]))
    literal = data.draw(_range_texts())
    sql = f"SELECT CAST(CAST({{p}} AS text) AS {kind})::text"
    try:
        want = env.go(env.apg.fetchval(f"SELECT CAST(CAST($1 AS text) AS {kind})::text", literal))
    except asyncpg.PostgresError:
        return  # a pair like (5,2) is invalid for the server; so it is for everyone
    for surface in ("sync", "async", "fast"):
        got = env.query(surface, sql, literal)
        assert got == want, (surface, kind, literal, got, want)


# -- multi-column, multi-row results: the decoder plan across shapes ------------------------------


@given(st.data())
def test_wide_result_with_every_type_equals_asyncpg(env: Env, data: st.DataObject) -> None:
    specs = data.draw(st.lists(st.sampled_from([s for s in ALL_SPECS if s.name not in ("jsonb[]",)]), min_size=1, max_size=8))
    n_rows = data.draw(st.sampled_from([1, 3, 8, 9, 40]))
    rows = [[data.draw(s.values) for s in specs] for _ in range(n_rows)]
    ddl = ", ".join(f"c{i} {s.ty}" for i, s in enumerate(specs))
    # one table per column-type list: a driver's cached SELECT * (server-side
    # prepared statement) fails with "cached plan must not change result type"
    # when its table comes back with other column types, as it does everywhere
    table = "qa_wide_" + hashlib.md5(ddl.encode()).hexdigest()[:10]
    env.asyncpg_exec(f"DROP TABLE IF EXISTS {table}")
    env.asyncpg_exec(f"CREATE TABLE {table} (n int, {ddl})")
    try:
        marks = ", ".join(f"${i + 2}" for i in range(len(specs)))
        for n, row in enumerate(rows):
            env.asyncpg_exec(f"INSERT INTO {table} VALUES ($1, {marks})", n, *row)
        sql = f"SELECT * FROM {table} ORDER BY n"
        want = [list(r.values())[1:] for r in env.asyncpg_fetch(sql)]
        for surface in ("sync", "async"):
            if surface == "sync":
                cur = env.sync.cursor()
                cur.execute(sql)
                got = [list(r)[1:] for r in cur.fetchall()]
                env.sync.rollback()
            else:
                async def go() -> list[list[Any]]:
                    cur = env.conn.cursor()
                    await cur.execute(sql)
                    out = [list(r)[1:] for r in await cur.fetchall()]
                    await env.conn.rollback()
                    return out

                got = env.go(go())
            assert same(got, want), (surface, [s.name for s in specs], n_rows)
    finally:
        env.asyncpg_exec(f"DROP TABLE IF EXISTS {table}")


# -- regressions of bugs fixed in the engine (fail on the old build) -------------------------------


@pytest.mark.parametrize("literal", _MIXED_SIGN_INTERVAL_TEXTS)
def test_interval_mixed_signs(env: Env, literal: str) -> None:
    """interval_binary_to_text used to render the sign of the whole value
    ('1 day -1 hour' read as -1 day 01:00:00); every field has its own sign."""
    want = env.go(env.apg.fetchval("SELECT $1::text::interval", literal))
    assert same(env.query("sync", _AS_INTERVAL, literal), want)


@pytest.mark.parametrize("value", [7490440533011647.0, 3.402823466e38, 1.68285435611786e-305, 5.54776989199875e-165])
def test_float8_parameters_are_exact(env: Env, value: float) -> None:
    """serde_json without float_roundtrip parsed 3.402823466e+38 as
    3.4028234659999998e+38: a float8 parameter was off by one ulp."""
    assert same(env.select("async", "float8", value), value)
    if abs(value) < 1e15:  # a jsonb integer beyond 64 bits is the pinned big-integer bug
        assert same(env.select("sync", "jsonb", json.dumps(value)), env.asyncpg_select("jsonb", value))


@pytest.mark.parametrize("value", [D("-1E-8"), D("-0E-8"), D("-0E-7"), D("-1.5E+10"), D("-123E+2"), D("-1.25E-130")])
def test_negative_numeric_in_exponent_form(env: Env, value: decimal.Decimal) -> None:
    """numeric_text_to_sql counted the sign as a digit when it expanded the
    exponent: -1E-8 was bound as '0.000000-1' (garbage or 'invalid digit')."""
    assert same(env.select("sync", "numeric", value), env.asyncpg_select("numeric", value))


@pytest.mark.parametrize("literal", ["a%", "50%", "%b%", "%%"])
def test_percent_in_a_quoted_literal_of_a_sqlalchemy_text(env: Env, literal: str) -> None:
    """SQLAlchemy's text() doubles the % of 'a%' to 'a%%' for a pyformat driver; the
    driver must undo it as psycopg2 does (the value used to come back as 'a%%')."""
    for surface in ("sa_sync", "sa_async", "fast"):
        got = env.query(surface, f"SELECT '{literal}' || CAST({{p}} AS text)", "x")
        assert got == literal + "x", (surface, got)


@pytest.mark.parametrize("spec", [DOMAIN, DOMAIN_ARRAY], ids=_ids)
@pytest.mark.parametrize("value", [1, 1000, 2**31 - 1])
def test_domain_parameters_use_the_base_type_wire_form(env: Env, spec: Spec, value: int) -> None:
    """A parameter cast to a domain was bound as text into the binary slot of its
    base type (1000 read back as 825241648, or 'insufficient data left in message')."""
    sent = [value, None, 1] if spec is DOMAIN_ARRAY else value
    want = env.asyncpg_select(spec.ty, sent)
    for surface in SURFACES:
        assert same(env.select(surface, spec.ty, sent), want), (surface, spec.name)


# -- known bugs, pinned (each flips to XPASS-strict failure once fixed) -----------------------------


def _known(reason: str) -> Any:
    return pytest.mark.xfail(strict=True, reason=reason)


@pytest.mark.parametrize("ty", ["float4", "float8"])
@pytest.mark.parametrize("literal", ["'NaN'", "'Infinity'", "'-Infinity'"])
def test_read_non_finite_float(env: Env, ty: str, literal: str) -> None:
    want = env.go(env.apg.fetchval(f"SELECT {literal}::{ty}"))
    cur = env.sync.cursor()
    cur.execute(f"SELECT {literal}::{ty}")
    got = cur.fetchone()[0]
    env.sync.rollback()
    assert same(got, want)


@pytest.mark.parametrize("ty", ["float4", "float8"])
@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_bind_non_finite_float(env: Env, ty: str, value: float) -> None:
    """A NaN/Infinity parameter was the bare JSON token NaN, which the engine could not parse.
    Read back as text, to test the bind on its own."""
    want = env.go(env.apg.fetchval(f"SELECT CAST($1 AS {ty})::text", value))
    for surface in SURFACES:
        assert env.query(surface, f"SELECT CAST(CAST({{p}} AS {ty}) AS text)", value) == want, surface


@pytest.mark.parametrize("value", [D("NaN"), D("Infinity"), D("-Infinity")])
def test_bind_non_finite_numeric(env: Env, value: decimal.Decimal) -> None:
    got = env.select("async", "numeric", value)
    assert same(got, env.asyncpg_select("numeric", value))


@pytest.mark.parametrize(
    "literal",
    ["'infinity'::date", "'-infinity'::date", "'infinity'::timestamp", "'-infinity'::timestamptz"],
)
def test_read_infinite_dates(env: Env, literal: str) -> None:
    want = env.go(env.apg.fetchval(f"SELECT {literal}"))
    cur = env.sync.cursor()
    try:
        cur.execute(f"SELECT {literal}")
        got = cur.fetchone()[0]
    finally:
        env.sync.rollback()
    assert same(got, want)


@_known("a BC date is returned as '' (ValueError), a date past year 9999 as None")
@pytest.mark.parametrize("literal", ["'4713-01-01 BC'::date"])
def test_read_date_specials(env: Env, literal: str) -> None:
    want = env.go(env.apg.fetchval(f"SELECT {literal}"))
    cur = env.sync.cursor()
    try:
        cur.execute(f"SELECT {literal}")
        got = cur.fetchone()[0]
    finally:
        env.sync.rollback()
    assert same(got, want)


@pytest.mark.parametrize("ty", ["int4", "text"])
def test_multidimensional_arrays(env: Env, ty: str) -> None:
    value = [[1, 2], [3, 4]] if ty == "int4" else [["a", "b"], ["c", "d"]]
    cur = env.sync.cursor()
    try:
        cur.execute(f"SELECT CAST(%s AS {ty}[])", (value,))
        got = cur.fetchone()[0]
    finally:
        env.sync.rollback()
    assert got == value


@_known("a jsonb integer beyond 64 bits comes back as a float (the engine parses it into f64)")
@pytest.mark.parametrize("value", [10**30, -(2**63) - 1, 2**64, {"big": 12345678901234567890123}])
def test_jsonb_big_integers(env: Env, value: Any) -> None:
    got = env.select("async", "jsonb", json.dumps(value))
    assert same(got, env.asyncpg_select("jsonb", value))


@pytest.mark.parametrize(
    "literal",
    ["'08:00:2b:01:02:03'::macaddr", "'$1.50'::money", "B'101'::bit(3)", "'(1,2)'::point", "to_tsvector('a b')",
     "1::regclass"],
)
def test_types_without_a_codec_read_as_their_text(env: Env, literal: str) -> None:
    """These came back as the raw binary wire bytes mis-read as text; they are now requested in text."""
    want = env.go(env.apg.fetchval(f"SELECT ({literal})::text"))
    cur = env.sync.cursor()
    try:
        cur.execute(f"SELECT {literal}")
        got = cur.fetchone()[0]
    finally:
        env.sync.rollback()
    assert got == want


@pytest.mark.parametrize(
    "literal",
    ["'1.2.3.4/24'::inet", "'1.2.3.4'::inet", "'::1'::inet", "'1.2.3.0/24'::cidr", "'12:00:00+05:30'::timetz",
     "ARRAY['1.2.3.4/24']::inet[]", "ARRAY['12:00:00-08']::timetz[]"],
)
def test_network_and_timetz_results_are_the_python_objects_asyncpg_returns(env: Env, literal: str) -> None:
    want = env.go(env.apg.fetchval(f"SELECT {literal}"))
    cur = env.sync.cursor()
    try:
        cur.execute(f"SELECT {literal}")
        got = cur.fetchone()[0]
    finally:
        env.sync.rollback()
    assert same(got, want)



def _fits_float32(x: float) -> bool:
    try:
        struct.pack(">f", x)
    except OverflowError:
        return False
    return True


@pytest.mark.parametrize("text_value", ["1.5", "-0.0", "1e300", " 2 ", "3.4028235e38"])
def test_string_for_float_parameter(env: Env, text_value: str) -> None:
    """A Python str bound to a float4/float8 parameter was written as its raw text
    bytes (garbage or a protocol error); it is parsed, as the server would."""
    for ty in ("float8", "float4"):
        if ty == "float4" and not _fits_float32(float(text_value)):
            with pytest.raises(dbapi.Error):  # out of range for real, as in the server
                env.select("sync", ty, text_value)
            continue
        want = env.asyncpg_select(ty, float(text_value))
        assert same(env.select("sync", ty, text_value), want), ty


@pytest.mark.parametrize("ty", ["float4", "float8"])
def test_unparsable_string_for_float_parameter_is_a_clean_error(env: Env, ty: str) -> None:
    with pytest.raises(dbapi.Error):
        env.select("sync", ty, "one point five")


@pytest.mark.parametrize("literal", ["'infinity'::interval", "'-infinity'::interval"])
def test_interval_infinity_is_not_zero(env: Env, literal: str) -> None:
    """An infinite interval was read as timedelta(0); like asyncpg it is an OverflowError."""
    cur0 = env.sync.cursor()
    cur0.execute("SHOW server_version_num")
    version = int(cur0.fetchone()[0])
    env.sync.rollback()
    if version < 170000:
        pytest.skip("infinite intervals need PostgreSQL 17 or later")
    with pytest.raises(OverflowError):
        env.go(env.apg.fetchval(f"SELECT {literal}"))
    cur = env.sync.cursor()
    try:
        with pytest.raises(OverflowError):
            cur.execute(f"SELECT {literal}")
            cur.fetchone()
    finally:
        env.sync.rollback()
