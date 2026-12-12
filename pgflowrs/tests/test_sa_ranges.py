"""Range and multirange types: the DBAPI returns asyncpg's ``Range`` shape and the
dialects convert it to SQLAlchemy's ``Range`` / ``MultiRange``.

SQLAlchemy's own suite gates these tests to psycopg2 / psycopg / asyncpg / pg8000
by driver name; run un-gated against these dialects they must pass as they do
against the reference drivers.
"""

from __future__ import annotations

import asyncio
import datetime
import decimal

import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import (
    ARRAY,
    Column,
    MetaData,
    Table,
    create_engine,
    literal,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import (
    DATEMULTIRANGE,
    DATERANGE,
    INT4MULTIRANGE,
    INT4RANGE,
    INT8RANGE,
    NUMRANGE,
    TSRANGE,
    TSTZRANGE,
    MultiRange,
)
from sqlalchemy.dialects.postgresql import Range as SARange
from sqlalchemy.ext.asyncio import create_async_engine

from pgflowrs import _range, dbapi
from pgflowrs import sqlalchemy_pgflowrs as _dialects  # noqa: F401

UTC = datetime.timezone.utc


# -- text parsing and formatting (no database) ---------------------------------------------


def scan(literal_text: str) -> dbapi.Range:
    return _range._scan_range(literal_text, 0, str)[0]


def test_parse_quoted_bounds_with_separators_and_escapes() -> None:
    parsed = scan('["a b,c","d\\"e")')
    assert (parsed.lower, parsed.upper) == ("a b,c", 'd"e')
    assert scan('("x""y",]').lower == 'x"y'
    assert scan("[a\\,b,c)").lower == "a,b"


def test_parse_unbounded_and_empty() -> None:
    open_low = scan("(,5)")
    assert open_low.lower is None and open_low.lower_inf and not open_low.lower_inc
    open_high = scan("[1,)")
    assert open_high.upper is None and open_high.upper_inf
    empty = scan("empty")
    assert empty.isempty and not empty.lower_inf and not empty.upper_inf


def test_parse_quoted_empty_string_is_a_bound() -> None:
    assert scan('["",x)').lower == ""


def test_format_quotes_only_what_needs_it() -> None:
    assert _range.range_to_text(dbapi.Range(1, 5)) == "[1,5)"
    assert (
        _range.range_to_text(dbapi.Range("a b", 'c"d\\', upper_inc=True))
        == '["a b","c\\"d\\\\"]'
    )
    assert _range.range_to_text(dbapi.Range(None, 7)) == "(,7)"
    assert _range.range_to_text(dbapi.Range(empty=True)) == "empty"
    assert (
        _range.multirange_to_text([dbapi.Range(1, 3), dbapi.Range(5, None)])
        == "{[1,3),[5,)}"
    )


def test_infinite_temporal_bounds_map_like_asyncpg() -> None:
    rng = dbapi.Range(datetime.date.min, datetime.date.max)
    assert _range.range_to_text(rng) == "[-infinity,infinity)"
    decode = _range.RANGE_DECODERS[3912]
    assert decode("[-infinity,infinity)") == rng
    assert (
        _range.RANGE_DECODERS[3908]("[2020-01-01 00:00:00,infinity)").upper
        == datetime.datetime.max
    )


def test_range_value_semantics() -> None:
    assert dbapi.Range(1, 5) == dbapi.Range(1, 5, lower_inc=True, upper_inc=False)
    assert dbapi.Range(1, 5) != dbapi.Range(1, 5, upper_inc=True)
    assert dbapi.Range(empty=True) == dbapi.Range(3, 4, empty=True)
    assert hash(dbapi.Range(1, 5)) == hash(dbapi.Range(1, 5))
    assert repr(dbapi.Range(1, 5)) == "<Range [1, 5)>"
    assert repr(dbapi.Range(empty=True)) == "<Range empty>"


# -- DBAPI ---------------------------------------------------------------------------------


def test_dbapi_returns_ranges_of_the_element_type(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT int4range(1,5), int8range(1,9223372036854775800,'[]'), numrange(1.50,9), "
            "daterange('2020-01-01','infinity'), tsrange('2020-01-01 10:00','2020-01-02'), "
            "tstzrange('2020-01-01 10:00+05:30',null), 'empty'::int4range, int4range(null,3)"
        )
        (row,) = cur.fetchall()
    finally:
        conn.close()
    assert row[0] == dbapi.Range(1, 5)
    assert row[1] == dbapi.Range(1, 9223372036854775801)
    assert row[2] == dbapi.Range(decimal.Decimal("1.50"), decimal.Decimal(9))
    assert row[3] == dbapi.Range(datetime.date(2020, 1, 1), datetime.date.max)
    assert row[4] == dbapi.Range(
        datetime.datetime(2020, 1, 1, 10), datetime.datetime(2020, 1, 2)
    )
    assert row[5].lower == datetime.datetime(2020, 1, 1, 4, 30, tzinfo=UTC)
    assert row[5].lower.utcoffset() == datetime.timedelta(0) and row[5].upper_inf
    assert row[6].isempty
    assert row[7] == dbapi.Range(None, 3) and row[7].lower_inf


def test_dbapi_multiranges_and_arrays(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT int4multirange(int4range(1,3),int4range(5,9)), '{}'::int4multirange, "
            "array[int4range(1,5),'empty',null], array[array[daterange('2020-01-01','2020-02-01')]], "
            "array[int4multirange(int4range(1,3))]"
        )
        (row,) = cur.fetchall()
    finally:
        conn.close()
    assert row[0] == [dbapi.Range(1, 3), dbapi.Range(5, 9)]
    assert row[1] == []
    assert row[2] == [dbapi.Range(1, 5), dbapi.Range(empty=True), None]
    assert row[3] == [
        [dbapi.Range(datetime.date(2020, 1, 1), datetime.date(2020, 2, 1))]
    ]
    assert row[4] == [[dbapi.Range(1, 3)]]


def test_dbapi_binds_ranges(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT %s::int4range, %s::tstzrange, %s::int4range[], %s::int4multirange, %s::int4range",
            (
                dbapi.Range(1, 5, upper_inc=True),
                dbapi.Range(datetime.datetime(2020, 1, 1, tzinfo=UTC), None),
                [dbapi.Range(1, 2), dbapi.Range(empty=True), None],
                "{[1,3),[5,9)}",
                None,
            ),
        )
        (row,) = cur.fetchall()
    finally:
        conn.close()
    assert row[0] == dbapi.Range(1, 6)
    assert row[1] == dbapi.Range(datetime.datetime(2020, 1, 1, tzinfo=UTC), None)
    assert row[2] == [dbapi.Range(1, 2), dbapi.Range(empty=True), None]
    assert row[3] == [dbapi.Range(1, 3), dbapi.Range(5, 9)]
    assert row[4] is None


def test_dbapi_executemany_binds_ranges(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS sa_ranges_many")
        cur.execute("CREATE TABLE sa_ranges_many (id int, r int4range)")
        cur.executemany(
            "INSERT INTO sa_ranges_many VALUES (%s, %s)",
            [(1, dbapi.Range(1, 3)), (2, dbapi.Range(empty=True)), (3, None)],
        )
        cur.execute("SELECT r FROM sa_ranges_many ORDER BY id")
        assert cur.fetchall() == [
            (dbapi.Range(1, 3),),
            (dbapi.Range(empty=True),),
            (None,),
        ]
        cur.execute("DROP TABLE sa_ranges_many")
        conn.commit()
    finally:
        conn.close()


# -- SQLAlchemy ----------------------------------------------------------------------------

CASES = [
    (INT4RANGE, SARange(1, 4)),
    (INT8RANGE, SARange(9223372036854775306, 9223372036854775800)),
    (NUMRANGE, SARange(decimal.Decimal("1.0"), decimal.Decimal("9.0"), bounds="(]")),
    (DATERANGE, SARange(datetime.date(2013, 3, 23), None)),
    (
        TSRANGE,
        SARange(
            datetime.datetime(2013, 3, 23, 14, 30),
            datetime.datetime(2013, 3, 30, 23, 30),
        ),
    ),
    (
        TSTZRANGE,
        SARange(
            datetime.datetime(
                2013,
                3,
                23,
                14,
                30,
                tzinfo=datetime.timezone(-datetime.timedelta(hours=5, minutes=30)),
            ),
            None,
        ),
    ),
    (INT4RANGE, SARange(empty=True)),
    (INT4RANGE, SARange(None, None)),
]


def _round_trip(conn, col_type, value) -> None:
    table = Table(
        "sa_ranges_rt", MetaData(), Column("r", col_type), Column("a", ARRAY(col_type))
    )
    table.create(conn)
    try:
        conn.execute(table.insert(), {"r": value, "a": [value, None]})
        assert conn.execute(select(table.c.r, table.c.a)).one() == (
            value,
            [value, None],
        )
        assert conn.scalar(select(table.c.r).where(table.c.r == value)) == value
        assert conn.scalar(select(literal(value, type_=col_type))) == value
        raw = conn.scalar(text("SELECT r FROM sa_ranges_rt"))
        assert conn.scalar(select(table.c.r).where(table.c.r == raw)) == value
    finally:
        table.drop(conn)


@pytest.mark.parametrize(
    ("col_type", "value"), CASES, ids=lambda v: getattr(v, "__name__", None)
)
def test_sync_range_round_trip(dsn: str, col_type, value) -> None:
    engine = create_engine(dsn.replace("postgresql://", "postgresql+pgflowrs://", 1))
    try:
        with engine.begin() as conn:
            _round_trip(conn, col_type, value)
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("col_type", "value"), CASES, ids=lambda v: getattr(v, "__name__", None)
)
def test_async_range_round_trip(dsn: str, col_type, value) -> None:
    async def go() -> None:
        engine = create_async_engine(
            dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)
        )
        try:
            async with engine.connect() as conn:
                await conn.run_sync(_round_trip_in_tx, col_type, value)
        finally:
            await engine.dispose()

    asyncio.run(go())


def _round_trip_in_tx(conn, col_type, value) -> None:
    try:
        _round_trip(conn, col_type, value)
    finally:
        conn.rollback()


def test_untyped_range_literal_resolves_its_type(dsn: str) -> None:
    engine = create_engine(dsn.replace("postgresql://", "postgresql+pgflowrs://", 1))
    try:
        with engine.connect() as conn:
            value = SARange(datetime.date(2020, 1, 1), datetime.date(2020, 2, 1))
            lit = literal(value)
            assert type(lit.type) is DATERANGE
            assert conn.scalar(select(lit)) == value
    finally:
        engine.dispose()


def test_sync_multirange_round_trip(dsn: str) -> None:
    engine = create_engine(dsn.replace("postgresql://", "postgresql+pgflowrs://", 1))
    value = MultiRange([SARange(1, 3), SARange(5, None)])
    try:
        with engine.begin() as conn:
            assert conn.scalar(select(literal(value, type_=INT4MULTIRANGE))) == value
            assert (
                conn.scalar(select(literal(MultiRange(), type_=INT4MULTIRANGE)))
                == MultiRange()
            )
            dates = MultiRange(
                [SARange(datetime.date(2020, 1, 1), datetime.date(2020, 2, 1))]
            )
            assert conn.scalar(select(literal(dates, type_=DATEMULTIRANGE))) == dates
            assert conn.scalar(
                select(literal([SARange(1, 3)], type_=INT4MULTIRANGE))
            ) == MultiRange([SARange(1, 3)])
    finally:
        engine.dispose()


RANGE_EXPRESSIONS = [
    "int4range(1,5)",
    "int4range(1,5,'[]')",
    "int4range(null,5)",
    "int4range(5,null)",
    "'empty'::int8range",
    "numrange(-1.5,2.25,'()')",
    "daterange('2020-01-01','infinity')",
    "daterange('-infinity','2020-01-01')",
    "tsrange('2020-01-01 10:00:00.123456','2020-01-02')",
    "tsrange('-infinity','infinity')",
    "tstzrange('2020-01-01 10:00+05:30','2020-01-02 00:00-08')",
    "tstzrange('2020-01-01 00:00+00','infinity')",
    "tstzrange('-infinity','2020-01-01 00:00+00')",
]


def _shape(rng) -> tuple:
    return (
        rng.lower,
        rng.upper,
        rng.lower_inc,
        rng.upper_inc,
        rng.lower_inf,
        rng.upper_inf,
        rng.isempty,
    )


@pytest.mark.parametrize("expression", RANGE_EXPRESSIONS)
def test_range_results_match_asyncpg(dsn: str, expression: str) -> None:
    asyncpg = pytest.importorskip("asyncpg")

    async def reference() -> tuple:
        conn = await asyncpg.connect(dsn)
        try:
            row = await conn.fetchrow(
                f"SELECT {expression}, array[{expression}], int4multirange()"
            )
        finally:
            await conn.close()
        return row

    want = asyncio.run(reference())
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT {expression}, array[{expression}], int4multirange()")
        (got,) = cur.fetchall()
    finally:
        conn.close()
    assert _shape(got[0]) == _shape(want[0])
    assert [_shape(r) for r in got[1]] == [_shape(r) for r in want[1]]
    assert got[2] == want[2] == []
