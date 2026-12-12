"""Regressions found by running SQLAlchemy's own test suite against the dialects.

Each test pins one behaviour the stock drivers (psycopg2 / asyncpg) have and this
driver lacked: real AUTOCOMMIT, SAVEPOINT as the first statement, transaction
characteristics, SQLSTATE on errors, tuple rows, `executemany` shapes, server-side
cursors, cross-connection statement-cache invalidation, `terminate`, and the type
results/binds of the dialect.
"""

from __future__ import annotations

import asyncio
import decimal
import uuid

import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import (  # noqa: E402
    Column,
    Integer,
    Interval,
    Numeric,
    Uuid,
    create_engine,
    select,
    text,
)
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402

from pgflowrs import asyncapi, dbapi  # noqa: E402
from pgflowrs.sqlalchemy_pgflowrs import PGDialect_pgflowrs, PGDialect_pgflowrs_async  # noqa: E402


def run(coro):
    return asyncio.run(coro)


def sync_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs://", 1)


def async_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


@pytest.fixture
def table(dsn: str):
    conn = dbapi.connect(dsn)
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS sa_compat")
    cur.execute("CREATE TABLE sa_compat (id int PRIMARY KEY, v text)")
    conn.commit()
    yield "sa_compat"
    cur.execute("DROP TABLE IF EXISTS sa_compat")
    conn.commit()
    conn.close()


# -- connection state ------------------------------------------------------------------------


def test_autocommit_connection_commits_every_statement(dsn: str, table: str) -> None:
    a, b = dbapi.connect(dsn), dbapi.connect(dsn)
    try:
        a.autocommit = True
        a.cursor().execute("INSERT INTO sa_compat VALUES (1, 'x')")
        assert a._in_transaction is False
        cur = b.cursor()
        cur.execute("SELECT count(*) FROM sa_compat")
        assert cur.fetchone() == (1,)
    finally:
        a.close()
        b.close()


def test_autocommit_cannot_change_inside_a_transaction(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        conn.cursor().execute("SELECT 1")
        with pytest.raises(dbapi.ProgrammingError):
            conn.autocommit = True
    finally:
        conn.close()


def test_savepoint_as_the_first_statement_opens_the_transaction(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SAVEPOINT s1")
        cur.execute("RELEASE SAVEPOINT s1")
        assert conn._in_transaction is True
    finally:
        conn.close()


def test_readonly_and_deferrable_apply_to_the_next_transaction(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        conn.cursor().execute("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        conn.commit()
        conn.readonly = True
        conn.deferrable = True
        cur = conn.cursor()
        cur.execute("SHOW transaction_read_only")
        assert cur.fetchone() == ("on",)
        cur.execute("SHOW transaction_deferrable")
        assert cur.fetchone() == ("on",)
        conn.rollback()
    finally:
        conn.close()


def test_async_autocommit_and_readonly(dsn: str, table: str) -> None:
    async def go() -> None:
        a = await asyncapi.connect(dsn, lazy_begin=True)
        b = await asyncapi.connect(dsn)
        try:
            a.autocommit = True
            await (a.cursor()).execute("INSERT INTO sa_compat VALUES (2, 'y')")
            cur = b.cursor()
            await cur.execute("SELECT count(*) FROM sa_compat")
            assert await cur.fetchone() == [1]
            a.autocommit = False
            a.readonly = True
            cur = a.cursor()
            await cur.execute("SHOW transaction_read_only")
            assert await cur.fetchone() == ["on"]
            await a.rollback()
        finally:
            await a.close()
            await b.close()

    run(go())


def test_errors_carry_the_sqlstate(dsn: str, table: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO sa_compat VALUES (1, 'a')")
        with pytest.raises(dbapi.IntegrityError) as info:
            cur.execute("INSERT INTO sa_compat VALUES (1, 'b')")
        assert info.value.pgcode == info.value.sqlstate == "23505"
    finally:
        conn.close()


def test_rows_are_tuples(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1, 'a'")
        assert cur.fetchall() == [(1, "a")]
        assert type(cur.fetchone()) is not list
        cur.execute("SELECT 1")
        assert type(cur.fetchone()) is tuple
    finally:
        conn.close()


def test_pep249_type_objects() -> None:
    assert dbapi.NUMBER == 23 and dbapi.STRING == 25 and dbapi.BINARY == 17
    assert dbapi.DATETIME == 1114 and dbapi.ROWID == 26 and dbapi.NUMBER != 25


# -- executemany -----------------------------------------------------------------------------


def test_executemany_without_a_placeholder_runs_once_per_row(dsn: str, table: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("ALTER TABLE sa_compat ALTER COLUMN id SET DEFAULT 7")
        cur.execute("DROP TABLE sa_compat")
        cur.execute("CREATE TABLE sa_compat (id serial, v text)")
        cur.executemany("INSERT INTO sa_compat (id) VALUES (DEFAULT)", [{}, {}, {}])
        cur.execute("SELECT count(*) FROM sa_compat")
        assert cur.fetchone() == (3,)
    finally:
        conn.close()


def test_executemany_with_a_tail_after_values_runs_once_per_row(dsn: str, table: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.executemany(
            "INSERT INTO sa_compat (id, v) VALUES (%(id)s, %(v)s) "
            "ON CONFLICT (id) DO UPDATE SET v = %(v2)s",
            [{"id": 1, "v": "a", "v2": "A"}, {"id": 2, "v": "b", "v2": "B"}, {"id": 1, "v": "c", "v2": "C"}],
        )
        cur.execute("SELECT id, v FROM sa_compat ORDER BY id")
        assert cur.fetchall() == [(1, "C"), (2, "b")]
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("sql", "batchable"),
    [
        ("INSERT INTO t (a) VALUES (%s)", True),
        ("insert into t(a) values (%s);", True),
        ("INSERT INTO t (a) VALUES ('(' || %s || ')')", True),
        ("INSERT INTO t (a) VALUES (%s) RETURNING a", False),
        ("INSERT INTO t (a) VALUES (%s) ON CONFLICT (a) DO UPDATE SET b = %s", False),
        ("INSERT INTO t VALUES (DEFAULT)", False),
    ],
)
def test_is_batchable_insert(sql: str, batchable: bool) -> None:
    assert dbapi._is_batchable_insert(sql) is batchable


# -- server-side cursors ---------------------------------------------------------------------


def test_named_cursor_fetches_from_the_server(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor("sa_compat_cur")
        cur.execute("SELECT g FROM generate_series(1, %s) g", (7,))
        assert cur.description[0][0] == "g"
        assert cur.fetchone() == (1,)
        assert cur.fetchmany(2) == [(2,), (3,)]
        cur.itersize = 2
        assert list(cur) == [(4,), (5,), (6,), (7,)]
        with pytest.raises(dbapi.ProgrammingError):
            cur.execute("SELECT 1")
        cur.close()
        conn.rollback()
    finally:
        conn.close()


def test_stream_results_through_both_engines(dsn: str) -> None:
    engine = create_engine(sync_url(dsn))
    try:
        with engine.connect() as conn:
            result = conn.execution_options(stream_results=True).execute(text("SELECT g FROM generate_series(1, 7) g"))
            assert result.cursor.__class__ is dbapi.Cursor and result.cursor.name
            assert result.fetchmany(3) == [(1,), (2,), (3,)]
            assert [r[0] for r in result] == [4, 5, 6, 7]
    finally:
        engine.dispose()

    async def go() -> None:
        aengine = create_async_engine(async_url(dsn))
        try:
            async with aengine.connect() as conn:
                result = await conn.stream(text("SELECT g FROM generate_series(1, 7) g"))
                assert await result.fetchmany(3) == [(1,), (2,), (3,)]
                assert [r[0] async for r in result] == [4, 5, 6, 7]
        finally:
            await aengine.dispose()

    run(go())


# -- statement cache -------------------------------------------------------------------------


def test_ddl_on_another_connection_invalidates_cached_statements(dsn: str) -> None:
    a, b = dbapi.connect(dsn), dbapi.connect(dsn)
    try:
        ca, cb = a.cursor(), b.cursor()
        ca.execute("DROP TABLE IF EXISTS sa_compat_plan")
        ca.execute("CREATE TABLE sa_compat_plan (x int, y varchar(5))")
        a.commit()
        cb.execute("SELECT x, y FROM sa_compat_plan")
        b.commit()
        ca.execute("DROP TABLE sa_compat_plan")
        ca.execute("CREATE TABLE sa_compat_plan (x int, y text)")
        a.commit()
        cb.execute("SELECT x, y FROM sa_compat_plan")  # the old plan would fail: result type changed
        assert cb.fetchall() == []
        b.commit()
        ca.execute("DROP TABLE sa_compat_plan")
        a.commit()
    finally:
        a.close()
        b.close()


# -- the dialects ----------------------------------------------------------------------------


def test_async_dialect_terminate_and_driver_connection(dsn: str) -> None:
    async def go() -> None:
        engine = create_async_engine(async_url(dsn))
        try:
            assert engine.dialect.has_terminate is True
            assert engine.dialect.driver == "pgflowrs_async"
            async with engine.connect() as conn:
                raw = await conn.get_raw_connection()
                assert isinstance(raw.driver_connection, asyncapi.AsyncConnection)
                adapted = raw.dbapi_connection
                adapted.terminate()
                assert raw.driver_connection._closed is True
                assert raw.driver_connection._state.handle is None
                conn.sync_connection.invalidate()
        finally:
            await engine.dispose()

    run(go())


def test_async_dbapi_exposes_the_pep249_names() -> None:
    adapter = PGDialect_pgflowrs_async.import_dbapi()
    assert adapter.Binary(b"a") == b"a" and adapter.NUMBER == 23


def test_dialect_loads_postgresql_provisioning() -> None:
    PGDialect_pgflowrs.load_provisioning()
    from sqlalchemy.testing import provision

    assert "postgresql" in provision.upsert.fns


def test_numeric_and_uuid_result_types_follow_the_type(dsn: str) -> None:
    from sqlalchemy import literal_column

    engine = create_engine(sync_url(dsn))
    try:
        with engine.connect() as conn:
            as_float = conn.scalar(select(literal_column("1.5::numeric", Numeric(asdecimal=False))))
            assert as_float == 1.5 and isinstance(as_float, float)
            as_decimal = conn.scalar(select(literal_column("1.5::float8", Numeric(asdecimal=True))))
            assert as_decimal == decimal.Decimal("1.5")
            value = uuid.uuid4()
            as_str = literal_column(f"'{value}'::uuid", Uuid(as_uuid=False))
            assert conn.scalar(select(as_str)) == str(value)
            as_char = literal_column(f"'{value.hex}'::char(32)", Uuid(native_uuid=False))
            assert conn.scalar(select(as_char)) == value
    finally:
        engine.dispose()


def test_interval_bind_keeps_its_type(dsn: str) -> None:
    import datetime

    engine = create_engine(sync_url(dsn))
    try:
        with engine.connect() as conn:
            value = datetime.timedelta(days=1, seconds=4)
            assert conn.scalar(select(sa.literal(value, Interval()))) == value
            assert conn.scalar(select(sa.literal(datetime.datetime(2020, 1, 1)) + sa.literal(value, Interval()))) == datetime.datetime(2020, 1, 2, 0, 0, 4)
    finally:
        engine.dispose()


def test_custom_json_deserializer_receives_the_document_text(dsn: str) -> None:
    from sqlalchemy import literal_column

    seen: list[str] = []

    def loads(text_: str):
        seen.append(text_)
        return {"loaded": True}

    engine = create_engine(sync_url(dsn), json_deserializer=loads)
    try:
        with engine.connect() as conn:
            value = conn.scalar(select(literal_column("""'{"a": 1}'::jsonb""", sa.JSON())))
        assert value == {"loaded": True} and seen == ['{"a": 1}']
    finally:
        engine.dispose()


def test_fractional_number_binds_to_an_integer_parameter_like_the_cast(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SELECT CAST(%s AS INTEGER), CAST(%s AS INTEGER), CAST(%s AS SMALLINT)", (16.67, 2.5, -0.4))
        assert cur.fetchone() == (17, 2, 0)
        with pytest.raises(dbapi.DatabaseError):
            cur.execute("SELECT CAST(%s AS SMALLINT)", (1e10,))
        conn.rollback()
    finally:
        conn.close()
