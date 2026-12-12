"""Regressions from the last differences between SQLAlchemy's own suite on this
driver and on its reference drivers (psycopg2 for ``postgresql+pgflowrs``,
asyncpg for ``postgresql+pgflowrs_async``).

Each test pins one behaviour: the ``native_inet_types`` default per dialect, the
rollback SQLAlchemy asks of an AUTOCOMMIT connection, the JSON bind cast, the
pre-ping hook, tuple rows from the async adapter, equal binds sharing one
parameter, multi-host connection strings, infinite dates, the numeric result
check, server notices and the connection options psycopg2 takes.
"""

from __future__ import annotations

import asyncio
import datetime
import ipaddress
import logging
import urllib.parse
from unittest import mock

import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import (  # noqa: E402
    JSON,
    Column,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    create_engine,
    exc,
    func,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import CIDR, INET  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402
from sqlalchemy.sql import values  # noqa: E402

from pgflowrs import asyncapi, dbapi  # noqa: E402
from pgflowrs.sqlalchemy_pgflowrs import PGDialect_pgflowrs, PGDialect_pgflowrs_async  # noqa: E402


def run(coro):
    return asyncio.run(coro)


def sync_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs://", 1)


def async_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def scalar_sync(dsn: str, statement, **engine_options):
    engine = create_engine(sync_url(dsn), **engine_options)
    try:
        with engine.connect() as conn:
            return conn.execute(statement).scalar()
    finally:
        engine.dispose()


def scalar_async(dsn: str, statement, **engine_options):
    async def go():
        engine = create_async_engine(async_url(dsn), **engine_options)
        try:
            async with engine.connect() as conn:
                return (await conn.execute(statement)).scalar()
        finally:
            await engine.dispose()

    return run(go())


# -- inet / cidr ------------------------------------------------------------------------------

INET_QUERY = text("SELECT '10.1.2.3'::inet")
CIDR_QUERY = text("SELECT '10.0.0.0/8'::cidr").columns(CIDR)


def test_sync_dialect_returns_inet_text_like_psycopg2(dsn: str) -> None:
    assert scalar_sync(dsn, INET_QUERY) == "10.1.2.3"
    assert scalar_sync(dsn, CIDR_QUERY) == "10.0.0.0/8"


def test_async_dialect_returns_ipaddress_like_asyncpg(dsn: str) -> None:
    assert scalar_async(dsn, INET_QUERY) == ipaddress.ip_address("10.1.2.3")
    assert scalar_async(dsn, CIDR_QUERY) == ipaddress.ip_network("10.0.0.0/8")


def test_async_dialect_native_inet_types_false_returns_text(dsn: str) -> None:
    assert scalar_async(dsn, INET_QUERY, native_inet_types=False) == "10.1.2.3"


def test_sync_dialect_rejects_native_inet_types_like_psycopg2() -> None:
    with pytest.raises(NotImplementedError, match="native_inet_types"):
        PGDialect_pgflowrs(native_inet_types=True)
    assert PGDialect_pgflowrs(native_inet_types=False)._native_inet_types is False
    assert PGDialect_pgflowrs_async(native_inet_types=True)._native_inet_types is True


def test_dbapi_connection_defaults_to_ipaddress_objects(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SELECT '10.1.2.3'::inet, ARRAY['10.0.0.0/8']::cidr[]")
        assert cur.fetchone() == (
            ipaddress.ip_address("10.1.2.3"),
            [ipaddress.ip_network("10.0.0.0/8")],
        )
        conn.native_inet_types = False
        cur.execute("SELECT '10.1.2.3'::inet, ARRAY['10.0.0.0/8']::cidr[]")
        assert cur.fetchone() == ("10.1.2.3", ["10.0.0.0/8"])
    finally:
        conn.close()


def test_inet_text_round_trips_unchanged(dsn: str) -> None:
    metadata = MetaData()
    table = Table("sa_remaining_inet", metadata, Column("id", Integer), Column("a", INET), Column("n", CIDR))
    engine = create_engine(sync_url(dsn))
    try:
        with engine.begin() as conn:
            metadata.create_all(conn)
            try:
                conn.execute(table.insert(), [{"id": 1, "a": "2001:db8:0:0:0:0:0:1000", "n": "::ffff:1.2.3.0/120"}])
                assert conn.execute(select(table.c.a, table.c.n)).one() == ("2001:db8::1000", "::ffff:1.2.3.0/120")
            finally:
                metadata.drop_all(conn)
    finally:
        engine.dispose()


# -- rollback of an AUTOCOMMIT connection -----------------------------------------------------


@pytest.mark.parametrize("skip_autocommit_rollback", [False, True])
def test_autocommit_rollback_follows_skip_autocommit_rollback(dsn: str, skip_autocommit_rollback: bool) -> None:
    engine = create_engine(
        sync_url(dsn), isolation_level="AUTOCOMMIT", skip_autocommit_rollback=skip_autocommit_rollback
    )
    try:
        conn = engine.connect()
        with mock.patch.object(conn.connection, "rollback", wraps=conn.connection.rollback) as rollback:
            conn.close()
        assert rollback.mock_calls == ([] if skip_autocommit_rollback else [mock.call()])
    finally:
        engine.dispose()


# -- JSON -------------------------------------------------------------------------------------


def test_json_bind_in_values_carries_its_cast(dsn: str) -> None:
    metadata = MetaData()
    target = Table("sa_remaining_json", metadata, Column("id", Integer), Column("j", JSON))
    data = values(Column("id", Integer), Column("j", JSON), name="d").data([(1, {"a": 1}), (2, {"b": 2})])
    statement = target.update().values(j=data.c.j).where(target.c.id == data.c.id)
    for dialect in (PGDialect_pgflowrs(), PGDialect_pgflowrs_async()):
        assert "::JSON" in str(statement.compile(dialect=dialect))
    engine = create_engine(sync_url(dsn))
    try:
        with engine.begin() as conn:
            metadata.create_all(conn)
            try:
                conn.execute(target.insert(), [{"id": 1}, {"id": 2}])
                conn.execute(statement)
                assert conn.execute(select(target.c.j).order_by(target.c.id)).scalars().all() == [{"a": 1}, {"b": 2}]
            finally:
                metadata.drop_all(conn)
    finally:
        engine.dispose()


# -- pre-ping and adapter rows ----------------------------------------------------------------


def test_async_pre_ping_goes_through_the_connection_ping(dsn: str) -> None:
    async def go() -> None:
        engine = create_async_engine(async_url(dsn), pool_pre_ping=True)
        try:
            async with engine.connect() as conn:
                adapted = (await conn.get_raw_connection()).dbapi_connection
            dialect = engine.sync_engine.dialect
            assert dialect.do_ping(adapted) is True

            class Exploding:
                def ping(self) -> None:
                    raise dbapi.OperationalError("unhandled disconnect situation")

            with pytest.raises(dbapi.OperationalError, match="unhandled"):
                dialect.do_ping(Exploding())
            state = adapted._connection._state
            state.failed = True
            try:
                with pytest.raises(dbapi.InterfaceError, match="closed"):
                    adapted.ping()
            finally:
                state.failed = False
        finally:
            await engine.dispose()

    run(go())


def test_async_adapter_cursor_rows_are_tuples(dsn: str) -> None:
    def fetch(sync_conn):
        cursor = sync_conn.connection.dbapi_connection.cursor()
        cursor.execute("SELECT 1, 'a' UNION ALL SELECT 2, 'b'")
        first, rest = cursor.fetchone(), cursor.fetchmany(1)
        cursor.execute("SELECT 1")
        iterated = [row for row in cursor]
        cursor.execute("SELECT 1")
        return first, rest, iterated, cursor.fetchall()

    async def go() -> None:
        engine = create_async_engine(async_url(dsn))
        try:
            async with engine.connect() as conn:
                assert await conn.run_sync(fetch) == ((1, "a"), [(2, "b")], [(1,)], [(1,)])
        finally:
            await engine.dispose()

    run(go())


# -- binds that are the same expression -------------------------------------------------------


def _users(metadata: MetaData) -> Table:
    return Table("sa_remaining_users", metadata, Column("id", Integer), Column("name", String(30)))


def test_equal_binds_with_the_same_cast_share_one_parameter_sync(dsn: str) -> None:
    metadata = MetaData()
    users = _users(metadata)
    engine = create_engine(sync_url(dsn))
    try:
        with engine.begin() as conn:
            metadata.create_all(conn)
            try:
                conn.execute(users.insert(), [{"id": 1, "name": "jack"}, {"id": 2, "name": "ed"}])
                statement = (
                    select(users.c.name.like("%j%"), func.count(users.c.name.like("%j%")))
                    .group_by(users.c.name.like("%j%"))
                    .order_by(users.c.name.like("%j%").desc())
                )
                assert conn.execute(statement).all() == [(True, 1), (False, 1)]
            finally:
                metadata.drop_all(conn)
    finally:
        engine.dispose()


def test_equal_binds_with_the_same_cast_share_one_parameter_async(dsn: str) -> None:
    metadata = MetaData()
    users = _users(metadata)

    async def go() -> None:
        engine = create_async_engine(async_url(dsn))
        try:
            async with engine.begin() as conn:
                await conn.run_sync(metadata.create_all)
                try:
                    await conn.execute(users.insert(), [{"id": 1, "name": "jack"}, {"id": 2, "name": "ed"}])
                    statement = (
                        select(users.c.name.like("%j%"), func.count(users.c.name.like("%j%")))
                        .group_by(users.c.name.like("%j%"))
                        .order_by(users.c.name.like("%j%").desc())
                    )
                    assert (await conn.execute(statement)).all() == [(True, 1), (False, 1)]
                finally:
                    await conn.run_sync(metadata.drop_all)
        finally:
            await engine.dispose()

    run(go())


def test_cast_groups_and_merged_translation() -> None:
    sql = "SELECT %(a)s::VARCHAR, %(b)s::VARCHAR, %(c)s::INTEGER, %(d)s, %(e)s"
    assert dbapi._cast_groups(sql) == (("a", "b"),)
    assert dbapi._translate_paramstyle(sql, (("b", "a"),)) == (
        "SELECT $1::VARCHAR, $1::VARCHAR, $2::INTEGER, $3, $4",
        ("a", "c", "d", "e"),
    )


def test_a_name_with_one_uncast_use_is_never_merged() -> None:
    assert dbapi._cast_groups("SELECT %(a)s::VARCHAR, %(b)s::VARCHAR, %(b)s") == ()


def test_casts_that_differ_in_their_tail_are_never_merged() -> None:
    sql = "SELECT %(a)s::CHARACTER VARYING, %(b)s::CHARACTER, %(c)s::TIMESTAMP WITH TIME ZONE, %(d)s::TIMESTAMP"
    assert dbapi._cast_groups(sql) == ()


def test_merge_requires_the_same_class_and_digits() -> None:
    params = {"a": 1, "b": True, "c": 0.0, "d": -0.0, "e": 1.5, "f": 1.5, "g": "x", "h": "x"}
    groups = (("a", "b"), ("c", "d"), ("e", "f"), ("g", "h"))
    assert dict(dbapi._merge_aliases(groups, params)) == {"f": "e", "h": "g"}


# -- multi-host -------------------------------------------------------------------------------


def test_build_dsn_pairs_hosts_with_ports() -> None:
    assert dbapi._build_dsn("", "u", "p", "a,b", "5433,5434", "db", {}) == "postgresql://u:p@a:5433,b:5434/db"
    assert dbapi._build_dsn("", "u", "p", ["a", "b"], 5433, "db", {}) == "postgresql://u:p@a:5433,b:5433/db"
    assert dbapi._build_dsn("", "u", "p", "a,b", "5433,", "db", {}) == "postgresql://u:p@a:5433,b:5432/db"
    assert dbapi._build_dsn("", "u", "p", "a", "5433", "db", {}) == "postgresql://u:p@a:5433/db"
    with pytest.raises(dbapi.OperationalError, match="port numbers"):
        dbapi._build_dsn("", "u", "p", "a,b,c", "1,2", "db", {})


def test_dialect_joins_the_urls_hosts_and_ports() -> None:
    url = sa.engine.make_url("postgresql+pgflowrs://u:p@/db?host=a:5433&host=b:5434")
    (_, opts) = PGDialect_pgflowrs().create_connect_args(url)
    assert (opts["host"], opts["port"]) == ("a,b", "5433,5434")


def _server(dsn: str) -> tuple[str, int]:
    parts = urllib.parse.urlsplit(dsn)
    return parts.hostname or "localhost", parts.port or 5432


def test_connect_falls_through_to_the_next_host(dsn: str) -> None:
    host, port = _server(dsn)
    refused = "127.0.0.1" if host != "127.0.0.1" else "localhost"
    conn = dbapi.connect(dsn, host=f"{refused},{host}", port=f"1,{port}")
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1")
        assert cur.fetchone() == (1,)
    finally:
        conn.close()

    async def go() -> None:
        aconn = await asyncapi.connect(dsn, host=f"{refused},{host}", port=f"1,{port}")
        try:
            cur = aconn.cursor()
            await cur.execute("SELECT 1")
            assert list(await cur.fetchone()) == [1]
        finally:
            await aconn.close()

    run(go())


def test_connect_reports_the_last_host_when_none_answers() -> None:
    with pytest.raises(dbapi.OperationalError, match="connect"):
        dbapi.connect("postgresql://u:p@127.0.0.1:1,127.0.0.1:2/db")


# -- temporal infinity ------------------------------------------------------------------------


def test_infinite_dates_are_the_extreme_python_values(dsn: str) -> None:
    query = (
        "SELECT 'infinity'::date, '-infinity'::date, 'infinity'::timestamp, '-infinity'::timestamp, "
        "'infinity'::timestamptz, '-infinity'::timestamptz, ARRAY['infinity'::date, '-infinity'::date]"
    )
    expected = (
        datetime.date.max,
        datetime.date.min,
        datetime.datetime.max,
        datetime.datetime.min,
        datetime.datetime.max,
        datetime.datetime.min,
        [datetime.date.max, datetime.date.min],
    )
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(query)
        assert cur.fetchone() == expected
    finally:
        conn.close()

    async def go() -> None:
        aconn = await asyncapi.connect(dsn)
        try:
            cur = aconn.cursor()
            await cur.execute(query)
            assert tuple(await cur.fetchone()) == expected
        finally:
            await aconn.close()

    run(go())


# -- non-finite floats ------------------------------------------------------------------------


def test_non_finite_floats_are_not_nulls(dsn: str) -> None:
    query = (
        "SELECT 'NaN'::float8, 'Infinity'::float8, '-Infinity'::float4, 1.5::float8, "
        "ARRAY['Infinity'::float8, 2.5, 'NaN'], ARRAY[1.0::float4, 2.0]"
    )

    def check(row) -> None:
        nan, inf, minus_inf, finite, array, finite_array = row
        assert nan != nan and inf == float("inf") and minus_inf == float("-inf") and finite == 1.5
        assert array[0] == float("inf") and array[1] == 2.5 and array[2] != array[2]
        assert finite_array == [1.0, 2.0]

    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(query)
        check(cur.fetchone())
    finally:
        conn.close()

    async def go() -> None:
        aconn = await asyncapi.connect(dsn)
        try:
            cur = aconn.cursor()
            await cur.execute(query)
            check(await cur.fetchone())
        finally:
            await aconn.close()

    run(go())


# -- numeric ----------------------------------------------------------------------------------


def test_numeric_over_a_character_column_is_an_error(dsn: str) -> None:
    statement = text("SELECT cast('hi' AS char) AS hi").columns(hi=Numeric)
    engine = create_engine(sync_url(dsn))
    try:
        with engine.connect() as conn, pytest.raises(exc.InvalidRequestError, match="Unknown PG numeric type"):
            conn.execute(statement)
    finally:
        engine.dispose()


# -- notices ----------------------------------------------------------------------------------

NOTICE = "DO $$ BEGIN RAISE NOTICE 'hi there'; END $$"


def test_connection_keeps_server_notices(dsn: str) -> None:
    conn = dbapi.connect(dsn)
    try:
        conn.cursor().execute(NOTICE)
        assert conn.notices == ["NOTICE:  hi there\nCONTEXT:  PL/pgSQL function inline_code_block line 1 at RAISE\n"]
        conn.notices[:] = []
        assert conn.notices == []
        for _ in range(60):
            conn.cursor().execute(NOTICE)
        assert len(conn.notices) == 50
    finally:
        conn.close()

    async def go() -> None:
        aconn = await asyncapi.connect(dsn)
        try:
            await aconn.cursor().execute(NOTICE)
            assert [n.splitlines()[0] for n in aconn.notices] == ["NOTICE:  hi there"]
        finally:
            await aconn.close()

    run(go())


@pytest.mark.parametrize("asynchronous", [False, True])
def test_dialect_logs_notices_at_info(dsn: str, asynchronous: bool) -> None:
    records: list[str] = []

    class Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record.getMessage())

    logger = logging.getLogger("sqlalchemy.dialects.postgresql")
    handler, level = Capture(), logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        if asynchronous:

            async def go() -> None:
                engine = create_async_engine(async_url(dsn))
                try:
                    async with engine.connect() as conn:
                        await conn.exec_driver_sql(NOTICE)
                finally:
                    await engine.dispose()

            run(go())
        else:
            engine = create_engine(sync_url(dsn))
            try:
                with engine.connect() as conn:
                    conn.exec_driver_sql(NOTICE)
            finally:
                engine.dispose()
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)
    assert [r.splitlines()[0] for r in records] == ["NOTICE:  hi there"]


# -- connection options psycopg2 takes --------------------------------------------------------


def test_client_encoding_accepts_only_utf8(dsn: str) -> None:
    assert scalar_sync(dsn, text("show client_encoding"), connect_args={}) == "UTF8"
    engine = create_engine(sync_url(dsn) + "?client_encoding=utf8")
    try:
        with engine.connect() as conn:
            assert conn.scalar(text("show client_encoding")) == "UTF8"
    finally:
        engine.dispose()
    with pytest.raises(NotImplementedError, match="UTF-8 only"):
        create_engine(sync_url(dsn) + "?client_encoding=latin1")
    with pytest.raises(NotImplementedError, match="UTF-8 only"):
        PGDialect_pgflowrs(client_encoding="LATIN1")
    assert PGDialect_pgflowrs(client_encoding="UTF8").client_encoding == "utf8"


def test_use_native_hstore_is_accepted(dsn: str) -> None:
    assert PGDialect_pgflowrs(use_native_hstore=False).use_native_hstore is False
    engine = create_engine(sync_url(dsn), use_native_hstore=False)
    try:
        with engine.connect() as conn:
            assert conn.scalar(text("select 1")) == 1
    finally:
        engine.dispose()


# -- server-side cursors per statement kind ---------------------------------------------------


@pytest.mark.parametrize(
    ("statement", "options", "server_side"),
    [
        (select(1), {}, False),
        (select(1).execution_options(stream_results=True), {}, True),
        (select(1), {"stream_results": True}, True),
        (select(1).with_for_update(), {"stream_results": True}, True),
        (text("select 42"), {"stream_results": True}, True),
    ],
)
def test_stream_results_picks_a_server_side_cursor_per_statement(dsn: str, statement, options, server_side) -> None:
    engine = create_engine(sync_url(dsn))
    try:
        with engine.begin() as conn:
            result = conn.execution_options(**options).execute(statement)
            assert bool(result.cursor.name) is server_side
            result.close()
    finally:
        engine.dispose()

    def kind(sync_conn) -> bool:
        result = sync_conn.execution_options(**options).execute(statement)
        server_side_cursor = result.cursor.server_side
        result.close()
        return server_side_cursor

    async def go() -> None:
        aengine = create_async_engine(async_url(dsn))
        try:
            async with aengine.begin() as conn:
                assert await conn.run_sync(kind) is server_side
        finally:
            await aengine.dispose()

    run(go())


# -- reading the isolation level, then switching to AUTOCOMMIT (Alembic's autocommit_block) ----------


def _level_then_open(conn):
    """What Alembic's ``autocommit_block`` does after committing: read the level of the DBAPI connection."""
    raw = conn.connection.dbapi_connection
    return conn.dialect.get_isolation_level(raw), raw.in_transaction


def test_reading_the_isolation_level_leaves_no_transaction_open_sync(dsn: str) -> None:
    engine = create_engine(sync_url(dsn))
    try:
        with engine.connect() as conn:
            conn.commit()
            assert _level_then_open(conn) == ("READ COMMITTED", False)
            # The switch that failed with "autocommit cannot be used inside a transaction".
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            assert conn.execute(select(1)).scalar() == 1
    finally:
        engine.dispose()


def test_reading_the_isolation_level_leaves_no_transaction_open_async(dsn: str) -> None:
    async def go() -> None:
        engine = create_async_engine(async_url(dsn))
        try:
            async with engine.connect() as conn:
                await conn.commit()
                assert await conn.run_sync(_level_then_open) == ("READ COMMITTED", False)
                conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
                assert (await conn.execute(select(1))).scalar() == 1
        finally:
            await engine.dispose()

    run(go())


def test_reading_the_isolation_level_keeps_the_callers_transaction(dsn: str) -> None:
    engine = create_engine(sync_url(dsn))
    try:
        with engine.connect() as conn:
            conn.execute(text("CREATE TEMP TABLE sa_iso_keep (i int)"))
            conn.execute(text("INSERT INTO sa_iso_keep VALUES (1)"))
            assert _level_then_open(conn) == ("READ COMMITTED", True)
            assert conn.execute(text("SELECT count(*) FROM sa_iso_keep")).scalar() == 1
    finally:
        engine.dispose()
