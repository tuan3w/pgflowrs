"""pgflowrs.dbapi: the PEP 249 driver surface over the Rust engine.

Every test exercises real PostgreSQL through the engine — no mocks. Each test
owns its tables (created in the test, dropped at the end) so the suite is
order-independent.
"""

from __future__ import annotations

import datetime
import decimal
import json
import uuid

import pytest

from pgflowrs import dbapi as pg


# -- module surface ---------------------------------------------------------


def test_module_globals():
    assert pg.apilevel == "2.0"
    assert pg.paramstyle == "pyformat"
    assert pg.threadsafety in (0, 1, 2, 3)


def test_exception_hierarchy():
    assert issubclass(pg.Error, Exception)
    assert issubclass(pg.InterfaceError, pg.Error)
    assert issubclass(pg.DatabaseError, pg.Error)
    assert issubclass(pg.DataError, pg.DatabaseError)
    assert issubclass(pg.OperationalError, pg.DatabaseError)
    assert issubclass(pg.IntegrityError, pg.DatabaseError)
    assert issubclass(pg.InternalError, pg.DatabaseError)
    assert issubclass(pg.ProgrammingError, pg.DatabaseError)
    assert issubclass(pg.NotSupportedError, pg.DatabaseError)


# -- connect ----------------------------------------------------------------


def test_connect_and_close(dsn):
    conn = pg.connect(dsn)
    assert conn is not None
    conn.close()


def test_connect_bad_dsn():
    with pytest.raises(pg.Error):
        pg.connect("postgresql://nouser:nopass@127.0.0.1:1/nodb")


# -- basic queries ----------------------------------------------------------


def test_select_literal(conn):
    cur = conn.cursor()
    cur.execute("SELECT 1 AS one")
    assert cur.fetchone() == (1,)
    assert cur.description[0][0] == "one"


def test_select_no_rows(conn):
    cur = conn.cursor()
    cur.execute("SELECT 1 AS one WHERE false")
    assert cur.fetchone() is None
    assert cur.fetchall() == []


def test_cursor_iteration(conn):
    cur = conn.cursor()
    cur.execute("SELECT generate_series(1, 3) AS n")
    assert [row for row in cur] == [(1,), (2,), (3,)]


# -- parameter binding ------------------------------------------------------


def test_positional_param(conn):
    cur = conn.cursor()
    cur.execute("SELECT %s AS v", (42,))
    assert cur.fetchone() == (42,)


def test_named_param(conn):
    cur = conn.cursor()
    cur.execute("SELECT %(v)s AS v", {"v": 7})
    assert cur.fetchone() == (7,)


def test_mixed_params_rejected(conn):
    # psycopg2 rejects mixing positional and named placeholders; match it.
    cur = conn.cursor()
    with pytest.raises(pg.ProgrammingError):
        cur.execute("SELECT %s AS a, %(v)s AS b", (1, {"v": 2}))


def test_param_types(conn):
    cur = conn.cursor()
    cur.execute("SELECT %s::int AS i, %s::text AS t, %s::bool AS b", (5, "x", True))
    assert cur.fetchone() == (5, "x", True,)


def test_int_binds_by_width(conn):
    # int2/int4/int8 columns refuse a wider int; the driver must narrow.
    cur = conn.cursor()
    cur.execute("CREATE TABLE _pf_width (a int2, b int4, c int8)")
    cur.execute("INSERT INTO _pf_width VALUES (%s, %s, %s)", (32767, 2147483647, 2**62))
    row = cur.execute("SELECT a, b, c FROM _pf_width").fetchone()
    assert row == (32767, 2147483647, 2**62,)
    cur.execute("DROP TABLE _pf_width")


def test_none_param(conn):
    cur = conn.cursor()
    cur.execute("SELECT %s IS NULL AS n", (None,))
    assert cur.fetchone() == (True,)


# -- type fidelity ----------------------------------------------------------


def test_numeric_roundtrip(conn):
    cur = conn.cursor()
    cur.execute("CREATE TABLE _pf_num (n numeric(10,2))")
    cur.execute("INSERT INTO _pf_num VALUES (%s)", (decimal.Decimal("123.45"),))
    row = cur.execute("SELECT n FROM _pf_num").fetchone()
    assert row == (decimal.Decimal("123.45"),)
    cur.execute("DROP TABLE _pf_num")


def test_datetime_roundtrip(conn):
    cur = conn.cursor()
    cur.execute(
        "CREATE TABLE _pf_dt (ts timestamp, tstz timestamptz, d date, t time)"
    )
    cur.execute(
        "INSERT INTO _pf_dt VALUES (%s, %s, %s, %s)",
        (
            datetime.datetime(2026, 1, 2, 3, 4, 5),
            datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
            datetime.date(2026, 1, 2),
            datetime.time(3, 4, 5),
        ),
    )
    row = cur.execute("SELECT ts, tstz, d, t FROM _pf_dt").fetchone()
    assert row == (
        datetime.datetime(2026, 1, 2, 3, 4, 5),
        datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
        datetime.date(2026, 1, 2),
        datetime.time(3, 4, 5),
    )
    cur.execute("DROP TABLE _pf_dt")


def test_json_roundtrip(conn):
    cur = conn.cursor()
    cur.execute("CREATE TABLE _pf_j (j jsonb)")
    cur.execute("INSERT INTO _pf_j VALUES (%s)", ('{"a": 1, "b": [1,2]}',))
    row = cur.execute("SELECT j FROM _pf_j").fetchone()
    assert row == ({"a": 1, "b": [1, 2]},)
    cur.execute("DROP TABLE _pf_j")


def test_array_roundtrip(conn):
    cur = conn.cursor()
    cur.execute("CREATE TABLE _pf_arr (a text[], b int[], c float8[])")
    cur.execute(
        "INSERT INTO _pf_arr VALUES (%s, %s, %s)",
        (["x", "y"], [1, 2], [1.5, 2.5]),
    )
    row = cur.execute("SELECT a, b, c FROM _pf_arr").fetchone()
    assert row == (["x", "y"], [1, 2], [1.5, 2.5])
    cur.execute("DROP TABLE _pf_arr")


def test_oid_roundtrip(conn):
    cur = conn.cursor()
    cur.execute("SELECT 1::oid, 4000000000::oid, %s::oid, NULL::oid", (4000000000,))
    assert cur.fetchone() == (1, 4000000000, 4000000000, None,)
    assert cur.description[0][1] == 26
    cur.execute("SELECT %s::regclass = 'pg_class'::regclass", ("pg_class",))
    assert cur.fetchone() == (True,)


def test_repeated_named_param_is_one_parameter(conn):
    """A name used in SELECT and GROUP BY must be one $n, or the server sees
    two different expressions and rejects the ungrouped column."""
    cur = conn.cursor()
    cur.execute(
        "SELECT CASE WHEN g = %(g)s::text THEN 1 ELSE 0 END AS k, count(*) "
        "FROM (VALUES ('a'), ('b'), ('b')) AS t(g) "
        "GROUP BY CASE WHEN g = %(g)s::text THEN 1 ELSE 0 END ORDER BY k",
        {"g": "b"},
    )
    assert cur.fetchall() == [(0, 1), (1, 2)]


def test_int_binds_to_float_parameter(conn):
    cur = conn.cursor()
    cur.execute("SELECT 2.5::float8 < %s, 2.5::float4 < %s", (3, 3))
    assert cur.fetchone() == (True, True,)


def test_date_binds_to_timestamptz_parameter(conn):
    """A date-only value for a timestamptz parameter is resolved by the
    server, as psycopg2 does."""
    cur = conn.cursor()
    cur.execute("SELECT %s < now()", (datetime.date(2020, 1, 1),))
    assert cur.fetchone() == (True,)


def test_row_decoding_by_column(conn):
    """Each column decodes by its own type: scalars, arrays with a NULL
    element, a JSON column whose value is a list, and untouched plain types."""
    u = uuid.uuid4()
    cur = conn.cursor()
    cur.execute(
        "SELECT 1::int4, 'x'::text, '12.50'::numeric, ARRAY[%s::uuid, NULL]::uuid[], "
        "ARRAY['1.5'::numeric], '[1, 2]'::jsonb, NULL::date, '2020-01-02'::date, "
        "ARRAY[1, 2]::int4[]",
        (str(u),),
    )
    assert cur.fetchone() == (
        1,
        "x",
        decimal.Decimal("12.50"),
        [u, None],
        [decimal.Decimal("1.5")],
        [1, 2],
        None,
        datetime.date(2020, 1, 2),
        [1, 2],
    )


def test_uuid_roundtrip(conn):
    u = uuid.uuid4()
    cur = conn.cursor()
    cur.execute("CREATE TABLE _pf_uuid (u uuid)")
    cur.execute("INSERT INTO _pf_uuid VALUES (%s)", (str(u),))
    row = cur.execute("SELECT u FROM _pf_uuid").fetchone()
    assert row == (u,)
    cur.execute("DROP TABLE _pf_uuid")


def test_bool_roundtrip(conn):
    cur = conn.cursor()
    cur.execute("SELECT %s AS t, %s AS f", (True, False))
    assert cur.fetchone() == (True, False,)


# -- errors -----------------------------------------------------------------


def test_syntax_error(conn):
    cur = conn.cursor()
    with pytest.raises(pg.ProgrammingError):
        cur.execute("SELEC 1")


def test_constraint_error(conn):
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS _pf_pk")
    cur.execute("CREATE TABLE _pf_pk (id int PRIMARY KEY)")
    conn.commit()
    cur.execute("INSERT INTO _pf_pk VALUES (%s)", (1,))
    conn.commit()
    with pytest.raises(pg.IntegrityError):
        cur.execute("INSERT INTO _pf_pk VALUES (%s)", (1,))
    conn.rollback()
    cur.execute("DROP TABLE _pf_pk")
    conn.commit()


def test_missing_table(conn):
    cur = conn.cursor()
    with pytest.raises(pg.ProgrammingError):
        cur.execute("SELECT * FROM _pf_no_such_table")


def test_undefined_param(conn):
    cur = conn.cursor()
    with pytest.raises(pg.ProgrammingError):
        cur.execute("SELECT %(missing)s")


# -- DML --------------------------------------------------------------------


def test_insert_update_delete(conn):
    cur = conn.cursor()
    cur.execute("CREATE TABLE _pf_dml (id int, v text)")
    cur.execute("INSERT INTO _pf_dml VALUES (%s, %s)", (1, "a"))
    assert cur.rowcount == 1
    cur.execute("UPDATE _pf_dml SET v = %s WHERE id = %s", ("b", 1))
    assert cur.rowcount == 1
    assert cur.execute("SELECT v FROM _pf_dml").fetchone() == ("b",)
    cur.execute("DELETE FROM _pf_dml WHERE id = %s", (1,))
    assert cur.rowcount == 1
    assert cur.execute("SELECT v FROM _pf_dml").fetchall() == []
    cur.execute("DROP TABLE _pf_dml")
    conn.commit()


def test_executemany(conn):
    cur = conn.cursor()
    cur.execute("CREATE TABLE _pf_em (id int, v text)")
    cur.executemany(
        "INSERT INTO _pf_em VALUES (%s, %s)", [(1, "a"), (2, "b"), (3, "c")]
    )
    rows = cur.execute("SELECT id, v FROM _pf_em ORDER BY id").fetchall()
    assert rows == [(1, "a"), (2, "b"), (3, "c")]
    cur.execute("DROP TABLE _pf_em")
    conn.commit()


def test_rollback(conn):
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS _pf_rb")
    cur.execute("CREATE TABLE _pf_rb (id int)")
    conn.commit()
    cur.execute("INSERT INTO _pf_rb VALUES (%s)", (1,))
    conn.rollback()
    assert cur.execute("SELECT count(*) FROM _pf_rb").fetchone() == (0,)
    cur.execute("DROP TABLE _pf_rb")
    conn.commit()


# -- type constructors ------------------------------------------------------


def test_type_constructors():
    assert pg.Date is datetime.date
    assert pg.Time is datetime.time
    assert pg.Timestamp is datetime.datetime
    assert pg.Binary(b"\x01") == b"\x01"


# -- 42P18 inference recovery -----------------------------------------------


def test_jsonb_param_inference_recovers(conn):
    """A param whose only context is jsonb_build_object gives the server
    nothing to infer (42P18); the engine must recover by declaring types and
    still run the statement."""
    cur = conn.cursor()
    row = cur.execute(
        "SELECT jsonb_build_object(%s, %s)", ("k", "v")
    ).fetchone()
    assert row == ({"k": "v"},)


def test_jsonb_param_with_uuid_and_timestamp(conn):
    """The recovery's value-type pass must type a UUID-shaped string and a
    timestamp string so a `uuid = $n` and a `>= $n` comparison still plan.

    The DDL is committed first: the recovery's ROLLBACK abandons the aborted
    transaction (a failed PREPARE aborts the whole transaction in
    PostgreSQL), and a table created inside that transaction would be
    destroyed by it. A committed table survives."""
    cur = conn.cursor()
    cur.execute(
        "CREATE TABLE _pf_r (id uuid, ts timestamptz, j jsonb)"
    )
    site = "94c4a105-e85f-4798-acc7-4d94fe962723"
    cur.execute(
        "INSERT INTO _pf_r VALUES (%s, %s, %s)",
        (site, "2026-12-07T00:00:00+00:00", {"a": 1}),
    )
    conn.commit()
    row = cur.execute(
        "SELECT jsonb_build_object(%s, j) FROM _pf_r "
        "WHERE id = %s AND ts >= %s",
        ("label", site, "2026-12-01T00:00:00+00:00"),
    ).fetchone()
    assert row == ({"label": {"a": 1}},)
    cur.execute("DROP TABLE _pf_r")
    conn.commit()


def test_limit_param_recovers_as_int(conn):
    """A param in a numeric context (LIMIT) cannot bind as TEXT; the
    recovery's value-type pass declares it an integer."""
    cur = conn.cursor()
    rows = cur.execute(
        "SELECT generate_series(1, 10) LIMIT %s", (3,)
    ).fetchall()
    assert rows == [(1,), (2,), (3,)]


def test_syntax_error_is_not_recovered(conn):
    """A syntax error is not an inference failure and must surface as-is,
    not trigger the recovery path."""
    with pytest.raises(pg.ProgrammingError):
        conn.cursor().execute("SELCT 1")

# -- server startup parameters -----------------------------------------------


def test_server_settings_application_name(dsn):
    """server_settings travel in the connection startup packet, so they are
    visible immediately and survive a ROLLBACK (a post-connect SET would not)."""
    conn = pg.connect(dsn, server_settings={"application_name": "pf-test-app"})
    try:
        cur = conn.cursor()
        cur.execute("SHOW application_name")
        assert cur.fetchone() == ("pf-test-app",)
        # A transaction + rollback must not wipe a startup parameter.
        cur.execute("SELECT 1")
        conn.rollback()
        cur.execute("SHOW application_name")
        assert cur.fetchone() == ("pf-test-app",)
    finally:
        conn.close()


def test_server_settings_search_path(dsn):
    """search_path as a startup parameter is set before any statement."""
    conn = pg.connect(dsn, server_settings={"search_path": "public"})
    try:
        cur = conn.cursor()
        cur.execute("SHOW search_path")
        assert cur.fetchone() == ("public",)
    finally:
        conn.close()


def test_unsupported_startup_param(dsn):
    """A startup parameter the engine does not know is rejected."""
    with pytest.raises(pg.OperationalError, match="unsupported startup parameter"):
        pg.connect(dsn, server_settings={"bogus_param": "x"})


# -- async dialect -----------------------------------------------------------


def test_async_dialect_select(dsn):
    """The async engine drives the native asyncio driver: the statement is
    a real await, not a greenlet yield."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # registers the dialect

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url)
        try:
            async with eng.connect() as conn:
                r = await conn.execute(text("SELECT 1 AS one"))
                assert r.scalar() == 1
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_async_dialect_reflection(dsn):
    """Reflection feeds pg_class OIDs back as bind parameters: the OIDs must
    come out of a result as integers, not raw binary text."""
    import asyncio

    from sqlalchemy import MetaData, text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # registers the dialect

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url)
        try:
            async with eng.connect() as conn:
                await conn.execute(text("CREATE TABLE _pf_refl (id int PRIMARY KEY, n text)"))
                md = MetaData()
                await conn.run_sync(lambda c: md.reflect(c, only=["_pf_refl"]))
                table = md.tables["_pf_refl"]
                assert [c.name for c in table.primary_key.columns] == ["id"]
                await conn.rollback()
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_async_dialect_integer_bind_is_typed(dsn):
    """Without a cast the server resolves the CASE branches to text and
    rejects avg(text)."""
    import asyncio

    from sqlalchemy import case, func, literal_column, select
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # registers the dialect

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url)
        try:
            async with eng.connect() as conn:
                stmt = select(func.avg(case((literal_column("true"), 1), else_=0)))
                assert (await conn.execute(stmt)).scalar() == 1
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_async_dialect_sync_use_raises_missing_greenlet_unwrapped(dsn):
    """A lazy load outside a greenlet raises MissingGreenlet itself, as the
    asyncpg dialect does, not a StatementError around it."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.exc import MissingGreenlet
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # registers the dialect

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url)
        try:
            async with eng.connect() as conn:
                with pytest.raises(MissingGreenlet):
                    conn.sync_connection.execute(text("SELECT 1"))
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_async_dialect_server_settings(dsn):
    """server_settings reach the async engine's connection too."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(
            url,
            connect_args={"server_settings": {"application_name": "pf-async-app"}},
        )
        try:
            async with eng.connect() as conn:
                r = await conn.execute(text("SHOW application_name"))
                assert r.scalar() == "pf-async-app"
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_async_dialect_null_timestamptz(dsn):
    """A NULL timestamptz column must not crash the result processor."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url)
        try:
            async with eng.connect() as conn:
                r = await conn.execute(
                    text("SELECT NULL::timestamptz AS ts")
                )
                assert r.scalar() is None
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_async_dialect_pool_concurrency(dsn):
    """The native async driver keeps the event loop free while a query is
    in flight: a slow query runs in a worker thread, and several pooled
    connections run concurrently."""
    import asyncio
    import time

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url, pool_size=4, max_overflow=0)
        try:
            async def worker(i):
                async with eng.connect() as conn:
                    r = await conn.exec_driver_sql(
                        "SELECT %s::int, pg_sleep(0.2)", (i,)
                    )
                    return r.scalar()

            t0 = time.perf_counter()
            results = await asyncio.gather(*(worker(i) for i in range(4)))
            elapsed = time.perf_counter() - t0
            assert results == [0, 1, 2, 3]
            # 4 x 0.2 s through 4 connections; serial would be >= 0.8 s.
            assert elapsed < 0.6, elapsed
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_async_dialect_error_translation(dsn):
    """A server error arrives as the driver's PEP 249 class through the
    adapter, so SQLAlchemy wraps it in its own DatabaseError."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.exc import ProgrammingError
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url)
        try:
            async with eng.connect() as conn:
                try:
                    await conn.execute(text("SELECT nonexistent_column"))
                except ProgrammingError:
                    pass
                else:
                    raise AssertionError("expected ProgrammingError")
        finally:
            await eng.dispose()

    asyncio.run(run())


# -- asyncapi: the native asyncio driver -------------------------------------


def test_asyncapi_matches_dbapi(dsn):
    """The same statements through the asyncio driver and the DBAPI return the
    same values: one engine, one surface."""
    import asyncio

    from pgflowrs import asyncapi, dbapi

    async def run():
        aconn = await asyncapi.connect(dsn)
        acur = aconn.cursor()
        await acur.execute("SELECT %s::int + %s::int", (2, 3))
        arow = await acur.fetchone()
        await aconn.close()

        scur = dbapi.connect(dsn).cursor()
        scur.execute("SELECT %s::int + %s::int", (2, 3))
        srow = scur.fetchone()
        scur.close()
        assert tuple(arow) == tuple(srow)

    asyncio.run(run())


def test_asyncapi_types_and_errors(dsn):
    """The asyncio driver decodes types and maps SQLSTATE the same way the
    DBAPI does: a NUMERIC round-trip, a parameter error, and a server error."""
    import asyncio
    import decimal

    from pgflowrs import asyncapi

    async def run():
        conn = await asyncapi.connect(dsn)
        try:
            cur = conn.cursor()
            await cur.execute("CREATE TABLE _pf_a_num (n numeric(10,2))")
            await cur.execute(
                "INSERT INTO _pf_a_num VALUES (%s)", (decimal.Decimal("123.45"),)
            )
            await cur.execute("SELECT n FROM _pf_a_num")
            row = await cur.fetchone()
            assert row == [decimal.Decimal("123.45")], row
            await cur.execute("DROP TABLE _pf_a_num")

            try:
                await cur.execute("SELECT %s + %s", (1,))
            except pg.InterfaceError:
                pass
            else:
                raise AssertionError("expected InterfaceError")

            try:
                await cur.execute("SELECT nonexistent_column")
            except pg.ProgrammingError:
                pass
            else:
                raise AssertionError("expected ProgrammingError")
        finally:
            await conn.close()

    asyncio.run(run())


def test_asyncapi_pool(dsn):
    """The pool hands out connections up to max_size and reuses them."""
    import asyncio

    from pgflowrs import asyncapi

    async def run():
        pool = asyncapi.create_pool(dsn, max_size=2)
        try:
            async with pool.acquire() as conn:
                cur = conn.cursor()
                await cur.execute("SELECT 1")
                assert (await cur.fetchone())[0] == 1
            # The connection went back; a second acquire reuses it.
            async with pool.acquire() as conn:
                cur = conn.cursor()
                await cur.execute("SELECT 2")
                assert (await cur.fetchone())[0] == 2
        finally:
            await pool.close()

    asyncio.run(run())


def test_asyncapi_loop_not_blocked(dsn):
    """The event loop keeps running while a query is in flight: the driver's
    statement runs in a worker thread, so a heartbeat ticks during a slow
    query. A synchronous driver (blocking the loop) fails this."""
    import asyncio
    import time

    from pgflowrs import asyncapi

    async def run():
        conn = await asyncapi.connect(dsn)
        cur = conn.cursor()
        ticks = 0

        async def heartbeat():
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1

        task = asyncio.create_task(heartbeat())
        try:
            t0 = time.perf_counter()
            await cur.execute("SELECT pg_sleep(0.3)")
            elapsed = time.perf_counter() - t0
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            await conn.close()
        # A blocked loop would not tick at all during 0.3 s.
        assert elapsed < 0.5, elapsed
        assert ticks >= 10, ticks

    asyncio.run(run())


def test_asyncapi_large_parameter_roundtrip(dsn):
    """A parameter far larger than the socket buffer must not stall the
    statement while the engine waits for the server's reply."""
    import asyncio

    from pgflowrs import asyncapi

    async def run():
        conn = await asyncapi.connect(dsn)
        try:
            cur = conn.cursor()
            payload = "x" * (4 * 1024 * 1024)
            await asyncio.wait_for(
                cur.execute("SELECT length(%s::text)", (payload,)), timeout=20
            )
            assert (await cur.fetchone()) == [len(payload)]
        finally:
            await conn.close()

    asyncio.run(run())


def test_asyncapi_cancelled_statement_leaves_connection_usable(dsn):
    """Cancelling an awaiting statement must not wedge the connection, and the
    next statement must see its own result, not the cancelled one's."""
    import asyncio

    from pgflowrs import asyncapi

    async def run():
        conn = await asyncapi.connect(dsn)
        try:
            cur = conn.cursor()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(cur.execute("SELECT pg_sleep(1), 1"), timeout=0.1)
            await cur.execute("SELECT 42")
            assert (await cur.fetchone()) == [42]
        finally:
            await conn.close()

    asyncio.run(run())


def test_asyncapi_idle_connections_do_not_block_each_other(dsn):
    """Many connections awaiting at once: the long statements overlap, and a
    short statement on another connection is not held up behind them."""
    import asyncio
    import time

    from pgflowrs import asyncapi

    async def run():
        conns = [await asyncapi.connect(dsn) for _ in range(9)]
        try:

            async def sleeper(c):
                cur = c.cursor()
                await cur.execute("SELECT pg_sleep(0.4)")

            t0 = time.perf_counter()
            tasks = [asyncio.create_task(sleeper(c)) for c in conns[:8]]
            await asyncio.sleep(0.05)
            cur = conns[8].cursor()
            t1 = time.perf_counter()
            await cur.execute("SELECT 1")
            quick = time.perf_counter() - t1
            await asyncio.gather(*tasks)
            total = time.perf_counter() - t0
            assert quick < 0.2, quick
            assert total < 1.0, total
        finally:
            for c in conns:
                await c.close()

    asyncio.run(run())


def test_asyncapi_commit_and_rollback_without_transaction(dsn):
    """commit()/rollback() with no transaction open are no-ops, also after a
    transaction has ended."""
    import asyncio

    from pgflowrs import asyncapi

    async def run():
        conn = await asyncapi.connect(dsn)
        try:
            await conn.commit()
            await conn.rollback()
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            await conn.commit()
            await conn.commit()
            await conn.rollback()
            await cur.execute("SELECT 2")
            assert (await cur.fetchone()) == [2]
        finally:
            await conn.close()

    asyncio.run(run())


def test_async_dialect_pre_ping_replaces_killed_connection(dsn):
    """pool_pre_ping detects a connection the server dropped without issuing a
    statement of its own, and hands out a working one."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # registers the dialect

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url, pool_size=1, max_overflow=0, pool_pre_ping=True)
        killer = create_async_engine(url)
        try:
            async with eng.connect() as c:
                pid = (await c.execute(text("SELECT pg_backend_pid()"))).scalar()
            async with killer.connect() as k:
                await k.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
            await asyncio.sleep(0.2)
            async with eng.connect() as c:
                new_pid = (await c.execute(text("SELECT pg_backend_pid()"))).scalar()
            assert new_pid != pid
        finally:
            await eng.dispose()
            await killer.dispose()

    asyncio.run(run())


def test_async_dialect_pre_ping_of_healthy_connection_sends_nothing(dsn):
    """A healthy pooled connection passes the ping from its socket alone: it is
    reused, and the ping does not leave it inside a transaction."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # registers the dialect

    async def run():
        url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://")
        eng = create_async_engine(url, pool_size=1, max_overflow=0, pool_pre_ping=True)
        try:
            async with eng.connect() as c:
                first = (await c.execute(text("SELECT pg_backend_pid()"))).scalar()
            async with eng.connect() as c:
                raw = await c.get_raw_connection()
                state = raw.dbapi_connection._connection._state
                assert state.in_transaction is False
                second = (await c.execute(text("SELECT pg_backend_pid()"))).scalar()
            assert first == second
        finally:
            await eng.dispose()

    asyncio.run(run())


def test_build_dsn_keeps_the_urls_port():
    """The port in a URL DSN survives the rebuild; keyword arguments override
    individual components only."""
    from pgflowrs.dbapi import _build_dsn

    url = "postgresql://u:p@db.example:5433/app"
    assert _build_dsn(url, None, None, None, None, None, {}) == url
    assert _build_dsn(url, None, None, "other", None, None, {}) == (
        "postgresql://u:p@other:5433/app"
    )
    assert _build_dsn(url, None, None, None, 6543, None, {}) == (
        "postgresql://u:p@db.example:6543/app"
    )
    assert _build_dsn(url, None, None, None, None, "x", {"sslmode": "disable"}) == (
        "postgresql://u:p@db.example:5433/x?sslmode=disable"
    )
    assert _build_dsn("postgresql://u@[::1]:5433/app", None, None, None, None, None, {}) == (
        "postgresql://u@[::1]:5433/app"
    )
    assert _build_dsn("postgresql://u@host/app", None, None, None, None, None, {}) == (
        "postgresql://u@host/app"
    )


def test_asyncapi_executemany_roundtrips_typed_rows(dsn):
    """Eight or more rows take the array-bind path: every value, including a
    typed column, NULLs and jsonb, comes back as written."""
    import asyncio

    from pgflowrs import asyncapi

    rows = [
        (i, f"n{i}", decimal.Decimal(f"{i}.25"), uuid.UUID(int=i + 1), {"k": i}, None if i % 5 == 0 else i)
        for i in range(40)
    ]

    async def run():
        conn = await asyncapi.connect(dsn)
        try:
            cur = conn.cursor()
            await cur.execute(
                "CREATE TEMP TABLE _pf_many (a int, b text, c numeric(10,2), d uuid, e jsonb, f int)"
            )
            await cur.executemany(
                "INSERT INTO _pf_many (a, b, c, d, e, f) VALUES (%s, %s, %s, %s, %s, %s)",
                [(a, b, str(c), str(d), json.dumps(e), f) for a, b, c, d, e, f in rows],
            )
            await cur.execute("SELECT a, b, c, d, e, f FROM _pf_many ORDER BY a")
            got = [tuple(r) for r in await cur.fetchall()]
            assert got == [tuple(r) for r in rows]
            await conn.rollback()
        finally:
            await conn.close()

    asyncio.run(run())


def test_asyncapi_executemany_with_conflict_clause_and_large_batch(dsn):
    """Shapes the array rewrite cannot express still work, and a batch whose
    placeholders exceed PostgreSQL's 65535-parameter limit is not an error."""
    import asyncio

    from pgflowrs import asyncapi

    async def run():
        conn = await asyncapi.connect(dsn)
        try:
            cur = conn.cursor()
            await cur.execute("CREATE TEMP TABLE _pf_many2 (a int PRIMARY KEY, b text)")
            await cur.executemany(
                "INSERT INTO _pf_many2 (a, b) VALUES (%s, %s) ON CONFLICT (a) DO NOTHING",
                [(i % 15, f"x{i}") for i in range(30)],
            )
            await cur.execute("SELECT count(*) FROM _pf_many2")
            assert (await cur.fetchone()) == [15]
            await cur.execute("CREATE TEMP TABLE _pf_many3 (a int, b int, c int, d int, e int, f int)")
            big = [(i, i, i, i, i, i) for i in range(12000)]
            await cur.executemany(
                "INSERT INTO _pf_many3 (a, b, c, d, e, f) VALUES (%s, %s, %s, %s, %s, %s)", big
            )
            await cur.execute("SELECT count(*), sum(a) FROM _pf_many3")
            assert (await cur.fetchone()) == [12000, sum(range(12000))]
            await conn.rollback()
        finally:
            await conn.close()

    asyncio.run(run())


def test_asyncapi_many_connections_with_large_results_and_errors(dsn):
    """Concurrent connections each get their own result, errors stay on their
    own connection, and a cancelled statement does not disturb the others."""
    import asyncio

    from pgflowrs import asyncapi
    from pgflowrs.dbapi import ProgrammingError

    async def worker(w, results):
        conn = await asyncapi.connect(dsn)
        try:
            cur = conn.cursor()
            for k in range(5):
                await cur.execute(
                    "SELECT g, %s::int AS w FROM generate_series(1, 3000) g", (w,)
                )
                rows = await cur.fetchall()
                assert len(rows) == 3000 and rows[0][1] == w and rows[-1][0] == 3000
                with pytest.raises(ProgrammingError):
                    await cur.execute("SELECT * FROM _pf_no_such_table")
                await conn.rollback()
            if w % 4 == 0:
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(cur.execute("SELECT pg_sleep(1)"), timeout=0.05)
            await cur.execute("SELECT %s::int", (w,))
            assert (await cur.fetchone()) == [w]
            results.append(w)
        finally:
            await conn.close()

    async def run():
        results: list[int] = []
        await asyncio.gather(*[worker(w, results) for w in range(12)])
        assert sorted(results) == list(range(12))

    asyncio.run(run())


# -- asyncapi: lazy_begin and the socket peek --------------------------------


async def _backend_state(dsn, pid):
    """The server's view of a backend: 'idle' or 'idle in transaction'."""
    from pgflowrs import asyncapi

    probe = await asyncapi.connect(dsn)
    try:
        cur = probe.cursor()
        await cur.execute("SELECT state FROM pg_stat_activity WHERE pid = %s", (pid,))
        return (await cur.fetchone())[0]
    finally:
        await probe.close()


def test_asyncapi_lazy_begin_keeps_plain_selects_out_of_a_transaction(dsn):
    """With lazy_begin a read-only request opens no transaction block (so its
    rollback costs no round trip); anything that writes, locks or changes the
    session's isolation level still gets the block."""
    import asyncio

    from pgflowrs import asyncapi

    async def state_after(conn, sql):
        cur = conn.cursor()
        await cur.execute("SELECT pg_backend_pid()")
        pid = (await cur.fetchone())[0]
        await cur.execute(sql)
        return await _backend_state(dsn, pid)

    async def run():
        eager = await asyncapi.connect(dsn)
        lazy = await asyncapi.connect(dsn, lazy_begin=True)
        try:
            assert await state_after(eager, "SELECT 1") == "idle in transaction"
            await eager.rollback()
            assert await state_after(lazy, "SELECT 1") == "idle"
            assert not lazy._state.in_transaction
            # A SELECT that locks keeps the block, so does anything that is not a SELECT.
            assert (
                await state_after(lazy, "SELECT pg_advisory_xact_lock(7)")
                == "idle in transaction"
            )
            await lazy.rollback()
            assert (
                await state_after(lazy, "CREATE TEMP TABLE _pf_lazy (a int)")
                == "idle in transaction"
            )
            await lazy.rollback()
            assert await state_after(lazy, "SELECT 1") == "idle"
        finally:
            await eager.close()
            await lazy.close()

    asyncio.run(run())


def test_asyncapi_lazy_begin_savepoint_and_isolation(dsn):
    """A SAVEPOINT after a lazy SELECT opens the block it needs, and a session
    isolation level that spans statements turns lazy_begin off."""
    import asyncio

    from pgflowrs import asyncapi

    async def run():
        conn = await asyncapi.connect(dsn, lazy_begin=True)
        try:
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            await cur.execute("SAVEPOINT s1")
            await cur.execute("SELECT 2")
            await cur.execute("ROLLBACK TO SAVEPOINT s1")
            await conn.rollback()
            await cur.execute(
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"
            )
            await conn.commit()
            await cur.execute("SELECT pg_backend_pid()")
            pid = (await cur.fetchone())[0]
            assert await _backend_state(dsn, pid) == "idle in transaction"
            await conn.rollback()
            await cur.execute(
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED"
            )
            await conn.commit()
            await cur.execute("SELECT pg_backend_pid()")
            assert await _backend_state(dsn, pid) == "idle"
        finally:
            await conn.close()

    asyncio.run(run())


def test_sqlalchemy_async_lazy_begin_url_option(dsn):
    """`?lazy_begin=1` in the URL reaches the driver: a read-only checkout leaves
    the backend idle, not inside a transaction."""
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # registers the dialect

    url = dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)
    url += ("&" if "?" in url else "?") + "lazy_begin=1"

    async def run():
        engine = create_async_engine(url, pool_size=1)
        try:
            async with engine.connect() as conn:
                pid = (await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                assert await _backend_state(dsn, pid) == "idle"
            async with engine.begin() as conn:
                await conn.execute(text("CREATE TEMP TABLE _pf_lazy_sa (a int)"))
                await conn.execute(text("INSERT INTO _pf_lazy_sa VALUES (1)"))
                assert (
                    await conn.execute(text("SELECT count(*) FROM _pf_lazy_sa"))
                ).scalar_one() == 1
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_asyncapi_peek_alive_sees_a_terminated_backend(dsn):
    import asyncio

    from pgflowrs import asyncapi

    async def run():
        victim = await asyncapi.connect(dsn)
        killer = await asyncapi.connect(dsn)
        try:
            cur = victim.cursor()
            await cur.execute("SELECT pg_backend_pid()")
            pid = (await cur.fetchone())[0]
            await victim.rollback()
            assert victim._state.peek_alive() is True
            kcur = killer.cursor()
            await kcur.execute("SELECT pg_terminate_backend(%s)", (pid,))
            for _ in range(50):
                if victim._state.peek_alive() is False:
                    break
                await asyncio.sleep(0.02)
            assert victim._state.peek_alive() is False
        finally:
            await killer.close()
            await victim.close()

    asyncio.run(run())
