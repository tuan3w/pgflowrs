"""A statement the server cannot type must not end the caller's transaction.

``prepare_fitting`` recovers from a failed inference (SQLSTATE 42P18, or a NULL parameter
whose type the server cannot infer) by preparing again with declared types, and used to
clear the aborted Parse with ``ROLLBACK``. Inside a transaction block that ``ROLLBACK``
ended the caller's transaction and discarded every write it had made, while the caller
still believed it was in the block: the ``COMMIT`` reported success and the rows were gone;
the statements after it ran outside any block and committed on their own.

Every scenario runs through the six surfaces that share the engine: the asyncio driver (also with
``lazy_begin``, whose block opens at the first write), the synchronous DBAPI, and the SQLAlchemy
dialects on top of each. The rows are read back through
psycopg2, which the code under test cannot break.
"""

from __future__ import annotations

import asyncio

import psycopg2
import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from pgflowrs import (
    asyncapi,
    dbapi,
    sqlalchemy_pgflowrs,  # noqa: F401 - registers the dialects
)

TABLE = "txn_loss_t"

# (sql, params, rows it returns): each needs the recovery of ``prepare_fitting``.
TRIGGERS = {
    # 42P18: nothing tells the server the type of either parameter
    "jsonb_build_object": (
        "select jsonb_build_object(%s, %s)",
        ("k", 5),
        [({"k": "5"},)],
    ),
    # a NULL the server cannot type
    "null_parameter": ("select %s is null", (None,), [(True,)]),
    # TEXT for every parameter fails (LIMIT wants a bigint): the value-typed retry runs
    "text_then_value_types": (
        "select jsonb_build_object('k', %s) limit %s",
        (5, 1),
        [({"k": 5},)],
    ),
}


def _sync_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs://", 1)


def _async_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


# -- one interface over the four surfaces ----------------------------------------------------


def _sqlstate(error: BaseException) -> str | None:
    error = getattr(error, "orig", None) or error
    return getattr(error, "pgcode", None)


class SyncDbapi:
    def __init__(self, dsn: str, **kwargs) -> None:
        self.conn = dbapi.connect(dsn, **kwargs)

    def run(self, sql, params=None):
        cur = self.conn.cursor()
        cur.execute(sql, params)
        return [tuple(r) for r in cur.fetchall()] if cur.description else []

    def commit(self) -> None:
        self.conn.commit()

    def rollback(self) -> None:
        self.conn.rollback()

    def close(self) -> None:
        self.conn.close()

    in_block = property(lambda self: self.conn._in_transaction)


class AsyncDbapi:
    def __init__(self, dsn: str, **kwargs) -> None:
        self.loop = asyncio.new_event_loop()
        self.conn = self.go(asyncapi.connect(dsn, **kwargs))

    def go(self, coro):
        return self.loop.run_until_complete(asyncio.wait_for(coro, 60))

    def run(self, sql, params=None):
        async def one():
            cur = self.conn.cursor()
            await cur.execute(sql, params)
            return [tuple(r) for r in await cur.fetchall()] if cur.description else []

        return self.go(one())

    def commit(self) -> None:
        self.go(self.conn.commit())

    def rollback(self) -> None:
        self.go(self.conn.rollback())

    def close(self) -> None:
        self.go(self.conn.close())
        self.loop.close()

    in_block = property(lambda self: self.conn._state.in_transaction)


class SyncAlchemy:
    def __init__(self, dsn: str, **kwargs) -> None:
        self.engine = create_engine(_sync_url(dsn), poolclass=NullPool)
        self.conn = self.engine.connect()

    def run(self, sql, params=None):
        result = self.conn.exec_driver_sql(sql, params)
        return [tuple(r) for r in result.fetchall()] if result.returns_rows else []

    def commit(self) -> None:
        self.conn.commit()

    def rollback(self) -> None:
        self.conn.rollback()

    def close(self) -> None:
        self.conn.close()
        self.engine.dispose()


class AsyncAlchemy:
    def __init__(self, dsn: str, **kwargs) -> None:
        self.loop = asyncio.new_event_loop()
        self.engine = create_async_engine(_async_url(dsn), poolclass=NullPool)
        self.conn = self.go(self.engine.connect())

    def go(self, coro):
        return self.loop.run_until_complete(asyncio.wait_for(coro, 60))

    def run(self, sql, params=None):
        async def one():
            result = await self.conn.exec_driver_sql(sql, params)
            return [tuple(r) for r in result.fetchall()] if result.returns_rows else []

        return self.go(one())

    def commit(self) -> None:
        self.go(self.conn.commit())

    def rollback(self) -> None:
        self.go(self.conn.rollback())

    def close(self) -> None:
        self.go(self.conn.close())
        self.go(self.engine.dispose())
        self.loop.close()


class AsyncDbapiLazy(AsyncDbapi):
    """``lazy_begin``: a plain SELECT outside a block opens none, the block opens at the first
    other statement (what ``pgflowrs.orm.Orm.transaction`` does)."""

    def __init__(self, dsn: str, **kwargs) -> None:
        super().__init__(dsn, lazy_begin=True, **kwargs)


class AsyncAlchemyLazy(AsyncAlchemy):
    def __init__(self, dsn: str, **kwargs) -> None:
        self.loop = asyncio.new_event_loop()
        self.engine = create_async_engine(
            _async_url(dsn) + "?lazy_begin=1", poolclass=NullPool
        )
        self.conn = self.go(self.engine.connect())


SURFACES = {
    "sync_dbapi": SyncDbapi,
    "async_driver": AsyncDbapi,
    "sync_sqlalchemy": SyncAlchemy,
    "async_sqlalchemy": AsyncAlchemy,
    "async_driver_lazy": AsyncDbapiLazy,
    "async_sqlalchemy_lazy": AsyncAlchemyLazy,
}


@pytest.fixture(params=list(SURFACES))
def surface(request, dsn):
    """The surface under test, connected, plus the table it writes to (emptied)."""
    _observe(dsn, f"create table if not exists {TABLE}(a int primary key)")
    _observe(dsn, f"truncate {TABLE}")
    driver = SURFACES[request.param](dsn)
    driver.dsn = dsn
    try:
        yield driver
    finally:
        driver.close()
        _observe(dsn, f"drop table if exists {TABLE}")


def _observe(dsn: str, sql: str):
    conn = psycopg2.connect(dsn)
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall() if cur.description else None
    finally:
        conn.close()


def rows_of(dsn: str) -> list[int]:
    return [a for (a,) in _observe(dsn, f"select a from {TABLE} order by a")]


def insert(driver, a: int) -> None:
    driver.run(f"insert into {TABLE} values (%s)", (a,))


def fails_with(driver, sql: str, params=None) -> str | None:
    """The SQLSTATE the statement fails with (the test fails if it succeeds)."""
    try:
        driver.run(sql, params)
    except Exception as error:  # noqa: BLE001 - the driver's or SQLAlchemy's wrapper
        return _sqlstate(error)
    raise AssertionError(f"{sql!r} did not fail")


# -- the data loss ---------------------------------------------------------------------------


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_write_survives_a_statement_that_needs_the_type_recovery(
    surface, trigger
) -> None:
    sql, params, expected = TRIGGERS[trigger]
    insert(surface, 1)
    assert surface.run(sql, params) == expected
    surface.commit()
    assert rows_of(surface.dsn) == [1], (
        "the commit lost the write made before the statement"
    )


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_the_statement_stays_inside_the_block_it_ran_in(surface, trigger) -> None:
    sql, params, expected = TRIGGERS[trigger]
    insert(surface, 1)
    assert surface.run(sql, params) == expected
    insert(surface, 2)
    surface.rollback()
    assert rows_of(surface.dsn) == [], (
        "the writes around the statement were not in one block"
    )


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_the_first_statement_of_a_block_needing_the_recovery(surface, trigger) -> None:
    sql, params, expected = TRIGGERS[trigger]
    assert surface.run(sql, params) == expected
    insert(surface, 1)
    surface.rollback()
    assert rows_of(surface.dsn) == [], (
        "the insert ran outside a block and committed itself"
    )
    assert surface.run(sql, params) == expected
    insert(surface, 2)
    surface.commit()
    assert rows_of(surface.dsn) == [2]


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_the_recovery_repeats_in_one_block(surface, trigger) -> None:
    sql, params, expected = TRIGGERS[trigger]
    insert(surface, 1)
    for _ in range(3):
        assert surface.run(sql, params) == expected
        insert(surface, 10 + _)
    surface.commit()
    assert rows_of(surface.dsn) == [1, 10, 11, 12]


def test_a_plain_statement_prepared_in_a_block_is_cached_across_blocks(surface) -> None:
    for a in (1, 2, 3):
        insert(surface, a)
    surface.commit()
    for a in (4, 5):
        insert(surface, a)
    surface.rollback()
    insert(surface, 6)
    surface.commit()
    assert rows_of(surface.dsn) == [1, 2, 3, 6]


# -- the driver's savepoint and the caller's ---------------------------------------------------


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_the_drivers_savepoint_is_released(surface, trigger) -> None:
    sql, params, _ = TRIGGERS[trigger]
    insert(surface, 1)
    surface.run(sql, params)
    # a savepoint left open would answer this RELEASE; none is left
    assert fails_with(surface, "release savepoint pgflowrs_fit") == "3B001"
    surface.rollback()


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_users_savepoint_and_rollback_to_it_after_the_recovery(
    surface, trigger
) -> None:
    sql, params, expected = TRIGGERS[trigger]
    insert(surface, 1)
    surface.run("savepoint sp")
    insert(surface, 2)
    assert surface.run(sql, params) == expected
    surface.run("rollback to savepoint sp")
    insert(surface, 3)
    surface.run("release savepoint sp")
    surface.commit()
    assert rows_of(surface.dsn) == [1, 3]


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_users_savepoint_named_like_the_drivers(surface, trigger) -> None:
    sql, params, expected = TRIGGERS[trigger]
    insert(surface, 1)
    surface.run("savepoint pgflowrs_fit")
    insert(surface, 2)
    assert surface.run(sql, params) == expected
    surface.run("rollback to savepoint pgflowrs_fit")
    insert(surface, 3)
    surface.run("release savepoint pgflowrs_fit")
    surface.commit()
    assert rows_of(surface.dsn) == [1, 3]


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_nested_user_savepoints_around_the_recovery(surface, trigger) -> None:
    sql, params, expected = TRIGGERS[trigger]
    insert(surface, 1)
    surface.run("savepoint outer_sp")
    insert(surface, 2)
    surface.run("savepoint inner_sp")
    insert(surface, 3)
    assert surface.run(sql, params) == expected
    surface.run("rollback to savepoint inner_sp")
    assert surface.run(sql, params) == expected
    insert(surface, 4)
    surface.run("release savepoint inner_sp")
    surface.run("rollback to savepoint outer_sp")
    insert(surface, 5)
    surface.commit()
    assert rows_of(surface.dsn) == [1, 5]


# -- the block after a failing statement is PostgreSQL's ---------------------------------------


FAILING = {
    # a statement that is no recovery's business: the table does not exist
    "undefined_table": ("select a from txn_loss_nope where a = %s", (1,), "42P01"),
    # a NULL makes it recoverable, and every retry fails with the same error
    "null_then_undefined_table": (
        "select a from txn_loss_nope where a = %s",
        (None,),
        "42P01",
    ),
    # a syntax error behind parameters
    "syntax_error": ("selec %s", (1,), "42601"),
}


@pytest.mark.parametrize("failing", FAILING)
def test_a_failing_statement_aborts_the_block_until_rollback(surface, failing) -> None:
    sql, params, code = FAILING[failing]
    insert(surface, 1)
    assert fails_with(surface, sql, params) == code
    assert fails_with(surface, "select 1") == "25P02", "the block must stay aborted"
    assert fails_with(surface, f"insert into {TABLE} values (2)") == "25P02"
    surface.rollback()
    assert rows_of(surface.dsn) == []
    insert(surface, 3)
    surface.commit()
    assert rows_of(surface.dsn) == [3], "the connection is usable after the rollback"


@pytest.mark.parametrize("failing", FAILING)
def test_rollback_to_a_users_savepoint_clears_a_failing_statement(
    surface, failing
) -> None:
    sql, params, code = FAILING[failing]
    insert(surface, 1)
    surface.run("savepoint sp")
    insert(surface, 2)
    assert fails_with(surface, sql, params) == code
    assert fails_with(surface, "select 1") == "25P02"
    surface.run("rollback to savepoint sp")
    assert surface.run("select 1") == [(1,)]
    insert(surface, 3)
    surface.commit()
    assert rows_of(surface.dsn) == [1, 3]


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_statement_after_an_aborted_block_reports_the_aborted_block(
    surface, trigger
) -> None:
    sql, params, _ = TRIGGERS[trigger]
    insert(surface, 1)
    assert fails_with(surface, "select 1/0") == "22012"
    assert fails_with(surface, sql, params) == "25P02", (
        "must fail as PostgreSQL does, not recover"
    )
    surface.rollback()
    assert rows_of(surface.dsn) == []
    assert surface.run(sql, params) == TRIGGERS[trigger][2]
    surface.commit()


# -- outside a block nothing changed -------------------------------------------------------------


@pytest.mark.parametrize("trigger", TRIGGERS)
@pytest.mark.parametrize("surface_name", ["sync_dbapi", "async_driver"])
def test_autocommit_connections_still_recover(dsn, trigger, surface_name) -> None:
    sql, params, expected = TRIGGERS[trigger]
    _observe(dsn, f"create table if not exists {TABLE}(a int primary key)")
    _observe(dsn, f"truncate {TABLE}")
    try:
        if surface_name == "sync_dbapi":
            conn = dbapi.connect(dsn)
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(f"insert into {TABLE} values (1)")
            cur.execute(sql, params)
            assert [tuple(r) for r in cur.fetchall()] == expected
            conn.close()
        else:
            loop = asyncio.new_event_loop()

            async def go():
                conn = await asyncapi.connect(dsn)
                conn.autocommit = True
                cur = conn.cursor()
                await cur.execute(f"insert into {TABLE} values (1)")
                await cur.execute(sql, params)
                assert [tuple(r) for r in await cur.fetchall()] == expected
                await conn.close()

            loop.run_until_complete(go())
            loop.close()
        assert rows_of(dsn) == [1]
    finally:
        _observe(dsn, f"drop table if exists {TABLE}")


# -- SQLAlchemy text() on both dialects ------------------------------------------------------------


def test_sqlalchemy_text_with_named_parameters_keeps_the_write(dsn) -> None:
    _observe(dsn, f"create table if not exists {TABLE}(a int primary key)")
    _observe(dsn, f"truncate {TABLE}")
    try:
        engine = create_engine(_sync_url(dsn), poolclass=NullPool)
        with engine.begin() as conn:
            conn.execute(text(f"insert into {TABLE} values (:a)"), {"a": 1})
            row = conn.execute(
                text("select jsonb_build_object(:k, :v)"), {"k": "k", "v": 5}
            ).one()
            assert row[0] == {"k": "5"}
        engine.dispose()
        assert rows_of(dsn) == [1]

        async def go():
            engine = create_async_engine(_async_url(dsn), poolclass=NullPool)
            async with engine.begin() as conn:
                await conn.execute(text(f"insert into {TABLE} values (:a)"), {"a": 2})
                result = await conn.execute(text("select :x is null"), {"x": None})
                assert result.one()[0] is True
            await engine.dispose()

        asyncio.run(go())
        assert rows_of(dsn) == [1, 2]
    finally:
        _observe(dsn, f"drop table if exists {TABLE}")


# -- the asyncio driver's pipeline and its transaction flag -------------------------------------


@pytest.fixture()
def async_conn(dsn):
    _observe(dsn, f"create table if not exists {TABLE}(a int primary key)")
    _observe(dsn, f"truncate {TABLE}")
    loop = asyncio.new_event_loop()
    conn = loop.run_until_complete(asyncapi.connect(dsn))

    def go(coro):
        return loop.run_until_complete(asyncio.wait_for(coro, 60))

    go.conn = conn
    try:
        yield go
    finally:
        go(conn.close())
        loop.close()
        _observe(dsn, f"drop table if exists {TABLE}")


def test_a_pipeline_needing_the_recovery_keeps_the_blocks_writes(
    async_conn, dsn
) -> None:
    go, conn = async_conn, async_conn.conn

    async def scenario():
        cur = conn.cursor()
        await cur.execute(f"insert into {TABLE} values (1)")
        results = await conn.pipeline(
            [
                ("select jsonb_build_object(%s, %s)", ("k", 5)),
                ("select %s is null", (None,)),
                (f"insert into {TABLE} values (%s)", (2,)),
            ]
        )
        assert [list(r.rows[0]) for r in results[:2]] == [[{"k": "5"}], [True]]
        await conn.commit()

    go(scenario())
    assert rows_of(dsn) == [1, 2]


def test_a_pipeline_that_opens_the_block_and_needs_the_recovery(
    async_conn, dsn
) -> None:
    go, conn = async_conn, async_conn.conn

    async def scenario():
        results = await conn.pipeline(
            [
                (f"insert into {TABLE} values (%s)", (1,)),
                ("select jsonb_build_object(%s, %s)", ("k", 5)),
            ]
        )
        assert list(results[1].rows[0]) == [{"k": "5"}]
        await conn.rollback()

    go(scenario())
    assert rows_of(dsn) == [], "the pipeline's statements were in one block"


def test_a_failing_statement_in_a_pipeline_aborts_the_block_as_postgresql_does(
    async_conn, dsn
) -> None:
    go, conn = async_conn, async_conn.conn

    async def scenario():
        cur = conn.cursor()
        await cur.execute(f"insert into {TABLE} values (1)")
        await cur.execute("savepoint sp")
        await cur.execute(f"insert into {TABLE} values (2)")
        with pytest.raises(dbapi.Error):
            await conn.pipeline(
                [
                    ("select jsonb_build_object(%s, %s)", ("k", 5)),
                    ("select a from txn_loss_nope where a = %s", (1,)),
                ]
            )
        with pytest.raises(dbapi.OperationalError):  # 25P02: the block is aborted
            await cur.execute("select 1")
        await cur.execute("rollback to savepoint sp")
        await cur.execute("select 1")
        await cur.execute(f"insert into {TABLE} values (3)")
        await conn.commit()

    go(scenario())
    assert rows_of(dsn) == [1, 3]


def test_a_statement_refused_before_the_wire_does_not_leave_a_phantom_block(
    async_conn, dsn
) -> None:
    go, conn = async_conn, async_conn.conn

    async def scenario():
        state = conn._state
        deep = b"[" * 200 + b"]" * 200
        with pytest.raises(dbapi.Error):
            # a parameter nested past the parser's limit: refused before any byte is sent
            await state.execute_pipeline_payload(
                b'[["insert into ' + TABLE.encode() + b' values ($1)", ' + deep + b"]]",
                [f"insert into {TABLE} values (1)"],
            )
        assert state.in_transaction is False, "no BEGIN went out: no block is open"
        cur = conn.cursor()
        await cur.execute(f"insert into {TABLE} values (2)")
        assert state.in_transaction is True
        await conn.rollback()

    go(scenario())
    assert rows_of(dsn) == [], "the insert was in a block, and is rolled back"


def _wide_pipeline(untyped_at: tuple[int, ...]) -> list[tuple[str, tuple]]:
    """40 distinct statements none of which the connection has prepared (more than the 30 a
    ``futures::join_all`` polls by waker), the ones at ``untyped_at`` needing the recovery."""
    statements = []
    for i in range(40):
        if i in untyped_at:
            statements.append(
                (f"select jsonb_build_object(%s, %s) /* {i} */", ("k", i))
            )
        else:
            statements.append((f"select %s::int + {i}", (1,)))
    return statements


@pytest.mark.parametrize("lazy", [False, True])
def test_a_wide_pipeline_in_a_block_recovers_and_keeps_the_write(dsn, lazy) -> None:
    """More than 30 unprepared statements in a block after a write, some of them untyped:
    the flight must neither hang nor take the block's write with it."""
    _observe(dsn, f"create table if not exists {TABLE}(a int primary key)")
    _observe(dsn, f"truncate {TABLE}")
    loop = asyncio.new_event_loop()
    try:

        async def scenario():
            conn = await asyncapi.connect(dsn, lazy_begin=lazy)
            cur = conn.cursor()
            await cur.execute(f"insert into {TABLE} values (1)")
            results = await conn.pipeline(_wide_pipeline((3, 17, 38)))
            assert len(results) == 40
            assert list(results[17].rows[0]) == [{"k": "17"}]
            assert list(results[0].rows[0]) == [1]
            assert list(results[39].rows[0]) == [40]
            await conn.commit()
            await conn.close()

        loop.run_until_complete(asyncio.wait_for(scenario(), 60))
        assert rows_of(dsn) == [1], "the commit lost the write made before the pipeline"
    finally:
        loop.close()
        _observe(dsn, f"drop table if exists {TABLE}")


@pytest.mark.parametrize("lazy", [False, True])
def test_a_wide_pipeline_that_opens_the_block_is_one_block_with_the_write(
    dsn, lazy
) -> None:
    _observe(dsn, f"create table if not exists {TABLE}(a int primary key)")
    _observe(dsn, f"truncate {TABLE}")
    loop = asyncio.new_event_loop()
    try:

        async def scenario():
            conn = await asyncapi.connect(dsn, lazy_begin=lazy)
            statements = _wide_pipeline((5, 30))
            statements.insert(0, (f"insert into {TABLE} values (%s)", (1,)))
            results = await conn.pipeline(statements)
            assert len(results) == 41
            assert list(results[31].rows[0]) == [{"k": "30"}]
            await conn.rollback()
            await conn.close()

        loop.run_until_complete(asyncio.wait_for(scenario(), 60))
        assert rows_of(dsn) == [], (
            "the pipeline's write was not inside the block it opened"
        )
    finally:
        loop.close()
        _observe(dsn, f"drop table if exists {TABLE}")


@pytest.mark.parametrize("surface_name", ["async_driver_lazy", "async_sqlalchemy_lazy"])
@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_lazy_block_reads_outside_any_block_until_its_first_write(
    dsn, surface_name, trigger
) -> None:
    """Under ``lazy_begin`` a plain SELECT opens no block, so the recovery of a SELECT before the
    first write is a ROLLBACK of nothing; the write opens the block and the recovery after it is
    guarded by the savepoint."""
    sql, params, expected = TRIGGERS[trigger]
    _observe(dsn, f"create table if not exists {TABLE}(a int primary key)")
    _observe(dsn, f"truncate {TABLE}")
    driver = SURFACES[surface_name](dsn)
    try:
        assert driver.run(sql, params) == expected  # outside any block
        insert(driver, 1)  # opens it
        assert driver.run(sql, params) == expected  # inside: behind a savepoint
        insert(driver, 2)
        driver.rollback()
        assert rows_of(dsn) == []
        insert(driver, 3)
        assert driver.run(sql, params) == expected
        driver.commit()
        assert rows_of(dsn) == [3]
    finally:
        driver.close()
        _observe(dsn, f"drop table if exists {TABLE}")
