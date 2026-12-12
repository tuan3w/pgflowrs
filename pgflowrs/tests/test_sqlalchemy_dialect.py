"""The SQLAlchemy dialects (``postgresql+pgflowrs`` and ``postgresql+pgflowrs_async``).

Behaviour is checked through what an engine does with them: statement text, isolation
levels and autocommit against a live server, disconnect detection, pre-ping, the async
adapter's connection and cursor. Methods that only read a few attributes of the raw
connection are driven with a small fake of it.
"""

from __future__ import annotations

import asyncio
import collections
import decimal

import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import (  # noqa: E402
    BigInteger,
    Boolean,
    Float,
    Integer,
    Numeric,
    SmallInteger,
    String,
    bindparam,
    cast,
    select,
    text,
)
from sqlalchemy.engine import make_url  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402

import qa_support  # noqa: E402
from pgflowrs import asyncapi, dbapi, sqlalchemy_pgflowrs  # noqa: E402
from pgflowrs.sqlalchemy_pgflowrs import (  # noqa: E402
    PGDialect_pgflowrs,
    PGDialect_pgflowrs_async,
    _AsyncConnection,
    _AsyncCursor,
    _AsyncDBAPI,
    _DBAPIShim,
)


def sync_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs://", 1)


def async_url(dsn: str) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


class FakeCursor:
    def __init__(self, rows=None, fail: bool = False) -> None:
        self.rows = rows if rows is not None else [("serializable",)]
        self.fail = fail
        self.executed: list[str] = []
        self.closed = False

    def execute(self, sql: str) -> None:
        self.executed.append(sql)
        if self.fail:
            raise RuntimeError("boom")

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def close(self) -> None:
        self.closed = True


class FakeConn:
    def __init__(self, cursor: FakeCursor | None = None, **attrs) -> None:
        self.cur = cursor or FakeCursor()
        self.rolled_back = 0
        self.committed = 0
        self.autocommit = False
        self.in_transaction = False
        self.__dict__.update(attrs)

    def cursor(self) -> FakeCursor:
        return self.cur

    def rollback(self) -> None:
        self.rolled_back += 1

    def commit(self) -> None:
        self.committed += 1


# -- type binds ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("type_", "cast_to"),
    [(Integer, "INTEGER"), (SmallInteger, "SMALLINT"), (BigInteger, "BIGINT"), (Numeric, "NUMERIC"),
     (Float, "FLOAT"), (Boolean, "BOOLEAN"), (String, "VARCHAR")],
)
def test_binds_render_their_type_cast(type_, cast_to) -> None:
    """The cast types a parameter the server could not infer (avg(CASE ... $1 ...), jsonb_build_object($1))."""
    dialect = PGDialect_pgflowrs()
    sql = str(select(bindparam("x", 1, type_=type_())).compile(dialect=dialect))
    assert sql == f"SELECT %(x)s::{cast_to} AS anon_1"


# -- dialect configuration ---------------------------------------------------------------------


@pytest.mark.parametrize("dialect_class", [PGDialect_pgflowrs, PGDialect_pgflowrs_async])
def test_dialect_capabilities(dialect_class) -> None:
    d = dialect_class
    assert d.supports_statement_cache is True
    assert d.supports_server_side_cursors is True
    assert d.supports_sane_rowcount is True
    assert d.supports_sane_multi_rowcount is True
    assert d.default_paramstyle == "pyformat"
    assert d.driver == ("pgflowrs_async" if dialect_class is PGDialect_pgflowrs_async else "pgflowrs")


def test_import_dbapi_returns_the_driver_surface() -> None:
    shim = PGDialect_pgflowrs.import_dbapi()
    assert isinstance(shim, _DBAPIShim)
    assert shim.Error is dbapi.Error and shim.connect is dbapi.connect
    adapter = PGDialect_pgflowrs_async.import_dbapi()
    assert isinstance(adapter, _AsyncDBAPI)
    assert adapter.paramstyle == "pyformat"
    for name in ("Warning", "Error", "InterfaceError", "DatabaseError", "DataError", "OperationalError",
                 "IntegrityError", "InternalError", "ProgrammingError", "NotSupportedError"):
        assert getattr(adapter, name) is getattr(asyncapi, name), name


def test_dbapi_version_is_parsed_where_sqlalchemy_asks_for_it() -> None:
    """SQLAlchemy 2.1 calls retrieve_dbapi_version; 2.0 never does (no parser to call)."""
    parser = sqlalchemy_pgflowrs.parse_version_string
    sync = PGDialect_pgflowrs()
    async_ = PGDialect_pgflowrs_async()
    if parser is None:
        assert sync.retrieve_dbapi_version(sync.import_dbapi()) is None
        assert async_.retrieve_dbapi_version(async_.import_dbapi()) is None
    else:
        expected = parser(dbapi.__version__)
        assert sync.retrieve_dbapi_version(sync.import_dbapi()) == expected != None  # noqa: E711
        assert async_.retrieve_dbapi_version(async_.import_dbapi()) == expected


def test_lazy_begin_in_the_url_reaches_only_the_async_driver() -> None:
    url = make_url("postgresql+pgflowrs://u:p@h:5/d?lazy_begin=1&application_name=x")
    _, sync_opts = PGDialect_pgflowrs().create_connect_args(url)
    _, async_opts = PGDialect_pgflowrs_async().create_connect_args(url)
    assert sync_opts == {"host": "h", "database": "d", "user": "u", "password": "p", "port": 5, "application_name": "x"}
    assert async_opts == {**sync_opts, "lazy_begin": "1"}


def test_async_pool_class_is_the_asyncio_queue_pool() -> None:
    from sqlalchemy.pool import AsyncAdaptedQueuePool

    assert PGDialect_pgflowrs_async.get_pool_class(make_url("postgresql+pgflowrs_async://h/d")) is AsyncAdaptedQueuePool


# -- fake-connection methods -------------------------------------------------------------------------


def test_set_isolation_level_autocommit_only_flips_the_flag() -> None:
    d = PGDialect_pgflowrs()
    conn = FakeConn(autocommit=False)
    d.set_isolation_level(conn, "AUTOCOMMIT")
    assert conn.autocommit is True
    assert conn.cur.executed == [] and conn.committed == 0


@pytest.mark.parametrize("level", ["SERIALIZABLE", "READ COMMITTED", "REPEATABLE READ", "READ UNCOMMITTED"])
def test_set_isolation_level_sets_the_session_default(level: str) -> None:
    d = PGDialect_pgflowrs()
    conn = FakeConn(autocommit=True)
    d.set_isolation_level(conn, level)
    assert conn.autocommit is False
    assert conn.cur.executed == [f"SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {level}"]
    assert conn.cur.closed
    assert conn.committed == 1  # the SET must outlive the rollback the engine does after the checkout


def test_set_isolation_level_closes_its_cursor_on_error() -> None:
    conn = FakeConn(FakeCursor(fail=True))
    with pytest.raises(RuntimeError):
        PGDialect_pgflowrs().set_isolation_level(conn, "SERIALIZABLE")
    assert conn.cur.closed


def test_get_isolation_level() -> None:
    d = PGDialect_pgflowrs()
    assert d.get_isolation_level(FakeConn(autocommit=True)) == "AUTOCOMMIT"
    conn = FakeConn(FakeCursor([("repeatable read",)]))
    assert d.get_isolation_level(conn) == "REPEATABLE READ"
    assert conn.cur.executed == ["SHOW transaction isolation level"] and conn.cur.closed
    assert d.get_isolation_level(FakeConn(FakeCursor([]))) == "READ COMMITTED"
    assert d.get_default_isolation_level(FakeConn(FakeCursor([("read committed",)]))) == "READ COMMITTED"
    assert d.get_default_isolation_level(FakeConn(autocommit=True)) == "AUTOCOMMIT"


def test_isolation_level_values_include_autocommit() -> None:
    values = PGDialect_pgflowrs().get_isolation_level_values(None)
    assert set(values) == {"AUTOCOMMIT", "SERIALIZABLE", "READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ"}


def test_detect_autocommit_setting() -> None:
    d = PGDialect_pgflowrs()
    assert d.detect_autocommit_setting(FakeConn(autocommit=True)) is True
    assert d.detect_autocommit_setting(FakeConn(autocommit=False)) is False
    assert d.detect_autocommit_setting(FakeConn()) is False


def test_rollback_is_skipped_in_autocommit_only_when_asked() -> None:
    d = PGDialect_pgflowrs(skip_autocommit_rollback=True)
    conn = FakeConn(autocommit=True)
    d.do_rollback(conn)
    assert conn.rolled_back == 0
    for conn in (FakeConn(autocommit=False), FakeConn()):
        d.do_rollback(conn)
        assert conn.rolled_back == 1
    conn = FakeConn(autocommit=True)
    PGDialect_pgflowrs().do_rollback(conn)
    assert conn.rolled_back == 1  # the DBAPI's rollback is a no-op outside a transaction


def test_begin_sends_nothing() -> None:
    conn = FakeConn()
    assert PGDialect_pgflowrs().do_begin(conn) is None
    assert conn.cur.executed == []


@pytest.mark.parametrize(
    "message",
    ["connection closed", "the connection is closed", "terminating connection due to administrator command",
     "could not receive data from server", "server closed the connection unexpectedly", "SERVER CLOSED"],
)
def test_is_disconnect_recognises_a_dropped_connection(message: str) -> None:
    assert PGDialect_pgflowrs().is_disconnect(dbapi.OperationalError(message), None, None) is True


@pytest.mark.parametrize("message", ["syntax error at or near", "relation does not exist", ""])
def test_is_disconnect_ignores_other_errors(message: str) -> None:
    d = PGDialect_pgflowrs()
    assert d.is_disconnect(dbapi.ProgrammingError(message), None, None) is False
    assert d.is_disconnect(dbapi.ProgrammingError(message), FakeConn(_closed=False), None) is False
    assert d.is_disconnect(dbapi.ProgrammingError(message), FakeConn(), None) is False


def test_is_disconnect_on_a_closed_connection_or_a_foreign_error() -> None:
    d = PGDialect_pgflowrs()
    assert d.is_disconnect(ValueError("x"), FakeConn(_closed=True), None) is True
    assert d.is_disconnect(dbapi.ProgrammingError("x"), FakeConn(_closed=True), None) is True
    assert d.is_disconnect(ValueError("connection closed"), None, None) is False
    assert d.is_disconnect(ValueError("connection closed"), FakeConn(_closed=False), None) is False
    assert d.is_disconnect(KeyError("terminating connection"), FakeConn(), None) is False


def test_do_ping_runs_select_1_and_closes_the_cursor() -> None:
    conn = FakeConn()
    assert PGDialect_pgflowrs().do_ping(conn) is True
    assert conn.cur.executed == ["SELECT 1"] and conn.cur.closed
    broken = FakeConn(FakeCursor(fail=True))
    with pytest.raises(RuntimeError):
        PGDialect_pgflowrs().do_ping(broken)
    assert broken.cur.closed


class FakeState:
    def __init__(self, alive) -> None:
        self.alive = alive

    def peek_alive(self):
        return self.alive


def adapted(alive: bool) -> _AsyncConnection:
    connection = object.__new__(_AsyncConnection)
    connection._connection = type("C", (), {"_state": FakeState(alive)})()
    return connection


def test_async_ping_uses_the_socket_state_without_a_statement() -> None:
    conn = adapted(True)
    assert PGDialect_pgflowrs_async().do_ping(conn) is True


def test_async_ping_of_a_dead_socket_is_a_disconnect() -> None:
    dialect = PGDialect_pgflowrs_async()
    with pytest.raises(dbapi.InterfaceError, match="closed") as raised:
        dialect.do_ping(adapted(False))
    assert dialect.is_disconnect(raised.value, None, None)


def test_async_ping_goes_through_the_connections_ping() -> None:
    class Pinged:
        calls = 0

        def ping(self) -> None:
            self.calls += 1

    conn = Pinged()
    assert PGDialect_pgflowrs_async().do_ping(conn) is True
    assert conn.calls == 1


# -- the adapter's cursor -----------------------------------------------------------------------------


def test_adapter_cursor_has_no_next_result_set() -> None:
    with pytest.raises(NotImplementedError, match="multi-statement"):
        _AsyncCursor.nextset(None)


def test_adapter_cursor_close_drops_its_rows_and_closes_the_driver_cursor() -> None:
    closed = []
    cursor = object.__new__(_AsyncCursor)
    cursor._rows = collections.deque([1, 2, 3])
    cursor._cursor = type("D", (), {"_close_now": lambda self: closed.append(True)})()
    cursor.close()
    assert not cursor._rows and closed == [True]
    cursor._cursor = None
    cursor.close()  # nothing to close, nothing to raise


# -- live server, sync engine --------------------------------------------------------------------------


@pytest.fixture()
def engine(dsn: str):
    e = sa.create_engine(sync_url(dsn), pool_size=2)
    try:
        yield e
    finally:
        e.dispose()


def test_connect_starts_outside_autocommit(engine) -> None:
    with engine.connect() as conn:
        assert conn.connection.dbapi_connection.autocommit is False
        assert conn.get_isolation_level() == "READ COMMITTED"


@pytest.mark.parametrize("level", ["SERIALIZABLE", "REPEATABLE READ", "READ COMMITTED"])
def test_isolation_level_roundtrip(engine, level: str) -> None:
    with engine.connect().execution_options(isolation_level=level) as conn:
        assert conn.get_isolation_level() == level
        shown = conn.execute(text("SHOW transaction_isolation")).scalar()
        assert shown.upper() == level


def test_engine_level_isolation_is_in_force(dsn: str) -> None:
    """execution_options(isolation_level=...) and create_engine(isolation_level=...) had no
    effect: the SET ran inside the driver's implicit transaction and the reset rolled it back."""
    e = sa.create_engine(sync_url(dsn), isolation_level="REPEATABLE READ")
    try:
        with e.connect() as conn:
            assert conn.execute(text("SHOW transaction_isolation")).scalar() == "repeatable read"
            conn.commit()
            assert conn.execute(text("SHOW transaction_isolation")).scalar() == "repeatable read"
    finally:
        e.dispose()


def test_async_engine_isolation_is_in_force(dsn: str) -> None:
    async def go() -> list[str]:
        e = create_async_engine(async_url(dsn), isolation_level="SERIALIZABLE", pool_size=1)
        try:
            out = []
            for _ in range(2):  # the second checkout reuses the connection after the pool's reset
                async with e.connect() as conn:
                    out.append((await conn.execute(text("SHOW transaction_isolation"))).scalar())
            return out
        finally:
            await e.dispose()

    assert run(go()) == ["serializable", "serializable"]


def test_autocommit_commits_each_statement_and_plain_connections_roll_back(engine) -> None:
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS qa_dialect_ac"))
        conn.execute(text("CREATE TABLE qa_dialect_ac (i int)"))
    try:
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            assert conn.get_isolation_level() == "AUTOCOMMIT"
            assert conn.connection.dbapi_connection.autocommit is True
            conn.execute(text("INSERT INTO qa_dialect_ac VALUES (1)"))
        with engine.connect() as conn:
            conn.execute(text("INSERT INTO qa_dialect_ac VALUES (2)"))
            # no commit: the rollback at release must undo it
        with engine.connect() as conn:
            assert conn.execute(text("SELECT i FROM qa_dialect_ac ORDER BY i")).scalars().all() == [1]
            assert conn.connection.dbapi_connection.autocommit is False  # reset on return to the pool
    finally:
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS qa_dialect_ac"))


def test_statements_are_cached_and_streaming_is_accepted(engine) -> None:
    statement = select(cast(bindparam("v", 7), Integer))
    with engine.connect() as conn:
        first = conn.execute(statement)
        second = conn.execute(statement)
        assert first.context.cache_hit.name in ("CACHE_MISS", "CACHING_DISABLED", "NO_CACHE_KEY")
        assert second.context.cache_hit.name == "CACHE_HIT"
        rows = conn.execution_options(stream_results=True).execute(select(cast(bindparam("v", 3), Integer))).all()
        assert rows == [(3,)]


def test_pre_ping_and_disconnect_detection_on_a_terminated_backend(dsn: str) -> None:
    e = sa.create_engine(sync_url(dsn), pool_size=1, pool_pre_ping=True)
    try:
        with e.connect() as conn:
            pid = conn.execute(text("SELECT pg_backend_pid()")).scalar()
        with sa.create_engine(sync_url(dsn)).connect() as killer:
            killer.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
            killer.commit()
        import time

        time.sleep(0.3)
        with e.connect() as conn:  # pre-ping notices and replaces the dead connection
            assert conn.execute(text("SELECT pg_backend_pid()")).scalar() != pid
    finally:
        e.dispose()


def test_decimals_survive_a_bind_parameter_exactly(engine) -> None:
    """NUMERIC binds went through float (supports_native_decimal was False): 1.1234567890123456789 -> ...4570000."""
    value = decimal.Decimal("1.12345678901234567890")
    with engine.connect() as conn:
        got = conn.execute(select(cast(bindparam("x", value), Numeric(40, 20)))).scalar()
    assert got == value and str(got) == str(value)


# -- live server, async engine ---------------------------------------------------------------------------


def run(coro):
    return qa_support.run(coro, timeout=60)


def test_async_adapter_connection_and_commit_rollback_only_when_needed(dsn: str, monkeypatch) -> None:
    from sqlalchemy.connectors.asyncio import AsyncAdapt_dbapi_connection

    calls: list[str] = []
    real_commit, real_rollback = AsyncAdapt_dbapi_connection.commit, AsyncAdapt_dbapi_connection.rollback
    monkeypatch.setattr(AsyncAdapt_dbapi_connection, "commit", lambda self: (calls.append("commit"), real_commit(self))[1])
    monkeypatch.setattr(AsyncAdapt_dbapi_connection, "rollback", lambda self: (calls.append("rollback"), real_rollback(self))[1])

    async def go() -> None:
        engine = create_async_engine(async_url(dsn), pool_size=1)
        try:
            async with engine.connect() as conn:
                raw = (await conn.get_raw_connection()).dbapi_connection
                assert raw.autocommit is False
                assert raw._connection._state.in_transaction is False
                calls.clear()  # the dialect's first-connect initialisation ends its own transaction

                def idle(sync_conn) -> None:
                    adapted = sync_conn.connection.dbapi_connection
                    adapted.commit()
                    adapted.rollback()

                await conn.run_sync(idle)
                assert calls == []  # nothing to end: no round trip

                await conn.execute(text("CREATE TEMP TABLE qa_dialect_t (i int)"))
                assert raw._connection._state.in_transaction is True
                await conn.run_sync(lambda sync_conn: sync_conn.connection.dbapi_connection.commit())
                assert calls == ["commit"]
                await conn.execute(text("INSERT INTO qa_dialect_t VALUES (1)"))
                await conn.run_sync(lambda sync_conn: sync_conn.connection.dbapi_connection.rollback())
                assert calls == ["commit", "rollback"]
        finally:
            await engine.dispose()

    run(go())


def test_async_connect_passes_creator_arguments_and_wraps_the_connection(dsn: str) -> None:
    from sqlalchemy.util.concurrency import greenlet_spawn

    seen = {}

    def creator(*args, **kwargs):
        seen["args"], seen["kwargs"] = args, kwargs
        return asyncapi.connect(dsn)

    async def go() -> None:
        adapter = PGDialect_pgflowrs_async.import_dbapi()
        adapted = await greenlet_spawn(adapter.connect, 1, "x", async_creator_fn=creator, k="v")
        try:
            assert seen == {"args": (1, "x"), "kwargs": {"k": "v"}}
            assert adapted.autocommit is False
            assert adapted._connection._closed is False
            adapted._terminate_force_close()
            assert adapted._connection._closed is True
            assert adapted._connection._state.closed is True
            assert adapted._connection._state.handle is None  # the engine's handle is freed, not left to the gc
        finally:
            await adapted._terminate_graceful_close()

    run(go())


def test_async_dialect_connect_marks_the_adapted_connection(dsn: str) -> None:
    from sqlalchemy.util.concurrency import greenlet_spawn

    async def go() -> None:
        e = create_async_engine(async_url(dsn))
        try:
            dialect = e.sync_engine.dialect
            conn = await greenlet_spawn(dialect.connect, **dialect.create_connect_args(e.sync_engine.url)[1])
            try:
                assert conn.autocommit is False
            finally:
                await conn._terminate_graceful_close()
        finally:
            await e.dispose()

    run(go())


def test_async_engine_ping_follows_the_socket(dsn: str) -> None:
    async def go() -> None:
        e = create_async_engine(async_url(dsn), pool_size=1)
        try:
            async with e.connect() as conn:
                raw = (await conn.get_raw_connection()).dbapi_connection
                dialect = e.sync_engine.dialect
                assert dialect.do_ping(raw) is True
                raw._connection._state.failed = True
                with pytest.raises(dbapi.InterfaceError, match="closed"):
                    dialect.do_ping(raw)
                raw._connection._state.failed = False
        finally:
            await e.dispose()

    run(go())


def test_async_engine_round_trip_and_lazy_begin_option(dsn: str) -> None:
    async def go() -> list:
        e = create_async_engine(async_url(dsn) + "?lazy_begin=1", pool_size=1)
        try:
            async with e.connect() as conn:
                raw = (await conn.get_raw_connection()).dbapi_connection
                assert raw._connection._state.lazy_begin is True
                rows = (await conn.execute(select(cast(bindparam("a", 2), Integer) + 1))).all()
                assert raw._connection._state.in_transaction is False  # a plain SELECT stays out of the block
                return rows
        finally:
            await e.dispose()

    assert run(go()) == [(3,)]


def test_asyncio_loop_is_free_while_a_statement_runs(dsn: str) -> None:
    async def go() -> int:
        e = create_async_engine(async_url(dsn), pool_size=1)
        ticks = 0

        async def ticker() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1

        task = asyncio.ensure_future(ticker())
        try:
            async with e.connect() as conn:
                await conn.execute(text("SELECT pg_sleep(0.3)"))
        finally:
            task.cancel()
            await e.dispose()
        return ticks

    assert run(go()) >= 10
