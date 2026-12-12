"""A failure inside a loop callback must fail the futures that wait on it.

An application incident: the flight-size estimate of ``Orm._flush`` overflowed, the
exception died in the loop's callback (the loop logs it and carries on) and every
future of the batch waited for ever, after a minute or two at 1500 requests a second.
So every callback and handler of the new machinery is audited and each test here
makes one callee raise (monkeypatch) while calls are in flight, on asyncio and on
uvloop, under ``asyncio.wait_for`` guards: the calls fail promptly with a clear error
(never time out), and afterwards the ``Orm`` and its pool work again, the connection
whose state could not be known was dropped, the pool kept every slot and no backend
is left ``idle in transaction``.

The callbacks and what is injected:

* ``Orm._flush`` (``call_soon``): a NaN estimate, a failing flight dispatch;
* ``Orm._flight`` (task completing a batch of futures): a failing send, a failing
  error translation;
* the protocol: ``_after`` raising from ``data_received`` / ``buffer_updated`` (the
  inline resume of the reply), ``_io_result`` raising, ``ffi_conn_eof`` raising or
  silent in ``connection_lost``, the server's end of the stream without a FATAL
  (``eof_received``, a RST), a failing write, a failing render on the worker thread;
* ``_Reply.deliver`` (waiter callbacks run inline);
* the pool: ``peek_alive`` raising in ``_take`` / ``_acquire_conn`` / ``release``, a
  failing ``rollback`` in ``give_back``;
* the transaction: ``exec_nowait`` / ``commit`` raising at the end of the block;
* graph and pipeline completion: ``_failure`` / ``_apply_plan`` raising;
* the converters (native extension or Python): a result processor raising.
"""

import asyncio
import time
from urllib.parse import urlsplit, urlunsplit

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from chaos import ChaosProxy
from sqlalchemy import ForeignKey, Integer, String, create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column, relationship
from sqlalchemy.types import TypeDecorator

from pgflowrs import asyncapi, dbapi, graph
from pgflowrs.orm import Orm, OrmError, core

GUARD = 10.0  # seconds a call may take before the test says it hangs


class Base(DeclarativeBase):
    pass


class Boom(TypeDecorator):
    impl = String
    cache_ok = True

    def process_result_value(self, value, dialect):
        if value == "boom":
            raise ValueError("converter boom")
        return value


class Parent(Base):
    __tablename__ = "cb_parent"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    children = relationship("Child", back_populates="parent")


class Child(Base):
    __tablename__ = "cb_child"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("cb_parent.id"))
    label = mapped_column(Boom)
    parent = relationship("Parent", back_populates="children")


class Item(Base):
    __tablename__ = "cb_item"
    id = mapped_column(Integer, primary_key=True)
    label = mapped_column(String)
    note = mapped_column(Boom)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(
        dsn.replace("postgresql://", "postgresql+psycopg2://", 1),
        connect_args={"application_name": "oracle"},
    )
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO cb_parent VALUES (1, 'p1'), (2, 'p2')"))
        conn.execute(
            text(
                "INSERT INTO cb_child VALUES (1, 1, 'c1'), (2, 1, 'c2'), (3, 2, 'boom')"
            )
        )
        conn.execute(
            text(
                "INSERT INTO cb_item SELECT g, 'item' || g, 'note' || g "
                "FROM generate_series(1, 3000) g"
            )
        )
        conn.execute(text("UPDATE cb_item SET note = 'boom' WHERE id = 7"))
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def _pids(conn):
    cur = conn.cursor()
    cur.execute(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database() "
        "AND pid <> pg_backend_pid()"
    )
    return {row[0] for row in cur.fetchall()}


@pytest.fixture(autouse=True)
def _no_backend_outlives_its_test(dsn):
    """A backend a test left behind (a statement blocked on a lock, a sleep) must not
    count against the next test: those the test started are terminated."""
    conn = psycopg2.connect(dsn, application_name="oracle")
    conn.autocommit = True
    try:
        before = _pids(conn)
        yield
        cur = conn.cursor()
        for pid in _pids(conn) - before:
            cur.execute("SELECT pg_terminate_backend(%s)", (pid,))
    finally:
        conn.close()


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request, dsn, schema):
    def go(scenario, pool_size=2, url=None):
        async def main():
            engine = create_async_engine(url or _async_url(dsn), pool_size=pool_size)
            orm = Orm(engine)
            try:
                return await scenario(orm)
            finally:
                await orm.close()
                await engine.dispose()

        if request.param == "uvloop":
            uvloop = pytest.importorskip("uvloop")
            return uvloop.run(main())
        return asyncio.run(main())

    return go


def _backends(dsn, states=None):
    conn = psycopg2.connect(dsn, application_name="oracle")
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT state FROM pg_stat_activity WHERE datname = current_database() "
            "AND pid <> pg_backend_pid() AND application_name <> 'oracle'"
        )
        found = [row[0] for row in cur.fetchall()]
    finally:
        conn.close()
    return found


async def _quiet(dsn, limit, seconds=10.0):
    """Wait until at most ``limit`` backends are left, none idle in a transaction;
    returns what is left."""
    deadline = time.monotonic() + seconds
    while True:
        found = await asyncio.get_running_loop().run_in_executor(None, _backends, dsn)
        if len(found) <= limit and not any(
            state and state.startswith("idle in transaction") for state in found
        ):
            return found
        if time.monotonic() > deadline:
            return found
        await asyncio.sleep(0.05)


def _slots(orm, size):
    """The pool still has every slot: nothing is held and what it has is accounted."""
    pool = orm._pool
    assert pool._sem._value == size, (pool._sem._value, size)
    assert len(pool._all) <= size
    assert len(pool._idle._queue) == len(pool._all)


async def _works(orm):
    assert (await asyncio.wait_for(orm.get(Item, 1), GUARD)).label == "item1"


def _ids(n):
    """``n`` ids of ``cb_item`` whose rows convert (7's note is the converter's bomb)."""
    return [i for i in range(1, n + 2) if i != 7][:n]


def _gather_gets(orm, n=12):
    return asyncio.gather(*[orm.get(Item, i) for i in _ids(n)], return_exceptions=True)


# -- Orm._flush -----------------------------------------------------------------------------


@pytest.mark.parametrize("estimate", [float("nan"), float("inf"), -1.0, 0.0, 1e300])
def test_flush_repairs_an_unusable_estimate(run, estimate):
    """The estimate that overflowed in the incident (and any other number a bug could
    leave in it) neither fails a call nor strands one: it is replaced."""

    async def scenario(orm):
        await _works(orm)
        orm._service = estimate
        results = await asyncio.wait_for(_gather_gets(orm, 30), GUARD)
        assert [r.id for r in results] == _ids(30)
        assert orm._service == orm._service and 0 < orm._service < 100
        _slots(orm, 2)

    run(scenario)


def test_flush_failure_fails_the_batch_and_the_orm_recovers(run, monkeypatch):
    async def scenario(orm):
        await _works(orm)
        with monkeypatch.context() as patch:
            patch.setattr(core, "_MAX_FLIGHT", "not a number")  # min() raises TypeError
            results = await asyncio.wait_for(_gather_gets(orm), GUARD)
        failed = [r for r in results if isinstance(r, Exception)]
        assert failed, "the injected failure never reached a flush"
        assert all(isinstance(e, OrmError) for e in failed)
        assert all("flight failed" in str(e) for e in failed)
        # the first call ran alone (nothing was queued yet): it is not one of them
        assert len(failed) + sum(not isinstance(r, Exception) for r in results) == 12
        assert not orm._scheduled and not orm._queue
        await _works(orm)
        again = await asyncio.wait_for(_gather_gets(orm), GUARD)
        assert [r.id for r in again] == _ids(12)
        _slots(orm, 2)

    run(scenario)


def test_flush_failure_in_create_task_fails_the_flight(run, monkeypatch):
    async def scenario(orm):
        await _works(orm)

        def broken(self, batch):
            raise RuntimeError("no flight today")

        with monkeypatch.context() as patch:
            patch.setattr(core.Orm, "_flight", broken)
            results = await asyncio.wait_for(_gather_gets(orm), GUARD)
        assert any(isinstance(r, OrmError) for r in results)
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


def test_scheduling_failure_does_not_wedge_the_queue(run, monkeypatch):
    """``call_soon`` refusing must leave nothing queued and nothing scheduled."""

    async def scenario(orm):
        await _works(orm)
        loop = asyncio.get_running_loop()
        real = loop.call_soon
        armed = [True]

        def call_soon(callback, *args, **kwargs):
            if armed[0] and getattr(callback, "__name__", "") == "_flush":
                armed[0] = False
                raise RuntimeError("loop refuses")
            return real(callback, *args, **kwargs)

        monkeypatch.setattr(loop, "call_soon", call_soon)
        results = await asyncio.wait_for(_gather_gets(orm), GUARD)
        assert any(isinstance(r, RuntimeError) for r in results)
        monkeypatch.undo()
        again = await asyncio.wait_for(_gather_gets(orm), GUARD)
        assert [r.id for r in again] == _ids(12)
        assert not orm._queue

    run(scenario)


# -- Orm._flight ----------------------------------------------------------------------------


def test_flight_send_failure_fails_every_statement_of_it(run, monkeypatch):
    async def scenario(orm):
        await _works(orm)
        real = asyncapi._ConnState.execute_independent_payload
        calls = []

        async def broken(self, payload):
            calls.append(1)
            raise RuntimeError("send broke")

        monkeypatch.setattr(asyncapi._ConnState, "execute_independent_payload", broken)
        results = await asyncio.wait_for(_gather_gets(orm), GUARD)
        monkeypatch.setattr(asyncapi._ConnState, "execute_independent_payload", real)
        assert calls, "no flight was sent"
        failed = [r for r in results if isinstance(r, Exception)]
        assert failed and all(isinstance(e, OrmError) for e in failed), results
        assert all("send broke" in str(e) for e in failed)
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


def test_flight_error_translation_failure_still_resolves_every_future(run, monkeypatch):
    from pgflowrs.prepared import PreparedQuery

    async def scenario(orm):
        await _works(orm)

        async def broken(self, payload):
            raise dbapi.OperationalError("flight lost")

        def wrap(self, error, params):
            raise RuntimeError("cannot wrap")

        monkeypatch.setattr(asyncapi._ConnState, "execute_independent_payload", broken)
        monkeypatch.setattr(PreparedQuery, "_wrap", wrap)
        results = await asyncio.wait_for(_gather_gets(orm), GUARD)
        monkeypatch.undo()
        failed = [r for r in results if isinstance(r, Exception)]
        assert failed and all(isinstance(e, OrmError) for e in failed), results
        assert any("could not be built" in str(e) for e in failed)
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


# -- the protocol ---------------------------------------------------------------------------


def _fail_once_when_waiting(monkeypatch, name, exc=None):
    """Make ``_ConnState.<name>`` raise once, on a connection a statement waits on."""
    real = getattr(asyncapi._ConnState, name)
    fired = []

    def broken(self, *args, **kwargs):
        if self.fut is not None and not self.fut.done() and not fired:
            fired.append(self)
            raise exc or RuntimeError(f"injected into {name}")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(asyncapi._ConnState, name, broken)
    return fired


@pytest.mark.parametrize(
    ("name", "combined"),
    [("_after", True), ("_io_result", True), ("_after", False), ("_result", False)],
)
def test_failure_while_delivering_a_reply_fails_the_waiter_and_drops_the_connection(
    run, dsn, monkeypatch, name, combined
):
    monkeypatch.setattr(asyncapi, "_NO_COMBINED_CALLS", not combined)

    async def scenario(orm):
        await _works(orm)
        fired = _fail_once_when_waiting(monkeypatch, name)
        outcome = await asyncio.gather(
            asyncio.wait_for(orm.get(Item, 2), GUARD), return_exceptions=True
        )
        assert fired, "the injection point was never reached"
        (error,) = outcome
        assert isinstance(error, OrmError), error
        assert "injected" in str(error)
        assert fired[0].failed and not fired[0].peek_alive()
        monkeypatch.undo()
        await _works(orm)
        found = await _quiet(dsn, 1)
        assert len(found) <= 1, found
        _slots(orm, 2)

    run(scenario)


def test_failure_in_one_of_many_concurrent_replies_fails_only_that_waiter(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        await _works(orm)
        fired = _fail_once_when_waiting(monkeypatch, "_after")
        results = await asyncio.wait_for(_gather_gets(orm, 40), GUARD)
        monkeypatch.undo()
        assert fired
        failed = [r for r in results if isinstance(r, Exception)]
        assert failed and all(isinstance(e, OrmError) for e in failed)
        for index, result in enumerate(results):
            if not isinstance(result, Exception):
                assert result.id == _ids(40)[index]
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


def test_reply_failure_during_a_transaction_statement_aborts_the_transaction(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        await _works(orm)
        with pytest.raises(OrmError, match="injected"):
            async with orm.transaction() as tx:
                await tx.insert(Item, {"id": 9001, "label": "tx", "note": "n"})
                _fail_once_when_waiting(monkeypatch, "_after")
                await asyncio.wait_for(
                    tx.insert(Item, {"id": 9002, "label": "tx"}), GUARD
                )
        monkeypatch.undo()
        assert await asyncio.wait_for(orm.get(Item, 9001), GUARD) is None
        assert await asyncio.wait_for(orm.get(Item, 9002), GUARD) is None
        found = await _quiet(dsn, 2)
        assert not any("transaction" in (s or "") for s in found), found
        _slots(orm, 2)

    run(scenario)


class _Lib:
    """A connection's library with some entry points replaced."""

    def __init__(self, lib, **replaced):
        self._lib = lib
        self.__dict__.update(replaced)

    def __getattr__(self, name):
        return getattr(self._lib, name)


@pytest.mark.parametrize("eof", ["raises", "silent"])
def test_connection_lost_fails_the_waiter_whatever_the_engine_says(run, dsn, eof):
    """The transport goes away under a statement: its waiter is failed even when the
    engine's end-of-stream call raises or reports no result."""

    async def scenario(orm):
        conn = await asyncapi.connect(dsn)
        state = conn._state

        def broken(handle):
            raise RuntimeError("eof broke")

        state.lib = _Lib(
            state.lib, ffi_conn_eof=broken if eof == "raises" else lambda h: 0
        )
        cur = conn.cursor()
        waiter = asyncio.ensure_future(cur.execute("SELECT pg_sleep(30)"))
        await asyncio.sleep(0.2)
        assert not waiter.done()
        assert state.transport is not None
        state.transport.abort()
        with pytest.raises(dbapi.Error):
            await asyncio.wait_for(waiter, GUARD)
        assert not state.peek_alive() and not state.inflight
        await conn.close()
        await _works(orm)

    run(scenario)


@pytest.mark.parametrize("kind", ["fin", "reset"])
def test_server_end_of_stream_without_a_fatal_fails_the_waiter(run, dsn, kind):
    """The network drops the connection under a blocked statement (a FIN, so the
    protocol's ``eof_received`` runs, or a RST): the call fails and the pool opens a
    new connection."""
    parts = urlsplit(dsn)
    locker = psycopg2.connect(dsn)

    async def scenario(orm):
        await _works(orm)
        cur = locker.cursor()
        cur.execute("LOCK TABLE cb_item IN ACCESS EXCLUSIVE MODE")
        blocked = asyncio.ensure_future(orm.get(Item, 2))
        await asyncio.sleep(0.3)
        assert not blocked.done()
        proxy.kill_all(reset=kind == "reset")
        with pytest.raises(OrmError):
            await asyncio.wait_for(blocked, GUARD)
        locker.rollback()
        await _works(orm)
        _slots(orm, 1)

    with ChaosProxy(parts.hostname, parts.port) as proxy:
        netloc = f"{parts.username}:{parts.password}@127.0.0.1:{proxy.port}"
        url = urlunsplit(parts._replace(netloc=netloc)).replace(
            "postgresql://", "postgresql+pgflowrs_async://", 1
        )
        try:
            run(scenario, pool_size=1, url=url)
        finally:
            locker.rollback()
            locker.close()


def test_a_failing_write_fails_the_statement_and_drops_the_connection(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        await _works(orm)

        def broken(self):
            raise OSError("transport write broke")

        monkeypatch.setattr(asyncapi._ConnState, "_write_rest", broken)
        # a one-statement flight is written by the engine itself unless the transport
        # holds bytes: force the transport's path
        monkeypatch.setattr(asyncapi._ConnState, "_out_fd", lambda self: -1)
        with pytest.raises(OrmError, match="transport write broke"):
            await asyncio.wait_for(orm.get(Item, 3), GUARD)
        monkeypatch.undo()
        await _works(orm)
        found = await _quiet(dsn, 1)
        assert len(found) <= 1, found
        _slots(orm, 2)

    run(scenario)


def test_failing_render_on_the_worker_thread_fails_the_call(run, dsn, monkeypatch):
    async def scenario(orm):
        await _works(orm)

        def broken(lib, handle):
            raise RuntimeError("render broke")

        monkeypatch.setattr(asyncapi, "_render_copy", broken)
        asyncapi._IN_FLIGHT[0] = 1  # "other statements wait": big results are deferred
        try:
            with pytest.raises(OrmError, match="render broke"):
                await asyncio.wait_for(
                    orm.find(Item, columns=["id", "label"], limit=2000), GUARD
                )
        finally:
            asyncapi._IN_FLIGHT[0] = 0
        monkeypatch.undo()
        await _works(orm)
        rows = await asyncio.wait_for(
            orm.find(Item, columns=["id", "label"], limit=2000), GUARD
        )
        assert len(rows) == 2000
        found = await _quiet(dsn, 2)
        assert len(found) <= 2, found
        _slots(orm, 2)

    run(scenario)


def test_connect_callback_failure_fails_the_connect(run, dsn, monkeypatch):
    """``connection_made`` raising must not leave ``connect`` waiting for a session
    that never starts."""

    async def scenario(orm):
        def broken(self):
            raise RuntimeError("first write broke")

        monkeypatch.setattr(asyncapi._ConnState, "_flush", broken)
        with pytest.raises(dbapi.Error, match="first write broke"):
            await asyncio.wait_for(asyncapi.connect(dsn), GUARD)
        monkeypatch.undo()
        conn = await asyncio.wait_for(asyncapi.connect(dsn), GUARD)
        await conn.close()

    run(scenario)


# -- _Reply ---------------------------------------------------------------------------------


def test_reply_runs_every_waiter_callback_and_reports_the_one_that_raises(run):
    async def scenario(orm):
        loop = asyncio.get_running_loop()
        seen = []
        reported = []
        loop.set_exception_handler(lambda _loop, context: reported.append(context))
        reply = asyncapi._Reply(loop)

        def raising(fut):
            seen.append("raising")
            raise RuntimeError("waiter callback broke")

        reply.add_done_callback(raising)
        reply.add_done_callback(lambda fut: seen.append(fut.result()))
        reply.deliver(42)
        assert seen == ["raising", 42]
        assert len(reported) == 1 and "waiter callback broke" in str(
            reported[0]["exception"]
        )
        late = asyncapi._Reply(loop)
        late.set_result(1)
        with pytest.raises(asyncio.InvalidStateError):
            late.set_result(2)

    run(scenario)


def test_a_waiter_that_fails_when_resumed_does_not_disturb_the_connection(run):
    """The inline resume runs the waiter's code inside the protocol callback: what
    that code raises belongs to its task, not to the connection."""

    async def scenario(orm):
        async def waiter():
            await orm.get(Item, 4)
            raise RuntimeError("the caller's own bug")

        results = await asyncio.wait_for(
            asyncio.gather(*[waiter() for _ in range(10)], return_exceptions=True),
            GUARD,
        )
        assert all(isinstance(r, RuntimeError) and "own bug" in str(r) for r in results)
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


# -- the pool -------------------------------------------------------------------------------


def test_pool_survives_a_connection_that_cannot_say_whether_it_is_alive(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        await _works(orm)
        real = asyncapi._ConnState.peek_alive

        def broken(self):
            raise RuntimeError("peek broke")

        monkeypatch.setattr(asyncapi._ConnState, "peek_alive", broken)
        # every release finds a connection that cannot tell: it is dropped, the slot
        # comes back, the next call opens a new one
        for _ in range(4):
            assert (await asyncio.wait_for(orm.get(Item, 2), GUARD)).id == 2
        monkeypatch.setattr(asyncapi._ConnState, "peek_alive", real)
        await _works(orm)
        found = await _quiet(dsn, 2)
        assert len(found) <= 2, found
        _slots(orm, 2)

    run(scenario, pool_size=2)


def test_pool_full_of_unreadable_connections_does_not_hang(run, monkeypatch):
    async def scenario(orm):
        results = await asyncio.wait_for(_gather_gets(orm, 6), GUARD)
        assert all(not isinstance(r, Exception) for r in results)
        real = asyncapi._ConnState.peek_alive

        def broken(self):
            raise RuntimeError("peek broke")

        monkeypatch.setattr(asyncapi._ConnState, "peek_alive", broken)
        results = await asyncio.wait_for(_gather_gets(orm, 20), GUARD)
        monkeypatch.setattr(asyncapi._ConnState, "peek_alive", real)
        assert all(not isinstance(r, Exception) for r in results), results
        await _works(orm)
        _slots(orm, 1)

    run(scenario, pool_size=1)


def test_failing_rollback_on_giving_a_connection_back_does_not_lose_its_slot(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        await _works(orm)
        real = asyncapi._ConnState.exec_query

        async def leaves_a_transaction(self, *args, **kwargs):
            result = await real(self, *args, **kwargs)
            self.in_transaction = True
            return result

        async def broken(self):
            raise RuntimeError("rollback broke")

        monkeypatch.setattr(asyncapi._ConnState, "exec_query", leaves_a_transaction)
        monkeypatch.setattr(asyncapi.AsyncConnection, "rollback", broken)
        # the statement's result stands; the connection is dropped, its slot returned
        assert (await asyncio.wait_for(orm.get(Item, 2), GUARD)).id == 2
        assert (await asyncio.wait_for(orm.get(Item, 2), GUARD)).id == 2
        monkeypatch.undo()
        await _works(orm)
        found = await _quiet(dsn, 2)
        assert len(found) <= 2, found
        _slots(orm, 2)

    run(scenario)


def test_cancelled_rollback_on_giving_a_connection_back_does_not_lose_its_slot(
    run, monkeypatch
):
    async def scenario(orm):
        await _works(orm)
        real = asyncapi._ConnState.exec_query

        async def leaves_a_transaction(self, *args, **kwargs):
            result = await real(self, *args, **kwargs)
            self.in_transaction = True
            return result

        async def slow(self):
            await asyncio.sleep(30)

        monkeypatch.setattr(asyncapi._ConnState, "exec_query", leaves_a_transaction)
        monkeypatch.setattr(asyncapi.AsyncConnection, "rollback", slow)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(orm.get(Item, 2), 0.5)
        monkeypatch.undo()
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


# -- transactions ---------------------------------------------------------------------------


def test_rollback_without_waiting_failing_drops_the_connection(run, dsn, monkeypatch):
    async def scenario(orm):
        await _works(orm)

        def broken(self, sql):
            raise RuntimeError("nowait broke")

        with pytest.raises(KeyError, match="user's"):
            async with orm.transaction() as tx:
                await tx.insert(Item, {"id": 9100, "label": "tx", "note": "n"})
                monkeypatch.setattr(asyncapi._ConnState, "exec_nowait", broken)
                raise KeyError("user's")
        monkeypatch.undo()
        await _works(orm)
        assert await asyncio.wait_for(orm.get(Item, 9100), GUARD) is None
        found = await _quiet(dsn, 2)
        assert not any("transaction" in (s or "") for s in found), found
        _slots(orm, 2)

    run(scenario)


def test_commit_failing_raises_a_clear_error_and_leaves_no_transaction(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        await _works(orm)

        async def broken(self):
            raise RuntimeError("commit broke")

        with pytest.raises(OrmError, match="could not be ended"):
            async with orm.transaction() as tx:
                await tx.insert(Item, {"id": 9101, "label": "tx", "note": "n"})
                monkeypatch.setattr(asyncapi._ConnState, "commit", broken)
        monkeypatch.undo()
        assert await asyncio.wait_for(orm.get(Item, 9101), GUARD) is None
        found = await _quiet(dsn, 2)
        assert not any("transaction" in (s or "") for s in found), found
        _slots(orm, 2)

    run(scenario)


def test_commit_without_waiting_of_a_reader_failing_raises_a_clear_error(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        await _works(orm)

        def broken(self, sql):
            raise RuntimeError("nowait broke")

        with pytest.raises(OrmError, match="could not be ended"):
            async with orm.transaction() as tx:
                # a statement that opens the block but writes nothing the facade knows of
                await tx.update_where(Item, {"id": -1}, {"label": "x"})
                tx._wrote = False
                monkeypatch.setattr(asyncapi._ConnState, "exec_nowait", broken)
        monkeypatch.undo()
        await _works(orm)
        found = await _quiet(dsn, 2)
        assert not any("transaction" in (s or "") for s in found), found
        _slots(orm, 2)

    run(scenario)


def test_failure_entering_a_transaction_returns_the_slot(run, monkeypatch):
    async def scenario(orm):
        await _works(orm)

        def broken(self, value):
            raise RuntimeError("autocommit broke")

        monkeypatch.setattr(
            asyncapi.AsyncConnection, "autocommit", property(lambda s: False, broken)
        )
        with pytest.raises(RuntimeError, match="autocommit broke"):
            async with orm.transaction():
                pass
        monkeypatch.undo()
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


# -- graph and pipeline completion ----------------------------------------------------------


def test_graph_completion_failure_releases_the_connection(run, monkeypatch):
    async def scenario(orm):
        await _works(orm)

        def broken(self, envelope, sent):
            raise RuntimeError("graph completion broke")

        monkeypatch.setattr(graph.PreparedGraph, "_failure", broken)
        with pytest.raises(RuntimeError, match="graph completion broke"):
            await asyncio.wait_for(orm.find(Parent, load={"children": {}}), GUARD)
        monkeypatch.undo()
        parents = await asyncio.wait_for(
            orm.find(Parent, where={"id": 1}, load={"children": {}}), GUARD
        )
        assert [c.id for c in parents[0].children] == [1, 2]
        await _works(orm)
        _slots(orm, 2)

    run(scenario)


def test_graph_record_assembly_failure_is_the_callers_and_costs_nothing(
    run, monkeypatch
):
    async def scenario(orm):
        await _works(orm)

        def broken(self, entries):
            raise RuntimeError("assembly broke")

        monkeypatch.setattr(graph.PreparedGraph, "_records", broken)
        with pytest.raises(RuntimeError, match="assembly broke"):
            await asyncio.wait_for(
                orm.find(Parent, where={"id": 1}, load={"children": {}}), GUARD
            )
        monkeypatch.undo()
        parents = await asyncio.wait_for(
            orm.find(Parent, where={"id": 1}, load={"children": {}}), GUARD
        )
        assert [c.id for c in parents[0].children] == [1, 2]
        _slots(orm, 2)

    run(scenario)


def test_graph_in_a_transaction_after_a_completion_failure(run, monkeypatch):
    async def scenario(orm):
        async with orm.transaction() as tx:
            await tx.insert(Item, {"id": 9200, "label": "tx", "note": "n"})
            monkeypatch.setattr(
                graph.PreparedGraph,
                "_failure",
                lambda self, envelope, sent: (_ for _ in ()).throw(
                    RuntimeError("graph completion broke")
                ),
            )
            with pytest.raises(RuntimeError, match="graph completion broke"):
                await asyncio.wait_for(
                    tx.find(Parent, where={"id": 1}, load={"children": {}}), GUARD
                )
            monkeypatch.undo()
            await asyncio.wait_for(tx.insert(Item, {"id": 9201, "label": "tx"}), GUARD)
        assert (await orm.get(Item, 9200)).label == "tx"
        assert (await orm.get(Item, 9201)).label == "tx"
        await orm.delete(Item, 9200)
        await orm.delete(Item, 9201)
        _slots(orm, 2)

    run(scenario)


def test_pipeline_completion_failure_leaves_the_connection_usable(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        conn = await asyncapi.connect(dsn)

        def broken(rows, plan):
            raise RuntimeError("plan broke")

        monkeypatch.setattr(asyncapi, "_apply_plan", broken)
        with pytest.raises(RuntimeError, match="plan broke"):
            await asyncio.wait_for(
                conn.pipeline(
                    [("SELECT id, now() FROM cb_item WHERE id = %s", (1,))] * 3
                ),
                GUARD,
            )
        monkeypatch.undo()
        results = await asyncio.wait_for(
            conn.pipeline([("SELECT id FROM cb_item WHERE id = %s", (2,))]), GUARD
        )
        assert results[0].rows == [[2]] or results[0].rows == [(2,)]
        await conn.rollback()
        await conn.close()

    run(scenario)


def test_failure_sending_a_pipeline_fails_the_call_and_drops_the_connection(
    run, dsn, monkeypatch
):
    async def scenario(orm):
        conn = await asyncapi.connect(dsn)
        state = conn._state

        def broken(*args):
            raise RuntimeError("submit broke")

        state.lib = _Lib(state.lib, submit_pipeline_io=broken)
        with pytest.raises(dbapi.Error, match="submit broke"):
            await asyncio.wait_for(
                conn.pipeline([("SELECT id FROM cb_item WHERE id = %s", (2,))]), GUARD
            )
        assert not state.peek_alive()
        await conn.close()

    run(scenario)


# -- converters (native extension or Python) ------------------------------------------------


def test_a_converter_that_raises_is_the_callers_and_the_connection_goes_on(run):
    async def scenario(orm):
        await _works(orm)
        for _ in range(3):
            with pytest.raises(ValueError, match="converter boom"):
                await asyncio.wait_for(orm.get(Item, 7), GUARD)
            assert (await asyncio.wait_for(orm.get(Item, 8), GUARD)).note == "note8"
        with pytest.raises(ValueError, match="converter boom"):
            await asyncio.wait_for(orm.find(Item, where={"id": 7}), GUARD)
        rows = await asyncio.wait_for(
            orm.find(Item, where={"id": 8}, order_by=["id"]), GUARD
        )
        assert [r.id for r in rows] == [8]
        with pytest.raises(ValueError, match="converter boom"):
            await asyncio.wait_for(
                orm.find(Parent, where={"id": 2}, load={"children": {}}), GUARD
            )
        results = await asyncio.wait_for(
            asyncio.gather(
                *[orm.get(Item, 7 + i % 2) for i in range(20)], return_exceptions=True
            ),
            GUARD,
        )
        assert sum(isinstance(r, ValueError) for r in results) == 10
        # a failing converter after a reply leaves its connection reusable: no reconnects
        assert len(orm._pool._all) <= 2
        _slots(orm, 2)

    run(scenario)


def test_a_converter_that_raises_inside_a_transaction_does_not_end_it(run):
    async def scenario(orm):
        async with orm.transaction() as tx:
            await tx.insert(Item, {"id": 9300, "label": "tx", "note": "n"})
            with pytest.raises(ValueError, match="converter boom"):
                await asyncio.wait_for(tx.get(Item, 7), GUARD)
            await asyncio.wait_for(tx.insert(Item, {"id": 9301, "label": "tx"}), GUARD)
        assert (await orm.get(Item, 9300)).label == "tx"
        assert (await orm.get(Item, 9301)).label == "tx"
        await orm.delete(Item, 9300)
        await orm.delete(Item, 9301)
        _slots(orm, 2)

    run(scenario)


# -- nothing stays behind -------------------------------------------------------------------


def test_no_task_or_future_is_left_behind(run):
    async def scenario(orm):
        before = {t for t in asyncio.all_tasks() if not t.done()}
        await _works(orm)
        for _ in range(3):
            await asyncio.wait_for(_gather_gets(orm, 30), GUARD)
        await asyncio.sleep(0.05)
        after = {t for t in asyncio.all_tasks() if not t.done()}
        assert after <= before | {asyncio.current_task()}, after - before
        assert not orm._flights and not orm._queue and not orm._scheduled
        _slots(orm, 2)

    run(scenario)
