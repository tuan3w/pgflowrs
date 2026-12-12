"""``pgflowrs.asyncapi``: cursor, connection, pool and the protocol state, one behaviour at a time.

The live tests run against a server; the ``_ConnState`` tests drive the asyncio protocol
callbacks with a fake engine library, so every status bit, failure path and close order is
exercised without a socket.
"""

from __future__ import annotations

import asyncio
import ctypes
import socket

import pytest

import qa_support
from chaos import ChaosProxy
from pgflowrs import asyncapi
from pgflowrs.asyncapi import (
    AsyncConnection,
    AsyncCursor,
    DatabaseError,
    InterfaceError,
    Pool,
    _ConnState,
)

run = qa_support.run


async def _connect(dsn: str, **kwargs) -> AsyncConnection:
    return await asyncapi.connect(dsn, **kwargs)


def live(fn):
    """A test body ``async def fn(conn)`` run on a fresh connection to the test database."""

    def test(dsn: str) -> None:
        async def go():
            conn = await _connect(dsn)
            try:
                return await fn(conn)
            finally:
                await conn.close()

        run(go())

    test.__name__ = fn.__name__
    return test


# -- cursor -------------------------------------------------------------------------------------


@live
async def test_a_new_cursor_is_empty(conn) -> None:
    cur = conn.cursor()
    assert cur.description is None and cur.rowcount == -1
    assert cur.arraysize == 1 and cur.lastrowid is None
    assert await cur.fetchone() is None and await cur.fetchall() == [] and await cur.fetchmany() == []
    assert cur.setinputsizes([1]) is None and cur.setoutputsize(10) is None and cur.setoutputsize(10, 1) is None


@live
async def test_execute_describes_rows_and_counts_them(conn) -> None:
    cur = conn.cursor()
    assert await cur.execute("SELECT g, g::text AS t FROM generate_series(1, 3) g") is cur
    assert [d[0] for d in cur.description] == ["g", "t"] and all(len(d) == 7 for d in cur.description)
    assert [d[1] for d in cur.description] == [23, 25]
    assert cur.rowcount == 3
    await cur.execute("SELECT")
    assert cur.description is None or cur.description == []


@live
async def test_dml_reports_affected_rows_and_no_description(conn) -> None:
    cur = conn.cursor()
    await cur.execute("CREATE TEMP TABLE qa_ad (i int, v text)")
    assert cur.description is None
    await cur.execute("INSERT INTO qa_ad SELECT g, 'x' FROM generate_series(1, 5) g")
    assert cur.rowcount == 5 and cur.description is None
    await cur.execute("UPDATE qa_ad SET v = 'y' WHERE i > %s", (3,))
    assert cur.rowcount == 2
    await cur.execute("DELETE FROM qa_ad WHERE i = -1")
    assert cur.rowcount == 0
    assert await cur.fetchone() is None
    await conn.rollback()


@live
async def test_fetch_methods_page_through_the_result(conn) -> None:
    cur = conn.cursor()
    await cur.execute("SELECT g FROM generate_series(1, 10) g")
    assert await cur.fetchone() == [1]
    assert await cur.fetchmany() == [[2]]  # arraysize 1
    assert await cur.fetchmany(3) == [[3], [4], [5]]
    cur.arraysize = 2
    assert await cur.fetchmany() == [[6], [7]]
    assert await cur.fetchmany(0) == []
    assert await cur.fetchall() == [[8], [9], [10]]
    assert await cur.fetchone() is None and await cur.fetchmany(5) == [] and await cur.fetchall() == []
    await cur.execute("SELECT g FROM generate_series(1, 3) g")  # execute rewinds
    assert await cur.fetchmany(100) == [[1], [2], [3]]
    await cur.execute("SELECT g FROM generate_series(1, 3) g")
    assert [row async for row in cur] == [[1], [2], [3]]
    await cur.execute("SELECT g FROM generate_series(1, 3) g")
    await cur.fetchone()
    assert await cur.fetchall() == [[2], [3]]


@live
async def test_a_closed_cursor_refuses_everything_but_leaves_the_connection(conn) -> None:
    cur = conn.cursor()
    await cur.execute("SELECT 1")
    await cur.close()
    for call in (cur.execute("SELECT 1"), cur.executemany("SELECT 1", [()]), cur.fetchone(), cur.fetchmany(), cur.fetchall()):
        with pytest.raises(InterfaceError, match="cursor is closed"):
            await call
    assert cur._rows == []
    other = conn.cursor()
    await other.execute("SELECT 2")
    assert await other.fetchone() == [2]
    async with conn.cursor() as ctx:
        assert isinstance(ctx, AsyncCursor)
        await ctx.execute("SELECT 3")
    assert ctx._closed is True
    with pytest.raises(InterfaceError):
        await ctx.fetchone()


@live
async def test_executemany_batches_inserts_and_loops_for_the_rest(conn) -> None:
    cur = conn.cursor()
    await cur.execute("CREATE TEMP TABLE qa_em (i int, v text)")
    assert await cur.executemany("INSERT INTO qa_em VALUES (%s, %s)", []) is cur
    assert cur.rowcount == 0
    await cur.executemany("INSERT INTO qa_em VALUES (%s, %s)", [(i, f"v{i}") for i in range(20)])
    assert cur.rowcount == 20 and cur.description is None and await cur.fetchone() is None
    # not batchable: UPDATE, one statement per row; the total counts only affected rows
    await cur.executemany("UPDATE qa_em SET v = %s WHERE i = %s", [("a", 1), ("b", 2), ("c", 999), ("d", 3)])
    assert cur.rowcount == 3
    # mixed shapes cannot be batched either
    await cur.executemany("INSERT INTO qa_em VALUES (%(i)s, %(v)s)", [{"i": 100, "v": "n"}, {"i": 101, "v": "m"}])
    assert cur.rowcount == 2
    await cur.execute("SELECT count(*), sum(i) FROM qa_em")
    assert await cur.fetchone() == [22, sum(range(20)) + 201]
    with pytest.raises(InterfaceError, match="expected 1 parameters, got 2"):
        await cur.executemany("UPDATE qa_em SET i = i WHERE i = %s", [(1,), (2, 3)])
    await conn.rollback()


@live
async def test_executemany_runs_a_row_failure_after_the_earlier_rows(conn) -> None:
    cur = conn.cursor()
    await cur.execute("CREATE TEMP TABLE qa_emf (i int PRIMARY KEY)")
    with pytest.raises(asyncapi.IntegrityError):
        await cur.executemany("INSERT INTO qa_emf VALUES (%s)", [(1,), (1,)])
    await conn.rollback()


@live
async def test_non_json_engine_output_is_an_interface_error_with_a_prefix(conn) -> None:
    state = conn._state
    long = b"x" * 500
    with pytest.raises(InterfaceError) as info:
        state._parse(long)
    assert str(info.value) == f"engine returned non-JSON: {('x' * 200)!r}"
    assert state._parse(b'{"rows": 1}') == {"rows": 1}
    assert state._parse(b"[1]") == {}
    with pytest.raises(asyncapi.ProgrammingError):
        state._parse(b'{"error": {"message": "m", "sqlstate": "42601"}}')


# -- connection ----------------------------------------------------------------------------------


def test_a_closed_connection_refuses_everything(dsn: str) -> None:
    async def go() -> None:
        conn = await _connect(dsn)
        await conn.close()
        await conn.close()  # idempotent
        for call in (conn.commit(), conn.rollback()):
            with pytest.raises(InterfaceError, match="connection is closed"):
                await call
        with pytest.raises(InterfaceError, match="connection is closed"):
            conn.cursor()
        cur_conn = await _connect(dsn)
        cur = cur_conn.cursor()
        await cur_conn.close()
        with pytest.raises(InterfaceError, match="connection is closed"):
            await cur.execute("SELECT 1")

    run(go())


def test_context_manager_closes_the_connection(dsn: str) -> None:
    async def go() -> None:
        async with await _connect(dsn) as conn:
            assert isinstance(conn, AsyncConnection)
            cur = conn.cursor()
            await cur.execute("SELECT 1")
        assert conn._closed is True and conn._state.closed is True and conn._state.handle is None

    run(go())


def test_close_rolls_back_an_open_transaction(dsn: str) -> None:
    async def go() -> list:
        conn = await _connect(dsn)
        cur = conn.cursor()
        await cur.execute("CREATE TABLE IF NOT EXISTS qa_ad_close (i int)")
        await conn.commit()
        try:
            await cur.execute("INSERT INTO qa_ad_close VALUES (1)")
            assert conn._state.in_transaction is True
            await conn.close()
            assert conn._state.in_transaction is False
            other = await _connect(dsn)
            try:
                c = other.cursor()
                await c.execute("SELECT count(*) FROM qa_ad_close")
                return await c.fetchone()
            finally:
                c2 = other.cursor()
                await c2.execute("DROP TABLE qa_ad_close")
                await other.commit()
                await other.close()
        finally:
            await conn.close()

    assert run(go()) == [0]


def test_commit_and_rollback_only_talk_inside_a_transaction(dsn: str, monkeypatch) -> None:
    async def go() -> list:
        conn = await _connect(dsn)
        try:
            sent = []
            real = _ConnState.exec_query

            async def spy(self, sql, params, begin=False, many=False):
                sent.append(sql)
                return await real(self, sql, params, begin, many)

            monkeypatch.setattr(_ConnState, "exec_query", spy)
            await conn.commit()
            await conn.rollback()
            assert sent == []
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            assert conn._state.in_transaction is True
            await conn.commit()
            assert sent[-1] == "COMMIT" and conn._state.in_transaction is False
            await cur.execute("SELECT 1")
            await conn.rollback()
            assert sent[-1] == "ROLLBACK" and conn._state.in_transaction is False
            return sent
        finally:
            await conn.close()

    sent = [x.decode() if isinstance(x, bytes) else x for x in run(go())]
    assert sent == ["SELECT 1", "COMMIT", "SELECT 1", "ROLLBACK"]


@pytest.mark.parametrize(
    "override",
    ["none", "credentials", "host", "port", "database", "sslmode"],
)
def test_connect_builds_its_dsn_from_the_url_and_the_components(dsn: str, monkeypatch, override) -> None:
    from urllib.parse import urlparse

    from pgflowrs import dbapi

    url = urlparse(dsn)
    overrides = {
        "none": {},
        "credentials": {"user": url.username, "password": url.password},
        "host": {"host": url.hostname},
        "port": {"port": url.port},
        "database": {"database": url.path.lstrip("/")},
        "sslmode": {"sslmode": "disable"},
    }[override]
    seen = []
    real = asyncapi.AsyncConnection._connect.__func__

    async def spy(cls, dsn_, *rest):
        seen.append(dsn_)
        return await real(cls, dsn_, *rest)

    monkeypatch.setattr(asyncapi.AsyncConnection, "_connect", classmethod(spy))

    async def go() -> None:
        conn = await asyncapi.connect(dsn, **overrides)
        await conn.close()

    run(go())
    # what the engine is given is the canonical rendering of the URL with the overrides
    assert len(seen) == 1 and seen[0].startswith("postgresql://")
    assert dbapi._parse_dsn(seen[0]).hosts == dbapi._parse_dsn(dsn).hosts
    assert dbapi._parse_dsn(seen[0]).dbname == url.path.lstrip("/")
    assert "ssl" not in seen[0]


def test_connect_options_reach_the_connection(dsn: str) -> None:
    async def go() -> list:
        conn = await asyncapi.connect(
            dsn, lazy_begin="yes", server_settings={"application_name": "qa_opts"}
        )
        try:
            cur = conn.cursor()
            await cur.execute("SHOW application_name")
            name = (await cur.fetchone())[0]
            return [conn._state.lazy_begin, conn._state.isolated, name]
        finally:
            await conn.close()

    assert run(go()) == [True, False, "qa_opts"]
    assert run(_lazy_flag(dsn, None)) is False
    assert run(_lazy_flag(dsn, "0")) is False
    assert run(_lazy_flag(dsn, "1")) is True


async def _lazy_flag(dsn: str, value) -> bool:
    conn = await asyncapi.connect(dsn, **({} if value is None else {"lazy_begin": value}))
    try:
        return conn._state.lazy_begin
    finally:
        await conn.close()


def test_connect_failures_are_database_errors(dsn: str) -> None:
    async def go() -> None:
        with pytest.raises(DatabaseError, match=r"^connect:"):
            await asyncapi.connect("postgresql://pgflowrs:pgflowrs@127.0.0.1:1/none")
        with pytest.raises(DatabaseError):
            await asyncapi.connect(dsn.rsplit("/", 1)[0] + "/qa_no_such_database_zz")

    run(go())


@pytest.mark.xfail(
    strict=True, run=False,
    reason="OPEN BUG: connect_timeout only bounds the TCP connect (_open_transport wraps `opening`, not "
    "`await state.connected`), so a server that accepts and then goes silent hangs connect() forever",
)
def test_connect_timeout_expires_instead_of_waiting(dsn: str) -> None:
    from urllib.parse import urlsplit

    parts = urlsplit(dsn)
    proxy = ChaosProxy(parts.hostname or "127.0.0.1", parts.port or 5432).start()
    try:
        proxy.pause()
        target = f"postgresql://{parts.netloc.rpartition('@')[0]}@127.0.0.1:{proxy.port}{parts.path}?connect_timeout=1"

        async def go() -> float:
            loop = asyncio.get_running_loop()
            start = loop.time()
            with pytest.raises(DatabaseError, match="connect: timeout expired"):
                await asyncio.wait_for(asyncapi.connect(target), 20)
            return loop.time() - start

        took = run(go())
        assert 0.8 < took < 6, took
    finally:
        proxy.stop()


# -- pool ----------------------------------------------------------------------------------------------


def test_pool_validation_and_defaults(dsn: str) -> None:
    with pytest.raises(ValueError, match="max_size must be >= 1"):
        Pool(dsn, max_size=0)
    pool = Pool(dsn)
    assert pool._max_size == 10 and pool._server_settings is None and pool._lazy_begin is False
    assert pool._dsn == dsn and pool._closed is False and isinstance(pool._closing, set)
    p = asyncapi.create_pool(dsn)
    assert p._max_size == 10 and p._server_settings is None and p._lazy_begin is False and p._dsn == dsn
    p = asyncapi.create_pool(dsn, max_size=3, server_settings={"a": "b"}, lazy_begin=True)
    assert (p._max_size, p._server_settings, p._lazy_begin) == (3, {"a": "b"}, True)
    p = asyncapi.create_pool(dsn, lazy_begin="1")
    assert p._lazy_begin is True
    p = asyncapi.create_pool(host="h", port=7, user="u", password="p", database="d")
    assert p._dsn == "postgresql://u:p@h:7/d"
    # the TLS parameters are the driver's own (the engine's parser knows none of them but
    # sslmode): they configure the pool's connections and never reach the DSN of the engine
    p = asyncapi.create_pool(dsn, sslmode="disable")
    assert "sslmode" not in p._dsn and "lazy_begin" not in p._dsn and p._tls is None
    p = asyncapi.create_pool(dsn, sslmode="verify-full", sslrootcert="/ca.pem")
    assert "ssl" not in p._dsn.partition("?")[2] and p._tls.mode == "verify-full"


@pytest.mark.xfail(
    strict=True,
    reason="OPEN BUG: Pool.release of a connection that is already idle puts it in the queue again "
    "(QueueFull at max_size, otherwise one connection handed to two users); discard of an idle "
    "connection releases a semaphore slot it does not hold",
)
def test_pool_hands_out_live_connections_and_keeps_its_accounts(dsn: str) -> None:
    async def go() -> list:
        pool = Pool(dsn, max_size=2)
        out = []
        try:
            a = await pool.acquire()
            b = await pool.acquire()
            out.append((len(pool._all), pool._sem._value, pool._idle.qsize()))
            pool.release(a)
            out.append((pool._sem._value, pool._idle.qsize()))
            c = await pool.acquire()
            out.append(c is a)  # the released one comes back
            pool.release(c)
            pool.release(c)  # a second release of an idle connection is not a second return
            pool.release(b)
            out.append((pool._sem._value, pool._idle.qsize()))
            # a foreign connection is not the pool's to take
            foreign = await _connect(dsn)
            try:
                pool.release(foreign)
                out.append((pool._sem._value, pool._idle.qsize()))
            finally:
                await foreign.close()
            return out
        finally:
            await pool.close()

    out = run(go())
    assert out[0] == (2, 0, 0)
    assert out[1] == (1, 1)
    assert out[2] is True
    assert out[3][0] == 2 and out[3][1] == 2
    assert out[4] == out[3]


def test_pool_context_forms_and_close(dsn: str) -> None:
    async def go() -> list:
        out = []
        async with Pool(dsn, max_size=1) as pool:
            handle = pool.acquire()
            async with handle as conn:
                cur = conn.cursor()
                await cur.execute("SELECT 41 + 1")
                out.append(await cur.fetchone())
                await conn.rollback()
            out.append(handle._conn is None)
            out.append((pool._sem._value, pool._idle.qsize()))
            async with pool.acquire() as again:
                out.append(again is conn)
            await asyncio.wait_for(pool.close(), 10)  # idempotent
        out.append(pool._closed)
        with pytest.raises(InterfaceError, match="pool is closed"):
            await pool.acquire()
        out.append(conn._closed)
        return out

    assert run(go()) == [[42], True, (1, 1), True, True, True]


def test_pool_replaces_dead_connections_and_discard_is_single(dsn: str) -> None:
    async def go() -> list:
        pool = Pool(dsn, max_size=1)
        out = []
        try:
            async with pool.acquire() as conn:
                pass
            conn._state.failed = True  # the server went away while it was idle
            async with pool.acquire() as fresh:
                out.append(fresh is not conn)
                cur = fresh.cursor()
                await cur.execute("SELECT 1")
                await fresh.rollback()
            out.append(conn in pool._all)
            out.append((len(pool._all), pool._sem._value))
            # a dead connection returned by its user is dropped, not queued
            async with pool.acquire() as victim:
                victim._state.failed = True
            await asyncio.sleep(0.05)
            out.append((len(pool._all), pool._sem._value, pool._idle.qsize(), len(pool._closing)))
            # discard, then the context's own release, is one return
            async with pool.acquire() as c2:
                await pool.discard(c2)
                await pool.discard(c2)
            out.append((len(pool._all), pool._sem._value, pool._idle.qsize()))
            async with pool.acquire() as c3:
                out.append(c3 is not c2 and not c3._closed)
            return out
        finally:
            await pool.close()

    assert run(go()) == [True, False, (1, 1), (0, 1, 0, 0), (0, 1, 0), True]


def test_pool_blocks_at_its_maximum_until_a_release(dsn: str) -> None:
    async def go() -> list:
        pool = Pool(dsn, max_size=1)
        order = []
        try:
            first = await pool.acquire()

            async def second() -> None:
                async with pool.acquire() as conn:
                    order.append(("second", conn is first))

            task = asyncio.ensure_future(second())
            await asyncio.sleep(0.1)
            order.append(("waiting", task.done()))
            pool.release(first)
            await asyncio.wait_for(task, 10)
            return order
        finally:
            await pool.close()

    assert run(go()) == [("waiting", False), ("second", True)]


# -- the protocol state against a fake engine ----------------------------------------------------------


class FakeLib:
    """The slice of the engine's C interface ``_ConnState`` calls."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.out = b""
        self.result = b"{}"
        self.failure = b""
        self.feed_status = 0
        self.eof_status = 0
        self.feed_error: Exception | None = None
        self._keep: list = []

    def _publish(self, data: bytes, size_ref) -> int:
        buf = ctypes.create_string_buffer(data)
        self._keep.append(buf)
        size_ref._obj.value = len(data)
        return ctypes.addressof(buf)

    def ffi_conn_out(self, handle, size_ref):
        data, self.out = self.out, b""
        return self._publish(data, size_ref) if data else None

    def ffi_conn_result(self, handle, size_ref):
        return self._publish(self.result, size_ref)

    def ffi_conn_failure(self, handle):
        buf = ctypes.create_string_buffer(self.failure)
        self._keep.append(buf)
        return ctypes.addressof(buf) if self.failure else None

    def ffi_free_string(self, ptr) -> None:
        self.calls.append(("free_string",))

    def ffi_conn_feed(self, handle, data, size):
        self.calls.append(("feed", bytes(data), size))
        if self.feed_error:
            raise self.feed_error
        return self.feed_status

    def ffi_conn_eof(self, handle):
        self.calls.append(("eof",))
        return self.eof_status

    def ffi_conn_terminate(self, handle):
        self.calls.append(("terminate",))
        return 0

    def ffi_conn_free(self, handle):
        self.calls.append(("free", handle))


class FakeSocket:
    def __init__(self, family=socket.AF_INET) -> None:
        self.family = family
        self.opts: list[tuple] = []

    def setsockopt(self, level, name, value) -> None:
        self.opts.append((level, name, value))


class FakeTransport:
    def __init__(self, sock=None) -> None:
        self.sock = sock
        self.written: list[bytes] = []
        self.closed = 0

    def get_extra_info(self, name):
        return self.sock if name == "socket" else None

    def write(self, data: bytes) -> None:
        self.written.append(data)

    def close(self) -> None:
        self.closed += 1


@pytest.fixture()
def state():
    loop = asyncio.new_event_loop()
    lib = FakeLib()
    s = _ConnState("handle", lib, loop)
    yield s, lib, loop
    loop.close()


def test_state_starts_idle_and_unconnected(state) -> None:
    s, lib, loop = state
    assert (s.handle, s.lib, s.loop) == ("handle", lib, loop)
    assert s.in_transaction is False and s.closed is False and s.failed is False and s.inflight is False
    assert s.fut is None and s.rendering is None and s.fut_pins is False
    assert s._delivered is None and s._job_running is False and s._free_pending is None and s._unpinned is None
    assert s.lazy_begin is False and s.isolated is False and s.transport is None
    assert s.target == {} and s.connected is None


def test_connection_made_sets_keepalive_and_flushes(state) -> None:
    s, lib, _ = state
    sock = FakeSocket()
    transport = FakeTransport(sock)
    lib.out = b"startup"
    s.target = {"keepalive": {"idle": 7, "interval": 3, "retries": 2}}
    s.connection_made(transport)
    assert s.transport is transport and transport.written == [b"startup"]
    assert sock.opts == [
        (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
        (socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 7),
        (socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 3),
        (socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 2),
    ]


def test_keepalive_interval_and_retries_are_optional(state) -> None:
    s, _, _ = state
    sock = FakeSocket()
    s.target = {"keepalive": {"idle": 9}}
    s.connection_made(FakeTransport(sock))
    assert sock.opts == [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1), (socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 9)]
    sock = FakeSocket()
    s.target = {"keepalive": {"idle": 9, "interval": 0, "retries": 0}}
    s.connection_made(FakeTransport(sock))
    assert len(sock.opts) == 2


def test_keepalive_is_skipped_without_the_setting_the_socket_or_over_a_unix_socket(state) -> None:
    s, _, _ = state
    for target, sock in (
        ({}, FakeSocket()),
        ({"keepalive": {"idle": 1}}, None),
        ({"keepalive": {"idle": 1}}, FakeSocket(socket.AF_UNIX)),
    ):
        s.target = target
        s.connection_made(FakeTransport(sock))
        if sock is not None:
            assert sock.opts == []


def test_keepalive_option_errors_are_ignored(state) -> None:
    s, _, _ = state

    class Refusing(FakeSocket):
        def setsockopt(self, *args):
            raise OSError("no")

    s.target = {"keepalive": {"idle": 1}}
    s.connection_made(FakeTransport(Refusing()))  # must not raise


def test_data_received_feeds_the_engine_and_acts_on_its_status(state) -> None:
    s, lib, loop = state
    s.transport = FakeTransport()
    lib.out = b"reply"
    lib.feed_status = asyncapi._ST_OUT
    s.data_received(b"abc")
    assert lib.calls == [("feed", b"abc", 3)] and s.transport.written == [b"reply"]
    s.handle = None
    s.data_received(b"zzz")
    assert len(lib.calls) == 1  # nothing is fed to a closed handle


def test_a_failed_status_marks_the_connection_failed(state) -> None:
    s, lib, _ = state
    lib.feed_status = asyncapi._ST_FAILED
    s.data_received(b"x")
    assert s.failed is True
    s.failed = False
    lib.feed_status = 0
    s.data_received(b"x")
    assert s.failed is False


def test_a_result_status_delivers_the_envelope_to_the_waiting_statement(state) -> None:
    s, lib, loop = state
    lib.result = b'{"rows":[]}'
    fut = s.fut = loop.create_future()
    s.inflight = True
    s.fut_pins = True
    lib.feed_status = asyncapi._ST_RESULT
    s.data_received(b"x")
    assert fut.result() == b'{"rows":[]}' and s.inflight is False and s.fut is None and s._delivered is fut
    # an abandoned statement (its future cancelled): the result is dropped
    fut = s.fut = loop.create_future()
    fut.cancel()
    s.inflight = True
    s._delivered = None
    s.data_received(b"x")
    assert s.inflight is False and s.fut is None and s._delivered is None
    # no pinning requested: nothing is held for the awaiter
    fut = s.fut = loop.create_future()
    s.fut_pins = False
    s.data_received(b"x")
    assert fut.done() and s._delivered is None


def test_the_connected_future_follows_ready_and_failure(state) -> None:
    s, lib, loop = state
    s.connected = loop.create_future()
    lib.feed_status = asyncapi._ST_READY
    s.data_received(b"x")
    assert s.connected.done() and s.connected.result() is None
    s.connected = loop.create_future()
    lib.failure = (
        b'{"error":{"message":"password authentication failed","sqlstate":"28P01",'
        b'"severity":"FATAL","hint":"h"}}'
    )
    lib.feed_status = asyncapi._ST_FAILED
    s.data_received(b"x")
    with pytest.raises(DatabaseError) as info:
        s.connected.result()
    assert str(info.value) == "connect: password authentication failed"
    assert info.value.sqlstate == info.value.pgcode == "28P01"
    assert (info.value.severity, info.value.hint) == ("FATAL", "h")
    s.connected = loop.create_future()
    lib.failure = b""
    s.data_received(b"x")
    with pytest.raises(DatabaseError) as info:
        s.connected.result()
    assert str(info.value) == "connect failed"
    done = s.connected = loop.create_future()
    done.set_result(None)
    lib.feed_status = asyncapi._ST_FAILED
    s.data_received(b"x")  # an already settled future is left alone


def test_an_engine_error_while_feeding_fails_the_waiting_statement(state) -> None:
    s, lib, loop = state
    boom = RuntimeError("engine bug")
    lib.feed_error = boom
    s.fut = loop.create_future()
    s.connected = loop.create_future()
    fut, connected = s.fut, s.connected
    s.inflight = True
    s.data_received(b"x")
    assert s.inflight is False and s.fut is None
    # the waiters get a DBAPI error that names the failure (the bug is its cause), and the
    # connection, whose state is unknown, is dropped
    for waiter in (fut, connected):
        error = waiter.exception()
        assert isinstance(error, asyncapi.InterfaceError)
        assert error.__cause__ is boom and "engine bug" in str(error)
    assert s.failed is True
    done = loop.create_future()
    done.set_result(1)
    s.fut = done
    s.connected = None
    s._abort(RuntimeError("late"))  # a settled future is not set again
    assert done.result() == 1


def test_connection_lost_ends_the_session(state) -> None:
    s, lib, loop = state
    s.transport = FakeTransport()
    s.connected = loop.create_future()
    lib.eof_status = asyncapi._ST_FAILED
    s.connection_lost(None)
    assert s.transport is None and s.failed is True and ("eof",) in lib.calls
    assert s.connected.exception() is not None
    s.handle = None
    lib.calls.clear()
    s.connection_lost(None)
    assert lib.calls == []


@pytest.mark.parametrize(
    ("closed", "failed", "has_transport", "alive"),
    [(False, False, True, True), (True, False, True, False), (False, True, True, False), (False, False, False, False),
     (True, True, False, False)],
)
def test_peek_alive(state, closed, failed, has_transport, alive) -> None:
    s, _, _ = state
    s.closed, s.failed = closed, failed
    s.transport = FakeTransport() if has_transport else None
    assert s.peek_alive() is alive


def test_flush_writes_only_what_the_engine_has_and_only_to_a_transport(state) -> None:
    s, lib, _ = state
    transport = FakeTransport()
    s.transport = transport
    s._flush()
    assert transport.written == []
    lib.out = b"abc"
    s._flush()
    assert transport.written == [b"abc"]
    lib.out = b"lost"
    s.transport = None
    s._flush()  # no transport: the bytes are dropped without error
    assert transport.written == [b"abc"]


def test_close_terminates_flushes_closes_the_transport_and_frees_once(state) -> None:
    s, lib, loop = state
    transport = FakeTransport()
    s.transport = transport
    lib.out = b"terminate-msg"
    waiting = s.fut = loop.create_future()
    loop.run_until_complete(s.close())
    assert ("terminate",) in lib.calls and transport.written == [b"terminate-msg"] and transport.closed == 1
    assert s.closed is True and s.handle is None and ("free", "handle") in lib.calls
    assert isinstance(waiting.exception(), InterfaceError) and "closed" in str(waiting.exception())
    calls = list(lib.calls)
    loop.run_until_complete(s.close())
    assert lib.calls == calls


def test_close_of_a_failed_connection_does_not_talk_to_the_server(state) -> None:
    s, lib, loop = state
    s.transport = FakeTransport()
    s.failed = True
    loop.run_until_complete(s.close())
    assert ("terminate",) not in lib.calls and s.transport.closed == 1 and s.transport.written == []


def test_close_without_a_transport_still_frees_the_handle(state) -> None:
    s, lib, loop = state
    loop.run_until_complete(s.close())
    assert s.closed is True and s.handle is None and ("free", "handle") in lib.calls


def test_close_postpones_the_free_while_a_result_or_render_is_pinned(state) -> None:
    s, lib, loop = state
    s.transport = FakeTransport()
    s._delivered = loop.create_future()
    loop.run_until_complete(s.close())
    assert ("free", "handle") not in lib.calls and s._free_pending == "handle"
    s._delivered = None
    s._released()
    assert ("free", "handle") in lib.calls and s._free_pending is None

    s2 = _ConnState("h2", lib, loop)
    s2._job_running = True
    loop.run_until_complete(s2.close())
    assert ("free", "h2") not in lib.calls and s2._free_pending == "h2"
    s2._job_done(None)
    assert s2._job_running is False and ("free", "h2") in lib.calls


def test_released_wakes_statements_waiting_for_the_buffers(state) -> None:
    s, lib, loop = state
    waiter = s._unpinned = loop.create_future()
    s._delivered = loop.create_future()
    s._released()
    assert not waiter.done()  # still pinned
    s._delivered = None
    s._job_running = True
    s._released()
    assert not waiter.done()
    s._job_running = False
    s._released()
    assert waiter.done() and s._unpinned is None
    s._released()  # nothing left to wake or free: harmless


def test_exec_query_on_a_closed_handle_is_an_interface_error(state) -> None:
    s, _, loop = state
    s.handle = None
    with pytest.raises(InterfaceError, match="connection is closed"):
        loop.run_until_complete(s.exec_query("SELECT 1", None))
    with pytest.raises(InterfaceError, match="connection is closed"):
        loop.run_until_complete(s._render())


def test_close_rolls_back_an_open_transaction_first(state, monkeypatch) -> None:
    s, lib, loop = state
    s.transport = FakeTransport()
    s.in_transaction = True
    sent = []

    async def spy(self, sql, params, begin=False, many=False):
        sent.append(sql)
        raise DatabaseError("server gone")

    monkeypatch.setattr(_ConnState, "exec_query", spy)
    loop.run_until_complete(s.close())  # the failed ROLLBACK does not stop the close
    assert sent == ["ROLLBACK"] and s.in_transaction is False and s.closed is True and s.handle is None
