"""The drivers through a hostile network: fragmentation, cuts, hangs, cancellation.

Every test sends the driver's traffic through ``chaos.ChaosProxy``.

* Fragmented into 1-3 byte pieces (or random sizes up to 16 KiB) with random
  delays, every statement must return exactly what the direct connection returns.
* A connection cut (FIN or RST) at any byte of the session must surface as a
  ``pgflowrs`` ``Error`` (never a hang, a crash, an unrelated exception or a
  result that belongs to another statement), and the broken connection must be
  replaced where a pool owns it.
* A statement cancelled in flight leaves the connection usable, and the next
  statement gets its own result.
* Nothing leaks: no session stays in ``pg_stat_activity`` and no thread outlives
  the test.

Every coroutine runs under ``asyncio.wait_for`` and every blocking call under a
watchdog thread, so a hang is a failure.
"""

from __future__ import annotations

import asyncio
import datetime
import decimal
import threading
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

import qa_support
from chaos import ChaosProxy, Fault
from pgflowrs import asyncapi, dbapi, sqlalchemy_pgflowrs  # noqa: F401

psycopg2 = pytest.importorskip("psycopg2")

APP = "qa_chaos"
SETTINGS = {"application_name": APP}
D = decimal.Decimal
CLEAN = (dbapi.Error,)


# -- plumbing ------------------------------------------------------------------------------


def _host_port(dsn: str) -> tuple[str, int]:
    parts = urlsplit(dsn)
    return parts.hostname or "127.0.0.1", parts.port or 5432


def proxied(dsn: str, proxy: ChaosProxy) -> str:
    parts = urlsplit(dsn)
    userinfo = parts.netloc.rpartition("@")[0]
    netloc = f"{userinfo}@127.0.0.1:{proxy.port}" if userinfo else f"127.0.0.1:{proxy.port}"
    return urlunsplit(parts._replace(netloc=netloc))


def _sessions(dsn: str) -> int:
    conn = psycopg2.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = %s AND datname = current_database()",
            (APP,),
        )
        return cur.fetchone()[0]
    finally:
        conn.close()


@pytest.fixture(autouse=True)
def no_leaks(dsn: str):
    """After each test: no session of ours on the server, no new thread."""
    before = {t.ident for t in threading.enumerate()}
    yield
    deadline = time.monotonic() + 15
    while True:
        sessions = _sessions(dsn)
        extra = [t.name for t in threading.enumerate() if t.ident not in before and t.is_alive()]
        if (sessions == 0 and not extra) or time.monotonic() > deadline:
            break
        time.sleep(0.1)
    assert sessions == 0, f"{sessions} session(s) left on the server"
    assert not extra, f"threads left running: {extra}"


@pytest.fixture()
def make_proxy(dsn: str):
    started: list[ChaosProxy] = []

    def make(**kwargs: Any) -> ChaosProxy:
        proxy = ChaosProxy(*_host_port(dsn), **kwargs).start()
        started.append(proxy)
        return proxy

    yield make
    for proxy in started:
        proxy.stop()


def in_thread(fn: Callable[[], Any], timeout: float = 60.0) -> Any:
    """Run a blocking call in a thread; a call that does not return fails the test."""
    box: list[Any] = []

    def target() -> None:
        try:
            box.append(("ok", fn()))
        except BaseException as exc:  # noqa: BLE001
            box.append(("error", exc))

    t = threading.Thread(target=target, daemon=True, name="chaos-watchdog")
    t.start()
    t.join(timeout)
    if t.is_alive():
        pytest.fail(f"the call did not return within {timeout}s (hang)")
    kind, value = box[0]
    if kind == "error":
        raise value
    return value


def run(coro: Awaitable[Any], timeout: float = 60.0, loop: str = "asyncio") -> Any:
    async def bounded() -> Any:
        return await asyncio.wait_for(coro, timeout)

    if loop == "uvloop":
        uvloop = pytest.importorskip("uvloop")
        return uvloop.run(bounded())
    return asyncio.run(bounded())


# -- the battery: every kind of statement, compared with the direct connection ----------------------

_BIG = 3000
TYPE_QUERIES: list[tuple[str, tuple | None]] = [
    ("SELECT 1", None),
    ("SELECT NULL", None),
    ("SELECT 1::int2, -2::int4, 3::int8, 2147483648::int8", None),
    ("SELECT 1.5::float4, -0.0::float8, 1e300::float8", None),
    ("SELECT 12345678901234567890.123456789::numeric, -0.001::numeric", None),
    ("SELECT 'héllo 😀 ''q'' \"dq\" \\ back', ''::text", None),
    ("SELECT '\\xdeadbeef'::bytea, ''::bytea", None),
    ("SELECT true, false", None),
    ("SELECT '6ba7b810-9dad-11d1-80b4-00c04fd430c8'::uuid", None),
    ("SELECT '2024-02-29'::date, '12:34:56.789'::time, '2024-02-29 12:34:56.789'::timestamp", None),
    ("SELECT '2024-02-29 12:34:56.789+05:30'::timestamptz", None),
    ("SELECT '1 year 2 mons 3 days 04:05:06'::interval", None),
    ("SELECT '{\"a\":[1,2,{\"b\":null}],\"c\":\"é\"}'::jsonb, '[1,2]'::json", None),
    ("SELECT ARRAY[1,NULL,3], ARRAY['a',NULL], ARRAY[1.5::numeric], ARRAY[]::int4[]", None),
    ("SELECT ARRAY['6ba7b810-9dad-11d1-80b4-00c04fd430c8'::uuid, NULL], ARRAY['2024-01-01'::date]", None),
    (f"SELECT repeat('xy', {_BIG}), g FROM generate_series(1, 5) g", None),
    ("SELECT %s::int4, %s::text, %s::numeric", (7, "p'q\\r", D("1.50"))),
    ("SELECT %s::uuid, %s::date, %s::timestamptz, %s::interval", (uuid.UUID(int=77), datetime.date(2000, 2, 29),
                                                                   datetime.datetime(2000, 1, 1, 12, tzinfo=datetime.timezone.utc),
                                                                   datetime.timedelta(days=1, seconds=5))),
    ("SELECT %s::bytea, %s::jsonb, %s::int4[]", (b"\x00\xff\x10", '{"k": [1, 2]}', [1, None, 3])),
    ("SELECT g, g::text, g * 1.5, g %% 2 = 0 FROM generate_series(1, 300) g", None),
]


async def battery(conn: asyncapi.AsyncConnection) -> list[Any]:
    out: list[Any] = []
    cur = conn.cursor()
    for sql, params in TYPE_QUERIES:
        await cur.execute(sql, params)
        out.append(repr(await cur.fetchall()))
        out.append(cur.description and [(d[0], d[1]) for d in cur.description])
    for sql in ("SELECT * FROM qa_chaos_no_such_table", "SELECT 1/0", "SELECT %s::int4"):
        try:
            await cur.execute(sql, ("not a number",) if "%s" in sql else None)
        except dbapi.Error as exc:
            out.append((type(exc).__name__, str(exc)))
        await conn.rollback()
    await cur.execute("CREATE TEMP TABLE qa_chaos_t (i int PRIMARY KEY, v text, n numeric, d date)")
    await cur.execute("INSERT INTO qa_chaos_t VALUES (1, 'a', 1.5, '2000-01-01')")
    await conn.rollback()
    await cur.execute("CREATE TEMP TABLE qa_chaos_t (i int PRIMARY KEY, v text, n numeric, d date)")
    await conn.commit()
    await cur.execute("INSERT INTO qa_chaos_t VALUES (1, 'one', 1.5, '2000-01-01')")
    try:
        await cur.execute("INSERT INTO qa_chaos_t VALUES (1, 'dup', 0, NULL)")
    except dbapi.IntegrityError as exc:
        out.append(("IntegrityError", str(exc)))
    await conn.rollback()
    await cur.execute("SELECT count(*) FROM qa_chaos_t")
    out.append(await cur.fetchall())
    small = [(i, f"s{i}", D(i) / 4, datetime.date(2000, 1, 1) + datetime.timedelta(days=i)) for i in range(1, 4)]
    await cur.executemany("INSERT INTO qa_chaos_t VALUES (%s, %s, %s, %s)", small)
    out.append(cur.rowcount)
    large = [(i, f"l{i}", D(i) / 8, datetime.date(2001, 1, 1) + datetime.timedelta(days=i)) for i in range(10, 70)]
    await cur.executemany("INSERT INTO qa_chaos_t VALUES (%s, %s, %s, %s)", large)
    out.append(cur.rowcount)
    await conn.commit()
    await cur.execute("SELECT i, v, n, d FROM qa_chaos_t ORDER BY i")
    out.append(repr(await cur.fetchall()))
    await cur.execute("SELECT 1")
    await conn.rollback()
    return out


async def _run_battery(dsn: str, lazy: bool = False) -> list[Any]:
    conn = await asyncapi.connect(dsn, server_settings=SETTINGS, lazy_begin=lazy)
    try:
        return await battery(conn)
    finally:
        await conn.close()


@pytest.fixture(scope="module")
def direct_results(dsn: str) -> dict[bool, list[Any]]:
    return {lazy: run(_run_battery(dsn, lazy)) for lazy in (False, True)}


PROFILES = [
    pytest.param(dict(chunks="bytes", delay_ms=0.3, delay_p=0.02), id="bytes"),
    pytest.param(dict(chunks="mixed", delay_ms=1.0, delay_p=0.05), id="mixed"),
    pytest.param(dict(chunks="frames"), id="frames"),
]


@pytest.mark.parametrize("profile", PROFILES)
@pytest.mark.parametrize("lazy", [False, True], ids=["eager", "lazy_begin"])
def test_battery_through_fragmenting_proxy_equals_direct(dsn, make_proxy, direct_results, profile, lazy):
    proxy = make_proxy(seed=1, **profile)
    got = run(_run_battery(proxied(dsn, proxy), lazy), timeout=300)
    assert len(got) == len(direct_results[lazy])
    for i, (a, b) in enumerate(zip(got, direct_results[lazy])):
        assert a == b, f"statement result #{i} differs through the proxy"
    assert proxy.bytes_s2c > 5000 and proxy.bytes_c2s > 1000


def test_battery_under_uvloop_through_fragmenting_proxy(dsn, make_proxy, direct_results):
    proxy = make_proxy(seed=2, chunks="mixed", delay_ms=0.5, delay_p=0.02)
    got = run(_run_battery(proxied(dsn, proxy)), timeout=300, loop="uvloop")
    assert got == direct_results[False]


@pytest.mark.parametrize("chunks", ["mixed", "frames"])
def test_large_result_through_proxy(dsn, make_proxy, chunks):
    """100k rows, every cell kind, fragmented at random sizes, plus a second
    statement on the same connection afterwards."""
    proxy = make_proxy(seed=3, chunks=chunks, delay_ms=0.2, delay_p=0.0005)
    sql = "SELECT g, g::text, g * 1.5, g %% 3 = 0, now() - interval '1 day' * g FROM generate_series(1, 100000) g"

    async def go(target: str) -> tuple[int, int, Any, str]:
        conn = await asyncapi.connect(target, server_settings=SETTINGS)
        try:
            cur = conn.cursor()
            await cur.execute(sql)
            rows = await cur.fetchall()
            await cur.execute("SELECT 'after'")
            return len(rows), sum(r[0] for r in rows), rows[-1][:4], (await cur.fetchone())[0]
        finally:
            await conn.close()

    got = run(go(proxied(dsn, proxy)), timeout=300)
    assert got == (100000, 5000050000, [100000, "100000", 150000.0, False], "after")


def test_sync_dbapi_through_fragmenting_proxy(dsn, make_proxy):
    proxy = make_proxy(seed=4, chunks="bytes", delay_ms=0.2, delay_p=0.01)

    def go(target: str) -> list[Any]:
        conn = dbapi.connect(target, server_settings=SETTINGS)
        try:
            cur = conn.cursor()
            out: list[Any] = []
            for sql, params in TYPE_QUERIES:
                cur.execute(sql, params)
                out.append(repr(cur.fetchall()))
            with pytest.raises(dbapi.ProgrammingError):
                cur.execute("SELECT * FROM qa_chaos_no_such_table")
            conn.rollback()
            cur.execute("CREATE TEMP TABLE qa_chaos_s (i int, v text)")
            cur.executemany("INSERT INTO qa_chaos_s VALUES (%s, %s)", [(i, str(i)) for i in range(40)])
            conn.rollback()
            return out
        finally:
            conn.close()

    direct = in_thread(lambda: go(dsn))
    assert in_thread(lambda: go(proxied(dsn, proxy)), timeout=300) == direct


# -- cut connections -----------------------------------------------------------------------------------

FAULT_POINTS = [0, 1, 4, 5, 8, 9, 30, 80, 150, 250, 400, 700, 1200, 2500, 6000, 15000]
BIG_ROWS = 4000


async def _session(dsn: str, lazy: bool) -> tuple[list[int], str]:
    """Statements through ``dsn``; returns the values that came back (each must be
    its own statement's) and how the session ended."""
    seen: list[int] = []
    try:
        conn = await asyncio.wait_for(asyncapi.connect(dsn, server_settings=SETTINGS, lazy_begin=lazy), 20)
    except CLEAN:
        return seen, "connect failed"
    ended = "completed"
    try:
        cur = conn.cursor()
        for i in range(1, 7):
            try:
                await asyncio.wait_for(
                    cur.execute("SELECT %s::int4, repeat('x', 2500), %s::text", (i, f"id{i}")), 20
                )
                row = await cur.fetchone()
                assert row[0] == i and row[2] == f"id{i}" and row[1] == "x" * 2500, ("foreign result", i, row[0])
                seen.append(i)
                if i == 3:
                    await asyncio.wait_for(
                        cur.execute(f"SELECT g, md5(g::text) FROM generate_series(1, {BIG_ROWS}) g"), 20
                    )
                    rows = await cur.fetchall()
                    assert len(rows) == BIG_ROWS and rows[-1][0] == BIG_ROWS, ("short result", len(rows))
                    seen.append(100)
            except CLEAN:
                ended = f"failed at {i}"
                break
        if ended != "completed":
            for j in range(3):
                with pytest.raises(CLEAN):
                    await asyncio.wait_for(cur.execute("SELECT 99"), 20)
    finally:
        try:
            await asyncio.wait_for(conn.close(), 20)
        except CLEAN:
            pass
    return seen, ended


def _assert_own_results(seen: list[int]) -> None:
    """Whatever came back before the cut is a gapless run of this session's own
    results: 1, 2, 3, then the big statement's marker 100, then 4, 5, 6."""
    small = [x for x in seen if x != 100]
    assert small == list(range(1, len(small) + 1)), seen
    if 100 in seen:
        assert seen.index(100) == 3, seen


@pytest.mark.parametrize("lazy", [False, True], ids=["eager", "lazy_begin"])
@pytest.mark.parametrize("kind", ["close", "reset"])
@pytest.mark.parametrize("direction", ["s2c", "c2s"])
@pytest.mark.parametrize("after", FAULT_POINTS)
def test_async_session_cut_mid_message(dsn, make_proxy, after, direction, kind, lazy):
    proxy = make_proxy(seed=after)
    proxy.arm(Fault(direction, after, kind))
    seen, ended = run(_session(proxied(dsn, proxy), lazy), timeout=120)
    _assert_own_results(seen)
    if after >= 30000:
        assert ended == "completed"
    assert proxy.accepted == 1


def test_async_session_completes_when_the_cut_is_beyond_the_traffic(dsn, make_proxy):
    proxy = make_proxy()
    proxy.arm(Fault("s2c", 10**9, "reset"))
    seen, ended = run(_session(proxied(dsn, proxy), False), timeout=120)
    assert ended == "completed" and seen == [1, 2, 3, 100, 4, 5, 6]


@pytest.mark.parametrize("kind", ["close", "reset"])
@pytest.mark.parametrize("after", [0, 5, 100, 400, 1500, 6000])
def test_async_session_cut_while_fragmented(dsn, make_proxy, after, kind):
    proxy = make_proxy(seed=after, chunks="bytes", delay_ms=0.1, delay_p=0.01)
    proxy.arm(Fault("s2c", after, kind))
    seen, ended = run(_session(proxied(dsn, proxy), False), timeout=240)
    _assert_own_results(seen)


@pytest.mark.parametrize("kind", ["close", "reset"])
@pytest.mark.parametrize("after", [0, 5, 100, 400, 1500, 6000])
def test_sync_session_cut_mid_message(dsn, make_proxy, after, kind):
    proxy = make_proxy(seed=after)
    proxy.arm(Fault("s2c", after, kind))
    target = proxied(dsn, proxy)

    def go() -> str:
        try:
            conn = dbapi.connect(target, server_settings=SETTINGS)
        except CLEAN:
            return "connect failed"
        try:
            cur = conn.cursor()
            for i in range(1, 7):
                try:
                    cur.execute("SELECT %s::int4, repeat('x', 2500)", (i,))
                    row = cur.fetchone()
                    assert row[0] == i and row[1] == "x" * 2500
                except CLEAN:
                    for _ in range(2):
                        with pytest.raises(CLEAN):
                            cur.execute("SELECT 99")
                    return f"failed at {i}"
            return "completed"
        finally:
            conn.close()

    in_thread(go, timeout=60)


def test_cut_in_the_middle_of_a_large_result_is_an_error_never_a_short_result(dsn, make_proxy):
    """Every position of a 100k-row stream: a result that comes back is complete."""
    proxy = make_proxy(seed=5)
    cuts = [200_000, 500_000, 1_500_000]
    results = []

    async def go(after: int) -> str:
        proxy.arm(Fault("s2c", after, "reset"))
        conn = await asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS)
        try:
            cur = conn.cursor()
            try:
                await asyncio.wait_for(cur.execute("SELECT g, g::text FROM generate_series(1, 100000) g"), 30)
            except CLEAN as exc:
                return type(exc).__name__
            rows = await cur.fetchall()
            assert len(rows) == 100000
            return "complete"
        finally:
            await conn.close()

    for after in cuts:
        results.append(run(go(after), timeout=60))
    assert all(r != "complete" for r in results), results


# -- the pool: broken connections are replaced -----------------------------------------------------------


async def _pool_round(pool: asyncapi.Pool, tasks: int, statements: int) -> tuple[int, int]:
    ok = failed = 0

    async def worker(w: int) -> None:
        nonlocal ok, failed
        for k in range(statements):
            value = w * 1000 + k
            try:
                async with pool.acquire() as conn:
                    try:
                        cur = conn.cursor()
                        await asyncio.wait_for(cur.execute("SELECT %s::int4, repeat('z', 1000)", (value,)), 30)
                        row = await cur.fetchone()
                        assert row[0] == value, ("foreign result", value, row[0])
                        await conn.rollback()
                        ok += 1
                    except CLEAN:
                        await pool.discard(conn)
                        raise
            except CLEAN:
                failed += 1

    await asyncio.gather(*(worker(w) for w in range(tasks)))
    return ok, failed


@pytest.mark.parametrize("profile", [dict(chunks="mixed", delay_ms=0.3, delay_p=0.02), dict(chunks="whole")], ids=["mixed", "whole"])
def test_pool_of_20_tasks_through_proxy(dsn, make_proxy, profile):
    proxy = make_proxy(seed=6, **profile)

    async def go() -> tuple[int, int]:
        pool = asyncapi.create_pool(proxied(dsn, proxy), max_size=5, server_settings=SETTINGS)
        try:
            return await _pool_round(pool, 20, 6)
        finally:
            await pool.close()

    ok, failed = run(go(), timeout=240)
    assert (ok, failed) == (120, 0)
    assert proxy.accepted <= 5


@pytest.mark.parametrize("kind", ["close", "reset"])
@pytest.mark.parametrize("after", [300, 900, 2500])
def test_pool_replaces_a_cut_connection(dsn, make_proxy, after, kind):
    """Some statements fail while a connection is cut; once the faults stop, every
    statement succeeds again: the dead connections are not handed out again."""
    proxy = make_proxy(seed=after)
    proxy.arm(Fault("s2c", after, kind), times=3)

    async def go() -> tuple[tuple[int, int], tuple[int, int]]:
        pool = asyncapi.create_pool(proxied(dsn, proxy), max_size=4, server_settings=SETTINGS)
        try:
            first = await _pool_round(pool, 12, 4)
            proxy.disarm()
            second = await _pool_round(pool, 12, 4)
            return first, second
        finally:
            await pool.close()

    first, second = run(go(), timeout=240)
    assert first[1] >= 1, "the fault never hit a statement"
    assert second == (48, 0), (first, second)


def test_pool_release_of_a_dead_connection_is_not_handed_out_again(dsn, make_proxy):
    """A connection that died while idle in the pool is replaced on the next acquire."""
    proxy = make_proxy()

    async def go() -> list[int]:
        pool = asyncapi.create_pool(proxied(dsn, proxy), max_size=1, server_settings=SETTINGS)
        try:
            async with pool.acquire() as conn:
                cur = conn.cursor()
                await cur.execute("SELECT 1")
                await conn.rollback()
            proxy.kill_all()
            await asyncio.sleep(0.3)
            values = []
            for i in range(3):
                try:
                    async with pool.acquire() as conn:
                        cur = conn.cursor()
                        await asyncio.wait_for(cur.execute("SELECT %s::int4", (i,)), 20)
                        values.append((await cur.fetchone())[0])
                        await conn.rollback()
                except CLEAN:
                    values.append(-1)
            return values
        finally:
            await pool.close()

    values = run(go(), timeout=60)
    assert values == [0, 1, 2], values


# -- cancellation and hangs ----------------------------------------------------------------------------------


def test_cancelled_statement_then_new_statement_on_the_same_connection(dsn, make_proxy):
    """The abandoned statement's reply is discarded; the next statement gets its own."""
    proxy = make_proxy()

    async def go() -> list[Any]:
        conn = await asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS)
        try:
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            await conn.rollback()
            proxy.pause()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(cur.execute("SELECT 111, repeat('a', 5000)"), 0.3)
            follower = asyncio.ensure_future(cur.execute("SELECT 222, 'second'"))
            await asyncio.sleep(0.3)
            assert not follower.done(), "the follower must wait for the abandoned reply"
            proxy.resume()
            await asyncio.wait_for(follower, 20)
            first = await cur.fetchall()
            await cur.execute("SELECT 333")
            return [first, await cur.fetchall()]
        finally:
            await asyncio.wait_for(conn.close(), 20)

    assert run(go(), timeout=60) == [[[222, "second"]], [[333]]]


def test_cancelled_sleep_then_statement_without_the_proxy_pause(dsn):
    async def go() -> list[Any]:
        conn = await asyncapi.connect(dsn, server_settings=SETTINGS)
        try:
            cur = conn.cursor()
            out = []
            for delay in (0.0, 0.01, 0.05, 0.1):
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(cur.execute("SELECT pg_sleep(0.4), 111"), delay or 0.0001)
                await cur.execute("SELECT 222")
                out.append((await cur.fetchone())[0])
                await conn.rollback()
            return out
        finally:
            await conn.close()

    assert run(go(), timeout=60) == [222] * 4


@pytest.mark.parametrize("via_task_cancel", [False, True], ids=["wait_for", "task.cancel"])
def test_cancelling_a_large_result_at_random_moments(dsn, make_proxy, via_task_cancel):
    """Cancel a 100k-row statement after 0..80 ms, 25 times, on one connection; the
    statement after each cancel returns its own value."""
    proxy = make_proxy(seed=7, chunks="frames")

    async def go() -> list[int]:
        conn = await asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS)
        try:
            cur = conn.cursor()
            out = []
            for k in range(25):
                delay = (k * 0.0033) % 0.08
                big = asyncio.ensure_future(cur.execute("SELECT g, g::text FROM generate_series(1, 100000) g"))
                await asyncio.sleep(delay)
                if big.done():
                    await big
                elif via_task_cancel:
                    big.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await big
                else:
                    big.cancel()
                    await asyncio.gather(big, return_exceptions=True)
                await asyncio.wait_for(cur.execute("SELECT %s::int4", (k,)), 60)
                row = await cur.fetchone()
                assert row[0] == k, ("foreign result", k, row)
                out.append(k)
                await conn.rollback()
            return out
        finally:
            await asyncio.wait_for(conn.close(), 60)

    assert run(go(), timeout=240) == list(range(25))


def test_connect_timeout_against_a_hung_proxy_leaves_nothing_behind(dsn, make_proxy):
    proxy = make_proxy()
    proxy.pause()

    async def go() -> None:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS), 0.5)
        proxy.resume()

    run(go(), timeout=30)
    deadline = time.monotonic() + 10
    while proxy.active and time.monotonic() < deadline:
        time.sleep(0.05)
    assert proxy.active == 0


def test_hang_mid_session_then_close(dsn, make_proxy):
    """A connection whose server goes silent: the statement times out, and closing
    the connection does not hang."""
    proxy = make_proxy()
    proxy.arm(Fault("s2c", 1200, "hang"))  # the handshake is 616 bytes: hang inside the statement

    async def go() -> None:
        conn = await asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS)
        cur = conn.cursor()
        try:
            await asyncio.wait_for(cur.execute("SELECT 1, repeat('a', 6000)"), 1.0)
        except asyncio.TimeoutError:
            pass
        proxy.kill_all()
        await asyncio.wait_for(conn.close(), 15)

    run(go(), timeout=60)


# -- SQLAlchemy and FastDB -----------------------------------------------------------------------------------------


def _engine(url: str, **kwargs: Any):
    from sqlalchemy.ext.asyncio import create_async_engine

    return create_async_engine(
        url.replace("postgresql://", "postgresql+pgflowrs_async://", 1),
        connect_args={"server_settings": SETTINGS},
        **kwargs,
    )


@pytest.mark.parametrize("lazy", [False, True], ids=["eager", "lazy_begin"])
def test_sqlalchemy_engine_through_fragmenting_proxy(dsn, make_proxy, lazy):
    from sqlalchemy import text

    proxy = make_proxy(seed=8, chunks="mixed", delay_ms=0.3, delay_p=0.02)
    url = proxied(dsn, proxy) + ("?lazy_begin=1" if lazy else "")

    async def go(target: str) -> list[Any]:
        engine = _engine(target, pool_size=3)
        try:
            out = []
            async with engine.begin() as conn:
                await conn.execute(text("CREATE TEMP TABLE qa_sa (i int primary key, v text, n numeric)"))
                await conn.execute(
                    text("INSERT INTO qa_sa VALUES (:i, :v, :n)"),
                    [{"i": i, "v": f"v{i}", "n": D(i) / 3} for i in range(1, 40)],
                )
                out.append((await conn.execute(text("SELECT count(*), sum(n) FROM qa_sa"))).all())
            for i in range(10):
                async with engine.connect() as conn:
                    out.append((await conn.execute(text("SELECT CAST(:a AS int4) + 1, now() > :b"), {"a": i, "b": datetime.datetime(2000, 1, 1, tzinfo=datetime.timezone.utc)})).all())
            async with engine.connect() as conn:
                out.append((await conn.execute(text("SELECT g, repeat('q', 50) FROM generate_series(1, 5000) g"))).all()[-1])
            return out
        finally:
            await engine.dispose()

    direct = run(go(dsn + ("?lazy_begin=1" if lazy else "")), timeout=120)
    assert run(go(url), timeout=300) == direct


def test_sqlalchemy_pre_ping_replaces_a_connection_killed_at_the_proxy(dsn, make_proxy):
    from sqlalchemy import text

    proxy = make_proxy()

    async def go() -> list[int]:
        engine = _engine(proxied(dsn, proxy) + "?lazy_begin=1", pool_size=1, pool_pre_ping=True)
        try:
            out = []
            for i in range(4):
                async with engine.connect() as conn:
                    out.append((await conn.execute(text("SELECT CAST(:i AS int4)"), {"i": i})).scalar())
                proxy.kill_all()
                await asyncio.sleep(0.2)
            return out
        finally:
            await engine.dispose()

    assert run(go(), timeout=60) == [0, 1, 2, 3]


def test_sqlalchemy_without_pre_ping_fails_once_then_recovers(dsn, make_proxy):
    from sqlalchemy import exc, text

    proxy = make_proxy()

    async def go() -> list[Any]:
        engine = _engine(proxied(dsn, proxy), pool_size=1)
        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            proxy.kill_all()
            await asyncio.sleep(0.2)
            out: list[Any] = []
            for i in range(3):
                try:
                    async with engine.connect() as conn:
                        out.append((await asyncio.wait_for(conn.execute(text("SELECT CAST(:i AS int4)"), {"i": i}), 20)).scalar())
                except exc.DBAPIError:
                    out.append("error")
            return out
        finally:
            await engine.dispose()

    out = run(go(), timeout=60)
    assert out[-1] == 2 and out.count("error") <= 1 and [x for x in out if x != "error"] == [x for x in (0, 1, 2) if x in out], out


@pytest.mark.parametrize("kind", ["close", "reset"])
@pytest.mark.parametrize("after", [300, 900, 2500])
def test_fastdb_replaces_a_cut_connection(dsn, make_proxy, after, kind):
    from sqlalchemy import exc, text

    from pgflowrs.fast import FastDB

    proxy = make_proxy(seed=after)
    proxy.arm(Fault("s2c", after, kind), times=3)

    async def round_(db: FastDB, tasks: int, statements: int) -> tuple[int, int]:
        ok = failed = 0

        async def worker(w: int) -> None:
            nonlocal ok, failed
            for k in range(statements):
                value = w * 100 + k
                try:
                    rows = (
                        await asyncio.wait_for(db.execute(text("SELECT CAST(:v AS int4), repeat('f', 1500)"), {"v": value}), 30)
                    ).all()
                    assert rows[0][0] == value, ("foreign result", value, rows[0][0])
                    ok += 1
                except (exc.DBAPIError, dbapi.Error):
                    failed += 1

        await asyncio.gather(*(worker(w) for w in range(tasks)))
        return ok, failed

    async def go() -> tuple[tuple[int, int], tuple[int, int]]:
        engine = _engine(proxied(dsn, proxy), pool_size=4)
        db = FastDB.from_engine(engine)
        try:
            first = await round_(db, 12, 4)
            proxy.disarm()
            second = await round_(db, 12, 4)
            return first, second
        finally:
            await db.close()
            await engine.dispose()

    first, second = run(go(), timeout=240)
    assert first[1] >= 1, "the fault never hit a statement"
    assert second == (48, 0), (first, second)


def test_fastdb_through_fragmenting_proxy_equals_direct(dsn, make_proxy):
    from sqlalchemy import text

    from pgflowrs.fast import FastDB

    proxy = make_proxy(seed=9, chunks="mixed", delay_ms=0.3, delay_p=0.02)

    async def go(target: str) -> list[Any]:
        engine = _engine(target, pool_size=3)
        db = FastDB.from_engine(engine)
        try:
            async def one(i: int) -> Any:
                return (await db.execute(text("SELECT CAST(:i AS int4), CAST(:t AS text), CAST(:n AS numeric), g FROM generate_series(1, 300) g"), {"i": i, "t": f"é{i}", "n": D(i) / 7})).all()

            return await asyncio.gather(*(one(i) for i in range(20)))
        finally:
            await db.close()
            await engine.dispose()

    assert run(go(proxied(dsn, proxy)), timeout=300) == run(go(dsn), timeout=60)


# -- the proxy itself -----------------------------------------------------------------------------------------------------


def test_the_proxy_fragments_and_forwards_exactly(dsn, make_proxy):
    """Sanity of the tool: a raw echo through a 1-byte-fragmenting proxy arrives intact."""
    import socket

    echo = socket.socket()
    echo.bind(("127.0.0.1", 0))
    echo.listen(1)
    host, port = echo.getsockname()

    def serve() -> None:
        c, _ = echo.accept()
        while data := c.recv(4096):
            c.sendall(data)
        c.close()

    threading.Thread(target=serve, daemon=True).start()
    proxy = ChaosProxy(host, port, chunks="bytes", delay_ms=0.05, delay_p=0.1, seed=1).start()
    try:
        s = socket.create_connection(("127.0.0.1", proxy.port))
        payload = bytes(range(256)) * 8
        s.sendall(payload)
        got = b""
        s.settimeout(20)
        while len(got) < len(payload):
            got += s.recv(4096)
        assert got == payload
        s.close()
    finally:
        proxy.stop()
        echo.close()


@pytest.mark.parametrize("kind", ["close", "reset"])
def test_the_proxy_cuts_at_the_exact_byte(make_proxy, kind):
    import socket

    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    host, port = server.getsockname()

    def serve() -> None:
        c, _ = server.accept()
        c.sendall(b"x" * 1000)
        time.sleep(0.5)
        c.close()

    threading.Thread(target=serve, daemon=True).start()
    proxy = ChaosProxy(host, port).start()
    try:
        proxy.arm(Fault("s2c", 100, kind))
        s = socket.create_connection(("127.0.0.1", proxy.port))
        s.settimeout(10)
        got = b""
        try:
            while chunk := s.recv(4096):
                got += chunk
        except ConnectionResetError:
            pass
        assert len(got) <= 100
        s.close()
    finally:
        proxy.stop()
        server.close()


_ = qa_support


# -- pipelines ----------------------------------------------------------------------------------------------------------


def _pipeline_statements(round_: int, size: int = 8) -> list[tuple[str, tuple | None]]:
    """Statements that each return their own marker, so a result that belongs to another
    statement (or round) cannot pass for the right one."""
    out: list[tuple[str, tuple | None]] = []
    for k in range(size):
        if k == 3:
            out.append(
                (
                    "SELECT %s::int4, repeat('y', 4000), %s::text",
                    (round_ * 100 + k, f"id{round_}.{k}"),
                )
            )
        elif k == 5:
            out.append(
                (
                    "SELECT %s::int4, md5(g::text), %s::text FROM generate_series(1, 400) g",
                    (round_ * 100 + k, f"id{round_}.{k}"),
                )
            )
        else:
            out.append(
                (
                    "SELECT %s::int4, repeat('x', 1500), %s::text",
                    (round_ * 100 + k, f"id{round_}.{k}"),
                )
            )
    return out


def _check_own(results: list[asyncapi.PipelineResult], round_: int) -> int:
    """Every statement that has a result has ITS result; returns how many do."""
    done = 0
    for k, result in enumerate(results):
        if result.error is not None:
            continue
        assert result.rows, ("empty result", round_, k)
        row = result.rows[0]
        assert row[0] == round_ * 100 + k and row[2] == f"id{round_}.{k}", (
            "foreign result",
            round_,
            k,
            row[0],
            row[2],
        )
        assert len(result.rows) == (400 if k == 5 else 1), (
            "short result",
            round_,
            k,
            len(result.rows),
        )
        done += 1
    return done


async def _pipeline_session(dsn: str, lazy: bool) -> tuple[int, str]:
    """Pipelines through ``dsn``; returns how many statements completed (each must be its
    own) and how the session ended."""
    complete = 0
    try:
        conn = await asyncio.wait_for(
            asyncapi.connect(dsn, server_settings=SETTINGS, lazy_begin=lazy), 20
        )
    except CLEAN:
        return complete, "connect failed"
    ended = "completed"
    try:
        for round_ in range(1, 5):
            try:
                results = await asyncio.wait_for(
                    conn.pipeline(_pipeline_statements(round_)), 20
                )
                assert len(results) == 8
                assert _check_own(results, round_) == 8
                complete += 8
                if round_ == 2:
                    failing = await asyncio.wait_for(
                        conn.pipeline(
                            [
                                ("SELECT 1", None),
                                ("SELECT 1/0", None),
                                ("SELECT 3", None),
                            ],
                            raise_on_error=False,
                        ),
                        20,
                    )
                    assert (
                        failing[0].rows == [[1]]
                        and failing[1].error.sqlstate == "22012"
                    )
                    assert isinstance(failing[2].error, asyncapi.PipelineAborted)
                    await asyncio.wait_for(conn.rollback(), 20)
            except CLEAN as exc:
                done = getattr(exc, "results", None)
                if done is not None:
                    _check_own(done, round_)
                ended = f"failed in round {round_}"
                break
        if ended != "completed":
            for _ in range(2):
                with pytest.raises(CLEAN):
                    await asyncio.wait_for(conn.pipeline([("SELECT 99", None)]), 20)
    finally:
        try:
            await asyncio.wait_for(conn.close(), 20)
        except CLEAN:
            pass
    return complete, ended


@pytest.mark.parametrize("profile", PROFILES)
def test_pipeline_through_fragmenting_proxy_equals_direct(dsn, make_proxy, profile):
    async def results_for(target: str) -> list[Any]:
        conn = await asyncapi.connect(target, server_settings=SETTINGS)
        try:
            out = []
            statements = [(sql, params) for sql, params in TYPE_QUERIES]
            results = await conn.pipeline(statements)
            out.append(
                [
                    (
                        r.description and [(d[0], d[1]) for d in r.description],
                        repr(r.rows),
                        r.rowcount,
                    )
                    for r in results
                ]
            )
            failing = await conn.pipeline(
                [(sql, params) for sql, params in TYPE_QUERIES[:3]]
                + [("SELECT 1/0", None), ("SELECT 5", None)],
                raise_on_error=False,
            )
            out.append(
                [
                    (repr(r.rows), type(r.error).__name__, str(r.error or ""))
                    for r in failing
                ]
            )
            await conn.rollback()
            out.append(await conn.pipeline([("SELECT 1", None)]))
            return out[:2] + [out[2][0].rows]
        finally:
            await conn.close()

    direct = run(results_for(dsn), timeout=120)
    proxy = make_proxy(seed=3, **profile)
    through = run(results_for(proxied(dsn, proxy)), timeout=300)
    assert through == direct
    assert proxy.bytes_s2c > 5000


@pytest.mark.parametrize("lazy", [False, True], ids=["eager", "lazy_begin"])
@pytest.mark.parametrize("kind", ["close", "reset"])
@pytest.mark.parametrize("direction", ["s2c", "c2s"])
@pytest.mark.parametrize("after", FAULT_POINTS + [20000, 40000, 80000])
def test_pipeline_session_cut_mid_message(
    dsn, make_proxy, after, direction, kind, lazy
):
    proxy = make_proxy(seed=after)
    proxy.arm(Fault(direction, after, kind))
    complete, _ = run(_pipeline_session(proxied(dsn, proxy), lazy), timeout=120)
    assert complete % 8 == 0
    assert proxy.accepted == 1


def test_pipeline_session_completes_when_the_cut_is_beyond_the_traffic(dsn, make_proxy):
    proxy = make_proxy()
    proxy.arm(Fault("s2c", 10**9, "reset"))
    complete, ended = run(_pipeline_session(proxied(dsn, proxy), False), timeout=120)
    assert ended == "completed" and complete == 32


@pytest.mark.parametrize("after", [30, 100, 400, 1500, 6000, 20000])
def test_pipeline_session_cut_while_fragmented(dsn, make_proxy, after):
    proxy = make_proxy(seed=after, chunks="mixed", delay_ms=0.2, delay_p=0.02)
    proxy.arm(Fault("s2c", after, "reset"))
    complete, _ = run(_pipeline_session(proxied(dsn, proxy), False), timeout=120)
    assert complete % 8 == 0


@pytest.mark.parametrize(
    "via_task_cancel", [False, True], ids=["wait_for", "task.cancel"]
)
def test_cancelling_a_pipeline_at_random_moments(dsn, make_proxy, via_task_cancel):
    """Cancel a pipeline of big results after 0..80 ms, 25 times, on one connection; the
    pipeline after each cancel returns its own values."""
    proxy = make_proxy(seed=9, chunks="frames")
    big = [("SELECT g, g::text FROM generate_series(1, 30000) g", None)] * 4

    async def go() -> list[int]:
        conn = await asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS)
        try:
            out = []
            for k in range(25):
                delay = (k * 0.0033) % 0.08
                task = asyncio.ensure_future(conn.pipeline(big))
                await asyncio.sleep(delay)
                if task.done():
                    await task
                else:
                    task.cancel()
                    if via_task_cancel:
                        with pytest.raises(asyncio.CancelledError):
                            await task
                    else:
                        await asyncio.gather(task, return_exceptions=True)
                results = await asyncio.wait_for(
                    conn.pipeline(
                        [("SELECT %s::int4", (k,)), ("SELECT %s::int4 + 1", (k,))]
                    ),
                    60,
                )
                assert [r.rows[0][0] for r in results] == [k, k + 1], (
                    "foreign result",
                    k,
                    results,
                )
                out.append(k)
                await conn.rollback()
            return out
        finally:
            await asyncio.wait_for(conn.close(), 60)

    assert run(go(), timeout=240) == list(range(25))


def test_a_pipeline_cancelled_inside_a_transaction_leaves_the_transaction_intact(dsn):
    async def go() -> list[Any]:
        conn = await asyncapi.connect(dsn, server_settings=SETTINGS)
        try:
            cur = conn.cursor()
            await cur.execute("CREATE TEMP TABLE qa_pl_tx (i int)")
            await conn.commit()
            await cur.execute("INSERT INTO qa_pl_tx VALUES (1)")
            for delay in (0.0001, 0.02):
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        conn.pipeline(
                            [
                                ("INSERT INTO qa_pl_tx VALUES (%s)", (2,)),
                                ("SELECT pg_sleep(0.3)", None),
                            ]
                        ),
                        delay,
                    )
                await cur.execute("SELECT count(*) FROM qa_pl_tx")
                seen = (await cur.fetchone())[0]
                assert 1 <= seen <= 3, seen
            await conn.rollback()
            await cur.execute("SELECT count(*) FROM qa_pl_tx")
            return await cur.fetchall()
        finally:
            await conn.close()

    assert run(go(), timeout=60) == [[0]]


def test_killing_every_connection_mid_pipeline_is_a_clean_error(dsn, make_proxy):
    proxy = make_proxy()

    async def go() -> None:
        conn = await asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS)
        try:
            await conn.pipeline([("SELECT pg_sleep(%s)", (0.0,)), ("SELECT 2", None)])
            await conn.rollback()

            async def kill() -> None:
                await asyncio.sleep(0.2)
                proxy.kill_all()

            task = asyncio.ensure_future(kill())
            with pytest.raises(CLEAN):
                await asyncio.wait_for(
                    conn.pipeline(
                        [("SELECT pg_sleep(%s)", (5.0,)), ("SELECT 2", None)]
                    ),
                    20,
                )
            await task
            for _ in range(2):
                with pytest.raises(CLEAN):
                    await asyncio.wait_for(conn.pipeline([("SELECT 1", None)]), 20)
        finally:
            await asyncio.wait_for(conn.close(), 20)

    run(go(), timeout=60)


def test_a_silent_server_mid_pipeline_times_out_and_closing_does_not_hang(
    dsn, make_proxy
):
    proxy = make_proxy()
    proxy.arm(Fault("s2c", 1500, "hang"))

    async def go() -> None:
        conn = await asyncapi.connect(proxied(dsn, proxy), server_settings=SETTINGS)
        try:
            await asyncio.wait_for(
                conn.pipeline([("SELECT 1, repeat('a', 6000)", None)] * 3), 1.0
            )
        except asyncio.TimeoutError:
            pass
        proxy.kill_all()
        await asyncio.wait_for(conn.close(), 15)

    run(go(), timeout=60)


def test_a_pool_replaces_a_connection_cut_during_a_pipeline(dsn, make_proxy):
    proxy = make_proxy(seed=2)

    async def go() -> list[int]:
        pool = asyncapi.create_pool(
            proxied(dsn, proxy), max_size=1, server_settings=SETTINGS
        )
        seen = []
        try:
            for i in range(4):
                if i == 1:
                    proxy.arm(Fault("s2c", 700, "reset"))
                try:
                    async with pool.acquire() as conn:
                        results = await asyncio.wait_for(
                            conn.pipeline(
                                [
                                    (
                                        "SELECT %s::int4, repeat('z', 2000)",
                                        (i * 10 + k,),
                                    )
                                    for k in range(6)
                                ]
                            ),
                            20,
                        )
                        assert [r.rows[0][0] for r in results] == [
                            i * 10 + k for k in range(6)
                        ]
                        seen.append(i)
                        await conn.rollback()
                except CLEAN:
                    pass
        finally:
            await asyncio.wait_for(pool.close(), 20)
        return seen

    seen = run(go(), timeout=90)
    assert 0 in seen and 3 in seen
