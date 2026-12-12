"""``FastDB``: the reads of one event-loop turn that leave together in one flight (``_share`` / ``_flush`` / ``_dispatch`` / ``_flight``).

Live tests against a server. As for the one-shot reads (``test_one_shot_reads.py``) what is counted is what crossed the wire: a FastDB that
ran every read alone would return the same rows.
"""

from __future__ import annotations

import asyncio
import json

import pytest
import qa_support

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import exc as sa_exc  # noqa: E402

from pgflowrs import asyncapi, dbapi, fast  # noqa: E402

run = qa_support.run
SQL = "SELECT CAST(:i AS int) AS i, pg_backend_pid() AS pid"


class Wire:
    """Statements of each flight, and the statements that ran alone, since ``start``."""

    def __init__(self, monkeypatch) -> None:
        self.flights: list[list[str]] = []
        self.payloads: list[list] = []
        self.alone = 0
        self.recording = False
        wire = self
        flight, execute = asyncapi._ConnState.execute_independent_payload, asyncapi.AsyncCursor.execute

        async def execute_independent_payload(state, payload, *args, **kw):
            if wire.recording:
                items = json.loads(payload)
                wire.payloads.append(items)
                wire.flights.append([item[0] for item in items])
            return await flight(state, payload, *args, **kw)

        async def cursor_execute(cursor, *args, **kw):
            if wire.recording:
                wire.alone += 1
            return await execute(cursor, *args, **kw)

        monkeypatch.setattr(asyncapi._ConnState, "execute_independent_payload", execute_independent_payload)
        monkeypatch.setattr(asyncapi.AsyncCursor, "execute", cursor_execute)

    def start(self) -> None:
        self.flights.clear()
        self.payloads.clear()
        self.alone = 0
        self.recording = True


def _db(dsn: str, size: int = 3):
    import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1), pool_size=2)
    return engine, fast.FastDB.from_engine(engine, max_size=size)


async def _warm(db, n: int) -> None:
    async def hold() -> None:
        await db.execute("SELECT pg_sleep(0.02)")

    await asyncio.gather(*[hold() for _ in range(n)])


def _rows(result) -> list:
    return [list(r) for r in result.all()]


# -- sharing --------------------------------------------------------------------------------------------------


def test_the_first_read_of_a_burst_runs_alone_and_the_rest_fly_together(dsn, monkeypatch) -> None:
    wire = Wire(monkeypatch)

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            wire.start()
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(13)])
            rows = [_rows(r)[0] for r in out]
            assert [r[0] for r in rows] == list(range(13))
            assert wire.alone == 1, wire.alone
            assert len(wire.flights) == 1 and len(wire.flights[0]) == 12, wire.flights
            assert db._active == 0 and not db._queue and not db._scheduled and not db._flights
            assert db._pool._sem._value == 3
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_lone_read_goes_straight_to_a_connection(dsn, monkeypatch) -> None:
    wire = Wire(monkeypatch)

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 1)
            wire.start()
            assert _rows(await db.execute(SQL, {"i": 5}))[0][0] == 5
            assert wire.alone == 1 and wire.flights == []
            assert db._active == 0
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_big_burst_is_cut_into_flights_within_the_pool_size(dsn, monkeypatch) -> None:
    wire = Wire(monkeypatch)

    async def body() -> None:
        engine, db = _db(dsn, 2)
        try:
            await _warm(db, 2)
            wire.start()
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(100)])
            rows = [_rows(r)[0] for r in out]
            assert [r[0] for r in rows] == list(range(100))
            assert len({r[1] for r in rows}) <= 2
            assert wire.alone + sum(len(f) for f in wire.flights) == 100
            assert len(wire.flights) >= 3 and all(2 <= len(f) <= fast._MAX_FLIGHT for f in wire.flights), [len(f) for f in wire.flights]
            assert db._active == 0 and db._pool._sem._value == 2
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


# -- failures -----------------------------------------------------------------------------------------------------


def test_a_failing_read_fails_only_its_caller_and_nothing_behind_it_runs_again(dsn, monkeypatch) -> None:
    wire = Wire(monkeypatch)

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            wire.start()
            jobs = [db.execute(SQL, {"i": i}) for i in range(3)]
            jobs.append(db.execute("SELECT 1 / CAST(:z AS int)", {"z": 0}))
            jobs += [db.execute(SQL, {"i": i}) for i in range(4, 8)]
            out = await asyncio.gather(*jobs, return_exceptions=True)
            assert [_rows(o)[0][0] for i, o in enumerate(out) if i != 3] == [0, 1, 2, 4, 5, 6, 7]
            assert isinstance(out[3], sa_exc.DBAPIError) and isinstance(out[3].orig, dbapi.DataError), out[3]
            assert wire.alone == 1 and len(wire.flights) == 1 and len(wire.flights[0]) == 7, (wire.alone, wire.flights)
            assert db._active == 0 and db._pool._sem._value == 3
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


class _Tamper:
    def __init__(self, monkeypatch, how: str, message: str = "boom") -> None:
        self.how, self.message, self.calls = "none", message, 0
        self.armed = how  # switched on by ``arm()`` once the pool is warm: warming up is a burst too
        outer = self
        inner = asyncapi._ConnState.execute_independent_payload

        async def execute_independent_payload(state, payload, *args, **kw):
            outer.calls += 1
            if outer.how == "dies":
                raise dbapi.OperationalError(outer.message)
            envelope = await inner(state, payload, *args, **kw)
            if outer.how == "aborted":
                envelope["results"][1] = {"error": {"aborted": True, "message": "not sent"}}
            elif outer.how == "short":
                envelope["results"] = envelope["results"][:-1]
            return envelope

        monkeypatch.setattr(asyncapi._ConnState, "execute_independent_payload", execute_independent_payload)

    def arm(self) -> None:
        self.how, self.calls = self.armed, 0


def test_a_statement_the_engine_did_not_send_runs_again_alone(dsn, monkeypatch) -> None:
    wire = Wire(monkeypatch)
    tamper = _Tamper(monkeypatch, "aborted")

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            tamper.arm()
            wire.start()
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(5)])
            assert [_rows(r)[0][0] for r in out] == list(range(5))
            assert tamper.calls == 1
            assert wire.alone == 2, "the statement that was not sent should run again, alone, once (plus the first of the burst)"
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_flight_that_dies_fails_its_callers_and_the_pool_recovers(dsn, monkeypatch) -> None:
    tamper = _Tamper(monkeypatch, "dies", "an ordinary failure")

    async def body() -> None:
        unretrieved: list[str] = []
        asyncio.get_running_loop().set_exception_handler(lambda _l, ctx: unretrieved.append(str(ctx.get("message"))))
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            size = len(db._pool._all)
            tamper.arm()
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(6)], return_exceptions=True)
            assert all(isinstance(o, sa_exc.DBAPIError) for o in out[1:]), out
            assert tamper.calls == 1 and db._active == 0 and db._pool._sem._value == 3 and len(db._pool._all) == size, "an ordinary failure must keep the connection"
            tamper.how = "none"
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(6)])
            assert [_rows(r)[0][0] for r in out] == list(range(6))
            import gc

            gc.collect()
            await asyncio.sleep(0.05)
            assert unretrieved == [], unretrieved
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_flight_that_finds_its_connection_dead_drops_it(dsn, monkeypatch) -> None:
    tamper = _Tamper(monkeypatch, "dies", "server closed the connection unexpectedly")

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            before = list(db._pool._all)
            tamper.arm()
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(6)], return_exceptions=True)
            assert all(isinstance(o, sa_exc.DBAPIError) for o in out[1:])
            assert tamper.calls == 1 and db._pool._sem._value == 3
            assert len(db._pool._all) == len(before) - 1, "a connection the dialect calls dead stayed in the pool"
            tamper.how = "none"
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(6)])
            assert [_rows(r)[0][0] for r in out] == list(range(6))
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_calls_cancelled_while_queued_or_in_flight_leave_the_rest_intact(dsn) -> None:
    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            for delay in (0, 0.0005, 0.002, 0.01):
                tasks = [asyncio.ensure_future(db.execute("SELECT pg_sleep(0.003), CAST(:i AS int) AS i", {"i": i})) for i in range(12)]
                await asyncio.sleep(delay)
                for i in range(0, 12, 3):
                    tasks[i].cancel()
                out = await asyncio.gather(*tasks, return_exceptions=True)
                for i, o in enumerate(out):
                    if isinstance(o, asyncio.CancelledError):
                        assert i % 3 == 0
                    else:
                        assert _rows(o)[0][1] == i, (delay, i)
            await asyncio.sleep(0.05)
            assert db._active == 0 and not db._queue and not db._flights and db._pool._sem._value == 3
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_closing_fails_the_calls_in_flight_with_an_interface_error(dsn) -> None:
    async def body() -> None:
        engine, db = _db(dsn, 2)
        await _warm(db, 2)
        tasks = [asyncio.ensure_future(db.execute("SELECT pg_sleep(3), CAST(:i AS int)", {"i": i})) for i in range(8)]
        await asyncio.sleep(0.05)
        assert db._flights, "a flight in the air is not tracked, so close() cannot cancel it"
        flights = list(db._flights)
        await db.close()
        assert all(t.done() and t.cancelled() for t in flights)
        done, pending = await asyncio.wait(tasks, timeout=2)
        assert not pending
        kinds = {type(t.exception()).__name__ for t in done}
        assert kinds <= {"InterfaceError", "OperationalError", "DBAPIError"} or all(isinstance(t.exception(), sa_exc.DBAPIError) for t in done), kinds
        assert any(isinstance(t.exception(), sa_exc.InterfaceError) and "closing" in str(t.exception().orig) for t in done), "no caller saw the pool-closing error"
        assert not db._flights
        await engine.dispose()
        await _reap(dsn)

    run(body(), 60)


async def _reap(dsn: str) -> None:
    conn = await asyncapi.connect(dsn)
    conn.autocommit = True
    try:
        cur = conn.cursor()
        await cur.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() "
            "AND state = 'active' AND query LIKE '%%pg_sleep%%'"
        )
    finally:
        await conn.close()


# -- the dispatcher ------------------------------------------------------------------------------------------------


def _items(n: int):
    loop = asyncio.get_running_loop()
    return [(b"[]", loop.create_future(), b"SELECT 1", None) for _ in range(n)]


def test_dispatch_cuts_flights_by_the_estimate_and_sends_a_lone_statement_alone(dsn, monkeypatch) -> None:
    flown: list[int] = []

    async def fake_flight(self, part):
        flown.append(len(part))
        for item in part:
            item[1].set_result(("flown", True))

    monkeypatch.setattr(fast.FastDB, "_flight", fake_flight)

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            db._service = 200e-6  # two statements per flight within the budget
            batch = _items(3)
            db._dispatch(batch)
            await asyncio.sleep(0)
            assert flown == [2] and batch[0][1].result() == ("flown", True) and batch[2][1].result() is fast._ALONE
            flown.clear()
            db._service = 1e-3  # sharing would cost more than it saves
            batch = _items(5)
            db._dispatch(batch)
            assert all(i[1].result() is fast._ALONE for i in batch) and db._service == pytest.approx(0.9e-3)
            db._service = 15e-6
            batch = _items(1)
            db._dispatch(batch)
            assert batch[0][1].result() is fast._ALONE and db._service == pytest.approx(13.5e-6)
            db._service = 15e-6
            flown.clear()
            db._dispatch(_items(100))
            await asyncio.sleep(0)
            assert flown == [25, 25, 25, 25]
            for bad in (0.0, float("nan"), -1.0, 100.0):  # nonsense estimates are replaced by the starting one
                db._service = bad
                db._dispatch(_items(3))
                await asyncio.sleep(0)
                assert fast._SERVICE_FLOOR <= db._service < fast._SERVICE_CEILING, bad
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


class _Clock:
    def __init__(self, monkeypatch) -> None:
        self.elapsed = 0.0
        clock = self
        monkeypatch.setattr(fast, "perf_counter", lambda: 1000.0)
        inner = asyncapi._ConnState.execute_independent_payload

        async def execute_independent_payload(state, *args, **kw):
            out = await inner(state, *args, **kw)
            state.replied = 1000.0 + clock.elapsed
            return out

        monkeypatch.setattr(asyncapi._ConnState, "execute_independent_payload", execute_independent_payload)


def test_the_service_estimate_follows_flights_by_at_most_half_again(dsn, monkeypatch) -> None:
    clock = _Clock(monkeypatch)

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            for elapsed, before, want in [
                (5e-3, 15e-6, 22.5e-6),  # much slower than believed: up by half only
                (60e-6, 40e-6, 60e-6 / 4),  # 4 statements, faster than believed: down to what was seen
                (0.0, 33e-6, 33e-6),  # no round trip measured: unchanged
            ]:
                db._service = before
                clock.elapsed = elapsed
                out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(5)])  # the first of 5 runs alone: a flight of 4
                assert [_rows(r)[0][0] for r in out] == list(range(5))
                assert db._service == pytest.approx(want), (elapsed, before, db._service)
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_dispatcher_that_fails_fails_its_callers_with_what_it_raised(dsn, monkeypatch) -> None:
    class Stop(BaseException):
        pass

    mode: dict[str, BaseException | None] = {"raise": None}
    real = fast.FastDB._dispatch

    def broken(self, batch):
        if mode["raise"] is None:
            return real(self, batch)
        raise mode["raise"]

    monkeypatch.setattr(fast.FastDB, "_dispatch", broken)

    async def body() -> None:
        seen: list[object] = []
        asyncio.get_running_loop().set_exception_handler(lambda _l, ctx: seen.append(ctx.get("exception")))
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            mode["raise"] = RuntimeError("the dispatcher failed")
            db._service = 77e-6
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(5)], return_exceptions=True)
            assert _rows(out[0])[0][0] == 0  # the first of the burst ran alone
            assert all(isinstance(o, RuntimeError) for o in out[1:]), out
            assert db._service == fast._SERVICE_FIRST and not db._queue and not db._scheduled
            assert seen == [], f"an ordinary exception reached the loop: {seen}"
            mode["raise"] = Stop()
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(4)], return_exceptions=True)
            assert all(isinstance(o, sa_exc.DBAPIError) and isinstance(o.orig, dbapi.InterfaceError) and "Stop" in str(o.orig) for o in out[1:]), out
            assert len(seen) == 1 and isinstance(seen[0], Stop), seen
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_dispatch_that_fails_half_way_does_not_answer_a_caller_twice(dsn, monkeypatch) -> None:
    armed = {"on": False}
    real = fast.FastDB._dispatch

    def half(self, batch):
        if not armed["on"]:
            return real(self, batch)
        batch[0][1].set_result(fast._ALONE)
        raise RuntimeError("half way")

    monkeypatch.setattr(fast.FastDB, "_dispatch", half)

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            armed["on"] = True
            out = await asyncio.wait_for(asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(5)], return_exceptions=True), 10)
            assert _rows(out[0])[0][0] == 0 and _rows(out[1])[0][0] == 1  # the second ran alone as it was told to
            assert all(isinstance(o, RuntimeError) for o in out[2:]), out
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_connection_that_died_while_idle_is_replaced_and_a_transaction_is_rolled_back(dsn) -> None:
    async def body() -> None:
        engine, db = _db(dsn, 2)
        try:
            await _warm(db, 1)
            conn = db._pool._all[0]
            conn._state.failed = True  # what a FATAL from the server leaves behind
            assert _rows(await db.execute(SQL, {"i": 9}))[0][0] == 9
            assert conn not in db._pool._all
            assert db._active == 0 and db._pool._sem._value == 2
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


@pytest.mark.parametrize(
    "sql, ok",
    [
        ("SELECT 1", True),
        ("  select 1 from t", True),
        ("WITH x AS (SELECT 1) SELECT * FROM x", True),
        ("WITH x AS (INSERT INTO t VALUES (1) RETURNING 1) SELECT * FROM x", False),
        ("WITH x AS (SELECT nextval('s')) SELECT * FROM x", False),
        ("INSERT INTO t VALUES (1)", False),
        ("", False),
        ("   ", False),
        ("SELECT 1 FOR UPDATE", False),
    ],
)
def test_what_counts_as_a_read(sql, ok) -> None:
    assert fast._read_only(sql) is ok


# -- more of what a flight must survive ---------------------------------------------------------------------------


def test_a_reply_that_does_not_match_its_statements_runs_each_alone_again(dsn, monkeypatch) -> None:
    wire = Wire(monkeypatch)
    tamper = _Tamper(monkeypatch, "short")

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            tamper.arm()
            wire.start()
            out = await asyncio.gather(*[db.execute(SQL, {"i": i}) for i in range(6)])
            assert [_rows(r)[0][0] for r in out] == list(range(6))
            assert tamper.calls == 1 and len(wire.flights) == 1 and len(wire.flights[0]) == 5
            assert wire.alone == 6, "the first read of the burst ran alone, and the five of the unusable flight ran again alone"
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_cancelled_queued_call_does_not_fail_its_neighbours_when_everything_runs_alone(dsn) -> None:
    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            db._service = 1e-3  # sharing would cost more than it saves: the dispatcher sends every read alone
            tasks = [asyncio.ensure_future(db.execute(SQL, {"i": i})) for i in range(6)]
            await asyncio.sleep(0)  # all queued but the first, the flush is the next callback
            tasks[3].cancel()
            out = await asyncio.gather(*tasks, return_exceptions=True)
            assert isinstance(out[3], asyncio.CancelledError)
            assert [_rows(o)[0][0] for i, o in enumerate(out) if i != 3] == [0, 1, 2, 4, 5]
            assert db._active == 0 and not db._queue and db._pool._sem._value == 3
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_connection_that_fails_a_lone_read_with_a_disconnect_is_dropped(dsn, monkeypatch) -> None:
    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 1)
            before = list(db._pool._all)
            execute = asyncapi.AsyncCursor.execute

            async def failing(cursor, *args, **kw):
                raise dbapi.OperationalError("server closed the connection unexpectedly")

            monkeypatch.setattr(asyncapi.AsyncCursor, "execute", failing)
            with pytest.raises(sa_exc.DBAPIError):
                await db.execute(SQL, {"i": 1})
            monkeypatch.setattr(asyncapi.AsyncCursor, "execute", execute)
            assert len(db._pool._all) == len(before) - 1, "a connection that failed with a disconnect went back into the pool"
            assert db._active == 0 and db._pool._sem._value == 3
            assert _rows(await db.execute(SQL, {"i": 2}))[0][0] == 2
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_lone_read_that_fails_leaves_no_transaction_on_its_connection(dsn) -> None:
    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 1)
            with pytest.raises(sa_exc.DBAPIError):
                await db.execute("SELECT 1 / CAST(:z AS int)", {"z": 0})
            assert all(not c._state.in_transaction for c in db._pool._all), "a failed read left its connection in a transaction"
            assert _rows(await db.execute(SQL, {"i": 4}))[0][0] == 4
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)


def test_a_repeated_statement_is_sent_with_its_signature_and_a_burst_is_flushed_once(dsn, monkeypatch) -> None:
    import uuid

    wire = Wire(monkeypatch)
    flushes: list[int] = []
    flush = fast.FastDB._flush

    def counting(self):
        flushes.append(len(self._queue))
        return flush(self)

    monkeypatch.setattr(fast.FastDB, "_flush", counting)
    sql = f"SELECT CAST(:i AS int) AS c_{uuid.uuid4().hex[:8]}, 'x' AS t"

    async def body() -> None:
        engine, db = _db(dsn)
        try:
            await _warm(db, 3)
            flushes.clear()
            wire.start()
            await asyncio.gather(*[db.execute(sql, {"i": i}) for i in range(5)])
            await asyncio.gather(*[db.execute(sql, {"i": i}) for i in range(5)])
            assert flushes == [4, 4], flushes  # one flush per burst: the first read of each ran alone
            one, two = wire.payloads[0][0], wire.payloads[1][0]
            assert one[2:] == [1], one
            assert two[2:] != [1], two
        finally:
            await db.close()
            await engine.dispose()

    run(body(), 60)
