"""``Pool(acquire_timeout=...)`` and SQLAlchemy's ``pool_timeout`` on the facades' pool.

With every connection of a pool in use, a request used to wait for ever. ``acquire_timeout`` (seconds;
``None``, the default, keeps the old behaviour) bounds that wait and raises ``PoolTimeoutError``, a
``TimeoutError``. What matters most is what the pool is afterwards: no slot of the semaphore leaked
(a pool that has lost its slots hangs), whether the wait ends by the timeout, by a cancellation, or by
a release that lands in the same turn of the event loop as the timeout.
"""

from __future__ import annotations

import asyncio
import math
import time

import pytest

sa = pytest.importorskip("sqlalchemy")

import qa_support
from sqlalchemy import Integer, create_engine, select
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

from pgflowrs import asyncapi
from pgflowrs.asyncapi import Pool, PoolTimeoutError
from pgflowrs.fast import FastDB
from pgflowrs.orm import Orm

run = qa_support.run


async def _capacity(pool: Pool, expected: int) -> None:
    """The pool serves exactly ``expected`` connections at once: that many are acquired, and one more
    waits for a release until it times out."""
    held = [await asyncio.wait_for(pool.acquire(), 5) for _ in range(expected)]
    start = time.monotonic()
    with pytest.raises(PoolTimeoutError):
        await pool.acquire()
    assert time.monotonic() - start >= pool._acquire_timeout * 0.8
    for conn in held:
        pool.release(conn)


def test_the_wait_ends_with_a_pool_timeout_error(dsn: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1, acquire_timeout=0.2)
        try:
            conn = await pool.acquire()
            start = time.monotonic()
            with pytest.raises(PoolTimeoutError) as caught:
                await pool.acquire()
            waited = time.monotonic() - start
            assert 0.15 <= waited < 3
            assert isinstance(caught.value, TimeoutError) and "max_size=1" in str(
                caught.value
            )
            assert "acquire_timeout=0.2s" in str(caught.value)
            pool.release(conn)
        finally:
            await pool.close()

    run(go())


def test_create_pool_takes_the_timeout_too(dsn: str) -> None:
    async def go() -> None:
        pool = asyncapi.create_pool(dsn, max_size=1, acquire_timeout=0.1)
        try:
            async with pool.acquire():
                with pytest.raises(PoolTimeoutError):
                    async with pool.acquire():
                        pass
        finally:
            await pool.close()

    run(go())


def test_timeouts_leave_the_capacity_intact(dsn: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=2, acquire_timeout=0.2)
        try:
            await _capacity(pool, 2)
            await _capacity(pool, 2)  # and again: nothing was lost by the first round
            first = await pool.acquire()
            second = await pool.acquire()
            for _ in range(3):
                with pytest.raises(PoolTimeoutError):
                    await pool.acquire()
            pool.release(first)
            third = await asyncio.wait_for(
                pool.acquire(), 5
            )  # a release serves the next acquirer
            assert third is first
            pool.release(second)
            pool.release(third)
            await _capacity(pool, 2)
        finally:
            await pool.close()

    run(go())


def test_many_waiters_timing_out_together_leak_nothing(dsn: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=2, acquire_timeout=0.1)
        try:
            held = [await pool.acquire(), await pool.acquire()]
            results = await asyncio.gather(
                *[pool.acquire() for _ in range(60)], return_exceptions=True
            )
            assert all(isinstance(r, PoolTimeoutError) for r in results)
            for conn in held:
                pool.release(conn)
            await _capacity(pool, 2)
        finally:
            await pool.close()

    run(go())


def test_a_release_before_the_timeout_serves_the_waiter(dsn: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1, acquire_timeout=5)
        try:
            held = await pool.acquire()
            waiter = asyncio.ensure_future(pool.acquire())
            await asyncio.sleep(0.1)
            assert not waiter.done()
            pool.release(held)
            assert await asyncio.wait_for(waiter, 2) is held
            pool.release(held)
        finally:
            await pool.close()

    run(go())


def test_without_a_timeout_the_wait_is_unbounded(dsn: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        assert pool._acquire_timeout is None
        try:
            held = await pool.acquire()
            waiter = asyncio.ensure_future(pool.acquire())
            await asyncio.sleep(0.6)
            assert not waiter.done()
            pool.release(held)
            assert await asyncio.wait_for(waiter, 2) is held
            pool.release(held)
        finally:
            await pool.close()

    run(go())


def test_a_timeout_of_zero_fails_at_once_when_full_and_serves_when_not(
    dsn: str,
) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1, acquire_timeout=0)
        try:
            held = await pool.acquire()  # a free slot is taken, whatever the timeout
            start = time.monotonic()
            with pytest.raises(PoolTimeoutError):
                await pool.acquire()
            assert time.monotonic() - start < 0.5
            pool.release(held)
            again = await pool.acquire()
            pool.release(again)
            async with pool.acquire():
                pass
        finally:
            await pool.close()

    run(go())


@pytest.mark.parametrize("timeout", [None, 5.0])
def test_cancelling_the_wait_leaves_the_capacity_intact(dsn: str, timeout) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1, acquire_timeout=timeout)
        try:
            held = await pool.acquire()
            waiters = [asyncio.ensure_future(pool.acquire()) for _ in range(5)]
            await asyncio.sleep(0.05)
            for waiter in waiters:
                waiter.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)
            pool.release(held)
            again = await asyncio.wait_for(
                pool.acquire(), 2
            )  # nobody is left in front of us
            assert again is held
            # exactly one slot: a second acquirer waits (and is cancelled again)
            blocked = asyncio.ensure_future(pool.acquire())
            await asyncio.sleep(0.1)
            assert not blocked.done()
            blocked.cancel()
            await asyncio.gather(blocked, return_exceptions=True)
            pool.release(again)
            third = await asyncio.wait_for(pool.acquire(), 2)
            pool.release(third)
        finally:
            await pool.close()

    run(go())


@pytest.mark.parametrize("release_first", [True, False])
def test_a_timeout_that_fires_while_a_connection_is_released_leaves_the_capacity_intact(
    dsn: str, release_first: bool
) -> None:
    """The release and the timeout are due in the same turn of the event loop (the loop is blocked
    for longer than both): in one order the waiter is woken and then times out, in the other it times
    out and then the release finds it gone. Either way the slot ends up free exactly once."""

    async def go() -> None:
        timeout = 0.3
        pool = Pool(dsn, max_size=1, acquire_timeout=timeout)
        try:
            held = await pool.acquire()
            loop = asyncio.get_running_loop()
            started = loop.time()
            waiter = asyncio.ensure_future(pool.acquire())
            await asyncio.sleep(
                0.02
            )  # it is waiting: its deadline is about started + timeout
            at = started + timeout + (-0.1 if release_first else 0.1)
            loop.call_at(at, pool.release, held)
            time.sleep(  # noqa: ASYNC251
                timeout + 0.25
            )  # both timers come due before the loop looks at either
            await asyncio.sleep(0.05)
            assert waiter.done()
            try:
                got = waiter.result()
            except PoolTimeoutError:
                got = None
            if (
                got is not None
            ):  # a loop where the wake-up wins: the waiter holds the connection
                pool.release(got)
            await _capacity(pool, 1)
            conn = await asyncio.wait_for(pool.acquire(), 2)
            pool.release(conn)
        finally:
            await pool.close()

    run(go())


@pytest.mark.parametrize("bad", [-1, -0.001, math.nan])
def test_the_timeout_must_not_be_negative(dsn: str, bad) -> None:
    with pytest.raises(ValueError, match="acquire_timeout"):
        Pool(dsn, acquire_timeout=bad)
    with pytest.raises(ValueError, match="acquire_timeout"):
        asyncapi.create_pool(dsn, acquire_timeout=bad)


def test_a_closed_pool_still_says_so_instead_of_timing_out(dsn: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1, acquire_timeout=5)
        held = await pool.acquire()
        waiter = asyncio.ensure_future(pool.acquire())
        await asyncio.sleep(0.05)
        await pool.close()
        with pytest.raises(asyncapi.InterfaceError, match="closed"):
            await asyncio.wait_for(waiter, 2)
        del held

    run(go())


# -- SQLAlchemy's pool_timeout, on the pool of the facades -------------------------------------------


class Base(DeclarativeBase):
    pass


class Thing(Base):
    __tablename__ = "pgf071_thing"
    id = mapped_column(Integer, primary_key=True)


@pytest.fixture(scope="module")
def thing_table(dsn):
    async def ddl(sql: str) -> None:
        conn = await asyncapi.connect(dsn)
        try:
            await conn.cursor().execute(sql)
            await conn.commit()
        finally:
            await conn.close()

    run(ddl("DROP TABLE IF EXISTS pgf071_thing"))
    run(ddl("CREATE TABLE pgf071_thing (id integer PRIMARY KEY)"))
    run(ddl("INSERT INTO pgf071_thing VALUES (1), (2), (3)"))
    yield
    run(ddl("DROP TABLE IF EXISTS pgf071_thing"))


def _engine(dsn: str, **pool_args):
    return create_async_engine(
        dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1), **pool_args
    )


def test_the_orm_honours_the_engines_pool_timeout(dsn: str, thing_table) -> None:
    async def go() -> None:
        engine = _engine(dsn, pool_size=1, max_overflow=0, pool_timeout=0.3)
        orm = Orm(engine)
        try:
            async with orm.transaction() as tx:  # the only connection is in use
                assert await tx.count(Thing) == 3
                start = time.monotonic()
                with pytest.raises(PoolTimeoutError):
                    await orm.count(Thing)
                assert 0.25 <= time.monotonic() - start < 5
                # statements sharing a flight fail the same way, with the same class
                results = await asyncio.gather(
                    *[orm.get(Thing, i) for i in (1, 2, 3, 1, 2, 3)],
                    return_exceptions=True,
                )
                assert all(isinstance(r, PoolTimeoutError) for r in results), results
                with pytest.raises(PoolTimeoutError):
                    async with orm.transaction():
                        pass
            # the transaction ended: the pool is whole
            assert await orm.count(Thing) == 3
            assert [
                r.id
                for r in await asyncio.gather(*[orm.get(Thing, i) for i in (1, 2, 3)])
            ] == [1, 2, 3]
        finally:
            await orm.close()
            await engine.dispose()

    run(go())


def test_fastdb_honours_the_engines_pool_timeout(dsn: str, thing_table) -> None:
    async def go() -> None:
        engine = _engine(dsn, pool_size=1, max_overflow=0, pool_timeout=0.3)
        db = FastDB.from_engine(engine)
        try:
            held = await db._pool.acquire()
            with pytest.raises(PoolTimeoutError):
                await db.execute(select(Thing.id))
            db._pool.release(held)
            assert (
                await db.execute(select(Thing.id).order_by(Thing.id))
            ).scalars().all() == [1, 2, 3]
        finally:
            await db.close()
            await engine.dispose()

    run(go())


def test_the_default_pool_timeout_of_the_engine_applies(dsn: str, thing_table) -> None:
    """SQLAlchemy's own default (30 s) is the engine's pool_timeout like any other: the pool the facade
    builds from the engine waits that long, no longer for ever."""

    async def go() -> None:
        engine = _engine(dsn, pool_size=1)
        orm = Orm(engine)
        try:
            assert orm._pool._acquire_timeout == 30
        finally:
            await orm.close()
            await engine.dispose()

    run(go())


def test_a_sync_engine_on_the_driver_gives_the_facade_its_timeout_too(
    dsn: str, thing_table
) -> None:
    engine = create_engine(
        dsn.replace("postgresql://", "postgresql+pgflowrs://", 1),
        pool_size=1,
        max_overflow=0,
        pool_timeout=0.2,
    )

    async def go() -> None:
        orm = Orm(engine)
        try:
            async with orm.transaction():
                with pytest.raises(PoolTimeoutError):
                    await orm.count(Thing)
        finally:
            await orm.close()

    run(go())
    engine.dispose()
