"""``Pool.release`` and the transaction a caller left open.

A connection handed back inside a transaction (an error in one, a read on a connection that is not in
autocommit) went to the next ``acquire()`` as it was: "current transaction is aborted" for the one,
uncommitted rows seen by the other. Release rolls it back, and a connection with no transaction open pays
nothing for it.
"""

from __future__ import annotations

import asyncio

import pytest
import qa_support

from pgflowrs import dbapi
from pgflowrs.asyncapi import Pool, _ConnState

run = qa_support.run

TABLE = "pool_reset_t"


@pytest.fixture()
def table(dsn: str):
    c = dbapi.connect(dsn)
    c.autocommit = True
    cur = c.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    cur.execute(f"CREATE TABLE {TABLE} (i int)")
    try:
        yield TABLE
    finally:
        cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
        c.close()


async def _scalar(conn, sql: str):
    cur = conn.cursor()
    await cur.execute(sql)
    return (await cur.fetchone())[0]


def test_an_error_inside_a_transaction_does_not_poison_the_next_lease(dsn: str, table: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        try:
            async with pool.acquire() as conn:
                first = conn
                with pytest.raises(dbapi.Error):
                    await conn.cursor().execute("SELECT 1/0")
                assert conn.in_transaction
            async with pool.acquire() as conn:
                assert conn is first
                assert await _scalar(conn, "SELECT 1") == 1
        finally:
            await pool.close()

    run(go())


def test_uncommitted_rows_are_not_visible_to_the_next_lease(dsn: str, table: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        try:
            async with pool.acquire() as conn:
                first = conn
                await conn.cursor().execute(f"INSERT INTO {TABLE} VALUES (1)")
                assert await _scalar(conn, f"SELECT count(*) FROM {TABLE}") == 1
            async with pool.acquire() as conn:
                assert conn is first
                assert not conn.in_transaction
                assert await _scalar(conn, f"SELECT count(*) FROM {TABLE}") == 0
                await conn.rollback()
        finally:
            await pool.close()

    run(go())


def test_release_without_a_context_manager_resets_too(dsn: str, table: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        try:
            conn = await pool.acquire()
            await conn.cursor().execute(f"INSERT INTO {TABLE} VALUES (1)")
            pool.release(conn)
            again = await pool.acquire()
            assert again is conn
            assert await _scalar(again, f"SELECT count(*) FROM {TABLE}") == 0
            pool.release(again)
        finally:
            await pool.close()

    run(go())


def test_a_connection_with_no_transaction_costs_nothing(dsn: str, table: str, monkeypatch) -> None:
    sent: list[bytes | str] = []
    real_nowait = _ConnState.exec_nowait
    real_query = _ConnState.exec_query

    def nowait(self, sql: bytes) -> bool:
        sent.append(sql)
        return real_nowait(self, sql)

    async def query(self, sql, *args, **kwargs):
        sent.append(sql)
        return await real_query(self, sql, *args, **kwargs)

    async def go() -> None:
        pool = Pool(dsn, max_size=2, autocommit=True)
        lazy = Pool(dsn, max_size=1, lazy_begin=True)
        try:
            async with pool.acquire() as conn:
                await conn.cursor().execute("SELECT 1")
            async with lazy.acquire() as conn:
                await conn.cursor().execute("SELECT 1")  # a plain SELECT opens no block
                assert not conn.in_transaction
            monkeypatch.setattr(_ConnState, "exec_nowait", nowait)
            monkeypatch.setattr(_ConnState, "exec_query", query)
            for _ in range(20):
                async with pool.acquire() as conn:
                    pass
                async with lazy.acquire() as conn:
                    pass
                conn = await pool.acquire()
                pool.release(conn)
            assert sent == []
            assert not pool._closing and not lazy._closing
        finally:
            await pool.close()
            await lazy.close()

    run(go())


def test_the_rollback_does_not_cost_the_caller_a_wait(dsn: str, table: str) -> None:
    """A rollback is sent by ``release`` itself, not by a task, when the connection is idle."""

    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        try:
            conn = await pool.acquire()
            await conn.cursor().execute(f"INSERT INTO {TABLE} VALUES (1)")
            pool.release(conn)
            assert not conn.in_transaction
            assert not pool._closing
            assert pool._idle.qsize() == 1
            assert conn._state.inflight  # the reply is still to come: the next statement waits for it
        finally:
            await pool.close()

    run(go())


def test_a_connection_busy_at_release_is_rolled_back_before_anyone_has_it(dsn: str, table: str) -> None:
    """A statement a cancelled caller left on the wire keeps ``release`` from sending the ROLLBACK
    itself: a task does, and the next ``acquire`` waits for it."""

    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        try:
            conn = await pool.acquire()
            await conn.cursor().execute(f"INSERT INTO {TABLE} VALUES (1)")
            slow = asyncio.ensure_future(conn.cursor().execute("SELECT pg_sleep(0.5)"))
            await asyncio.sleep(0.1)
            slow.cancel()
            with pytest.raises(asyncio.CancelledError):
                await slow
            assert conn._state.inflight
            pool.release(conn)
            assert pool._idle.qsize() == 0  # not available yet ...
            assert pool._sem.locked()  # ... and the slot is held
            again = await asyncio.wait_for(pool.acquire(), 10)
            assert again is conn
            assert await _scalar(again, f"SELECT count(*) FROM {TABLE}") == 0
            pool.release(again)
        finally:
            await pool.close()

    run(go())


def test_a_connection_whose_rollback_fails_is_dropped_and_its_slot_comes_back(
    dsn: str, table: str, monkeypatch
) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        try:
            conn = await pool.acquire()
            await conn.cursor().execute(f"INSERT INTO {TABLE} VALUES (1)")
            slow = asyncio.ensure_future(conn.cursor().execute("SELECT pg_sleep(0.5)"))
            await asyncio.sleep(0.1)
            slow.cancel()
            with pytest.raises(asyncio.CancelledError):
                await slow

            async def fail(self) -> None:
                raise dbapi.OperationalError("rollback failed")

            monkeypatch.setattr(_ConnState, "rollback", fail)
            pool.release(conn)
            fresh = await asyncio.wait_for(pool.acquire(), 10)
            assert fresh is not conn
            assert conn not in pool._all
            assert await _scalar(fresh, "SELECT 1") == 1
            pool.release(fresh)
        finally:
            await pool.close()

    run(go())


def test_closing_the_pool_while_a_rollback_is_pending_leaves_nothing_behind(dsn: str, table: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        conn = await pool.acquire()
        await conn.cursor().execute(f"INSERT INTO {TABLE} VALUES (1)")
        slow = asyncio.ensure_future(conn.cursor().execute("SELECT pg_sleep(0.5)"))
        await asyncio.sleep(0.1)
        slow.cancel()
        with pytest.raises(asyncio.CancelledError):
            await slow
        pool.release(conn)
        await asyncio.wait_for(pool.close(), 10)
        assert not pool._closing
        assert conn._state.closed

    run(go())


def test_the_orm_ends_its_transactions_itself(dsn: str, table: str, monkeypatch) -> None:
    """``Orm.transaction()`` hands the connection back with no block open: release adds no ROLLBACK."""
    pytest.importorskip("sqlalchemy")
    from sqlalchemy import Integer
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.orm import DeclarativeBase, mapped_column

    from pgflowrs.orm import Orm

    class Base(DeclarativeBase):
        pass

    class Row(Base):
        __tablename__ = TABLE
        i = mapped_column(Integer, primary_key=True)

    sent: list[bytes] = []
    real_nowait = _ConnState.exec_nowait
    real_query = _ConnState.exec_query

    def nowait(self, sql: bytes) -> bool:
        sent.append(sql)
        return real_nowait(self, sql)

    async def query(self, sql, *args, **kwargs):
        sent.append(sql if isinstance(sql, bytes) else sql.encode())
        return await real_query(self, sql, *args, **kwargs)

    async def go() -> None:
        engine = create_async_engine(
            dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1), pool_size=1
        )
        orm = Orm(engine)
        try:
            await orm.count(Row)
            monkeypatch.setattr(_ConnState, "exec_nowait", nowait)
            monkeypatch.setattr(_ConnState, "exec_query", query)
            async with orm.transaction() as tx:
                await tx.insert(Row, {"i": 7})
            with pytest.raises(RuntimeError):
                async with orm.transaction() as tx:
                    await tx.insert(Row, {"i": 8})
                    raise RuntimeError("abort")
            assert await orm.count(Row) == 1
        finally:
            await orm.close()
            await engine.dispose()

    run(go())
    assert [s for s in sent if s in (b"ROLLBACK", b"COMMIT")] == [b"COMMIT", b"ROLLBACK"]
