"""The column-signature memo, concurrent ``FastAsyncSession`` reads sharing a flight, and the listener-trust cache (the request-path changes).

Live tests against a server: what a repeated statement returns after its table changed, concurrent ``FastAsyncSession`` reads sharing a flight,
and ``session._ListenerGroup`` noticing a listener that is added or removed; plus a pin of what a plain lease does.
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
import qa_support

from pgflowrs import asyncapi
from pgflowrs.dbapi import ProgrammingError

run = qa_support.run


def _pool(dsn: str, **kw):
    return asyncapi.create_pool(dsn, max_size=kw.pop("max_size", 4), **kw)


async def _read(pool, sql: str, params=None):
    async with pool.acquire() as conn:
        cur = conn.cursor()
        await cur.execute(sql, params)
        return [list(r) for r in await cur.fetchall()]


# -- what a plain lease does: pinned, so that nothing ever starts to share a lease's reads behind its back ----------


def test_a_plain_lease_read_opens_its_transaction(dsn) -> None:
    async def body() -> None:
        pool = _pool(dsn)
        try:
            async with pool.acquire() as conn:
                cur = conn.cursor()
                await cur.execute("SELECT 1")
                await cur.fetchall()
                assert conn._state.in_transaction  # the first statement of a lease began its transaction
                await conn.rollback()
        finally:
            await pool.close()

    run(body(), 60)


def test_a_lease_that_writes_sees_its_own_rows_and_no_other_connection_does(dsn) -> None:
    async def body() -> None:
        pool = _pool(dsn, max_size=3)
        tag = uuid.uuid4().hex[:8]
        try:
            async with pool.acquire() as setup:
                cur = setup.cursor()
                await cur.execute("CREATE TABLE IF NOT EXISTS rp_share (tag text, n int)")
                await setup.commit()

            async def writer():
                async with pool.acquire() as conn:
                    cur = conn.cursor()
                    await cur.execute("SELECT 1")
                    await cur.execute("INSERT INTO rp_share VALUES (%(t)s, 1)", {"t": tag})
                    await cur.execute("SELECT count(*) FROM rp_share WHERE tag = %(t)s", {"t": tag})
                    mine = (await cur.fetchone())[0]
                    others = await _read(pool, "SELECT count(*) FROM rp_share WHERE tag = %(t)s", {"t": tag})
                    await conn.rollback()
                    return mine, others[0][0]

            results = await asyncio.gather(writer(), *[_read(pool, "SELECT 2") for _ in range(10)])
            assert results[0] == (1, 0), "read-your-writes in the transaction, and no uncommitted row for another connection"
            assert await _read(pool, "SELECT count(*) FROM rp_share WHERE tag = %(t)s", {"t": tag}) == [[0]]
        finally:
            await pool.close()

    run(body(), 120)


def test_a_repeatable_read_lease_keeps_its_snapshot(dsn) -> None:
    async def body() -> None:
        pool = _pool(dsn, max_size=3)
        try:
            async with pool.acquire() as setup:
                cur = setup.cursor()
                await cur.execute("CREATE TABLE IF NOT EXISTS rp_snap (n int)")
                await cur.execute("DELETE FROM rp_snap")
                await cur.execute("INSERT INTO rp_snap VALUES (1)")
                await setup.commit()
            async with pool.acquire() as reader:
                cur = reader.cursor()
                await cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                await cur.execute("SELECT count(*) FROM rp_snap")
                before = (await cur.fetchone())[0]
                async with pool.acquire() as other:
                    oc = other.cursor()
                    await oc.execute("INSERT INTO rp_snap VALUES (2)")
                    await other.commit()
                await cur.execute("SELECT count(*) FROM rp_snap")
                after = (await cur.fetchone())[0]
                await reader.rollback()
            assert (before, after) == (1, 1), "a REPEATABLE READ lease keeps one snapshot"
        finally:
            await pool.close()

    run(body(), 120)


def test_the_transaction_clock_is_the_leases(dsn) -> None:
    async def body() -> None:
        pool = _pool(dsn)
        try:
            async with pool.acquire() as conn:
                cur = conn.cursor()
                await cur.execute("SELECT now()")
                first = (await cur.fetchone())[0]
                await asyncio.sleep(0.05)
                await cur.execute("SELECT now()")
                second = (await cur.fetchone())[0]
                await conn.rollback()
            assert first == second, "now() is the transaction's: both reads belong to the lease's own transaction"
        finally:
            await pool.close()

    run(body(), 60)


# -- the column-signature memo ---------------------------------------------------------------------


def test_a_repeated_statement_sees_the_columns_its_table_has_now(dsn) -> None:
    async def body() -> None:
        conn = await asyncapi.connect(dsn)
        try:
            cur = conn.cursor()
            await cur.execute("DROP TABLE IF EXISTS rp_cols")
            await cur.execute("CREATE TABLE rp_cols (a int, b text)")
            await cur.execute("INSERT INTO rp_cols VALUES (1, 'x')")
            await conn.commit()
            sql = "SELECT * FROM rp_cols"
            for _ in range(4):  # the memo learns the statement's columns
                await cur.execute(sql)
                assert [d[0] for d in cur.description] == ["a", "b"] and [list(r) for r in await cur.fetchall()] == [[1, "x"]]
                assert [[list(r) for r in x.rows] for x in await conn.pipeline([sql])] == [[[1, "x"]]]
            await cur.execute("ALTER TABLE rp_cols ADD COLUMN c numeric DEFAULT 2.5")
            await conn.commit()
            await cur.execute(sql)
            assert [d[0] for d in cur.description] == ["a", "b", "c"]
            rows = await cur.fetchall()
            assert [str(v) for v in rows[0]] == ["1", "x", "2.5"]
            res = (await conn.pipeline([sql]))[0]
            assert [d[0] for d in res.description] == ["a", "b", "c"] and len(res.rows[0]) == 3
            await cur.execute("ALTER TABLE rp_cols ALTER COLUMN a TYPE text USING a::text")
            await conn.commit()
            await cur.execute(sql)
            assert (await cur.fetchall())[0][0] == "1" and cur.description[0][0] == "a"
            await cur.execute("DROP TABLE rp_cols")
            await conn.commit()
        finally:
            await conn.close()

    run(body(), 60)


# -- FastAsyncSession reads sharing a flight and the listener-trust cache ---------------------------------


def _engine(dsn: str):
    import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401
    from sqlalchemy.ext.asyncio import create_async_engine

    return create_async_engine(dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1), pool_size=4, max_overflow=0)


def test_concurrent_fast_session_reads_share_flights_and_fail_alone(dsn) -> None:
    sa = pytest.importorskip("sqlalchemy")
    from pgflowrs.session import FastAsyncSession

    async def body() -> None:
        engine = _engine(dsn)
        try:
            async def one(i: int):
                async with FastAsyncSession(bind=engine, expire_on_commit=False) as s:
                    return (await s.execute(sa.text(f"SELECT {i} AS n, pg_typeof({i}) AS t"))).all()

            async def bad():
                async with FastAsyncSession(bind=engine, expire_on_commit=False) as s:
                    return (await s.execute(sa.text("SELECT nope_column"))).all()

            for _ in range(4):
                out = await asyncio.gather(*[one(i) for i in range(20)], bad(), *[one(100 + i) for i in range(10)], return_exceptions=True)
                assert isinstance(out[20], Exception)
                good = out[:20] + out[21:]
                assert [r[0][0] for r in good] == [*range(20), *range(100, 110)]
        finally:
            await engine.dispose()

    run(body(), 120)


def test_the_listener_trust_cache_notices_a_listener_added_and_removed(dsn) -> None:
    pytest.importorskip("sqlalchemy")
    from sqlalchemy import event

    from pgflowrs import session as ps

    engine = _engine(dsn)
    sync_engine = engine.sync_engine
    try:
        assert ps._listeners_trusted(sync_engine) is True
        for _ in range(3):  # a warm cache answers the same
            assert ps._listeners_trusted(sync_engine) is True

        def listener(*args):  # not one the fast path can honour (a statement listener of the application)
            return None

        event.listen(sync_engine, "before_cursor_execute", listener)
        assert ps._listeners_trusted(sync_engine) is False, "a listener added after the cache was warm must be seen"
        event.remove(sync_engine, "before_cursor_execute", listener)
        assert ps._listeners_trusted(sync_engine) is True, "and removed again"
    finally:
        run(engine.dispose(), 30)
