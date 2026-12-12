"""pgflowrs.prepared.run_pipelined / any_of: several prepared queries, one round trip,
on the connection of a session (so they see its uncommitted writes)."""

import asyncio
import uuid

import pytest

sa = pytest.importorskip("sqlalchemy")

from qa_support import run
from sqlalchemy import (
    Integer,
    String,
    Uuid,
    bindparam,
    insert,
    select,
    text,
)
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401
from pgflowrs.prepared import any_of, prepare, run_pipelined


class Base(DeclarativeBase):
    pass


class Thing(Base):
    __tablename__ = "pf_rp_thing"
    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    group: Mapped[int] = mapped_column(Integer)
    name: Mapped[str] = mapped_column(String)


IDS = [uuid.UUID(int=i) for i in range(1, 21)]


def with_env(dsn, body, timeout=60):
    async def go():
        engine = create_async_engine(
            dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)
            + "?lazy_begin=1",
            pool_size=3,
            max_overflow=0,
        )
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS pf_rp_thing"))
            await conn.run_sync(Base.metadata.create_all)
            await conn.execute(
                insert(Thing),
                [{"id": IDS[i], "group": i % 3, "name": f"n{i}"} for i in range(20)],
            )
        try:
            await body(engine, async_sessionmaker(engine, expire_on_commit=False))
        finally:
            async with engine.begin() as conn:
                await conn.execute(text("DROP TABLE IF EXISTS pf_rp_thing"))
            await engine.dispose()

    run(go(), timeout)


def test_results_equal_running_each_query_alone(dsn):
    async def body(engine, maker):
        by_ids = prepare(
            engine,
            select(Thing.id, Thing.name)
            .where(any_of(Thing.id, "ids"))
            .order_by(Thing.id),
        )
        by_group = prepare(
            engine,
            select(Thing).where(Thing.group == bindparam("g")).order_by(Thing.id),
        )
        count = prepare(engine, select(text("count(*)")).select_from(Thing))
        calls = [
            (by_ids, {"ids": IDS[:5]}),
            (by_group, {"g": 1}),
            (count, {}),
            (by_ids, {"ids": []}),
        ]
        async with maker() as session:
            got = await run_pipelined(session, calls)
        want = [await q.all(**params) for q, params in calls]
        assert got == want
        assert got[0][0].name == "n0" and len(got[1]) == 7 and got[3] == []

    with_env(dsn, body)


def test_the_queries_see_the_sessions_uncommitted_writes(dsn):
    async def body(engine, maker):
        q = prepare(engine, select(Thing.name).where(Thing.id == bindparam("i")))
        new = uuid.UUID(int=999)
        async with maker() as session:
            await session.execute(insert(Thing).values(id=new, group=9, name="fresh"))
            (rows,) = await run_pipelined(session, [(q, {"i": new})])
            assert [r.name for r in rows] == ["fresh"]
            assert await q.all(i=new) == []  # another connection does not
            await session.rollback()
            (rows,) = await run_pipelined(session, [(q, {"i": new})])
            assert rows == []

    with_env(dsn, body)


def test_accepts_connections_and_empty_calls(dsn):
    async def body(engine, maker):
        q = prepare(engine, select(Thing.name).where(Thing.id == bindparam("i")))
        assert await run_pipelined(engine, []) == []
        async with engine.connect() as conn:
            (rows,) = await run_pipelined(conn, [(q, {"i": IDS[3]})])
            assert rows[0].name == "n3"
            raw = (await conn.get_raw_connection()).driver_connection
            (rows,) = await run_pipelined(raw, [(q, {"i": IDS[4]})])
            assert rows[0].name == "n4"

    with_env(dsn, body)


def test_a_failing_statement_raises_its_error_and_the_connection_survives(dsn):
    async def body(engine, maker):
        ok = prepare(engine, select(Thing.name).where(Thing.id == bindparam("i")))
        bad = prepare(engine, select(text("1 / 0")).select_from(Thing).limit(1))
        async with maker() as session:
            with pytest.raises(DBAPIError) as info:
                await run_pipelined(
                    session, [(ok, {"i": IDS[0]}), (bad, {}), (ok, {"i": IDS[1]})]
                )
            assert "division by zero" in str(info.value.orig)
            await session.rollback()
            (rows,) = await run_pipelined(session, [(ok, {"i": IDS[2]})])
            assert rows[0].name == "n2"

    with_env(dsn, body)


def test_concurrent_sessions_and_cancellation(dsn):
    async def body(engine, maker):
        q = prepare(
            engine,
            select(Thing.name).where(any_of(Thing.id, "ids")).order_by(Thing.name),
        )

        async def one(i):
            async with maker() as session:
                (rows,) = await run_pipelined(
                    session, [(q, {"ids": IDS[i % 10 : i % 10 + 3]})]
                )
                return [r.name for r in rows]

        got = await asyncio.gather(*(one(i) for i in range(60)))
        assert got == [
            sorted(f"n{j}" for j in range(i % 10, i % 10 + 3)) for i in range(60)
        ]
        for delay in (0, 0.001, 0.003):
            task = asyncio.ensure_future(one(1))
            await asyncio.sleep(delay)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert await one(2) == ["n2", "n3", "n4"]

    with_env(dsn, body)
