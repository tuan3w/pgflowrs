"""Anti-staleness: a read must reflect the database at the time of the call.

Guards against any caching of rows, results or entities across statements."""

from __future__ import annotations

import asyncio

from sqlalchemy import delete, func, insert, select, update

from test_session import Owner, Thing, with_env


def test_repeated_reads_see_every_change_made_elsewhere(dsn):
    async def body(env) -> None:
        stmt = select(Owner).where(Owner.id == 1)
        cols = select(Owner.name, Owner.active).where(Owner.id == 1)
        cnt = select(func.count()).select_from(Owner)
        for n in range(6):
            async with env.engine.begin() as conn:
                await conn.execute(
                    update(Owner)
                    .where(Owner.id == 1)
                    .values(name=f"v{n}", active=n % 2 == 0)
                )
                await conn.execute(
                    insert(Owner).values(id=100 + n, name="x", active=True)
                )
            async with env.fast() as s:
                assert (await s.execute(stmt)).scalar_one().name == f"v{n}"
                assert tuple((await s.execute(cols)).one()) == (f"v{n}", n % 2 == 0)
                assert await s.scalar(cnt) == 4 + n + 1
                assert (await s.get(Owner, 100 + n)).name == "x"
                assert (await s.get(Owner, 100 + n + 1)) is None
        async with env.engine.begin() as conn:
            await conn.execute(delete(Owner).where(Owner.id >= 100))
        async with env.fast() as s:
            assert await s.scalar(cnt) == 4
            assert await s.get(Owner, 100) is None

    with_env(dsn, body)


def test_one_session_does_not_serve_other_sessions_rows(dsn):
    async def body(env) -> None:
        async with env.fast() as a, env.fast() as b:
            oa = (await a.execute(select(Owner).where(Owner.id == 2))).scalar_one()
            ob = (await b.execute(select(Owner).where(Owner.id == 2))).scalar_one()
            assert oa is not ob
            oa.name = "changed in a"
            await a.commit()
            assert ob.name == "owner 2"
            async with env.fast() as c:
                assert (await c.get(Owner, 2)).name == "changed in a"
            await b.refresh(ob)
            assert ob.name == "changed in a"
            await a.execute(update(Owner).where(Owner.id == 2).values(name="owner 2"))
            await a.commit()

    with_env(dsn, body)


def test_concurrent_sessions_get_their_own_rows(dsn):
    async def body(env) -> None:
        async def one(i: int):
            async with env.fast() as s:
                o = await s.get(Owner, 1 + i % 4)
                rows = (
                    await s.scalars(
                        select(Thing).where(Thing.owner_id == o.id).order_by(Thing.id)
                    )
                ).all()
                return o.id, len(rows), rows[0].owner_id

        got = await asyncio.gather(*(one(i) for i in range(200)))
        assert got == [(1 + i % 4, 6, 1 + i % 4) for i in range(200)]

    with_env(dsn, body)
