"""The lazy transaction block of ``pgflowrs.orm`` and the type recovery of the engine.

``Orm.transaction()`` reads outside any block until the first statement that is not a plain
SELECT and opens the block with that statement (``BEGIN`` rides in its flight). A statement the
server cannot type (SQLSTATE 42P18, or a NULL parameter) run through the transaction's
connection after a write must be recovered behind a savepoint, never with a ``ROLLBACK`` that
would end the block and discard the write; before the first write there is no block and the
recovery is the plain one. The rows are read back through psycopg2.
"""

import asyncio

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from sqlalchemy import Integer, String, create_engine
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

from pgflowrs.orm import Orm


class Base(DeclarativeBase):
    pass


class Loss(Base):
    __tablename__ = "orm_loss_item"
    id = mapped_column(Integer, primary_key=True)
    label = mapped_column(String)


TRIGGERS = {
    "jsonb_build_object": ("select jsonb_build_object(%s, %s)", ("k", 5), [{"k": "5"}]),
    "null_parameter": ("select %s is null", (None,), [True]),
    "text_then_value_types": (
        "select jsonb_build_object('k', %s) limit %s",
        (5, 1),
        [{"k": 5}],
    ),
}


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(dsn.replace("postgresql://", "postgresql+psycopg2://", 1))
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture(autouse=True)
def empty(dsn, schema):
    _sql(dsn, "truncate orm_loss_item")


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request, dsn, schema):
    def go(scenario):
        async def main():
            engine = create_async_engine(_async_url(dsn), pool_size=1)
            orm = Orm(engine)
            try:
                return await asyncio.wait_for(scenario(orm), 60)
            finally:
                await orm.close()
                await engine.dispose()

        if request.param == "uvloop":
            uvloop = pytest.importorskip("uvloop")
            return uvloop.run(main())
        return asyncio.run(main())

    return go


def _sql(dsn, sql):
    conn = psycopg2.connect(dsn)
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall() if cur.description else None
    finally:
        conn.close()


def ids(dsn):
    return [i for (i,) in _sql(dsn, "select id from orm_loss_item order by id")]


async def select(tx, sql, params):
    """A statement outside the facade's own queries, on the transaction's connection."""
    cur = tx._connection().cursor()
    await cur.execute(sql, params)
    return [r[0] for r in await cur.fetchall()]


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_write_then_a_statement_needing_the_recovery_keeps_the_write(
    run, dsn, trigger
) -> None:
    sql, params, expected = TRIGGERS[trigger]

    async def scenario(orm):
        async with orm.transaction() as tx:
            await tx.insert(Loss, {"id": 1, "label": "a"})
            assert await select(tx, sql, params) == expected
            await tx.insert(Loss, {"id": 2, "label": "b"})

    run(scenario)
    assert ids(dsn) == [1, 2], "the commit lost a write"


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_the_writes_around_the_recovery_are_one_block(run, dsn, trigger) -> None:
    sql, params, expected = TRIGGERS[trigger]

    async def scenario(orm):
        with pytest.raises(RuntimeError):
            async with orm.transaction() as tx:
                await tx.insert(Loss, {"id": 1, "label": "a"})
                assert await select(tx, sql, params) == expected
                await tx.insert(Loss, {"id": 2, "label": "b"})
                raise RuntimeError

    run(scenario)
    assert ids(dsn) == [], "a write ran outside the block and committed itself"


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_the_recovery_before_the_first_write_runs_outside_any_block(
    run, dsn, trigger
) -> None:
    """Lazy block: nothing is open before the first write, so nothing can be lost; the write
    that follows opens the block and a rollback undoes it."""
    sql, params, expected = TRIGGERS[trigger]

    async def scenario(orm):
        with pytest.raises(RuntimeError):
            async with orm.transaction() as tx:
                assert await select(tx, sql, params) == expected
                await tx.insert(Loss, {"id": 1, "label": "a"})
                assert await select(tx, sql, params) == expected
                raise RuntimeError
        async with orm.transaction() as tx:
            assert await select(tx, sql, params) == expected
            await tx.insert(Loss, {"id": 2, "label": "b"})

    run(scenario)
    assert ids(dsn) == [2]


@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_bulk_write_then_the_recovery_keeps_every_row(run, dsn, trigger) -> None:
    sql, params, expected = TRIGGERS[trigger]

    async def scenario(orm):
        async with orm.transaction() as tx:
            await tx.insert_many(
                Loss, [{"id": i, "label": str(i)} for i in range(1, 8)]
            )
            assert await select(tx, sql, params) == expected
            assert await tx.count(Loss) == 7
            await tx.update(Loss, 3, {"label": "x"})

    run(scenario)
    assert ids(dsn) == list(range(1, 8))


def test_a_failure_other_than_the_inference_aborts_the_block_as_postgresql_does(
    run, dsn
) -> None:
    async def scenario(orm):
        with pytest.raises(Exception):  # noqa: B017 - the facade's wrapper of 25P02
            async with orm.transaction() as tx:
                await tx.insert(Loss, {"id": 1, "label": "a"})
                with pytest.raises(Exception):  # noqa: B017 - 42P01
                    await select(tx, "select a from orm_loss_nope where a = %s", (1,))
                await tx.insert(Loss, {"id": 2, "label": "b"})

    run(scenario)
    assert ids(dsn) == []
