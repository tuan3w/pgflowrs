"""Regressions for defects found reviewing the ORM facade and its engine entries.

* a transaction whose first statement was cancelled while the connection was still
  draining an abandoned one must still begin its transaction with the next statement;
* a flight the engine could not send (a statement that cannot be bound) must not
  corrupt the facade's service-time estimate (negative: coalescing off for good);
* the engine never writes to a socket the transport is closing;
* ``ffi_conn_feed_io`` takes a null pointer or a non-positive length as no data.
"""

import asyncio
import ctypes
import types

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from sqlalchemy import Integer, String, create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

from pgflowrs import asyncapi
from pgflowrs.orm import Orm


class Base(DeclarativeBase):
    pass


class Item(Base):
    __tablename__ = "rv_item"
    id = mapped_column(Integer, primary_key=True)
    label = mapped_column(String)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(dsn.replace("postgresql://", "postgresql+psycopg2://", 1))
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO rv_item VALUES (1, 'one'), (2, 'two'), (3, 'three')")
        )
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request, dsn, schema):
    def go(scenario, pool_size=1):
        async def main():
            engine = create_async_engine(_async_url(dsn), pool_size=pool_size)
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


def _present(dsn, key):
    conn = psycopg2.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM rv_item WHERE id = %s", (key,))
        return cur.fetchone()[0]
    finally:
        conn.close()


def test_transaction_begins_after_a_cancelled_first_statement(run, dsn):
    """The first statement of a transaction waits for the connection to drain an
    abandoned one. Cancelled there, nothing was sent: the next statement must still
    open the transaction, or it would commit on its own and survive the rollback."""
    locker = psycopg2.connect(dsn)

    async def scenario(orm):
        cur = locker.cursor()
        cur.execute("LOCK TABLE rv_item IN ACCESS EXCLUSIVE MODE")
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(orm.get(Item, 1), 0.2)  # blocked: left draining
        with pytest.raises(RuntimeError, match="boom"):
            async with orm.transaction() as tx:
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        tx.insert(Item, {"id": 90, "label": "a"}), 0.2
                    )
                locker.rollback()  # the abandoned statement finishes
                await tx.insert(Item, {"id": 91, "label": "b"})
                raise RuntimeError("boom")

    try:
        run(scenario, pool_size=1)
    finally:
        locker.rollback()
        locker.close()
    assert _present(dsn, 90) == 0
    assert _present(dsn, 91) == 0


def test_unsent_flight_keeps_the_estimate_positive(run, dsn):
    """A flight the engine answers without a round trip (one statement cannot be
    bound) leaves the previous reply time behind: the estimate must not go negative
    and switch coalescing off for good."""

    async def scenario(orm):
        for _ in range(5):
            results = await asyncio.gather(
                orm.get(Item, 1),
                orm.get(Item, 2**40),
                orm.get(Item, 2),
                orm.get(Item, 3),
                return_exceptions=True,
            )
            assert results[0].label == "one"
            assert isinstance(results[1], Exception)
            assert results[2].label == "two"
            assert results[3].label == "three"
            assert orm._service > 0
        again = await asyncio.gather(*[orm.get(Item, 1 + i % 3) for i in range(16)])
        assert [r.id for r in again] == [1 + i % 3 for i in range(16)]
        return orm._service

    assert run(scenario, pool_size=2) > 0


def test_out_fd_is_closed_with_the_transport():
    transport = types.SimpleNamespace(
        closing=False, buffered=0, is_closing=lambda: transport.closing
    )
    transport.get_write_buffer_size = lambda: transport.buffered
    state = types.SimpleNamespace(transport=transport, _tw=False, _fd=7)
    out_fd = asyncapi._ConnState._out_fd
    assert out_fd(state) == 7
    transport.closing = True
    assert out_fd(state) == -1
    transport.closing = False
    state._tw = True
    transport.buffered = 10
    assert out_fd(state) == -1
    assert state._tw is True
    transport.buffered = 0
    assert out_fd(state) == 7
    assert state._tw is False
    state.transport = None
    assert out_fd(state) == -1


def test_feed_io_takes_no_data_for_a_null_or_negative_length(dsn):
    async def main():
        conn = await asyncapi.connect(dsn)
        try:
            state = conn._state
            handle = ctypes.c_void_p(state.handle)
            io = (ctypes.c_size_t * 8)()
            for data, length in ((None, 0), (None, 5), (b"x", -1), (b"x", 0)):
                status = state.lib.feed_io(handle, data, length, -1, io)
                assert status & asyncapi._ST_READY
                assert not status & asyncapi._ST_FAILED
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            assert list(await cur.fetchone()) == [1]
        finally:
            await conn.close()

    asyncio.run(main())
