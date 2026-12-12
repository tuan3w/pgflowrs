"""pgflowrs.fast: SQLAlchemy reads on the driver's own pool."""

import asyncio
import datetime
import decimal
import enum
import uuid

import pytest

sa = pytest.importorskip("sqlalchemy")


def _url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


class Color(enum.Enum):
    red = "red"
    blue = "blue"


def _models():
    from sqlalchemy import JSON, DateTime, Enum, Numeric, String, Uuid
    from sqlalchemy.dialects.postgresql import JSONB
    from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

    class Base(DeclarativeBase):
        pass

    class Thing(Base):
        __tablename__ = "pf_fast_things"
        id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
        name: Mapped[str] = mapped_column(String)
        color: Mapped[Color] = mapped_column(Enum(Color, name="pf_fast_color"))
        amount: Mapped[decimal.Decimal] = mapped_column(Numeric(12, 2))
        at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
        meta: Mapped[dict] = mapped_column(JSONB().with_variant(JSON(), "sqlite"))

    return Thing


def _run(dsn, body):
    import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401  registers the dialect
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from pgflowrs.fast import FastDB

    thing = _models()

    async def run():
        engine = create_async_engine(_url(dsn) + "?lazy_begin=1", pool_size=2)
        ids = [uuid.uuid4() for _ in range(6)]
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS pf_fast_things"))
            await conn.execute(text("DROP TYPE IF EXISTS pf_fast_color"))
            await conn.run_sync(lambda sync_conn: thing.__table__.create(sync_conn))
            for i, uid in enumerate(ids):
                await conn.execute(
                    thing.__table__.insert().values(
                        id=uid,
                        name=f"n{i}",
                        color=Color.red if i % 2 else Color.blue,
                        amount=decimal.Decimal(f"{i}.50"),
                        at=datetime.datetime(2026, 1, 1 + i, tzinfo=datetime.timezone.utc),
                        meta={"i": i, "l": [1, 2]},
                    )
                )
        db = FastDB.from_engine(engine, max_size=3)
        try:
            await body(engine, db, thing, ids)
        finally:
            await db.close()
            async with engine.begin() as conn:
                await conn.execute(text("DROP TABLE IF EXISTS pf_fast_things"))
                await conn.execute(text("DROP TYPE IF EXISTS pf_fast_color"))
            await engine.dispose()

    asyncio.run(run())


def test_fast_returns_what_the_engine_returns(dsn):
    from sqlalchemy import bindparam, func, select, text

    async def body(engine, db, thing, ids):
        statements = [
            (select(thing.id, thing.name, thing.color, thing.amount, thing.at, thing.meta)
             .order_by(thing.name), None),
            (select(thing).where(thing.name == "n3"), None),
            (select(thing.name).where(thing.id.in_(ids[:3])).order_by(thing.name), None),
            (select(thing.name).where(thing.name == bindparam("nm")), {"nm": "n2"}),
            (select(func.count(), func.max(thing.amount), func.min(thing.at)), None),
            (text("SELECT id, name FROM pf_fast_things WHERE name = :n"), {"n": "n1"}),
            (text("WITH c AS (SELECT name FROM pf_fast_things) SELECT count(*) FROM c"), None),
            (select(thing.name).order_by(thing.name).limit(2).offset(1), None),
        ]
        for statement, params in statements:
            async with engine.connect() as conn:
                expected = (await conn.execute(statement, params or {})).all()
            got = (await db.execute(statement, params)).all()
            assert [tuple(r) for r in got] == [tuple(r) for r in expected]
            for got_row, expected_row in zip(got, expected):
                assert [type(v) for v in got_row] == [type(v) for v in expected_row]

        row = (await db.execute(select(thing.id, thing.name).where(thing.name == "n1"))).first()
        assert row.name == "n1" and row._mapping[thing.__table__.c.id] == row.id
        names = (await db.execute(select(thing.name).order_by(thing.name))).scalars().all()
        assert names == [f"n{i}" for i in range(6)]
        assert (await db.execute(select(func.count()).select_from(thing))).scalar_one() == 6

    _run(dsn, body)


def test_fast_is_read_only_and_leaves_no_transaction(dsn):
    from sqlalchemy import exc, select, text

    async def body(engine, db, thing, ids):
        for statement in (
            thing.__table__.insert().values(name="x"),
            select(thing.id).with_for_update(),
            text("SELECT pg_advisory_xact_lock(1)"),
            text("UPDATE pf_fast_things SET name = 'z'"),
        ):
            with pytest.raises(exc.ArgumentError):
                await db.execute(statement)
        with pytest.raises(exc.ProgrammingError):
            await db.execute(text("SELECT * FROM pf_fast_no_such_table"))
        results = await asyncio.gather(
            *[db.execute(select(thing.name).where(thing.name == f"n{i % 6}")) for i in range(60)]
        )
        assert all(len(r.all()) == 1 for r in results)
        assert not any(c._state.in_transaction for c in db._pool._all)

    _run(dsn, body)


def test_fast_replaces_a_connection_the_server_dropped(dsn):
    from sqlalchemy import select, text

    async def body(engine, db, thing, ids):
        assert (await db.execute(select(thing.name).limit(1))).all()
        victim = db._pool._all[0]
        pid = (await db.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
        for _ in range(50):
            if victim._state.peek_alive() is False:
                break
            await asyncio.sleep(0.02)
        assert (await db.execute(select(thing.name).order_by(thing.name))).all()

    _run(dsn, body)
