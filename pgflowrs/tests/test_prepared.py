"""pgflowrs.prepared: statements compiled once, stateless records.

The reference for every value is SQLAlchemy itself: ``FastDB.execute`` (same
processors, SQLAlchemy ``Row``) and the stock ``AsyncSession`` (ORM hydration).
"""

import asyncio
import datetime
import decimal
import enum
import uuid

import pytest

sa = pytest.importorskip("sqlalchemy")

UTC = datetime.timezone.utc


def _url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


class Color(enum.Enum):
    red = "red"
    blue = "blue"


def _models():
    from sqlalchemy import (
        JSON,
        BigInteger,
        Boolean,
        Date,
        DateTime,
        Double,
        Enum,
        Integer,
        Interval,
        LargeBinary,
        Numeric,
        String,
        Time,
        Uuid,
    )
    from sqlalchemy.dialects.postgresql import ARRAY, JSONB
    from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

    class Base(DeclarativeBase):
        pass

    class Wide(Base):
        __tablename__ = "pf_prep_wide"
        id: Mapped[int] = mapped_column(Integer, primary_key=True)
        big: Mapped[int | None] = mapped_column(BigInteger)
        name: Mapped[str | None] = mapped_column(String)
        flag: Mapped[bool | None] = mapped_column(Boolean)
        ratio: Mapped[float | None] = mapped_column(Double)
        amount: Mapped[decimal.Decimal | None] = mapped_column(Numeric(12, 2))
        at: Mapped[datetime.datetime | None] = mapped_column(DateTime(timezone=True))
        naive: Mapped[datetime.datetime | None] = mapped_column(DateTime)
        day: Mapped[datetime.date | None] = mapped_column(Date)
        tod: Mapped[datetime.time | None] = mapped_column(Time)
        span: Mapped[datetime.timedelta | None] = mapped_column(Interval)
        uid: Mapped[uuid.UUID | None] = mapped_column(Uuid)
        color: Mapped[Color | None] = mapped_column(Enum(Color, name="pf_prep_color"))
        meta: Mapped[dict | None] = mapped_column(JSONB)
        doc: Mapped[dict | None] = mapped_column(JSON)
        nums: Mapped[list[int] | None] = mapped_column(ARRAY(Integer))
        tags: Mapped[list[str] | None] = mapped_column(ARRAY(String))
        uids: Mapped[list[uuid.UUID] | None] = mapped_column(ARRAY(Uuid))
        blob: Mapped[bytes | None] = mapped_column(LargeBinary)
        group_id: Mapped[int] = mapped_column(Integer, default=0)

    return Wide


_COLUMNS = [
    "big",
    "name",
    "flag",
    "ratio",
    "amount",
    "at",
    "naive",
    "day",
    "tod",
    "span",
    "uid",
    "color",
    "meta",
    "doc",
    "nums",
    "tags",
    "uids",
    "blob",
]


def _rows():
    rows = []
    for i in range(1, 13):
        if i % 4 == 0:  # an all-NULL row
            rows.append({**dict.fromkeys(_COLUMNS), "id": i, "group_id": i % 3})
            continue
        rows.append(
            {
                "id": i,
                "big": i * 10**12,
                "name": f"n{i}",
                "flag": i % 2 == 0,
                "ratio": i / 4,
                "amount": decimal.Decimal(f"{i}.50"),
                "at": datetime.datetime(2026, 1, i, 10, 30, tzinfo=UTC),
                "naive": datetime.datetime(2026, 2, i, 1, 2, 3),
                "day": datetime.date(2026, 3, i),
                "tod": datetime.time(i, 5, 6),
                "span": datetime.timedelta(days=i, seconds=7),
                "uid": uuid.UUID(int=i),
                "color": Color.red if i % 2 else Color.blue,
                "meta": {"i": i, "l": [1, 2], "n": None},
                "doc": {"d": i},
                "nums": [i, None, 3] if i % 3 == 0 else [i],
                "tags": ["a", "b"] if i % 2 else [],
                "uids": [uuid.UUID(int=i), uuid.UUID(int=i + 1)],
                "blob": bytes([i, 0, 255]),
                "group_id": i % 3,
            }
        )
    return rows


def _run(dsn, body, pool=3):
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401  registers the dialect
    from pgflowrs.fast import FastDB

    wide = _models()

    async def run():
        engine = create_async_engine(_url(dsn) + "?lazy_begin=1", pool_size=2)
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS pf_prep_wide"))
            await conn.execute(text("DROP TYPE IF EXISTS pf_prep_color"))
            await conn.run_sync(lambda sync_conn: wide.__table__.create(sync_conn))
            await conn.execute(wide.__table__.insert(), _rows())
        db = FastDB.from_engine(engine, max_size=pool)
        try:
            await body(engine, db, wide)
        finally:
            await db.close()
            async with engine.begin() as conn:
                await conn.execute(text("DROP TABLE IF EXISTS pf_prep_wide"))
                await conn.execute(text("DROP TYPE IF EXISTS pf_prep_color"))
            await engine.dispose()

    asyncio.run(run())


def _flat(row, wide):
    """An ORM row with its entities spelled out as their column values."""
    out = []
    for value in row:
        if isinstance(value, wide):
            out.extend(getattr(value, c.key) for c in sa.inspect(wide).column_attrs)
        else:
            out.append(value)
    return tuple(out)


def _same(got, expected):
    """Equal values of equal types, row by row."""
    assert len(got) == len(expected)
    for got_row, expected_row in zip(got, expected):
        assert tuple(got_row) == tuple(expected_row)
        assert [type(v) for v in got_row] == [type(v) for v in expected_row]


# -- values ----------------------------------------------------------------------------


def test_prepared_values_equal_fastdb_and_the_stock_session(dsn):
    from sqlalchemy import bindparam, cast, func, literal, select, text
    from sqlalchemy.ext.asyncio import AsyncSession

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        columns = [c for c in wide.__table__.c]
        statements = [
            (select(*columns).where(wide.id == bindparam("id")), {"id": 3}),
            (
                select(*columns).where(wide.id == bindparam("id")),
                {"id": 4},
            ),  # all NULLs
            (select(*columns).where(wide.id == bindparam("id")), {"id": 999}),  # no row
            (select(*columns).order_by(wide.id), {}),
            (
                select(wide).where(wide.group_id == bindparam("g")).order_by(wide.id),
                {"g": 1},
            ),
            (
                select(wide.id, wide.color, wide.meta)
                .where(wide.color == bindparam("c"))
                .order_by(wide.id),
                {"c": Color.blue},
            ),
            (
                select(wide.name).where(wide.uid == bindparam("u")),
                {"u": uuid.UUID(int=5)},
            ),
            (
                select(wide.id).where(wide.amount == bindparam("a")),
                {"a": decimal.Decimal("6.50")},
            ),
            (
                select(wide.id).where(wide.at == bindparam("t")),
                {"t": datetime.datetime(2026, 1, 6, 10, 30, tzinfo=UTC)},
            ),
            (
                select(wide.id).where(wide.meta == bindparam("m")).order_by(wide.id),
                {"m": {"i": 6, "l": [1, 2], "n": None}},
            ),
            (
                select(wide.id)
                .where(
                    wide.id == func.any(bindparam("ids", type_=sa.ARRAY(sa.Integer)))
                )
                .order_by(wide.id),
                {"ids": [1, 5, 9, 100]},
            ),
            (
                select(wide.id)
                .where(wide.uid == func.any(bindparam("us", type_=sa.ARRAY(sa.Uuid))))
                .order_by(wide.id),
                {"us": [uuid.UUID(int=2), uuid.UUID(int=3)]},
            ),
            (
                select(wide.id).where(
                    wide.nums == bindparam("n", type_=sa.ARRAY(sa.Integer))
                ),
                {"n": [3, None, 3]},
            ),
            (
                select(
                    func.count(), func.max(wide.amount), func.min(wide.at)
                ).select_from(wide),
                {},
            ),
            (
                select(wide.group_id, func.count(), func.sum(wide.amount))
                .group_by(wide.group_id)
                .order_by(wide.group_id),
                {},
            ),
            (select(wide.name).order_by(wide.id).limit(3).offset(2), {}),
            (
                select(literal("x") + wide.name, func.count())
                .group_by(literal("x") + wide.name)
                .order_by(literal("x") + wide.name),
                {},
            ),
            (
                text("SELECT id, name, amount, color FROM pf_prep_wide WHERE id = :i"),
                {"i": 3},
            ),
            (
                select(cast(wide.amount, sa.Float), wide.span + wide.span).where(
                    wide.id == 3
                ),
                {},
            ),
        ]
        async with AsyncSession(engine) as session:
            for statement, params in statements:
                q = prepare(db, statement)
                for _ in range(2):  # the second call runs the settled decoder
                    got = await q.all(**params)
                    _same(got, (await db.execute(statement, params)).all())
                    _same(
                        got,
                        [
                            _flat(r, wide)
                            for r in (await session.execute(statement, params)).all()
                        ],
                    )
                one = await q.first(**params)
                assert one == (got[0] if got else None)
                if len(got) == 1:
                    assert (
                        await q.one(**params) == got[0] == await q.one_or_none(**params)
                    )
                    assert await q.scalar(**params) == got[0][0]
                assert await q.scalars(**params) == [r[0] for r in got]
                assert (
                    await q.mappings(**params)
                    == [dict(zip(q._layout.keys, r)) for r in got]
                    if got
                    else not await q.mappings(**params)
                )

    _run(dsn, body)


def test_select_model_is_a_stateless_record_of_its_columns(dsn):
    from sqlalchemy import bindparam, select
    from sqlalchemy import inspect as sa_inspect
    from sqlalchemy.ext.asyncio import AsyncSession

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        q = prepare(db, select(wide).where(wide.id == bindparam("id")))
        async with AsyncSession(engine, expire_on_commit=False) as session:
            for i in (1, 2, 3, 4, 5, 8):
                record = await q.one(id=i)
                model = await session.get(wide, i)
                assert type(record).__name__ == "Wide"
                assert record._fields == tuple(
                    c.key for c in sa_inspect(wide).column_attrs
                )
                for key in record._fields:
                    assert getattr(record, key) == getattr(model, key), key
                    assert type(getattr(record, key)) is type(getattr(model, key)), key
                assert record.id == i and record[0] == i
                assert not hasattr(record, "_sa_instance_state")
        a, b = await q.one(id=3), await q.one(id=3)
        assert a == b and a is not b
        assert (await q.all(id=3))[0] == a
        # unpacking and iteration are a tuple's
        id_, *_rest = a
        assert id_ == 3

    _run(dsn, body)


def test_records_work_with_pydantic_from_attributes(dsn):
    pydantic = pytest.importorskip("pydantic")
    from sqlalchemy import bindparam, select

    from pgflowrs.prepared import prepare

    class Out(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(from_attributes=True)
        id: int
        name: str | None
        color: Color | None
        amount: decimal.Decimal | None
        nums: list[int | None] | None

    async def body(engine, db, wide):
        q = prepare(db, select(wide).where(wide.id == bindparam("id")))
        out = Out.model_validate(await q.one(id=3))
        assert out.name == "n3" and out.color is Color.red and out.nums == [3, None, 3]
        outs = [
            Out.model_validate(r)
            for r in await prepare(db, select(wide).order_by(wide.id)).all()
        ]
        assert len(outs) == 12 and outs[3].name is None

    _run(dsn, body)


def test_keys_that_are_not_attribute_names_are_renamed_but_mapped(dsn):
    from sqlalchemy import func, select, text

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        q = prepare(
            db,
            select(
                func.count(), wide.name.label("_x"), wide.name, wide.id.label("class")
            )
            .where(wide.id == 1)
            .group_by(wide.name, wide.id),
        )
        (row,) = await q.all()
        assert row._fields == ("count", "_1", "name", "_3")
        assert row.count == 1 and row.name == "n1" and row[3] == 1
        (mapped,) = await q.mappings()
        assert mapped == {"count": 1, "_x": "n1", "name": "n1", "class": 1}
        text_q = prepare(
            db, text("SELECT id AS a, name AS a FROM pf_prep_wide WHERE id = 1")
        )
        (row,) = await text_q.all()
        assert tuple(row) == (1, "n1") and len(set(row._fields)) == 2

    _run(dsn, body)


# -- parameters ------------------------------------------------------------------------


def test_parameters_defaults_overrides_and_errors(dsn):
    from sqlalchemy import bindparam, exc, select

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        q = prepare(
            db,
            select(wide.id)
            .where(wide.group_id == bindparam("g"))
            .order_by(wide.id)
            .limit(2),
        )
        assert await q.scalars(g=1) == [1, 4]  # the literal limit keeps its value
        assert await q.scalars(g=1, param_1=1) == [1]  # and can be overridden by name
        assert await q.scalars(g=1) == [1, 4]  # without leaking the override
        with pytest.raises(exc.InvalidRequestError, match="'g'"):
            await q.all()
        with pytest.raises(TypeError, match="unexpected"):
            await q.all(g=1, nope=2)
        with pytest.raises(TypeError, match="unexpected"):
            await q.all(g=1, param_1=1, nope=2)
        const = prepare(db, select(wide.id).where(wide.name == "n3"))
        assert await const.scalar() == 3
        assert await const.scalar(name_1="n5") == 5
        optional = prepare(
            db, select(wide.id).where(wide.name == bindparam("n", value="n2"))
        )
        assert await optional.scalar() == 2 and await optional.scalar(n="n6") == 6
        assert await optional.scalar(n=None) is None
        # the same bind used twice is sent once
        twice = bindparam("v", type_=sa.Integer)
        both = prepare(
            db,
            select(wide.id)
            .where((wide.id == twice) | (wide.group_id + 5 == twice))
            .order_by(wide.id),
        )
        assert await both.scalars(v=2) == [2]
        assert await both.scalars(v=6) == [1, 4, 6, 7, 10]  # id 6, or group_id + 5 == 6

    _run(dsn, body)


def test_bind_processor_errors_are_statement_errors(dsn):
    from sqlalchemy import bindparam, exc, select

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        q = prepare(db, select(wide.id).where(wide.color == bindparam("c")))
        with pytest.raises(exc.StatementError) as caught:
            await q.all(c=123)
        assert isinstance(caught.value.orig, LookupError)
        # the pool is untouched and the query still works
        assert await q.scalars(c=Color.red) == [1, 3, 5, 7, 9, 11]
        r = prepare(db, select(wide.id).where(wide.name == bindparam("n")))
        with pytest.raises(exc.DBAPIError):
            await r.all(n=object())  # the driver cannot bind it

    _run(dsn, body)


def test_prepare_time_refusals(dsn):
    from sqlalchemy import bindparam, exc, func, insert, select, text, update

    from pgflowrs.fast import NotFast
    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        for statement in (
            insert(wide).values(name="x"),
            update(wide).values(name="x"),
            select(wide.id).with_for_update(),
            text("SELECT pg_advisory_xact_lock(1)"),
            text("UPDATE pf_prep_wide SET name = 'z'"),
            select(func.nextval("some_seq")),
        ):
            with pytest.raises(NotFast):
                prepare(db, statement)
        assert issubclass(NotFast, exc.ArgumentError)
        with pytest.raises(exc.ArgumentError, match="any"):
            prepare(db, select(wide.id).where(wide.id.in_([1, 2, 3])))
        with pytest.raises(exc.ArgumentError, match="any"):
            prepare(
                db, select(wide.id).where(wide.id.in_(bindparam("ids", expanding=True)))
            )
        with pytest.raises(exc.ArgumentError):
            prepare(
                db,
                select(wide.id).where(wide.id == bindparam("x", literal_execute=True)),
            )
        with pytest.raises(exc.ArgumentError):
            prepare(
                object(),
                select(wide.id),
            )
        assert prepare(db, "SELECT 1 AS one").sql == "SELECT 1 AS one"
        assert await prepare(db, "SELECT 1 AS one").scalar() == 1

    _run(dsn, body)


# -- errors, cancellation, state -------------------------------------------------------


def test_database_errors_are_dbapi_errors_and_free_the_connection(dsn):
    from sqlalchemy import exc, text

    import pgflowrs.dbapi
    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        missing = prepare(db, text("SELECT * FROM pf_prep_no_such_table"))
        with pytest.raises(exc.ProgrammingError) as caught:
            await missing.all()
        assert isinstance(caught.value.orig, pgflowrs.dbapi.ProgrammingError)
        assert "pf_prep_no_such_table" in caught.value.statement
        with pytest.raises(exc.DataError):
            await prepare(db, text("SELECT 1/0")).all()
        for _ in range(30):  # more than the pool: every error returned its connection
            with pytest.raises(exc.DBAPIError):
                await missing.all()
        assert await prepare(db, text("SELECT 7")).scalar() == 7
        assert not any(c._state.in_transaction for c in db._pool._all)

    _run(dsn, body)


def test_a_cancelled_call_leaves_the_pool_usable(dsn):
    from sqlalchemy import bindparam, func, select

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        slow = prepare(db, select(func.pg_sleep(bindparam("s"))))
        fast = prepare(db, select(wide.id).where(wide.id == bindparam("id")))
        for _ in range(4):  # more than the pool holds
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(slow.all(s=0.4), 0.05)
        task = asyncio.ensure_future(slow.all(s=0.4))
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        results = await asyncio.wait_for(
            asyncio.gather(*[fast.scalar(id=i) for i in range(1, 10)]), 20
        )
        assert results == list(range(1, 10))
        assert not any(c._state.in_transaction for c in db._pool._all)
        assert len(db._pool._all) <= 3

    _run(dsn, body)


def test_no_stale_data_across_calls_and_schema_changes(dsn):
    from sqlalchemy import bindparam, select, text

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        q = prepare(
            db,
            select(wide.id, wide.name, wide.amount).where(wide.id == bindparam("id")),
        )
        assert (await q.one(id=3)).name == "n3"
        for round_ in range(4):
            async with engine.begin() as conn:
                await conn.execute(
                    text("UPDATE pf_prep_wide SET name = :n, amount = :a WHERE id = 3"),
                    {"n": f"changed{round_}", "a": decimal.Decimal(f"{round_}.25")},
                )
            row = await q.one(id=3)
            assert row.name == f"changed{round_}" and row.amount == decimal.Decimal(
                f"{round_}.25"
            )
            assert (await q.one(id=5)).name == "n5"  # another key is not the last one's
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM pf_prep_wide WHERE id = 3"))
        assert await q.first(id=3) is None
        # the column's type changes under the prepared query: the decoder follows
        names = prepare(db, select(wide.id, wide.big).where(wide.id == bindparam("id")))
        assert (await names.one(id=5)).big == 5 * 10**12
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "ALTER TABLE pf_prep_wide ALTER COLUMN big TYPE numeric USING big::numeric"
                )
            )
        for _ in range(
            3
        ):  # (a pooled connection may hold the old plan until it is replaced)
            row = await names.one(id=5)
        assert row.big == decimal.Decimal(5 * 10**12) and isinstance(
            row.big, decimal.Decimal
        )

    _run(dsn, body)


def test_concurrent_callers_get_their_own_rows(dsn):
    from sqlalchemy import bindparam, select

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        q = prepare(db, select(wide).where(wide.id == bindparam("id")))
        others = prepare(
            db,
            select(wide.name, wide.id)
            .where(wide.group_id == bindparam("g"))
            .order_by(wide.id),
        )
        ids = [(i % 12) + 1 for i in range(300)]
        rows = await asyncio.gather(*[q.first(id=i) for i in ids])
        assert [r.id for r in rows] == ids
        mixed = await asyncio.gather(
            *[
                (q.first(id=i % 12 + 1) if i % 2 else others.all(g=i % 3))
                for i in range(120)
            ]
        )
        for i, got in enumerate(mixed):
            if i % 2:
                assert got.id == i % 12 + 1
            else:
                assert [r.id for r in got] == [r.id for r in await others.all(g=i % 3)]
        assert len(db._pool._all) <= 3
        assert not any(c._state.in_transaction for c in db._pool._all)

    _run(dsn, body)


def test_prepare_from_an_engine_uses_the_engines_fast_pool(dsn):
    from sqlalchemy import bindparam, select

    from pgflowrs.prepared import prepare
    from pgflowrs.session import close_fast

    async def body(engine, db, wide):
        q = prepare(
            engine, select(wide).where(wide.id == bindparam("id"))
        )  # AsyncEngine
        r = prepare(
            engine.sync_engine, select(wide.id).where(wide.id == bindparam("id"))
        )
        assert (await q.one(id=2)).name == "n2" and await r.scalar(id=2) == 2
        assert (await q.one(id=2)).name == "n2"
        await close_fast(engine)

    _run(dsn, body)


def test_request_hook_returns_what_a_pipeline_needs(dsn):
    from sqlalchemy import bindparam, select

    from pgflowrs.prepared import prepare

    async def body(engine, db, wide):
        q = prepare(db, select(wide).where(wide.id == bindparam("id")))
        sql, payload, decode = q._request(id=3)
        assert isinstance(sql, bytes) and payload == b"[3]"
        conn = await db._pool._acquire_conn()
        try:
            envelope = await conn._state.exec_query(sql, payload, False)
        finally:
            db._pool.release(conn)
        assert decode(envelope) == [await q.one(id=3)]
        none_sql, none_payload, _ = prepare(db, "SELECT 1")._request()
        assert none_payload is None and none_sql == b"SELECT 1"

    _run(dsn, body)
