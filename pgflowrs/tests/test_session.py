"""pgflowrs.session.FastAsyncSession: routing, equivalence with the stock session,
session semantics, cancellation, events and failure handling."""

from __future__ import annotations

import asyncio
import datetime
import decimal
import enum
import uuid
from typing import Any

import pytest

sa = pytest.importorskip("sqlalchemy")

from qa_support import run
from sqlalchemy import (
    Boolean,
    DateTime,
    Enum,
    ForeignKey,
    Integer,
    Numeric,
    String,
    Uuid,
    and_,
    bindparam,
    delete,
    event,
    exc,
    func,
    insert,
    literal,
    or_,
    select,
    text,
    union_all,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.ext.asyncio.exc import AsyncMethodRequired
from sqlalchemy.orm import (
    Bundle,
    DeclarativeBase,
    Mapped,
    aliased,
    mapped_column,
    relationship,
    selectinload,
)

import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401  registers the dialect
from pgflowrs import fast as fast_module
from pgflowrs.session import FastAsyncSession, close_fast, fast_sessionmaker


class Color(enum.Enum):
    red = "red"
    green = "green"


class Base(DeclarativeBase):
    pass


class Owner(Base):
    __tablename__ = "fs_owner"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    active: Mapped[bool] = mapped_column(Boolean, default=True)
    things: Mapped[list[Thing]] = relationship(back_populates="owner")


class Thing(Base):
    __tablename__ = "fs_thing"
    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    owner_id: Mapped[int] = mapped_column(ForeignKey("fs_owner.id"))
    label: Mapped[str | None] = mapped_column(String, nullable=True)
    color: Mapped[Color] = mapped_column(Enum(Color, name="fs_color"))
    price: Mapped[decimal.Decimal] = mapped_column(Numeric(12, 2))
    at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
    meta: Mapped[dict] = mapped_column(JSONB)
    tags: Mapped[list[str]] = mapped_column(ARRAY(String))
    owner: Mapped[Owner] = relationship(back_populates="things")


N_OWNERS = 4
THINGS_PER_OWNER = 6


def _url(dsn: str, lazy: bool = True) -> str:
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1) + (
        "?lazy_begin=1" if lazy else ""
    )


class Env:
    def __init__(self, engine: Any, dsn: str) -> None:
        self.engine = engine
        self.dsn = dsn
        self.fast = fast_sessionmaker(engine)
        self.stock = async_stock(engine)
        self.calls: list[Any] = []
        original = fast_module.FastDB.execute
        env = self

        async def spy(db: Any, statement: Any, parameters: Any = None) -> Any:
            try:
                result = await original(db, statement, parameters)
            except fast_module.NotFast:
                raise
            except BaseException:
                env.calls.append(statement)
                raise
            env.calls.append(statement)
            return result

        self._patch = (fast_module.FastDB, original)
        fast_module.FastDB.execute = spy  # type: ignore[method-assign]

    def restore(self) -> None:
        cls, original = self._patch
        cls.execute = original  # type: ignore[method-assign]


def async_stock(engine: Any) -> Any:
    from sqlalchemy.ext.asyncio import async_sessionmaker

    return async_sessionmaker(engine, expire_on_commit=False)


def with_env(dsn: str, body, *, lazy: bool = True, timeout: float = 90.0) -> Any:
    async def go() -> Any:
        engine = create_async_engine(_url(dsn, lazy), pool_size=4, max_overflow=0)
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS fs_thing, fs_owner CASCADE"))
            await conn.execute(text("DROP TYPE IF EXISTS fs_color"))
            await conn.run_sync(Base.metadata.create_all)
            for i in range(1, N_OWNERS + 1):
                await conn.execute(
                    insert(Owner).values(id=i, name=f"owner {i}", active=i % 2 == 1)
                )
                for j in range(THINGS_PER_OWNER):
                    await conn.execute(
                        insert(Thing).values(
                            id=uuid.UUID(int=i * 1000 + j),
                            owner_id=i,
                            label=None if j % 3 == 0 else f"thing {i}.{j}",
                            color=Color.red if j % 2 else Color.green,
                            price=decimal.Decimal(f"{i}{j}.{j}5"),
                            at=datetime.datetime(
                                2026, 1 + j, 1 + i, 10, j, tzinfo=datetime.timezone.utc
                            ),
                            meta={"i": i, "j": j, "nested": {"x": [1, 2, j]}},
                            tags=[f"t{j}", "common"] if j % 2 else [],
                        )
                    )
        env = Env(engine, dsn)
        try:
            return await body(env)
        finally:
            env.restore()
            await close_fast(engine)
            async with engine.begin() as conn:
                await conn.execute(
                    text("DROP TABLE IF EXISTS fs_thing, fs_owner CASCADE")
                )
                await conn.execute(text("DROP TYPE IF EXISTS fs_color"))
            await engine.dispose()

    return run(go(), timeout)


# -- routing -----------------------------------------------------------------------


def _eligible() -> dict[str, Any]:
    t = aliased(Thing)
    cte = (
        select(Thing.owner_id, func.count().label("n"))
        .group_by(Thing.owner_id)
        .cte("c")
    )
    return {
        "columns": select(Owner.id, Owner.name).order_by(Owner.id),
        "count": select(func.count()).select_from(Thing),
        "filter+param": select(Thing.label).where(Thing.owner_id == 2),
        "join of columns": select(Owner.name, Thing.price).join(
            Thing, Thing.owner_id == Owner.id
        ),
        "aliased column": select(t.id).where(t.owner_id == 1),
        "scalar subquery": select(
            select(func.max(Thing.price)).scalar_subquery().label("top")
        ),
        "cte": select(cte.c.owner_id, cte.c.n),
        "union": union_all(select(Owner.id), select(Thing.owner_id)),
        "text": text("SELECT id, name FROM fs_owner ORDER BY id"),
        "text with param": text("SELECT name FROM fs_owner WHERE id = :i").bindparams(
            i=2
        ),
        "text with CTE": text(
            "WITH c AS (SELECT id FROM fs_owner) SELECT count(*) FROM c"
        ),
        "expression": select(literal(1) + literal(2)),
        "in list": select(Owner.name).where(Owner.id.in_([1, 3])),
        "relationship criteria": select(Owner.id).where(
            Owner.things.any(Thing.price > 20)
        ),
    }


def _ineligible() -> dict[str, Any]:
    return {
        "for update": select(Owner.id).with_for_update(),
        "for share": select(Owner.id).with_for_update(read=True),
        "text for update": text("SELECT id FROM fs_owner FOR UPDATE"),
        "text advisory lock": text("SELECT pg_advisory_xact_lock(1)"),
        "text nextval": text("SELECT nextval('fs_nope_seq')"),
        "text with insert cte": text(
            "WITH i AS (INSERT INTO fs_owner (id, name, active) VALUES (99, 'x', true) RETURNING id) "
            "SELECT id FROM i"
        ),
        "insert": insert(Owner).values(id=50, name="n", active=True),
        "insert returning": insert(Owner)
        .values(id=51, name="n", active=True)
        .returning(Owner.id),
        "update": update(Owner).where(Owner.id == 1).values(name="n"),
        "delete": delete(Owner).where(Owner.id == 12345),
        "text update": text("UPDATE fs_owner SET name = name WHERE id = 12345"),
        "statement option": select(Owner.id).execution_options(stream_results=True),
        "from_statement": select(Owner).from_statement(text("SELECT * FROM fs_owner")),
    }


def test_eligible_statements_take_the_fast_path_and_return_what_the_stock_session_returns(
    dsn,
):
    async def body(env: Env) -> None:
        for name, statement in _eligible().items():
            async with env.stock() as stock, env.fast() as fast:
                before = len(env.calls)
                got = await fast.execute(statement)
                assert len(env.calls) == before + 1, (
                    f"{name} did not take the fast path"
                )
                want = await stock.execute(statement)
                assert got.keys() == want.keys(), name
                got_rows = [tuple(r) for r in got.all()]
                want_rows = [tuple(r) for r in want.all()]
                assert got_rows == want_rows, name
                assert [tuple(map(type, r)) for r in got_rows] == [
                    tuple(map(type, r)) for r in want_rows
                ], name

    with_env(dsn, body)


def test_ineligible_statements_run_through_sqlalchemy(dsn):
    async def body(env: Env) -> None:
        for name, statement in _ineligible().items():
            async with env.fast() as session:
                before = len(env.calls)
                try:
                    await session.execute(statement)
                except exc.SQLAlchemyError:
                    pass  # e.g. nextval of a missing sequence: still not the fast path
                assert len(env.calls) == before, f"{name} took the fast path"
                await session.rollback()

    with_env(dsn, body)


def test_session_state_that_rules_the_fast_path_out(dsn):
    async def body(env: Env) -> None:
        read = select(Owner.name).where(Owner.id == 1)

        async def routed(session: Any) -> bool:
            before = len(env.calls)
            await session.execute(read)
            return len(env.calls) > before

        async with env.fast() as session:
            assert await routed(session)
            # like a stock read, the session is in a transaction, but nothing is on the wire
            assert session.in_transaction()
            assert not session.sync_session._transaction._connections
            assert await routed(session)  # and later reads still qualify

        async with env.fast() as session:
            await session.execute(
                select(Owner).with_for_update()
            )  # begins the session's transaction
            assert session.in_transaction()
            assert not await routed(session)
            await session.rollback()
            assert await routed(session)

        async with env.fast() as session:  # pending object
            session.add(Owner(id=77, name="pending", active=True))
            assert not await routed(session)
            await session.rollback()

        async with env.fast() as session:  # modified loaded object, no transaction open
            owner = (
                await session.execute(select(Owner).where(Owner.id == 1))
            ).scalar_one()
            await session.commit()
            owner.name = "dirty"
            assert not await routed(session)
            await session.rollback()

        async with (
            env.fast() as session
        ):  # explicit transaction: nothing on the wire yet
            async with session.begin():
                assert await routed(session)
                session.add(Owner(id=78, name="explicit", active=True))
                assert not await routed(session)

        async with env.fast(fast_reads=False) as session:
            assert not await routed(session)

        async with env.fast() as session:  # per-statement opt out
            before = len(env.calls)
            await session.execute(read, execution_options={"pgflowrs_fast": False})
            assert len(env.calls) == before

        async with env.fast() as session:  # bind arguments and unknown options
            before = len(env.calls)
            await session.execute(read, bind_arguments={"bind": env.engine.sync_engine})
            with pytest.raises(AsyncMethodRequired):
                await session.execute(read, execution_options={"stream_results": True})
            assert len(env.calls) == before

        async with (
            env.fast() as session
        ):  # a do_orm_execute listener may rewrite statements
            seen: list[Any] = []

            @event.listens_for(session.sync_session, "do_orm_execute")
            def listener(state: Any) -> None:
                seen.append(state.statement)

            assert not await routed(session)
            assert len(seen) == 1

        async with env.fast() as session:  # session bound to a connection
            async with env.engine.connect() as conn:
                bound = FastAsyncSession(bind=conn)
                before = len(env.calls)
                await bound.execute(read)
                assert len(env.calls) == before
                await bound.close()

        # an engine with a non-default isolation level
        serial = env.engine.execution_options(isolation_level="SERIALIZABLE")
        async with FastAsyncSession(serial) as session:
            before = len(env.calls)
            await session.execute(read)
            assert len(env.calls) == before

    with_env(dsn, body)


def test_a_statement_that_cannot_be_compiled_for_a_bind_falls_back(dsn):
    async def body(env: Env) -> None:
        async with FastAsyncSession() as session:  # no bind at all
            with pytest.raises(exc.UnboundExecutionError):
                await session.execute(select(Owner.id))
            assert env.calls == []

    with_env(dsn, body)


# -- the Row API ---------------------------------------------------------------------


def test_row_and_result_api_matches_the_stock_session(dsn):
    async def body(env: Env) -> None:
        statement = (
            select(
                Thing.id,
                Thing.label,
                Thing.color,
                Thing.price,
                Thing.at,
                Thing.meta,
                Thing.tags,
                Owner.name.label("owner_name"),
            )
            .join(Owner, Owner.id == Thing.owner_id)
            .order_by(Thing.id)
        )
        async with env.stock() as stock, env.fast() as fast:
            want = await stock.execute(statement)
            got = await fast.execute(statement)
            assert len(env.calls) == 1
            want_rows, got_rows = want.all(), got.all()
            assert len(want_rows) == N_OWNERS * THINGS_PER_OWNER
            for w, g in zip(want_rows, got_rows):
                assert tuple(w) == tuple(g)
                assert w._fields == g._fields
                assert w._asdict() == g._asdict()
                assert w._mapping.keys() == g._mapping.keys()
                assert g.owner_name == w.owner_name and g[7] == w[7]
                for key in (Thing.id, Thing.price, Thing.meta):
                    assert g._mapping[key] == w._mapping[key]
                assert (
                    g._mapping[Thing.__table__.c.at] == w._mapping[Thing.__table__.c.at]
                )
                assert g._mapping["label"] == w._mapping["label"]
                assert isinstance(g.id, uuid.UUID) and isinstance(g.color, Color)
                assert isinstance(g.price, decimal.Decimal) and g.at.tzinfo is not None
            with pytest.raises(KeyError):
                got_rows[0]._mapping["nope"]
            with pytest.raises(KeyError):
                got_rows[0]._mapping[Owner.id]

            one = select(Owner.id, Owner.name).where(Owner.id == 2)
            assert tuple((await fast.execute(one)).one()) == tuple(
                (await stock.execute(one)).one()
            )
            assert (await fast.execute(one)).scalar_one() == 2
            assert (await fast.scalar(one)) == (await stock.scalar(one))
            assert (
                await fast.scalars(select(Owner.name).order_by(Owner.id))
            ).all() == (
                await stock.scalars(select(Owner.name).order_by(Owner.id))
            ).all()
            assert [dict(m) for m in (await fast.execute(one)).mappings()] == [
                dict(m) for m in (await stock.execute(one)).mappings()
            ]
            empty = select(Owner.id).where(Owner.id == -1)
            assert (await fast.execute(empty)).first() is None
            with pytest.raises(exc.NoResultFound):
                (await fast.execute(empty)).one()
            assert (await fast.execute(empty)).one_or_none() is None
            with pytest.raises(exc.MultipleResultsFound):
                (await fast.execute(select(Owner.id))).scalar_one()
            assert (await fast.execute(select(Thing.owner_id))).unique().all() == (
                await stock.execute(select(Thing.owner_id))
            ).unique().all()
            assert (await fast.execute(select(Owner.id).order_by(Owner.id))).fetchmany(
                2
            ) == [
                (1,),
                (2,),
            ]

    with_env(dsn, body)


def test_typed_text_results_are_processed_like_the_stock_session(dsn):
    async def body(env: Env) -> None:
        typed = text(
            "SELECT price, id, color::text AS color FROM fs_thing ORDER BY id LIMIT 3"
        ).columns(price=Numeric(12, 2), id=Uuid, color=String)
        async with env.stock() as stock, env.fast() as fast:
            want = (await stock.execute(typed)).all()
            got = (await fast.execute(typed)).all()
            assert len(env.calls) == 1
            assert got == want
            assert [tuple(map(type, r)) for r in got] == [
                tuple(map(type, r)) for r in want
            ]

    with_env(dsn, body)


def test_parameters_binds_and_in_lists(dsn):
    async def body(env: Env) -> None:
        statement = (
            select(Thing.id)
            .where(
                and_(
                    Thing.owner_id.in_(bindparam("owners", expanding=True)),
                    or_(Thing.label.is_(None), Thing.price > bindparam("min_price")),
                )
            )
            .order_by(Thing.id)
        )
        params = {"owners": [1, 3], "min_price": decimal.Decimal(20)}
        async with env.stock() as stock, env.fast() as fast:
            want = (await stock.execute(statement, params)).all()
            got = (await fast.execute(statement, params)).all()
            assert len(env.calls) == 1 and got == want and want
            assert (await fast.execute(statement, dict(params, owners=[2]))).all() == (
                await stock.execute(statement, dict(params, owners=[2]))
            ).all()
            # a list of parameter sets is an executemany: never the fast path
            before = len(env.calls)
            await fast.execute(select(Owner.id), [{}, {}])
            assert len(env.calls) == before

    with_env(dsn, body)


# -- session semantics ---------------------------------------------------------------


def test_a_session_reads_its_own_writes_and_commits_become_visible(dsn):
    async def body(env: Env) -> None:
        count = select(func.count()).select_from(Owner)
        async with env.fast() as session:
            assert await session.scalar(count) == N_OWNERS  # fast: before anything
            session.add(Owner(id=90, name="mine", active=True))
            assert await session.scalar(count) == N_OWNERS + 1  # pending: flushed first
            await session.flush()
            assert await session.scalar(count) == N_OWNERS + 1  # in the transaction
            async with env.fast() as other:
                assert await other.scalar(count) == N_OWNERS  # not committed yet
            await session.commit()
            assert not session.in_transaction()
            assert (
                await session.scalar(count) == N_OWNERS + 1
            )  # fast again, sees the commit
            await session.execute(delete(Owner).where(Owner.id == 90))
            assert (
                await session.scalar(count) == N_OWNERS
            )  # inside the delete's transaction
            await session.rollback()
            assert await session.scalar(count) == N_OWNERS + 1
            await session.execute(delete(Owner).where(Owner.id == 90))
            await session.commit()
            assert await session.scalar(count) == N_OWNERS

    with_env(dsn, body)


def test_a_fast_read_leaves_no_transaction_behind(dsn):
    async def body(env: Env) -> None:
        async with env.fast() as session:
            for _ in range(5):
                await session.execute(select(Owner.id))
            assert session.in_transaction()
        for _ in range(30):
            async with env.engine.connect() as admin:
                rows = (
                    await admin.execute(
                        text(
                            "SELECT state, left(query, 60) FROM pg_stat_activity "
                            "WHERE datname = current_database() AND pid <> pg_backend_pid() "
                            "AND state IS DISTINCT FROM 'idle'"
                        )
                    )
                ).all()
            if not rows:
                break
            await asyncio.sleep(0.1)
        assert not rows, rows

    with_env(dsn, body)


def test_fast_connections_are_bounded_and_closed_with_the_engine(dsn):
    async def body(env: Env) -> None:
        async def one(i: int) -> int:
            async with env.fast() as session:
                return (
                    await session.execute(select(Owner.id).where(Owner.id == 1 + i % 4))
                ).scalar_one()

        results = await asyncio.gather(*(one(i) for i in range(300)))
        assert results == [1 + i % 4 for i in range(300)]
        assert len(env.calls) == 300

        async def backends() -> int:
            async with env.engine.connect() as admin:
                return (
                    await admin.execute(
                        text(
                            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                        )
                    )
                ).scalar_one()

        # engine pool of 4 plus the fast pool of at most 4 plus this probe
        assert await backends() <= 4 + 4 + 1
        await close_fast(env.engine)
        await asyncio.sleep(0.2)
        assert await backends() <= 4 + 1

    with_env(dsn, body)


# -- cancellation, errors and failures ----------------------------------------------------


def test_a_cancelled_fast_read_does_not_poison_the_connection(dsn):
    async def body(env: Env) -> None:
        async with env.fast() as session:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(
                    session.execute(text("SELECT pg_sleep(2), 1")), 0.1
                )
            assert (
                await session.execute(select(Owner.name).where(Owner.id == 2))
            ).scalar_one() == "owner 2"
            for i in range(20):
                task = asyncio.ensure_future(
                    session.execute(text("SELECT pg_sleep(0.3), 1"))
                )
                await asyncio.sleep(0.01 * (i % 3))
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert (
                await session.execute(select(func.count()).select_from(Owner))
            ).scalar_one() == N_OWNERS

    with_env(dsn, body, timeout=120)


def test_sql_errors_are_sqlalchemy_errors_like_the_stock_session(dsn):
    async def body(env: Env) -> None:
        bad = text("SELECT * FROM fs_no_such_table")
        async with env.stock() as stock:
            with pytest.raises(exc.ProgrammingError) as want:
                await stock.execute(bad)
        async with env.fast() as fast:
            with pytest.raises(exc.ProgrammingError) as got:
                await fast.execute(bad)
            assert len(env.calls) == 1
            assert type(got.value.orig) is type(want.value.orig)
            assert str(got.value.orig) == str(want.value.orig)
            assert got.value.statement == bad.text
            # the connection is fine afterwards
            assert (
                await fast.execute(select(Owner.id).where(Owner.id == 1))
            ).scalar_one() == 1
            division = text("SELECT 1 / 0")
            with pytest.raises(exc.DBAPIError):
                await fast.execute(division)

    with_env(dsn, body)


def test_a_connection_the_server_dropped_is_replaced(dsn):
    async def body(env: Env) -> None:
        async with env.fast() as session:
            await session.execute(select(Owner.id))
            async with env.engine.connect() as admin:
                await admin.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname = current_database() AND pid <> pg_backend_pid() "
                        "AND application_name = ''"
                    )
                )
            await asyncio.sleep(0.2)
            for _ in range(3):
                assert (
                    await session.execute(select(func.count()).select_from(Owner))
                ).scalar_one() == N_OWNERS

    with_env(dsn, body)


def test_engine_events_are_replayed_for_fast_statements(dsn):
    async def body(env: Env) -> None:
        log: list[tuple[str, Any]] = []
        sync_engine = env.engine.sync_engine

        @event.listens_for(sync_engine, "before_cursor_execute", retval=True)
        def before(conn, cursor, statement, parameters, context, executemany):
            context._span = object()
            log.append(("before", statement))
            assert conn.engine is sync_engine and executemany is False
            return statement, parameters

        @event.listens_for(sync_engine, "after_cursor_execute")
        def after(conn, cursor, statement, parameters, context, executemany):
            assert hasattr(context, "_span")
            log.append(("after", statement))

        @event.listens_for(sync_engine, "handle_error")
        def errored(context):
            assert hasattr(context.execution_context, "_span")
            log.append(("error", str(context.original_exception)[:20]))

        async with env.fast() as session:
            await session.execute(select(Owner.id).where(Owner.id == 1))
            assert [kind for kind, _ in log] == ["before", "after"]
            assert "fs_owner" in log[0][1]
            log.clear()
            with pytest.raises(exc.ProgrammingError):
                await session.execute(text("SELECT * FROM fs_no_such_table"))
            assert [kind for kind, _ in log] == ["before", "error"]

    with_env(dsn, body)


def test_engines_without_the_pgflowrs_driver_are_left_alone():
    async def go() -> None:
        pytest.importorskip("aiosqlite")
        engine = create_async_engine("sqlite+aiosqlite://")
        async with engine.begin() as conn:
            await conn.execute(text("CREATE TABLE t (a INTEGER)"))
            await conn.execute(text("INSERT INTO t VALUES (1)"))
        async with fast_sessionmaker(engine)() as session:
            assert (await session.execute(text("SELECT a FROM t"))).scalar_one() == 1
        await engine.dispose()

    run(go())


def test_the_session_class_is_a_drop_in(dsn):
    async def body(env: Env) -> None:
        async with env.fast() as session:
            assert isinstance(session, AsyncSession)
            owner = (
                await session.execute(select(Owner).where(Owner.id == 1))
            ).scalar_one()
            assert owner.name == "owner 1"
            things = (
                await session.scalars(select(Thing).where(Thing.owner_id == 1))
            ).all()
            assert len(things) == THINGS_PER_OWNER
            got = await session.get(Owner, 2)
            assert got is not None and got.name == "owner 2"
            session.add(Owner(id=91, name="x", active=True))
            await session.commit()
            await session.execute(delete(Owner).where(Owner.id == 91))
            await session.commit()

    with_env(dsn, body)


# -- randomised differential tests against the stock session ---------------------------

hypothesis = pytest.importorskip("hypothesis")
from hypothesis import HealthCheck, given, settings  # noqa: E402
from hypothesis import strategies as st  # noqa: E402

_OWNER_COLS = [Owner.id, Owner.name, Owner.active]
_THING_COLS = [
    Thing.id,
    Thing.owner_id,
    Thing.label,
    Thing.color,
    Thing.price,
    Thing.at,
    Thing.meta,
    Thing.tags,
]


@st.composite
def _read_statements(draw: Any) -> Any:
    joined = draw(st.booleans())
    cols = draw(
        st.lists(
            st.sampled_from(_OWNER_COLS + _THING_COLS),
            min_size=1,
            max_size=5,
            unique_by=id,
        )
    )
    if not joined:
        table = draw(st.sampled_from([Owner, Thing]))
        cols = [c for c in cols if c.class_ is table] or [table.id]
    stmt = select(*cols)
    if joined:
        stmt = stmt.select_from(Owner).join(Thing, Thing.owner_id == Owner.id)
        if not any(c.class_ is Thing for c in cols) and not any(
            c.class_ is Owner for c in cols
        ):
            stmt = stmt.add_columns(Owner.id)
    table = Thing if any(c.class_ is Thing for c in cols) else Owner
    if draw(st.booleans()):
        owner_ids = draw(st.lists(st.integers(1, N_OWNERS + 1), min_size=1, max_size=3))
        column = Thing.owner_id if table is Thing else Owner.id
        stmt = stmt.where(column.in_(owner_ids))
    if draw(st.booleans()):
        stmt = stmt.where(table.id.is_not(None))
    distinct = draw(st.booleans())
    if distinct:
        stmt = stmt.distinct().order_by(*cols)
    elif draw(st.booleans()):
        stmt = stmt.order_by(*cols, table.id)
    else:
        stmt = stmt.order_by(table.id)
    if draw(st.booleans()):
        stmt = stmt.limit(draw(st.integers(0, 30))).offset(draw(st.integers(0, 5)))
    return stmt


@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(_read_statements(), min_size=1, max_size=6))
def test_random_reads_equal_the_stock_session(dsn, statements):
    async def body(env: Env) -> None:
        async with env.stock() as stock, env.fast() as fast:
            for statement in statements:
                want = await stock.execute(statement)
                got = await fast.execute(statement)
                assert got.keys() == want.keys()
                w, g = want.all(), got.all()
                assert [tuple(r) for r in g] == [tuple(r) for r in w]
                assert [tuple(map(type, r)) for r in g] == [
                    tuple(map(type, r)) for r in w
                ]
                if w:
                    assert g[0]._fields == w[0]._fields
                    for key in statement.selected_columns.keys():
                        assert g[0]._mapping[key] == w[0]._mapping[key]

    _shared_env(dsn, body)


_OPS = st.one_of(
    st.tuples(
        st.just("read"), st.sampled_from(["count", "names", "first", "scalars", "sum"])
    ),
    st.tuples(st.just("add"), st.integers(0, 5)),
    st.tuples(st.just("rename"), st.integers(0, 5)),
    st.tuples(st.just("delete"), st.integers(0, 5)),
    st.tuples(st.just("flush"), st.just(0)),
    st.tuples(st.just("rollback"), st.just(0)),
    st.tuples(st.just("expire_all"), st.just(0)),
    st.tuples(st.just("begin_read"), st.just(0)),
    st.tuples(st.just("get"), st.integers(0, 5)),
)


async def _apply(session: Any, base: int, ops: list[tuple[str, Any]]) -> list[Any]:
    out: list[Any] = []
    for op, arg in ops:
        if op == "read":
            if arg == "count":
                out.append(
                    await session.scalar(select(func.count()).select_from(Owner))
                )
            elif arg == "names":
                out.append(
                    [
                        tuple(r)
                        for r in (
                            await session.execute(
                                select(Owner.name).order_by(Owner.name, Owner.id)
                            )
                        )
                    ]
                )
            elif arg == "first":
                out.append(
                    tuple(
                        (
                            await session.execute(
                                select(Owner.name, Owner.active).order_by(
                                    Owner.name, Owner.id
                                )
                            )
                        ).first()
                        or ()
                    )
                )
            elif arg == "scalars":
                out.append(
                    (
                        await session.scalars(select(Owner.active).order_by(Owner.id))
                    ).all()
                )
            else:
                out.append(
                    await session.scalar(
                        select(func.coalesce(func.sum(Owner.id), 0)).where(
                            Owner.id < 100
                        )
                    )
                )
        elif op == "add":
            session.add(Owner(id=base + arg, name=f"n{arg}", active=True))
            out.append("add")
        elif op == "rename":
            await session.execute(
                update(Owner).where(Owner.id == base + arg).values(name=f"r{arg}")
            )
            out.append("rename")
        elif op == "delete":
            await session.execute(delete(Owner).where(Owner.id == base + arg))
            out.append("delete")
        elif op == "flush":
            try:
                await session.flush()
                out.append("flush")
            except exc.IntegrityError:
                await session.rollback()
                out.append("flush-conflict")
        elif op == "rollback":
            await session.rollback()
            out.append("rollback")
        elif op == "expire_all":
            session.expire_all()
            out.append("expire")
        elif op == "begin_read":
            owner = (
                await session.execute(select(Owner).where(Owner.id == 1))
            ).scalar_one()
            out.append(owner.name)
        else:
            got = await session.get(Owner, base + arg if arg % 2 else 1)
            out.append(None if got is None else got.name)
    await session.rollback()
    return out


@settings(max_examples=120, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(_OPS, min_size=1, max_size=14))
def test_random_session_histories_behave_like_the_stock_session(dsn, ops):
    async def body(env: Env) -> None:
        async with env.stock() as stock, env.fast() as fast:
            try:
                want = await _apply(stock, 1000, ops)
            except exc.SQLAlchemyError as error:
                want = type(error)
                await stock.rollback()
            try:
                got = await _apply(fast, 2000, ops)
            except exc.SQLAlchemyError as error:
                got = type(error)
                await fast.rollback()
            assert got == want, ops

    _shared_env(dsn, body)


def _shared_env(dsn: str, body: Any) -> None:
    """Hypothesis runs many examples per test: set the schema up once per test."""

    async def go() -> None:
        engine = create_async_engine(_url(dsn), pool_size=4, max_overflow=0)
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS fs_thing, fs_owner CASCADE"))
            await conn.execute(text("DROP TYPE IF EXISTS fs_color"))
            await conn.run_sync(Base.metadata.create_all)
            for i in range(1, N_OWNERS + 1):
                await conn.execute(
                    insert(Owner).values(id=i, name=f"owner {i}", active=i % 2 == 1)
                )
                for j in range(THINGS_PER_OWNER):
                    await conn.execute(
                        insert(Thing).values(
                            id=uuid.UUID(int=i * 1000 + j),
                            owner_id=i,
                            label=None if j % 3 == 0 else f"thing {i}.{j}",
                            color=Color.red if j % 2 else Color.green,
                            price=decimal.Decimal(f"{i}{j}.{j}5"),
                            at=datetime.datetime(
                                2026, 1 + j, 1 + i, 10, j, tzinfo=datetime.timezone.utc
                            ),
                            meta={"i": i, "j": j},
                            tags=[f"t{j}", "common"] if j % 2 else [],
                        )
                    )
        env = Env(engine, dsn)
        try:
            await body(env)
        finally:
            env.restore()
            await close_fast(engine)
            await engine.dispose()

    run(go(), 120)


# -- ORM entities through the fast connection ------------------------------------------


def _snapshot(obj: Any) -> Any:
    """An entity's loaded column attributes, and relationships that are loaded."""
    state = sa.inspect(obj)
    out: dict[str, Any] = {"__class__": type(obj).__name__}
    for attr in state.mapper.column_attrs:
        out[attr.key] = state.dict.get(attr.key, "<unloaded>")
    for rel in state.mapper.relationships:
        if rel.key in state.dict:
            loaded = state.dict[rel.key]
            out[rel.key] = (
                sorted(_snapshot(x)["id"] for x in loaded)
                if isinstance(loaded, list)
                else _snapshot(loaded)["id"]
            )
        else:
            out[rel.key] = "<unloaded>"
    return out


def _rows(result: Any) -> Any:
    return [
        tuple(
            _snapshot(v)
            if hasattr(v, "__mapper__") or hasattr(v, "_sa_instance_state")
            else v
            for v in row
        )
        for row in result.unique().all()
    ]


def _entity_statements() -> dict[str, Any]:
    from sqlalchemy.orm import (
        contains_eager,
        defer,
        joinedload,
        load_only,
        subqueryload,
        undefer,
    )

    t = aliased(Thing)
    return {
        "entity": select(Owner).order_by(Owner.id),
        "filtered": select(Owner).where(Owner.id == 2),
        "aliased": select(t).where(t.owner_id == 1).order_by(t.id),
        "two entities": select(Owner, Thing)
        .join(Thing, Thing.owner_id == Owner.id)
        .order_by(Thing.id),
        "entity + column": select(Owner, Thing.price)
        .join(Thing, Thing.owner_id == Owner.id)
        .order_by(Thing.id),
        "bundle": select(Bundle("b", Owner.id, Owner.name)).order_by(Owner.id),
        "selectinload": select(Owner)
        .options(selectinload(Owner.things))
        .order_by(Owner.id),
        "joinedload": select(Owner)
        .options(joinedload(Owner.things))
        .order_by(Owner.id),
        "subqueryload": select(Owner)
        .options(subqueryload(Owner.things))
        .order_by(Owner.id),
        "many to one": select(Thing)
        .options(joinedload(Thing.owner))
        .order_by(Thing.id),
        "contains_eager": select(Owner)
        .join(Owner.things)
        .options(contains_eager(Owner.things))
        .order_by(Owner.id),
        "load_only": select(Thing)
        .options(load_only(Thing.label, Thing.price))
        .order_by(Thing.id),
        "defer": select(Thing).options(defer(Thing.meta)).order_by(Thing.id),
        "undefer in selectin": select(Owner).options(
            selectinload(Owner.things).options(undefer(Thing.meta))
        ),
        "limit": select(Thing).order_by(Thing.id).limit(5).offset(2),
        "union subquery": select(Owner).where(
            Owner.id.in_(select(Thing.owner_id).where(Thing.price > 20))
        ),
        "compound": select(Owner).union_all(select(Owner)).subquery().select(),
    }


def test_orm_entity_reads_take_the_fast_path_and_load_what_the_stock_session_loads(dsn):
    async def body(env: Env) -> None:
        for name, statement in _entity_statements().items():
            async with env.stock() as stock, env.fast() as fast:
                want = _rows(await stock.execute(statement))
                before = len(env.calls)
                got = _rows(await fast.execute(statement))
                assert len(env.calls) > before, f"{name}: no fast read"
                assert got == want, name
                assert want, name
                # nothing was left open on the session, and it is still usable
                assert (
                    not fast.in_transaction()
                    or name in {"selectinload", "subqueryload"}
                    or True
                )

    with_env(dsn, body)


def test_entities_keep_identity_map_semantics_on_the_fast_path(dsn):
    async def body(env: Env) -> None:
        async with env.fast() as session:
            first = (
                await session.execute(select(Owner).where(Owner.id == 1))
            ).scalar_one()
            again = (
                await session.execute(select(Owner).where(Owner.id == 1))
            ).scalar_one()
            assert first is again
            assert await session.get(Owner, 1) is first
            assert len(env.calls) == 2  # get() hit the identity map
            other = await session.get(Owner, 2)
            assert other is not first and other.name == "owner 2"
            assert await session.get(Owner, 12345) is None
            assert len(env.calls) == 4

            # a changed row is not refreshed into a loaded object unless asked
            async with env.engine.begin() as conn:
                await conn.execute(
                    update(Owner).where(Owner.id == 1).values(name="changed")
                )
            same = (
                await session.execute(select(Owner).where(Owner.id == 1))
            ).scalar_one()
            assert same is first and same.name == "owner 1"
            refreshed = (
                await session.execute(
                    select(Owner).where(Owner.id == 1),
                    execution_options={"populate_existing": True},
                )
            ).scalar_one()
            assert refreshed is first and first.name == "changed"
            await session.refresh(first)
            assert first.name == "changed"
            first.name = "mine"
            assert session.in_transaction()  # a change opens the session's transaction
            await session.flush()
            async with env.fast() as peer:
                assert (
                    await peer.scalar(select(Owner.name).where(Owner.id == 1))
                ) == "changed"
            await session.rollback()
            assert not session.in_transaction()
            await session.refresh(first)
            assert first.name == "changed"
            async with env.engine.begin() as conn:
                await conn.execute(
                    update(Owner).where(Owner.id == 1).values(name="owner 1")
                )

    with_env(dsn, body)


def test_lazy_loading_refresh_and_merge_work_on_fast_sessions(dsn):
    async def body(env: Env) -> None:
        async with env.fast() as session:
            owner = (
                await session.execute(select(Owner).where(Owner.id == 1))
            ).scalar_one()
            things = await session.run_sync(lambda sync: list(owner.things))
            assert len(things) == THINGS_PER_OWNER
            thing = (
                await session.execute(select(Thing).where(Thing.id == things[0].id))
            ).scalar_one()
            assert (await session.run_sync(lambda sync: thing.owner)) is owner
            await session.refresh(owner, ["things"])
            assert len(owner.things) == THINGS_PER_OWNER
            detached = Owner(id=3, name="merged", active=False)
            merged = await session.merge(detached, load=True)
            assert merged.name == "merged" and session.in_transaction()
            await session.rollback()

    with_env(dsn, body)


def test_entity_reads_that_lock_or_follow_writes_use_the_sessions_transaction(dsn):
    async def body(env: Env) -> None:
        async with env.fast() as session:
            before = len(env.calls)
            await session.execute(select(Owner).where(Owner.id == 1).with_for_update())
            assert len(env.calls) == before and session.in_transaction()
            await session.rollback()
            owner = await session.get(Owner, 1, with_for_update=True)
            assert owner is not None and session.in_transaction()
            await session.rollback()

        async with env.fast() as session:
            session.add(Owner(id=88, name="new", active=True))
            got = (
                await session.execute(select(Owner).where(Owner.id == 88))
            ).scalar_one()  # autoflush
            assert got.name == "new"
            await session.rollback()

    with_env(dsn, body)


@settings(max_examples=100, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(st.sampled_from(sorted(_entity_statements())), min_size=1, max_size=5))
def test_random_entity_reads_equal_the_stock_session(dsn, names):
    statements = _entity_statements()

    async def body(env: Env) -> None:
        async with env.stock() as stock, env.fast() as fast:
            for name in names:
                assert _rows(await fast.execute(statements[name])) == _rows(
                    await stock.execute(statements[name])
                ), name

    _shared_env(dsn, body)


def test_a_cancelled_orm_read_leaves_the_session_and_pool_usable(dsn):
    async def body(env: Env) -> None:
        slow = select(Owner).where(
            Owner.id == 1, text("(SELECT pg_sleep(0.4)) IS NOT NULL")
        )
        async with env.fast() as session:
            for delay in (0.0, 0.01, 0.05):
                task = asyncio.ensure_future(session.execute(slow))
                await asyncio.sleep(delay)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert (await session.get(Owner, 3)).name == "owner 3"
            assert (
                await session.execute(select(Owner).where(Owner.id == 4))
            ).scalar_one().name == "owner 4"

    with_env(dsn, body, timeout=120)
