"""Differential: FastAsyncSession (lean hydration) vs stock AsyncSession, state by state."""

from __future__ import annotations

import asyncio
import os
import sys
import urllib.parse
import uuid

import psycopg2
from sqlalchemy import ForeignKey, Integer, String, event, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import (
    Bundle,
    DeclarativeBase,
    Mapped,
    aliased,
    defer,
    joinedload,
    load_only,
    mapped_column,
    relationship,
    selectinload,
    synonym,
    with_polymorphic,
)

import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401

try:
    import pgflowrs.hydrate as H
except ImportError:
    H = None
from pgflowrs.session import FastAsyncSession

DB = "pgflowrs_state_diff"
_BASE = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")
_PARTS = urllib.parse.urlsplit(_BASE)
ADMIN = urllib.parse.urlunsplit(_PARTS._replace(path="/postgres"))
URL = urllib.parse.urlunsplit(
    _PARTS._replace(scheme="postgresql+pgflowrs_async", path="/" + DB)
)


class Base(DeclarativeBase):
    pass


class Owner(Base):
    __tablename__ = "d_owner"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    nick = synonym("name")
    things: Mapped[list["Thing"]] = relationship(back_populates="owner")


class Thing(Base):
    __tablename__ = "d_thing"
    id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    owner_id: Mapped[int] = mapped_column(ForeignKey("d_owner.id"))
    label: Mapped[str | None] = mapped_column(String, nullable=True)
    big: Mapped[str | None] = mapped_column(String, nullable=True, deferred=True)
    owner: Mapped[Owner] = relationship(back_populates="things")


class Plain(Base):
    __tablename__ = "d_plain"
    a: Mapped[int] = mapped_column(Integer, primary_key=True)
    b: Mapped[int] = mapped_column(Integer, primary_key=True)
    v: Mapped[str | None] = mapped_column(String, nullable=True)


class Emp(Base):
    __tablename__ = "d_emp"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    type: Mapped[str] = mapped_column(String)
    __mapper_args__ = {"polymorphic_on": "type", "polymorphic_identity": "emp"}


class Mgr(Emp):
    __tablename__ = "d_mgr"
    id: Mapped[int] = mapped_column(ForeignKey("d_emp.id"), primary_key=True)
    level: Mapped[int] = mapped_column(Integer)
    __mapper_args__ = {"polymorphic_identity": "mgr"}


import datetime, decimal, enum
from sqlalchemy.orm import (
    contains_eager,
    immediateload,
    noload,
    raiseload,
    subqueryload,
    undefer,
    column_property,
    lazyload,
)
from sqlalchemy import Boolean, DateTime, Enum, Numeric, Uuid
from sqlalchemy.dialects.postgresql import JSONB


class Color(enum.Enum):
    red = "red"
    green = "green"


class Wide(Base):
    __tablename__ = "d_wide"
    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    owner_id: Mapped[int] = mapped_column(Integer)
    label: Mapped[str] = mapped_column(String)
    note: Mapped[str | None] = mapped_column(String, nullable=True)
    color: Mapped[Color] = mapped_column(Enum(Color, name="d_color"))
    price: Mapped[decimal.Decimal] = mapped_column(Numeric(12, 2))
    created: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
    payload: Mapped[dict] = mapped_column(JSONB)
    a4: Mapped[bool] = mapped_column(Boolean)
    a5: Mapped[int | None] = mapped_column(Integer, nullable=True)


def setup():
    a = psycopg2.connect(ADMIN)
    a.autocommit = True
    cur = a.cursor()
    cur.execute(f"select 1 from pg_database where datname='{DB}'")
    if not cur.fetchone():
        cur.execute(f"create database {DB}")
    a.close()
    c = psycopg2.connect(urllib.parse.urlunsplit(_PARTS._replace(path="/" + DB)))
    c.autocommit = True
    cur = c.cursor()
    cur.execute(
        "drop table if exists d_thing, d_owner, d_plain, d_mgr, d_emp, d_wide, j_owner, j_thing; drop type if exists d_color"
    )
    cur.execute("create type d_color as enum ('red','green')")
    cur.execute(
        "create table d_wide(id uuid primary key, owner_id int, label text, note text, color d_color, price numeric(12,2), created timestamptz, payload jsonb, a4 bool, a5 int)"
    )
    cur.execute(
        "insert into d_wide select ('00000000-0000-0000-0000-'||lpad(i::text,12,'0'))::uuid, i%4, 'l'||i, case when i%2=0 then 'n' end, 'green', i*1.25, '2024-01-02 03:04:05+00'::timestamptz + i*interval '1 hour', '{\"a\":[1,2,{\"b\":null}]}'::jsonb, i%2=0, null from generate_series(1,12) i"
    )
    cur.execute("create table d_owner(id int primary key, name text)")
    cur.execute(
        "create table d_thing(id uuid primary key, owner_id int references d_owner, label text, big text)"
    )
    cur.execute("create table d_plain(a int, b int, v text, primary key(a,b))")
    cur.execute("create table d_emp(id int primary key, type text)")
    cur.execute("create table d_mgr(id int primary key references d_emp, level int)")
    cur.execute("insert into d_owner select i, 'o'||i from generate_series(1,5) i")
    cur.execute(
        "insert into d_thing select ('00000000-0000-0000-0000-'||lpad(i::text,12,'0'))::uuid, i%5+1, 'l'||i, 'big'||i from generate_series(1,20) i"
    )
    cur.execute(
        "insert into d_plain select i, i%3, case when i%2=0 then 'x' end from generate_series(1,10) i"
    )
    cur.execute(
        "insert into d_emp select i, case when i%2=0 then 'mgr' else 'emp' end from generate_series(1,6) i"
    )
    cur.execute("insert into d_mgr select i, i from generate_series(2,6,2) i")
    cur.execute("drop table if exists j_owner, j_thing")
    cur.execute("create table j_owner as select * from d_owner")
    cur.execute("create table j_thing as select id, owner_id, label from d_thing")
    c.close()


import re


def snap(obj):
    st = obj.__dict__.get("_sa_instance_state")
    d = {k: v for k, v in obj.__dict__.items() if k != "_sa_instance_state"}
    d_repr = {}
    for k, v in d.items():
        d_repr[k] = (
            (type(v).__name__, repr(v))
            if not hasattr(v, "__dict__")
            else (type(v).__name__,)
        )
    return {
        "order": list(d),
        "dict": d_repr,
        "key": st.key,
        "token": st.identity_token,
        "runid_set": st.runid is not None,
        "load_path": re.sub(r"0x[0-9a-f]+", "0x", repr(st.load_path)),
        "load_options": re.sub(r"0x[0-9a-f]+", "0x", repr(st.load_options)),
        "committed": dict(st.committed_state),
        "expired": sorted(st.expired_attributes),
        "modified": st.modified,
        "persistent": st.persistent,
        "session_ok": st.session_id is not None,
        "has_dict_callables": {k: type(v).__name__ for k, v in st.callables.items()},
        "unloaded": sorted(st.unloaded),
    }


import re


def norm(x):
    if isinstance(x, (list, tuple)):
        return [norm(i) for i in x]
    if hasattr(x, "_sa_instance_state"):
        return (type(x).__name__, snap(x))
    return re.sub(r"0x[0-9a-f]+", "0x", repr(x))


SCENARIOS = []


def scenario(fn):
    SCENARIOS.append(fn)
    return fn


@scenario
async def s_wide(S):
    async with S() as s:
        a = (await s.execute(select(Wide).order_by(Wide.id))).scalars().all()
        b = await s.get(Wide, uuid.UUID(int=5))
        return [a, b]


@scenario
async def s_wide_fresh_get(S):
    async with S() as s:
        return [
            await s.get(Wide, uuid.UUID(int=7)),
            (await s.execute(select(Wide).where(Wide.owner_id == 1).order_by(Wide.id)))
            .scalars()
            .all(),
        ]


class JOwner(Base):
    __tablename__ = "j_owner"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    upper_name = column_property(func.upper(name))
    things: Mapped[list["JThing"]] = relationship(
        lazy="joined",
        primaryjoin="JOwner.id==foreign(JThing.owner_id)",
        order_by="JThing.id",
    )


class JThing(Base):
    __tablename__ = "j_thing"
    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    owner_id: Mapped[int] = mapped_column(Integer)
    label: Mapped[str | None] = mapped_column(String, nullable=True)


@scenario
async def s_default_joined(S):
    async with S() as s:
        r = (
            (await s.execute(select(JOwner).order_by(JOwner.id)))
            .unique()
            .scalars()
            .all()
        )
        return [r, [o.things for o in r]]


@scenario
async def s_column_property(S):
    async with S() as s:
        return (
            (
                await s.execute(
                    select(JOwner).options(lazyload(JOwner.things)).order_by(JOwner.id)
                )
            )
            .scalars()
            .all()
        )


@scenario
async def s_raiseload(S):
    async with S() as s:
        return (
            (
                await s.execute(
                    select(Owner).options(raiseload(Owner.things)).order_by(Owner.id)
                )
            )
            .scalars()
            .all()
        )


@scenario
async def s_noload(S):
    async with S() as s:
        return (
            (
                await s.execute(
                    select(Owner).options(noload(Owner.things)).order_by(Owner.id)
                )
            )
            .scalars()
            .all()
        )


@scenario
async def s_subqueryload(S):
    async with S() as s:
        r = (
            (
                await s.execute(
                    select(Owner).options(subqueryload(Owner.things)).order_by(Owner.id)
                )
            )
            .scalars()
            .all()
        )
        return [r, [o.things for o in r]]


@scenario
async def s_immediateload(S):
    async with S() as s:
        r = (
            (
                await s.execute(
                    select(Owner)
                    .options(immediateload(Owner.things))
                    .order_by(Owner.id)
                )
            )
            .scalars()
            .all()
        )
        return [r, [o.things for o in r]]


@scenario
async def s_contains_eager(S):
    async with S() as s:
        q = (
            select(Owner)
            .join(Owner.things)
            .options(contains_eager(Owner.things))
            .order_by(Owner.id)
        )
        r = (await s.execute(q)).unique().scalars().all()
        return [r, [o.things for o in r]]


@scenario
async def s_undefer(S):
    async with S() as s:
        return (
            (
                await s.execute(
                    select(Thing)
                    .options(undefer(Thing.big))
                    .order_by(Thing.id)
                    .limit(4)
                )
            )
            .scalars()
            .all()
        )


@scenario
async def s_existing_then_joined(S):
    async with S() as s:
        os_ = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        r = (
            (
                await s.execute(
                    select(Owner).options(joinedload(Owner.things)).order_by(Owner.id)
                )
            )
            .unique()
            .scalars()
            .all()
        )
        return [os_, r, [o.things for o in r]]


@scenario
async def s_existing_then_selectin_pe(S):
    async with S() as s:
        os_ = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        r = (
            (
                await s.execute(
                    select(Owner)
                    .options(selectinload(Owner.things))
                    .execution_options(populate_existing=True)
                    .order_by(Owner.id)
                )
            )
            .scalars()
            .all()
        )
        return [os_, r, [o.things for o in r]]


@scenario
async def s_refresh_attrs(S):
    async with S() as s:
        o = await s.get(Owner, 1)
        await s.refresh(o)
        await s.refresh(o, ["name"])
        t = await s.get(Thing, uuid.UUID(int=4))
        await s.refresh(t, ["big"])
        return [o, t]


@scenario
async def s_get_options(S):
    async with S() as s:
        return [
            await s.get(Owner, 3, options=[selectinload(Owner.things)]),
            await s.get(Thing, uuid.UUID(int=5), options=[joinedload(Thing.owner)]),
        ]


@scenario
async def s_get(S):
    async with S() as s:
        return [
            await s.get(Owner, 1),
            await s.get(Owner, 99),
            await s.get(Plain, (3, 0)),
        ]


@scenario
async def s_get_uuid(S):
    async with S() as s:
        return [await s.get(Thing, uuid.UUID(int=3))]


@scenario
async def s_list(S):
    async with S() as s:
        r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        t = (await s.execute(select(Thing).order_by(Thing.id).limit(7))).scalars().all()
        return [r, t]


@scenario
async def s_composite(S):
    async with S() as s:
        return (await s.execute(select(Plain).order_by(Plain.a))).scalars().all()


@scenario
async def s_existing_then_select(S):
    async with S() as s:
        o = await s.get(Owner, 2)
        o.name = "changed"
        r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        return [o, r, s.dirty.__len__()]


@scenario
async def s_existing_unmodified(S):
    async with S() as s:
        o = await s.get(Owner, 2)
        s.expire(o, ["name"])
        r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        return [o, r]


@scenario
async def s_populate_existing(S):
    async with S() as s:
        o = await s.get(Owner, 2)
        r = (
            (await s.execute(select(Owner).execution_options(populate_existing=True)))
            .scalars()
            .all()
        )
        return [o, r]


@scenario
async def s_dup_rows(S):
    async with S() as s:
        q = select(Owner).join(Thing, Thing.owner_id == Owner.id).order_by(Owner.id)
        r = (await s.execute(q)).scalars().all()
        return r


@scenario
async def s_dup_rows_unique(S):
    async with S() as s:
        q = select(Owner).join(Thing, Thing.owner_id == Owner.id).order_by(Owner.id)
        return (await s.execute(q)).unique().scalars().all()


@scenario
async def s_multi_entity(S):
    async with S() as s:
        q = (
            select(Owner, Thing)
            .join(Thing, Thing.owner_id == Owner.id)
            .order_by(Thing.id)
            .limit(6)
        )
        return [tuple(r) for r in (await s.execute(q)).all()]


@scenario
async def s_entity_and_cols(S):
    async with S() as s:
        q = (
            select(Owner, func.count(Thing.id))
            .join(Thing, Thing.owner_id == Owner.id)
            .group_by(Owner.id)
            .order_by(Owner.id)
        )
        return [tuple(r) for r in (await s.execute(q)).all()]


@scenario
async def s_aliased(S):
    async with S() as s:
        al = aliased(Owner)
        return (await s.execute(select(al).order_by(al.id))).scalars().all()


@scenario
async def s_lazy_rel(S):
    async with S() as s:
        o = (await s.execute(select(Owner).where(Owner.id == 2))).scalar_one()
        await s.refresh(o, ["things"])
        return [o, o.things]


@scenario
async def s_selectin(S):
    async with S() as s:
        r = (
            (
                await s.execute(
                    select(Owner).options(selectinload(Owner.things)).order_by(Owner.id)
                )
            )
            .scalars()
            .all()
        )
        return [r, [o.things for o in r]]


@scenario
async def s_joined(S):
    async with S() as s:
        r = (
            (
                await s.execute(
                    select(Thing)
                    .options(joinedload(Thing.owner))
                    .order_by(Thing.id)
                    .limit(5)
                )
            )
            .scalars()
            .all()
        )
        return [r, [t.owner for t in r]]


@scenario
async def s_joined_coll(S):
    async with S() as s:
        r = (
            (
                await s.execute(
                    select(Owner).options(joinedload(Owner.things)).order_by(Owner.id)
                )
            )
            .unique()
            .scalars()
            .all()
        )
        return [r, [o.things for o in r]]


@scenario
async def s_defer_options(S):
    async with S() as s:
        r = (
            (
                await s.execute(
                    select(Thing)
                    .options(defer(Thing.label))
                    .order_by(Thing.id)
                    .limit(3)
                )
            )
            .scalars()
            .all()
        )
        r2 = (
            (
                await s.execute(
                    select(Thing)
                    .options(load_only(Thing.label))
                    .order_by(Thing.id)
                    .limit(3)
                )
            )
            .scalars()
            .all()
        )
        return [r, r2]


@scenario
async def s_deferred_col(S):
    async with S() as s:
        r = (await s.execute(select(Thing).order_by(Thing.id).limit(3))).scalars().all()
        v = await s.run_sync(lambda ss: r[0].big) if False else None
        return [r, v]


@scenario
async def s_poly(S):
    async with S() as s:
        return [
            (await s.execute(select(Emp).order_by(Emp.id))).scalars().all(),
            await s.get(Mgr, 2),
        ]


@scenario
async def s_poly_wp(S):
    async with S() as s:
        wp = with_polymorphic(Emp, [Mgr])
        return (await s.execute(select(wp).order_by(wp.id))).scalars().all()


@scenario
async def s_bundle(S):
    async with S() as s:
        b = Bundle("b", Owner.id, Owner.name)
        return [tuple(r) for r in (await s.execute(select(b).order_by(Owner.id))).all()]


@scenario
async def s_mixed_session_state(S):
    async with S() as s:
        o = Owner(id=100, name="new")
        s.add(o)
        r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        return [r, o]


@scenario
async def s_in_tx(S):
    async with S() as s:
        async with s.begin():
            r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        r2 = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        return [r, r2]


@scenario
async def s_yield_per(S):
    async with S() as s:
        res = await s.stream(select(Owner).order_by(Owner.id))
        return [o async for o in res.scalars()]


@scenario
async def s_events(S):
    seen = []

    def on_load(target, context):
        seen.append(("load", target.id))

    event.listen(Owner, "load", on_load)
    try:
        async with S() as s:
            r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
            r2 = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
            return [r, r2, seen]
    finally:
        event.remove(Owner, "load", on_load)


@scenario
async def s_events_refresh(S):
    seen = []

    def on_refresh(target, context, attrs):
        seen.append(("refresh", target.id, tuple(attrs) if attrs else None))

    event.listen(Owner, "refresh", on_refresh)
    try:
        async with S() as s:
            o = await s.get(Owner, 2)
            s.expire(o, ["name"])
            r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
            return [o, r, seen]
    finally:
        event.remove(Owner, "refresh", on_refresh)


@scenario
async def s_session_loaded_as_persistent(S):
    seen = []

    async with S() as s:

        @event.listens_for(s.sync_session, "loaded_as_persistent")
        def lp(session, instance):
            seen.append(instance.id)

        r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        return [r, seen]


@scenario
async def s_do_orm_execute(S):
    seen = []
    async with S() as s:

        @event.listens_for(s.sync_session, "do_orm_execute")
        def d(state):
            seen.append(state.is_select)

        r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        return [r, seen]


@scenario
async def s_gc_instance(S):
    import gc

    async with S() as s:
        o = await s.get(Owner, 1)
        key = o._sa_instance_state.key
        del o
        gc.collect()
        r = (await s.execute(select(Owner).where(Owner.id == 1))).scalars().all()
        return [r, len(s.identity_map)]


@scenario
async def s_nullpk(S):
    async with S() as s:
        from sqlalchemy import literal_column

        q = (
            select(Owner)
            .outerjoin(Thing, Thing.owner_id == Owner.id + 100)
            .order_by(Owner.id)
        )
        return (await s.execute(q)).scalars().all()


@scenario
async def s_outer_null_entity(S):
    async with S() as s:
        t = aliased(Thing)
        q = (
            select(Owner, t)
            .outerjoin(t, t.owner_id == Owner.id + 100)
            .order_by(Owner.id)
        )
        return [tuple(r) for r in (await s.execute(q)).all()]


@scenario
async def s_scalar_one(S):
    async with S() as s:
        return [
            (await s.execute(select(Owner).where(Owner.id == 3))).scalar_one(),
            (await s.execute(select(Owner).where(Owner.id == 3))).scalar_one_or_none(),
        ]


@scenario
async def s_expunged_flow(S):
    async with S() as s:
        r = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        s.expunge(r[0])
        r2 = (await s.execute(select(Owner).order_by(Owner.id))).scalars().all()
        return [r, r2, r[0] in s]


async def main():
    setup()
    url = URL
    e1 = create_async_engine(url)
    e2 = create_async_engine(url)
    S_stock = async_sessionmaker(e1, class_=AsyncSession, expire_on_commit=False)
    S_fast = async_sessionmaker(e2, class_=FastAsyncSession, expire_on_commit=False)
    # run twice: the first execution of a statement runs stock SQLAlchemy, the second the lean path
    bad = 0
    stats = {"lean": 0, "stock": 0}
    orig = H._processor if H else None

    def counting(*a):
        out = orig(*a)
        stats["lean" if out else "stock"] += 1
        return out

    if H:
        H._processor = counting
    for fn in SCENARIOS:
        for rnd in range(3):
            try:
                a = norm(await fn(S_stock))
            except Exception as exc:  # noqa: BLE001
                a = ("EXC", type(exc).__name__, str(exc)[:200])
            try:
                b = norm(await fn(S_fast))
            except Exception as exc:  # noqa: BLE001
                b = ("EXC", type(exc).__name__, str(exc)[:200])
            if a != b:
                bad += 1
                print("MISMATCH", fn.__name__, "round", rnd)
                if os.environ.get("V"):
                    print(" stock:", a)
                    print(" fast :", b)
                break
        else:
            print("ok", fn.__name__)
    print("processors", stats, "mismatches", bad)
    await e1.dispose()
    await e2.dispose()
    return bad


if __name__ == "__main__":
    sys.exit(1 if asyncio.run(main()) else 0)
