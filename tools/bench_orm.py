"""ORM benchmark: SQLAlchemy 2.0 async ORM vs ``pgflowrs.orm.Orm``, same operations, same data.

    PGFLOWRS_LIB=... PYTHONPATH=pgflowrs/src python tools/bench_orm.py [--dsn DSN] [--ops a,b] [--quick]
                                                                      [--seconds S] [--reps N]
                                                                      [--json PATH] [--md PATH]

Arms (the same SQLAlchemy declarative models in all three):
  sa_pgflowrs  SQLAlchemy AsyncSession over ``postgresql+pgflowrs_async`` (``lazy_begin=1``)
  sa_asyncpg   SQLAlchemy AsyncSession over the stock ``postgresql+asyncpg`` (skipped without asyncpg)
  orm          ``pgflowrs.orm.Orm`` on a ``postgresql+pgflowrs_async`` engine

The script owns its schema (tables ``bo_parent`` / ``bo_child`` / ``bo_grandchild`` / ``bo_item``,
enum type ``bo_color``): it drops and creates them, seeds them, and drops them again at the end.
Every operation is checked once per arm before timing (same row count, same first-row values, and
for writes the same rows read back from the database). Then, per operation: warm-up, calibration of
the iteration count to ``--seconds`` per repetition, ``--reps`` repetitions with the arms
interleaved (arm A rep 1, arm B rep 1, ...; the arm order rotates per repetition), median of the
repetitions reported as wall time and client process CPU time per operation (microseconds).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import decimal
import gc
import json
import os
import platform
import statistics
import subprocess
import sys
import time
import urllib.parse
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import Enum as PyEnum
from pathlib import Path
from typing import Any

import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401  (registers the dialects)
import sqlalchemy
import uvloop
from pgflowrs.orm import Orm
from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Identity,
    Integer,
    Numeric,
    String,
    Text,
    Uuid,
    func,
    insert,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
    selectinload,
)

try:
    import asyncpg
except ImportError:
    asyncpg = None

PARENTS = 2000
CHILDREN_PER_PARENT = 6
GRANDCHILDREN_PER_CHILD = 3
ITEMS = 2000
GROUPS = 10
POOL = 16
SANITY_I = 0
BASE_TIME = datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)


class Color(PyEnum):
    red = "red"
    green = "green"
    blue = "blue"


def color_type() -> Enum:
    return Enum(Color, name="bo_color")


class Base(DeclarativeBase):
    pass


class Common:
    """The 16 columns of Parent and of Item (the write target)."""

    name: Mapped[str] = mapped_column(Text)
    slug: Mapped[str] = mapped_column(String(40))
    qty: Mapped[int] = mapped_column(Integer)
    rank: Mapped[int] = mapped_column(BigInteger)
    price: Mapped[decimal.Decimal] = mapped_column(Numeric(12, 2))
    ratio: Mapped[float] = mapped_column(Float)
    active: Mapped[bool] = mapped_column(Boolean)
    seen_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
    ref: Mapped[uuid.UUID] = mapped_column(Uuid)
    meta: Mapped[dict[str, Any]] = mapped_column(JSONB)
    status: Mapped[Color] = mapped_column(color_type())
    tags: Mapped[list[str]] = mapped_column(ARRAY(Text))
    note: Mapped[str | None] = mapped_column(Text)
    group_id: Mapped[int] = mapped_column(Integer, index=True)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class Parent(Common, Base):
    __tablename__ = "bo_parent"
    id: Mapped[int] = mapped_column(
        primary_key=True, autoincrement=False, sort_order=-1
    )
    children: Mapped[list[Child]] = relationship(
        back_populates="parent", order_by="Child.id"
    )


class Child(Base):
    __tablename__ = "bo_child"
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    parent_id: Mapped[int] = mapped_column(ForeignKey("bo_parent.id"), index=True)
    label: Mapped[str] = mapped_column(Text)
    position: Mapped[int] = mapped_column(Integer)
    amount: Mapped[decimal.Decimal] = mapped_column(Numeric(12, 4))
    weight: Mapped[float] = mapped_column(Float)
    flag: Mapped[bool] = mapped_column(Boolean)
    seen_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
    ref: Mapped[uuid.UUID] = mapped_column(Uuid)
    attrs: Mapped[dict[str, Any]] = mapped_column(JSONB)
    kind: Mapped[Color] = mapped_column(color_type())
    labels: Mapped[list[str]] = mapped_column(ARRAY(Text))
    note: Mapped[str | None] = mapped_column(Text)
    parent: Mapped[Parent] = relationship(back_populates="children")
    grandchildren: Mapped[list[Grandchild]] = relationship(
        back_populates="child", order_by="Grandchild.id"
    )


class Grandchild(Base):
    __tablename__ = "bo_grandchild"
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    child_id: Mapped[int] = mapped_column(ForeignKey("bo_child.id"), index=True)
    name: Mapped[str] = mapped_column(Text)
    value: Mapped[int] = mapped_column(Integer)
    weight: Mapped[float] = mapped_column(Float)
    amount: Mapped[decimal.Decimal] = mapped_column(Numeric(10, 3))
    ok: Mapped[bool] = mapped_column(Boolean)
    seen_at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
    ref: Mapped[uuid.UUID] = mapped_column(Uuid)
    data: Mapped[dict[str, Any]] = mapped_column(JSONB)
    kind: Mapped[Color] = mapped_column(color_type())
    tags: Mapped[list[str]] = mapped_column(ARRAY(Text))
    note: Mapped[str | None] = mapped_column(Text)
    child: Mapped[Child] = relationship(back_populates="grandchildren")


class Item(Common, Base):
    """Write target: the Parent columns with a server-generated key and no relationships."""

    __tablename__ = "bo_item"
    id: Mapped[int] = mapped_column(
        Integer, Identity(always=False), primary_key=True, sort_order=-1
    )


COLUMNS = {
    model: [c.name for c in model.__table__.columns]
    for model in (Parent, Child, Grandchild, Item)
}
ITEM_VALUE_COLUMNS = [c for c in COLUMNS[Item] if c not in ("id", "created_at")]


# ---------------------------------------------------------------------------- data


def common_values(i: int) -> dict[str, Any]:
    return {
        "name": f"name {i}",
        "slug": f"slug-{i:06d}",
        "qty": i % 1000,
        "rank": i * 7919 % 100003,
        "price": decimal.Decimal(f"{i % 10000}.{i % 100:02d}"),
        "ratio": (i % 1000) / 7,
        "active": i % 2 == 0,
        "seen_at": BASE_TIME + datetime.timedelta(minutes=i),
        "ref": uuid.UUID(int=i * 7 + 1),
        "meta": {"i": i, "tags": ["a", "b"], "nested": {"k": i % 5}},
        "status": list(Color)[i % 3],
        "tags": [f"t{i % 7}", f"u{i % 3}"] if i % 4 else [],
        "note": None if i % 3 == 0 else f"note {i}",
        "group_id": i % GROUPS,
    }


def child_values(c: int, parent_id: int) -> dict[str, Any]:
    return {
        "id": c,
        "parent_id": parent_id,
        "label": f"child {c}",
        "position": c % CHILDREN_PER_PARENT,
        "amount": decimal.Decimal(f"{c % 1000}.{c % 10000:04d}"),
        "weight": (c % 100) / 3,
        "flag": c % 2 == 1,
        "seen_at": BASE_TIME + datetime.timedelta(hours=c),
        "ref": uuid.UUID(int=c * 11 + 2),
        "attrs": {"c": c, "deep": {"x": [1, 2, c % 3]}},
        "kind": list(Color)[c % 3],
        "labels": [f"l{c % 5}"],
        "note": None if c % 4 == 0 else f"c-note {c}",
    }


def grandchild_values(g: int, child_id: int) -> dict[str, Any]:
    return {
        "id": g,
        "child_id": child_id,
        "name": f"grandchild {g}",
        "value": g % 500,
        "weight": (g % 70) / 9,
        "amount": decimal.Decimal(f"{g % 100}.{g % 1000:03d}"),
        "ok": g % 3 != 0,
        "seen_at": BASE_TIME + datetime.timedelta(days=g % 400),
        "ref": uuid.UUID(int=g * 13 + 3),
        "data": {"g": g, "flags": [g % 2 == 0]},
        "kind": list(Color)[g % 3],
        "tags": [f"g{g % 4}", "x"],
        "note": None if g % 5 == 0 else f"g-note {g}",
    }


def item_values(i: int) -> dict[str, Any]:
    """The values of the i-th inserted Item (deterministic, server defaults left out)."""
    values = common_values(i)
    values["seen_at"] = BASE_TIME + datetime.timedelta(seconds=i)
    return values


async def seed(engine: Any) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "DROP TABLE IF EXISTS bo_grandchild, bo_child, bo_parent, bo_item CASCADE"
            )
        )
        await conn.execute(text("DROP TYPE IF EXISTS bo_color"))
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(
            insert(Parent),
            [{"id": p, **common_values(p)} for p in range(1, PARENTS + 1)],
        )
        children = [
            child_values((p - 1) * CHILDREN_PER_PARENT + j + 1, p)
            for p in range(1, PARENTS + 1)
            for j in range(CHILDREN_PER_PARENT)
        ]
        grandchildren = [
            grandchild_values((c["id"] - 1) * GRANDCHILDREN_PER_CHILD + k + 1, c["id"])
            for c in children
            for k in range(GRANDCHILDREN_PER_CHILD)
        ]
        for start in range(0, len(children), 2000):
            await conn.execute(insert(Child), children[start : start + 2000])
        for start in range(0, len(grandchildren), 2000):
            await conn.execute(insert(Grandchild), grandchildren[start : start + 2000])
        await conn.execute(insert(Item), [item_values(i) for i in range(1, ITEMS + 1)])
        for table in ("bo_parent", "bo_child", "bo_grandchild", "bo_item"):
            await conn.execute(text(f"ANALYZE {table}"))


async def drop_schema(engine: Any) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "DROP TABLE IF EXISTS bo_grandchild, bo_child, bo_parent, bo_item CASCADE"
            )
        )
        await conn.execute(text("DROP TYPE IF EXISTS bo_color"))


# ------------------------------------------------------------------ JSON by hand (SA arms)


def _dump_plan(model: type) -> list[tuple[str, Callable[[Any], Any] | None]]:
    plan: list[tuple[str, Callable[[Any], Any] | None]] = []
    for column in model.__table__.columns:  # type: ignore[attr-defined]
        kind = column.type
        convert: Callable[[Any], Any] | None = None
        if isinstance(kind, Enum):
            convert = _enum_label
        elif isinstance(kind, Float):
            convert = None
        elif isinstance(kind, Numeric | Uuid):
            convert = str
        elif isinstance(kind, DateTime):
            convert = datetime.datetime.isoformat
        plan.append((column.name, convert))
    return plan


def _enum_label(member: PyEnum) -> str:
    return member.name


PLANS = {model: _dump_plan(model) for model in (Parent, Child, Grandchild)}


def dump(
    obj: Any, plan: list[tuple[str, Callable[[Any], Any] | None]]
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name, convert in plan:
        value = getattr(obj, name)
        out[name] = value if convert is None or value is None else convert(value)
    return out


def sa_json_list(parents: list[Parent]) -> str:
    plan = PLANS[Parent]
    return json.dumps([dump(p, plan) for p in parents])


def sa_json_graph(parents: list[Parent]) -> str:
    plan, child_plan = PLANS[Parent], PLANS[Child]
    out = []
    for p in parents:
        d = dump(p, plan)
        d["children"] = [dump(c, child_plan) for c in p.children]
        out.append(d)
    return json.dumps(out)


# --------------------------------------------------------------------- operations

Fn = Callable[[int], Awaitable[Any]]


def pk_of(i: int) -> int:
    return 1 + i * 37 % PARENTS


def item_pk_of(i: int) -> int:
    return 1 + i * 37 % ITEMS


def group_of(i: int) -> int:
    return i % GROUPS


@dataclass
class Op:
    name: str
    desc: str
    sa: Callable[[Any], Fn]
    orm: Callable[[Orm], Fn]
    norm: Callable[[Any], Any]
    writes: bool = False
    prepare: str | None = None
    probe: tuple[str, dict[str, Any]] | None = None
    units: int = 1
    ctx: dict[str, Any] = field(default_factory=dict)


def sig(obj: Any, model: type) -> tuple[Any, ...]:
    return tuple(getattr(obj, name) for name in COLUMNS[model])


def norm_entity(model: type) -> Callable[[Any], Any]:
    def norm(rows: Any) -> Any:
        return sig(rows, model)

    return norm


def norm_list(model: type) -> Callable[[Any], Any]:
    def norm(rows: Any) -> Any:
        return (len(rows), sig(rows[0], model), sig(rows[-1], model))

    return norm


def norm_tuples(rows: Any) -> Any:
    return (len(rows), tuple(rows[0]), tuple(rows[-1]))


def norm_one_tuple(row: Any) -> Any:
    return tuple(row)


def norm_load1(rows: Any) -> Any:
    first = rows[0]
    return (
        len(rows),
        sig(first, Parent),
        sum(len(p.children) for p in rows),
        sig(first.children[0], Child),
        sig(rows[-1].children[-1], Child),
    )


def norm_load3(rows: Any) -> Any:
    first_child = rows[0].children[0]
    last_child = rows[-1].children[-1]
    return (
        norm_load1(rows),
        sum(len(c.grandchildren) for p in rows for c in p.children),
        sig(first_child.grandchildren[0], Grandchild),
        sig(last_child.grandchildren[-1], Grandchild),
    )


def norm_json(payload: Any) -> Any:
    return json.loads(payload)


def norm_gather(rows: Any) -> Any:
    return [sig(r, Parent) for r in rows]


def norm_scalar(value: Any) -> Any:
    return value


def norm_ignore(_: Any) -> Any:
    return None


def sa_get(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            return await s.get(Parent, pk_of(i))

    return fn


def orm_get(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await orm.get(Parent, pk_of(i))

    return fn


def sa_proj_get(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            result = await s.execute(
                select(Parent.id, Parent.name, Parent.qty).where(Parent.id == pk_of(i))
            )
            return result.one_or_none()

    return fn


def orm_proj_get(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await orm.get(Parent, pk_of(i), columns=["id", "name", "qty"])

    return fn


def sa_proj_list(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            result = await s.execute(
                select(Parent.id, Parent.name, Parent.qty)
                .where(Parent.group_id == group_of(i))
                .order_by(Parent.id)
                .limit(100)
            )
            return result.all()

    return fn


def orm_proj_list(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await orm.find(
            Parent,
            where={"group_id": group_of(i)},
            order_by=["id"],
            limit=100,
            columns=["id", "name", "qty"],
        )

    return fn


def sa_list(limit: int) -> Callable[[Any], Fn]:
    def build(maker: Any) -> Fn:
        async def fn(i: int) -> Any:
            async with maker() as s:
                result = await s.scalars(
                    select(Parent)
                    .where(Parent.group_id == group_of(i))
                    .order_by(Parent.id)
                    .limit(limit)
                )
                return result.all()

        return fn

    return build


def orm_list(limit: int) -> Callable[[Orm], Fn]:
    def build(orm: Orm) -> Fn:
        async def fn(i: int) -> Any:
            return await orm.find(
                Parent, where={"group_id": group_of(i)}, order_by=["id"], limit=limit
            )

        return fn

    return build


def sa_load(depth: int) -> Callable[[Any], Fn]:
    def build(maker: Any) -> Fn:
        children = selectinload(Parent.children)
        option = children.selectinload(Child.grandchildren) if depth == 3 else children

        async def fn(i: int) -> Any:
            async with maker() as s:
                result = await s.scalars(
                    select(Parent)
                    .where(Parent.group_id == group_of(i))
                    .order_by(Parent.id)
                    .limit(20)
                    .options(option)
                )
                return result.all()

        return fn

    return build


def orm_load(depth: int) -> Callable[[Orm], Fn]:
    load = {"children": {"grandchildren": {}}} if depth == 3 else {"children": {}}

    def build(orm: Orm) -> Fn:
        async def fn(i: int) -> Any:
            return await orm.find(
                Parent,
                where={"group_id": group_of(i)},
                order_by=["id"],
                limit=20,
                load=load,
            )

        return fn

    return build


def sa_json_list_op(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            result = await s.scalars(
                select(Parent)
                .where(Parent.group_id == group_of(i))
                .order_by(Parent.id)
                .limit(100)
            )
            return sa_json_list(list(result.all()))

    return fn


def orm_json_list_op(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await orm.find_json(
            Parent, where={"group_id": group_of(i)}, order_by=["id"], limit=100
        )

    return fn


def sa_json_graph_op(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            result = await s.scalars(
                select(Parent)
                .where(Parent.group_id == group_of(i))
                .order_by(Parent.id)
                .limit(20)
                .options(selectinload(Parent.children))
            )
            return sa_json_graph(list(result.all()))

    return fn


def orm_json_graph_op(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await orm.find_json(
            Parent,
            where={"group_id": group_of(i)},
            order_by=["id"],
            limit=20,
            load={"children": {}},
        )

    return fn


def sa_count(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            return await s.scalar(
                select(func.count())
                .select_from(Parent)
                .where(Parent.group_id == group_of(i), Parent.active.is_(True))
            )

    return fn


def orm_count(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await orm.count(Parent, {"group_id": group_of(i), "active": True})

    return fn


def sa_insert(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            row = (
                await s.execute(insert(Item).values(**item_values(i)).returning(Item))
            ).scalar_one()
            out = (row.name, row.qty)
            await s.commit()
            return out

    return fn


def orm_insert(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        row = await orm.insert(Item, item_values(i))
        return (row.name, row.qty)

    return fn


def _many_rows(i: int) -> list[dict[str, Any]]:
    return [item_values(i * 100 + k) for k in range(100)]


def sa_insert_many(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            await s.execute(insert(Item), _many_rows(i))
            await s.commit()
            return 100

    return fn


def orm_insert_many(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await orm.insert_many(Item, _many_rows(i))

    return fn


def _update_values(i: int) -> dict[str, Any]:
    return {
        "qty": 1000 + i,
        "note": f"updated {i}",
        "price": decimal.Decimal(i % 100000) + decimal.Decimal("0.25"),
    }


def sa_update(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        async with maker() as s:
            item = await s.get(Item, item_pk_of(i))
            for name, value in _update_values(i).items():
                setattr(item, name, value)
            await s.commit()
            return None

    return fn


def orm_update(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        await orm.update(Item, item_pk_of(i), _update_values(i))
        return None

    return fn


def sa_txn(maker: Any) -> Fn:
    async def fn(i: int) -> Any:
        values = item_values(i)
        async with maker() as s:
            item = Item(**values)
            s.add(item)
            await s.flush()
            item.qty = values["qty"] + 1
            item.note = "tx"
            got = await s.scalar(select(Item).where(Item.id == item.id))
            out = (got.name, got.qty, got.note)
            await s.commit()
            return out

    return fn


def orm_txn(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        values = item_values(i)
        async with orm.transaction() as tx:
            row = await tx.insert(Item, values)
            await tx.update(Item, row.id, {"qty": values["qty"] + 1, "note": "tx"})
            got = await tx.get(Item, row.id)
            return (got.name, got.qty, got.note)

    return fn


def sa_gather(maker: Any) -> Fn:
    async def one(pk: int) -> Any:
        async with maker() as s:
            return await s.get(Parent, pk)

    async def fn(i: int) -> Any:
        return await asyncio.gather(*[one(pk_of(i * 16 + k)) for k in range(16)])

    return fn


def orm_gather(orm: Orm) -> Fn:
    async def fn(i: int) -> Any:
        return await asyncio.gather(
            *[orm.get(Parent, pk_of(i * 16 + k)) for k in range(16)]
        )

    return fn


_ITEM_COLS = ", ".join(ITEM_VALUE_COLUMNS)
NEW_ITEMS = (f"SELECT {_ITEM_COLS} FROM bo_item WHERE id > :seed_max ORDER BY id", {})
ONE_ITEM = (
    f"SELECT {_ITEM_COLS} FROM bo_item WHERE id = :pk",
    {"pk": item_pk_of(SANITY_I)},
)

OPS: list[Op] = [
    Op(
        "get_pk",
        "`get` one parent by primary key (16 columns)",
        sa_get,
        orm_get,
        norm_entity(Parent),
    ),
    Op(
        "proj_get",
        "get one parent by pk, 3 columns (`id, name, qty`)",
        sa_proj_get,
        orm_proj_get,
        norm_one_tuple,
    ),
    Op(
        "proj_list100",
        "list 100 parents (`group_id = g`, ordered by id), 3 columns",
        sa_proj_list,
        orm_proj_list,
        norm_tuples,
    ),
    Op(
        "list20",
        "list 20 parents (`group_id = g` order by id limit 20)",
        sa_list(20),
        orm_list(20),
        norm_list(Parent),
    ),
    Op(
        "list100",
        "list 100 parents (same query, limit 100)",
        sa_list(100),
        orm_list(100),
        norm_list(Parent),
    ),
    Op(
        "load1_20",
        "20 parents with `children` (6 each): selectinload / `load={'children': {}}`",
        sa_load(2),
        orm_load(2),
        norm_load1,
    ),
    Op(
        "load3_20",
        "20 parents -> children -> grandchildren (6 x 3 each), 3 levels",
        sa_load(3),
        orm_load(3),
        norm_load3,
    ),
    Op(
        "json_list100",
        "100 parents as a JSON document: SA = query + `json.dumps` of hand-built dicts, orm = `find_json`",
        sa_json_list_op,
        orm_json_list_op,
        norm_json,
    ),
    Op(
        "json_graph20",
        "20 parents with children (2 levels) as JSON: SA = selectinload + hand-built dicts + `json.dumps`, orm = `find_json(load=...)`",
        sa_json_graph_op,
        orm_json_graph_op,
        norm_json,
    ),
    Op(
        "count_where",
        "`count` with `group_id = g and active`",
        sa_count,
        orm_count,
        norm_scalar,
    ),
    Op(
        "insert_one",
        "insert one Item with RETURNING (SA: `insert(Item).values().returning(Item)` + commit)",
        sa_insert,
        orm_insert,
        norm_scalar,
        writes=True,
        probe=NEW_ITEMS,
    ),
    Op(
        "insert_many100",
        "insert 100 Items (SA: `session.execute(insert(Item), rows)` + commit; orm: `insert_many`)",
        sa_insert_many,
        orm_insert_many,
        norm_scalar,
        writes=True,
        probe=NEW_ITEMS,
    ),
    Op(
        "update_one",
        "update 3 columns of one Item by pk (SA: `get` + attribute assignment + commit; orm: `update`)",
        sa_update,
        orm_update,
        norm_ignore,
        writes=True,
        prepare="UPDATE bo_item SET qty = -1, note = NULL, price = 0 WHERE id = :pk",
        probe=ONE_ITEM,
    ),
    Op(
        "transaction",
        "one transaction: insert + update + get + commit",
        sa_txn,
        orm_txn,
        norm_scalar,
        writes=True,
        probe=NEW_ITEMS,
    ),
    Op(
        "gather16",
        "16 concurrent `get`s of distinct pks (`asyncio.gather`); time is per gather of 16",
        sa_gather,
        orm_gather,
        norm_gather,
        units=16,
    ),
]
OP_NAMES = [op.name for op in OPS]


# ---------------------------------------------------------------------------- harness


def urls(dsn: str) -> tuple[str, str]:
    parts = urllib.parse.urlsplit(dsn)
    query = urllib.parse.parse_qsl(parts.query)
    pg_query = urllib.parse.urlencode(query + [("lazy_begin", "1")])
    pg = parts._replace(scheme="postgresql+pgflowrs_async", query=pg_query)
    apg = parts._replace(scheme="postgresql+asyncpg")
    return urllib.parse.urlunsplit(pg), urllib.parse.urlunsplit(apg)


@dataclass
class Arm:
    key: str
    label: str
    engine: Any
    maker: Any = None
    orm: Orm | None = None

    def build(self, op: Op) -> Fn:
        if self.orm is not None:
            return op.orm(self.orm)
        return op.sa(self.maker)


class Harness:
    def __init__(self, admin: Any) -> None:
        self.admin = admin
        self.seed_max = 0

    async def rows(self, sql: str, params: dict[str, Any]) -> list[tuple[Any, ...]]:
        async with self.admin.connect() as conn:
            result = await conn.execute(
                text(sql), {"seed_max": self.seed_max, **params}
            )
            return [tuple(r) for r in result.all()]

    async def execute(self, sql: str, params: dict[str, Any]) -> None:
        async with self.admin.begin() as conn:
            await conn.execute(text(sql), {"seed_max": self.seed_max, **params})

    async def reset_items(self) -> None:
        await self.execute("DELETE FROM bo_item WHERE id > :seed_max", {})


async def sanity(op: Op, arms: list[Arm], h: Harness) -> None:
    reference: tuple[str, Any] | None = None
    for arm in arms:
        fn = arm.build(op)
        if op.prepare:
            await h.execute(op.prepare, {"pk": item_pk_of(SANITY_I)})
        result = op.norm(await fn(SANITY_I))
        probed = await h.rows(*op.probe) if op.probe else None
        if op.writes:
            await h.reset_items()
        current = (result, probed)
        if reference is None:
            reference = (arm.key, current)
            continue
        if current != reference[1]:
            raise SystemExit(
                f"sanity check failed for {op.name}: {arm.key} differs from {reference[0]}\n"
                f"  {reference[0]}: {str(reference[1])[:600]}\n  {arm.key}: {str(current)[:600]}"
            )
        if probed is not None and not probed:
            raise SystemExit(f"sanity check failed for {op.name}: no row written")


async def timed(fn: Fn, base: int, n: int) -> tuple[float, float]:
    gc.collect()
    wall0, cpu0 = time.perf_counter(), time.process_time()
    for k in range(n):
        await fn(base + k)
    wall = time.perf_counter() - wall0
    cpu = time.process_time() - cpu0
    return wall / n * 1e6, cpu / n * 1e6


async def measure_op(
    op: Op, arms: list[Arm], h: Harness, seconds: float, reps: int, counter: list[int]
) -> dict[str, dict[str, Any]]:
    fns = {arm.key: arm.build(op) for arm in arms}
    iterations: dict[str, int] = {}
    for arm in arms:
        fn = fns[arm.key]
        for k in range(30):
            await fn(counter[0] + k)
        counter[0] += 30
        wall, _ = await timed(fn, counter[0], 15)
        counter[0] += 15
        iterations[arm.key] = max(5, int(seconds / (wall * 1e-6)))
        if op.writes:
            await h.reset_items()
    out: dict[str, dict[str, Any]] = {
        arm.key: {"iterations": iterations[arm.key], "wall_us": [], "cpu_us": []}
        for arm in arms
    }
    for rep in range(reps):
        order = arms[rep % len(arms) :] + arms[: rep % len(arms)]
        for arm in order:
            n = iterations[arm.key]
            wall, cpu = await timed(fns[arm.key], counter[0], n)
            counter[0] += n
            out[arm.key]["wall_us"].append(wall)
            out[arm.key]["cpu_us"].append(cpu)
            if op.writes:
                await h.reset_items()
    for arm in arms:
        out[arm.key]["wall_med_us"] = statistics.median(out[arm.key]["wall_us"])
        out[arm.key]["cpu_med_us"] = statistics.median(out[arm.key]["cpu_us"])
    return out


def git_rev() -> str:
    root = Path(__file__).resolve().parent.parent
    try:
        rev = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(root), "status", "--porcelain"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return rev + ("+uncommitted changes" if dirty else "")


def cores_used() -> str:
    cores = sorted(os.sched_getaffinity(0))
    return f"{len(cores)} ({','.join(map(str, cores))})"


def fmt_pair(cell: dict[str, Any] | None) -> str:
    if cell is None:
        return "n/a"
    return f"{cell['wall_med_us']:.1f} / {cell['cpu_med_us']:.1f}"


def ratio(a: float, b: float) -> str:
    return f"{a / b:.2f}x"


def render(
    results: dict[str, dict[str, dict[str, Any]]], meta: dict[str, Any], reps: int
) -> str:
    lines = [
        "# pgflowrs.orm vs SQLAlchemy 2.0 async ORM",
        "",
        (
            f"- date: {meta['date']}; python {meta['python']}, "
            f"sqlalchemy {meta['sqlalchemy']}, uvloop {meta['uvloop']}, "
            f"asyncpg {meta['asyncpg']}; git {meta['git']}; cores used: {meta['cores']}"
        ),
        f"- dataset: {meta['dataset']}",
        (
            f"- {reps} repetition(s) per cell, ~{meta['seconds']} s each, median "
            "reported; cells are `wall us / client cpu us` per operation"
        ),
        "",
        (
            "| operation | SQLAlchemy (pgflowrs dialect) wall / cpu us "
            "| SQLAlchemy (asyncpg) wall / cpu us | pgflowrs.orm wall / cpu us "
            "| speedup vs SA-pgflowrs wall | speedup vs SA-pgflowrs cpu |"
        ),
        "|---|---|---|---|---|---|",
    ]
    slower: list[str] = []
    for name, cells in results.items():
        sa, apg, orm = cells["sa_pgflowrs"], cells.get("sa_asyncpg"), cells["orm"]
        lines.append(
            f"| {name} | {fmt_pair(sa)} | {fmt_pair(apg)} | {fmt_pair(orm)} "
            f"| {ratio(sa['wall_med_us'], orm['wall_med_us'])} "
            f"| {ratio(sa['cpu_med_us'], orm['cpu_med_us'])} |"
        )
        for other, label in ((sa, "SA-pgflowrs"), (apg, "SA-asyncpg")):
            if other is not None and orm["wall_med_us"] > other["wall_med_us"]:
                slower.append(
                    f"{name}: pgflowrs.orm {orm['wall_med_us']:.1f} us vs {label} "
                    f"{other['wall_med_us']:.1f} us wall "
                    f"({orm['wall_med_us'] / other['wall_med_us'] - 1:+.0%})"
                )
    lines += [
        "",
        "Operations where pgflowrs.orm is slower in wall time than an SQLAlchemy arm:",
    ]
    lines += [f"- {s}" for s in slower] if slower else ["- none"]
    lines += [
        "",
        "Notes",
        "",
        *(f"- `{op.name}`: {op.desc}" for op in OPS if op.name in results),
        (
            "- CPU is the client process CPU time (`time.process_time()` deltas around "
            "the loop: the Python process, including the engine's threads in the "
            "pgflowrs arms); server CPU and network time are not in it. Wall is "
            "`time.perf_counter()`."
        ),
        (
            "- SA arms: a new `AsyncSession` per operation (like a web request handler), "
            "so the identity map is fresh each time, `expire_on_commit` is the default "
            "(True), loads use `selectinload`, `session.get`, `select(...)`, "
            "`insert(...).returning`, and `session.execute(insert(Model), rows)` for "
            "bulk. Writes use the unit of work (`session.add` / attribute assignment + "
            "`commit`); the orm uses its changeset path (`insert` / `update` RETURNING "
            "statements, `transaction()`)."
        ),
        (
            "- The two SA arms run exactly the same code; the pgflowrs dialect engine "
            "uses `lazy_begin=1` (plain SELECTs do not open a transaction block). "
            "`SQLAlchemy (asyncpg)` is SQLAlchemy over the stock asyncpg dialect."
        ),
        (
            "- JSON rows: SQLAlchemy has no JSON renderer, so the comparable work is the "
            "query plus `json.dumps` of hand-built dicts (Decimal / UUID as strings, "
            "datetimes `isoformat()`, enum member names); the SA arms share that code. "
            "`pgflowrs.orm` uses `find_json`."
        ),
        (
            "- `update_one`: SA issues a SELECT (`session.get`) and an UPDATE, the orm one "
            "`UPDATE ... RETURNING`. `transaction`: in SA the read-back is a `select` "
            "(not an identity-map hit) so both arms read the row from the database."
        ),
        (
            "- `gather16`: SA uses one session per concurrent task; the engines' pools "
            f"hold {POOL} connections, the Orm's pool is sized from its engine."
        ),
        (
            "- Write operations insert into `bo_item` (rows added by an arm are deleted "
            "outside the timing, after each repetition); updates touch the seeded rows."
        ),
        (
            "- Before timing, every operation is checked once per arm: same row count "
            "and first/last row values (JSON documents compared after parsing; writes "
            "compared by the rows read back from the database)."
        ),
    ]
    return "\n".join(lines) + "\n"


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn", default=os.environ.get("PGFLOWRS_TEST_DSN"))
    parser.add_argument(
        "--ops", default="", help=f"comma separated subset of: {', '.join(OP_NAMES)}"
    )
    parser.add_argument(
        "--seconds", type=float, default=0.5, help="target seconds per repetition"
    )
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument(
        "--quick", action="store_true", help="1 repetition of ~0.1 s (smoke run)"
    )
    parser.add_argument(
        "--json", metavar="PATH", help="also dump the raw numbers as JSON"
    )
    parser.add_argument(
        "--md", metavar="PATH", help="also write the markdown report to PATH"
    )
    args = parser.parse_args()
    if not args.dsn:
        parser.error("--dsn (or PGFLOWRS_TEST_DSN) is required")
    if args.quick:
        args.reps, args.seconds = 1, min(args.seconds, 0.1)
    wanted = [n for n in args.ops.split(",") if n]
    unknown = [n for n in wanted if n not in OP_NAMES]
    if unknown:
        parser.error(f"unknown ops {unknown}; choose from {OP_NAMES}")
    ops = [op for op in OPS if not wanted or op.name in wanted]

    pg_url, apg_url = urls(args.dsn)
    kwargs = {"pool_size": POOL, "max_overflow": 0}
    admin = create_async_engine(pg_url, pool_size=2, max_overflow=0)
    engines = [admin]
    h = Harness(admin)
    try:
        await seed(admin)
        async with admin.connect() as conn:
            h.seed_max = (
                await conn.execute(text("SELECT max(id) FROM bo_item"))
            ).scalar_one()
            counts = {
                t: (await conn.execute(text(f"SELECT count(*) FROM {t}"))).scalar_one()
                for t in ("bo_parent", "bo_child", "bo_grandchild", "bo_item")
            }
        arms: list[Arm] = []
        sa_pg = create_async_engine(pg_url, **kwargs)
        engines.append(sa_pg)
        arms.append(
            Arm("sa_pgflowrs", "SA (pgflowrs)", sa_pg, async_sessionmaker(sa_pg))
        )
        if asyncpg is not None:
            sa_apg = create_async_engine(apg_url, **kwargs)
            engines.append(sa_apg)
            arms.append(
                Arm("sa_asyncpg", "SA (asyncpg)", sa_apg, async_sessionmaker(sa_apg))
            )
        orm_engine = create_async_engine(pg_url, **kwargs)
        engines.append(orm_engine)
        orm = Orm(orm_engine)
        arms.append(Arm("orm", "pgflowrs.orm", orm_engine, orm=orm))

        print(
            f"checking {len(ops)} operations on {len(arms)} arms ...", file=sys.stderr
        )
        for op in ops:
            await sanity(op, arms, h)

        results: dict[str, dict[str, dict[str, Any]]] = {}
        counter = [1]
        for op in ops:
            results[op.name] = await measure_op(
                op, arms, h, args.seconds, args.reps, counter
            )
            cells = results[op.name]
            print(
                f"{op.name:16} "
                + "  ".join(
                    f"{k} {c['wall_med_us']:.1f}/{c['cpu_med_us']:.1f}us"
                    for k, c in cells.items()
                ),
                file=sys.stderr,
                flush=True,
            )
        await orm.close()

        meta = {
            "date": datetime.datetime.now().astimezone().strftime("%Y-%m-%d %H:%M %Z"),
            "python": platform.python_version(),
            "sqlalchemy": sqlalchemy.__version__,
            "uvloop": uvloop.__version__,
            "asyncpg": asyncpg.__version__ if asyncpg is not None else "not installed",
            "git": git_rev(),
            "cores": cores_used(),
            "seconds": args.seconds,
            "dataset": f"{counts['bo_parent']} parents x {CHILDREN_PER_PARENT} children x "
            f"{GRANDCHILDREN_PER_CHILD} grandchildren = {counts['bo_parent']} / "
            f"{counts['bo_child']} / {counts['bo_grandchild']} rows, "
            f"{counts['bo_item']} items (write target)",
        }
        report = render(results, meta, args.reps)
        print(report)
        if args.md:
            Path(args.md).write_text(report)
        if args.json:
            Path(args.json).write_text(
                json.dumps(
                    {"meta": meta, "reps": args.reps, "results": results}, indent=2
                )
            )
    finally:
        try:
            await drop_schema(admin)
        finally:
            for engine in engines:
                await engine.dispose()


if __name__ == "__main__":
    uvloop.run(main())
