"""Per-operation cost of reading through each layer (wall and client CPU, microseconds).

    PGFLOWRS_LIB=... PYTHONPATH=pgflowrs/src python tools/bench_prepared.py [--db DSN] [--only a,b] [--n N]

Layers (a layer is skipped if this checkout does not have it):
  raw        pgflowrs.asyncapi cursor, SQL text with positional parameters
  fastdb     pgflowrs.fast.FastDB.execute(select(...))          SQLAlchemy statement, no session
  orm        stock AsyncSession, select(Model)                  what an app does today
  fastorm    FastAsyncSession, select(Model)
  prepared   pgflowrs.prepared.prepare(...)  (when present)     statement compiled once, stateless records
Workloads: point3 (3 columns by pk), point17 (17 columns by pk), list20, list100 (17 columns),
           nplus1 (50 parents then children per parent), children_batch (50 parents + all children),
           pipelined (raw only: 50 parents, then the 50 child queries in ONE pipeline: two round trips),
           flight2 / flight3 (raw only: the SQL of graph/children_batch and graph/nested_batch, 2 / 3 statements sent by hand
           in ONE pipeline, rows not turned into records: the floor the graph layer is compared with),
           nested_batch (50 parents + children + each child's notes, three tables: orm selectinload chain
           and graph; no other layer has it).
Layer graph (pgflowrs.graph.prepare_graph, when present): children_batch = parents + children and
nested_batch = parents + children + notes, each ONE pipelined flight of 2 / 3 statements.
"""
from __future__ import annotations

import argparse
import asyncio
import datetime
import decimal
import enum
import math
import os
import statistics
import sys
import time
import uuid

import uvloop
from sqlalchemy import (Boolean, DateTime, Enum, ForeignKey, Integer, Numeric, String, Uuid, func, insert,
                        select, text, bindparam)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, selectinload

import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401
from pgflowrs import asyncapi
from pgflowrs.fast import FastDB
from pgflowrs.session import FastAsyncSession, close_fast

try:
    from pgflowrs.prepared import prepare  # type: ignore[attr-defined]
except ImportError:
    prepare = None
try:
    from pgflowrs.graph import prepare_graph  # type: ignore[attr-defined]
except ImportError:
    prepare_graph = None


class Color(enum.Enum):
    red = "red"
    green = "green"
    blue = "blue"


class Base(DeclarativeBase):
    pass


class Parent(Base):
    __tablename__ = "bp_parent"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    active: Mapped[bool] = mapped_column(Boolean)
    children: Mapped[list["Child"]] = relationship(back_populates="parent")


class Child(Base):
    __tablename__ = "bp_child"
    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    parent_id: Mapped[int] = mapped_column(ForeignKey("bp_parent.id"), index=True)
    label: Mapped[str | None] = mapped_column(String)
    color: Mapped[Color] = mapped_column(Enum(Color, name="bp_color"))
    price: Mapped[decimal.Decimal] = mapped_column(Numeric(12, 2))
    at: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
    meta: Mapped[dict] = mapped_column(JSONB)
    tags: Mapped[list[str]] = mapped_column(ARRAY(String))
    parent: Mapped[Parent] = relationship(back_populates="children")
    notes: Mapped[list["Note"]] = relationship(order_by="Note.id")


class Note(Base):
    __tablename__ = "bp_note"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    child_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("bp_child.id"), index=True)
    body: Mapped[str] = mapped_column(String)


class Wide(Base):
    __tablename__ = "bp_wide"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    group_id: Mapped[int] = mapped_column(Integer, index=True)
    c1: Mapped[str] = mapped_column(String)
    c2: Mapped[str | None] = mapped_column(String)
    c3: Mapped[str | None] = mapped_column(String)
    c4: Mapped[int] = mapped_column(Integer)
    c5: Mapped[int | None] = mapped_column(Integer)
    c6: Mapped[bool] = mapped_column(Boolean)
    c7: Mapped[decimal.Decimal] = mapped_column(Numeric(10, 3))
    c8: Mapped[datetime.datetime] = mapped_column(DateTime(timezone=True))
    c9: Mapped[datetime.datetime | None] = mapped_column(DateTime(timezone=True))
    c10: Mapped[uuid.UUID] = mapped_column(Uuid)
    c11: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    c12: Mapped[dict | None] = mapped_column(JSONB)
    c13: Mapped[Color] = mapped_column(Enum(Color, name="bp_color", create_type=False))
    c14: Mapped[str | None] = mapped_column(String)
    c15: Mapped[int] = mapped_column(Integer)


async def seed(engine) -> None:
    async with engine.begin() as conn:
        await conn.execute(text("DROP TABLE IF EXISTS bp_wide, bp_note, bp_child, bp_parent CASCADE"))
        await conn.execute(text("DROP TYPE IF EXISTS bp_color"))
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(insert(Parent), [{"id": i, "name": f"parent {i}", "active": i % 2 == 0} for i in range(1, 201)])
        kids = [dict(id=uuid.UUID(int=o * 1000 + j), parent_id=o, label=None if j % 4 == 0 else f"c{o}.{j}",
                     color=list(Color)[j % 3], price=decimal.Decimal(f"{o}.{j:02d}"),
                     at=datetime.datetime(2026, 1 + j % 12, 1 + o % 27, 10, j, tzinfo=datetime.timezone.utc),
                     meta={"o": o, "j": j}, tags=[f"t{j}", "c"] if j % 2 else []) for o in range(1, 201) for j in range(6)]
        await conn.execute(insert(Child), kids)
        await conn.execute(insert(Note), [dict(id=k * 2 + n, child_id=kid["id"], body=f"note {k}.{n}")
                                          for k, kid in enumerate(kids) for n in range(2)])
        wide = [dict(id=i, group_id=i % 20, c1=f"a{i}", c2=None if i % 3 == 0 else f"b{i}", c3="x" * (i % 40), c4=i,
                     c5=None if i % 5 == 0 else i * 2, c6=i % 2 == 0, c7=decimal.Decimal(f"{i}.125"),
                     c8=datetime.datetime(2025, 1 + i % 12, 1 + i % 27, tzinfo=datetime.timezone.utc),
                     c9=None if i % 7 == 0 else datetime.datetime(2024, 5, 5, tzinfo=datetime.timezone.utc),
                     c10=uuid.UUID(int=i), c11=None if i % 2 else uuid.UUID(int=i + 10**6),
                     c12=None if i % 4 == 0 else {"i": i}, c13=list(Color)[i % 3], c14=None, c15=i % 100)
                for i in range(1, 2001)]
        await conn.execute(insert(Wide), wide)


def dsn_parts(dsn: str):
    import urllib.parse
    p = urllib.parse.urlsplit(dsn)
    return urllib.parse.urlunsplit(p._replace(scheme="postgresql+pgflowrs_async")) + ("&" if p.query else "?") + "lazy_begin=1", dsn


async def measure(label, fn, n, results):
    for i in range(min(100, n)):
        await fn(i)
    walls, cpus = [], []
    for _ in range(5):
        w0, c0 = time.perf_counter(), time.process_time()
        for i in range(n):
            await fn(i)
        walls.append((time.perf_counter() - w0) / n * 1e6)
        cpus.append((time.process_time() - c0) / n * 1e6)
    results[label] = (statistics.median(walls), statistics.median(cpus))


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://pgflowrs:pgflowrs@127.0.0.1:5433/pgf_bench"))
    ap.add_argument("--only", default="")
    ap.add_argument("--n", type=int, default=1500)
    args = ap.parse_args()
    import psycopg2
    import urllib.parse
    p = urllib.parse.urlsplit(args.db)
    admin = urllib.parse.urlunsplit(p._replace(path="/postgres"))
    c = psycopg2.connect(admin); c.autocommit = True
    try:
        c.cursor().execute(f"CREATE DATABASE {p.path.lstrip('/')}")
    except psycopg2.errors.DuplicateDatabase:
        pass
    c.close()
    url, plain = dsn_parts(args.db)
    engine = create_async_engine(url, pool_size=10, max_overflow=0)
    await seed(engine)
    stock = async_sessionmaker(engine, expire_on_commit=False)
    fast = async_sessionmaker(engine, class_=FastAsyncSession, expire_on_commit=False)
    db = FastDB.from_engine(engine)
    raw = await asyncapi.connect(plain)
    cur = raw.cursor()
    prep: dict[str, object] = {}
    if prepare is not None:
        prep["p3"] = prepare(db, select(Wide.id, Wide.c1, Wide.c4).where(Wide.id == bindparam("id")))
        prep["p17"] = prepare(db, select(Wide).where(Wide.id == bindparam("id")))
        prep["l20"] = prepare(db, select(Wide).where(Wide.group_id == bindparam("g")).order_by(Wide.id).limit(20))
        prep["l100"] = prepare(db, select(Wide).where(Wide.group_id == bindparam("g")).order_by(Wide.id).limit(100))
        prep["par"] = prepare(db, select(Parent).order_by(Parent.id).limit(50))
        prep["kid"] = prepare(db, select(Child).where(Child.parent_id == bindparam("p")).order_by(Child.id))
        prep["kids"] = prepare(db, select(Child).where(Child.parent_id.in_(bindparam("ps", expanding=True))).order_by(Child.id)
                               if False else select(Child).where(Child.parent_id == func.any(bindparam("ps", type_=ARRAY(Integer)))).order_by(Child.id))
    ops: dict[str, object] = {}
    cols17 = "id, group_id, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15"

    async def raw_p3(i):
        await cur.execute("select id, c1, c4 from bp_wide where id = %s", (1 + i % 2000,)); return await cur.fetchall()
    async def raw_p17(i):
        await cur.execute(f"select {cols17} from bp_wide where id = %s", (1 + i % 2000,)); return await cur.fetchall()
    async def raw_l20(i):
        await cur.execute(f"select {cols17} from bp_wide where group_id = %s order by id limit 20", (i % 20,)); return await cur.fetchall()
    async def raw_l100(i):
        await cur.execute(f"select {cols17} from bp_wide where group_id = %s order by id limit 100", (i % 20,)); return await cur.fetchall()
    async def raw_nplus1(i):
        await cur.execute("select id, name, active from bp_parent order by id limit 50"); ps = await cur.fetchall()
        out = []
        for pr in ps:
            await cur.execute("select id, parent_id, label, color, price, at, meta, tags from bp_child where parent_id = %s order by id", (pr[0],))
            out.append(await cur.fetchall())
        return out
    ops["raw"] = {"point3": raw_p3, "point17": raw_p17, "list20": raw_l20, "list100": raw_l100, "nplus1": raw_nplus1}
    if hasattr(raw, "pipeline"):
        async def raw_pipelined(i):
            await cur.execute("select id, name, active from bp_parent order by id limit 50"); ps = await cur.fetchall()
            return [r.rows for r in await raw.pipeline(
                [("select id, parent_id, label, color, price, at, meta, tags from bp_child where parent_id = %s order by id", (pr[0],)) for pr in ps])]
        ops["raw"]["pipelined"] = raw_pipelined

    async def fdb_p3(i):
        return (await db.execute(select(Wide.id, Wide.c1, Wide.c4).where(Wide.id == 1 + i % 2000))).all()
    async def fdb_p17(i):
        return (await db.execute(select(Wide).where(Wide.id == 1 + i % 2000))).all()
    async def fdb_l20(i):
        return (await db.execute(select(Wide).where(Wide.group_id == i % 20).order_by(Wide.id).limit(20))).all()
    async def fdb_l100(i):
        return (await db.execute(select(Wide).where(Wide.group_id == i % 20).order_by(Wide.id).limit(100))).all()
    async def fdb_nplus1(i):
        ps = (await db.execute(select(Parent).order_by(Parent.id).limit(50))).all()
        return [(await db.execute(select(Child).where(Child.parent_id == r.id).order_by(Child.id))).all() for r in ps]
    ops["fastdb"] = {"point3": fdb_p3, "point17": fdb_p17, "list20": fdb_l20, "list100": fdb_l100, "nplus1": fdb_nplus1}

    def orm_ops(maker):
        async def p3(i):
            async with maker() as s:
                return (await s.execute(select(Wide.id, Wide.c1, Wide.c4).where(Wide.id == 1 + i % 2000))).all()
        async def p17(i):
            async with maker() as s:
                return await s.get(Wide, 1 + i % 2000)
        async def l20(i):
            async with maker() as s:
                return (await s.scalars(select(Wide).where(Wide.group_id == i % 20).order_by(Wide.id).limit(20))).all()
        async def l100(i):
            async with maker() as s:
                return (await s.scalars(select(Wide).where(Wide.group_id == i % 20).order_by(Wide.id).limit(100))).all()
        async def nplus1(i):
            async with maker() as s:
                ps = (await s.scalars(select(Parent).order_by(Parent.id).limit(50))).all()
                return [(await s.scalars(select(Child).where(Child.parent_id == pr.id).order_by(Child.id))).all() for pr in ps]
        async def batch(i):
            async with maker() as s:
                return (await s.scalars(select(Parent).options(selectinload(Parent.children)).order_by(Parent.id).limit(50))).all()
        async def nested(i):
            async with maker() as s:
                return (await s.scalars(select(Parent).options(selectinload(Parent.children).selectinload(Child.notes))
                                        .order_by(Parent.id).limit(50))).all()
        return {"point3": p3, "point17": p17, "list20": l20, "list100": l100, "nplus1": nplus1, "children_batch": batch,
                "nested_batch": nested}
    ops["orm"] = orm_ops(stock)
    ops["fastorm"] = orm_ops(fast)
    if prep:
        async def pr_p3(i): return await prep["p3"].all(id=1 + i % 2000)
        async def pr_p17(i): return await prep["p17"].all(id=1 + i % 2000)
        async def pr_l20(i): return await prep["l20"].all(g=i % 20)
        async def pr_l100(i): return await prep["l100"].all(g=i % 20)
        async def pr_nplus1(i):
            ps = await prep["par"].all()
            return [await prep["kid"].all(p=r.id) for r in ps]
        async def pr_batch(i):
            ps = await prep["par"].all()
            return ps, await prep["kids"].all(ps=[r.id for r in ps])
        ops["prepared"] = {"point3": pr_p3, "point17": pr_p17, "list20": pr_l20, "list100": pr_l100, "nplus1": pr_nplus1, "children_batch": pr_batch}
    if prepare_graph is not None:
        graph_kids = prepare_graph(db, select(Parent).order_by(Parent.id).limit(50), load={Parent.children: {}})
        graph_nested = prepare_graph(db, select(Parent).order_by(Parent.id).limit(50),
                                     load={Parent.children: {Child.notes: {}}})
        async def gr_batch(i): return await graph_kids.all()
        async def gr_nested(i): return await graph_nested.all()
        if hasattr(raw, "pipeline"):  # the same statements, hand-sent in one flight, rows undecoded into records
            async def flight(q, i):
                return [r.rows for r in await raw.pipeline([(sql, {"param_1": 50}) for sql in q.statements])]
            async def raw_flight2(i): return await flight(graph_kids, i)
            async def raw_flight3(i): return await flight(graph_nested, i)
            ops["raw"]["flight2"] = raw_flight2
            ops["raw"]["flight3"] = raw_flight3
        ops["graph"] = {"children_batch": gr_batch, "nested_batch": gr_nested}
    want = set(args.only.split(",")) if args.only else None
    results: dict[str, tuple[float, float]] = {}
    for layer, table in ops.items():
        for name, fn in table.items():
            if want and layer not in want and name not in want:
                continue
            n = max(30, args.n // (30 if name in ("nplus1", "pipelined") else 5 if name in ("list100", "nested_batch") else 1))
            await measure(f"{layer}/{name}", fn, n, results)
            print(f"{layer + '/' + name:26} wall {results[f'{layer}/{name}'][0]:9.1f} us   cpu {results[f'{layer}/{name}'][1]:9.1f} us", flush=True)
    await close_fast(engine)
    await db.close()
    await engine.dispose()


if __name__ == "__main__":
    uvloop.run(main())
