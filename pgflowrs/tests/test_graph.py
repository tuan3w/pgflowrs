"""pgflowrs.graph: a read and its relationships in one flight.

The oracle for every graph is SQLAlchemy's own ``selectinload`` on the stock
``AsyncSession``: same rows, same values (types included), same child order, same
statement count. The flight itself is checked with a spy on the driver's pipeline
entry point.
"""

import asyncio
import datetime
import decimal
import enum
import functools
import random
import re
import uuid
import warnings

import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Enum,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    Numeric,
    String,
    Table,
    Uuid,
    bindparam,
    event,
    exc,
    func,
    literal,
    literal_column,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import (
    DeclarativeBase,
    aliased,
    column_property,
    deferred,
    joinedload,
    mapped_column,
    relationship,
    selectinload,
)

UTC = datetime.timezone.utc


class Color(enum.Enum):
    red = "red"
    green = "green"
    blue = "blue"


class Base(DeclarativeBase):
    pass


parent_group = Table(
    "gr_parent_group",
    Base.metadata,
    Column("parent_id", ForeignKey("gr_parent.id"), primary_key=True),
    Column("group_id", ForeignKey("gr_group.id"), primary_key=True),
)

shelf_tag = Table(
    "gr_shelf_tag",
    Base.metadata,
    Column("shelf_a", Integer, primary_key=True),
    Column("shelf_b", Integer, primary_key=True),
    Column("tag_id", ForeignKey("gr_tag.id"), primary_key=True),
    ForeignKeyConstraint(["shelf_a", "shelf_b"], ["gr_shelf.a", "gr_shelf.b"]),
)


class Parent(Base):
    __tablename__ = "gr_parent"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    active = mapped_column(Boolean)
    children = relationship("Child", back_populates="parent", order_by="Child.id")
    unordered = relationship("Child", viewonly=True)
    profile = relationship("Profile", uselist=False, back_populates="parent")
    groups = relationship(
        "Group",
        secondary=parent_group,
        order_by="Group.name, Group.id",
        back_populates="parents",
    )
    labelled = relationship(
        "Child",
        primaryjoin="and_(Parent.id == Child.parent_id, Child.label != None)",
        viewonly=True,
    )
    dynamic = relationship("Child", lazy="dynamic", viewonly=True)
    namesake = relationship(
        "Parent",
        primaryjoin="foreign(Parent.name) == remote(Parent.name)",
        order_by="desc(Parent.id)",
        uselist=False,
        viewonly=True,
    )
    same_name = relationship(
        "Parent",
        primaryjoin="Parent.name == foreign(remote(Parent.name))",
        viewonly=True,
        order_by="Parent.id",
    )


class Child(Base):
    __tablename__ = "gr_child"
    id = mapped_column(Uuid, primary_key=True)
    parent_id = mapped_column(ForeignKey("gr_parent.id"), index=True)
    label = mapped_column(String)
    color = mapped_column(Enum(Color, name="gr_color"))
    price = mapped_column(Numeric(12, 2))
    at = mapped_column(DateTime(timezone=True))
    meta = mapped_column(JSONB)
    tags = mapped_column(ARRAY(String))
    # a literal bind in the columns: this statement's anonymous names shift
    shout = column_property(func.coalesce(label, literal("none")))
    # a literal named like the parent statement's LIMIT / literals: when this table's
    # statement is built, the numbering of the anonymous binds moves
    excited = column_property(label + literal("!"))
    parent = relationship("Parent", back_populates="children")
    tagrows = relationship("Tag", order_by="Tag.id", back_populates="child")


class Tag(Base):
    __tablename__ = "gr_tag"
    id = mapped_column(Integer, primary_key=True)
    child_id = mapped_column(ForeignKey("gr_child.id"), index=True)
    name = mapped_column(String)
    child = relationship("Child", back_populates="tagrows")


class Profile(Base):
    __tablename__ = "gr_profile"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("gr_parent.id"), unique=True)
    bio = mapped_column(String)
    parent = relationship("Parent", back_populates="profile")


class Group(Base):
    __tablename__ = "gr_group"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    parents = relationship(
        "Parent",
        secondary=parent_group,
        order_by="Parent.id",
        back_populates="groups",
    )


class Shelf(Base):
    __tablename__ = "gr_shelf"
    a = mapped_column(Integer, primary_key=True)
    b = mapped_column(Integer, primary_key=True)
    books = relationship("Book", order_by="Book.id", back_populates="shelf")
    tags = relationship("Tag", secondary=shelf_tag, order_by="Tag.id", viewonly=True)


class Book(Base):
    __tablename__ = "gr_book"
    __table_args__ = (
        ForeignKeyConstraint(["shelf_a", "shelf_b"], ["gr_shelf.a", "gr_shelf.b"]),
    )
    id = mapped_column(Integer, primary_key=True)
    shelf_a = mapped_column(Integer)
    shelf_b = mapped_column(Integer)
    title = mapped_column(String)
    shelf = relationship("Shelf", back_populates="books")


class Node(Base):
    __tablename__ = "gr_node"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("gr_node.id"))
    name = mapped_column(String)
    children = relationship("Node", order_by="Node.id", back_populates="parent")
    parent = relationship("Node", remote_side=[id], back_populates="children")


class Item(Base):
    __tablename__ = "gr_item"
    id = mapped_column(Integer, primary_key=True)
    owner_id = deferred(mapped_column(ForeignKey("gr_parent.id")))
    owner = relationship("Parent")


class Ghost(Base):
    """Never created in the database: its statements fail."""

    __tablename__ = "gr_ghost"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("gr_parent.id"))


class Blast(Base):
    """Created, but selecting its rows divides by zero."""

    __tablename__ = "gr_blast"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("gr_parent.id"))
    boom = column_property(literal_column("1 / (gr_blast.id - gr_blast.id)"))


Parent.ghosts = relationship("Ghost", order_by="Ghost.id")
Parent.blasts = relationship("Blast", order_by="Blast.id")


def _url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def _data():
    rnd = random.Random(7)
    parents = [
        {"id": i, "name": f"n{i % 7}", "active": i % 3 != 0} for i in range(1, 61)
    ]
    children = []
    cid = 0
    for parent in parents:
        for _ in range(0 if parent["id"] % 5 == 0 else rnd.randint(1, 6)):
            cid += 1
            children.append(
                {
                    "id": uuid.UUID(int=rnd.getrandbits(120) + cid),
                    "parent_id": parent["id"],
                    "label": None if cid % 4 == 0 else f"c{cid}",
                    "color": rnd.choice(list(Color)),
                    "price": decimal.Decimal(
                        f"{rnd.randint(0, 99999)}.{cid % 100:02d}"
                    ),
                    "at": datetime.datetime(2026, 1, 1, tzinfo=UTC)
                    + datetime.timedelta(minutes=cid * 37),
                    "meta": {"i": cid, "n": None, "l": [1, 2]},
                    "tags": ["a", "b"] if cid % 2 else [],
                }
            )
    for _ in range(5):  # orphans: NULL foreign key
        cid += 1
        children.append(
            {
                "id": uuid.UUID(int=rnd.getrandbits(120) + cid),
                "parent_id": None,
                "label": "orphan",
                "color": Color.red,
                "price": decimal.Decimal("1.00"),
                "at": datetime.datetime(2026, 2, 1, tzinfo=UTC),
                "meta": {},
                "tags": None,
            }
        )
    tags = []
    for n, child in enumerate(children):
        for k in range(n % 4):
            tags.append({"id": len(tags) + 1, "child_id": child["id"], "name": f"t{k}"})
    tags.append({"id": len(tags) + 1, "child_id": None, "name": "loose"})
    profiles = [
        {"id": p["id"], "parent_id": p["id"], "bio": f"bio{p['id']}"}
        for p in parents
        if p["id"] % 4
    ]
    groups = [{"id": g, "name": f"g{g % 3}"} for g in range(1, 8)]
    links = [
        {"parent_id": p["id"], "group_id": g["id"]}
        for p in parents
        for g in groups
        if (p["id"] * 3 + g["id"]) % 5 == 0
    ]
    shelves = [{"a": a, "b": b} for a, b in [(1, 1), (1, 2), (2, 1), (2, 2), (3, 1)]]
    books = [
        {"id": 1, "shelf_a": 1, "shelf_b": 1, "title": "a"},
        {"id": 2, "shelf_a": 1, "shelf_b": 1, "title": "b"},
        {"id": 3, "shelf_a": 2, "shelf_b": 2, "title": "c"},
        {"id": 4, "shelf_a": None, "shelf_b": 1, "title": "d"},  # partial NULL key
        {"id": 5, "shelf_a": 1, "shelf_b": None, "title": "e"},
        {"id": 6, "shelf_a": None, "shelf_b": None, "title": "f"},
        {"id": 7, "shelf_a": 3, "shelf_b": 1, "title": "g"},
    ]
    shelf_tags = [
        {"shelf_a": 1, "shelf_b": 1, "tag_id": 1},
        {"shelf_a": 1, "shelf_b": 1, "tag_id": 3},
        {"shelf_a": 2, "shelf_b": 2, "tag_id": 3},
        {"shelf_a": 3, "shelf_b": 1, "tag_id": 2},
    ]
    nodes = [
        {"id": i, "parent_id": None if i == 1 else i // 2, "name": f"node{i}"}
        for i in range(1, 41)
    ]
    items = [{"id": i, "owner_id": i if i % 2 else None} for i in range(1, 7)]
    return {
        "parents": parents,
        "children": children,
        "tags": tags,
        "profiles": profiles,
        "groups": groups,
        "links": links,
        "shelves": shelves,
        "books": books,
        "shelf_tags": shelf_tags,
        "nodes": nodes,
        "items": items,
        "blasts": [{"id": 1, "parent_id": 1}, {"id": 2, "parent_id": 2}],
    }


class Spy:
    """Counts what reaches the connection: pipelines and single statements."""

    def __init__(self, monkeypatch):
        from pgflowrs import asyncapi

        self.pipelines: list[list[str]] = []
        self.singles: list[str] = []
        state = asyncapi._ConnState
        pipe = state.execute_pipeline_payload
        single = state.exec_query
        spy = self

        @functools.wraps(pipe)
        async def spied_pipe(self_, payload, sqls):
            spy.pipelines.append(list(sqls))
            return await pipe(self_, payload, sqls)

        @functools.wraps(single)
        async def spied_single(self_, sql, *args, **kwargs):
            spy.singles.append(sql if isinstance(sql, str) else sql.decode())
            return await single(self_, sql, *args, **kwargs)

        monkeypatch.setattr(state, "execute_pipeline_payload", spied_pipe)
        monkeypatch.setattr(state, "exec_query", spied_single)

    def reset(self):
        self.pipelines.clear()
        self.singles.clear()


def _run(dsn, body, pool=3, lazy=True, rows=True):
    import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401  registers the dialect
    from pgflowrs.fast import FastDB

    data = _data()
    tables = [t for t in Base.metadata.sorted_tables if t.name not in ("gr_ghost",)]

    async def run():
        engine = create_async_engine(
            _url(dsn) + ("?lazy_begin=1" if lazy else ""), pool_size=2
        )
        async with engine.begin() as conn:
            await conn.execute(text("DROP TYPE IF EXISTS gr_color CASCADE"))
            for table in reversed(Base.metadata.sorted_tables):
                await conn.execute(text(f"DROP TABLE IF EXISTS {table.name} CASCADE"))
            await conn.run_sync(
                lambda sync_conn: Base.metadata.create_all(sync_conn, tables=tables)
            )
            if rows:
                await conn.execute(Parent.__table__.insert(), data["parents"])
                await conn.execute(Child.__table__.insert(), data["children"])
                await conn.execute(Tag.__table__.insert(), data["tags"])
                await conn.execute(Profile.__table__.insert(), data["profiles"])
                await conn.execute(Group.__table__.insert(), data["groups"])
                await conn.execute(parent_group.insert(), data["links"])
                await conn.execute(Shelf.__table__.insert(), data["shelves"])
                await conn.execute(Book.__table__.insert(), data["books"])
                await conn.execute(shelf_tag.insert(), data["shelf_tags"])
                await conn.execute(Node.__table__.insert(), data["nodes"])
                await conn.execute(Item.__table__.insert(), data["items"])
                await conn.execute(Blast.__table__.insert(), data["blasts"])
        db = FastDB.from_engine(engine, max_size=pool)
        if (
            not lazy
        ):  # FastDB's own pool is lazy_begin; the transaction-block path wants it off
            db._pool._lazy_begin = False
        try:
            await body(engine, db)
        finally:
            await db.close()
            async with engine.begin() as conn:
                await conn.execute(text("DROP TYPE IF EXISTS gr_color CASCADE"))
                for table in reversed(Base.metadata.sorted_tables):
                    await conn.execute(
                        text(f"DROP TABLE IF EXISTS {table.name} CASCADE")
                    )
            await engine.dispose()

    asyncio.run(run())


# -- the oracle ---------------------------------------------------------------------


def _loaders(load):
    """``selectinload`` options for a ``load`` mapping."""
    options = []
    for attribute, sub in load.items():
        loader = selectinload(attribute)
        if sub:
            loader = loader.options(*_loaders(sub))
        options.append(loader)
    return options


def _tree(obj, cls, load):
    """An ORM instance or a graph record as nested dicts of typed values: every
    mapped column (column_property included) and every loaded relationship."""
    mapper = sa.inspect(cls)
    out = {}
    for prop in mapper.column_attrs:
        value = getattr(obj, prop.key)
        out[prop.key] = (type(value), value)
    for key, sub in load.items():
        rel = sub_rel = mapper.relationships[key.key if hasattr(key, "key") else key]
        value = getattr(obj, rel.key)
        target = sub_rel.mapper.class_
        nested = sub or {}
        if value is None:
            out[rel.key] = None
        elif rel.uselist:
            assert isinstance(value, list) or not hasattr(value, "_sa_adapter"), type(
                value
            )
            out[rel.key] = [_tree(item, target, nested) for item in value]
        else:
            out[rel.key] = _tree(value, target, nested)
    return out


async def _orm(engine, statement, load, params=None):
    async with AsyncSession(engine, expire_on_commit=False) as session:
        counted: list[str] = []

        def count(conn, cursor, stmt, parameters, context, executemany):
            counted.append(stmt)

        event.listen(engine.sync_engine, "before_cursor_execute", count)
        try:
            rows = (
                await session.scalars(statement.options(*_loaders(load)), params or {})
            ).all()
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", count)
        return rows, counted


async def _same(engine, db, statement, load, cls, params=None, statements=True):
    """The graph's records equal selectinload's instances; returns (records, q)."""
    from pgflowrs.graph import prepare_graph

    q = prepare_graph(db, statement, load=load)
    got = await q.all(**(params or {}))
    expected, counted = await _orm(engine, statement, load, params)
    assert [_tree(r, cls, load) for r in got] == [_tree(o, cls, load) for o in expected]
    if statements and expected:
        assert len(counted) == len(q.statements)
    return got, q


# -- values: differential against selectinload ---------------------------------------


def test_one_to_many_with_filter_order_and_limit(dsn):
    async def body(engine, db):
        stmt = (
            select(Parent)
            .where(Parent.active == bindparam("a"))
            .order_by(Parent.id)
            .limit(25)
        )
        for active in (True, False):
            got, q = await _same(
                engine, db, stmt, {Parent.children: {}}, Parent, {"a": active}
            )
            assert got and all(r.active == active for r in got)
            assert len(q.statements) == 2
        got, _ = await _same(
            engine, db, stmt, {Parent.children: {}}, Parent, {"a": True}
        )
        assert any(r.children for r in got) and any(not r.children for r in got)
        assert all(isinstance(r.children, list) for r in got)

    _run(dsn, body)


def test_many_to_one_one_to_one_and_null_foreign_keys(dsn):
    async def body(engine, db):
        # children with a NULL parent_id get None, the others their parent
        got, _ = await _same(
            engine,
            db,
            select(Child).order_by(Child.id),
            {Child.parent: {}},
            Child,
        )
        assert any(r.parent is None for r in got)
        assert any(r.parent is not None for r in got)
        # one-to-one: a record or None
        got, _ = await _same(
            engine,
            db,
            select(Parent).order_by(Parent.id),
            {Parent.profile: {}},
            Parent,
        )
        assert any(r.profile is None for r in got) and any(r.profile for r in got)
        # one-to-one, from the other side
        got, _ = await _same(
            engine,
            db,
            select(Profile).order_by(Profile.id),
            {Profile.parent: {}},
            Profile,
        )
        assert all(r.parent.id == r.parent_id for r in got)

    _run(dsn, body)


def test_several_relationships_and_nesting_in_one_graph(dsn):
    async def body(engine, db):
        load = {
            Parent.children: {Child.tagrows: {Tag.child: {}}, Child.parent: {}},
            Parent.profile: {},
            Parent.groups: {Group.parents: {}},
        }
        stmt = select(Parent).where(Parent.id <= bindparam("m")).order_by(Parent.id)
        got, q = await _same(engine, db, stmt, load, Parent, {"m": 40})
        assert len(q.statements) == 8
        assert any(c.tagrows for r in got for c in r.children)
        assert any(r.groups for r in got)
        # three levels, keyed by uuid at the second
        stmt3 = select(Parent).order_by(Parent.id).limit(12)
        await _same(
            engine,
            db,
            stmt3,
            {Parent.children: {Child.tagrows: {Tag.child: {Child.parent: {}}}}},
            Parent,
        )

    _run(dsn, body)


def test_many_to_many_both_directions_and_ordering(dsn):
    async def body(engine, db):
        got, q = await _same(
            engine,
            db,
            select(Parent).order_by(Parent.id),
            {Parent.groups: {}},
            Parent,
        )
        assert any(len(r.groups) > 1 for r in got)
        names = [[g.name for g in r.groups] for r in got]
        assert all(n == sorted(n) for n in names)  # relationship order_by name, id
        got, _ = await _same(
            engine,
            db,
            select(Group).order_by(Group.id),
            {Group.parents: {Parent.profile: {}}},
            Group,
        )
        assert all(
            [p.id for p in g.parents] == sorted(p.id for p in g.parents) for g in got
        )
        # the secondary's key columns are not part of the child record
        assert q.statements[1].count("gr_parent_group") >= 1
        assert got[0].parents[0]._fields[:2] == ("id", "name")

    _run(dsn, body)


def test_composite_keys_with_partial_nulls(dsn):
    async def body(engine, db):
        got, _ = await _same(
            engine,
            db,
            select(Shelf).order_by(Shelf.a, Shelf.b),
            {Shelf.books: {Book.shelf: {}}},
            Shelf,
        )
        assert [len(s.books) for s in got] == [2, 0, 0, 1, 1]
        got, _ = await _same(
            engine,
            db,
            select(Book).order_by(Book.id),
            {Book.shelf: {Shelf.books: {}}},
            Book,
        )
        by_id = {b.id: b for b in got}
        assert (
            by_id[4].shelf is None and by_id[5].shelf is None and by_id[6].shelf is None
        )
        assert by_id[1].shelf.a == 1
        # composite many-to-many through a secondary
        await _same(
            engine,
            db,
            select(Shelf).order_by(Shelf.a, Shelf.b),
            {Shelf.tags: {}},
            Shelf,
        )

    _run(dsn, body)


def test_self_referential_relationships(dsn):
    async def body(engine, db):
        got, _ = await _same(
            engine,
            db,
            select(Node).where(Node.id <= 10).order_by(Node.id),
            {Node.children: {Node.children: {Node.children: {}}}},
            Node,
        )
        assert [c.id for c in got[0].children] == [2, 3]
        got, _ = await _same(
            engine,
            db,
            select(Node).order_by(Node.id),
            {Node.parent: {Node.parent: {}}},
            Node,
        )
        assert (
            got[0].parent is None
            and got[5].parent.id == 3
            and got[5].parent.parent.id == 1
        )

    _run(dsn, body)


def test_a_subquery_over_the_same_table_does_not_correlate_with_the_statement_around_it(
    dsn,
):
    async def body(engine, db):
        # the parent statement reads two tables (an implicit join); its reduced copy
        # sits inside a statement over gr_node and must keep its own FROM gr_node
        stmt = select(Node).where(Node.id == Item.id).order_by(Node.id)
        got, q = await _same(
            engine, db, stmt, {Node.children: {Node.children: {}}}, Node
        )
        assert [n.id for n in got] == [1, 2, 3, 4, 5, 6]
        assert [c.id for c in got[0].children] == [2, 3]
        assert "FROM gr_node, gr_item" in q.statements[2]

    _run(dsn, body)


def test_empty_results_and_missing_children(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        stmt = select(Parent).where(Parent.id > bindparam("m")).order_by(Parent.id)
        got, q = await _same(
            engine,
            db,
            stmt,
            {Parent.children: {Child.tagrows: {}}, Parent.profile: {}},
            Parent,
            {"m": 10**6},
            statements=False,
        )
        assert got == [] and len(q.statements) == 4  # all in the flight anyway
        # parents without children: [] / None, new list each
        q = prepare_graph(
            db,
            select(Parent).where(Parent.id % 5 == 0).order_by(Parent.id),
            load={Parent.children: {}, Parent.profile: {}},
        )
        got = await q.all()
        assert got and all(r.children == [] for r in got)
        assert got[0].children is not got[1].children
        assert sum(r.profile is None for r in got) >= 1

    _run(dsn, body)


def test_values_and_types_are_the_type_processors(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        q = prepare_graph(
            db,
            select(Parent).where(Parent.id == bindparam("id")),
            load={Parent.children: {Child.tagrows: {}}},
        )
        parent = await q.one(id=1)
        child = parent.children[0]
        assert isinstance(child.id, uuid.UUID) and isinstance(child.color, Color)
        assert isinstance(child.price, decimal.Decimal)
        assert child.at.tzinfo is not None and isinstance(child.meta, dict)
        assert type(child).__name__ == "Child" and type(parent).__name__ == "Parent"
        assert type(child)._fields[-1] == "tagrows"
        assert type(parent)._fields == ("id", "name", "active", "children")

    _run(dsn, body)


def test_ties_in_the_sort_key_pick_the_same_parents(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        # name is shared by many parents: the primary key joins the sort so the
        # parent statement and the subqueries cut at the same row
        stmt = select(Parent).order_by(Parent.name).limit(9)
        q = prepare_graph(db, stmt, load={Parent.children: {Child.tagrows: {}}})
        assert all(
            "ORDER BY gr_parent.name, gr_parent.id" in s for s in q.statements[:2]
        )
        got = await q.all()
        expected, _ = await _orm(
            engine,
            select(Parent).order_by(Parent.name, Parent.id).limit(9),
            {Parent.children: {Child.tagrows: {}}},
        )
        load = {Parent.children: {Child.tagrows: {}}}
        assert [_tree(r, Parent, load) for r in got] == [
            _tree(o, Parent, load) for o in expected
        ]
        # an ordering that has the key already is left as written
        both = prepare_graph(
            db,
            select(Parent).order_by(Parent.id.desc(), Parent.name).limit(3),
            load={Parent.children: {}},
        )
        for sql in both.statements:
            assert "ORDER BY gr_parent.id DESC, gr_parent.name \n LIMIT" in sql

    _run(dsn, body)


def test_large_fan_out_and_more_parents_than_selectinload_chunks(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        async with engine.begin() as conn:
            await conn.execute(
                Parent.__table__.insert(),
                [
                    {"id": 1000 + i, "name": "bulk", "active": True}
                    for i in range(1, 1201)
                ],
            )
            await conn.execute(
                Child.__table__.insert(),
                [
                    {
                        "id": uuid.UUID(int=10**30 + i),
                        "parent_id": 1001 if i < 3000 else 1000 + 1 + i % 1200,
                        "label": str(i),
                        "color": Color.blue,
                        "price": decimal.Decimal(i),
                        "at": datetime.datetime(2026, 3, 1, tzinfo=UTC),
                        "meta": None,
                        "tags": [],
                    }
                    for i in range(3300)
                ],
            )
        stmt = select(Parent).where(Parent.name == "bulk").order_by(Parent.id)
        load = {Parent.children: {}}
        q = prepare_graph(db, stmt, load=load)
        got = await q.all()
        expected, counted = await _orm(engine, stmt, load)
        assert len(counted) == 1 + 3  # selectinload chunks 1200 parents at 500
        assert [_tree(r, Parent, load) for r in got] == [
            _tree(o, Parent, load) for o in expected
        ]
        assert len(got) == 1200 and len(got[0].children) == 3000
        assert len({r.id for r in got}) == len(got)  # no parent row twice

    _run(dsn, body)


def test_a_one_to_many_never_repeats_a_parent(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        q = prepare_graph(
            db, select(Parent).order_by(Parent.id), load={Parent.children: {}}
        )
        got = await q.all()
        ids = [r.id for r in got]
        assert ids == list(range(1, 61)) and len(set(ids)) == 60
        total = sum(len(r.children) for r in got)
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text("SELECT count(*) FROM gr_child WHERE parent_id IS NOT NULL")
                )
            ).scalar_one()
        assert total == rows

    _run(dsn, body)


def test_a_key_that_is_not_unique_gives_each_parent_its_own_list(dsn):
    async def body(engine, db):
        got, _ = await _same(
            engine,
            db,
            select(Parent).order_by(Parent.id),
            {Parent.same_name: {}},
            Parent,
        )
        # parents 1 and 8 share a name, hence the same rows: equal lists, not one list
        assert got[0].same_name == got[7].same_name and len(got[0].same_name) > 1
        assert got[0].same_name is not got[7].same_name

    _run(dsn, body)


def test_a_many_to_one_over_a_key_that_is_not_the_primary_key(dsn, recwarn):
    async def body(engine, db):
        got, q = await _same(
            engine,
            db,
            select(Parent).order_by(Parent.id),
            {Parent.namesake: {}},
            Parent,
        )
        # the relationship's order_by decides which row is kept (the first)
        assert got[0].namesake.id == 57 and got[56].namesake.id == 57
        assert "ORDER BY gr_parent.id DESC" in q.statements[1]
        assert any("uselist=False" in str(w.message) for w in recwarn.list)

    _run(dsn, body)


def test_columns_and_attributes_with_different_names(dsn):
    """A model whose column and attribute names differ keeps working: rows are
    attached by column, not by attribute name."""

    class Other(DeclarativeBase):
        pass

    class Boss(Other):
        __tablename__ = "gr_boss"
        ident = mapped_column("id", Integer, primary_key=True)
        title = mapped_column("title_x", String)
        reports = relationship("Report", order_by="Report.ident")

    class Report(Other):
        __tablename__ = "gr_report"
        ident = mapped_column("id", Integer, primary_key=True)
        boss_ref = mapped_column("boss_id", ForeignKey("gr_boss.id"))
        note = mapped_column(String)

    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        async with engine.begin() as conn:
            await conn.run_sync(Other.metadata.create_all)
            await conn.execute(
                Boss.__table__.insert(),
                [{"id": 1, "title_x": "x"}, {"id": 2, "title_x": "y"}],
            )
            await conn.execute(
                Report.__table__.insert(),
                [
                    {"id": 1, "boss_id": 1, "note": "a"},
                    {"id": 2, "boss_id": 1, "note": "b"},
                ],
            )
        try:
            q = prepare_graph(
                db, select(Boss).order_by(Boss.ident), load={Boss.reports: {}}
            )
            got = await q.all()
            assert [r.id for r in got] == [1, 2]
            assert [(c.id, c.boss_id, c.note) for c in got[0].reports] == [
                (1, 1, "a"),
                (2, 1, "b"),
            ]
            assert got[1].reports == []
        finally:
            async with engine.begin() as conn:
                await conn.run_sync(Other.metadata.drop_all)

    _run(dsn, body)


# -- parameters ----------------------------------------------------------------------


def test_bind_names_are_aligned_across_statements(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        stmt = (
            select(Parent)
            .where(Parent.active == bindparam("a"), Parent.id > 3)
            .order_by(Parent.id)
            .limit(4)
        )
        q = prepare_graph(
            db, stmt, load={Parent.children: {Child.tagrows: {}}, Parent.profile: {}}
        )
        # Child's column_properties carry literals of their own: its statement
        # numbers the anonymous binds from 1 in the SELECT list, so the parent's
        # LIMIT (param_1 in the root statement) is param_3 there
        child_sql = q.statements[1]
        assert "LIMIT %(param_3)s::INTEGER" in child_sql
        assert "LIMIT %(param_1)s::INTEGER" in q.statements[0]
        base = await q.all(a=True)
        assert [r.id for r in base] == [4, 5, 7, 8]
        few = await q.all(a=True, param_1=2)  # the LIMIT, by the root's name
        assert [r.id for r in few] == [4, 5]
        assert [c.id for c in few[0].children] == [c.id for c in base[0].children]
        assert all(r.children or r.id % 5 == 0 for r in few)
        later = await q.all(a=False, id_1=0, param_1=3)
        assert [r.id for r in later] == [3, 6, 9]
        for r in later:
            assert r.profile is None or r.profile.parent_id == r.id
        expected, _ = await _orm(
            engine,
            stmt,
            {Parent.children: {Child.tagrows: {}}, Parent.profile: {}},
            {"a": False, "id_1": 0, "param_1": 3},
        )
        load = {Parent.children: {Child.tagrows: {}}, Parent.profile: {}}
        assert [_tree(r, Parent, load) for r in later] == [
            _tree(o, Parent, load) for o in expected
        ]

    _run(dsn, body)


def test_parameter_errors_are_prepared_queries_errors(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        q = prepare_graph(
            db,
            select(Parent).where(Parent.active == bindparam("a")),
            load={Parent.children: {}},
        )
        with pytest.raises(exc.InvalidRequestError, match="'a'"):
            await q.all()
        with pytest.raises(TypeError, match="nope"):
            await q.all(a=True, nope=1)
        assert not any(c._state.in_transaction for c in db._pool._all)
        assert await q.all(a=True)

    _run(dsn, body)


def test_first_one_and_one_or_none(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        by_id = prepare_graph(
            db,
            select(Parent).where(Parent.id == bindparam("id")),
            load={Parent.children: {}},
        )
        assert (await by_id.one(id=2)).id == 2
        assert (await by_id.first(id=2)).children
        assert await by_id.first(id=-1) is None
        assert await by_id.one_or_none(id=-1) is None
        assert (await by_id.one_or_none(id=3)).id == 3
        with pytest.raises(exc.NoResultFound):
            await by_id.one(id=-1)
        many = prepare_graph(
            db, select(Parent).order_by(Parent.id), load={Parent.children: {}}
        )
        assert (await many.first()).id == 1
        with pytest.raises(exc.MultipleResultsFound):
            await many.one()
        with pytest.raises(exc.MultipleResultsFound):
            await many.one_or_none()

    _run(dsn, body)


def test_prepare_graph_from_an_engine(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph
        from pgflowrs.session import close_fast

        q = prepare_graph(
            engine,
            select(Parent).order_by(Parent.id).limit(5),
            load={Parent.children: {}},
        )
        r = prepare_graph(
            engine.sync_engine,
            select(Parent).order_by(Parent.id).limit(5),
            load={Parent.children: {}},
        )
        a, b = await q.all(), await r.all()
        assert a == b and len(a) == 5
        await close_fast(engine)

    _run(dsn, body)


# -- one flight ----------------------------------------------------------------------


def test_the_whole_graph_is_one_pipeline(dsn, monkeypatch):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        spy = Spy(monkeypatch)
        stmt = (
            select(Parent)
            .where(Parent.active == bindparam("a"))
            .order_by(Parent.id)
            .limit(20)
        )
        q = prepare_graph(
            db,
            stmt,
            load={
                Parent.children: {Child.tagrows: {}},
                Parent.groups: {},
                Parent.profile: {},
            },
        )
        assert len(q.statements) == 5
        await q.all(a=True)  # the first run prepares the statements
        spy.reset()
        for _ in range(3):
            await q.all(a=True)
        assert len(spy.pipelines) == 3 and all(len(p) == 5 for p in spy.pipelines)
        assert spy.pipelines[0] == q.statements
        assert spy.singles == []  # nothing besides the flights: no BEGIN, no ROLLBACK
        assert not any(c._state.in_transaction for c in db._pool._all)
        # a two-level graph is one flight of three
        spy.reset()
        q2 = prepare_graph(db, stmt, load={Parent.children: {Child.tagrows: {}}})
        await q2.all(a=False)
        await q2.all(a=False)
        assert [len(p) for p in spy.pipelines] == [3, 3] and spy.singles == []

    _run(dsn, body)


def test_without_lazy_begin_the_transaction_opens_in_the_flight(dsn, monkeypatch):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        spy = Spy(monkeypatch)
        q = prepare_graph(
            db, select(Parent).order_by(Parent.id).limit(7), load={Parent.children: {}}
        )
        await q.all()
        spy.reset()
        got = await q.all()
        assert len(got) == 7 and len(spy.pipelines) == 1
        # the engine opened the block in the flight; only the closing ROLLBACK is
        # its own statement, as for a prepared query
        assert spy.singles == ["ROLLBACK"]
        assert not any(c._state.in_transaction for c in db._pool._all)

    _run(dsn, body, lazy=False)


# -- errors, cancellation, concurrency -------------------------------------------------


def test_a_failing_statement_is_reported_not_the_aborted_ones(dsn):
    import pgflowrs.dbapi
    from pgflowrs.asyncapi import PipelineAborted
    from pgflowrs.graph import prepare_graph

    async def body(engine, db):
        # the table of the 2nd statement does not exist: the 1st is skipped by the
        # server when it rejects the flight, the 3rd never runs
        q = prepare_graph(
            db,
            select(Parent).order_by(Parent.id).limit(3),
            load={Parent.ghosts: {}, Parent.children: {}},
        )
        with pytest.raises(exc.ProgrammingError) as caught:
            await q.all()
        assert isinstance(caught.value.orig, pgflowrs.dbapi.ProgrammingError)
        assert not isinstance(caught.value.orig, PipelineAborted)
        assert "gr_ghost" in str(caught.value)
        assert "gr_ghost" in caught.value.statement
        # a runtime error in the 2nd statement (division by zero in its columns):
        # the 1st returned rows that are discarded, the 3rd is aborted
        q = prepare_graph(
            db,
            select(Parent).order_by(Parent.id).limit(3),
            load={Parent.blasts: {}, Parent.children: {}},
        )
        with pytest.raises(exc.DataError) as caught:
            await q.all()
        assert not isinstance(caught.value.orig, PipelineAborted)
        assert "gr_blast" in caught.value.statement
        # the root fails: division by zero in its own filter
        q = prepare_graph(
            db,
            select(Parent).where(Parent.id / bindparam("d") > 0),
            load={Parent.children: {}},
        )
        with pytest.raises(exc.DataError) as caught:
            await q.all(d=0)
        assert caught.value.statement.startswith("SELECT gr_parent")
        # more failures than the pool holds: every one gave its connection back
        for _ in range(12):
            with pytest.raises(exc.DBAPIError):
                await q.all(d=0)
        assert not any(c._state.in_transaction for c in db._pool._all)
        ok = prepare_graph(
            db, select(Parent).order_by(Parent.id).limit(2), load={Parent.children: {}}
        )
        assert [r.id for r in await ok.all()] == [1, 2]
        assert len(db._pool._all) <= 3

    _run(dsn, body)


def test_errors_without_lazy_begin_roll_back_the_block(dsn):
    from pgflowrs.graph import prepare_graph

    async def body(engine, db):
        bad = prepare_graph(
            db,
            select(Parent).order_by(Parent.id).limit(3),
            load={Parent.ghosts: {}},
        )
        for _ in range(8):
            with pytest.raises(exc.ProgrammingError):
                await bad.all()
        assert not any(c._state.in_transaction for c in db._pool._all)
        ok = prepare_graph(
            db, select(Parent).order_by(Parent.id).limit(2), load={Parent.children: {}}
        )
        assert [r.id for r in await ok.all()] == [1, 2]

    _run(dsn, body, lazy=False)


@pytest.mark.parametrize("lazy", [True, False])
def test_a_cancelled_flight_leaves_the_pool_usable(dsn, lazy):
    from pgflowrs.graph import prepare_graph

    async def body(engine, db):
        slow = prepare_graph(
            db,
            select(Parent)
            .where(func.pg_sleep(bindparam("s")).is_not(None))
            .order_by(Parent.id)
            .limit(1),
            load={Parent.children: {}},
        )
        fast = prepare_graph(
            db,
            select(Parent).where(Parent.id == bindparam("id")),
            load={Parent.children: {Child.tagrows: {}}},
        )
        for _ in range(4):  # more than the pool holds
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(slow.all(s=0.2), 0.05)
        task = asyncio.ensure_future(slow.all(s=0.2))
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        results = await asyncio.wait_for(
            asyncio.gather(*[fast.one(id=i) for i in range(1, 12)]), 20
        )
        assert [r.id for r in results] == list(range(1, 12))
        assert not any(c._state.in_transaction for c in db._pool._all)
        assert len(db._pool._all) <= 3

    _run(dsn, body, lazy=lazy)


def test_a_lost_connection_is_dropped_and_the_pool_recovers(dsn):
    from pgflowrs.graph import prepare_graph
    from pgflowrs.prepared import prepare

    async def body(engine, db):
        q = prepare_graph(
            db, select(Parent).order_by(Parent.id).limit(3), load={Parent.children: {}}
        )
        pid = await prepare(db, select(func.pg_backend_pid())).scalar()
        assert len(await q.all()) == 3
        async with engine.connect() as conn:
            await conn.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
        await asyncio.sleep(0.2)
        failures = 0
        for _ in range(3):
            try:
                got = await q.all()
            except exc.DBAPIError as error:
                failures += 1
                assert "PipelineAborted" not in type(error.orig).__name__
            else:
                assert len(got) == 3
        assert failures <= 1
        assert len(await q.all()) == 3

    _run(dsn, body, pool=1)


def test_concurrent_callers_get_their_own_graphs(dsn, monkeypatch):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        by_parent = prepare_graph(
            db,
            select(Parent).where(Parent.id == bindparam("id")),
            load={Parent.children: {Child.tagrows: {}}, Parent.profile: {}},
        )
        by_node = prepare_graph(
            db,
            select(Node).where(Node.id <= bindparam("m")).order_by(Node.id),
            load={Node.children: {}},
        )
        spy = Spy(monkeypatch)
        ids = [(i % 40) + 1 for i in range(240)]
        results = await asyncio.gather(*[by_parent.one(id=i) for i in ids])
        assert [r.id for r in results] == ids
        mixed = await asyncio.gather(
            *[
                (by_parent.one(id=i % 12 + 1) if i % 2 else by_node.all(m=i % 9 + 1))
                for i in range(120)
            ]
        )
        for i, got in enumerate(mixed):
            if i % 2:
                assert got.id == i % 12 + 1
            else:
                assert [n.id for n in got] == list(range(1, i % 9 + 2))
                assert [c.id for c in got[0].children] == [2, 3]  # all of them
        assert len(spy.pipelines) == 240 + 120
        assert len(db._pool._all) <= 3
        assert not any(c._state.in_transaction for c in db._pool._all)

    _run(dsn, body)


# -- what is refused at prepare time ---------------------------------------------------


def test_prepare_time_refusals(dsn):
    from pgflowrs.graph import prepare_graph
    from pgflowrs.prepared import NotFast  # noqa: F401  (same family of errors)

    async def body(engine, db):
        children = {Parent.children: {}}
        refused = [
            (select(Parent).join(Child, Child.parent_id == Parent.id), "join"),
            (select(Parent).join(Parent.children), "join"),
            (select(Parent).distinct(), "distinct"),
            (select(Parent).group_by(Parent.id), "group_by"),
            (select(Parent).group_by(Parent.id).having(func.count() > 1), "group_by"),
            (select(Parent).order_by(Parent.id).offset(3).limit(2), "offset"),
            (select(Parent).with_for_update(), "lock"),
            (select(Parent).select_from(Parent), "select_from"),
            (select(Parent).options(joinedload(Parent.profile)), "options"),
            (select(Parent).limit(5), "order_by"),
            (select(Parent.id, Parent.name), "select(Entity)"),
            (select(Parent, Child), "select(Entity)"),
            (select(Parent).where(Parent.id.in_([1, 2, 3])), "expanding"),
        ]
        for statement, word in refused:
            with pytest.raises(exc.ArgumentError, match=re.escape(word)):
                prepare_graph(db, statement, load=children)
        with pytest.raises(exc.ArgumentError, match="select"):
            prepare_graph(db, "SELECT 1", load=children)
        with pytest.raises(exc.ArgumentError, match="primaryjoin"):
            prepare_graph(db, select(Parent), load={Parent.labelled: {}})
        with pytest.raises(exc.ArgumentError, match="dynamic"):
            prepare_graph(db, select(Parent), load={Parent.dynamic: {}})
        with pytest.raises(exc.ArgumentError, match="not a relationship of"):
            prepare_graph(db, select(Child), load={Parent.children: {}})
        with pytest.raises(exc.ArgumentError, match="relationship"):
            prepare_graph(db, select(Parent), load={Parent.name: {}})
        with pytest.raises(exc.ArgumentError, match="not loaded"):
            prepare_graph(db, select(Item), load={Item.owner: {}})
        # and the good shape next to them
        assert prepare_graph(db, select(Parent), load=children).statements
        assert prepare_graph(db, select(Parent), load=None).statements
        assert prepare_graph(db, select(Parent), load={}).statements

    _run(dsn, body)


def test_a_filter_by_a_related_row_instead_of_a_join(dsn):
    async def body(engine, db):
        stmt = (
            select(Parent)
            .where(Parent.profile.has(), Parent.children.any(Child.label.is_not(None)))
            .order_by(Parent.id)
            .limit(15)
        )
        got, q = await _same(
            engine, db, stmt, {Parent.children: {Child.tagrows: {}}}, Parent
        )
        assert got and len(q.statements) == 3
        # an aliased entity works too
        alias = aliased(Parent)
        stmt2 = select(alias).where(alias.id < 6).order_by(alias.id)
        from pgflowrs.graph import prepare_graph

        q2 = prepare_graph(db, stmt2, load={alias.children: {}})
        got2 = await q2.all()
        assert [r.id for r in got2] == [1, 2, 3, 4, 5]
        assert [c.id for c in got2[0].children] == [
            c.id
            for c in (
                await _orm(
                    engine, select(Parent).where(Parent.id == 1), {Parent.children: {}}
                )
            )[0][0].children
        ]

    _run(dsn, body)


def test_pydantic_style_attribute_access_and_nested_names(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        q = prepare_graph(
            db,
            select(Parent).order_by(Parent.id).limit(3),
            load={Parent.children: {Child.tagrows: {}}},
        )
        for record in await q.all():
            assert record.children is record[len(record) - 1]
            for child in record.children:
                assert child.parent_id == record.id
                assert all(t.child_id == child.id for t in child.tagrows)
        assert "<PreparedGraph 3 statements" in repr(q)

    _run(dsn, body)


def test_one_to_one_with_several_rows_keeps_the_first_and_warns(dsn):
    async def body(engine, db):
        from pgflowrs.graph import prepare_graph

        # Parent.unordered is a list; read it as a scalar through a one-to-one
        # relationship declared over a non-unique foreign key
        class Alt(DeclarativeBase):
            pass

        class P(Alt):
            __tablename__ = "gr_parent"
            id = mapped_column(Integer, primary_key=True)
            first_child = relationship(
                "C",
                uselist=False,
                primaryjoin="P.id == foreign(C.parent_id)",
                order_by="C.label",
                viewonly=True,
            )

        class C(Alt):
            __tablename__ = "gr_child"
            id = mapped_column(Uuid, primary_key=True)
            parent_id = mapped_column(Integer)
            label = mapped_column(String)

        q = prepare_graph(
            db, select(P).order_by(P.id).limit(6), load={P.first_child: {}}
        )
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            got = await q.all()
        assert any("uselist=False" in str(w.message) for w in caught)
        expected, _ = await _orm(
            engine, select(P).order_by(P.id).limit(6), {P.first_child: {}}
        )
        assert [r.first_child and r.first_child.label for r in got] == [
            o.first_child and o.first_child.label for o in expected
        ]

    _run(dsn, body)
