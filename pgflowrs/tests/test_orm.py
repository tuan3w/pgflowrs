"""pgflowrs.orm: the facade against SQLAlchemy and psycopg2 as the oracle.

Reads are compared with what a SQLAlchemy ``Session`` over psycopg2 returns for the
same question (rows, values and their types, ordering, nested relationships), writes
are verified by reading back through psycopg2, and the semantics the facade promises
(transactions, integrity errors, freshness, concurrency, cancellation) are exercised
on asyncio and on uvloop.
"""

import asyncio
import datetime
import decimal
import enum
import json
import random
import uuid

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from sqlalchemy import (
    ARRAY,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Integer,
    Numeric,
    String,
    Text,
    Time,
    Uuid,
    create_engine,
    func,
    insert,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import (
    DeclarativeBase,
    Session,
    mapped_column,
    relationship,
    selectinload,
)

from pgflowrs.orm import IntegrityError, Orm, OrmError

UTC = datetime.timezone.utc


class Kind(enum.Enum):
    alpha = "alpha"
    beta = "beta"
    gamma = "gamma"


class Base(DeclarativeBase):
    pass


class Wide(Base):
    __tablename__ = "orm_wide"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    code = mapped_column(String, nullable=False)
    qty = mapped_column(Integer)
    price = mapped_column(Numeric(12, 2))
    ratio = mapped_column(Float)
    flag = mapped_column(Boolean)
    kind = mapped_column(Enum(Kind, name="orm_kind"))
    ref = mapped_column(Uuid)
    doc = mapped_column(JSONB)
    tags = mapped_column(ARRAY(String))
    nums = mapped_column(ARRAY(Integer))
    kinds = mapped_column(ARRAY(Enum(Kind, name="orm_kind", create_type=False)))
    born = mapped_column(Date)
    at = mapped_column(DateTime(timezone=True))
    clock = mapped_column(Time)
    note = mapped_column(Text)
    big = mapped_column(BigInteger)
    token = mapped_column(Uuid, server_default=text("gen_random_uuid()"))
    created = mapped_column(DateTime(timezone=True), server_default=text("now()"))


class Parent(Base):
    __tablename__ = "orm_parent"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    active = mapped_column(Boolean)
    kind = mapped_column(Enum(Kind, name="orm_kind", create_type=False))
    children = relationship(
        "Child", back_populates="parent", order_by="Child.label, Child.id"
    )
    chips = relationship("Child", viewonly=True)
    profile = relationship("Profile", uselist=False, back_populates="parent")


class Child(Base):
    __tablename__ = "orm_child"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("orm_parent.id"))
    label = mapped_column(String)
    weight = mapped_column(Numeric(8, 3))
    parent = relationship("Parent", back_populates="children")
    notes = relationship("Note", back_populates="child")


class Note(Base):
    __tablename__ = "orm_note"
    id = mapped_column(Integer, primary_key=True)
    child_id = mapped_column(ForeignKey("orm_child.id"))
    body = mapped_column(String)
    child = relationship("Child", back_populates="notes")


class Profile(Base):
    __tablename__ = "orm_profile"
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("orm_parent.id"), unique=True)
    bio = mapped_column(String)
    parent = relationship("Parent", back_populates="profile")


class Shelf(Base):
    __tablename__ = "orm_shelf"
    a = mapped_column(Integer, primary_key=True)
    b = mapped_column(String, primary_key=True)
    qty = mapped_column(Integer)


class Owner(Base):
    __tablename__ = "orm_owner"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    name = mapped_column(String, nullable=False)
    accounts = relationship("Account", back_populates="owner")


class Account(Base):
    __tablename__ = "orm_account"
    __table_args__ = (CheckConstraint("balance >= 0", name="orm_account_balance"),)
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    email = mapped_column(String, nullable=False, unique=True)
    balance = mapped_column(Integer, nullable=False, server_default=text("0"))
    owner_id = mapped_column(ForeignKey("orm_owner.id"))
    label = mapped_column(String, server_default=text("'none'"))
    created = mapped_column(DateTime(timezone=True), server_default=text("now()"))
    owner = relationship("Owner", back_populates="accounts")


class Pair(Base):
    __tablename__ = "orm_pair"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    x = mapped_column(Integer)


# -- environment ----------------------------------------------------------------------


def _sync_url(dsn):
    return dsn.replace("postgresql://", "postgresql+psycopg2://", 1)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def _seed_rows():
    rnd = random.Random(20260101)
    wide = []
    for i in range(1, 241):
        wide.append(
            {
                "id": i,
                "code": f"c{rnd.randint(0, 40):02d}",
                "qty": None if i % 11 == 0 else rnd.randint(-5, 30),
                "price": None
                if i % 13 == 0
                else decimal.Decimal(rnd.randint(0, 99999)) / 100,
                "ratio": None
                if i % 17 == 0
                else rnd.choice([0.5, 1.25, 2.0, 3.5, 9.75, -1.5]),
                "flag": None if i % 7 == 0 else rnd.random() < 0.5,
                "kind": None if i % 9 == 0 else rnd.choice(list(Kind)),
                "ref": uuid.UUID(int=rnd.getrandbits(128), version=4),
                "doc": None
                if i % 5 == 0
                else {"i": i, "tags": ["x", "y"][: i % 3], "nested": {"k": None}},
                "tags": None
                if i % 6 == 0
                else [f"t{rnd.randint(0, 3)}" for _ in range(rnd.randint(0, 3))],
                "nums": [rnd.randint(0, 9) for _ in range(rnd.randint(0, 4))],
                "kinds": [rnd.choice(list(Kind)) for _ in range(rnd.randint(0, 2))],
                "born": datetime.date(2020, 1, 1)
                + datetime.timedelta(days=rnd.randint(0, 800)),
                "at": datetime.datetime(2024, 1, 1, tzinfo=UTC)
                + datetime.timedelta(seconds=rnd.randint(0, 10**7)),
                "clock": datetime.time(
                    rnd.randint(0, 23), rnd.randint(0, 59), rnd.randint(0, 59)
                ),
                "note": None if i % 4 == 0 else f"note {rnd.randint(0, 20)} é✓",
                "big": rnd.randint(-(2**40), 2**40),
            }
        )
    parents, children, notes, profiles = [], [], [], []
    cid = nid = 0
    for pid in range(1, 41):
        parents.append(
            {
                "id": pid,
                "name": f"p{pid % 6}",
                "active": pid % 3 != 0,
                "kind": None if pid % 8 == 0 else rnd.choice(list(Kind)),
            }
        )
        if pid % 5:
            profiles.append({"id": pid * 10, "parent_id": pid, "bio": f"bio{pid}"})
        for _ in range(0 if pid % 7 == 0 else rnd.randint(1, 6)):
            cid += 1
            children.append(
                {
                    "id": cid,
                    "parent_id": pid,
                    "label": rnd.choice(["a", "b", "c", None]),
                    "weight": decimal.Decimal(rnd.randint(0, 9999)) / 1000,
                }
            )
            for _ in range(rnd.randint(0, 3)):
                nid += 1
                notes.append({"id": nid, "child_id": cid, "body": f"n{nid}"})
    children.append(
        {"id": cid + 1, "parent_id": None, "label": "orphan", "weight": None}
    )
    shelves = [
        {"a": a, "b": b, "qty": a * 10 + len(b)}
        for a in range(1, 6)
        for b in ("x", "yy", "zzz")
    ]
    return wide, parents, children, notes, profiles, shelves


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(_sync_url(dsn), connect_args={"application_name": "oracle"})
    Base.metadata.drop_all(engine)
    with engine.begin() as conn:
        conn.execute(text("DROP TYPE IF EXISTS orm_kind CASCADE"))
    Base.metadata.create_all(engine)
    wide, parents, children, notes, profiles, shelves = _seed_rows()
    with engine.begin() as conn:
        conn.execute(insert(Wide), wide)
        conn.execute(insert(Parent), parents)
        conn.execute(insert(Child), children)
        conn.execute(insert(Note), notes)
        conn.execute(insert(Profile), profiles)
        conn.execute(insert(Shelf), shelves)
        conn.execute(
            text("SELECT setval(pg_get_serial_sequence('orm_wide', 'id'), 240)")
        )
    yield engine
    Base.metadata.drop_all(engine)
    with engine.begin() as conn:
        conn.execute(text("DROP TYPE IF EXISTS orm_kind CASCADE"))
    engine.dispose()


@pytest.fixture(scope="module")
def oracle(schema):
    with Session(schema) as session:
        yield session


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request, dsn, schema):
    """``run(scenario, pool_size=4)``: ``scenario(orm)`` on a fresh Orm in a fresh loop."""

    def go(scenario, pool_size=4):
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


@pytest.fixture()
def raw(dsn, schema):
    """A psycopg2 autocommit connection for read-back and for changing rows behind
    the Orm's back."""
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture()
def clean(raw):
    """Empty write tables."""
    cur = raw.cursor()
    cur.execute("TRUNCATE orm_account, orm_owner, orm_pair RESTART IDENTITY CASCADE")
    return raw


def rows_of(conn, sql, *args):
    cur = conn.cursor()
    cur.execute(sql, args or None)
    return cur.fetchall()


# -- reference: what SQLAlchemy returns -------------------------------------------------


def ref_dict(obj, model, load=None):
    """An ORM instance as the facade's ``_asdict``: columns, then loaded relationships."""
    out = {c.key: getattr(obj, c.key) for c in model.__table__.columns}
    for name, sub in (load or {}).items():
        prop = model.__mapper__.relationships[name]
        target = prop.mapper.class_
        value = getattr(obj, name)
        if prop.uselist:
            items = (
                sorted(
                    value,
                    key=lambda o: [
                        getattr(o, c.key) for c in target.__mapper__.primary_key
                    ],
                )
                if not prop.order_by
                else list(value)
            )
            out[name] = [ref_dict(o, target, sub) for o in items]
        else:
            out[name] = None if value is None else ref_dict(value, target, sub)
    return out


def load_options(model, load):
    options = []
    for name, sub in (load or {}).items():
        prop = model.__mapper__.relationships[name]
        option = selectinload(getattr(model, name))
        if sub:
            option = option.options(*load_options(prop.mapper.class_, sub))
        options.append(option)
    return options


OPS = {
    "eq": lambda col, v: col == v,
    "ne": lambda col, v: col != v,
    "gt": lambda col, v: col > v,
    "ge": lambda col, v: col >= v,
    "lt": lambda col, v: col < v,
    "le": lambda col, v: col <= v,
    "in": lambda col, v: col.in_(v),
}


def ref_where(model, where):
    terms = []
    for name, spec in (where or {}).items():
        col = getattr(model, name)
        if isinstance(spec, tuple):
            op, value = spec
            if op == "isnull":
                terms.append(col.is_(None) if value else col.is_not(None))
                continue
        else:
            op, value = "eq", spec
        terms.append(OPS[op](col, value))
    return terms


def ref_order(model, order_by):
    pk = [c.key for c in model.__mapper__.primary_key]
    names = list(order_by or [])
    terms = []
    for item in names:
        name = item.lstrip("-")
        col = getattr(model, name)
        terms.append(col.desc() if item.startswith("-") else col)
    covered = {item.lstrip("-") for item in names}
    terms += [getattr(model, k) for k in pk if k not in covered]
    return terms


def ref_find(
    oracle,
    model,
    where=None,
    order_by=None,
    limit=None,
    offset=None,
    columns=None,
    load=None,
):
    if columns:
        stmt = select(*[getattr(model, c) for c in columns])
    else:
        stmt = select(model)
    stmt = stmt.where(*ref_where(model, where)).order_by(*ref_order(model, order_by))
    if limit is not None:
        stmt = stmt.limit(limit)
    if offset is not None:
        stmt = stmt.offset(offset)
    if columns:
        return [dict(zip(columns, row)) for row in oracle.execute(stmt).all()]
    if load:
        stmt = stmt.options(*load_options(model, load))
    oracle.expire_all()
    return [ref_dict(obj, model, load) for obj in oracle.scalars(stmt).all()]


def assert_same(got, want):
    """Equal values AND equal types (``1 == 1.0`` and ``Decimal`` vs ``float`` differ)."""
    assert len(got) == len(want)
    for g, w in zip(got, want):
        assert g == w
        assert_types(g, w)


def assert_types(g, w):
    assert type(g) is type(w), (g, w)
    if isinstance(w, dict):
        for key in w:
            assert_types(g[key], w[key])
    elif isinstance(w, list):
        for gi, wi in zip(g, w):
            assert_types(gi, wi)


def asdicts(records):
    return [record._asdict() for record in records]


def ref_json_value(value):
    if isinstance(value, enum.Enum):
        return value.name
    if isinstance(value, (decimal.Decimal, uuid.UUID)):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: ref_json_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [ref_json_value(v) for v in value]
    return value


# -- reads --------------------------------------------------------------------------------


def test_get_and_types(run, oracle):

    async def scenario(orm):
        for i in (1, 17, 240):
            rec = await orm.get(Wide, i)
            want = ref_dict(oracle.get(Wide, i), Wide)
            assert rec._asdict() == want
            assert_types(rec._asdict(), want)
            assert (rec.id, rec.code) == (i, want["code"])
        assert await orm.get(Wide, 99999) is None
        assert (await orm.get(Shelf, (3, "yy")))._asdict() == {
            "a": 3,
            "b": "yy",
            "qty": 32,
        }
        assert await orm.get(Shelf, (3, "nope")) is None
        assert (await orm.get(Wide, (5,))).id == 5
        part = await orm.get(Wide, 5, columns=["code", "qty"])
        assert part._asdict() == {
            "code": Wide_row(oracle, 5)["code"],
            "qty": Wide_row(oracle, 5)["qty"],
        }
        with_children = await orm.get(Parent, 1, load={"children": {}})
        assert with_children._asdict() == ref_dict(
            oracle.get(Parent, 1), Parent, {"children": {}}
        )

    run(scenario)


def Wide_row(oracle, pk):
    return ref_dict(oracle.get(Wide, pk), Wide)


WHERES = [
    {},
    {"code": "c05"},
    {"qty": 7},
    {"qty": ("ne", 7)},
    {"qty": ("gt", 10)},
    {"qty": ("ge", 10)},
    {"qty": ("lt", 3)},
    {"qty": ("le", 3)},
    {"qty": ("in", [1, 2, 3, 99])},
    {"qty": ("in", [])},
    {"qty": ("in", (4, 5))},
    {"qty": ("isnull", True)},
    {"qty": ("isnull", False)},
    {"qty": None},
    {"qty": ("ne", None)},
    {"note": ("isnull", True), "flag": True},
    {"flag": False},
    {"kind": Kind.beta},
    {"kind": ("in", [Kind.alpha, Kind.gamma])},
    {"kind": ("ne", Kind.alpha)},
    {"price": ("gt", decimal.Decimal("500.00"))},
    {"price": ("in", [decimal.Decimal("1.00"), decimal.Decimal("2.50")])},
    {"ratio": ("ge", 1.25)},
    {"born": ("lt", datetime.date(2021, 1, 1))},
    {"at": ("ge", datetime.datetime(2024, 3, 1, tzinfo=UTC))},
    {"ref": uuid.UUID(int=5)},
    {"id": ("in", [3, 4, 5, 7000])},
    {"code": ("in", ["c01", "c02", "c03"]), "qty": ("gt", 0), "flag": True},
    {"big": ("lt", 0)},
    {"nums": [1, 2]},
    {"tags": ("isnull", True)},
]


@pytest.mark.parametrize("where", WHERES, ids=[str(i) for i in range(len(WHERES))])
def test_find_where_operators(run, oracle, where):
    async def scenario(orm):
        got = asdicts(await orm.find(Wide, where=where))
        assert_same(got, ref_find(oracle, Wide, where=where))
        assert await orm.count(Wide, where) == len(got)

    run(scenario)


ORDERS = [
    (["qty"], None, None),
    (["-qty", "code"], None, None),
    (["-code"], 20, None),
    (["kind", "-id"], 15, 10),
    (["price"], 7, 100),
    ([], 5, 3),
    (None, None, 230),
    (["-at"], 0, None),
    (["born", "-qty", "code"], 33, 4),
]


@pytest.mark.parametrize("order_by,limit,offset", ORDERS)
def test_find_order_limit_offset(run, oracle, order_by, limit, offset):
    async def scenario(orm):
        got = asdicts(
            await orm.find(Wide, order_by=order_by, limit=limit, offset=offset)
        )
        assert_same(
            got, ref_find(oracle, Wide, order_by=order_by, limit=limit, offset=offset)
        )

    run(scenario)


def test_projection(run, oracle):
    async def scenario(orm):
        got = await orm.find(
            Wide,
            where={"qty": ("gt", 5)},
            order_by=["-id"],
            limit=10,
            columns=["id", "price", "kind", "doc"],
        )
        want = ref_find(
            oracle,
            Wide,
            {"qty": ("gt", 5)},
            ["-id"],
            10,
            columns=["id", "price", "kind", "doc"],
        )
        assert_same(asdicts(got), want)
        assert got[0]._fields == ("id", "price", "kind", "doc")
        assert not hasattr(got[0], "code")
        # a projection loads nothing
        got = await orm.find(Parent, columns=["id"], load={"children": {}}, limit=2)
        assert asdicts(got) == [{"id": 1}, {"id": 2}]

    run(scenario)


LOADS = [
    (Parent, {"children": {}}),
    (Parent, {"children": {"notes": {}}}),
    (Parent, {"children": {"notes": {"child": {"parent": {}}}}}),
    (Parent, {"profile": {}}),
    (Parent, {"children": {"notes": {}}, "profile": {"parent": {"children": {}}}}),
    (Child, {"parent": {}}),
    (Child, {"parent": {"profile": {}}, "notes": {}}),
    (Note, {"child": {"parent": {"profile": {}}}}),
    (Profile, {"parent": {"children": {"notes": {}}}}),
    (Parent, {"chips": {}}),
]


@pytest.mark.parametrize("model,load", LOADS, ids=[str(i) for i in range(len(LOADS))])
def test_load_matches_selectinload(run, oracle, model, load):
    async def scenario(orm):
        got = await orm.find(model, load=load)
        assert_same(asdicts(got), ref_find(oracle, model, load=load))
        got = await orm.find(
            model, where={"id": ("gt", 3)}, order_by=["-id"], limit=7, load=load
        )
        assert_same(
            asdicts(got),
            ref_find(oracle, model, {"id": ("gt", 3)}, ["-id"], 7, load=load),
        )
        got = await orm.find(model, order_by=["id"], limit=6, offset=4, load=load)
        assert_same(
            asdicts(got), ref_find(oracle, model, None, ["id"], 6, 4, load=load)
        )
        got = await orm.find(model, order_by=["id"], offset=5, load=load)
        assert_same(
            asdicts(got), ref_find(oracle, model, None, ["id"], None, 5, load=load)
        )

    run(scenario)


def test_load_attributes_and_missing_relatives(run, oracle):
    async def scenario(orm):
        parents = await orm.find(
            Parent, load={"children": {"parent": {}}, "profile": {}}, order_by=["id"]
        )
        by_id = {p.id: p for p in parents}
        assert by_id[5].profile is None and by_id[1].profile.bio == "bio1"
        assert by_id[7].children == []
        assert all(c.parent.id == p.id for p in parents for c in p.children)
        orphan = (
            await orm.find(Child, where={"label": "orphan"}, load={"parent": {}})
        )[0]
        assert orphan.parent is None
        # relationship order_by (label, id), then the primary key for ones without
        kids = by_id[1].children
        assert [(c.label, c.id) for c in kids] == sorted((c.label, c.id) for c in kids)
        # records stay valid
        parents2 = await orm.find(Parent, load={"children": {}})
        assert parents2 and parents[0].id == 1

    run(scenario)


def test_composite_key_where_and_order(run, oracle):
    async def scenario(orm):
        got = await orm.find(
            Shelf, where={"a": ("in", [2, 4]), "b": ("ne", "x")}, order_by=["-b"]
        )
        assert_same(
            asdicts(got),
            ref_find(oracle, Shelf, {"a": ("in", [2, 4]), "b": ("ne", "x")}, ["-b"]),
        )

    run(scenario)


def test_find_json(run, oracle):

    async def scenario(orm):
        raw = await orm.find_json(
            Wide, where={"qty": ("gt", 3)}, order_by=["-id"], limit=30
        )
        assert isinstance(raw, bytes)
        want = [
            {k: ref_json_value(v) for k, v in d.items()}
            for d in ref_find(oracle, Wide, {"qty": ("gt", 3)}, ["-id"], 30)
        ]
        got = json.loads(raw)
        assert got == want
        assert all(isinstance(d["price"], (str, type(None))) for d in got)
        assert await orm.find_json(Wide, where={"id": 99999}) == b"[]"
        # a graph
        load = {"children": {"notes": {}}, "profile": {}}
        raw = await orm.find_json(Parent, order_by=["id"], limit=12, load=load)
        want_dicts = ref_find(oracle, Parent, None, ["id"], 12, load=load)

        def conv(value):
            if isinstance(value, dict):
                return {k: conv(v) for k, v in value.items()}
            if isinstance(value, list):
                return [conv(v) for v in value]
            return ref_json_value(value)

        assert json.loads(raw) == conv(want_dicts)
        assert list(json.loads(raw)[0]) == [
            "id",
            "name",
            "active",
            "kind",
            "children",
            "profile",
        ]

    run(scenario)


def test_count(run, oracle, schema):
    async def scenario(orm):
        assert await orm.count(Wide) == 240
        assert await orm.count(Wide, {"qty": ("isnull", True)}) == sum(
            1 for i in range(1, 241) if i % 11 == 0
        )
        assert await orm.count(
            Parent, {"active": True, "kind": ("in", [Kind.alpha])}
        ) == len(
            ref_find(oracle, Parent, {"active": True, "kind": ("in", [Kind.alpha])})
        )
        assert await orm.count(Wide, {"id": 0}) == 0

    run(scenario)


def test_value_errors(run):
    async def scenario(orm):
        for call in (
            lambda: orm.find(Wide, where={"nope": 1}),
            lambda: orm.find(Wide, where={"qty": ("like", 1)}),
            lambda: orm.find(Wide, where={"qty": ("gt", 1, 2)}),
            lambda: orm.find(Wide, order_by=["nope"]),
            lambda: orm.find(Wide, order_by=["-nope"]),
            lambda: orm.find(Wide, columns=["nope"]),
            lambda: orm.find(Parent, load={"nope": {}}),
            lambda: orm.find(Parent, load={"children": {"nope": {}}}),
            lambda: orm.find_json(Parent, load={"id": {}}),
            lambda: orm.count(Wide, {"nope": 1}),
            lambda: orm.find(Wide, limit=-1),
            lambda: orm.find(Wide, limit="3"),
            lambda: orm.find(Wide, where={"qty": ("in", 5)}),
            lambda: orm.get(Shelf, 3),
            lambda: orm.insert(Account, {"nope": 1}),
            lambda: orm.insert_many(Account, [{"nope": 1}]),
            lambda: orm.update(Account, 1, {"nope": 1}),
            lambda: orm.update_where(Account, {"nope": 1}, {"label": "x"}),
            lambda: orm.update_where(Account, {}, {"nope": 1}),
        ):
            with pytest.raises(ValueError):
                await call()
        # nothing was poisoned
        assert (await orm.get(Wide, 1)).id == 1

    run(scenario)


def test_freshness(run, raw):
    async def scenario(orm):
        before = await orm.get(Wide, 3)
        found = await orm.find(Wide, where={"id": 3})
        assert found[0].qty == before.qty
        cur = raw.cursor()
        cur.execute("UPDATE orm_wide SET qty = 4242, note = 'changed' WHERE id = 3")
        assert (await orm.get(Wide, 3)).qty == 4242
        assert (await orm.find(Wide, where={"id": 3}))[0].note == "changed"
        assert (
            json.loads(await orm.find_json(Wide, where={"id": 3}))[0]["note"]
            == "changed"
        )
        assert await orm.count(Wide, {"qty": 4242}) == 1
        graph = await orm.find(Parent, where={"id": 1}, load={"children": {}})
        cur.execute(
            "UPDATE orm_child SET label = 'fresh' WHERE id = (SELECT min(id) FROM orm_child WHERE parent_id = 1)"
        )
        again = await orm.find(Parent, where={"id": 1}, load={"children": {}})
        assert "fresh" in [c.label for c in again[0].children]
        assert "fresh" not in [c.label for c in graph[0].children]
        cur.execute(
            "UPDATE orm_wide SET qty = %s, note = %s WHERE id = 3",
            (before.qty, before.note),
        )
        cur.execute(
            "UPDATE orm_child SET label = %s WHERE label = 'fresh'",
            (graph[0].children[0].label,),
        )
        cur.execute("SELECT 1")

    run(scenario)


def test_random_differential(run, oracle):
    rnd = random.Random(424242)
    wide_values = {
        name: sorted(
            {
                getattr(row, name)
                for row in oracle.scalars(select(Wide))
                if getattr(row, name) is not None
            },
            key=repr,
        )
        for name in (
            "code",
            "qty",
            "price",
            "ratio",
            "flag",
            "kind",
            "born",
            "at",
            "note",
            "big",
            "id",
        )
    }
    child_values = {
        "label": ["a", "b", "c", "orphan"],
        "parent_id": list(range(1, 41)),
        "id": list(range(1, 100)),
    }

    def random_where(model, values):
        where = {}
        for name in rnd.sample(sorted(values), rnd.randint(0, min(3, len(values)))):
            pool = values[name]
            choice = rnd.choice(
                ["eq", "ne", "gt", "ge", "lt", "le", "in", "isnull", "none"]
            )
            if name in ("flag", "kind") and choice in ("gt", "ge", "lt", "le"):
                choice = "eq"
            if choice == "eq":
                where[name] = rnd.choice(pool)
            elif choice == "none":
                where[name] = None
            elif choice == "isnull":
                where[name] = ("isnull", rnd.random() < 0.5)
            elif choice == "in":
                where[name] = (
                    "in",
                    rnd.sample(pool, min(len(pool), rnd.randint(0, 4))),
                )
            else:
                where[name] = (choice, rnd.choice(pool))
        return where

    def random_order(values):
        names = rnd.sample(sorted(values), rnd.randint(0, 2))
        return (
            [("-" if rnd.random() < 0.5 else "") + name for name in names]
            if rnd.random() < 0.8
            else None
        )

    async def scenario(orm):
        for _ in range(150):
            model, values = (
                (Wide, wide_values) if rnd.random() < 0.6 else (Child, child_values)
            )
            where = random_where(model, values)
            order = random_order(values)
            limit = rnd.choice([None, None, 0, 1, 5, 40])
            offset = rnd.choice([None, None, 0, 3, 50])
            columns = (
                rnd.sample(sorted(values), rnd.randint(1, 3))
                if rnd.random() < 0.25
                else None
            )
            load = None
            if model is Child and columns is None and rnd.random() < 0.6:
                load = rnd.choice(
                    [
                        {"parent": {}},
                        {"notes": {}},
                        {"parent": {"children": {}}, "notes": {}},
                    ]
                )
            kw = {"where": where, "order_by": order, "limit": limit, "offset": offset}
            got = await orm.find(model, columns=columns, load=load, **kw)
            want = ref_find(oracle, model, columns=columns, load=load, **kw)
            assert_same(asdicts(got), want)
            assert await orm.count(model, where) == len(ref_find(oracle, model, where))
            if columns is None:
                body = json.loads(await orm.find_json(model, load=load, **kw))
                assert body == ref_json_value(want)

    run(scenario)


# -- writes -------------------------------------------------------------------------------


def test_insert_returns_server_defaults(run, clean):
    async def scenario(orm):
        owner = await orm.insert(Owner, {"name": "ann"})
        assert owner.id == 1 and owner.name == "ann"
        acc = await orm.insert(Account, {"email": "a@x", "owner_id": owner.id})
        assert acc.balance == 0 and acc.label == "none"
        assert (
            acc.created.tzinfo is not None
            and abs((datetime.datetime.now(UTC) - acc.created).total_seconds()) < 60
        )
        full = await orm.insert(
            Account, {"email": "b@x", "balance": 5, "label": None, "owner_id": None}
        )
        assert (full.balance, full.label, full.owner_id) == (5, None, None)
        pair = await orm.insert(Pair, {})
        assert pair.x is None and pair.id == 1
        wide = await orm.insert(
            Wide,
            {
                "code": "new",
                "kind": Kind.gamma,
                "price": decimal.Decimal("1.10"),
                "doc": {"a": [1, {"b": None}]},
                "tags": ["p", "q"],
                "kinds": [Kind.alpha],
            },
        )
        assert isinstance(wide.token, uuid.UUID) and wide.created.tzinfo is not None
        assert (
            wide.kind is Kind.gamma
            and wide.kinds == [Kind.alpha]
            and wide.doc == {"a": [1, {"b": None}]}
        )
        return wide.id

    wide_id = run(scenario)
    assert rows_of(
        clean, "SELECT email, balance, label FROM orm_account ORDER BY id"
    ) == [("a@x", 0, "none"), ("b@x", 5, None)]
    assert rows_of(
        clean,
        "SELECT code, kind::text, price, tags FROM orm_wide WHERE id = %s",
        wide_id,
    ) == [("new", "gamma", decimal.Decimal("1.10"), ["p", "q"])]
    clean.cursor().execute("DELETE FROM orm_wide WHERE id = %s", (wide_id,))


def test_insert_many(run, clean):
    async def scenario(orm):
        assert await orm.insert_many(Account, []) == 0
        assert (
            await orm.insert_many(
                Account, [{"email": f"u{i}@x", "balance": i} for i in range(300)]
            )
            == 300
        )
        # rows of different shapes, in different key orders: one transaction
        n = await orm.insert_many(
            Account,
            [
                {"email": "m1"},
                {"email": "m2", "balance": 3},
                {"balance": 4, "email": "m3"},
                {"email": "m4", "label": "L"},
            ],
        )
        assert n == 4
        assert await orm.insert_many(Pair, [{}, {}, {}]) == 3
        assert await orm.insert_many(Pair, ({"x": i} for i in range(4))) == 4
        # a failing row fails the whole statement
        with pytest.raises(IntegrityError):
            await orm.insert_many(
                Account, [{"email": "ok1"}, {"email": "u1@x"}, {"email": "ok2"}]
            )
        with pytest.raises(IntegrityError):
            await orm.insert_many(
                Account,
                [{"email": "ok3"}, {"email": "ok4", "balance": -1}, {"label": "L"}],
            )
        assert await orm.count(Account) == 304

    run(scenario)
    assert rows_of(clean, "SELECT count(*), sum(balance) FROM orm_account") == [
        (304, sum(range(300)) + 7)
    ]
    assert rows_of(
        clean,
        "SELECT email, balance, label FROM orm_account WHERE email LIKE 'm%' ORDER BY email",
    ) == [
        ("m1", 0, "none"),
        ("m2", 3, "none"),
        ("m3", 4, "none"),
        ("m4", 0, "L"),
    ]
    assert rows_of(clean, "SELECT count(*) FROM orm_pair") == [(7,)]
    assert rows_of(
        clean, "SELECT count(*) FROM orm_account WHERE email LIKE 'ok%'"
    ) == [(0,)]


def test_update_delete(run, clean):
    async def scenario(orm):
        await orm.insert_many(
            Account, [{"email": f"e{i}", "balance": i} for i in range(10)]
        )
        a = await orm.update(Account, 3, {"balance": 100, "label": "changed"})
        assert (a.id, a.email, a.balance, a.label) == (3, "e2", 100, "changed")
        assert await orm.update(Account, 999, {"balance": 1}) is None
        same = await orm.update(Account, 4, {})
        assert same.id == 4 and same.balance == 3
        assert await orm.update(Account, 998, {}) is None
        assert (
            await orm.update_where(Account, {"balance": ("gt", 5)}, {"label": "big"})
            == 5
        )
        assert (
            await orm.update_where(Account, {"balance": ("lt", 0)}, {"label": "none?"})
            == 0
        )
        assert (
            await orm.update_where(
                Account,
                {"email": ("in", ["e0", "e1"])},
                {"balance": 50, "owner_id": None},
            )
            == 2
        )
        assert (
            await orm.update_where(Account, {"label": ("isnull", True)}, {"label": "z"})
            == 0
        )
        assert await orm.update_where(Account, {}, {"owner_id": None}) == 10
        assert await orm.update_where(Account, {"id": 1}, {}) == 1
        assert await orm.delete(Account, 5) is True
        assert await orm.delete(Account, 5) is False
        assert await orm.delete(Account, 12345) is False
        with pytest.raises(IntegrityError):
            await orm.update(Account, 2, {"email": "e3"})
        with pytest.raises(IntegrityError):
            await orm.update_where(Account, {"id": ("in", [1, 2])}, {"balance": -5})
        s = await orm.update(Shelf, (2, "x"), {"qty": -1})
        assert s.qty == -1
        assert await orm.delete(Shelf, (2, "x")) is True
        await orm.insert(Shelf, {"a": 2, "b": "x", "qty": 21})

    run(scenario)
    rows = rows_of(
        clean, "SELECT id, email, balance, label FROM orm_account ORDER BY id"
    )
    assert (3, "e2", 100, "big") in rows
    assert [r[0] for r in rows] == [1, 2, 3, 4, 6, 7, 8, 9, 10]
    assert {r[2] for r in rows if r[1] in ("e0", "e1")} == {50}
    assert [r[3] for r in rows if r[0] in (7, 8, 9, 10)] == ["big"] * 4
    assert rows_of(clean, "SELECT qty FROM orm_shelf WHERE a = 2 AND b = 'x'") == [
        (21,)
    ]


# -- transactions -------------------------------------------------------------------------


def test_transaction_commit_and_read_your_writes(run, clean):
    async def scenario(orm):
        async with orm.transaction() as tx:
            owner = await tx.insert(Owner, {"name": "tx"})
            await tx.insert_many(
                Account, [{"email": f"t{i}", "owner_id": owner.id} for i in range(5)]
            )
            assert await tx.count(Account) == 5
            assert await orm.count(Account) == 0  # other connections do not see it
            assert rows_of(clean, "SELECT count(*) FROM orm_account") == [(0,)]
            moved = await tx.update_where(
                Account, {"owner_id": owner.id}, {"balance": 9}
            )
            assert moved == 5
            first = await tx.find(Account, order_by=["id"], load={"owner": {}})
            assert [a.balance for a in first] == [9] * 5 and first[0].owner.name == "tx"
            assert (
                json.loads(await tx.find_json(Owner, load={"accounts": {}}))[0][
                    "accounts"
                ][4]["email"]
                == "t4"
            )
            assert (await tx.get(Owner, owner.id)).name == "tx"
            assert await tx.delete(Account, 5) is True
            assert (await tx.update(Account, 1, {"label": "L"})).label == "L"
        assert await orm.count(Account) == 4
        assert (await orm.get(Account, 1)).label == "L"

    run(scenario)
    assert rows_of(clean, "SELECT count(*) FROM orm_account") == [(4,)]


def test_transaction_rollback(run, clean):
    class Boom(Exception):
        pass

    async def scenario(orm):
        await orm.insert(Owner, {"name": "keep"})
        with pytest.raises(Boom):
            async with orm.transaction() as tx:
                await tx.insert(Owner, {"name": "gone"})
                await tx.insert_many(Account, [{"email": "r1"}, {"email": "r2"}])
                assert await tx.count(Account) == 2
                raise Boom
        assert await orm.count(Owner) == 1 and await orm.count(Account) == 0
        # the connection is back and clean
        async with orm.transaction() as tx:
            assert await tx.count(Owner) == 1
        # an exception that is a BaseException rolls back as well
        with pytest.raises(KeyboardInterrupt):
            async with orm.transaction() as tx:
                await tx.insert(Owner, {"name": "kb"})
                raise KeyboardInterrupt
        assert await orm.count(Owner) == 1

    run(scenario, pool_size=1)
    assert rows_of(clean, "SELECT name FROM orm_owner") == [("keep",)]


def test_transaction_integrity_error_aborts(run, clean):
    async def scenario(orm):
        await orm.insert(Account, {"email": "dup"})
        with pytest.raises(IntegrityError):
            async with orm.transaction() as tx:
                await tx.insert(Owner, {"name": "x"})
                await tx.insert(Account, {"email": "dup"})
        assert await orm.count(Owner) == 0
        # a caught error leaves the transaction aborted, as in PostgreSQL
        async with orm.transaction() as tx:
            await tx.insert(Owner, {"name": "y"})
            with pytest.raises(IntegrityError):
                await tx.insert(Account, {"email": "dup"})
            with pytest.raises(OrmError) as info:
                await tx.count(Owner)
            assert not isinstance(info.value, IntegrityError)
        assert await orm.count(Owner) == 0
        assert await orm.count(Account) == 1

    run(scenario, pool_size=1)


def test_transaction_misuse(run, clean):
    async def scenario(orm):
        tx = orm.transaction()
        with pytest.raises(OrmError):
            await tx.count(Owner)
        async with tx:
            pass
        with pytest.raises(OrmError):
            await tx.count(Owner)
        async with orm.transaction() as tx:
            with pytest.raises(OrmError):
                tx.transaction()
        assert await orm.count(Owner) == 0

    run(scenario)


def test_transactions_are_isolated_and_concurrent(run, clean):
    async def scenario(orm):
        async def work(i):
            async with orm.transaction() as tx:
                owner = await tx.insert(Owner, {"name": f"o{i}"})
                await asyncio.sleep(0)
                await tx.insert_many(
                    Account,
                    [{"email": f"w{i}-{j}", "owner_id": owner.id} for j in range(3)],
                )
                assert await tx.count(Account, {"owner_id": owner.id}) == 3
                if i % 4 == 0:
                    raise RuntimeError(i)
                return owner.id

        results = await asyncio.gather(
            *[work(i) for i in range(24)], return_exceptions=True
        )
        assert sum(isinstance(r, RuntimeError) for r in results) == 6
        assert await orm.count(Owner) == 18 and await orm.count(Account) == 54

    run(scenario, pool_size=3)


# -- integrity errors ----------------------------------------------------------------------


def test_integrity_errors(run, clean):
    async def scenario(orm):
        owner = await orm.insert(Owner, {"name": "o"})
        await orm.insert(Account, {"email": "u@x", "owner_id": owner.id})
        cases = [
            lambda: orm.insert(Account, {"email": "u@x"}),  # unique
            lambda: orm.insert(
                Account, {"email": "f@x", "owner_id": 9999}
            ),  # foreign key
            lambda: orm.insert(Account, {"balance": 1}),  # not null (no default)
            lambda: orm.insert(Account, {"email": "c@x", "balance": -1}),  # check
            lambda: orm.insert(Owner, {"name": None}),
            lambda: orm.update(Account, 1, {"email": None}),
            lambda: orm.update_where(Account, {}, {"owner_id": 4242}),
            lambda: orm.delete(Owner, owner.id),  # referenced
        ]
        for call in cases:
            with pytest.raises(IntegrityError) as info:
                await call()
            assert isinstance(info.value, OrmError)
            # the Orm stays usable: reads, writes, transactions
            assert await orm.count(Account) == 1
            await orm.insert(Pair, {"x": 1})
            async with orm.transaction() as tx:
                assert await tx.count(Owner) == 1
        assert await orm.count(Pair) == len(cases)

    run(scenario, pool_size=2)


def test_other_database_errors_are_orm_errors(run, clean):
    async def scenario(orm):
        with pytest.raises(OrmError) as info:
            await orm.insert(
                Account, {"email": "x", "balance": 2**40}
            )  # integer out of range
        assert not isinstance(info.value, IntegrityError)
        with pytest.raises(OrmError):
            await orm.get(Account, "not a number")
        assert await orm.count(Account) == 0

    run(scenario)


# -- concurrency, cancellation, connections --------------------------------------------------


def connections(raw):
    return rows_of(
        raw,
        "SELECT state, count(*) FROM pg_stat_activity WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() AND application_name <> 'oracle' GROUP BY state",
    )


def test_concurrent_mixed_operations(run, clean, raw):
    async def scenario(orm):
        await orm.insert_many(
            Account, [{"email": f"base{i}", "balance": i} for i in range(20)]
        )

        async def op(i):
            kind = i % 8
            if kind == 0:
                return (
                    "insert",
                    (await orm.insert(Account, {"email": f"n{i}", "balance": i})).id,
                )
            if kind == 1:
                return ("get", (await orm.get(Wide, i + 1)).id)
            if kind == 2:
                return (
                    "find",
                    len(
                        await orm.find(
                            Parent,
                            where={"id": ("le", i % 20 + 1)},
                            load={"children": {}},
                        )
                    ),
                )
            if kind == 3:
                return ("count", await orm.count(Wide, {"qty": ("gt", i % 10)}))
            if kind == 4:
                return (
                    "json",
                    len(json.loads(await orm.find_json(Wide, limit=i % 5 + 1))),
                )
            if kind == 5:
                return (
                    "update",
                    (await orm.update(Account, i % 20 + 1, {"label": f"l{i}"})).id,
                )
            if kind == 6:
                async with orm.transaction() as tx:
                    a = await tx.insert(Pair, {"x": i})
                    return ("tx", (await tx.get(Pair, a.id)).x)
            return ("many", await orm.insert_many(Pair, [{"x": i}, {"x": i + 1}]))

        results = await asyncio.gather(*[op(i) for i in range(128)])
        for i, (kind, value) in enumerate(results):
            if kind == "get":
                assert value == i + 1
            elif kind == "count":
                assert value == sum(
                    1
                    for r in range(1, 241)
                    if _wide_qty(r) is not None and _wide_qty(r) > i % 10
                )
            elif kind == "tx":
                assert value == i
            elif kind == "many":
                assert value == 2
            elif kind == "json":
                assert value == min(i % 5 + 1, 240)
            elif kind == "find":
                assert value == i % 20 + 1 if i % 20 + 1 <= 40 else True
        assert await orm.count(Account) == 20 + 16
        assert await orm.count(Pair) == 16 * 3
        states = dict(connections(raw))
        assert sum(states.values()) <= 4

    run(scenario, pool_size=4)


_QTY = None


def _wide_qty(pk):
    global _QTY
    if _QTY is None:
        _QTY = {row["id"]: row["qty"] for row in _seed_rows()[0]}
    return _QTY[pk]


def test_cancellation_leaves_everything_usable(run, oracle, clean, raw):
    async def scenario(orm):
        rnd = random.Random(99)

        async def op(i):
            kind = i % 7
            if kind == 0:
                return await orm.insert(Account, {"email": f"c{i}"})
            if kind == 1:
                return await orm.find(Wide, order_by=["-qty"], limit=200)
            if kind == 2:
                return await orm.find(Parent, load={"children": {"notes": {}}})
            if kind == 3:
                return await orm.insert_many(Pair, [{"x": i}] * 50)
            if kind == 4:
                async with orm.transaction() as tx:
                    await tx.insert(Pair, {"x": -i})
                    await tx.find(Wide, limit=50)
                    await asyncio.sleep(0.01)
                    await tx.insert(Pair, {"x": -i})
            if kind == 5:
                return await orm.find_json(Wide)
            return await orm.update_where(Pair, {"x": ("gt", 1000)}, {"x": 1001})

        for _ in range(6):
            tasks = [asyncio.ensure_future(op(i)) for i in range(35)]
            for task in tasks:
                await asyncio.sleep(rnd.random() * 0.003)
                if rnd.random() < 0.7:
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.sleep(0.1)
        # no connection is left in a transaction and the pool is within its size
        states = dict(connections(raw))
        assert not any("transaction" in str(state) for state in states), states
        assert sum(states.values()) <= 3 + 1
        # reads give the right answers afterwards
        assert_same(
            asdicts(await orm.find(Wide, where={"id": ("le", 5)})),
            ref_find(oracle, Wide, {"id": ("le", 5)}),
        )
        assert (await orm.get(Wide, 240)).id == 240
        assert len(json.loads(await orm.find_json(Wide))) == 240
        a = await orm.insert(Account, {"email": "after"})
        assert (await orm.get(Account, a.id)).email == "after"
        async with orm.transaction() as tx:
            await tx.insert(Pair, {"x": 7})
        # the rows that did get written are whole: transactions insert pairs or nothing
        pairs = await orm.find(Pair, where={"x": ("lt", 0)})
        counts = {}
        for pair in pairs:
            counts[pair.x] = counts.get(pair.x, 0) + 1
        assert all(count % 2 == 0 for count in counts.values()), counts

    run(scenario, pool_size=3)
    assert not any("transaction" in str(state) for state, _ in connections(clean))


def test_pool_size_bounds_connections(run, clean, raw):
    async def scenario(orm):
        await asyncio.gather(*[orm.get(Wide, i % 50 + 1) for i in range(200)])
        async with orm.transaction() as a, orm.transaction() as b:
            await a.count(Wide)
            await b.count(Wide)
            await asyncio.gather(*[orm.count(Wide) for _ in range(10)])
            assert sum(c for _, c in connections(raw)) <= 3

    run(scenario, pool_size=3)


def test_records_outlive_connection_reuse(run):
    async def scenario(orm):
        first = await orm.find(Wide, limit=5, order_by=["id"])
        snapshot = asdicts(first)
        for _ in range(20):
            await orm.find(Wide, limit=100, order_by=["-id"])
        assert asdicts(first) == snapshot
        assert first[0] == first[0] and isinstance(first[0], tuple)
        rec = first[0]
        assert rec.id == 1 and rec[0] == 1 and rec._fields[0] == "id"

    run(scenario, pool_size=1)


def test_engine_must_be_pgflowrs():
    engine = create_engine("sqlite://")
    with pytest.raises(sa.exc.ArgumentError):
        Orm(engine)


def test_unmapped_model_is_an_orm_error(run):
    class Plain:
        pass

    async def scenario(orm):
        with pytest.raises(OrmError):
            await orm.get(Plain, 1)

    run(scenario)


def test_aggregate_helper_sanity(oracle):
    assert oracle.scalar(select(func.count()).select_from(Wide)) == 240


def test_insert_many_beyond_the_parameter_limit(run, raw):
    template = {k: v for k, v in _seed_rows()[0][0].items() if k != "id"}
    rows = [
        {**template, "code": f"bulk{i}"} for i in range(4200)
    ]  # 17 columns: 71400 parameters

    async def scenario(orm):
        assert await orm.insert_many(Wide, rows) == 4200
        with pytest.raises(IntegrityError):
            await orm.insert_many(Account, [{"email": "dup"}] * 2)
        return await orm.count(
            Wide, {"code": ("in", [f"bulk{i}" for i in range(0, 4200, 7)])}
        )

    try:
        assert run(scenario) == 600
        assert rows_of(
            raw, "SELECT count(*) FROM orm_wide WHERE code LIKE 'bulk%'"
        ) == [(4200,)]
    finally:
        raw.cursor().execute("DELETE FROM orm_wide WHERE code LIKE 'bulk%'")
