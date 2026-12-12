"""pgflowrs.orm: the contract and the decisions that ``test_orm.py`` does not cover.

``test_orm.py`` compares the common paths with SQLAlchemy; this file goes after the
corners: composite keys of mixed types, models with odd names, every ``where``
operator on every column type, NULL ordering, validation of ``limit`` / ``offset`` /
``columns`` / ``order_by``, graphs (self references, two relationships to one target,
composite targets, depth, empty branches), every value type through the write path,
chunked ``insert_many`` and its atomicity, transaction semantics (reads-your-writes,
exceptions, misuse, interleaving, an idle backend after an empty block), the error
classes and their causes, the lifecycle of an ``Orm``, schema changes made by other
connections, freshness, big values, wide tables, quoted / schema-qualified /
long identifiers, and a seeded random differential against SQLAlchemy on shapes
``test_orm.py`` does not draw (composite keys, wide rows, deep graphs).

Tables and types are prefixed ``oct_``. Every scenario runs on asyncio and on uvloop.
"""

import asyncio
import datetime
import decimal
import enum
import json
import math
import random
import time
import uuid

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

from sqlalchemy import (
    ARRAY,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    LargeBinary,
    Numeric,
    SmallInteger,
    String,
    Table,
    Text,
    Time,
    Uuid,
    bindparam,
    create_engine,
    select,
    text,
    type_coerce,
)
from sqlalchemy.dialects.postgresql import JSON, JSONB, ExcludeConstraint
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import (
    DeclarativeBase,
    Session,
    mapped_column,
    relationship,
    selectinload,
)
from sqlalchemy.pool import NullPool

from pgflowrs import dbapi
from pgflowrs.orm import IntegrityError, Orm, OrmError

UTC = datetime.timezone.utc
D = decimal.Decimal


class Kind(enum.Enum):
    alpha = "alpha"
    beta = "beta"
    gamma = "gamma"


class Shade(enum.Enum):
    red = "dark red"
    blue = "light-blue"
    odd = 'it\'s "quoted"'


def _labels(enum_class):
    return [member.value for member in enum_class]


class Base(DeclarativeBase):
    pass


class Typed(Base):
    __tablename__ = "oct_typed"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    kind = mapped_column(Enum(Kind, name="oct_kind"))
    shade = mapped_column(Enum(Shade, name="oct_shade", values_callable=_labels))
    u = mapped_column(Uuid)
    n = mapped_column(Numeric(20, 6))
    tz = mapped_column(DateTime(timezone=True))
    ts = mapped_column(DateTime)
    d = mapped_column(Date)
    t = mapped_column(Time)
    b = mapped_column(Boolean)
    s = mapped_column(Text)
    j = mapped_column(JSONB)
    jj = mapped_column(JSON)
    ai = mapped_column(ARRAY(Integer))
    at = mapped_column(ARRAY(Text))
    ak = mapped_column(ARRAY(Enum(Kind, name="oct_kind", create_type=False)))
    raw = mapped_column(LargeBinary)
    f = mapped_column(Float)
    bi = mapped_column(BigInteger)
    si = mapped_column(SmallInteger)
    sd = mapped_column(Integer, server_default=text("7"), nullable=False)
    sdt = mapped_column(DateTime(timezone=True), server_default=text("now()"))


class Kv(Base):
    __tablename__ = "oct_kv"
    ns = mapped_column(Uuid, primary_key=True)
    key = mapped_column(String, primary_key=True)
    val = mapped_column(Integer)
    note = mapped_column(Text)


class Tri(Base):
    __tablename__ = "oct_tri"
    a = mapped_column(Integer, primary_key=True)
    day = mapped_column(Date, primary_key=True)
    tag = mapped_column(Text, primary_key=True)
    amount = mapped_column(Numeric(10, 2))
    meta = mapped_column(JSONB)


class Header(Base):
    __tablename__ = "oct_header"
    id = mapped_column(Integer, primary_key=True)
    title = mapped_column(String)
    lines = relationship("Line", back_populates="header", order_by="Line.title.desc()")
    ships = relationship("Ship", viewonly=True)


class Line(Base):
    __tablename__ = "oct_line"
    header_id = mapped_column(ForeignKey("oct_header.id"), primary_key=True)
    no = mapped_column(Integer, primary_key=True)
    title = mapped_column(String)
    header = relationship("Header", back_populates="lines")
    ships = relationship("Ship", back_populates="line")


class Ship(Base):
    __tablename__ = "oct_ship"
    __table_args__ = (
        ForeignKeyConstraint(
            ["line_header", "line_no"], ["oct_line.header_id", "oct_line.no"]
        ),
    )
    id = mapped_column(Integer, primary_key=True)
    line_header = mapped_column(Integer, ForeignKey("oct_header.id"))
    line_no = mapped_column(Integer)
    carrier = mapped_column(String)
    line = relationship("Line", back_populates="ships")


class Emp(Base):
    __tablename__ = "oct_emp"
    id = mapped_column(Integer, primary_key=True)
    manager_id = mapped_column(ForeignKey("oct_emp.id"))
    name = mapped_column(String)
    manager = relationship("Emp", remote_side=[id], back_populates="reports")
    reports = relationship("Emp", back_populates="manager", order_by="Emp.name")


class Person(Base):
    __tablename__ = "oct_person"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    authored = relationship(
        "Ticket", foreign_keys="Ticket.author_id", back_populates="author"
    )
    assigned = relationship(
        "Ticket", foreign_keys="Ticket.assignee_id", back_populates="assignee"
    )
    badge = relationship("Badge", uselist=False, back_populates="person")


class Ticket(Base):
    __tablename__ = "oct_ticket"
    id = mapped_column(Integer, primary_key=True)
    author_id = mapped_column(ForeignKey("oct_person.id"))
    assignee_id = mapped_column(ForeignKey("oct_person.id"))
    title = mapped_column(String)
    author = relationship("Person", foreign_keys=[author_id], back_populates="authored")
    assignee = relationship(
        "Person", foreign_keys=[assignee_id], back_populates="assigned"
    )


class Badge(Base):
    __tablename__ = "oct_badge"
    id = mapped_column(Integer, primary_key=True)
    person_id = mapped_column(ForeignKey("oct_person.id"), unique=True)
    code = mapped_column(String)
    person = relationship("Person", back_populates="badge")


class L1(Base):
    __tablename__ = "oct_l1"
    id = mapped_column(Integer, primary_key=True)
    v = mapped_column(Integer)
    l2s = relationship("L2", back_populates="l1")


class L2(Base):
    __tablename__ = "oct_l2"
    id = mapped_column(Integer, primary_key=True)
    l1_id = mapped_column(ForeignKey("oct_l1.id"))
    v = mapped_column(Integer)
    l1 = relationship("L1", back_populates="l2s")
    l3s = relationship("L3", back_populates="l2")


class L3(Base):
    __tablename__ = "oct_l3"
    id = mapped_column(Integer, primary_key=True)
    l2_id = mapped_column(ForeignKey("oct_l2.id"))
    v = mapped_column(Integer)
    l2 = relationship("L2", back_populates="l3s")
    l4s = relationship("L4", back_populates="l3")


class L4(Base):
    __tablename__ = "oct_l4"
    id = mapped_column(Integer, primary_key=True)
    l3_id = mapped_column(ForeignKey("oct_l3.id"))
    v = mapped_column(Integer)
    l3 = relationship("L3", back_populates="l4s")
    l5s = relationship("L5", back_populates="l4")


class L5(Base):
    __tablename__ = "oct_l5"
    id = mapped_column(Integer, primary_key=True)
    l4_id = mapped_column(ForeignKey("oct_l4.id"))
    v = mapped_column(Integer)
    l4 = relationship("L4", back_populates="l5s")


class Guard(Base):
    __tablename__ = "oct_guard"
    __table_args__ = (
        CheckConstraint("qty >= 0", name="oct_guard_qty"),
        ExcludeConstraint(("slot", "="), using="btree", name="oct_guard_slot"),
    )
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    code = mapped_column(String, nullable=False, unique=True)
    qty = mapped_column(Integer, nullable=False, server_default=text("0"))
    slot = mapped_column(Integer)
    boss_id = mapped_column(ForeignKey("oct_boss.id"))


class Boss(Base):
    __tablename__ = "oct_boss"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    name = mapped_column(String, nullable=False)


class Unit(Base):
    __tablename__ = "oct_unit"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    x = mapped_column(Integer)


Chunk = type(
    "Chunk",
    (Base,),
    {
        "__tablename__": "oct_chunk",
        "id": mapped_column(Integer, primary_key=True),
        **{f"c{i:02d}": mapped_column(Integer) for i in range(1, 13)},
    },
)


class Pyd(Base):
    __tablename__ = "oct_pyd"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    a = mapped_column(Integer, default=5)
    b = mapped_column(Integer, onupdate=9)
    c = mapped_column(Integer, nullable=False, default=1)


M2M_LINK = Table(
    "oct_m2m_link",
    Base.metadata,
    Column("a_id", ForeignKey("oct_m2m_a.id"), primary_key=True),
    Column("b_id", ForeignKey("oct_m2m_b.id"), primary_key=True),
)


class M2MA(Base):
    __tablename__ = "oct_m2m_a"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    bs = relationship(
        "M2MB", secondary=M2M_LINK, back_populates="as_", order_by="M2MB.name"
    )


class M2MB(Base):
    __tablename__ = "oct_m2m_b"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    as_ = relationship("M2MA", secondary=M2M_LINK, back_populates="bs")


class RA(Base):
    __tablename__ = "oct_ra"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(Text)
    score = mapped_column(Numeric(12, 3))
    ratio = mapped_column(Float)
    flag = mapped_column(Boolean)
    kind = mapped_column(Enum(Kind, name="oct_kind"))
    shade = mapped_column(Enum(Shade, name="oct_shade", values_callable=_labels))
    born = mapped_column(Date)
    at = mapped_column(DateTime(timezone=True))
    ref = mapped_column(Uuid)
    tags = mapped_column(ARRAY(Text))
    doc = mapped_column(JSONB)
    n1 = mapped_column(Integer)
    n2 = mapped_column(Integer)
    n3 = mapped_column(BigInteger)
    n4 = mapped_column(SmallInteger)
    n5 = mapped_column(Integer)
    n6 = mapped_column(Integer)
    bs = relationship("RB", back_populates="a", order_by="RB.label.desc(), RB.no")
    profile = relationship("RP", uselist=False, back_populates="a")


class RP(Base):
    __tablename__ = "oct_rp"
    id = mapped_column(Integer, primary_key=True)
    a_id = mapped_column(ForeignKey("oct_ra.id"), unique=True)
    bio = mapped_column(Text)
    a = relationship("RA", back_populates="profile")


class RB(Base):
    __tablename__ = "oct_rb"
    a_id = mapped_column(ForeignKey("oct_ra.id"), primary_key=True)
    no = mapped_column(Integer, primary_key=True)
    label = mapped_column(Text)
    qty = mapped_column(Integer)
    ref = mapped_column(Uuid)
    a = relationship("RA", back_populates="bs")
    cs = relationship("RC", back_populates="b", order_by="RC.id")


class RC(Base):
    __tablename__ = "oct_rc"
    __table_args__ = (
        ForeignKeyConstraint(["b_a_id", "b_no"], ["oct_rb.a_id", "oct_rb.no"]),
    )
    id = mapped_column(Integer, primary_key=True)
    b_a_id = mapped_column(Integer)
    b_no = mapped_column(Integer)
    txt = mapped_column(Text)
    amt = mapped_column(Numeric(10, 2))
    b = relationship("RB", back_populates="cs")
    ds = relationship("RD", back_populates="c")


class RD(Base):
    __tablename__ = "oct_rd"
    id = mapped_column(Integer, primary_key=True)
    c_id = mapped_column(ForeignKey("oct_rc.id"))
    w = mapped_column(Integer)
    d = mapped_column(Date)
    c = relationship("RC", back_populates="ds")


class Boom(Base):
    __tablename__ = "oct_boom"
    id = mapped_column(Integer, primary_key=True, autoincrement=True)
    v = mapped_column(Integer, server_default=text("(1 / (random() * 0)::int)"))
    w = mapped_column(Integer)


class Drift(Base):
    __tablename__ = "oct_drift"
    id = mapped_column(Integer, primary_key=True)
    qty = mapped_column(Integer)
    price = mapped_column(Numeric(10, 2))
    label = mapped_column(Text)
    kids = relationship("DriftKid", back_populates="parent", order_by="DriftKid.id")


class DriftKid(Base):
    __tablename__ = "oct_drift_kid"
    id = mapped_column(Integer, primary_key=True)
    drift_id = mapped_column(ForeignKey("oct_drift.id"))
    w = mapped_column(Integer)
    parent = relationship("Drift", back_populates="kids")


class Renamed(Base):
    __tablename__ = "oct_renamed"
    id = mapped_column(Integer, primary_key=True)
    title = mapped_column("name", String)


Keywords = type(
    "Keywords",
    (Base,),
    {
        "__tablename__": "Order",
        "id": mapped_column(Integer, primary_key=True),
        "order": mapped_column(Integer),
        "group": mapped_column(String),
        "user": mapped_column(String),
        "select": mapped_column(Integer),
        "MixedCase": mapped_column(Integer),
        "in": mapped_column(Integer),
    },
)

ODD_COLUMNS = [
    "my col",
    "_under",
    "1st",
    "naïve_ünï_日本",
    'qu"ote',
    "100%",
    "class",
]

Spaced = type(
    "Spaced",
    (Base,),
    {
        "__tablename__": "oct my table",
        "my id": mapped_column(Integer, primary_key=True),
        **{name: mapped_column(Integer) for name in ODD_COLUMNS},
    },
)


class Scoped(Base):
    __tablename__ = "oct_scoped"
    __table_args__ = ({"schema": "oct_s"},)
    id = mapped_column(Integer, primary_key=True)
    label = mapped_column(String)
    kids = relationship("ScopedKid", back_populates="parent")


class ScopedKid(Base):
    __tablename__ = "oct_scoped_kid"
    __table_args__ = ({"schema": "oct_s"},)
    id = mapped_column(Integer, primary_key=True)
    parent_id = mapped_column(ForeignKey("oct_s.oct_scoped.id"))
    label = mapped_column(String)
    parent = relationship("Scoped", back_populates="kids")


LONG_TABLE = "oct_" + "t" * 59
LONG_COLUMN = "c" * 63
LONG_KEY = "k" * 63


LongNamed = type(
    "LongNamed",
    (Base,),
    {
        "__tablename__": LONG_TABLE,
        LONG_KEY: mapped_column(Integer, primary_key=True),
        LONG_COLUMN: mapped_column(String),
    },
)

WIDTH = 150


def _wide_columns():
    columns = {"id": mapped_column(Integer, primary_key=True)}
    makers = [
        lambda: mapped_column(Integer),
        lambda: mapped_column(Text),
        lambda: mapped_column(Boolean),
        lambda: mapped_column(Numeric(12, 3)),
        lambda: mapped_column(Date),
        lambda: mapped_column(DateTime(timezone=True)),
        lambda: mapped_column(JSONB),
        lambda: mapped_column(ARRAY(Integer)),
    ]
    for i in range(1, WIDTH):
        columns[f"c{i:03d}"] = makers[i % len(makers)]()
    columns["__tablename__"] = "oct_wide"
    return columns


Wide = type("Wide", (Base,), _wide_columns())


class FlexBox(Base):
    __tablename__ = "oct_flexbox"
    id = mapped_column(Integer, primary_key=True)
    doc = mapped_column(JSONB)
    plain = mapped_column(JSON)


# -- environment -----------------------------------------------------------------------


def _sync_url(dsn):
    return dsn.replace("postgresql://", "postgresql+psycopg2://", 1)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def _drop_everything(engine):
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS oct_s CASCADE"))
    Base.metadata.drop_all(engine)
    with engine.begin() as conn:
        for name in ("oct_kind", "oct_shade"):
            conn.execute(text(f"DROP TYPE IF EXISTS {name} CASCADE"))


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(_sync_url(dsn), connect_args={"application_name": "oracle"})
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS oct_s"))
    _drop_everything(engine)
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA oct_s"))
    Base.metadata.create_all(engine)
    yield engine
    _drop_everything(engine)
    engine.dispose()


@pytest.fixture()
def raw(dsn, schema):
    """A psycopg2 autocommit connection: read-back and changes behind the Orm's back."""
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture()
def oracle(schema):
    with Session(schema) as session:
        yield session


CLEAN_TABLES = [
    "oct_typed",
    "oct_kv",
    "oct_tri",
    "oct_header",
    "oct_emp",
    "oct_person",
    "oct_l1",
    "oct_guard",
    "oct_boss",
    "oct_unit",
    "oct_flexbox",
    "oct_wide",
    "oct_chunk",
    "oct_pyd",
    "oct_ra",
    "oct_m2m_a",
    "oct_m2m_b",
    "oct_boom",
    "oct_s.oct_scoped",
    '"Order"',
    '"oct my table"',
    f'"{LONG_TABLE}"',
]


@pytest.fixture()
def clean(raw):
    raw.cursor().execute(
        "TRUNCATE " + ", ".join(CLEAN_TABLES) + " RESTART IDENTITY CASCADE"
    )
    return raw


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request, dsn, schema):
    """``run(scenario, pool_size=4)``: ``scenario(orm)`` on a fresh Orm in a fresh loop."""

    def go(scenario, pool_size=4, **engine_kwargs):
        async def main():
            if pool_size is not None:
                engine_kwargs["pool_size"] = pool_size
            engine = create_async_engine(_async_url(dsn), **engine_kwargs)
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

    go.loop_kind = request.param
    return go


@pytest.fixture(params=["asyncio", "uvloop"])
def loops(request):
    """``loops(coro_function)``: run a coroutine function in a fresh event loop; for
    tests that build their own engines and Orms."""

    def go(main):
        if request.param == "uvloop":
            uvloop = pytest.importorskip("uvloop")
            return uvloop.run(main())
        return asyncio.run(main())

    go.new_event_loop = lambda: (
        pytest.importorskip("uvloop").new_event_loop()
        if request.param == "uvloop"
        else asyncio.new_event_loop()
    )
    return go


def column_names(model):
    return [column.key for column in model.__table__.columns]


def rows_of(conn, sql, *args):
    cur = conn.cursor()
    cur.execute(sql, args or None)
    return cur.fetchall()


def asdicts(records):
    return [record._asdict() for record in records]


def backend_states(raw):
    return rows_of(
        raw,
        "SELECT state, count(*) FROM pg_stat_activity WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() AND application_name <> 'oracle' AND backend_type = 'client backend' GROUP BY state",
    )


# -- reference: what SQLAlchemy returns ------------------------------------------------------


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


def _operand(col, value):
    """A bound value of the column's own type (SQLAlchemy refuses ``col > False``
    and binds a Python scalar for a JSONB column as a plain integer)."""
    if isinstance(col.type, JSONB):
        return type_coerce(value, JSONB)
    return bindparam(None, value, type_=col.type, unique=True)


OPS = {
    "eq": lambda col, v: col == _operand(col, v),
    "ne": lambda col, v: col != _operand(col, v),
    "gt": lambda col, v: col > _operand(col, v),
    "ge": lambda col, v: col >= _operand(col, v),
    "lt": lambda col, v: col < _operand(col, v),
    "le": lambda col, v: col <= _operand(col, v),
    "in": lambda col, v: col.in_([_operand(col, item) for item in v]),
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
            if value is None and op == "ne":
                terms.append(col.is_not(None))
                continue
        else:
            op, value = "eq", spec
            if value is None:
                terms.append(col.is_(None))
                continue
        terms.append(OPS[op](col, value))
    return terms


def ref_order(model, order_by):
    pk = [c.key for c in model.__mapper__.primary_key]
    names = [order_by] if isinstance(order_by, str) else list(order_by or [])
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


def assert_types(g, w):
    assert type(g) is type(w), (g, w)
    if isinstance(w, dict):
        for key in w:
            assert_types(g[key], w[key])
    elif isinstance(w, list):
        for gi, wi in zip(g, w):
            assert_types(gi, wi)


def assert_same(got, want, context=""):
    """Equal values AND equal types (``1 == 1.0`` and ``Decimal`` vs ``float`` differ)."""
    assert len(got) == len(want), (context, len(got), len(want))
    for g, w in zip(got, want):
        assert g == w, context
        assert_types(g, w)


def json_value(value):
    """The JSON form the contract gives a Python value."""
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, bytes):
        return (
            value.hex()
        )  # the contract is silent on bytea: both render paths give hex
    if isinstance(value, (D, uuid.UUID)):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: json_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [json_value(v) for v in value]
    return value


def ref_json(dicts):
    return [json_value(d) for d in dicts]


async def find_json_twice(orm, model, **kw):
    """``find_json`` on a fresh plan renders from records, then the engine renders
    from the wire: both must give the same document."""
    first = await orm.find_json(model, **kw)
    second = await orm.find_json(model, **kw)
    assert isinstance(first, bytes) and isinstance(second, bytes)
    assert json.loads(first) == json.loads(second)
    return json.loads(second)


async def check_find(orm, oracle, model, context="", **kw):
    """``find`` and ``find_json`` of the facade against the oracle for one call."""
    columns = kw.get("columns")
    got = await orm.find(model, **kw)
    want = ref_find(oracle, model, **kw)
    assert_same(asdicts(got), want, context)
    if columns is None:
        kw_json = {k: v for k, v in kw.items() if k != "columns"}
        assert await find_json_twice(orm, model, **kw_json) == ref_json(want), context
    return got


# -- where operators on every column type ----------------------------------------------------

BASE_TZ = datetime.datetime(2024, 3, 1, 12, tzinfo=UTC)


def typed_rows():
    rows = []
    for i in range(1, 10):
        rows.append(
            {
                "id": i,
                "kind": [Kind.alpha, Kind.beta, Kind.gamma, None][i % 4],
                "shade": [Shade.red, Shade.blue, Shade.odd, None, Shade.red][i % 5],
                "u": None if i % 6 == 0 else uuid.UUID(int=i * 7919),
                "n": None if i % 4 == 0 else D(i) * D("1.25") - 3,
                "tz": None if i % 5 == 0 else BASE_TZ + datetime.timedelta(hours=i * 7),
                "ts": None
                if i % 3 == 0
                else datetime.datetime(2023, 12, 31, 23, 59, 59)
                + datetime.timedelta(days=i * 20),
                "d": None
                if i % 7 == 0
                else datetime.date(2024, 1, 1) + datetime.timedelta(days=i * 13),
                "t": None if i % 4 == 1 else datetime.time(i, i * 5 % 60, i),
                "b": [True, False, None][i % 3],
                "s": ["100%", "a_b", "axb", "a%", "%", "_", "\\", None, "é✓"][i - 1],
                "j": [
                    {"a": 1},
                    {"a": [1, None]},
                    [1, 2],
                    5,
                    "str",
                    None,
                    {"a": 1},
                    True,
                    {},
                ][i - 1],
                "ai": [[1, 2], [], None, [2, 1], [1, 2], [3], [0], None, [1]][i - 1],
                "at": [
                    ["a"],
                    ["a", None],
                    [],
                    None,
                    ["a", "b"],
                    ["b"],
                    None,
                    ["%"],
                    ["_"],
                ][i - 1],
                "raw": [
                    b"",
                    b"\x00",
                    b"\xff\x00",
                    None,
                    b"ab",
                    b"abc",
                    b"\x00\x00",
                    b"b",
                    None,
                ][i - 1],
                "f": [0.5, 1.5, None, -2.25, 1e10, 0.5, 3.0, None, 7.0][i - 1],
                "bi": [2**40, -(2**40), None, 0, 5, 2**62, -7, None, 5][i - 1],
                "si": [1, -1, None, 32767, -32768, 0, 5, None, 1][i - 1],
                "sd": [7, 7, 8, 9, 7, 7, 10, 7, 9][i - 1],
            }
        )
    return rows


@pytest.fixture()
def typed_seed(schema, clean):
    with schema.begin() as conn:
        conn.execute(sa.insert(Typed), typed_rows())
        conn.execute(
            text("SELECT setval(pg_get_serial_sequence('oct_typed', 'id'), 9)")
        )
    return clean


COMPARABLE = [
    "kind",
    "shade",
    "u",
    "n",
    "tz",
    "ts",
    "d",
    "t",
    "b",
    "s",
    "j",
    "raw",
    "f",
    "bi",
    "si",
    "sd",
]
ARRAYS = ["ai", "at"]


def _values_of(column):
    seen = []
    for row in typed_rows():
        value = row[column]
        if value is not None and value not in seen:
            seen.append(value)
    return seen


@pytest.mark.parametrize("column", COMPARABLE + ARRAYS)
def test_where_every_operator_on_every_type(run, oracle, typed_seed, column):
    values = _values_of(column)
    specs = [None, ("ne", None), ("isnull", True), ("isnull", False)]
    for value in values[:4]:
        specs += [value, ("ne", value)]
        if column not in ARRAYS:
            specs += [("gt", value), ("ge", value), ("lt", value), ("le", value)]
    if column not in ARRAYS:
        specs += [
            ("in", values[:2]),
            ("in", values[1:3] + [values[0]]),
            ("in", values[:1]),
            ("in", []),
        ]
    if column in ARRAYS:
        specs += [[]]

    async def scenario(orm):
        for spec in specs:
            where = {column: spec}
            context = f"{column}: {spec!r}"
            got = await check_find(orm, oracle, Typed, context, where=where)
            assert await orm.count(Typed, where) == len(got), context
            assert await orm.count(Typed, {column: spec, "id": ("lt", 0)}) == 0

    run(scenario)


def test_where_timestamptz_compares_instants(run, typed_seed):
    plus530 = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
    instant = BASE_TZ + datetime.timedelta(hours=7)

    async def scenario(orm):
        same = await orm.find(Typed, where={"tz": instant.astimezone(plus530)})
        assert [r.id for r in same] == [1]
        assert same[0].tz == instant and same[0].tz.utcoffset() == datetime.timedelta(0)
        later = await orm.find(Typed, where={"tz": ("gt", instant.astimezone(plus530))})
        assert [r.id for r in later] == [2, 3, 4, 6, 7, 8, 9]
        naive = await orm.find(
            Typed, where={"ts": datetime.datetime(2024, 1, 20, 23, 59, 59)}
        )
        assert [r.id for r in naive] == [1]
        assert naive[0].ts.tzinfo is None

    run(scenario)


LIKE_VALUES = ["100%", "a_b", "axb", "a%", "%", "_", "\\"]


def test_like_metacharacters_are_plain_values(run, oracle, typed_seed):
    async def scenario(orm):
        for value in LIKE_VALUES:
            got = await orm.find(Typed, where={"s": value})
            assert len(got) == 1 and got[0].s == value, value
            assert await orm.count(Typed, {"s": ("in", [value])}) == 1
            assert {r.s for r in await orm.find(Typed, where={"s": ("ne", value)})} == (
                {"é✓"} | set(LIKE_VALUES) - {value}
            )
        assert await orm.count(Typed, {"s": "a"}) == 0
        assert await orm.count(Typed, {"s": ("in", ["a%", "_"])}) == 2
        got = await orm.update_where(Typed, {"s": "%"}, {"s": "100%"})
        assert got == 1
        assert await orm.count(Typed, {"s": "100%"}) == 2
        assert await orm.delete(Typed, 5) is True
        assert await orm.count(Typed) == 8

    run(scenario)


def test_where_dict_array_and_empty_values(run, oracle, typed_seed):
    async def scenario(orm):
        for where in (
            {"j": {"a": 1}},
            {"j": {}},
            {"j": [1, 2]},
            {"j": 5},
            {"j": "str"},
            {"j": True},
            {"j": ("in", [{"a": 1}, [1, 2], 5])},
            {"ai": [1, 2]},
            {"ai": []},
            {"ai": ("ne", [1, 2])},
            {"at": ["a", None]},
            {"at": []},
            {"raw": b""},
            {"raw": ("in", [b"\x00", b"ab"])},
            {"b": False},
            {"b": ("ne", True)},
            {"b": ("gt", False)},
            {"si": ("ge", 32767)},
            {"si": ("le", -32768)},
            {"kind": ("in", [Kind.alpha, Kind.beta, Kind.gamma])},
            {"shade": ("gt", Shade.red)},
            {"shade": Shade.odd},
            {"u": ("in", [uuid.UUID(int=7919), uuid.UUID(int=2 * 7919)])},
            {"n": D("-1.75")},
            {"n": ("ge", D("0"))},
            {"d": datetime.date(2024, 1, 14)},
            {"t": ("lt", datetime.time(5, 25, 5))},
            {"f": ("in", [0.5, 3.0, 99.0])},
            {"bi": 2**62},
            {"bi": ("lt", -(2**40))},
        ):
            await check_find(orm, oracle, Typed, repr(where), where=where)

    run(scenario)


def test_isnull_flag_truthiness(run, oracle, typed_seed):
    async def scenario(orm):
        nulls = {r["id"] for r in typed_rows() if r["s"] is None}
        for flag in (True, 1, "x", [0]):
            assert {
                r.id for r in await orm.find(Typed, where={"s": ("isnull", flag)})
            } == nulls
        for flag in (False, 0, "", [], None):
            assert {
                r.id for r in await orm.find(Typed, where={"s": ("isnull", flag)})
            } == {r["id"] for r in typed_rows() if r["s"] is not None}
        assert await orm.count(Typed, {"s": ("isnull", 1), "kind": None}) == len(
            [r for r in typed_rows() if r["s"] is None and r["kind"] is None]
        )

    run(scenario)


def test_in_accepts_any_collection(run, typed_seed):
    async def scenario(orm):
        want = [1, 2, 3]
        for values in ([1, 2, 3], (1, 2, 3), {1, 2, 3}, iter([1, 2, 3]), range(1, 4)):
            assert [
                r.id for r in await orm.find(Typed, where={"id": ("in", values)})
            ] == want
        assert await orm.count(Typed, {"id": ("in", [1, 1, 1, 2])}) == 2
        assert await orm.count(Typed, {"id": ("in", [None, 1])}) == 1
        assert await orm.count(Typed, {"s": ("in", [None])}) == 0
        big = list(range(-50000, 100000))
        assert len(await orm.find(Typed, where={"id": ("in", big)})) == 9
        assert await orm.update_where(Typed, {"id": ("in", big)}, {"sd": 1}) == 9

    run(scenario)


# -- ordering, limit, offset -------------------------------------------------------------


def test_null_ordering(run, oracle, typed_seed):
    async def scenario(orm):
        for column in ("n", "s", "kind", "tz", "b", "ai"):
            asc = await orm.find(Typed, order_by=[column])
            desc = await orm.find(Typed, order_by=[f"-{column}"])
            for got, direction in ((asc, "ASC"), (desc, "DESC")):
                values = [getattr(r, column) for r in got]
                nulls = [v is None for v in values]
                if direction == "ASC":
                    assert nulls == sorted(nulls), (column, "NULLS LAST", values)
                else:
                    assert nulls == sorted(nulls, reverse=True), (column, "NULLS FIRST")
            assert_same(
                asdicts(asc), ref_find(oracle, Typed, order_by=[column]), column
            )
            assert_same(
                asdicts(desc), ref_find(oracle, Typed, order_by=[f"-{column}"]), column
            )
            assert json_ids(
                await find_json_twice(orm, Typed, order_by=[f"-{column}"])
            ) == [r.id for r in desc]

    run(scenario)


def json_ids(documents):
    return [d["id"] for d in documents]


ORDER_CASES = [
    ["n", "-s", "id"],
    ["-kind", "-shade", "b"],
    ["sd", "-id"],
    ["-sd", "-bi", "si"],
    ["d", "-t", "ts", "-tz"],
    "n",
    "-n",
    ("-s",),
    ["id", "n"],
    ["-id"],
    [],
    None,
]


@pytest.mark.parametrize("order_by", ORDER_CASES, ids=[repr(o) for o in ORDER_CASES])
def test_order_by_shapes(run, oracle, typed_seed, order_by):
    async def scenario(orm):
        for limit, offset in ((None, None), (4, None), (None, 6), (3, 2), (0, 0)):
            await check_find(
                orm,
                oracle,
                Typed,
                f"{order_by} {limit} {offset}",
                order_by=order_by,
                limit=limit,
                offset=offset,
            )

    run(scenario)


def test_limit_and_offset_edges(run, oracle, typed_seed):
    async def scenario(orm):
        assert await orm.find(Typed, limit=0) == []
        assert await orm.find(Typed, limit=0, offset=3) == []
        assert await orm.find(Typed, limit=0, load=None, columns=["id"]) == []
        assert await orm.find_json(Typed, limit=0) == b"[]"
        assert await orm.find_json(Typed, limit=0) == b"[]"
        for offset in (9, 10, 10**6, 2**31 - 1):
            assert await orm.find(Typed, offset=offset) == []
            assert await orm.find_json(Typed, offset=offset, limit=3) == b"[]"
        assert [r.id for r in await orm.find(Typed, offset=8)] == [9]
        assert [r.id for r in await orm.find(Typed, limit=10**6)] == list(range(1, 10))
        assert [r.id for r in await orm.find(Typed, limit=2**31 - 1, offset=7)] == [
            8,
            9,
        ]
        assert [r.id for r in await orm.find(Typed, offset=0)] == list(range(1, 10))
        # pages are disjoint and complete
        seen = []
        for page in range(0, 9, 2):
            seen += [
                r.id
                for r in await orm.find(Typed, order_by=["-sd"], limit=2, offset=page)
            ]
        assert sorted(seen) == list(range(1, 10))
        assert len(set(seen)) == 9
        assert await orm.find(Header, limit=0, load={"lines": {}}) == []
        assert await orm.find(Header, offset=5, load={"lines": {}}) == []

    run(scenario)


@pytest.mark.parametrize(
    "bad",
    [-1, -(10**9), True, False, 1.0, "1", [1], 1e3],
    ids=repr,
)
def test_limit_and_offset_must_be_non_negative_ints(run, typed_seed, bad):
    async def scenario(orm):
        for call in (
            lambda: orm.find(Typed, limit=bad),
            lambda: orm.find(Typed, offset=bad),
            lambda: orm.find(Typed, limit=bad, offset=bad, load={}),
            lambda: orm.find(Typed, limit=bad, columns=["id"]),
            lambda: orm.find_json(Typed, limit=bad),
            lambda: orm.find_json(Typed, offset=bad),
            lambda: orm.find(Header, limit=bad, load={"lines": {}}),
        ):
            with pytest.raises(ValueError):
                await call()
        assert len(await orm.find(Typed)) == 9

    run(scenario)


def test_limit_none_and_zero_are_distinct(run, typed_seed):
    async def scenario(orm):
        assert len(await orm.find(Typed, limit=None, offset=None)) == 9
        assert len(await orm.find(Typed, limit=0)) == 0
        assert len(await orm.find(Typed, limit=1)) == 1
        assert len(await orm.find(Typed, limit=0)) == 0

    run(scenario)


def test_limit_and_offset_beyond_int32(run, oracle, typed_seed):
    """PostgreSQL's LIMIT / OFFSET are bigint and SQLAlchemy passes any such int."""

    async def scenario(orm):
        for limit, offset in ((2**31, None), (2**40, 7), (None, 2**33), (2**62, 2**62)):
            await check_find(
                orm, oracle, Typed, f"{limit} {offset}", limit=limit, offset=offset
            )

    run(scenario)


# -- composite primary keys --------------------------------------------------------------

NS1 = uuid.UUID(int=1)
NS2 = uuid.UUID(int=2)


def test_composite_key_uuid_text(run, oracle, clean):
    async def scenario(orm):
        a = await orm.insert(Kv, {"ns": NS1, "key": "a", "val": 1})
        assert (a.ns, a.key, a.val, a.note) == (NS1, "a", 1, None)
        assert (
            await orm.insert_many(
                Kv,
                [
                    {"ns": NS1, "key": "b", "val": 2},
                    {"ns": NS2, "key": "a", "val": 3, "note": "n"},
                    {"ns": NS2, "key": "b"},
                ],
            )
            == 3
        )
        for pk in ((NS1, "a"), [NS1, "a"]):
            got = await orm.get(Kv, pk)
            assert got == a and got._asdict() == a._asdict()
        assert await orm.get(Kv, (NS2, "b")) is not None
        assert await orm.get(Kv, (NS2, "zz")) is None
        assert await orm.get(Kv, (uuid.UUID(int=9), "a")) is None
        assert await orm.get(Kv, (NS1, "a"), columns=["val"]) == (1,)
        # find: default order is the key order
        assert [(r.ns, r.key) for r in await orm.find(Kv)] == [
            (NS1, "a"),
            (NS1, "b"),
            (NS2, "a"),
            (NS2, "b"),
        ]
        assert [(r.ns, r.key) for r in await orm.find(Kv, order_by=["-key"])] == [
            (NS1, "b"),
            (NS2, "b"),
            (NS1, "a"),
            (NS2, "a"),
        ]
        await check_find(
            orm, oracle, Kv, where={"val": ("isnull", True)}, order_by=["-ns"]
        )
        await check_find(orm, oracle, Kv, limit=3, offset=1)
        assert await orm.count(Kv, {"ns": NS2}) == 2
        # update by key, then change the key itself
        up = await orm.update(Kv, (NS1, "a"), {"val": 10, "note": "up"})
        assert (up.ns, up.key, up.val, up.note) == (NS1, "a", 10, "up")
        moved = await orm.update(Kv, [NS1, "a"], {"key": "moved"})
        assert (moved.ns, moved.key, moved.val) == (NS1, "moved", 10)
        assert await orm.get(Kv, (NS1, "a")) is None
        assert (await orm.get(Kv, (NS1, "moved"))).note == "up"
        assert await orm.update(Kv, (NS1, "a"), {"val": 1}) is None
        both = await orm.update(Kv, (NS1, "moved"), {"ns": NS2, "key": "c"})
        assert (both.ns, both.key) == (NS2, "c")
        assert await orm.update(Kv, (NS2, "c"), {}) == both
        assert await orm.update_where(Kv, {"ns": NS2}, {"val": 0}) == 3
        assert (
            await orm.update_where(Kv, {"key": ("in", ["a", "b"])}, {"note": "ab"}) == 3
        )
        # a collision on the key is an integrity error and leaves the row
        with pytest.raises(IntegrityError):
            await orm.update(Kv, (NS1, "b"), {"ns": NS2, "key": "c"})
        assert (await orm.get(Kv, (NS1, "b"))) is not None
        with pytest.raises(IntegrityError):
            await orm.insert(Kv, {"ns": NS2, "key": "c"})
        # delete
        assert await orm.delete(Kv, (NS2, "c")) is True
        assert await orm.delete(Kv, (NS2, "c")) is False
        assert await orm.delete(Kv, [NS1, "b"]) is True
        assert await orm.delete(Kv, (uuid.UUID(int=77), "x")) is False
        assert await orm.count(Kv) == 2

    run(scenario)


def test_composite_key_three_columns_mixed_types(run, oracle, clean):
    day = datetime.date(2024, 5, 17)
    rows = [
        {
            "a": a,
            "day": day + datetime.timedelta(days=d),
            "tag": tag,
            "amount": D(a * 100 + d) / 4,
        }
        for a in (1, 2)
        for d in (0, 1)
        for tag in ("x", "y", "")
    ]

    async def scenario(orm):
        assert await orm.insert_many(Tri, rows) == len(rows)
        first = await orm.insert(
            Tri, {"a": 3, "day": day, "tag": "n", "meta": {"k": [1]}}
        )
        assert first.meta == {"k": [1]} and first.amount is None
        for row in rows:
            pk = (row["a"], row["day"], row["tag"])
            got = await orm.get(Tri, pk)
            assert got.amount == row["amount"] and got.tag == row["tag"]
            assert (await orm.get(Tri, list(pk))) == got
        assert await orm.get(Tri, (1, day, "nope")) is None
        assert await orm.get(Tri, (9, day, "x")) is None
        await check_find(orm, oracle, Tri)
        await check_find(orm, oracle, Tri, order_by=["-tag", "day"], limit=5, offset=2)
        await check_find(
            orm,
            oracle,
            Tri,
            where={"day": ("ge", day + datetime.timedelta(days=1)), "tag": ("ne", "x")},
        )
        assert await orm.count(Tri, {"a": 1}) == 6
        # change one part of the key
        moved = await orm.update(Tri, (1, day, "x"), {"day": datetime.date(2030, 1, 1)})
        assert moved.day == datetime.date(2030, 1, 1) and moved.amount == D(100) / 4
        assert await orm.get(Tri, (1, day, "x")) is None
        assert await orm.update(Tri, (1, day, "x"), {"amount": D(1)}) is None
        assert (
            await orm.update_where(Tri, {"a": 2, "tag": ""}, {"amount": D("0.50")}) == 2
        )
        assert await orm.delete(Tri, (3, day, "n")) is True
        assert await orm.delete(Tri, (3, day, "n")) is False
        assert await orm.delete(Tri, (1, datetime.date(2030, 1, 1), "x")) is True
        assert await orm.count(Tri) == len(rows) - 1
        with pytest.raises(IntegrityError):
            await orm.insert(Tri, {"a": 1, "day": day, "tag": "y"})

    run(scenario)


def test_composite_key_wrong_shapes_are_value_errors(run, clean):
    async def scenario(orm):
        await orm.insert(Kv, {"ns": NS1, "key": "a", "val": 1})
        await orm.insert(Unit, {"x": 1})
        ones = (NS1,)
        for pk in (
            NS1,
            ones,
            (NS1, "a", "b"),
            (),
            [NS1],
            "ab",
            None,
            {"ns": NS1, "key": "a"},
        ):
            for call in (
                lambda pk=pk: orm.get(Kv, pk),
                lambda pk=pk: orm.get(Kv, pk, columns=["val"]),
                lambda pk=pk: orm.get(Kv, pk, load={}),
                lambda pk=pk: orm.update(Kv, pk, {"val": 2}),
                lambda pk=pk: orm.delete(Kv, pk),
            ):
                with pytest.raises(ValueError):
                    await call()
        for pk in ((1, 2), (), (1, 2, 3)):
            for call in (
                lambda pk=pk: orm.get(Unit, pk),
                lambda pk=pk: orm.update(Unit, pk, {"x": 2}),
                lambda pk=pk: orm.delete(Unit, pk),
            ):
                with pytest.raises(ValueError):
                    await call()
        assert (await orm.get(Kv, (NS1, "a"))).val == 1
        assert (await orm.get(Unit, (1,))).x == 1
        assert (await orm.get(Unit, 1)).x == 1
        assert (await orm.update(Unit, (1,), {"x": 5})).x == 5
        assert await orm.delete(Unit, (1,)) is True

    run(scenario)


def test_composite_key_in_transaction(run, clean):
    async def scenario(orm):
        async with orm.transaction() as tx:
            await tx.insert(Kv, {"ns": NS1, "key": "t", "val": 1})
            assert (await tx.get(Kv, (NS1, "t"))).val == 1
            assert (await tx.update(Kv, (NS1, "t"), {"key": "u"})).key == "u"
            assert await tx.get(Kv, (NS1, "t")) is None
            with pytest.raises(ValueError):
                await tx.get(Kv, NS1)
            assert await tx.delete(Kv, (NS1, "u")) is True
            await tx.insert(Kv, {"ns": NS2, "key": "keep"})
        assert [r.key for r in await orm.find(Kv)] == ["keep"]

    run(scenario)


# -- models whose names are unusual ----------------------------------------------------------


def test_attribute_name_differing_from_column_name_is_an_orm_error(run, clean):
    async def scenario(orm):
        for call in (
            lambda: orm.get(Renamed, 1),
            lambda: orm.find(Renamed),
            lambda: orm.find_json(Renamed),
            lambda: orm.count(Renamed),
            lambda: orm.insert(Renamed, {"id": 1}),
            lambda: orm.insert_many(Renamed, [{"id": 1}]),
            lambda: orm.update(Renamed, 1, {"title": "x"}),
            lambda: orm.update_where(Renamed, {}, {"title": "x"}),
            lambda: orm.delete(Renamed, 1),
        ):
            with pytest.raises(OrmError) as info:
                await call()
            assert "name" in str(info.value) and "title" in str(info.value)
            assert not isinstance(info.value, IntegrityError)
        async with orm.transaction() as tx:
            with pytest.raises(OrmError):
                await tx.find(Renamed)
        assert await orm.count(Unit) == 0
        assert (await orm.insert(Unit, {"x": 1})).x == 1

    run(scenario)


def test_keyword_and_mixed_case_columns(run, oracle, clean):
    rows = [
        {
            "id": i,
            "order": i % 3,
            "group": f"g{i % 2}",
            "user": None if i == 4 else f"u{i}",
            "select": -i,
            "MixedCase": i * 10,
            "in": i % 2,
        }
        for i in range(1, 7)
    ]

    async def scenario(orm):
        created = await orm.insert(Keywords, rows[0])
        assert (created.order, created.group, created.user) == (1, "g1", "u1")
        assert (created.select, created.MixedCase) == (-1, 10)
        assert created[6] == 1 and created._asdict()["in"] == 1
        assert await orm.insert_many(Keywords, rows[1:]) == 5
        wheres = [
            {"order": ("ge", 1), "group": "g0", "in": 0, "MixedCase": ("gt", 0)},
            {"user": ("isnull", True)},
            {"in": ("in", [0, 5])},
            {"select": ("lt", -3)},
            {"MixedCase": 30},
        ]
        for where in wheres:
            await check_find(
                orm,
                oracle,
                Keywords,
                repr(where),
                where=where,
                order_by=["-order", "user", "-in", "MixedCase", "-group", "select"],
                limit=3,
            )
        up = await orm.update(Keywords, 2, {"order": 99, "group": "z", "in": 7})
        assert (up.order, up.group, up[6]) == (99, "z", 7)
        assert (
            await orm.update_where(
                Keywords, {"group": "g1"}, {"user": "gone", "select": 0}
            )
            == 3
        )
        assert await orm.count(Keywords, {"user": "gone", "select": 0}) == 3
        doc = (await find_json_twice(orm, Keywords, order_by=["id"]))[0]
        assert list(doc) == [
            "id",
            "order",
            "group",
            "user",
            "select",
            "MixedCase",
            "in",
        ]
        assert await orm.delete(Keywords, 1) is True
        got = await orm.find(
            Keywords, columns=["in", "select", "order"], order_by=["id"]
        )
        assert got[0]._asdict() == {"in": 7, "select": -2, "order": 99}
        assert (await orm.find(Keywords, columns=["in"]))[0][0] in (0, 1, 7)
        async with orm.transaction() as tx:
            assert (await tx.insert(Keywords, {"id": 50, "order": 1})).order == 1
            assert await tx.delete(Keywords, 50)

    run(scenario)


def test_columns_that_are_not_identifiers(run, oracle, clean):
    values = {name: i * 11 for i, name in enumerate(ODD_COLUMNS)}
    cols = ["my id", *ODD_COLUMNS]

    async def scenario(orm):
        created = await orm.insert(Spaced, {"my id": 1, **values})
        assert created._asdict() == {"my id": 1, **values}
        assert tuple(created) == (1, *values.values())
        assert created[0] == 1 and created[1] == values["my col"]
        assert created.naïve_ünï_日本 == values["naïve_ünï_日本"]
        assert (
            await orm.insert_many(
                Spaced,
                [{"my id": 2, **{k: v + 1 for k, v in values.items()}}, {"my id": 3}],
            )
            == 2
        )
        got = await orm.get(Spaced, 2)
        assert got._asdict()['qu"ote'] == values['qu"ote'] + 1
        for where in (
            {"my col": 0},
            {"_under": ("gt", 5), "1st": ("le", 100)},
            {"naïve_ünï_日本": ("in", [values["naïve_ünï_日本"]])},
            {'qu"ote': ("isnull", True)},
            {"100%": ("ne", 0), "class": ("ge", 0)},
        ):
            await check_find(
                orm,
                oracle,
                Spaced,
                repr(where),
                where=where,
                order_by=["-100%", "_under", "my col"],
            )
        up = await orm.update(Spaced, 2, {"_under": 500, "100%": 7, "my col": None})
        assert up._asdict()["_under"] == 500 and up[1] is None
        assert (
            await orm.update_where(Spaced, {"class": ("isnull", True)}, {"class": 1})
            == 1
        )
        assert await orm.count(Spaced, {"class": 1}) == 1
        assert [
            tuple(r)
            for r in await orm.find(
                Spaced, columns=["100%", "my id"], order_by=["my id"]
            )
        ][:2] == [(5 * 11, 1), (7, 2)]
        assert (await orm.find(Spaced, columns=["class"], limit=1))[0]._asdict() == {
            "class": 6 * 11
        }
        document = (await find_json_twice(orm, Spaced, order_by=["my id"]))[0]
        assert list(document) == cols
        assert await orm.delete(Spaced, 3) is True

    run(scenario)


def test_schema_qualified_tables(run, oracle, clean):
    async def scenario(orm):
        a = await orm.insert(Scoped, {"id": 1, "label": "one"})
        assert (a.id, a.label) == (1, "one")
        assert (
            await orm.insert_many(Scoped, [{"id": 2, "label": "two"}, {"id": 3}]) == 2
        )
        assert (
            await orm.insert_many(
                ScopedKid,
                [
                    {"id": i, "parent_id": 1 + i % 3, "label": f"k{i}"}
                    for i in range(1, 8)
                ],
            )
            == 7
        )
        assert (await orm.get(Scoped, 2)).label == "two"
        assert await orm.count(Scoped, {"label": ("isnull", True)}) == 1
        load = {"kids": {"parent": {}}}
        await check_find(orm, oracle, Scoped, load=load)
        await check_find(
            orm,
            oracle,
            Scoped,
            where={"id": ("ge", 2)},
            order_by=["-id"],
            limit=1,
            offset=1,
            load=load,
        )
        await check_find(
            orm,
            oracle,
            ScopedKid,
            load={"parent": {"kids": {}}},
            order_by=["-label"],
            limit=4,
        )
        assert (await orm.update(Scoped, 3, {"label": "three"})).label == "three"
        assert await orm.update_where(ScopedKid, {"parent_id": 1}, {"label": "x"}) == 2
        assert await orm.delete(ScopedKid, 1) is True
        with pytest.raises(IntegrityError):
            await orm.delete(Scoped, 2)
        async with orm.transaction() as tx:
            await tx.insert(Scoped, {"id": 9})
            assert await tx.count(Scoped) == 4
            assert json.loads(
                await tx.find_json(Scoped, where={"id": 9}, load={"kids": {}})
            ) == [{"id": 9, "label": None, "kids": []}]
        assert await orm.count(Scoped) == 4

    run(scenario)


def test_sixty_three_character_identifiers(run, oracle, clean):
    assert len(LONG_TABLE) == len(LONG_COLUMN) == len(LONG_KEY) == 63

    async def scenario(orm):
        rec = await orm.insert(LongNamed, {LONG_KEY: 1, LONG_COLUMN: "v"})
        assert rec._asdict() == {LONG_KEY: 1, LONG_COLUMN: "v"}
        assert getattr(rec, LONG_COLUMN) == "v"
        assert (
            await orm.insert_many(
                LongNamed, [{LONG_KEY: i, LONG_COLUMN: f"w{i}"} for i in (2, 3)]
            )
            == 2
        )
        assert (await orm.get(LongNamed, 2)).__getattribute__(LONG_COLUMN) == "w2"
        await check_find(
            orm,
            oracle,
            LongNamed,
            where={LONG_COLUMN: ("ne", "v")},
            order_by=[f"-{LONG_COLUMN}"],
            limit=5,
        )
        assert (await orm.update(LongNamed, 3, {LONG_COLUMN: "z"}))[1] == "z"
        assert (
            await orm.update_where(LongNamed, {LONG_KEY: ("ge", 2)}, {LONG_COLUMN: "q"})
            == 2
        )
        assert await orm.count(LongNamed, {LONG_COLUMN: "q"}) == 2
        assert await orm.delete(LongNamed, 1) is True

    run(scenario)


def _wide_row(i, rnd):
    row = {"id": i}
    for k in range(1, WIDTH):
        kind = k % 8
        if rnd.random() < 0.15:
            row[f"c{k:03d}"] = None
        elif kind == 0:
            row[f"c{k:03d}"] = rnd.randint(-1000, 1000)
        elif kind == 1:
            row[f"c{k:03d}"] = f"t{rnd.randint(0, 99)}é"
        elif kind == 2:
            row[f"c{k:03d}"] = rnd.random() < 0.5
        elif kind == 3:
            row[f"c{k:03d}"] = D(rnd.randint(0, 10**6)) / 1000
        elif kind == 4:
            row[f"c{k:03d}"] = datetime.date(2020, 1, 1) + datetime.timedelta(
                days=rnd.randint(0, 999)
            )
        elif kind == 5:
            row[f"c{k:03d}"] = datetime.datetime(
                2024, 1, 1, tzinfo=UTC
            ) + datetime.timedelta(seconds=rnd.randint(0, 10**7))
        elif kind == 6:
            row[f"c{k:03d}"] = {"k": rnd.randint(0, 9), "l": [None, "x"]}
        else:
            row[f"c{k:03d}"] = [rnd.randint(0, 9) for _ in range(rnd.randint(0, 3))]
    return row


def test_wide_table_of_150_columns(run, oracle, clean):
    rnd = random.Random(150)
    rows = [_wide_row(i, rnd) for i in range(1, 41)]
    assert len(Wide.__table__.columns) == WIDTH

    async def scenario(orm):
        first = await orm.insert(Wide, rows[0])
        assert first._asdict() == {
            name: rows[0].get(name) for name in column_names(Wide)
        }
        assert len(first) == WIDTH
        assert await orm.insert_many(Wide, rows[1:]) == 39
        await check_find(orm, oracle, Wide)
        await check_find(
            orm,
            oracle,
            Wide,
            where={"c001": ("isnull", False), "c008": ("gt", -500)},
            order_by=["-c017", "c009"],
            limit=9,
            offset=2,
        )
        got = await orm.find(
            Wide, columns=["c149", "id", "c077"], order_by=["id"], limit=3
        )
        assert got[1]._asdict() == {
            "c149": rows[1].get("c149"),
            "id": 2,
            "c077": rows[1].get("c077"),
        }
        assert await orm.count(Wide, {"c002": ("ne", True)}) == len(
            ref_find(oracle, Wide, where={"c002": ("ne", True)})
        )
        changes = {f"c{k:03d}": rows[0].get(f"c{k:03d}") for k in range(1, WIDTH)}
        changes.update({f"c{k:03d}": None for k in range(1, WIDTH, 3)})
        up = await orm.update(Wide, 5, changes)
        want = {"id": 5, **changes}
        assert up._asdict() == {name: want.get(name) for name in column_names(Wide)}
        assert await orm.update_where(Wide, {"id": ("in", [1, 2, 3])}, changes) == 3
        assert (await orm.get(Wide, 3))._asdict() == {
            name: want.get(name) if name != "id" else 3 for name in column_names(Wide)
        }
        assert await orm.delete(Wide, 40) is True

    run(scenario)


# -- the columns projection ---------------------------------------------------------------

PROJECTIONS = [
    ["kind"],
    ["shade", "id"],
    ["u", "n", "tz"],
    ["ts", "d", "t", "b"],
    ["s", "j", "jj"],
    ["ai", "at", "ak"],
    ["raw", "f", "bi", "si"],
    ["sd", "sdt", "id", "kind"],
    ["id"],
    ["n", "n"],
    ("kind", "id"),
]


@pytest.mark.parametrize("columns", PROJECTIONS, ids=[repr(c) for c in PROJECTIONS])
def test_projection_of_every_type(run, oracle, typed_seed, columns):
    async def scenario(orm):
        with_pk = "id" in columns
        got = await orm.find(Typed, columns=columns, order_by=["-sd", "id"], limit=7)
        names = list(columns)
        assert all(
            r._fields == tuple(names) or len(set(names)) != len(names) for r in got
        )
        want = ref_find(oracle, Typed, order_by=["-sd", "id"], limit=7)
        assert len(got) == len(want)
        for record, row in zip(got, want):
            assert len(record) == len(columns)
            for index, name in enumerate(columns):
                assert record[index] == row[name]
                assert type(record[index]) is type(row[name])
        if len(set(names)) == len(names):
            for record, row in zip(got, want):
                assert record._asdict() == {name: row[name] for name in names}
                assert all(getattr(record, name) == row[name] for name in names)
                assert with_pk or not hasattr(record, "id")
            assert not any(
                hasattr(got[0], other)
                for other in column_names(Typed)
                if other not in names
            )
        one = await orm.get(Typed, 3, columns=columns)
        assert tuple(one) == tuple(
            ref_find(oracle, Typed, where={"id": 3})[0][name] for name in names
        )
        assert await orm.find(Typed, columns=columns, where={"id": 999}) == []
        assert await orm.get(Typed, 999, columns=columns) is None

    run(scenario)


def test_projection_validation_and_load(run, oracle, typed_seed, clean):
    async def scenario(orm):
        for columns in ("id", "kind", b"id"):
            with pytest.raises(ValueError):
                await orm.find(Typed, columns=columns)
            with pytest.raises(ValueError):
                await orm.get(Typed, 1, columns=columns)
        with pytest.raises(ValueError):
            await orm.find(Typed, columns=["id", "nope"])
        with pytest.raises(ValueError):
            await orm.find(Typed, columns=["id", 5])
        # a projection is not a load: ``load`` is ignored, even a bad one
        await orm.insert(Header, {"id": 1, "title": "h"})
        await orm.insert(Line, {"header_id": 1, "no": 1, "title": "l"})
        got = await orm.find(Header, columns=["title"], load={"lines": {}})
        assert [r._asdict() for r in got] == [{"title": "h"}]
        got = await orm.find(Header, columns=["id"], load={"nonsense": {}})
        assert [r._asdict() for r in got] == [{"id": 1}]
        got = await orm.get(Header, 1, columns=["id", "title"], load={"lines": {}})
        assert got._asdict() == {"id": 1, "title": "h"}
        # the where, order and key columns need not be projected
        got = await orm.find(
            Typed, columns=["s"], where={"id": ("ge", 7)}, order_by=["-id"]
        )
        assert [r.s for r in got] == [
            typed_rows()[8]["s"],
            typed_rows()[7]["s"],
            typed_rows()[6]["s"],
        ]

    run(scenario)


# -- load trees ------------------------------------------------------------------------------


@pytest.fixture()
def graph_seed(schema, clean):
    rnd = random.Random(77)
    ins = sa.insert
    with schema.begin() as conn:
        conn.execute(
            ins(Emp),
            [
                {"id": 1, "manager_id": None, "name": "ceo"},
                {"id": 2, "manager_id": 1, "name": "mia"},
                {"id": 3, "manager_id": 1, "name": "abe"},
                {"id": 4, "manager_id": 2, "name": "zed"},
                {"id": 5, "manager_id": 2, "name": "bob"},
                {"id": 6, "manager_id": 3, "name": "cyd"},
                {"id": 7, "manager_id": 4, "name": "dee"},
                {"id": 8, "manager_id": None, "name": "solo"},
            ],
        )
        conn.execute(ins(Person), [{"id": i, "name": f"p{i}"} for i in (1, 2, 3, 4)])
        conn.execute(
            ins(Ticket),
            [
                {"id": 1, "author_id": 1, "assignee_id": 2, "title": "t1"},
                {"id": 2, "author_id": 1, "assignee_id": 1, "title": "t2"},
                {"id": 3, "author_id": 2, "assignee_id": None, "title": "t3"},
                {"id": 4, "author_id": None, "assignee_id": 2, "title": "t4"},
                {"id": 5, "author_id": 3, "assignee_id": 3, "title": "t5"},
            ],
        )
        conn.execute(
            ins(Badge),
            [
                {"id": 10, "person_id": 1, "code": "b1"},
                {"id": 30, "person_id": 3, "code": "b3"},
            ],
        )
        conn.execute(ins(Header), [{"id": i, "title": f"h{i}"} for i in (1, 2, 3, 4)])
        conn.execute(
            ins(Line),
            [
                {"header_id": 1, "no": 1, "title": "b"},
                {"header_id": 1, "no": 2, "title": "a"},
                {"header_id": 1, "no": 3, "title": None},
                {"header_id": 1, "no": 4, "title": "c"},
                {"header_id": 2, "no": 1, "title": "z"},
                {"header_id": 2, "no": 2, "title": "y"},
                {"header_id": 4, "no": 1, "title": None},
            ],
        )
        conn.execute(
            ins(Ship),
            [
                {"id": 1, "line_header": 1, "line_no": 1, "carrier": "dhl"},
                {"id": 2, "line_header": 1, "line_no": 2, "carrier": "ups"},
                {"id": 3, "line_header": 2, "line_no": 1, "carrier": "tnt"},
                {"id": 4, "line_header": 4, "line_no": None, "carrier": "orphan"},
                {"id": 5, "line_header": 1, "line_no": 1, "carrier": "fedex"},
            ],
        )
        conn.execute(ins(L1), [{"id": i, "v": rnd.randint(0, 9)} for i in (1, 2, 3, 4)])
        conn.execute(
            ins(L2),
            [
                {"id": i, "l1_id": p, "v": i}
                for i, p in ((1, 1), (2, 1), (3, 2), (4, 4))
            ],
        )
        conn.execute(
            ins(L3),
            [{"id": i, "l2_id": p, "v": i} for i, p in ((1, 1), (2, 1), (3, 3))],
        )
        conn.execute(
            ins(L4), [{"id": i, "l3_id": p, "v": i} for i, p in ((1, 1), (2, 3))]
        )
        conn.execute(ins(L5), [{"id": i, "l4_id": 1, "v": i} for i in (1, 2)])
    return clean


def check_graph(oracle, model, load, **kw):
    """The facade call and the oracle's answer for one load tree."""

    async def go(orm):
        return await check_find(orm, oracle, model, repr(load), load=load, **kw)

    return go


SELF_LOADS = [
    {"manager": {}},
    {"reports": {}},
    {"manager": {"manager": {"manager": {}}}},
    {"reports": {"reports": {"reports": {"reports": {}}}}},
    {"manager": {"reports": {"manager": {}}}, "reports": {"manager": {"reports": {}}}},
]


@pytest.mark.parametrize(
    "load", SELF_LOADS, ids=[str(i) for i in range(len(SELF_LOADS))]
)
def test_load_self_referential(run, oracle, graph_seed, load):
    async def scenario(orm):
        await check_graph(oracle, Emp, load)(orm)
        await check_graph(
            oracle,
            Emp,
            load,
            where={"name": ("ne", "ceo")},
            order_by=["-name"],
            limit=4,
            offset=1,
        )(orm)
        await check_graph(oracle, Emp, load, where={"manager_id": ("isnull", True)})(
            orm
        )
        for pk in (1, 4, 7, 8, 99):
            got = await orm.get(Emp, pk, load=load)
            want = ref_find(oracle, Emp, where={"id": pk}, load=load)
            assert (got._asdict() if got else None) == (want[0] if want else None)

    run(scenario)


def test_self_referential_attributes(run, graph_seed):
    async def scenario(orm):
        emps = {
            e.id: e for e in await orm.find(Emp, load={"manager": {}, "reports": {}})
        }
        assert (
            emps[1].manager is None
            and emps[8].manager is None
            and emps[8].reports == []
        )
        assert [r.name for r in emps[1].reports] == [
            "abe",
            "mia",
        ]  # relationship order_by name
        assert [r.name for r in emps[2].reports] == ["bob", "zed"]
        assert emps[4].manager.id == 2 and emps[4].manager.name == "mia"
        assert emps[7].manager._asdict() == {"id": 4, "manager_id": 2, "name": "zed"}
        assert emps[7].reports == []
        record = emps[1]
        assert set(record._asdict()) == {
            "id",
            "manager_id",
            "name",
            "manager",
            "reports",
        }
        assert record._asdict()["reports"][0] == {
            "id": 3,
            "manager_id": 1,
            "name": "abe",
        }
        assert record._asdict()["manager"] is None
        deep = await orm.get(
            Emp, 7, load={"manager": {"manager": {"manager": {"manager": {}}}}}
        )
        chain = []
        node = deep
        while node is not None:
            chain.append(node.id)
            node = node.manager if "manager" in node._fields else None
        assert chain == [7, 4, 2, 1]
        assert deep._asdict()["manager"]["manager"]["manager"] == {
            "id": 1,
            "manager_id": None,
            "name": "ceo",
            "manager": None,
        }

    run(scenario)


TWO_PATH_LOADS = [
    (Person, {"authored": {}, "assigned": {}}),
    (
        Person,
        {
            "authored": {"assignee": {"badge": {}}},
            "assigned": {"author": {"assigned": {}}},
        },
    ),
    (Person, {"badge": {"person": {"authored": {}}}}),
    (Ticket, {"author": {}, "assignee": {}}),
    (
        Ticket,
        {
            "author": {"badge": {}, "assigned": {}},
            "assignee": {"authored": {}, "badge": {}},
        },
    ),
    (Badge, {"person": {"authored": {"assignee": {}}}}),
    (Header, {"lines": {}, "ships": {}}),
    (Header, {"ships": {"line": {"header": {}}}, "lines": {"ships": {}}}),
]


@pytest.mark.parametrize(
    "model,load", TWO_PATH_LOADS, ids=[str(i) for i in range(len(TWO_PATH_LOADS))]
)
def test_two_relationships_to_the_same_target(run, oracle, graph_seed, model, load):
    async def scenario(orm):
        await check_graph(oracle, model, load)(orm)
        await check_graph(
            oracle,
            model,
            load,
            order_by=["-id"] if model is not Header else ["title"],
            limit=3,
            offset=1,
        )(orm)

    run(scenario)


def test_two_paths_attach_independent_values(run, graph_seed):
    async def scenario(orm):
        people = {
            p.id: p
            for p in await orm.find(Person, load={"authored": {}, "assigned": {}})
        }
        assert [t.id for t in people[1].authored] == [1, 2]
        assert [t.id for t in people[1].assigned] == [2]
        assert [t.id for t in people[2].authored] == [3]
        assert [t.id for t in people[2].assigned] == [1, 4]
        assert (
            [t.id for t in people[3].authored]
            == [5]
            == [t.id for t in people[3].assigned]
        )
        assert people[4].authored == [] and people[4].assigned == []
        tickets = {
            t.id: t for t in await orm.find(Ticket, load={"author": {}, "assignee": {}})
        }
        assert tickets[1].author.id == 1 and tickets[1].assignee.id == 2
        assert tickets[2].author.id == 1 == tickets[2].assignee.id
        assert tickets[3].author.id == 2 and tickets[3].assignee is None
        assert tickets[4].author is None and tickets[4].assignee.id == 2
        headers = {
            h.id: h for h in await orm.find(Header, load={"lines": {}, "ships": {}})
        }
        assert [s.id for s in headers[1].ships] == [1, 2, 5]
        assert [s.id for s in headers[4].ships] == [4]
        assert headers[3].lines == [] and headers[3].ships == []

    run(scenario)


def test_many_to_one_with_null_foreign_key_and_one_to_one_without_row(
    run, oracle, graph_seed
):
    async def scenario(orm):
        got = {t.id: t for t in await orm.find(Ticket, load={"author": {"badge": {}}})}
        assert got[4].author is None
        assert got[3].author.badge is None  # one-to-one: no row
        assert got[1].author.badge.code == "b1"
        assert got[5].author.badge.id == 30
        ships = {s.id: s for s in await orm.find(Ship, load={"line": {"header": {}}})}
        assert ships[4].line is None  # composite foreign key with a NULL part
        assert ships[3].line.title == "z" and ships[3].line.header.title == "h2"
        assert (await orm.get(Ticket, 4, load={"author": {}})).author is None
        persons = {p.id: p for p in await orm.find(Person, load={"badge": {}})}
        assert persons[2].badge is None and persons[4].badge is None
        assert persons[1].badge.code == "b1"
        raw = await find_json_twice(
            orm, Ticket, load={"author": {"badge": {}}}, order_by=["id"]
        )
        assert raw[3]["author"] is None and raw[2]["author"]["badge"] is None
        assert raw[0]["author"]["badge"] == {"id": 10, "person_id": 1, "code": "b1"}
        await check_find(orm, oracle, Person, load={"badge": {}})

    run(scenario)


def test_relationship_ordered_by_another_column(run, oracle, graph_seed):
    async def scenario(orm):
        headers = {h.id: h for h in await orm.find(Header, load={"lines": {}})}
        # order_by Line.title DESC: NULLs first, then the key as the tie breaker
        assert [(l.no, l.title) for l in headers[1].lines] == [
            (3, None),
            (4, "c"),
            (1, "b"),
            (2, "a"),
        ]
        assert [(l.no, l.title) for l in headers[2].lines] == [(1, "z"), (2, "y")]
        assert headers[3].lines == []
        assert [l.no for l in headers[4].lines] == [1]
        await check_find(orm, oracle, Header, load={"lines": {}})
        # the parents' order_by does not reorder the children
        by_title = await orm.find(Header, order_by=["-title"], load={"lines": {}})
        assert [h.id for h in by_title] == [4, 3, 2, 1]
        assert [l.no for l in by_title[3].lines] == [3, 4, 1, 2]

    run(scenario)


def test_load_of_a_composite_key_target(run, oracle, graph_seed):
    loads = [
        (Header, {"lines": {"ships": {}}}),
        (Line, {"header": {"lines": {}}, "ships": {}}),
        (Line, {"ships": {"line": {"ships": {}}}}),
        (Ship, {"line": {"header": {"ships": {}}}}),
    ]

    async def scenario(orm):
        for model, load in loads:
            await check_find(orm, oracle, model, repr(load), load=load)
            await check_find(
                orm,
                oracle,
                model,
                repr(load),
                load=load,
                order_by=["-" + model.__mapper__.primary_key[-1].key],
                limit=3,
                offset=1,
            )
        line = await orm.get(Line, (1, 1), load={"ships": {}, "header": {}})
        assert [s.carrier for s in line.ships] == ["dhl", "fedex"]
        assert line.header.id == 1
        assert (await orm.get(Line, [2, 2], load={"ships": {}})).ships == []
        assert await orm.get(Line, (3, 1), load={"ships": {}}) is None

    run(scenario)


DEEP = {"l2s": {"l3s": {"l4s": {"l5s": {}}}}}
DEEP_UP = {"l4": {"l3": {"l2": {"l1": {}}}}}
ROUND_TRIP = {"l2s": {"l3s": {"l4s": {"l5s": {"l4": {"l3": {"l2": {"l1": {}}}}}}}}}


def test_load_four_levels_deep_and_back(run, oracle, graph_seed):
    async def scenario(orm):
        await check_graph(oracle, L1, DEEP)(orm)
        await check_graph(oracle, L5, DEEP_UP)(orm)
        await check_graph(oracle, L1, ROUND_TRIP)(orm)
        await check_graph(
            oracle, L1, ROUND_TRIP, where={"id": ("le", 2)}, order_by=["-id"], limit=1
        )(orm)
        await check_graph(
            oracle,
            L3,
            {"l2": {"l1": {"l2s": {"l3s": {}}}}, "l4s": {"l5s": {"l4": {}}}},
            offset=1,
        )(orm)
        deep = await orm.get(L1, 1, load=DEEP)
        assert deep.l2s[0].l3s[0].l4s[0].l5s[1].id == 2
        assert [l5.id for l5 in deep.l2s[0].l3s[0].l4s[0].l5s] == [1, 2]
        assert deep._asdict()["l2s"][0]["l3s"][0]["l4s"][0]["l5s"][0] == {
            "id": 1,
            "l4_id": 1,
            "v": 1,
        }

    run(scenario)


def test_load_with_an_empty_branch_at_every_level(run, graph_seed):
    async def scenario(orm):
        l1 = {r.id: r for r in await orm.find(L1, load=DEEP)}
        assert l1[3].l2s == []  # nothing at the first level
        assert l1[4].l2s[0].l3s == []  # nothing at the second
        l2 = {r.id: r for r in l1[1].l2s}
        assert l2[2].l3s == []
        assert l2[1].l3s[1].l4s == []  # third
        assert l2[1].l3s[0].l4s[0].l5s != []
        assert l1[2].l2s[0].l3s[0].l4s[0].l5s == []  # fourth: the leaf has no rows
        for load in (DEEP, ROUND_TRIP, {"l2s": {"l3s": {"l4s": {}}}}):
            documents = await find_json_twice(orm, L1, load=load, order_by=["id"])
            assert documents[2]["l2s"] == []
            assert documents[3]["l2s"][0]["l3s"] == []
        # a parent whose every level is empty
        assert [r.id for r in await orm.find(L1, where={"id": 3}, load=DEEP)] == [3]
        assert await find_json_twice(orm, L1, where={"id": 3}, load=DEEP) == [
            {"id": 3, "v": l1[3].v, "l2s": []}
        ]
        assert await orm.find(L1, where={"id": 0}, load=DEEP) == []
        assert await orm.find_json(L1, where={"id": 0}, load=DEEP) == b"[]"
        assert await orm.find_json(L1, where={"id": 0}, load=DEEP) == b"[]"

    run(scenario)


def test_load_records_stay_valid_and_nest(run, oracle, graph_seed):
    snapshot = {}

    async def scenario(orm):
        trees = await orm.find(L1, load=DEEP, order_by=["id"])
        snapshot["dicts"] = asdicts(trees)
        for _ in range(15):
            await orm.find(L1, load=ROUND_TRIP)
            await orm.find(Emp, limit=3, order_by=["-id"], load={"reports": {}})
            await asyncio.gather(
                *[orm.get(L5, 1 + i % 2, load=DEEP_UP) for i in range(6)]
            )
        assert asdicts(trees) == snapshot["dicts"]
        assert trees[0].l2s[0].l3s[0].l4s[0].l5s[0].id == 1
        return trees

    trees = run(scenario)
    # the Orm, its pool and the engine are closed: the records still read
    assert asdicts(trees) == snapshot["dicts"]
    assert trees[0]._asdict()["l2s"][1]["id"] == 2
    assert_same(snapshot["dicts"], ref_find(oracle, L1, order_by=["id"], load=DEEP))
    assert trees[2].l2s == [] and trees[0].l2s[0].v == 1


def test_load_inside_a_transaction_sees_its_writes(run, graph_seed):
    async def scenario(orm):
        async with orm.transaction() as tx:
            await tx.insert(L2, {"id": 50, "l1_id": 3, "v": 1})
            await tx.insert(L3, {"id": 50, "l2_id": 50, "v": 1})
            got = await tx.get(L1, 3, load={"l2s": {"l3s": {}}})
            assert [(a.id, [b.id for b in a.l3s]) for a in got.l2s] == [(50, [50])]
            assert (await orm.get(L1, 3, load={"l2s": {}})).l2s == []
            doc = await find_json_twice(
                tx, L1, where={"id": 3}, load={"l2s": {"l3s": {}}}
            )
            assert doc[0]["l2s"][0]["l3s"][0]["id"] == 50
            assert await tx.delete(L3, 50) is True
            assert (await tx.get(L1, 3, load={"l2s": {"l3s": {}}})).l2s[0].l3s == []
            raise_after = RuntimeError("rollback")
            with pytest.raises(RuntimeError):
                async with orm.transaction() as inner:
                    await inner.insert(L2, {"id": 60, "l1_id": 3})
                    raise raise_after
        assert [a.id for a in (await orm.get(L1, 3, load={"l2s": {}})).l2s] == [50]

    run(scenario, pool_size=3)


# -- writes: every type, defaults, batches --------------------------------------------------

PLUS530 = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

VALUE_CASES = {
    "kind": [Kind.gamma, None, Kind.alpha],
    "shade": [Shade.odd, Shade.blue, None, Shade.red],
    "u": [
        uuid.UUID(int=2**127 + 5),
        uuid.UUID("12345678-1234-5678-1234-567812345678"),
        None,
    ],
    "n": [
        D("12345678901234.123456"),
        D("-0.000001"),
        D(0),
        D("1E+3"),
        D("-99999999999999.999999"),
        None,
    ],
    "tz": [
        datetime.datetime(2024, 6, 30, 23, 59, 59, 999999, tzinfo=UTC),
        datetime.datetime(2024, 1, 1, 12, tzinfo=PLUS530),
        datetime.datetime(1, 1, 2, tzinfo=UTC),
        datetime.datetime(9999, 12, 30, tzinfo=UTC),
        None,
    ],
    "ts": [
        datetime.datetime(2024, 2, 29, 1, 2, 3),
        datetime.datetime(2024, 2, 29, 1, 2, 3, 456789),
        datetime.datetime(1, 1, 1),
        None,
    ],
    "d": [datetime.date.min, datetime.date.max, datetime.date(2024, 2, 29), None],
    "t": [
        datetime.time(0, 0),
        datetime.time(23, 59, 59, 999999),
        datetime.time(12, 30),
        None,
    ],
    "b": [True, False, None],
    "s": [
        "",
        "é✓ 日本 😀",
        "quote ' \" \\ %s %% :x $1",
        "line\nbreak\ttab\r",
        "x" * 1000,
        None,
    ],
    "j": [
        {},
        [],
        {"a": [1, {"b": None}], "é": "ü"},
        [1.5, "x", None, True],
        7,
        "str",
        True,
        0,
        "",
        None,
    ],
    "jj": [{"k": 1}, [], "s", 1.25, False, None],
    "ai": [
        [],
        [1],
        [None],
        [None, 1, None],
        [[1, 2], [3, 4]],
        [2**31 - 1, -(2**31)],
        None,
    ],
    "at": [[], ["a,b", '{"x"}', "NULL", "", '"q"', "\\", None, "é"], ["null"], None],
    "ak": [[], [Kind.alpha, None, Kind.gamma], [Kind.beta], None],
    "raw": [b"", b"\x00\xff" * 100, b"abc", None],
    "f": [0.0, 1e-300, 1.5e300, -3.25, 0.1, None],
    "bi": [2**63 - 1, -(2**63), 0, 1, None],
    "si": [32767, -32768, 0, None],
}


def _case_rows():
    longest = max(len(v) for v in VALUE_CASES.values())
    return [{c: v[i % len(v)] for c, v in VALUE_CASES.items()} for i in range(longest)]


def assert_record_equals_oracle(oracle, rec, context=""):
    oracle.expire_all()
    want = ref_dict(oracle.get(Typed, rec.id), Typed)
    assert_same([rec._asdict()], [want], context)


def test_insert_every_type(run, oracle, clean):
    cases = _case_rows()

    async def scenario(orm):
        ids = []
        for i, values in enumerate(cases):
            rec = await orm.insert(Typed, values)
            ids.append(rec.id)
            assert_record_equals_oracle(oracle, rec, f"case {i}: {values}")
            for name, value in values.items():
                assert getattr(rec, name) == value, (i, name)
            assert await orm.get(Typed, rec.id) == rec
        for first in range(0, len(cases), 3):
            batch = cases[first : first + 3]
            assert await orm.insert_many(Typed, batch) == len(batch)
        await check_find(orm, oracle, Typed, "all rows")
        await check_find(
            orm, oracle, Typed, "ordered", order_by=["-kind", "s"], limit=7, offset=2
        )
        got = await orm.find(Typed, order_by=["id"], where={"id": ("in", ids)})
        for rec, values in zip(got, cases):
            for name, value in values.items():
                assert getattr(rec, name) == value

    run(scenario)


def test_insert_non_finite_floats(run, clean):
    async def scenario(orm):
        for value in (float("inf"), float("-inf")):
            assert (await orm.insert(Typed, {"f": value})).f == value
        assert math.isnan((await orm.insert(Typed, {"f": float("nan")})).f)
        assert (
            await orm.insert_many(Typed, [{"f": float("inf")}, {"f": float("nan")}])
            == 2
        )
        assert math.copysign(1, (await orm.insert(Typed, {"f": -0.0})).f) == -1
        assert (await orm.insert(Typed, {"n": D("NaN")})).n.is_nan()
        stored = rows_of(
            clean, "SELECT f FROM oct_typed WHERE f IS NOT NULL ORDER BY id"
        )
        assert [row[0] for row in stored][:2] == [float("inf"), float("-inf")]
        assert await orm.count(Typed, {"f": float("inf")}) == 2
        got = await orm.update(Typed, 1, {"f": float("-inf")})
        assert got.f == float("-inf")

    run(scenario)


def test_values_through_the_write_path_match_what_the_database_stores(run, clean):
    async def scenario(orm):
        rec = await orm.insert(
            Typed,
            {
                "tz": datetime.datetime(2024, 1, 1, 12, tzinfo=PLUS530),
                "ts": datetime.datetime(2024, 1, 1, 12),
                "shade": Shade.odd,
                "kind": Kind.beta,
                "ak": [Kind.gamma, None],
                "n": D("1.5"),
                "j": {"é": [1]},
                "raw": b"\x00\x01",
                "t": datetime.time(1, 2, 3, 4),
            },
        )
        return rec.id

    pk = run(scenario)
    cur = clean.cursor()
    cur.execute(
        "SELECT tz AT TIME ZONE 'UTC', ts, shade::text, kind::text, ak::text, n::text, j::text, "
        "raw, t::text FROM oct_typed WHERE id = %s",
        (pk,),
    )
    (row,) = cur.fetchall()
    assert row[0] == datetime.datetime(2024, 1, 1, 6, 30)
    assert row[1] == datetime.datetime(2024, 1, 1, 12)
    assert row[2:7] == (
        'it\'s "quoted"',
        "beta",
        "{gamma,NULL}",
        "1.500000",
        '{"é": [1]}',
    )
    assert bytes(row[7]) == b"\x00\x01" and row[8] == "01:02:03.000004"


def test_naive_datetime_for_a_timestamptz_column_is_utc(run, clean):
    async def scenario(orm):
        rec = await orm.insert(Typed, {"tz": datetime.datetime(2024, 1, 1, 12)})
        assert rec.tz == datetime.datetime(2024, 1, 1, 12, tzinfo=UTC)

    run(scenario)


def test_server_defaults_and_explicit_none(run, oracle, clean):
    async def scenario(orm):
        omitted = await orm.insert(Typed, {"s": "x"})
        assert omitted.sd == 7 and omitted.sdt.tzinfo is not None
        assert abs((datetime.datetime.now(UTC) - omitted.sdt).total_seconds()) < 120
        explicit = await orm.insert(
            Typed, {"sd": 11, "sdt": None, "s": None, "kind": None}
        )
        assert (
            explicit.sd == 11 and explicit.sdt is None
        )  # None overrides a server default
        with pytest.raises(IntegrityError):
            await orm.insert(
                Typed, {"sd": None}
            )  # NOT NULL, explicit None is not "omitted"
        with pytest.raises(IntegrityError):
            await orm.insert_many(Typed, [{"s": "ok"}, {"sd": None}])
        assert await orm.count(Typed) == 2
        empty = await orm.insert(Typed, {})
        assert empty.sd == 7 and empty.s is None
        assert (
            await orm.insert_many(
                Typed, [{"s": "a"}, {"s": "b", "sd": 1}, {"sdt": None}]
            )
            == 3
        )
        rows = {r.s: r for r in await orm.find(Typed, where={"s": ("in", ["a", "b"])})}
        assert (rows["a"].sd, rows["b"].sd) == (7, 1) and rows["a"].sdt is not None
        assert [
            r.sdt
            for r in await orm.find(
                Typed, where={"s": ("isnull", True)}, order_by=["-id"]
            )
        ][:1] == [None]
        await check_find(orm, oracle, Typed)

    run(scenario)


def test_insert_default_values(run, clean):
    async def scenario(orm):
        a = await orm.insert(Unit, {})
        b = await orm.insert(Unit, {})
        assert (a.id, a.x, b.id, b.x) == (1, None, 2, None)
        assert await orm.insert_many(Unit, [{}, {}, {}]) == 3
        assert await orm.insert_many(Unit, [{}]) == 1
        assert await orm.insert_many(Unit, [{}, {"x": 5}, {}, {"x": 6}]) == 4
        assert await orm.count(Unit) == 2 + 3 + 1 + 4
        assert await orm.count(Unit, {"x": ("isnull", True)}) == 2 + 3 + 1 + 2
        async with orm.transaction() as tx:
            assert (await tx.insert(Unit, {})).id > 0
            assert await tx.insert_many(Unit, [{}, {}]) == 2
        assert await orm.count(Unit) == 13
        with pytest.raises(IntegrityError):
            await orm.insert(Boss, {})  # NOT NULL without a default
        with pytest.raises(IntegrityError):
            await orm.insert_many(Boss, [{}, {}])
        assert await orm.count(Boss) == 0

    run(scenario)


def test_python_side_defaults_are_not_applied(run, clean):
    async def scenario(orm):
        got = await orm.insert(Pyd, {"c": 2})
        assert (got.a, got.b, got.c) == (None, None, 2)
        with pytest.raises(IntegrityError):
            await orm.insert(Pyd, {"a": 1})  # c has a Python default only: NOT NULL
        assert await orm.insert_many(Pyd, [{"c": 3}, {"c": 4}]) == 2
        up = await orm.update(Pyd, got.id, {"a": 8})
        assert (up.a, up.b) == (8, None)  # onupdate is not applied
        assert await orm.update_where(Pyd, {"id": got.id}, {"a": 9}) == 1
        assert (await orm.get(Pyd, got.id)).b is None

    run(scenario)


def test_json_sql_null_and_json_null(run, schema, clean):
    """Actual behaviour, the same as SQLAlchemy Core with ``none_as_null=False``: a
    key that is omitted is SQL NULL, ``None`` is stored as the JSON value ``null``.
    Both read back as ``None``; ``None`` in a ``where`` is ``IS NULL`` (SQL NULL only)."""
    with schema.begin() as conn:
        conn.execute(sa.insert(FlexBox), {"id": 100, "doc": None, "plain": None})
        conn.execute(sa.insert(FlexBox), {"id": 101})
    reference = rows_of(
        clean, "SELECT id, doc::text, plain::text FROM oct_flexbox ORDER BY id"
    )

    async def scenario(orm):
        await orm.insert(FlexBox, {"id": 1})
        await orm.insert(FlexBox, {"id": 2, "doc": None, "plain": None})
        await orm.insert_many(
            FlexBox, [{"id": 3, "doc": None}, {"id": 4, "plain": None}, {"id": 5}]
        )
        got = {r.id: r for r in await orm.find(FlexBox)}
        assert all(r.doc is None and r.plain is None for r in got.values())
        assert (await orm.update(FlexBox, 1, {"doc": None})).doc is None
        assert await orm.update_where(FlexBox, {"id": 5}, {"plain": None}) == 1

    run(scenario)
    stored = {
        row[0]: row[1:]
        for row in rows_of(clean, "SELECT id, doc::text, plain::text FROM oct_flexbox")
    }
    assert stored[100] == (reference[0][1], reference[0][2]) == ("null", "null")
    assert stored[101] == (None, None)
    assert stored[1] == ("null", None)  # doc was set to None by the update
    assert stored[2] == ("null", "null")
    assert stored[3] == ("null", None) and stored[4] == (None, "null")
    assert stored[5] == (None, "null")


def test_insert_many_rows_with_different_key_sets(run, oracle, clean):
    rnd = random.Random(11)
    names = ["s", "kind", "n", "b", "sd", "d", "ai"]
    pool = {**VALUE_CASES, "sd": [11, 12, 13]}
    rows = []
    for i in range(120):
        keys = rnd.sample(names, rnd.randint(0, len(names)))
        row = {k: pool[k][i % len(pool[k])] for k in keys}
        row["si"] = i
        if rnd.random() < 0.5:
            row = dict(reversed(list(row.items())))
        rows.append(row)

    async def scenario(orm):
        assert await orm.insert_many(Typed, rows) == len(rows)
        assert await orm.insert_many(Typed, rows[:1]) == 1
        assert await orm.insert_many(Typed, [{"si": 1000}, {}, {"si": 1001}, {}]) == 4
        got = await orm.find(Typed, where={"si": ("lt", 120), "id": ("le", 120)})
        by_si = {r.si: r for r in got}
        assert len(by_si) == 120
        for row in rows:
            rec = by_si[row["si"]]
            for name in column_names(Typed):
                if name == "id":
                    continue
                if name in row:
                    assert getattr(rec, name) == row[name], (row, name)
                elif name == "sd":
                    assert rec.sd == 7  # server default for an omitted column
                elif name == "sdt":
                    assert rec.sdt is not None
                else:
                    assert getattr(rec, name) is None, (row, name)
        assert await orm.count(Typed) == 120 + 1 + 4

    run(scenario)


def test_insert_many_one_row_and_generators(run, clean):
    async def scenario(orm):
        assert await orm.insert_many(Kv, [{"ns": NS1, "key": "only", "val": 1}]) == 1
        assert (
            await orm.insert_many(Kv, ({"ns": NS2, "key": f"g{i}"} for i in range(3)))
            == 3
        )
        assert await orm.insert_many(Kv, iter([])) == 0
        assert await orm.insert_many(Kv, ()) == 0
        assert await orm.insert_many(Kv, []) == 0
        assert await orm.count(Kv) == 4

    run(scenario)


# -- chunking at the bind parameter limit ----------------------------------------------------


def _chunk_rows(count, columns):
    names = ["id", *[f"c{i:02d}" for i in range(1, columns)]]
    return [
        {name: (i if name == "id" else i * 7 + k) for k, name in enumerate(names)}
        for i in range(count)
    ]


@pytest.mark.parametrize(
    "count,columns",
    [
        (4615, 13),  # 59995 parameters: one statement
        (4616, 13),  # 60008: two statements
        (9230, 13),  # exactly two full chunks
        (9231, 13),  # three
        (5000, 12),  # exactly 60000 parameters
        (5001, 12),
        (60000, 1),  # one column: 60000 rows per statement
        (60001, 1),
    ],
)
def test_insert_many_chunk_boundaries(run, clean, count, columns):
    rows = (
        _chunk_rows(count, columns)
        if columns > 1
        else [{"id": i} for i in range(count)]
    )

    async def scenario(orm):
        assert await orm.insert_many(Chunk, rows) == count
        return await orm.count(Chunk)

    assert run(scenario, pool_size=2) == count
    cur = clean.cursor()
    cur.execute(
        "SELECT count(*), min(id), max(id), count(DISTINCT id), sum(c01) FROM oct_chunk"
    )
    n, lo, hi, distinct, total = cur.fetchone()
    assert (n, lo, hi, distinct) == (count, 0, count - 1, count)
    if columns > 1:
        assert total == sum(r["c01"] for r in rows)
    cur.execute(
        "SELECT id, c05, c11 FROM oct_chunk WHERE id IN (0, %s, %s)",
        (count // 2, count - 1),
    )
    expected = {r["id"]: r for r in rows if r["id"] in (0, count // 2, count - 1)}
    for pk, c05, c11 in cur.fetchall():
        assert c05 == expected[pk].get("c05") and c11 == expected[pk].get("c11")


@pytest.mark.parametrize("bad_at", [0, 4614, 4615, 5000, 9229, 9230])
def test_a_failing_chunk_leaves_nothing_behind(run, clean, bad_at):
    rows = _chunk_rows(9231, 13)
    rows[bad_at]["id"] = (
        3 if bad_at != 3 else 4
    )  # a duplicate of a row of the first chunk

    async def scenario(orm):
        with pytest.raises(IntegrityError):
            await orm.insert_many(Chunk, rows)
        assert await orm.count(Chunk) == 0
        assert await orm.insert_many(Chunk, _chunk_rows(10, 13)) == 10  # still usable

    run(scenario, pool_size=2)
    assert rows_of(clean, "SELECT count(*) FROM oct_chunk") == [(10,)]


def test_chunked_insert_many_inside_a_transaction(run, clean):
    rows = _chunk_rows(9231, 13)

    async def scenario(orm):
        async with orm.transaction() as tx:
            assert await tx.insert_many(Chunk, rows) == 9231
            assert await tx.count(Chunk) == 9231
            assert await orm.count(Chunk) == 0
        assert await orm.count(Chunk) == 9231
        bad = [dict(r, id=r["id"] + 20000) for r in rows]
        bad[7000]["id"] = 20001
        with pytest.raises(IntegrityError):
            async with orm.transaction() as tx:
                await tx.insert(Chunk, {"id": 99999})
                await tx.insert_many(Chunk, bad)
        assert await orm.count(Chunk) == 9231
        with pytest.raises(RuntimeError):
            async with orm.transaction() as tx:
                await tx.insert_many(Chunk, [dict(r, id=r["id"] + 50000) for r in rows])
                raise RuntimeError
        assert await orm.count(Chunk) == 9231

    run(scenario, pool_size=2)


def test_different_key_sets_roll_back_together(run, clean):
    async def scenario(orm):
        rows = [
            {"code": "a"},
            {"code": "b", "qty": 1},
            {"code": "c", "qty": -1},
            {"code": "d"},
        ]
        with pytest.raises(IntegrityError):
            await orm.insert_many(Guard, rows)
        assert await orm.count(Guard) == 0
        rows = [
            {"code": "a"},
            {"code": "b", "qty": 1},
            {"code": "e"},
            {"code": "a", "qty": 2},
        ]
        with pytest.raises(IntegrityError):
            await orm.insert_many(Guard, rows)
        assert await orm.count(Guard) == 0
        assert await orm.insert_many(Guard, rows[:3]) == 3

    run(scenario)


# -- update with every type ---------------------------------------------------------------------


def test_update_every_type(run, oracle, clean):
    async def scenario(orm):
        base = await orm.insert(Typed, {"s": "base"})
        other = await orm.insert(Typed, {"s": "other"})
        for column, values in VALUE_CASES.items():
            for value in values:
                rec = await orm.update(Typed, base.id, {column: value})
                assert getattr(rec, column) == value, (column, value)
                assert_record_equals_oracle(oracle, rec, f"{column}={value!r}")
                assert await orm.get(Typed, base.id) == rec
        assert (await orm.get(Typed, other.id)).s == "other"
        # several columns at once, all of them to None and back
        full = _case_rows()[1]
        rec = await orm.update(Typed, base.id, full)
        assert {k: getattr(rec, k) for k in full} == full
        nulled = {k: None for k in VALUE_CASES}
        rec = await orm.update(Typed, base.id, nulled)
        assert {k: getattr(rec, k) for k in nulled} == nulled
        assert await orm.update_where(Typed, {"id": base.id}, full) == 1
        assert await orm.update_where(Typed, {}, {"sd": 3}) == 2
        assert (await orm.get(Typed, other.id)).sd == 3
        with pytest.raises(IntegrityError):
            await orm.update(Typed, base.id, {"sd": None})

    run(scenario)


def test_update_changing_the_primary_key(run, clean):
    async def scenario(orm):
        await orm.insert_many(Unit, [{"x": i} for i in range(5)])
        moved = await orm.update(Unit, 2, {"id": 100, "x": 50})
        assert (moved.id, moved.x) == (100, 50)
        assert await orm.get(Unit, 2) is None
        assert (await orm.get(Unit, 100)).x == 50
        with pytest.raises(IntegrityError):
            await orm.update(Unit, 100, {"id": 1})
        assert await orm.update_where(Unit, {"id": 1}, {"id": 1000}) == 1
        with pytest.raises(IntegrityError):
            await orm.update_where(Unit, {"id": ("in", [3, 4])}, {"id": 5})
        assert sorted(r.id for r in await orm.find(Unit)) == [3, 4, 5, 100, 1000]
        # updating a row to its own key
        assert (await orm.update(Unit, 3, {"id": 3})).id == 3

    run(scenario)


def test_update_where_and_find_with_thousands_of_values(run, clean):
    async def scenario(orm):
        assert await orm.insert_many(Unit, [{"x": i % 7} for i in range(3500)]) == 3500
        ids = list(range(2, 3500, 1))[:3000]
        assert len(ids) == 3000
        assert await orm.update_where(Unit, {"id": ("in", ids)}, {"x": 99}) == 3000
        assert await orm.count(Unit, {"x": 99}) == 3000
        got = await orm.find(Unit, where={"id": ("in", ids), "x": ("ne", 99)})
        assert got == []
        assert len(await orm.find(Unit, where={"id": ("in", ids)}, limit=5)) == 5
        assert (
            len(
                json.loads(
                    await orm.find_json(Unit, where={"id": ("in", ids)}, offset=2990)
                )
            )
            == 10
        )
        async with orm.transaction() as tx:
            assert (
                await tx.update_where(Unit, {"id": ("in", ids[:1500])}, {"x": -5})
                == 1500
            )
            assert await tx.count(Unit, {"x": -5}) == 1500
        assert await orm.count(Unit, {"x": -5}) == 1500

    run(scenario)


def test_update_and_delete_of_missing_rows(run, clean):
    async def scenario(orm):
        assert await orm.update(Unit, 1, {"x": 1}) is None
        assert await orm.update(Unit, 1, {}) is None
        assert await orm.update_where(Unit, {"id": 1}, {"x": 1}) == 0
        assert await orm.update_where(Unit, {"id": 1}, {}) == 0
        assert await orm.update_where(Unit, {"id": ("in", [])}, {"x": 1}) == 0
        assert await orm.delete(Unit, 1) is False
        assert await orm.update(Kv, (NS1, "x"), {"val": 1}) is None
        assert await orm.delete(Kv, (NS1, "x")) is False
        async with orm.transaction() as tx:
            assert await tx.update(Unit, 1, {"x": 1}) is None
            assert await tx.delete(Unit, 1) is False
            assert await tx.update_where(Unit, {"x": 1}, {"x": 2}) == 0
            assert await tx.count(Unit) == 0  # nothing aborted the transaction

    run(scenario)


# -- transactions ------------------------------------------------------------------------------


async def wait_until_no_transaction(raw, timeout=5.0):
    """Polls ``pg_stat_activity`` until no backend of the database (but the oracle's
    and ours) is ``idle in transaction``; returns the final states."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        states = dict(backend_states(raw))
        if not any("transaction" in str(state) for state in states):
            return states
        if asyncio.get_running_loop().time() > deadline:
            return states
        await asyncio.sleep(0.02)


def test_transaction_reads_its_writes_through_every_method(run, oracle, clean):
    async def scenario(orm):
        async with orm.transaction() as tx:
            a = await tx.insert(Kv, {"ns": NS1, "key": "a", "val": 1})
            assert (
                await tx.insert_many(
                    Kv, [{"ns": NS1, "key": "b", "val": 2}, {"ns": NS2, "key": "c"}]
                )
                == 2
            )
            assert await tx.get(Kv, (NS1, "a")) == a
            assert [r.key for r in await tx.find(Kv, order_by=["-key"])] == [
                "c",
                "b",
                "a",
            ]
            assert [
                d["key"] for d in await find_json_twice(tx, Kv, order_by=["key"])
            ] == ["a", "b", "c"]
            assert await tx.count(Kv, {"val": ("isnull", False)}) == 2
            assert (await tx.update(Kv, (NS1, "a"), {"val": 10})).val == 10
            assert await tx.update_where(Kv, {"ns": NS1}, {"note": "n"}) == 2
            assert (await tx.get(Kv, (NS1, "b"))).note == "n"
            assert await tx.delete(Kv, (NS2, "c")) is True
            assert await tx.get(Kv, (NS2, "c")) is None
            assert await tx.count(Kv) == 2
            assert await find_json_twice(tx, Kv, where={"key": "c"}) == []
            # nothing is visible outside before the commit
            assert await orm.count(Kv) == 0
            assert await orm.find(Kv) == [] and await orm.get(Kv, (NS1, "a")) is None
            assert await orm.find_json(Kv) == b"[]"
            assert rows_of(clean, "SELECT count(*) FROM oct_kv") == [(0,)]
        assert [(r.key, r.val, r.note) for r in await orm.find(Kv)] == [
            ("a", 10, "n"),
            ("b", 2, "n"),
        ]
        assert rows_of(clean, "SELECT count(*) FROM oct_kv") == [(2,)]

    run(scenario, pool_size=2)


class Boom1(Exception):
    def __init__(self, tag):
        super().__init__(tag)
        self.tag = tag


class BoomBase(BaseException):
    pass


EXCEPTIONS = [
    Boom1("custom"),
    ValueError("plain"),
    BoomBase("base"),
    KeyboardInterrupt(),
    SystemExit(3),
    StopAsyncIteration("sai"),
    OrmError("mine"),
    IntegrityError("mine too"),
    asyncio.CancelledError(),
    TimeoutError("t"),
]


@pytest.mark.parametrize("exc", EXCEPTIONS, ids=[type(e).__name__ for e in EXCEPTIONS])
def test_exceptions_of_the_body_propagate_unchanged_and_roll_back(run, clean, exc):
    async def scenario(orm):
        await orm.insert(Unit, {"x": 0})
        with pytest.raises(type(exc)) as info:
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                await tx.insert_many(Unit, [{"x": 2}, {"x": 3}])
                assert await tx.count(Unit) == 4
                raise exc
        assert info.value is exc
        assert await orm.count(Unit) == 1
        async with orm.transaction() as tx:  # the only connection is back and clean
            await tx.insert(Unit, {"x": 9})
            assert await tx.count(Unit) == 2
        assert [r.x for r in await orm.find(Unit, order_by=["x"])] == [0, 9]
        # raised before any statement
        with pytest.raises(type(exc)) as info:
            async with orm.transaction():
                raise exc
        assert info.value is exc
        assert await orm.count(Unit) == 2

    run(scenario, pool_size=1)


def test_exception_after_a_database_error_propagates_unchanged(run, clean):
    async def scenario(orm):
        await orm.insert(Guard, {"code": "dup"})
        with pytest.raises(IntegrityError):
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                await tx.insert(Guard, {"code": "dup"})
        assert await orm.count(Unit) == 0
        error = Boom1("after")
        with pytest.raises(Boom1) as info:
            async with orm.transaction() as tx:
                with pytest.raises(IntegrityError):
                    await tx.insert(Guard, {"code": "dup"})
                raise error
        assert info.value is error
        assert await orm.count(Guard) == 1

    run(scenario, pool_size=1)


def test_cancelling_a_task_inside_a_transaction_rolls_back(run, clean, raw):
    async def scenario(orm):
        entered = asyncio.Event()

        async def body():
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                await tx.insert_many(Unit, [{"x": 2}] * 3)
                entered.set()
                await asyncio.sleep(30)

        task = asyncio.ensure_future(body())
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.wait_for(orm.count(Unit), 5) == 0
        assert not any(
            "transaction" in str(s) for s in await wait_until_no_transaction(raw)
        )

        # cancelled while a statement is on the wire
        async def busy():
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                await tx.find(Typed, where={"s": ("in", [str(i) for i in range(1000)])})
                await asyncio.sleep(30)

        task = asyncio.ensure_future(busy())
        for _ in range(3):
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.wait_for(orm.count(Unit), 5) == 0

        # a timeout around the whole transaction
        async def slow():
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                await asyncio.sleep(5)

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(slow(), 0.2)
        assert await asyncio.wait_for(orm.count(Unit), 5) == 0

    run(scenario, pool_size=1)


def test_value_error_inside_a_transaction_does_not_abort_it(run, clean):
    async def scenario(orm):
        async with orm.transaction() as tx:
            await tx.insert(Unit, {"x": 1})
            for call in (
                lambda: tx.find(Unit, where={"nope": 1}),
                lambda: tx.find(Unit, limit=-1),
                lambda: tx.get(Kv, 1),
                lambda: tx.insert(Unit, {"nope": 1}),
                lambda: tx.insert_many(Unit, [{"nope": 1}, {"nope": 2}]),
                lambda: tx.update(Unit, 1, {"nope": 1}),
                lambda: tx.update_where(Unit, {"x": ("like", 1)}, {"x": 1}),
                lambda: tx.find_json(Unit, load={"nope": {}}),
                lambda: tx.count(Unit, {"nope": 1}),
            ):
                with pytest.raises(ValueError):
                    await call()
            await tx.insert(Unit, {"x": 2})  # still alive
            assert await tx.count(Unit) == 2
        assert await orm.count(Unit) == 2

    run(scenario, pool_size=1)


def test_insert_many_with_an_unknown_column_in_a_later_group_sends_nothing(run, clean):
    """ORM_DECISIONS: unknown columns are a ``ValueError`` before anything is sent. A
    caller that catches it inside a transaction and goes on must not find the rows of
    the groups that came first."""

    async def scenario(orm):
        rows = [{"x": 1}, {"x": 2, "nope": 3}, {"x": 4}]
        async with orm.transaction() as tx:
            with pytest.raises(ValueError):
                await tx.insert_many(Unit, rows)
            assert await tx.count(Unit) == 0
            with pytest.raises(ValueError):
                await tx.insert_many(Unit, [{}, {"nope": 1}])
            assert await tx.count(Unit) == 0
        with pytest.raises(ValueError):
            await orm.insert_many(Unit, rows)
        assert await orm.count(Unit) == 0

    run(scenario, pool_size=1)


def test_value_error_that_leaves_the_block_rolls_back(run, clean):
    async def scenario(orm):
        with pytest.raises(ValueError):
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                await tx.find(Unit, where={"nope": 1})
        assert await orm.count(Unit) == 0

    run(scenario, pool_size=1)


def test_every_method_fails_in_an_aborted_transaction(run, clean):
    async def scenario(orm):
        await orm.insert(Guard, {"code": "dup"})
        async with orm.transaction() as tx:
            with pytest.raises(IntegrityError):
                await tx.insert(Guard, {"code": "dup"})
            for call in (
                lambda: tx.get(Guard, 1),
                lambda: tx.find(Guard),
                lambda: tx.find_json(Guard),
                lambda: tx.count(Guard),
                lambda: tx.insert(Unit, {"x": 1}),
                lambda: tx.insert_many(Unit, [{"x": 1}, {"x": 2}]),
                lambda: tx.update(Guard, 1, {"qty": 1}),
                lambda: tx.update_where(Guard, {}, {"qty": 1}),
                lambda: tx.delete(Guard, 1),
                lambda: tx.find(Header, load={"lines": {}}),
            ):
                with pytest.raises(OrmError) as info:
                    await call()
                assert not isinstance(info.value, IntegrityError)
            with pytest.raises(ValueError):  # validation still comes first
                await tx.find(Guard, where={"nope": 1})
        assert await orm.count(Unit) == 0 and await orm.count(Guard) == 1

    run(scenario, pool_size=1)


def test_a_block_without_statements_leaks_no_transaction(run, clean, raw):
    async def scenario(orm):
        async with orm.transaction():
            states = dict(backend_states(raw))
            assert not any("transaction" in str(s) for s in states), states
        assert not any(
            "transaction" in str(s) for s in await wait_until_no_transaction(raw)
        )
        tx = orm.transaction()
        async with tx:
            pass
        async with orm.transaction() as tx:
            with pytest.raises(ValueError):
                await tx.find(Unit, where={"nope": 1})
            assert not any("transaction" in str(s) for s in dict(backend_states(raw)))
        assert not any(
            "transaction" in str(s) for s in await wait_until_no_transaction(raw)
        )
        # a block that did read
        async with orm.transaction() as tx:
            await tx.count(Unit)
        assert not any(
            "transaction" in str(s) for s in await wait_until_no_transaction(raw)
        )
        # a block that wrote and committed
        async with orm.transaction() as tx:
            await tx.insert(Unit, {"x": 1})
            assert any("in transaction" in str(s) for s in dict(backend_states(raw)))
        assert not any(
            "transaction" in str(s) for s in await wait_until_no_transaction(raw)
        )
        assert await orm.count(Unit) == 1
        # many empty blocks on one connection never pile up
        for _ in range(50):
            async with orm.transaction():
                pass
        assert not any(
            "transaction" in str(s) for s in await wait_until_no_transaction(raw)
        )
        assert sum(c for _, c in backend_states(raw)) <= 1

    run(scenario, pool_size=1)


def test_two_transactions_see_each_other_only_after_commit(run, clean):
    async def scenario(orm):
        async with orm.transaction() as a, orm.transaction() as b:
            await a.insert(Unit, {"x": 1})
            assert await b.count(Unit) == 0 and await b.get(Unit, 1) is None
            assert await b.find(Unit) == [] and await b.find_json(Unit) == b"[]"
            await b.insert(Unit, {"x": 2})
            assert [r.x for r in await a.find(Unit)] == [1]
            assert [r.x for r in await b.find(Unit)] == [2]
        assert sorted(r.x for r in await orm.find(Unit)) == [1, 2]
        # READ COMMITTED: a commit by another transaction is seen by the next statement
        a = orm.transaction()
        b = orm.transaction()
        async with a:
            assert await a.count(Unit) == 2
            async with b:
                await b.insert(Unit, {"x": 3})
                assert await a.count(Unit) == 2
            assert await a.count(Unit) == 3
            assert (await a.update(Unit, 1, {"x": 100})).x == 100
        assert await orm.count(Unit, {"x": 100}) == 1

    run(scenario, pool_size=2)


@pytest.mark.parametrize("first_commits", [True, False])
def test_unique_violation_race_between_two_transactions(run, clean, first_commits):
    async def scenario(orm):
        inserted = asyncio.Event()
        release = asyncio.Event()

        async def first():
            try:
                async with orm.transaction() as tx:
                    await tx.insert(Guard, {"code": "x"})
                    inserted.set()
                    await release.wait()
                    if not first_commits:
                        raise RuntimeError("rollback")
            except RuntimeError:
                pass

        async def second():
            await inserted.wait()
            async with orm.transaction() as tx:
                return await tx.insert(Guard, {"code": "x"})

        t1 = asyncio.ensure_future(first())
        t2 = asyncio.ensure_future(second())
        await inserted.wait()
        await asyncio.sleep(0.3)
        assert not t2.done()  # waits for the first to finish
        release.set()
        await t1
        if first_commits:
            with pytest.raises(IntegrityError):
                await t2
        else:
            assert (await t2).code == "x"
        assert await orm.count(Guard, {"code": "x"}) == 1

    run(scenario, pool_size=3)


def test_deadlock_is_an_orm_error_and_the_other_transaction_commits(run, clean):
    async def scenario(orm):
        await orm.insert_many(Unit, [{"x": 1}, {"x": 2}])
        first_locked = asyncio.Event()
        second_locked = asyncio.Event()

        async def work(mine, theirs, mine_event, their_event):
            async with orm.transaction() as tx:
                await tx.update(Unit, mine, {"x": mine * 10})
                mine_event.set()
                await their_event.wait()
                await tx.update(Unit, theirs, {"x": mine * 10})
                return mine

        results = await asyncio.wait_for(
            asyncio.gather(
                work(1, 2, first_locked, second_locked),
                work(2, 1, second_locked, first_locked),
                return_exceptions=True,
            ),
            20,
        )
        failures = [r for r in results if isinstance(r, Exception)]
        assert len(failures) == 1 and type(failures[0]) is OrmError
        assert sorted(r for r in results if not isinstance(r, Exception)) in ([1], [2])
        assert await asyncio.wait_for(orm.count(Unit), 5) == 2

    run(scenario, pool_size=3)


def test_transaction_misuse(run, clean):
    async def scenario(orm):
        tx = orm.transaction()
        for call in (
            lambda: tx.get(Unit, 1),
            lambda: tx.find(Unit),
            lambda: tx.find_json(Unit),
            lambda: tx.count(Unit),
            lambda: tx.insert(Unit, {}),
            lambda: tx.insert_many(Unit, [{}, {}]),
            lambda: tx.update(Unit, 1, {"x": 1}),
            lambda: tx.update_where(Unit, {}, {"x": 1}),
            lambda: tx.delete(Unit, 1),
        ):
            with pytest.raises(OrmError):
                await call()
        async with tx:
            await tx.insert(Unit, {"x": 1})
        for call in (
            lambda: tx.count(Unit),
            lambda: tx.insert(Unit, {"x": 2}),
            lambda: tx.delete(Unit, 1),
        ):
            with pytest.raises(OrmError):
                await call()
        with pytest.raises(OrmError):
            orm.transaction().transaction()
        async with orm.transaction() as outer:
            with pytest.raises(OrmError):
                outer.transaction()
            assert await outer.count(Unit) == 1
        assert await orm.count(Unit) == 1

    run(scenario, pool_size=2)


def test_orm_calls_while_a_transaction_holds_the_only_connection(run, clean):
    async def scenario(orm):
        order = []

        async def holder():
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                order.append("held")
                await asyncio.sleep(0.4)
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        orm.count(Unit), 0.2
                    )  # would need a second connection
                order.append("tx done")

        async def reader(i):
            await asyncio.sleep(0.1)
            n = await orm.count(Unit)
            order.append(("read", i, n))
            return n

        _, *reads = await asyncio.wait_for(
            asyncio.gather(holder(), *[reader(i) for i in range(4)]), 20
        )
        assert reads == [1] * 4  # queued behind the transaction, then saw its commit
        assert order[:2] == ["held", "tx done"]

    run(scenario, pool_size=1)


def test_transactions_queue_on_a_pool_of_one(run, clean):
    async def scenario(orm):
        async def work(i):
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": i})
                await asyncio.sleep(0)
                assert await tx.count(Unit, {"x": i}) == 1
                await tx.update_where(Unit, {"x": i}, {"x": i + 1000})
            return i

        async def read(i):
            return await orm.count(Unit)

        results = await asyncio.wait_for(
            asyncio.gather(
                *[work(i) for i in range(20)], *[read(i) for i in range(20)]
            ),
            30,
        )
        assert results[:20] == list(range(20))
        assert await orm.count(Unit, {"x": ("ge", 1000)}) == 20

    run(scenario, pool_size=1)


# -- errors ---------------------------------------------------------------------------------------


def driver_error(exc):
    """The driver's error behind an ``OrmError``: its ``__cause__`` is SQLAlchemy's
    wrapper (which keeps the driver's error as ``orig`` and, on most paths, as its own
    ``__cause__``)."""
    seen = []
    while exc is not None and not any(exc is item for item in seen):
        if isinstance(exc, dbapi.Error):
            return exc
        seen.append(exc)
        exc = getattr(exc, "orig", None) or exc.__cause__
    return None


def assert_chained(exc, sqlstate=None):
    assert isinstance(exc, OrmError) and exc.__cause__ is not None
    driver = driver_error(exc)
    assert driver is not None, "the driver's error is in the __cause__ chain"
    if sqlstate is not None:
        assert driver.sqlstate == sqlstate == driver.pgcode
    return driver


def _guard_cases():
    """(label, SQLSTATE, call(o)): statements that violate one constraint each, over
    ``Guard`` rows g1 (slot 1, boss 1) and g2 (slot 2)."""
    return [
        ("unique insert", "23505", lambda o: o.insert(Guard, {"code": "g1"})),
        (
            "unique insert_many",
            "23505",
            lambda o: o.insert_many(
                Guard, [{"code": "n1", "slot": 10}, {"code": "n1", "slot": 11}]
            ),
        ),
        ("unique update", "23505", lambda o: o.update(Guard, 2, {"code": "g1"})),
        (
            "unique update_where",
            "23505",
            lambda o: o.update_where(Guard, {}, {"code": "same"}),
        ),
        (
            "fk insert",
            "23503",
            lambda o: o.insert(Guard, {"code": "f1", "boss_id": 999}),
        ),
        (
            "fk insert_many",
            "23503",
            lambda o: o.insert_many(
                Guard, [{"code": "f2", "boss_id": 999}, {"code": "f3", "boss_id": 999}]
            ),
        ),
        ("fk update", "23503", lambda o: o.update(Guard, 1, {"boss_id": 999})),
        (
            "fk update_where",
            "23503",
            lambda o: o.update_where(Guard, {"id": 2}, {"boss_id": 999}),
        ),
        ("fk delete", "23503", lambda o: o.delete(Boss, 1)),
        ("not null insert", "23502", lambda o: o.insert(Guard, {"qty": 3})),
        ("not null insert none", "23502", lambda o: o.insert(Boss, {"name": None})),
        (
            "not null insert_many",
            "23502",
            lambda o: o.insert_many(Boss, [{"name": "ok"}, {"name": None}]),
        ),
        ("not null update", "23502", lambda o: o.update(Guard, 1, {"code": None})),
        (
            "not null update_where",
            "23502",
            lambda o: o.update_where(Guard, {}, {"qty": None}),
        ),
        ("check insert", "23514", lambda o: o.insert(Guard, {"code": "c1", "qty": -1})),
        (
            "check insert_many",
            "23514",
            lambda o: o.insert_many(
                Guard, [{"code": "c2", "qty": 1}, {"code": "c3", "qty": -2}]
            ),
        ),
        ("check update", "23514", lambda o: o.update(Guard, 1, {"qty": -1})),
        (
            "check update_where",
            "23514",
            lambda o: o.update_where(Guard, {"id": ("in", [1, 2])}, {"qty": -5}),
        ),
        (
            "exclusion insert",
            "23P01",
            lambda o: o.insert(Guard, {"code": "e1", "slot": 1}),
        ),
        (
            "exclusion insert_many",
            "23P01",
            lambda o: o.insert_many(
                Guard, [{"code": "e2", "slot": 20}, {"code": "e3", "slot": 20}]
            ),
        ),
        ("exclusion update", "23P01", lambda o: o.update(Guard, 2, {"slot": 1})),
        (
            "exclusion update_where",
            "23P01",
            lambda o: o.update_where(Guard, {}, {"slot": 5}),
        ),
    ]


@pytest.fixture()
def guarded(clean):
    cur = clean.cursor()
    cur.execute("INSERT INTO oct_boss (id, name) VALUES (1, 'b')")
    cur.execute(
        "INSERT INTO oct_guard (id, code, slot, boss_id) VALUES (1, 'g1', 1, 1), (2, 'g2', 2, NULL)"
    )
    cur.execute("SELECT setval(pg_get_serial_sequence('oct_guard', 'id'), 2)")
    cur.execute("SELECT setval(pg_get_serial_sequence('oct_boss', 'id'), 1)")
    return clean


def test_integrity_errors_of_every_constraint_kind(run, guarded):
    cases = _guard_cases()

    async def scenario(orm):
        for label, sqlstate, call in cases:
            with pytest.raises(IntegrityError) as info:
                await call(orm)
            assert type(info.value) is IntegrityError, label
            assert_chained(info.value, sqlstate)
            assert isinstance(driver_error(info.value), dbapi.IntegrityError), label
            # no partial effect and the Orm is fully usable
            assert [(r.code, r.slot) for r in await orm.find(Guard)] == [
                ("g1", 1),
                ("g2", 2),
            ], label
            assert await orm.count(Boss) == 1
            assert (await orm.insert(Unit, {"x": 1})).x == 1
            async with orm.transaction() as tx:
                assert await tx.count(Guard) == 2
        assert await orm.count(Unit) == len(cases)

    run(scenario, pool_size=2)


def test_integrity_errors_inside_a_transaction(run, guarded):
    cases = _guard_cases()

    async def scenario(orm):
        for label, sqlstate, call in cases:
            async with orm.transaction() as tx:
                await tx.insert(Unit, {"x": 1})
                with pytest.raises(IntegrityError) as info:
                    await call(tx)
                assert type(info.value) is IntegrityError, label
                assert_chained(info.value, sqlstate)
                with pytest.raises(OrmError) as aborted:  # PostgreSQL's 25P02
                    await tx.count(Unit)
                assert not isinstance(aborted.value, IntegrityError)
                assert_chained(aborted.value, "25P02")
            assert await orm.count(Unit) == 0, label  # leaving the block rolled back
            assert [r.code for r in await orm.find(Guard)] == ["g1", "g2"]
        assert (await orm.insert(Unit, {})).id > 0

    run(scenario, pool_size=1)


def test_a_flush_of_concurrent_statements_reports_each_callers_own_error(run, guarded):
    async def scenario(orm):
        async def call(i):
            if i % 3 == 0:
                await orm.insert(Guard, {"code": "g1"})
            elif i % 3 == 1:
                return await orm.count(Guard)
            else:
                await orm.update(Guard, 1, {"qty": -1})

        results = await asyncio.gather(
            *[call(i) for i in range(60)], return_exceptions=True
        )
        for i, result in enumerate(results):
            if i % 3 == 1:
                assert result == 2, (i, result)
            else:
                assert type(result) is IntegrityError, (i, result)
                assert_chained(result, "23505" if i % 3 == 0 else "23514")
        reads = await asyncio.gather(*[orm.get(Guard, 1 + i % 2) for i in range(40)])
        assert [r.id for r in reads] == [1 + i % 2 for i in range(40)]

    run(scenario, pool_size=3)


def test_other_database_errors_are_not_integrity_errors(run, clean):
    async def scenario(orm):
        await orm.insert(Guard, {"code": "g"})
        # aborts: "write" a statement that opens the block and fails: aborted as in
        # PostgreSQL; "read" a SELECT that fails before the block opened (the
        # transaction block opens at the first non-SELECT, so nothing is aborted; after a
        # write it aborts like any statement); "never" refused before the server
        cases = [
            (
                "division by zero default",
                "22012",
                "write",
                lambda o: o.insert(Boom, {"w": 1}),
            ),
            (
                "division by zero insert_many",
                "22012",
                "write",
                lambda o: o.insert_many(Boom, [{"w": 1}, {"w": 2}]),
            ),
            (
                "bad text for an integer key",
                "22P02",
                "read",
                lambda o: o.get(Guard, "not a number"),
            ),
            (
                "bad array value",
                None,
                "read",
                lambda o: o.find(Typed, where={"ai": [1, "x"]}),
            ),
            # refused by the driver before it reached the server: nothing aborts
            (
                "integer out of range",
                None,
                "never",
                lambda o: o.insert(Guard, {"code": "x", "qty": 2**40}),
            ),
        ]
        for label, sqlstate, aborts, call in cases:
            with pytest.raises(OrmError) as info:
                await call(orm)
            assert type(info.value) is OrmError, label
            assert_chained(info.value, sqlstate)
            assert await orm.count(Guard) == 1 and await orm.count(Boom) == 0
            async with orm.transaction() as tx:
                with pytest.raises(OrmError) as inside:
                    await call(tx)
                assert not isinstance(inside.value, IntegrityError), label
                if aborts == "write":
                    with pytest.raises(OrmError):
                        await tx.count(Guard)
                else:
                    assert await tx.count(Guard) == 1, label
            if aborts == "read":
                units_before = await orm.count(Unit)
                async with orm.transaction() as tx:
                    await tx.insert(Unit, {})
                    with pytest.raises(OrmError):
                        await call(tx)
                    with pytest.raises(OrmError):
                        await tx.count(Guard)
                assert await orm.count(Unit) == units_before
            assert (await orm.insert(Unit, {})).id > 0

    run(scenario, pool_size=2)


def test_error_messages_name_the_database_error(run, guarded):
    async def scenario(orm):
        with pytest.raises(IntegrityError) as info:
            await orm.insert(Guard, {"code": "g1"})
        assert "oct_guard_code_key" in str(info.value) and "g1" in str(info.value)
        with pytest.raises(IntegrityError) as info:
            await orm.update(Guard, 1, {"qty": -1})
        assert "oct_guard_qty" in str(info.value)

    run(scenario)


# -- lifecycle ---------------------------------------------------------------------------------------


async def _count_backends(raw):
    await asyncio.sleep(0.05)
    return sum(c for _, c in backend_states(raw))


async def finishes(awaitable, what):
    """The outcome of ``awaitable`` (its value or its exception) within five seconds."""
    try:
        return await asyncio.wait_for(awaitable, 5)
    except asyncio.TimeoutError:
        raise AssertionError(f"{what} must not hang") from None
    except Exception as error:  # noqa: BLE001
        return error


def test_close_is_idempotent_and_a_closed_orm_fails_cleanly(loops, dsn, clean):
    """Undocumented: a closed Orm raises ``pgflowrs.dbapi.InterfaceError`` ("pool is
    closed") instead of reopening. What the test pins is that it does not hang, that
    it never answers from a dead pool, and that the other Orm of the engine lives on."""

    async def main():
        engine = create_async_engine(_async_url(dsn), pool_size=2)
        orm = Orm(engine)
        other = Orm(engine)
        try:
            assert await orm.count(Unit) == 0
            await orm.close()
            await orm.close()
            await asyncio.wait_for(orm.close(), 5)
            for call in (
                lambda: orm.count(Unit),
                lambda: orm.get(Unit, 1),
                lambda: orm.find_json(Unit),
                lambda: orm.insert(Unit, {"x": 1}),
            ):
                outcome = await finishes(call(), "a closed Orm")
                assert isinstance(outcome, Exception) or outcome in (0, None)

            async def enter():
                async with orm.transaction() as tx:
                    return await tx.count(Unit)

            outcome = await finishes(enter(), "a transaction on a closed Orm")
            assert isinstance(outcome, Exception) or outcome == 0
            # the other Orm on the same engine is untouched
            assert (await other.insert(Unit, {"x": 5})).x == 5
        finally:
            await other.close()
            await engine.dispose()

    loops(main)


def test_async_with_closes_the_orm(loops, dsn, clean, raw):
    async def main():
        engine = create_async_engine(_async_url(dsn), pool_size=2)
        try:
            async with Orm(engine) as orm:
                await asyncio.gather(*[orm.count(Unit) for _ in range(6)])
                assert await _count_backends(raw) >= 1
            assert await _count_backends(raw) == 0
        finally:
            await engine.dispose()

    loops(main)


def test_two_orms_on_one_engine(loops, dsn, clean, raw):
    async def main():
        engine = create_async_engine(_async_url(dsn), pool_size=2)
        a, b = Orm(engine), Orm(engine)
        try:
            await asyncio.gather(
                *[a.insert(Unit, {"x": i}) for i in range(10)],
                *[b.insert(Unit, {"x": 100 + i}) for i in range(10)],
            )
            assert await a.count(Unit) == 20 == await b.count(Unit)
            async with a.transaction() as ta, b.transaction() as tb:
                await ta.insert(Unit, {"x": -1})
                assert await tb.count(Unit, {"x": -1}) == 0
                await tb.insert(Unit, {"x": -2})
            assert await a.count(Unit, {"x": ("lt", 0)}) == 2
            states = await _count_backends(raw)
            assert 1 <= states <= 4  # each Orm has its own pool of the engine's size
            await a.close()
            assert await b.count(Unit) == 22
            assert await _count_backends(raw) <= 2
        finally:
            await a.close()
            await b.close()
            await engine.dispose()

    loops(main)


def test_an_orm_without_a_pool_size_gets_ten_connections(loops, dsn, clean, raw):
    async def main():
        engine = create_async_engine(_async_url(dsn), poolclass=NullPool)
        orm = Orm(engine)
        peak = 0
        stop = False

        async def watch():
            nonlocal peak
            while not stop:
                peak = max(peak, sum(c for _, c in backend_states(raw)))
                await asyncio.sleep(0.002)

        watcher = asyncio.ensure_future(watch())
        try:

            async def tx_work(i):
                async with orm.transaction() as tx:
                    await tx.insert(Unit, {"x": i})
                    await asyncio.sleep(0.01)
                    return await tx.count(Unit, {"x": i})

            results = await asyncio.wait_for(
                asyncio.gather(
                    *[orm.get(Unit, 1 + i) for i in range(60)],
                    *[tx_work(i) for i in range(40)],
                    *[orm.find_json(Unit, limit=3) for _ in range(20)],
                ),
                30,
            )
            assert results[60:100] == [1] * 40
        finally:
            stop = True
            await watcher
            await orm.close()
            await engine.dispose()
        assert 2 <= peak <= 10, peak

    loops(main)


def test_pool_size_is_the_connection_cap(loops, dsn, clean, raw):
    async def main():
        engine = create_async_engine(_async_url(dsn), pool_size=3, max_overflow=0)
        orm = Orm(engine)
        peak = 0
        stop = False

        async def watch():
            nonlocal peak
            while not stop:
                peak = max(peak, sum(c for _, c in backend_states(raw)))
                await asyncio.sleep(0.002)

        watcher = asyncio.ensure_future(watch())
        try:

            async def tx_work(i):
                async with orm.transaction() as tx:
                    await tx.insert(Unit, {"x": i})
                    await asyncio.sleep(0.005)

            await asyncio.wait_for(
                asyncio.gather(
                    *[orm.count(Unit) for _ in range(60)],
                    *[tx_work(i) for i in range(30)],
                ),
                30,
            )
        finally:
            stop = True
            await watcher
            await orm.close()
            await engine.dispose()
        assert 1 <= peak <= 3, peak

    loops(main)


def test_an_orm_used_from_a_second_event_loop(loops, dsn, clean, raw):
    """The Orm binds to the loop it is first used on. Used from another loop it must
    fail (or work) promptly, and ``close`` from that loop must still end its connections."""
    engine = create_async_engine(_async_url(dsn), pool_size=2)
    loop_one = loops.new_event_loop()
    loop_two = loops.new_event_loop()
    try:

        async def make():
            return Orm(engine)

        orm = loop_one.run_until_complete(make())
        assert loop_one.run_until_complete(orm.count(Unit)) == 0

        async def poke():
            try:
                return await asyncio.wait_for(orm.count(Unit), 5)
            except asyncio.TimeoutError:
                raise AssertionError(
                    "an Orm used from another loop must not hang"
                ) from None
            except Exception as error:  # noqa: BLE001
                return error

        outcome = loop_two.run_until_complete(poke())
        assert outcome == 0 or isinstance(outcome, Exception)

        async def second():
            fresh = Orm(engine)
            try:
                assert (await fresh.insert(Unit, {"x": 1})).x == 1
                assert await fresh.count(Unit) == 1
            finally:
                await fresh.close()

        loop_two.run_until_complete(second())
        loop_two.run_until_complete(asyncio.wait_for(orm.close(), 10))
        loop_one.run_until_complete(engine.dispose())
    finally:
        loop_one.close()
        loop_two.close()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and sum(c for _, c in backend_states(raw)) > 0:
        time.sleep(0.05)
    assert sum(c for _, c in backend_states(raw)) == 0


def test_a_new_orm_in_a_new_loop_sees_the_earlier_data(loops, dsn, clean):
    async def first():
        engine = create_async_engine(_async_url(dsn), pool_size=2)
        async with Orm(engine) as orm:
            await orm.insert_many(Unit, [{"x": i} for i in range(5)])
        await engine.dispose()

    async def second():
        engine = create_async_engine(_async_url(dsn), pool_size=2)
        async with Orm(engine) as orm:
            assert await orm.count(Unit) == 5
            assert [r.x for r in await orm.find(Unit, order_by=["x"])] == list(range(5))
        await engine.dispose()

    loops(first)
    loops(second)


# -- integers outside the column's range --------------------------------------------------------


OUT_OF_INT8 = [
    2**63,
    2**63 + 1000,
    2**63 + 2**40,
    -(2**63) - 1,
    -(2**63) - 1000,
    -(2**63) - 2**20,
]


@pytest.mark.parametrize("value", OUT_OF_INT8, ids=[str(v) for v in OUT_OF_INT8])
def test_writing_an_integer_beyond_int8_is_an_error_never_a_clamp(run, clean, value):
    top, bottom = 2**63 - 1, -(2**63)

    async def scenario(orm):
        await orm.insert(Typed, {"bi": top})
        await orm.insert(Typed, {"bi": bottom})
        for call in (
            lambda: orm.insert(Typed, {"bi": value}),
            lambda: orm.insert_many(Typed, [{"bi": value}, {"bi": 1}]),
            lambda: orm.update(Typed, 1, {"bi": value}),
            lambda: orm.update_where(Typed, {"id": 2}, {"bi": value}),
        ):
            with pytest.raises(OrmError) as info:
                await call()
            assert type(info.value) is OrmError
        assert [r.bi for r in await orm.find(Typed, order_by=["id"])] == [top, bottom]
        assert await orm.count(Typed) == 2

    run(scenario)


@pytest.mark.parametrize("value", OUT_OF_INT8, ids=[str(v) for v in OUT_OF_INT8])
def test_a_where_value_beyond_int8_never_matches_the_extreme_rows(run, clean, value):
    top, bottom = 2**63 - 1, -(2**63)

    async def scenario(orm):
        await orm.insert_many(Typed, [{"bi": top}, {"bi": bottom}, {"bi": 0}])
        for where in (
            {"bi": value},
            {"bi": ("in", [value])},
            {"bi": ("ge" if value > 0 else "le", value)},
        ):
            try:
                found = await orm.find(Typed, where=where)
            except OrmError:
                continue  # refused: fine
            assert found == [], (where, [r.bi for r in found])

    run(scenario)


def test_small_integer_types_refuse_out_of_range_values(run, clean):
    async def scenario(orm):
        for column, value in (
            ("si", 2**15),
            ("si", -(2**15) - 1),
            ("sd", 2**31),
            ("sd", -(2**31) - 1),
        ):
            for call in (
                lambda column=column, value=value: orm.insert(Typed, {column: value}),
                lambda column=column, value=value: orm.insert_many(
                    Typed, [{column: value}, {column: 1}]
                ),
            ):
                with pytest.raises(OrmError):
                    await call()
        assert await orm.count(Typed) == 0

    run(scenario)


# -- DDL by another connection ----------------------------------------------------------------------

DRIFT_SETUP = [
    "DROP TABLE IF EXISTS oct_drift_kid, oct_drift CASCADE",
    "CREATE TABLE oct_drift (id integer PRIMARY KEY, qty integer, price numeric(10,2), label text)",
    "CREATE TABLE oct_drift_kid (id integer PRIMARY KEY, drift_id integer REFERENCES oct_drift(id), w integer)",
    "INSERT INTO oct_drift VALUES (1, 5, 1.5, 'a'), (2, NULL, 2.25, 'b'), (3, 7, NULL, NULL)",
    "INSERT INTO oct_drift_kid VALUES (1, 1, 10), (2, 1, 11), (3, 3, 30)",
]


def _rebuild(raw):
    cur = raw.cursor()
    for statement in DRIFT_SETUP:
        cur.execute(statement)


@pytest.fixture()
def drift(raw):
    _rebuild(raw)
    yield raw
    _rebuild(raw)


def _truth(raw):
    return [
        {"id": i, "qty": q, "price": p, "label": l}
        for i, q, p, l in rows_of(
            raw, "SELECT id, qty, price, label FROM oct_drift ORDER BY id"
        )
    ]


async def _attempt(awaitable):
    """The result of a facade call after DDL behind its back: the value, or the
    ``OrmError`` it fails with (the error must be a clean one)."""
    try:
        return await awaitable
    except OrmError as error:
        assert not isinstance(error, IntegrityError)
        assert driver_error(error) is not None
        return error


def norm(value):
    """A cell as a number or text, whichever the changed column type reads as."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float, D)):
        return float(value)
    try:
        return float(value)
    except (TypeError, ValueError):
        return value


def norm_rows(rows):
    return [{k: norm(v) for k, v in row.items()} for row in rows]


def _same_as_truth(result, truth):
    if isinstance(result, OrmError):
        return True
    assert norm_rows([r._asdict() for r in result]) == norm_rows(truth)
    return True


async def _warm(orm):
    """Every shape once, so that the plans exist when the schema changes."""
    await orm.find(Drift)
    await orm.find(Drift, where={"qty": ("gt", 1)}, order_by=["-id"], limit=2, offset=0)
    await find_json_twice(orm, Drift)
    await orm.get(Drift, 1)
    await orm.count(Drift)
    await orm.find(Drift, load={"kids": {}})
    await find_json_twice(orm, Drift, load={"kids": {}})
    await orm.update(Drift, 3, {"qty": 7})
    await orm.update_where(Drift, {"id": 3}, {"qty": 7})
    await orm.insert(Drift, {"id": 99, "qty": 1})
    await orm.delete(Drift, 99)
    await orm.insert_many(Drift, [{"id": 98}, {"id": 97}])
    await orm.delete(Drift, 98)
    await orm.delete(Drift, 97)


def test_added_columns_change_nothing(run, drift):
    async def scenario(orm):
        await _warm(orm)
        cur = drift.cursor()
        cur.execute("ALTER TABLE oct_drift ADD COLUMN extra integer DEFAULT 3")
        cur.execute("ALTER TABLE oct_drift_kid ADD COLUMN extra text DEFAULT 'x'")
        truth = _truth(drift)
        assert [r._asdict() for r in await orm.find(Drift)] == truth
        assert (await orm.get(Drift, 1))._asdict() == truth[0]
        assert await find_json_twice(orm, Drift) == json_ready(truth)
        assert await orm.count(Drift) == 3
        graph = await orm.find(Drift, load={"kids": {}})
        assert [k._asdict() for k in graph[0].kids] == [
            {"id": 1, "drift_id": 1, "w": 10},
            {"id": 2, "drift_id": 1, "w": 11},
        ]
        assert (await orm.insert(Drift, {"id": 4, "qty": 4})).qty == 4
        assert (await orm.update(Drift, 4, {"label": "n"})).label == "n"
        assert await orm.insert_many(Drift, [{"id": 5}, {"id": 6, "qty": 1}]) == 2
        # a new NOT NULL column that the model does not know: a clean integrity error
        cur.execute("ALTER TABLE oct_drift ADD COLUMN req integer NOT NULL DEFAULT 0")
        cur.execute("ALTER TABLE oct_drift ALTER COLUMN req DROP DEFAULT")
        with pytest.raises(IntegrityError) as info:
            await orm.insert(Drift, {"id": 7})
        assert_chained(info.value, "23502")
        assert [r.id for r in await orm.find(Drift)] == [1, 2, 3, 4, 5, 6]
        cur.execute("ALTER TABLE oct_drift DROP COLUMN req")
        assert (await orm.insert(Drift, {"id": 7})).id == 7

    run(scenario, pool_size=2)


def json_ready(rows):
    return [
        {k: (str(v) if isinstance(v, D) else v) for k, v in row.items()} for row in rows
    ]


def test_a_dropped_column_is_a_clean_error_never_a_missing_value(run, drift):
    async def scenario(orm):
        await _warm(orm)
        cur = drift.cursor()
        cur.execute("ALTER TABLE oct_drift DROP COLUMN label")
        for call in (
            lambda: orm.find(Drift),
            lambda: orm.get(Drift, 1),
            lambda: orm.find_json(Drift),
            lambda: orm.find_json(Drift),
            lambda: orm.find(Drift, load={"kids": {}}),
            lambda: orm.insert(Drift, {"id": 50}),
            lambda: orm.update(Drift, 1, {"qty": 1}),
            lambda: orm.find(Drift, columns=["label"]),
            lambda: orm.update_where(Drift, {"label": "a"}, {"qty": 1}),
        ):
            with pytest.raises(OrmError) as info:
                await call()
            assert_chained(info.value, "42703")  # undefined_column
        assert (
            await orm.count(Drift) == 3
        )  # a statement that never names the column works
        assert await orm.delete(Drift, 2) is True
        cur.execute("ALTER TABLE oct_drift ADD COLUMN label text")
        cur.execute("UPDATE oct_drift SET label = 'back'")
        # the column is back: the facade works again, or still fails cleanly
        for _ in range(2):
            result = await _attempt(orm.find(Drift))
            _same_as_truth(result, _truth(drift))

    run(scenario, pool_size=2)


@pytest.mark.parametrize(
    "alteration",
    [
        "ALTER TABLE oct_drift ALTER COLUMN qty TYPE bigint",
        "ALTER TABLE oct_drift ALTER COLUMN price TYPE numeric(12, 4)",
        "ALTER TABLE oct_drift ALTER COLUMN price TYPE numeric",
        "ALTER TABLE oct_drift ALTER COLUMN price TYPE double precision",
        "ALTER TABLE oct_drift ALTER COLUMN qty TYPE smallint",
        "ALTER TABLE oct_drift ALTER COLUMN label TYPE varchar(5)",
        "ALTER TABLE oct_drift ALTER COLUMN qty TYPE text USING qty::text",
    ],
)
def test_changed_column_types_never_give_wrong_data(run, drift, alteration):
    """The shape of a statement changed under the Orm's cached plans (the engine's
    prepared statements do not see DDL of another connection): every call either
    fails with a clean ``OrmError`` or returns what the database holds."""

    async def scenario(orm):
        await _warm(orm)
        drift.cursor().execute(alteration)
        truth = _truth(drift)
        for _ in range(3):  # pooled connections hold their own statements
            assert _same_as_truth(await _attempt(orm.find(Drift)), truth)
            got = await _attempt(orm.get(Drift, 1))
            assert isinstance(got, OrmError) or norm_rows([got._asdict()]) == norm_rows(
                truth[:1]
            )
            document = await _attempt(orm.find_json(Drift))
            assert isinstance(document, OrmError) or norm_rows(
                json.loads(document)
            ) == norm_rows(truth)
            graph = await _attempt(orm.find(Drift, load={"kids": {}}))
            if not isinstance(graph, OrmError):
                assert norm_rows(
                    [
                        {k: v for k, v in g._asdict().items() if k != "kids"}
                        for g in graph
                    ]
                ) == norm_rows(truth)
        # writes: stored as given, or refused; never clamped or truncated
        outcome = await _attempt(orm.insert(Drift, {"id": 60, "qty": 2**20}))
        if not isinstance(outcome, OrmError):
            assert rows_of(drift, "SELECT qty::text FROM oct_drift WHERE id = 60") == [
                (str(2**20),)
            ]
        outcome = await _attempt(orm.update(Drift, 1, {"qty": 17}))
        if not isinstance(outcome, OrmError):
            assert rows_of(drift, "SELECT qty::text FROM oct_drift WHERE id = 1") == [
                ("17",)
            ]

    run(scenario, pool_size=2)


def test_a_bigint_column_holds_what_the_database_says(run, drift):
    async def scenario(orm):
        await _warm(orm)
        drift.cursor().execute("ALTER TABLE oct_drift ALTER COLUMN qty TYPE bigint")
        drift.cursor().execute("UPDATE oct_drift SET qty = 2147483648 WHERE id = 1")
        for _ in range(3):
            got = await _attempt(orm.get(Drift, 1))
            assert isinstance(got, OrmError) or got.qty == 2**31
            rows = await _attempt(orm.find(Drift, where={"id": 1}))
            assert isinstance(rows, OrmError) or rows[0].qty == 2**31
            document = await _attempt(orm.find_json(Drift, where={"id": 1}))
            assert (
                isinstance(document, OrmError)
                or json.loads(document)[0]["qty"] == 2**31
            )

    run(scenario)


def test_a_new_orm_sees_the_changed_schema(run, dsn, drift):
    async def scenario(orm):
        await _warm(orm)
        drift.cursor().execute("ALTER TABLE oct_drift ALTER COLUMN qty TYPE bigint")
        drift.cursor().execute("UPDATE oct_drift SET qty = 2147483648 WHERE id = 1")
        truth = _truth(drift)
        engine = create_async_engine(_async_url(dsn), pool_size=2)
        fresh = Orm(engine)
        try:
            assert [r._asdict() for r in await fresh.find(Drift)] == truth
            assert (await fresh.get(Drift, 1)).qty == 2**31
            assert (await fresh.insert(Drift, {"id": 20, "qty": 123})).qty == 123
            assert (await find_json_twice(fresh, Drift, where={"id": 20}))[0][
                "qty"
            ] == 123
        finally:
            await fresh.close()
            await engine.dispose()

    run(scenario)


def test_dropped_and_recreated_table(run, drift):
    async def scenario(orm):
        await _warm(orm)
        cur = drift.cursor()
        cur.execute("DROP TABLE oct_drift_kid, oct_drift")
        for call in (
            lambda: orm.find(Drift),
            lambda: orm.get(Drift, 1),
            lambda: orm.count(Drift),
            lambda: orm.find_json(Drift),
            lambda: orm.insert(Drift, {"id": 1}),
            lambda: orm.find(Drift, load={"kids": {}}),
        ):
            with pytest.raises(OrmError) as info:
                await call()
            assert_chained(info.value, "42P01")  # undefined_table
        # the same shape again, other rows: nothing of the old table survives
        cur.execute(
            "CREATE TABLE oct_drift (id integer PRIMARY KEY, qty integer, price numeric(10,2), label text)"
        )
        cur.execute(
            "CREATE TABLE oct_drift_kid (id integer PRIMARY KEY, drift_id integer REFERENCES oct_drift(id), w integer)"
        )
        cur.execute(
            "INSERT INTO oct_drift VALUES (10, 1, 1.0, 'new'), (11, 2, 2.0, 'newer')"
        )
        cur.execute("INSERT INTO oct_drift_kid VALUES (5, 10, 50)")
        truth = _truth(drift)
        for _ in range(2):
            assert [r._asdict() for r in await orm.find(Drift)] == truth
            assert (
                await orm.get(Drift, 1) is None
                and (await orm.get(Drift, 10)).label == "new"
            )
            assert await find_json_twice(orm, Drift) == json_ready(truth)
            graph = await orm.find(Drift, load={"kids": {}})
            assert [(g.id, [k.id for k in g.kids]) for g in graph] == [
                (10, [5]),
                (11, []),
            ]
        assert await orm.count(Drift) == 2

    run(scenario, pool_size=2)


def test_recreated_table_with_the_columns_in_another_order(run, drift):
    async def scenario(orm):
        await _warm(orm)
        cur = drift.cursor()
        cur.execute("DROP TABLE oct_drift_kid, oct_drift")
        cur.execute(
            "CREATE TABLE oct_drift (label text, price numeric(10,2), qty integer, id integer PRIMARY KEY)"
        )
        cur.execute(
            "CREATE TABLE oct_drift_kid (w integer, drift_id integer REFERENCES oct_drift(id), id integer PRIMARY KEY)"
        )
        cur.execute(
            "INSERT INTO oct_drift VALUES ('z', 9.5, 7, 1), ('y', NULL, NULL, 2)"
        )
        cur.execute("INSERT INTO oct_drift_kid VALUES (70, 1, 5)")
        truth = _truth(drift)
        assert truth[0] == {"id": 1, "qty": 7, "price": D("9.50"), "label": "z"}
        for _ in range(3):
            assert [r._asdict() for r in await orm.find(Drift)] == truth
            assert (await orm.get(Drift, 1))._asdict() == truth[0]
            assert await find_json_twice(orm, Drift) == json_ready(truth)
            graph = await orm.find(Drift, load={"kids": {}})
            assert [k._asdict() for k in graph[0].kids] == [
                {"id": 5, "drift_id": 1, "w": 70}
            ]
        assert (
            await orm.insert(Drift, {"id": 3, "qty": 1, "label": "q"})
        )._asdict() == {"id": 3, "qty": 1, "price": None, "label": "q"}
        assert (await orm.update(Drift, 3, {"price": D("1.25")})).price == D("1.25")
        assert await orm.update_where(Drift, {"id": 3}, {"label": "w"}) == 1
        assert await orm.delete(Drift, 3) is True

    run(scenario, pool_size=2)


def test_recreated_table_with_other_column_types(run, drift):
    async def scenario(orm):
        await _warm(orm)
        cur = drift.cursor()
        cur.execute("DROP TABLE oct_drift_kid, oct_drift")
        cur.execute(
            "CREATE TABLE oct_drift (id bigint PRIMARY KEY, qty bigint, price numeric(14,5), label varchar(20))"
        )
        cur.execute("INSERT INTO oct_drift VALUES (1, 4294967296, 1.23456, 'wide')")
        truth = _truth(drift)
        for _ in range(3):
            got = await _attempt(orm.find(Drift))
            assert isinstance(got, OrmError) or [r._asdict() for r in got] == truth
            one = await _attempt(orm.get(Drift, 1))
            assert isinstance(one, OrmError) or one._asdict() == truth[0]

    run(scenario, pool_size=2)


def test_schema_change_between_two_transactions(run, drift):
    async def scenario(orm):
        async with orm.transaction() as tx:
            assert (await tx.get(Drift, 1)).qty == 5
            await tx.find(Drift, load={"kids": {}})
        drift.cursor().execute("ALTER TABLE oct_drift DROP COLUMN label")
        async with orm.transaction() as tx:
            with pytest.raises(OrmError) as info:
                await tx.get(Drift, 1)
            assert_chained(info.value, "42703")
        drift.cursor().execute("ALTER TABLE oct_drift ADD COLUMN label text")
        assert await orm.count(Drift) == 3

    run(scenario, pool_size=1)


# -- freshness --------------------------------------------------------------------------------------


@pytest.mark.parametrize("pool_size", [1, 4])
def test_every_read_sees_the_latest_commit(run, graph_seed, raw, pool_size):
    async def scenario(orm):
        cur = raw.cursor()
        for round_ in range(6):
            cur.execute(
                "UPDATE oct_header SET title = %s WHERE id = 1", (f"fresh{round_}",)
            )
            cur.execute(
                "UPDATE oct_line SET title = %s WHERE header_id = 1 AND no = 1",
                (f"l{round_}",),
            )
            cur.execute(
                "INSERT INTO oct_line (header_id, no, title) VALUES (3, %s, %s)",
                (round_ + 10, f"n{round_}"),
            )
            title = f"fresh{round_}"
            assert (await orm.get(Header, 1)).title == title
            assert (await orm.find(Header, where={"id": 1}))[0].title == title
            assert (await orm.find(Header, where={"title": title}))[0].id == 1
            assert (await orm.find(Header, where={"id": 1}, columns=["title"]))[
                0
            ].title == title
            assert (await find_json_twice(orm, Header, where={"id": 1}))[0][
                "title"
            ] == title
            assert await orm.count(Header, {"title": title}) == 1
            assert await orm.count(Header, {"title": f"fresh{round_ - 1}"}) == 0
            graph = await orm.get(Header, 1, load={"lines": {}})
            assert f"l{round_}" in [l.title for l in graph.lines]
            assert (
                len((await orm.get(Header, 3, load={"lines": {}})).lines) == round_ + 1
            )
            documents = await find_json_twice(
                orm, Header, where={"id": 3}, load={"lines": {}}
            )
            assert len(documents[0]["lines"]) == round_ + 1
            assert await orm.update_where(Header, {"id": 1}, {"title": title}) == 1
        cur.execute("DELETE FROM oct_line WHERE header_id = 3")
        assert (await orm.get(Header, 3, load={"lines": {}})).lines == []
        assert (
            await find_json_twice(orm, Header, where={"id": 3}, load={"lines": {}})
        )[0]["lines"] == []
        cur.execute("TRUNCATE oct_ship, oct_line, oct_header CASCADE")
        assert await orm.find(Header) == [] and await orm.count(Header) == 0
        assert await orm.find_json(Header) == b"[]" == await orm.find_json(Header)
        assert await orm.get(Header, 1) is None

    run(scenario, pool_size=pool_size)


def test_a_transaction_reads_what_others_commit_meanwhile(run, graph_seed, raw):
    async def scenario(orm):
        cur = raw.cursor()
        async with orm.transaction() as tx:
            assert (await tx.get(Header, 2)).title == "h2"
            before = await tx.find(Header, load={"lines": {}}, order_by=["id"])
            cur.execute("UPDATE oct_header SET title = 'moved' WHERE id = 2")
            cur.execute(
                "INSERT INTO oct_line (header_id, no, title) VALUES (2, 9, 'late')"
            )
            assert (await tx.get(Header, 2)).title == "moved"
            after = await tx.find(Header, load={"lines": {}}, order_by=["id"])
            assert "late" in [l.title for l in after[1].lines]
            assert "late" not in [l.title for l in before[1].lines]
            assert (await find_json_twice(tx, Header, where={"id": 2}))[0][
                "title"
            ] == "moved"
            assert await tx.count(Header, {"title": "moved"}) == 1

    run(scenario, pool_size=1)


# -- big values ---------------------------------------------------------------------------------------


def test_big_text_values(run, clean):
    megabyte = ("0123456789abcdef" * 4096) * 16 + "é✓"  # more than one MiB of text

    async def scenario(orm):
        rec = await orm.insert(Typed, {"s": megabyte})
        assert rec.s == megabyte
        assert (await orm.get(Typed, rec.id)).s == megabyte
        assert (await orm.find(Typed, where={"s": megabyte}))[0].id == rec.id
        assert await orm.count(Typed, {"s": ("in", [megabyte, "x"])}) == 1
        assert (await find_json_twice(orm, Typed, where={"id": rec.id}))[0][
            "s"
        ] == megabyte
        other = megabyte[::-1]
        assert (await orm.update(Typed, rec.id, {"s": other})).s == other
        assert await orm.update_where(Typed, {"s": other}, {"s": megabyte}) == 1
        assert (
            await orm.insert_many(Typed, [{"s": megabyte + str(i)} for i in range(5)])
            == 5
        )
        assert len(await orm.find(Typed, columns=["s"])) == 6
        async with orm.transaction() as tx:
            assert (await tx.insert(Typed, {"s": megabyte})).s == megabyte

    run(scenario)


def test_big_binary_and_json_values(run, clean):
    blob = bytes(range(256)) * 40960  # 10 MiB
    document = {
        "items": [{"i": i, "s": "abcdefghij", "f": i / 8} for i in range(120_000)],
        "é": ["✓"],
    }

    async def scenario(orm):
        rec = await orm.insert(Typed, {"raw": blob, "j": document})
        assert rec.raw == blob and rec.j == document
        got = await orm.get(Typed, rec.id)
        assert got.raw == blob and got.j == document
        rows = await orm.find(Typed, columns=["raw", "j"])
        assert rows[0].raw == blob and rows[0].j == document
        parsed = (await find_json_twice(orm, Typed, where={"id": rec.id}))[0]
        assert parsed["raw"] == blob.hex() and parsed["j"] == document
        up = await orm.update(
            Typed, rec.id, {"raw": blob[::-1], "j": [document["items"][-1]]}
        )
        assert up.raw == blob[::-1] and up.j == [document["items"][-1]]
        assert await orm.count(Typed, {"raw": blob[::-1]}) == 1

    run(scenario)


def test_big_arrays(run, clean):
    ints = list(range(100_000))
    texts = [f"t{i % 977}" if i % 11 else None for i in range(100_000)]

    async def scenario(orm):
        rec = await orm.insert(Typed, {"ai": ints, "at": texts})
        assert rec.ai == ints and rec.at == texts
        got = await orm.get(Typed, rec.id)
        assert got.ai == ints and got.at == texts
        assert await orm.count(Typed, {"ai": ints}) == 1
        assert await orm.count(Typed, {"ai": ints[:-1]}) == 0
        parsed = (await find_json_twice(orm, Typed, where={"id": rec.id}))[0]
        assert parsed["ai"] == ints and parsed["at"] == texts
        assert (await orm.update(Typed, rec.id, {"ai": ints[::-1]})).ai == ints[::-1]
        assert await orm.insert_many(Typed, [{"ai": ints[:50_000]}, {"ai": []}]) == 2

    run(scenario)


# -- randomised differential against SQLAlchemy ------------------------------------------------------

RELATIONS = {
    RA: {"bs": RB, "profile": RP},
    RP: {"a": RA},
    RB: {"a": RA, "cs": RC},
    RC: {"b": RB, "ds": RD},
    RD: {"c": RC},
}
RANDOM_MODELS = [RA, RB, RC, RD, RP]


def _random_data(rnd):
    ras, rps, rbs, rcs, rds = [], [], [], [], []
    count = rnd.randint(25, 60)
    words = ["alpha", "beta", "", "é✓", "a%b", "x_y", "Zed", "q'uote", "100%"]
    day0 = datetime.date(2022, 1, 1)
    for i in range(1, count + 1):

        def maybe(value, p=0.2):
            return None if rnd.random() < p else value

        ras.append(
            {
                "id": i * 3,
                "name": maybe(rnd.choice(words)),
                "score": maybe(D(rnd.randint(-5000, 5000)) / 8),
                "ratio": maybe(rnd.choice([0.0, 0.5, -1.25, 2.0, 1e6, 3.75])),
                "flag": maybe(rnd.random() < 0.5),
                "kind": maybe(rnd.choice(list(Kind))),
                "shade": maybe(rnd.choice(list(Shade))),
                "born": maybe(day0 + datetime.timedelta(days=rnd.randint(0, 400))),
                "at": maybe(
                    BASE_TZ + datetime.timedelta(minutes=rnd.randint(0, 100000))
                ),
                "ref": maybe(uuid.UUID(int=rnd.randint(0, 40))),
                "tags": maybe([rnd.choice(words) for _ in range(rnd.randint(0, 3))]),
                "doc": maybe(
                    rnd.choice([{"a": 1}, {"a": [1, 2]}, [], 3, "s", {"b": None}])
                ),
                "n1": maybe(rnd.randint(-3, 3)),
                "n2": maybe(rnd.randint(0, 10**6)),
                "n3": maybe(rnd.randint(-(2**40), 2**40)),
                "n4": maybe(rnd.randint(-100, 100)),
                "n5": maybe(rnd.randint(0, 2)),
                "n6": maybe(rnd.randint(-(2**31), 2**31 - 1)),
            }
        )
        if rnd.random() < 0.6:
            rps.append({"id": i, "a_id": i * 3, "bio": maybe(rnd.choice(words))})
        for no in range(rnd.randint(0, 8)):
            rbs.append(
                {
                    "a_id": i * 3,
                    "no": no * 2 + rnd.randint(0, 1),
                    "label": maybe(rnd.choice(words)),
                    "qty": maybe(rnd.randint(0, 20)),
                    "ref": maybe(uuid.UUID(int=rnd.randint(0, 40))),
                }
            )
    seen = set()
    rbs = [
        r
        for r in rbs
        if not ((r["a_id"], r["no"]) in seen or seen.add((r["a_id"], r["no"])))
    ]
    cid = 0
    for r in rbs:
        for _ in range(rnd.randint(0, 4)):
            cid += 1
            rcs.append(
                {
                    "id": cid,
                    "b_a_id": r["a_id"],
                    "b_no": r["no"],
                    "txt": maybe(rnd.choice(words)),
                    "amt": maybe(D(rnd.randint(-999, 999)) / 4),
                }
            )
    rcs.append(
        {"id": cid + 1, "b_a_id": None, "b_no": None, "txt": "loose", "amt": None}
    )
    did = 0
    for c in rcs:
        for _ in range(rnd.randint(0, 3)):
            did += 1
            rds.append(
                {
                    "id": did,
                    "c_id": c["id"],
                    "w": maybe(rnd.randint(0, 9)),
                    "d": maybe(day0 + datetime.timedelta(days=rnd.randint(0, 50))),
                }
            )
    return ras, rps, rbs, rcs, rds


@pytest.fixture()
def random_graph(request, schema, clean):
    seed = request.param
    rnd = random.Random(seed)
    ras, rps, rbs, rcs, rds = _random_data(rnd)
    with schema.begin() as conn:
        conn.execute(sa.insert(RA), ras)
        if rps:
            conn.execute(sa.insert(RP), rps)
        if rbs:
            conn.execute(sa.insert(RB), rbs)
        conn.execute(sa.insert(RC), rcs)
        if rds:
            conn.execute(sa.insert(RD), rds)
    return seed, {RA: ras, RP: rps, RB: rbs, RC: rcs, RD: rds}


def _pool_of(rows, column):
    values = [row[column] for row in rows if row[column] is not None]
    unique = []
    for value in values:
        if value not in unique:
            unique.append(value)
    return unique


def _random_where(rnd, model, rows):
    where = {}
    names = [c.key for c in model.__table__.columns]
    for name in rnd.sample(names, rnd.randint(0, min(3, len(names)))):
        pool = _pool_of(rows, name)
        ops = ["isnull", "none"]
        if pool:
            ops += ["eq", "ne"]
            if name == "doc":
                ops += ["in"]
            elif name != "tags":
                ops += ["in", "gt", "ge", "lt", "le"]
        op = rnd.choice(ops)
        if op == "isnull":
            where[name] = ("isnull", rnd.random() < 0.5)
        elif op == "none":
            where[name] = None
        elif op == "eq":
            where[name] = rnd.choice(pool)
        elif op == "in":
            where[name] = ("in", rnd.sample(pool, min(len(pool), rnd.randint(0, 4))))
        else:
            where[name] = (op, rnd.choice(pool))
    return where


def _random_order(rnd, model):
    names = [c.key for c in model.__table__.columns if c.key not in ("doc",)]
    if rnd.random() < 0.2:
        return None
    picked = rnd.sample(names, rnd.randint(0, 3))
    return [("-" if rnd.random() < 0.5 else "") + name for name in picked]


def _random_load(rnd, model, depth):
    if depth == 0 or rnd.random() < 0.15:
        return {}
    relations = RELATIONS[model]
    load = {}
    for name in rnd.sample(sorted(relations), rnd.randint(0, len(relations))):
        load[name] = _random_load(rnd, relations[name], depth - 1)
    return load


@pytest.mark.parametrize("random_graph", [101, 202, 303, 404], indirect=True)
def test_random_differential_against_sqlalchemy(run, oracle, random_graph):
    seed, data = random_graph
    rnd = random.Random(seed * 7 + 1)

    async def scenario(orm):
        nonempty = loaded = filtered = 0
        for step in range(100):
            model = rnd.choice(RANDOM_MODELS)
            rows = data[model]
            kw = {
                "where": _random_where(rnd, model, rows),
                "order_by": _random_order(rnd, model),
                "limit": rnd.choice([None, None, 0, 1, 3, 10, 500]),
                "offset": rnd.choice([None, None, 0, 1, 5, 40, 10_000]),
            }
            columns = None
            if rnd.random() < 0.2:
                names = [c.key for c in model.__table__.columns]
                columns = rnd.sample(names, rnd.randint(1, min(4, len(names))))
            load = None if columns else _random_load(rnd, model, rnd.randint(0, 4))
            context = f"seed={seed} step={step} {model.__name__} columns={columns} load={load} {kw}"
            try:
                got = await orm.find(model, columns=columns, load=load, **kw)
                want = ref_find(oracle, model, columns=columns, load=load, **kw)
                assert_same(asdicts(got), want, context)
                nonempty += bool(got)
                loaded += bool(got) and bool(load)
                filtered += bool(got) and bool(kw["where"])
                if columns is None:
                    body = await find_json_twice(orm, model, load=load, **kw)
                    assert body == ref_json(want), context
                count_where = kw["where"]
                assert await orm.count(model, count_where) == len(
                    ref_find(oracle, model, where=count_where)
                ), context
                if rows and rnd.random() < 0.3:
                    row = rnd.choice(rows)
                    pk = tuple(row[c.key] for c in model.__mapper__.primary_key)
                    one = await orm.get(
                        model, pk if len(pk) > 1 else pk[0], load=load or None
                    )
                    found = ref_find(
                        oracle,
                        model,
                        where={c.key: row[c.key] for c in model.__mapper__.primary_key},
                        load=load or None,
                    )
                    assert (one._asdict() if one else None) == (
                        found[0] if found else None
                    ), context
            except AssertionError as error:
                raise AssertionError(f"{error}\n[{context}]") from error
        assert nonempty >= 30 and loaded >= 10 and filtered >= 8, (
            seed,
            nonempty,
            loaded,
            filtered,
        )

    run(scenario)


# -- find_json: the rendering of every kind of value -----------------------------------------------

ESCAPES = (
    "".join(chr(c) for c in range(1, 128))
    + '"\\/ \u0085\u00a0\u2028\u2029\u200b\ufeff\uffff\U0001f600\U00010000 é日本'
)


def test_find_json_escapes_text_everywhere(run, oracle, clean):
    odd = [
        "",
        '"',
        "\\",
        "\\\\n",
        "\n",
        "\x01\x1f\x7f",
        "\u2028",
        "😀",
        "a/b",
        '{"k": [1, 2]}',
        "null",
        "true",
    ]

    async def scenario(orm):
        await orm.insert(
            Typed,
            {
                "s": ESCAPES,
                "j": {ESCAPES: [ESCAPES, {"k": ESCAPES}], "plain": 1},
                "at": [ESCAPES, None, ""],
                "jj": [ESCAPES],
            },
        )
        await orm.insert_many(
            Typed, [{"s": value, "at": [value], "j": {value: value}} for value in odd]
        )
        await orm.insert(Kv, {"ns": NS1, "key": ESCAPES, "note": "n"})
        got = await find_json_twice(orm, Typed, order_by=["id"])
        assert got[0]["s"] == ESCAPES and got[0]["j"][ESCAPES][1]["k"] == ESCAPES
        assert [d["s"] for d in got[1:]] == odd
        assert [d["at"][0] for d in got[1:]] == odd
        assert (await find_json_twice(orm, Kv))[0]["key"] == ESCAPES
        await check_find(orm, oracle, Typed)
        raw_bytes = await orm.find_json(Typed, order_by=["id"], limit=2)
        assert raw_bytes.decode("utf-8")  # valid UTF-8, whichever path rendered it
        assert json.loads(raw_bytes)[0]["s"] == ESCAPES

    run(scenario)


def test_find_json_numbers_and_instants_are_exact(run, clean):
    floats = [
        0.1,
        1 / 3,
        1e22,
        5e-324,
        1.7976931348623157e308,
        -0.0,
        123456789.12345679,
        2.5,
        -7.0,
    ]
    decimals = [
        D("10.05"),
        D("-0.000001"),
        D("99999999999999.999999"),
        D("0"),
        D("1000.000000"),
        D("0.5"),
    ]
    instants = [
        datetime.datetime(2024, 2, 29, 23, 59, 59, 999999, tzinfo=UTC),
        datetime.datetime(2024, 1, 1, 12, tzinfo=PLUS530),
        datetime.datetime(1, 1, 2, tzinfo=UTC),
        datetime.datetime(2000, 1, 1, 0, 0, 0, 1, tzinfo=UTC),
    ]

    async def scenario(orm):
        rows = []
        for i in range(9):
            rows.append(
                {
                    "f": floats[i],
                    "n": decimals[i % len(decimals)],
                    "bi": [2**63 - 1, -(2**63), 2**53 + 1, 0, 1, -1, 2**40, 99, -99][i],
                    "si": [32767, -32768, 0, 1, -1, 5, 6, 7, 8][i],
                    "tz": instants[i % len(instants)],
                    "ts": datetime.datetime(2024, 2, 29, 1, 2, 3, i * 1000),
                    "d": datetime.date(2024, 2, 29) + datetime.timedelta(days=i),
                    "t": datetime.time(i, 2, 3, i),
                    "b": bool(i % 2),
                    "u": uuid.UUID(int=i * 31 + 1),
                }
            )
        assert await orm.insert_many(Typed, rows) == 9
        documents = await find_json_twice(orm, Typed, order_by=["id"])
        for document, row in zip(documents, rows):
            assert document["f"] == row["f"] and math.copysign(
                1, document["f"]
            ) == math.copysign(1, row["f"])
            assert document["n"] == str(
                row["n"].quantize(D("0.000001"))
            ) and isinstance(document["n"], str)
            assert document["bi"] == row["bi"] and type(document["bi"]) is int
            assert document["si"] == row["si"] and type(document["si"]) is int
            assert document["tz"] == row["tz"].astimezone(UTC).isoformat()
            assert document["ts"] == row["ts"].isoformat()
            assert (
                document["d"] == row["d"].isoformat()
                and document["t"] == row["t"].isoformat()
            )
            assert document["b"] is row["b"]
            assert document["u"] == str(row["u"])
        raw = await orm.find_json(Typed, order_by=["id"], limit=1)
        assert b"  " not in raw and raw.startswith(b"[{") and raw.endswith(b"}]")

    run(scenario)


def test_find_json_of_non_finite_floats_parses_back(run, clean):
    """Undocumented: bare ``Infinity`` / ``NaN`` tokens (what ``json.dumps`` writes)."""

    async def scenario(orm):
        await orm.insert_many(
            Typed, [{"f": float("inf")}, {"f": float("-inf")}, {"f": float("nan")}]
        )
        documents = await find_json_twice(orm, Typed, order_by=["id"])
        assert documents[0]["f"] == float("inf") and documents[1]["f"] == float("-inf")
        assert math.isnan(documents[2]["f"])

    run(scenario)


def test_find_json_key_order_and_shape(run, graph_seed):
    async def scenario(orm):
        raw = await orm.find_json(
            Header, order_by=["id"], load={"lines": {"ships": {}}, "ships": {}}
        )
        for payload in (
            raw,
            await orm.find_json(
                Header, order_by=["id"], load={"lines": {"ships": {}}, "ships": {}}
            ),
        ):
            documents = json.loads(payload)
            assert [list(d) for d in documents] == [
                ["id", "title", "lines", "ships"]
            ] * 4
            assert list(documents[0]["lines"][0]) == [
                "header_id",
                "no",
                "title",
                "ships",
            ]
            assert isinstance(documents, list) and all(
                isinstance(d, dict) for d in documents
            )
        assert json.loads(
            await orm.find_json(Header, where={"id": 3}, load={"lines": {}})
        ) == [{"id": 3, "title": "h3", "lines": []}]

    run(scenario)


# -- argument validation, everywhere ----------------------------------------------------------------


def _bad_calls(target):
    return [
        lambda: target.find_json(Unit, where={"nope": 1}),
        lambda: target.find_json(Unit, order_by=["nope"]),
        lambda: target.find_json(Unit, order_by=[None]),
        lambda: target.find_json(Unit, limit=-1),
        lambda: target.find_json(Unit, offset=True),
        lambda: target.find_json(Unit, load={"nope": {}}),
        lambda: target.find_json(Unit, where={"x": ("like", 1)}),
        lambda: target.find_json(Unit, where={"x": ("gt",)}),
        lambda: target.find_json(Unit, where={"x": ("in", 1)}),
        lambda: target.get(Unit, 1, columns=["nope"]),
        lambda: target.get(Unit, 1, columns="x"),
        lambda: target.get(Unit, 1, load={"nope": {}}),
        lambda: target.get(Unit, (1, 2)),
        lambda: target.count(Unit, {"x": ("like", 1)}),
        lambda: target.count(Unit, {"x": ("in", 5)}),
        lambda: target.count(Unit, {"x": (1, 2, 3)}),
        lambda: target.find(Unit, order_by=[1]),
        lambda: target.find(Unit, where={"x": ("between", 1)}),
        lambda: target.find(Unit, where={"x": ("gt", 1, 2)}),
        lambda: target.insert(Unit, {"x": 1, "nope": 2}),
        lambda: target.insert_many(Unit, [{"nope": 2}, {"nope": 3}]),
        lambda: target.insert_many(Unit, [{"nope": 1}]),
        lambda: target.update(Unit, 1, {"nope": 1}),
        lambda: target.update(Unit, (1, 2), {"x": 1}),
        lambda: target.update_where(Unit, {"nope": 1}, {"x": 1}),
        lambda: target.update_where(Unit, {"x": 1}, {"nope": 1}),
        lambda: target.update_where(Unit, {"x": ("like", 1)}, {}),
        lambda: target.delete(Unit, (1, 2)),
    ]


def test_bad_arguments_are_value_errors_on_every_method_and_send_nothing(
    run, clean, raw
):
    async def scenario(orm):
        await orm.insert(Unit, {"x": 1})
        for call in _bad_calls(orm):
            with pytest.raises(ValueError):
                await call()
        assert [r.x for r in await orm.find(Unit)] == [1]
        assert not any("transaction" in str(s) for s in dict(backend_states(raw)))
        async with orm.transaction() as tx:
            for call in _bad_calls(tx):
                with pytest.raises(ValueError):
                    await call()
            assert await tx.count(Unit) == 1  # nothing reached the server: not aborted
            assert (await tx.insert(Unit, {"x": 2})).x == 2
        assert sorted(r.x for r in await orm.find(Unit)) == [1, 2]

    run(scenario, pool_size=2)


def test_update_where_without_a_where_updates_everything(run, clean):
    async def scenario(orm):
        await orm.insert_many(Unit, [{"x": i} for i in range(6)])
        assert await orm.update_where(Unit, None, {"x": 7}) == 6
        assert await orm.update_where(Unit, {}, {"x": 8}) == 6
        assert await orm.update_where(Unit, None, {}) == 6
        assert await orm.count(Unit, None) == 6 == await orm.count(Unit, {})
        assert len(await orm.find(Unit, where=None)) == 6
        assert await orm.count(Unit, {"x": 8}) == 6

    run(scenario)


def test_records_are_plain_namedtuples_with_independent_dicts(run, graph_seed):
    async def scenario(orm):
        rec = (await orm.find(Header, load={"lines": {}}, order_by=["id"]))[0]
        assert isinstance(rec, tuple) and rec._fields == ("id", "title", "lines")
        first = rec._asdict()
        first["title"] = "mutated"
        first["lines"].append("junk")
        first["lines"][0]["title"] = "mutated"
        second = rec._asdict()
        assert (
            second["title"] == "h1"
            and len(second["lines"]) == 4
            and second["lines"][0]["title"] is None
        )
        assert rec.title == "h1" and rec.lines[0].title is None
        again = (await orm.find(Header, load={"lines": {}}, order_by=["id"]))[0]
        assert again == rec and again._asdict() == rec._asdict()
        assert type(again) is type(rec)
        with pytest.raises(AttributeError):
            rec.title = "x"
        with pytest.raises(AttributeError):
            _ = rec.nonexistent
        flat = await orm.get(Header, 1)
        assert flat == (1, "h1") and flat._asdict() == {"id": 1, "title": "h1"}
        assert type(flat) is not type(rec)  # one class per result shape

    run(scenario)


def test_composite_key_operations_under_gather(run, clean):
    async def scenario(orm):
        keys = [(uuid.UUID(int=i % 5), f"k{i}") for i in range(60)]
        await asyncio.gather(
            *[
                orm.insert(Kv, {"ns": ns, "key": key, "val": i})
                for i, (ns, key) in enumerate(keys)
            ]
        )
        got = await asyncio.gather(*[orm.get(Kv, pk) for pk in keys])
        assert [r.val for r in got] == list(range(60))
        updated = await asyncio.gather(
            *[orm.update(Kv, pk, {"val": -i}) for i, pk in enumerate(keys)]
        )
        assert [r.val for r in updated] == [-i for i in range(60)]
        mixed = await asyncio.gather(
            *[orm.delete(Kv, pk) for pk in keys[:20]],
            *[orm.get(Kv, pk) for pk in keys[20:40]],
            *[orm.count(Kv, {"ns": pk[0]}) for pk in keys[40:]],
            orm.find_json(Kv, limit=3),
        )
        assert mixed[:20] == [True] * 20
        assert [r.val for r in mixed[20:40]] == [-i for i in range(20, 40)]
        assert await orm.count(Kv) == 40

    run(scenario, pool_size=4)


def test_many_to_many_relationship(run, oracle, clean, schema):
    """Not in the contract (one-to-many, many-to-one, one-to-one) but documented in
    ``pgflowrs.orm``: a ``secondary`` relationship loads too."""
    with schema.begin() as conn:
        conn.execute(
            sa.insert(M2MA), [{"id": i, "name": f"a{i}"} for i in (1, 2, 3, 4)]
        )
        conn.execute(
            sa.insert(M2MB),
            [{"id": i, "name": n} for i, n in ((1, "z"), (2, "y"), (3, "x"), (4, "w"))],
        )
        conn.execute(
            sa.insert(M2M_LINK),
            [
                {"a_id": a, "b_id": b}
                for a, b in ((1, 1), (1, 3), (2, 1), (2, 2), (2, 3), (4, 4))
            ],
        )

    async def scenario(orm):
        loads = [{"bs": {}}, {"bs": {"as_": {}}}, {"bs": {"as_": {"bs": {}}}}]
        for load in loads:
            await check_find(orm, oracle, M2MA, repr(load), load=load)
            await check_find(
                orm,
                oracle,
                M2MA,
                repr(load),
                load=load,
                where={"id": ("ge", 2)},
                order_by=["-id"],
                limit=2,
                offset=1,
            )
        await check_find(orm, oracle, M2MB, load={"as_": {}})
        got = {a.id: a for a in await orm.find(M2MA, load={"bs": {}})}
        assert [b.name for b in got[2].bs] == ["x", "y", "z"] and got[3].bs == []

    run(scenario)


def test_correct_while_the_plan_cache_is_evicted_all_the_time(
    run, oracle, graph_seed, monkeypatch
):
    """The per-Orm plan cache holds at most ``_MAX_PLANS`` shapes and clears itself when
    full. Shrunk to a handful, every call of a mixed workload misses: results must not
    depend on what the cache holds (also across ``gather`` and inside a transaction)."""
    from pgflowrs.orm import core

    monkeypatch.setattr(core, "_MAX_PLANS", 4)
    shapes = [
        (Header, {"where": {"id": ("ge", 2)}}),
        (Header, {"order_by": ["-title"], "limit": 2}),
        (Header, {"load": {"lines": {}}, "limit": 3, "offset": 1}),
        (Header, {"load": {"lines": {"ships": {}}}}),
        (Line, {"where": {"title": ("isnull", True)}}),
        (Line, {"order_by": ["-no"], "columns": ["no", "title"]}),
        (Ship, {"load": {"line": {"header": {}}}, "order_by": ["carrier"]}),
        (Emp, {"load": {"manager": {}, "reports": {}}, "where": {"id": ("le", 6)}}),
        (Emp, {"where": {"manager_id": None}}),
        (Person, {"load": {"authored": {}, "assigned": {}}}),
        (L1, {"load": DEEP, "limit": 2}),
        (L5, {"load": DEEP_UP}),
    ]

    async def scenario(orm):
        for round_ in range(3):
            for model, kw in shapes:
                await check_find(orm, oracle, model, f"{round_} {kw}", **kw)
                assert await orm.count(model, kw.get("where")) == len(
                    ref_find(oracle, model, where=kw.get("where"))
                )
            got = await asyncio.gather(
                *[orm.find(model, **kw) for model, kw in shapes],
                *[orm.get(Header, 1 + i % 4) for i in range(8)],
                *[
                    orm.update_where(Header, {"id": ("le", 4)}, {"title": f"t{i}"})
                    for i in range(3)
                ],
                return_exceptions=True,
            )
            assert not [r for r in got if isinstance(r, Exception)], got
        async with orm.transaction() as tx:
            for model, kw in shapes:
                assert len(await tx.find(model, **kw)) == len(
                    await orm.find(model, **kw)
                )
            assert (await tx.insert(Unit, {"x": 1})).x == 1
            assert (await tx.get(Unit, 1)).x == 1

    run(scenario)
