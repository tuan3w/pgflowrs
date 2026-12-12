"""The frozen scenario interpreter: the oracle side of the conformance contract.

A scenario is a declarative JSON document (schema + seed rows + operations).
The oracle runs it through SQLAlchemy 2.0 against
PostgreSQL and emits canonical JSON bytes. The Rust port runs the SAME scenario
through its own stack and must produce byte-identical output.

Why the oracle is SQLAlchemy itself: the point of the conformance corpus is that
nobody hand-specifies SQLAlchemy's behavior. The harness captures what the
library actually produces (hydration, eager loading, type round-trips, error
envelopes) and the port is graded against those bytes.

Determinism: every value is explicit in the scenario (no RNG, no now(), no
server defaults that vary). Each scenario runs against freshly created tables,
dropped afterwards, so scenarios cannot leak state into each other or into a
re-run. The metric is deterministic by construction.
"""

from __future__ import annotations

import datetime
import decimal
import os
import uuid
from typing import Any

import canon
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import (
    DeclarativeBase,
    Session,
    declared_attr,
    relationship,
    selectinload,
)

# ----------------------------------------------------------------------------
# type vocabulary: scenario type name -> SQLAlchemy type
# ----------------------------------------------------------------------------


def _sa_type(spec: dict) -> sa.ColumnType:
    t = spec["type"]
    if t == "uuid":
        return UUID(as_uuid=True)
    if t == "text":
        return sa.Text
    if t == "varchar":
        return sa.String(spec.get("length"))
    if t == "int":
        return sa.Integer
    if t == "bool":
        return sa.Boolean
    if t == "float":
        return sa.Float
    if t == "timestamptz":
        return sa.DateTime(timezone=True)
    if t == "timestamp":
        return sa.DateTime(timezone=False)
    if t == "date":
        return sa.Date
    if t == "time":
        return sa.Time(timezone=False)
    if t == "numeric":
        return sa.Numeric(spec.get("precision"), spec.get("scale"))
    if t == "jsonb":
        return JSONB
    if t == "json":
        return sa.JSON
    if t == "array_text":
        return sa.ARRAY(sa.Text)
    if t == "enum":
        # an enum column stores its text value; the scenario declares the allowed
        # set so the port can validate identically.
        return sa.String(spec.get("length"))
    raise ValueError(f"unknown column type {t!r}")


def _coerce_seed_value(spec: dict, v: Any) -> Any:
    """Turn a JSON seed/where value into the Python value the DB column holds."""
    if v is None:
        return None
    t = spec["type"]
    if t == "uuid":
        return v if isinstance(v, uuid.UUID) else uuid.UUID(v)
    if t == "timestamptz":
        return _parse_dt(v, tz=True)
    if t == "timestamp":
        return _parse_dt(v, tz=False)
    if t == "date":
        return datetime.date.fromisoformat(v) if isinstance(v, str) else v
    if t == "time":
        return datetime.time.fromisoformat(v) if isinstance(v, str) else v
    if t == "numeric":
        return decimal.Decimal(str(v))
    if t == "array_text":
        return list(v)
    if t == "bool":
        return bool(v)
    if t == "int":
        return int(v)
    if t == "float":
        return float(v)
    return v


def _parse_dt(v: Any, tz: bool) -> datetime.datetime:
    if isinstance(v, datetime.datetime):
        return v
    dt = datetime.datetime.fromisoformat(v)
    if tz and dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.UTC)
    if not tz and dt.tzinfo is not None:
        dt = dt.replace(tzinfo=None)
    return dt


# ----------------------------------------------------------------------------
# dynamic model construction
# ----------------------------------------------------------------------------


def _make_base() -> type[DeclarativeBase]:
    class Base(DeclarativeBase):
        __abstract__ = True

        @declared_attr
        def __tablename__(cls) -> str:  # type: ignore[override]
            return cls.__name__.lower()

    return Base


def build_classes(schema: dict) -> tuple[type[DeclarativeBase], dict[str, Any]]:
    """Build declarative classes for a scenario schema. Returns (Base, {name: cls})."""
    Base = _make_base()
    classes: dict[str, Any] = {}

    for tspec in schema["tables"]:
        cols: dict[str, Any] = {"__tablename__": tspec["name"]}
        for c in tspec["columns"]:
            sa_t = _sa_type(c)
            kwargs: dict[str, Any] = {}
            if c.get("pk"):
                kwargs["primary_key"] = True
            kwargs["nullable"] = c.get("nullable", not c.get("pk", False))
            if c.get("unique"):
                kwargs["unique"] = True
            if c.get("index"):
                kwargs["index"] = True
            if "fk" in c:
                fk = c["fk"]
                sa_t = sa.ForeignKey(
                    f"{fk['table']}.{fk['column']}", ondelete=fk.get("ondelete")
                )
                kwargs["nullable"] = c.get("nullable", True)
            cols[c["name"]] = sa.orm.mapped_column(sa_t, **kwargs)
        classes[tspec["name"]] = type(tspec["name"], (Base,), cols)

    # relationships (second pass: every class exists now)
    for tspec in schema["tables"]:
        cls = classes[tspec["name"]]
        for rel in tspec.get("relationships", []):
            target = classes[rel["target"]]
            rkwargs: dict[str, Any] = {"uselist": rel.get("uselist", True)}
            if rel.get("back_populates"):
                rkwargs["back_populates"] = rel["back_populates"]
            if rel.get("remote_side"):
                rs = rel["remote_side"]
                if isinstance(rs, str) and rs == "id":
                    rs = target.id
                rkwargs["remote_side"] = rs
            setattr(cls, rel["name"], relationship(target.__name__, **rkwargs))
    return Base, classes


# ----------------------------------------------------------------------------
# helpers to look up a scenario's column / relationship specs
# ----------------------------------------------------------------------------


def _find_colspec(schema: dict, table: str, col: str) -> dict | None:
    for t in schema["tables"]:
        if t["name"] == table:
            for c in t["columns"]:
                if c["name"] == col:
                    return c
    return None


def _find_rel(spec_map: dict, table: str, name: str) -> dict | None:
    for t in spec_map["tables"]:
        if t["name"] == table:
            for r in t.get("relationships", []):
                if r["name"] == name:
                    return r
    return None


# ----------------------------------------------------------------------------
# where-clause building
# ----------------------------------------------------------------------------


def _bind_value(schema: dict, table: str, col: str, v: Any) -> Any:
    spec = _find_colspec(schema, table, col)
    return _coerce_seed_value(spec, v) if spec else v


def _apply_where(query, where, classes, table, schema):
    for cond in where or []:
        col = cond["column"]
        op = cond["op"]
        val = cond.get("value")
        c = getattr(classes[table], col)
        if op == "=":
            query = query.where(c == _bind_value(schema, table, col, val))
        elif op == "!=":
            query = query.where(c != _bind_value(schema, table, col, val))
        elif op == ">":
            query = query.where(c > _bind_value(schema, table, col, val))
        elif op == ">=":
            query = query.where(c >= _bind_value(schema, table, col, val))
        elif op == "<":
            query = query.where(c < _bind_value(schema, table, col, val))
        elif op == "<=":
            query = query.where(c <= _bind_value(schema, table, col, val))
        elif op == "is_null":
            query = query.where(c.is_(None))
        elif op == "not_null":
            query = query.where(c.isnot(None))
        elif op == "in":
            query = query.where(
                c.in_([_bind_value(schema, table, col, v) for v in val])
            )
        elif op == "like":
            query = query.where(c.like(val))
        else:
            raise ValueError(f"unknown where op {op!r}")
    return query


# ----------------------------------------------------------------------------
# entity -> JSON
# ----------------------------------------------------------------------------


def _cell(schema: dict, table: str, col: str, value: Any) -> Any:
    spec = _find_colspec(schema, table, col)
    if spec is not None and spec["type"] in ("jsonb", "json"):
        return canon.decode_json_cell(value)
    return canon.canon(value)


def _entity_to_dict(
    schema: dict, obj: Any, table: str, columns: list[str] | None, eager: list[dict]
) -> dict:
    """One hydrated entity -> a dict: selected columns in the scenario's column
    order, then eagerly-loaded relationships nested under their relationship
    name (declaration order). This mirrors how a pydantic response
    model orders fields: declared columns first, relationship fields after."""
    tspec = next(t for t in schema["tables"] if t["name"] == table)
    colnames = columns if columns else [c["name"] for c in tspec["columns"]]
    d: dict[str, Any] = {}
    for cname in colnames:
        d[cname] = _cell(schema, table, cname, getattr(obj, cname))
    eager_names = {e["relationship"] for e in eager}
    for rel in tspec.get("relationships", []):
        if rel["name"] not in eager_names:
            continue
        val = getattr(obj, rel["name"])
        d[rel["name"]] = _rel_to_json(schema, val, rel, eager)
    return d


def _rel_to_json(schema: dict, val: Any, rel: dict, eager: list[dict]) -> Any:
    if val is None:
        return None
    if isinstance(val, list):
        return [
            _entity_to_dict(schema, item, rel["target"], None, eager) for item in val
        ]
    return _entity_to_dict(schema, val, rel["target"], None, eager)


# ----------------------------------------------------------------------------
# operations
# ----------------------------------------------------------------------------


def _op_select(session: Session, op: dict, classes: dict, schema: dict):
    table = op["table"]
    model = classes[table]
    stmt = sa.select(model)
    eager = op.get("eager", [])
    for e in eager:
        stmt = stmt.options(selectinload(getattr(model, e["relationship"])))
    stmt = _apply_where(stmt, op.get("where"), classes, table, schema)
    for ob in op.get("order_by", []):
        c = getattr(model, ob["column"])
        stmt = stmt.order_by(c.desc() if ob.get("dir") == "desc" else c.asc())
    if "limit" in op:
        stmt = stmt.limit(op["limit"])
    if "offset" in op:
        stmt = stmt.offset(op["offset"])
    rows = session.execute(stmt).scalars().all()
    return [
        _entity_to_dict(schema, obj, table, op.get("columns"), eager) for obj in rows
    ]


def _op_count(session: Session, op: dict, classes: dict, schema: dict):
    table = op["table"]
    model = classes[table]
    stmt = sa.select(sa.func.count()).select_from(model)
    stmt = _apply_where(stmt, op.get("where"), classes, table, schema)
    return {"count": session.execute(stmt).scalar_one()}


def _op_insert(session: Session, op: dict, classes: dict, schema: dict):
    table = op["table"]
    model = classes[table]
    inserted = []
    for row in op["rows"]:
        obj = model()
        for col, v in row.items():
            spec = _find_colspec(schema, table, col)
            setattr(obj, col, _coerce_seed_value(spec, v) if spec else v)
        session.add(obj)
        inserted.append(obj)
    session.flush()
    return [
        _entity_to_dict(schema, obj, table, op.get("returning"), op.get("eager", []))
        for obj in inserted
    ]


def _op_update(session: Session, op: dict, classes: dict, schema: dict):
    table = op["table"]
    model = classes[table]
    stmt = sa.select(model)
    stmt = _apply_where(stmt, op.get("where"), classes, table, schema)
    objs = session.execute(stmt).scalars().all()
    for obj in objs:
        for col, v in op["values"].items():
            spec = _find_colspec(schema, table, col)
            setattr(obj, col, _coerce_seed_value(spec, v) if spec else v)
    session.flush()
    return [
        _entity_to_dict(schema, obj, table, op.get("returning"), op.get("eager", []))
        for obj in objs
    ]


def _op_delete(session: Session, op: dict, classes: dict, schema: dict):
    table = op["table"]
    model = classes[table]
    stmt = sa.select(model)
    stmt = _apply_where(stmt, op.get("where"), classes, table, schema)
    objs = session.execute(stmt).scalars().all()
    for obj in objs:
        session.delete(obj)
    session.flush()
    return {"deleted": len(objs)}


def _exec_op(session: Session, op: dict, classes: dict, schema: dict):
    kind = op["op"]
    if kind == "select":
        return _op_select(session, op, classes, schema)
    if kind == "count":
        return _op_count(session, op, classes, schema)
    if kind == "insert":
        return _op_insert(session, op, classes, schema)
    if kind == "update":
        return _op_update(session, op, classes, schema)
    if kind == "delete":
        return _op_delete(session, op, classes, schema)
    raise ValueError(f"unknown op {kind!r}")


# ----------------------------------------------------------------------------
# the frozen error envelope
# ----------------------------------------------------------------------------


def _error_envelope(exc: BaseException) -> bytes:
    """The frozen error contract: {"error": {"type": <class name>}}.

    The port must map its own failures onto the same envelope. The contract
    pins the exception CLASS name only: the DBAPI message (driver-specific
    SQL text, DETAIL lines, psycopg2 vs psycopg3 rendering) is not portable
    across drivers and is a documented deliberate difference, not a conformance
    requirement.
    """
    from sqlalchemy.exc import IntegrityError, SQLAlchemyError, StatementError

    if isinstance(exc, IntegrityError):
        etype = "IntegrityError"
    elif isinstance(exc, StatementError):
        etype = "StatementError"
    elif isinstance(exc, SQLAlchemyError):
        etype = "SQLAlchemyError"
    else:
        etype = type(exc).__name__
    return canon.canonical_bytes({"error": {"type": etype}})


# ----------------------------------------------------------------------------
# entry point
# ----------------------------------------------------------------------------


def run_scenario(dsn: str, scenario: dict) -> dict:
    """Run one scenario through SQLAlchemy. Returns {"outputs": [str...], "error"}.

    A scenario that makes SQLAlchemy raise produces an error envelope (that IS
    the expected output for that op); the port must produce the same envelope.
    """
    schema = scenario["schema"]
    engine = sa.create_engine(dsn, future=True)
    # Per-process schema isolation: every scenario reuses the same table names, so
    # two processes on one database (the oracle regenerating references while the
    # campaign measures the port) would race on CREATE/DROP of the same tables and
    # deadlock. A private schema on the search_path makes each run's tables private.
    schema_name = f"or_{os.getpid()}"
    Base, classes = build_classes(schema)
    results: list[str] = []
    try:
        with engine.connect() as conn:
            conn.execute(sa.text(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"'))
            conn.execute(sa.text(f'SET search_path TO "{schema_name}"'))
            conn.commit()
        Base.metadata.create_all(engine)
        with Session(engine) as session:
            for tname, rows in (scenario.get("seed") or {}).items():
                model = classes[tname]
                for row in rows:
                    obj = model()
                    for col, v in row.items():
                        spec = _find_colspec(schema, tname, col)
                        setattr(obj, col, _coerce_seed_value(spec, v) if spec else v)
                    session.add(obj)
                session.flush()
            for op in scenario["ops"]:
                try:
                    out = _exec_op(session, op, classes, schema)
                    results.append(canon.canonical_bytes(out).decode("utf-8"))
                except Exception as exc:  # noqa: BLE001 - the envelope IS the contract
                    results.append(_error_envelope(exc).decode("utf-8"))
            session.rollback()
    finally:
        # Drop the whole private schema (CASCADE) so no table leaks, on a fresh
        # connection — drop_all(engine) would run on a pooled connection without the
        # search_path and miss these tables.
        try:
            with engine.connect() as conn:
                conn.execute(sa.text(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE'))
                conn.commit()
        finally:
            engine.dispose()
    return {"outputs": results, "error": None}
