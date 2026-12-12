"""The read planner: a query *shape* becomes a prepared statement, once.

A call's arguments split into a **shape** (which columns are compared and how, the
ordering, whether there is a limit / offset, the projection, the ``load`` tree) and
**values** (the compared values, the limit and offset). The shape is hashable and is
the key of the plan cache; the values are bound parameters of the statement
built for it. Building a plan (SQLAlchemy Core compiled to SQL text, bind and result
processors fixed, the flight of a relationship graph planned) costs milliseconds and
happens on a cache miss only; a hit costs the shape tuple and a dictionary lookup.

Choices that are the facade's, not SQLAlchemy's:

* ``find`` is ordered by the requested ``order_by`` and then by the primary key, so
  a result is deterministic and ``limit`` / ``offset`` page it stably. (A row set
  PostgreSQL returns in no order would differ between runs.)
* A relationship's rows are ordered by the relationship's ``order_by`` and then by the
  target's primary key.
* ``None`` as an equality value means ``IS NULL`` and as a ``ne`` value ``IS NOT
  NULL`` (SQLAlchemy's behaviour); ``("isnull", flag)`` is part of the shape.
* ``load`` with ``offset``: the graph planner cannot reduce an ``OFFSET``, so the
  parent rows are selected by ``pk IN (SELECT pk ... LIMIT .. OFFSET ..)``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import ARRAY, BigInteger, bindparam, func, select, tuple_
from sqlalchemy.engine import processors
from sqlalchemy.sql.elements import ColumnElement

from ..fast import FastDB
from ..graph import prepare_graph
from ..prepared import PreparedQuery, any_of
from .jsonenc import JsonNode
from .records import named, record_class
from .schema import ModelInfo, model_info

__all__ = [
    "CountPlan",
    "FindPlan",
    "LoadStep",
    "build_count",
    "build_find",
    "freeze_load",
    "split_where",
]

OPS = frozenset({"in", "ne", "gt", "ge", "lt", "le", "isnull"})

LIMIT = "limit"
OFFSET = "offset"

WhereShape = tuple[tuple[str, str, bool | None], ...]


_INT8 = 1 << 63


def wide(value: Any) -> Any:
    """``value``, or its digits when it is an int outside int8: a JSON number beyond
    int64 reaches the engine as a float and would be rounded into range (to the extreme
    row of an int8 column); as text the server refuses it, a numeric column takes it."""
    if value.__class__ is int and (value >= _INT8 or value < -_INT8):
        return str(value)
    return value


def wide_all(values: list[Any]) -> list[Any]:
    for value in values:
        if value.__class__ is int and (value >= _INT8 or value < -_INT8):
            return [wide(item) for item in values]
    return values


def split_where(where: Mapping[str, Any] | None) -> tuple[WhereShape, dict[str, Any]]:
    """``where`` as its hashable shape ``((column, op, flag), ...)`` and the bind
    values by parameter name. Names and operators are validated when a plan is
    built for the shape (a shape that hits the cache was valid)."""
    if not where:
        return (), {}
    shape: list[tuple[str, str, bool | None]] = []
    params: dict[str, Any] = {}
    for name, spec in where.items():
        if spec.__class__ is tuple:
            if len(spec) != 2:
                raise ValueError(f"where[{name!r}]: expected (op, value), got {spec!r}")
            op, value = spec
        else:
            op, value = "eq", spec
        if value is None and op in ("eq", "ne"):
            shape.append((name, "isnull", op == "eq"))
        elif op == "isnull":
            shape.append((name, "isnull", bool(value)))
        else:
            shape.append((name, op, None))
            if op == "in":
                try:
                    value = list(value)
                except TypeError:
                    raise ValueError(
                        f"where[{name!r}]: 'in' needs a collection, got {value!r}"
                    ) from None
            params[f"w__{name}"] = wide_all(value) if op == "in" else wide(value)
    return tuple(shape), params


def freeze_load(load: Mapping[str, Any] | None) -> tuple[Any, ...]:
    """The hashable form of a ``load`` tree."""
    if not load:
        return ()
    try:
        return tuple((name, freeze_load(sub)) for name, sub in load.items())
    except AttributeError:
        raise ValueError(
            f"load must be a nested dict of relationships: {load!r}"
        ) from None


class LoadStep:
    """One relationship of a ``load`` tree, resolved against the models."""

    __slots__ = ("attribute", "children", "info", "name", "uselist")

    def __init__(
        self,
        name: str,
        attribute: Any,
        uselist: bool,
        info: ModelInfo,
        children: tuple[LoadStep, ...],
    ) -> None:
        self.name = name
        self.attribute = attribute
        self.uselist = uselist
        self.info = info
        self.children = children


def resolve_load(info: ModelInfo, load: tuple[Any, ...]) -> tuple[LoadStep, ...]:
    steps = []
    for name, sub in load:
        prop = info.relationship(name)
        target = model_info(prop.mapper.class_)
        steps.append(
            LoadStep(
                name,
                getattr(info.model, prop.key),
                bool(prop.uselist),
                target,
                resolve_load(target, sub),
            )
        )
    return tuple(steps)


def _graph_load(steps: Sequence[LoadStep]) -> dict[Any, Any]:
    return {step.attribute: _graph_load(step.children) for step in steps}


def _condition(
    info: ModelInfo, item: tuple[str, str, bool | None]
) -> ColumnElement[Any]:
    name, op, flag = item
    column = info.column(name)
    if op == "isnull":
        return column.is_(None) if flag else column.is_not(None)
    bind = f"w__{name}"
    if op == "in":
        return any_of(column, bind)
    marker = bindparam(bind, type_=column.type)
    if op == "eq":
        return column == marker
    if op == "ne":
        return column != marker
    if op == "gt":
        return column > marker
    if op == "ge":
        return column >= marker
    if op == "lt":
        return column < marker
    if op == "le":
        return column <= marker
    raise ValueError(
        f"unknown operator {op!r} (one of {sorted(OPS)} or plain equality)"
    )


def conditions(info: ModelInfo, shape: WhereShape) -> list[ColumnElement[Any]]:
    """The ``WHERE`` terms of a where shape (ANDed)."""
    return [_condition(info, item) for item in shape]


def _ordering(info: ModelInfo, order: tuple[str, ...]) -> list[ColumnElement[Any]]:
    terms = []
    seen: set[str] = set()
    for item in order:
        if not isinstance(item, str):
            raise ValueError(f"order_by takes column names, got {item!r}")  # noqa: TRY004
        descending = item.startswith("-")
        name = item[1:] if descending else item
        column = info.column(name)
        terms.append(column.desc() if descending else column.asc())
        seen.add(name)
    terms.extend(column for column in info.pk_columns if column.key not in seen)
    return terms


class FindPlan:
    """A prepared ``find`` / ``find_json`` / ``get``: the statement (a prepared query,
    or a prepared graph when relationships are loaded), the function that turns its
    reply into records and the JSON layout of those records. ``spec`` is how the
    engine renders ``find_json`` itself (see :func:`json_spec`): ``None`` until the
    first reply has shown the result columns, ``b""`` when the engine cannot."""

    __slots__ = (
        "decode",
        "info",
        "json",
        "limited",
        "offsetted",
        "query",
        "spec",
        "steps",
    )

    def __init__(
        self,
        query: Any,
        decode: Any,
        info: ModelInfo,
        json: JsonNode | None,
        limited: bool,
        offsetted: bool,
        steps: Sequence[LoadStep] = (),
    ) -> None:
        self.query = query
        self.decode = decode
        self.info = info
        self.json = json
        self.limited = limited
        self.offsetted = offsetted
        self.steps = steps
        self.spec: bytes | None = None


def build_find(
    db: FastDB,
    info: ModelInfo,
    where: WhereShape,
    order: tuple[str, ...] | None,
    limited: bool,
    offsetted: bool,
    columns: tuple[str, ...] | None,
    load: tuple[Any, ...],
) -> FindPlan:
    terms = conditions(info, where)
    ordering = _ordering(info, order or ())
    steps = resolve_load(info, load) if columns is None else ()
    if columns is not None:
        statement = select(*[info.column(name) for name in columns])
    else:
        statement = select(info.model)
    if steps and offsetted:
        # the graph planner cannot reduce an OFFSET: select the page's keys in a subquery
        page = select(*info.pk_columns).where(*terms).order_by(*ordering)
        if limited:
            page = page.limit(bindparam(LIMIT, type_=BigInteger))
        page = page.offset(bindparam(OFFSET, type_=BigInteger))
        keys = (
            info.pk_columns[0]
            if len(info.pk_columns) == 1
            else tuple_(*info.pk_columns)
        )
        statement = statement.where(keys.in_(page)).order_by(*ordering)
    else:
        statement = statement.where(*terms).order_by(*ordering)
        if limited:
            statement = statement.limit(bindparam(LIMIT, type_=BigInteger))
        if offsetted:
            statement = statement.offset(bindparam(OFFSET, type_=BigInteger))
    if steps:
        query: Any = prepare_graph(
            db,
            statement,
            _graph_load(steps),
            record_class=record_class,
            order_by_key=True,
        )
        decode = query._assemble
    else:
        query = PreparedQuery(
            db, statement, record_class=named(info.name), native=True
        )
        decode = query._decode_records
    json = JsonNode(info, steps) if columns is None else None
    return FindPlan(query, decode, info, json, limited, offsetted, steps)


_FLOAT_OIDS = (700, 701)  # float4, float8
_FLOAT_ARRAYS = (1021, 1022)  # float4[], float8[]


def _passes_through(query: Any, info: ModelInfo) -> bool:
    """Whether the Python side leaves every value of this prepared query's result as
    the engine would render it. The result processors that may exist are: an enum's
    (the member and back to its label is the label the database sent), a float's on a
    float column (the float itself) and an array's whose element type has none (the
    list itself, nested as the dimensions are)."""
    layout = query._layout
    if layout is None:
        return False
    names = info.names
    for i, proc, _ in layout.passes:
        if i >= len(names):
            return False
        name = names[i]
        if name in info.labels:
            continue
        oid = layout.columns[i].get("oid")
        if proc is processors.to_float and oid in _FLOAT_OIDS:
            continue
        type_ = info.by_name[name].type
        if isinstance(type_, ARRAY) and not type_.as_tuple:
            try:
                item = type_.item_type._cached_result_processor(query._dialect, oid)
            except Exception:  # noqa: BLE001 - a type without a processor of its own
                return False
            if item is None or (item is processors.to_float and oid in _FLOAT_ARRAYS):
                continue
        return False
    return True


def json_spec(plan: FindPlan) -> bytes:
    """The spec the engine renders ``find_json`` by (``b""`` when it cannot): per
    statement the column names, the positions of the key columns that attach its rows
    to the statement above (``own``) and of the keys its relationships hang on
    (``local``). Built once the first reply has shown the result columns."""
    query = plan.query
    if not plan.steps:
        if not _passes_through(query, plan.info):
            return b""
        nodes: dict[int, Any] = {
            0: {"keys": list(plan.info.names), "own": [], "kind": 0, "rels": []}
        }
    else:
        nodes = {}
        if not _graph_spec(query, 0, plan.info, plan.steps, nodes):
            return b""
    return json.dumps(
        {"nodes": [nodes[i] for i in range(len(nodes))]}, separators=(",", ":")
    ).encode("utf-8")


def _graph_spec(
    graph: Any,
    index: int,
    info: ModelInfo,
    steps: Sequence[LoadStep],
    out: dict[int, Any],
) -> bool:
    node = graph._nodes[index]
    if node.ncols != len(info.names) or not _passes_through(node.query, info):
        return False
    rels = []
    for step, rel in zip(steps, node.rels, strict=True):
        rels.append(
            {
                "name": step.name,
                "child": rel.child,
                "local": list(rel.local),
                "many": bool(step.uselist),
            }
        )
        if not _graph_spec(graph, rel.child, step.info, step.children, out):
            return False
    out[index] = {
        "keys": list(info.names),
        "own": list(node.own or ()),
        "kind": node.kind,
        "rels": rels,
    }
    return True


class CountPlan:
    __slots__ = ("query",)

    def __init__(self, query: PreparedQuery) -> None:
        self.query = query


def build_count(db: FastDB, info: ModelInfo, where: WhereShape) -> CountPlan:
    statement = (
        select(func.count()).select_from(info.table).where(*conditions(info, where))
    )
    query = PreparedQuery(db, statement)
    query._sig = 0  # the count is read from the reply as it is: no columns to name
    return CountPlan(query)
