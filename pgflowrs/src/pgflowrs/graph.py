"""pgflowrs.graph: a read and its relationships in ONE round trip.

The N+1 problem has two cures in SQLAlchemy: ``selectinload`` (one statement per
relationship, run after the parent rows are known: a round trip each) and a lazy
loop (one per parent). Both wait for the parent rows because the child query is
built from their keys. :func:`prepare_graph` plans the whole read at prepare time
so that nothing waits: the child statement is derived from the PARENT STATEMENT, not
from its result, and every statement of the graph goes down the connection in one
pipelined flight (:meth:`pgflowrs.asyncapi.AsyncConnection.pipeline`)::

    from sqlalchemy import bindparam, select
    from pgflowrs.graph import prepare_graph

    q = prepare_graph(
        db,                                  # a FastDB or a pgflowrs engine, as for prepare()
        select(Parent).where(Parent.active == bindparam("a")).order_by(Parent.id).limit(50),
        load={Parent.children: {Child.tags: {}}},       # nested loads
    )
    parents = await q.all(a=True)            # 3 statements, one round trip
    parents[0].children[0].tags              # records, attached by relationship key

How the statements are derived
------------------------------

For every relationship in ``load`` the mapper gives the join columns
(``local_remote_pairs``), the target, the ordering and whether it is a list. The
statement that loads the related rows is the parent statement reduced to the key
columns, used as a subquery::

    SELECT child.* FROM child
    WHERE child.parent_id IN (SELECT parent.id FROM parent WHERE parent.active = :a
                              ORDER BY parent.id LIMIT 50)
    ORDER BY <the relationship's order_by>

(many-to-one: ``SELECT parent.* WHERE parent.id IN (SELECT child.parent_id ...)``;
many-to-many joins through the secondary table and also returns its parent key
columns; composite keys use row-value ``IN``). Bind parameters are shared: ``a=True``
fills every statement; ``param_1`` (the LIMIT) and literals keep their names. A nested
relationship reduces the statement of the level above in turn, so a graph of
``n`` relationships is ``n + 1`` statements in the same flight, whatever the depth.

Grouping is done in Python with dictionaries keyed by the key tuple (the key itself
when it is one column) and the related records are attached to the parent record
under the relationship's key. The record class of a loaded entity is generated: the
statement's columns, then one field per loaded relationship (in ``load`` order): a
list of records (empty when there are none) or a record / ``None``.

What is loaded equals what ``selectinload`` loads for the same statement: the same
rows, the same values (the type processors are those of ``prepare``), children in the
relationship's ``order_by`` and otherwise in the order the database returns them,
``None`` for an absent many-to-one/one-to-one, ``[]`` for an absent collection (a new
list per parent). A many-to-one by primary key keeps the one row of its key; any other
many-to-one, and a one-to-one over a key with several rows, keep the first row in the
relationship's order and warn as ``selectinload`` does (``SAWarning``: "Multiple rows
returned with uselist=False"). The
differential tests in ``tests/test_graph.py`` compare both on one-to-many,
many-to-one, one-to-one, many-to-many, nested and composite-key graphs.

Calls
-----

``await q.all(**params)``, ``first``, ``one`` and ``one_or_none`` (the last two raise
``NoResultFound`` / ``MultipleResultsFound``), as for a prepared query; a missing or
unknown parameter raises the same errors. ``first`` still loads the whole graph (it is
the same statements; add ``.limit(1)`` to the parent statement to load one).
``q.statements`` is the SQL of the flight, in order.

What is accepted
----------------

The parent statement is ``select(Entity)`` (one mapped entity or ``aliased()`` of it)
with ``where``, ``order_by`` and ``limit`` only: it is reduced to its key columns for the
subquery, which is safe for those and not for joins (rows multiply), ``group_by`` /
``having`` / ``distinct`` (the keys are not the rows), ``offset``, row locks, loader
options or ``select_from``. Those raise ``ArgumentError`` at prepare time; filter by a
related row with ``Parent.owner.has(...)`` / ``in_(select(...))`` instead of a join.
A ``limit`` needs an ``order_by``; when it does not cover the entity's primary key
the primary key is appended to it (in the parent statement and in every subquery,
so they pick the same rows when sort keys tie). An expanding ``in_()`` or
``literal_execute`` parameter cannot be prepared (as for ``prepare``). A relationship
whose ``primaryjoin`` is not a conjunction of column equalities (extra criteria, a
function, a bind), a ``secondary`` that is not a ``Table``, a ``dynamic`` /
``write_only`` loader, or a many-to-one with ``uselist=True`` raises
``ArgumentError``. Self-referential relationships work. Every key column must be
loaded by the statement (a deferred one is not).

Connections, errors, cancellation
---------------------------------

One call takes one connection of the pool for the flight, exactly like a prepared
query. A failing statement raises SQLAlchemy's ``DBAPIError`` subclass for THAT statement
(the server skips the rest of the flight; ``PipelineAborted`` is never raised), and the
connection returns to the pool; a lost connection is dropped. A cancelled call leaves
the connection to drain before the pool hands it out again.

Differences from ``selectinload``
---------------------------------

* One statement per relationship however many parents (``selectinload`` chunks at 500).
* The statements are separate statements of one implicit transaction: under READ
  COMMITTED each sees the data committed when it starts, as ``selectinload``'s do. A
  write that commits between them can show a parent without a child that appeared a
  moment later, and, for a ``limit`` over a column that changes, make a subquery pick
  other rows than the parent statement did. Use a REPEATABLE READ connection where that
  matters.
* The target's own columns only: a polymorphic target (joined or single-table
  inheritance) loads its base class's columns, not its subclasses' extra columns, and
  an entity's ``deferred`` columns are not loaded.
* Records, not instances: no identity map (the same child row under two parents is two
  equal records), no lazy loading, nothing to expire. A relationship key that is not an
  identifier, or starts with an underscore, is renamed ``_<position>`` as in ``prepare``.
* Engine events are not replayed (as for ``prepare``); reads only.
"""

from __future__ import annotations

import gc
import warnings
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from itertools import repeat
from typing import Any

from sqlalchemy import Table, and_, select, tuple_
from sqlalchemy import exc as sa_exc
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.sql import operators
from sqlalchemy.sql.elements import (
    BinaryExpression,
    BooleanClauseList,
    ColumnClause,
    UnaryExpression,
)
from sqlalchemy.sql.selectable import Select

from . import dbapi
from .asyncapi import _pipeline_error, _sql_json
from .prepared import _COLUMNAR, PreparedQuery, _entity_name, _not_one, _record_class

__all__ = ["PreparedGraph", "prepare_graph"]

_NEW_RECORD: Any = tuple.__new__

_MANY = 0  # a collection: every row, grouped by key
_FIRST = 1  # one-to-one (uselist=False): the first row of the key
_LAST = 2  # many-to-one: the last row of the key (selectinload keeps the last)

_UNSUPPORTED_PARENT = (
    ("_setup_joins", "a join"),
    ("_from_obj", "select_from()"),
    ("_group_by_clauses", "group_by()"),
    ("_having_criteria", "having()"),
    ("_distinct", "distinct()"),
    ("_distinct_on", "distinct(on)"),
    ("_offset_clause", "offset()"),
    ("_fetch_clause", "fetch()"),
    ("_for_update_arg", "a row lock (with_for_update())"),
    ("_with_options", "loader options (options())"),
    ("_prefixes", "prefixes"),
    ("_suffixes", "suffixes"),
    ("_hints", "hints"),
    ("_statement_hints", "hints"),
)


class _Rel:
    """One loaded relationship of a node: where its rows are and how to attach them."""

    __slots__ = ("child", "copy", "key", "local", "uselist")

    def __init__(
        self,
        key: str,
        child: int,
        local: tuple[int, ...],
        uselist: bool,
        copy: bool,
    ) -> None:
        self.key = key
        self.child = child
        self.local = local
        self.uselist = uselist
        self.copy = copy


class _Node:
    """One statement of the flight and the records it produces."""

    __slots__ = (
        "describe",
        "kind",
        "ncols",
        "nkeys",
        "own",
        "query",
        "record",
        "rels",
        "renames",
        "same_params",
    )

    def __init__(self, query: PreparedQuery) -> None:
        # a node's rows are always assembled from columns: the engine sends columns
        # whatever the row count
        query._cols_rows = 0
        query._sig = 1 | _COLUMNAR
        self.query = query
        self.rels: list[_Rel] = []
        self.own: tuple[int, ...] | None = None
        self.kind = _MANY
        self.ncols = 0
        self.nkeys = 0
        self.record: type = tuple
        self.renames: dict[str, str] = {}
        self.same_params = False
        self.describe = ""


def _bind_names(query: PreparedQuery) -> dict[str, str]:
    """The compiled name of every bind parameter of the query's statement by the
    parameter's key (a bind keeps its key when SQLAlchemy copies the statement,
    but not its name: the names depend on the statement around it)."""
    compiled = query._statement._compile_w_cache(
        query._dialect,
        compiled_cache=None,
        column_keys=[],
        for_executemany=False,
        schema_translate_map=None,
        linting=0,
    )[0]
    return {bind.key: name for bind, name in compiled.bind_names.items()}


def _equalities(expr: Any) -> list[tuple[Any, Any]] | None:
    """The ``(a, b)`` column pairs of ``a = b AND ...``, or None if the join
    condition is anything else."""
    if isinstance(expr, BooleanClauseList):
        if expr.operator is not operators.and_:
            return None
        out: list[tuple[Any, Any]] = []
        for clause in expr.clauses:
            part = _equalities(clause)
            if part is None:
                return None
            out.extend(part)
        return out
    if isinstance(expr, BinaryExpression) and expr.operator is operators.eq:
        left, right = expr.left, expr.right
        if isinstance(left, ColumnClause) and isinstance(right, ColumnClause):
            return [(left._deannotate(), right._deannotate())]
    return None


def _same_pairs(expr: Any, pairs: Sequence[tuple[Any, Any]]) -> bool:
    found = _equalities(expr)
    if found is None:
        return False
    want = sorted(tuple(sorted((id(a), id(b)))) for a, b in pairs)
    return sorted(tuple(sorted((id(a), id(b)))) for a, b in found) == want


def _entity_of(statement: Any) -> Any:
    """The inspected entity (mapper or aliased insp) of ``select(Entity)``."""
    raw = getattr(statement, "_raw_columns", ())
    if (
        len(raw) == 1
        and not getattr(raw[0], "_is_column_element", True)
        and statement._propagate_attrs.get("compile_state_plugin") == "orm"
    ):
        entity = getattr(raw[0], "_annotations", {}).get("parententity")
        if entity is not None:
            return entity
    raise sa_exc.ArgumentError(
        "prepare_graph() needs select(Entity): one mapped class (or aliased()) as the "
        "only selected thing, so that its relationships can be loaded"
    )


def _attr(insp: Any, column: Any, what: str) -> Any:
    """The entity's attribute that maps ``column`` (what a subquery selects or an
    ``IN`` compares)."""
    try:
        prop = insp.mapper._columntoproperty[column]
    except sa_exc.InvalidRequestError:
        raise sa_exc.ArgumentError(
            f"{what}: column {column} is not mapped by {insp.mapper.class_.__name__}"
        ) from None
    return getattr(insp.entity, prop.key)


def _position(query: PreparedQuery, column: Any, what: str) -> int:
    """Where ``column`` is in the rows of the query (a deferred column is not)."""
    for i, entry in enumerate(query._result_columns or ()):
        if column in getattr(entry.objects[0], "base_columns", ()):
            return i
    raise sa_exc.ArgumentError(
        f"{what}: column {column} is not loaded by the statement (a deferred or "
        "excluded column cannot be used to attach related rows)"
    )


def _key_column(columns: Sequence[Sequence[Any]], positions: Sequence[int]) -> Any:
    """The key of every row: the column itself for a one-column key, else tuples."""
    if len(positions) == 1:
        return columns[positions[0]]
    return list(zip(*[columns[position] for position in positions]))


def _check_parent(statement: Any) -> None:
    if not isinstance(statement, Select):
        raise sa_exc.ArgumentError(
            "prepare_graph() needs a select() statement of one mapped entity"
        )
    for name, label in _UNSUPPORTED_PARENT:
        value = getattr(statement, name, None)
        if (
            value is not None
            and value is not False
            and not (hasattr(value, "__len__") and len(value) == 0)
        ):
            raise sa_exc.ArgumentError(
                f"prepare_graph() cannot reduce a statement with {label} to its key "
                "columns for the related-row subqueries; filter with where(), "
                "e.g. Parent.owner.has(...) or Parent.id.in_(select(...)), instead"
            )


def _order_covers(statement: Any, columns: Sequence[Any]) -> bool:
    seen: set[Any] = set()
    for clause in statement._order_by_clauses:
        while isinstance(clause, UnaryExpression) and clause.modifier is not None:
            clause = clause.element
        seen.update(getattr(clause, "base_columns", ()))
    return all(column in seen for column in columns)


class _Planner:
    """Walks ``load`` and builds the nodes (statements) of the flight in
    pre-order: every node's children come after it."""

    def __init__(
        self,
        db_or_engine: Any,
        record_class: Callable[[str, Sequence[Any]], type] | None,
        order_by_key: bool,
    ) -> None:
        self.db = db_or_engine
        self.record_class = record_class
        self.order_by_key = order_by_key
        self.nodes: list[_Node] = []
        self.root_names: dict[str, str] = {}

    def add(self, statement: Any) -> tuple[int, _Node]:
        node = _Node(PreparedQuery(self.db, statement, record_class=self.record_class))
        node.describe = node.query.sql
        self.nodes.append(node)
        return len(self.nodes) - 1, node

    def plan(self, statement: Any, load: Mapping[Any, Any] | None) -> None:
        _check_parent(statement)
        insp = _entity_of(statement)
        mapper = insp.mapper
        limited = statement._limit_clause is not None
        if limited:
            if not statement._order_by_clauses:
                raise sa_exc.ArgumentError(
                    "prepare_graph(): a statement with limit() needs an order_by(), "
                    "or the related-row subqueries would pick other parents than the "
                    "statement does"
                )
            if not _order_covers(statement, mapper.primary_key):
                statement = statement.order_by(
                    *[
                        _attr(insp, column, "primary key")
                        for column in mapper.primary_key
                    ]
                )
        root_index, root = self.add(statement)
        root.ncols = len(root.query._result_keys or ())
        self.root_names = _bind_names(root.query)
        self._finish(root_index, root, statement, insp, load or {}, limited)

    def _finish(
        self,
        index: int,
        node: _Node,
        statement: Any,
        insp: Any,
        load: Mapping[Any, Any],
        keep_order: bool,
    ) -> None:
        mapper = insp.mapper
        keys = list(node.query._result_keys or ())[: node.ncols]
        names: list[str] = []
        for attribute, sub in load.items():
            prop = self._relationship(attribute, mapper)
            child_index = self._child(index, node, statement, insp, prop, keep_order)
            names.append(prop.key)
            if prop.key in keys:
                raise sa_exc.ArgumentError(
                    f"relationship {prop} clashes with the column named {prop.key!r} "
                    "of the same statement"
                )
            child = self.nodes[child_index]
            child_statement = child.query._statement
            self._finish(
                child_index,
                child,
                child_statement,
                sa_inspect(prop.mapper.class_),
                sub or {},
                False,
            )
        node.nkeys = len(keys) + len(names)
        name = _entity_name(select(mapper.class_))
        factory = self.record_class or _record_class
        if names and getattr(factory, "nested", False):
            # a factory that declares `nested` takes the number of relationship fields
            node.record = factory(name, keys + names, len(names))  # type: ignore[call-arg]
        else:
            node.record = factory(name, keys + names)

    def _relationship(self, attribute: Any, mapper: Any) -> Any:
        prop = getattr(attribute, "property", attribute)
        if not hasattr(prop, "local_remote_pairs") or not hasattr(prop, "direction"):
            raise sa_exc.ArgumentError(
                f"load keys are relationship attributes (Parent.children); got {attribute!r}"
            )
        if not mapper.isa(prop.parent):
            raise sa_exc.ArgumentError(
                f"{prop} is not a relationship of {mapper.class_.__name__}"
            )
        if prop.lazy in ("dynamic", "write_only"):
            raise sa_exc.ArgumentError(
                f"{prop} is a {prop.lazy} relationship; it holds no loaded collection"
            )
        return prop

    def _child(
        self,
        index: int,
        node: _Node,
        statement: Any,
        insp: Any,
        prop: Any,
        keep_order: bool,
    ) -> int:
        direction = prop.direction.name
        target = prop.mapper
        tcls = target.class_
        tinsp = sa_inspect(tcls)
        if direction == "MANYTOONE" and prop.uselist:
            raise sa_exc.ArgumentError(
                f"{prop}: a many-to-one relationship with uselist=True is not supported"
            )
        if direction == "MANYTOMANY":
            secondary = prop.secondary
            if not isinstance(secondary, Table):
                raise sa_exc.ArgumentError(f"{prop}: the secondary must be a Table")
            if not (
                _same_pairs(prop.primaryjoin, prop.synchronize_pairs)
                and _same_pairs(prop.secondaryjoin, prop.secondary_synchronize_pairs)
            ):
                raise sa_exc.ArgumentError(
                    f"{prop}: only join conditions that are plain column equalities "
                    "can be planned"
                )
            local = [parent for parent, _ in prop.synchronize_pairs]
            via = [sec for _, sec in prop.synchronize_pairs]
            to_child = prop.secondary_synchronize_pairs
        else:
            if not _same_pairs(prop.primaryjoin, prop.local_remote_pairs):
                raise sa_exc.ArgumentError(
                    f"{prop}: its primaryjoin is not a plain column equality "
                    "(extra criteria, functions and binds cannot be planned); "
                    "only `parent.col == child.col [AND ...]` joins are supported"
                )
            local = [l for l, _ in prop.local_remote_pairs]
            remote = [r for _, r in prop.local_remote_pairs]
        what = str(prop)
        sub = statement.order_by(None) if not keep_order else statement
        reduced = sub.with_only_columns(
            *[_attr(insp, column, what) for column in local]
        ).correlate(None)
        n_extra = 0
        # selectinload's many-to-one by primary key is a `get`: one row per key, no
        # ordering; any other many-to-one is loaded as a collection of which it
        # keeps the first row (and warns when there is more than one)
        by_key = direction == "MANYTOONE" and {*remote} == {*target.primary_key}
        if direction == "MANYTOMANY":
            child_stmt = (
                select(tcls, *via)
                .select_from(tcls)
                .join(
                    secondary,
                    and_(*[_attr(tinsp, c, what) == s for c, s in to_child]),
                )
                .where(_in([*via], reduced))
            )
            n_extra = len(via)
        else:
            child_stmt = select(tcls).where(
                _in([_attr(tinsp, column, what) for column in remote], reduced)
            )
        if not by_key and (prop.order_by or self.order_by_key):
            order = list(prop.order_by or ())
            if self.order_by_key:
                order += [_attr(tinsp, c, what) for c in target.primary_key]
            child_stmt = child_stmt.order_by(*order)
        try:
            child_index, child = self.add(child_stmt)
        except sa_exc.ArgumentError as error:
            raise sa_exc.ArgumentError(f"{prop} cannot be planned: {error}") from error
        total = len(child.query._result_keys or ())
        child.ncols = total - n_extra
        if direction == "MANYTOMANY":
            own_positions = list(range(child.ncols, total))
        else:
            own_positions = [_position(child.query, r, what) for r in remote]
        child.own = tuple(own_positions)
        if by_key:
            child.kind = _LAST
        elif not prop.uselist:
            child.kind = _FIRST
        else:
            child.kind = _MANY
        local_positions = [_position(node.query, column, what) for column in local]
        mapper = insp.mapper
        unique = {c for c in local} >= set(mapper.primary_key)
        node.rels.append(
            _Rel(
                prop.key,
                child_index,
                tuple(local_positions),
                prop.uselist,
                copy=bool(prop.uselist) and not unique,
            )
        )
        child.describe = what
        names = _bind_names(child.query)
        mapping = {
            root_name: names[key]
            for key, root_name in self.root_names.items()
            if key in names
        }
        child.renames = mapping
        return child_index


def _in(columns: Sequence[Any], subquery: Any) -> Any:
    left = columns[0] if len(columns) == 1 else tuple_(*columns)
    return left.in_(subquery)


class PreparedGraph:
    """A read and its relationships, planned once; see the module docstring.
    Made by :func:`prepare_graph`."""

    def __init__(
        self,
        db_or_engine: Any,
        statement: Any,
        load: Mapping[Any, Any] | None,
        record_class: Callable[[str, Sequence[Any]], type] | None = None,
        order_by_key: bool = False,
    ) -> None:
        planner = _Planner(db_or_engine, record_class, order_by_key)
        planner.plan(statement, load)
        self._nodes = planner.nodes
        self._root = planner.nodes[0].query
        root_names = planner.root_names
        self._known = frozenset(root_names.values())
        for node in self._nodes:
            node.same_params = node is self._nodes[0] or all(
                node.renames.get(name) == name for name in self._known
            )
        self._sqls = [node.query.sql for node in self._nodes]
        self._dialect = self._root._dialect

    @property
    def statements(self) -> list[str]:
        """The SQL of the flight (``%(name)s`` placeholders), root first."""
        return list(self._sqls)

    def __repr__(self) -> str:
        return f"<PreparedGraph {len(self._nodes)} statements: {self._sqls[0]!r}...>"

    # -- one call -------------------------------------------------------------

    def _node_params(self, node: _Node, params: Mapping[str, Any]) -> Mapping[str, Any]:
        if node.same_params:
            return params
        renames = node.renames
        return {renames[k]: v for k, v in params.items() if k in renames}

    def _encode(
        self, params: Mapping[str, Any]
    ) -> tuple[bytes, list[Mapping[str, Any]]]:
        if not params.keys() <= self._known:
            extra = sorted(params.keys() - self._known)
            raise TypeError(
                f"unexpected parameter(s) {extra}; this query takes {sorted(self._known)}"
            )
        items: list[bytes] = []
        sent: list[Mapping[str, Any]] = []
        for node in self._nodes:
            node_params = self._node_params(node, params)
            sql, payload = node.query._encode(node_params)
            items.append(
                b"[%b,%b,%d]" % (_sql_json(sql), payload or b"null", node.query._sig)
            )
            sent.append(node_params)
        return b"[" + b",".join(items) + b"]", sent

    def _failure(
        self, envelope: dict[str, Any], sent: Sequence[Mapping[str, Any]]
    ) -> Exception | None:
        """The error of the flight, as SQLAlchemy raises it: the failing
        statement's, never an aborted one's."""
        entries = envelope.get("results") or []
        if len(entries) != len(self._nodes):
            return self._root._wrap(
                dbapi.InterfaceError(
                    f"the flight answered {len(entries)} of {len(self._nodes)} statements"
                ),
                sent[0],
            )
        skipped: dict[str, Any] | None = None
        for node, entry, node_params in zip(self._nodes, entries, sent):
            error = entry.get("error")
            if error is None:
                continue
            if error.get("aborted"):
                skipped = skipped or error
                continue
            return node.query._wrap(_pipeline_error(error), node_params)
        sync_error = envelope.get("sync_error")
        if sync_error is not None:
            return self._root._wrap(_pipeline_error(sync_error), sent[0])
        if skipped is not None:  # the server skipped statements without saying why
            return self._root._wrap(
                dbapi.OperationalError(str(skipped.get("message") or "flight aborted")),
                sent[0],
            )
        return None

    async def _run(self, params: Mapping[str, Any], spec: bytes | None = None) -> Any:
        payload, sent = self._encode(params)
        root = self._root
        pool = root._pool()
        conn = pool._take()
        if conn is None:
            conn = await pool._acquire_conn()
        state = conn._state
        broken = False
        failure: Exception | None = None
        envelope: dict[str, Any] | None = None
        try:
            if spec is None:
                envelope = await state.execute_pipeline_payload(payload, self._sqls)
            else:
                envelope = await state.execute_pipeline_payload(
                    payload, self._sqls, spec
                )
            if envelope.__class__ is bytes:
                return envelope
            if spec is not None and envelope.get("json_unsupported"):
                return None
            failure = self._failure(envelope, sent)
            if failure is not None:
                orig = getattr(failure, "orig", None)
                broken = orig is not None and self._dialect.is_disconnect(
                    orig, None, None
                )
        except dbapi.Error as error:
            broken = self._dialect.is_disconnect(error, None, None)
            raise root._wrap(error, sent[0]) from error
        finally:
            if broken or state.in_transaction:
                await pool.give_back(conn, broken)
            else:
                pool.release(conn)
        if failure is not None:
            raise failure
        assert envelope is not None
        return envelope["results"]

    async def _run_on(
        self, conn: Any, params: Mapping[str, Any], spec: bytes | None = None
    ) -> Any:
        """The flight on ``conn`` (a pgflowrs ``AsyncConnection`` the caller owns:
        its open transaction is joined); the entries of the reply."""
        payload, sent = self._encode(params)
        try:
            state = conn._state_for_call()
            if spec is None:
                envelope = await state.execute_pipeline_payload(payload, self._sqls)
            else:
                envelope = await state.execute_pipeline_payload(
                    payload, self._sqls, spec
                )
        except dbapi.Error as error:
            raise self._root._wrap(error, sent[0]) from error
        if envelope.__class__ is bytes:
            return envelope
        if spec is not None and envelope.get("json_unsupported"):
            return None
        failure = self._failure(envelope, sent)
        if failure is not None:
            raise failure
        return envelope["results"]

    # -- reply -> records -----------------------------------------------------

    def _assemble(self, entries: Sequence[dict[str, Any]]) -> list[Any]:
        # a burst of container allocations that all live on triggers young-generation
        # collections that free nothing: pause the collector for the burst
        collecting = gc.isenabled()
        if collecting:
            gc.disable()
        try:
            return self._records(entries)
        finally:
            if collecting:
                gc.enable()

    def _records(self, entries: Sequence[dict[str, Any]]) -> list[Any]:
        nodes = self._nodes
        groups: list[dict[Any, Any] | None] = [None] * len(nodes)
        for index in range(len(nodes) - 1, -1, -1):
            node = nodes[index]
            layout, columns, count = node.query._decode_columns(entries[index])
            if layout is not None and len(layout.keys) != len(
                node.query._result_keys or ()
            ):
                raise sa_exc.InvalidRequestError(
                    "the result columns of a prepared graph's statement changed"
                )
            keys: Any = ()
            records: list[Any] = []
            if count:
                if node.own is not None:
                    keys = _key_column(columns, node.own)
                if len(columns) != node.ncols:
                    del columns[node.ncols :]
                for rel in node.rels:
                    found = groups[rel.child]
                    assert found is not None
                    values = map(found.get, _key_column(columns, rel.local))
                    if rel.uselist:
                        if rel.copy:
                            column = [list(v) if v else [] for v in values]
                        else:
                            column = [v or [] for v in values]
                    else:
                        column = list(values)
                    columns.append(column)
                # every row has exactly the record's fields: skip namedtuple._make's check
                records = list(map(_NEW_RECORD, repeat(node.record), zip(*columns)))
            if index == 0:
                return records
            groups[index] = self._group(node, keys, records)
        raise AssertionError("unreachable")  # pragma: no cover

    def _group(
        self, node: _Node, keys: Sequence[Any], records: list[Any]
    ) -> dict[Any, Any]:
        if node.kind == _LAST:
            return dict(zip(keys, records))
        grouped: dict[Any, list[Any]] = {key: [] for key in set(keys)}
        deque(map(list.append, map(grouped.__getitem__, keys), records), maxlen=0)
        if node.kind == _MANY:
            return grouped
        for found in grouped.values():
            if len(found) > 1:
                warnings.warn(
                    f"Multiple rows returned with uselist=False for eagerly-loaded "
                    f"attribute '{node.describe}' ",
                    sa_exc.SAWarning,
                    stacklevel=4,
                )
        return {key: found[0] for key, found in grouped.items()}

    # -- results --------------------------------------------------------------

    async def all(self, /, **params: Any) -> list[Any]:
        """Every parent row as a record with its relationships loaded."""
        return self._assemble(await self._run(params))

    async def first(self, /, **params: Any) -> Any:
        """The first parent record, or ``None``."""
        records = self._assemble(await self._run(params))
        return records[0] if records else None

    async def one(self, /, **params: Any) -> Any:
        """The only parent record; ``NoResultFound`` for none,
        ``MultipleResultsFound`` for more."""
        records = self._assemble(await self._run(params))
        if len(records) != 1:
            raise _not_one(len(records), "one was required")
        return records[0]

    async def one_or_none(self, /, **params: Any) -> Any:
        """The only parent record, ``None`` for none; ``MultipleResultsFound`` for
        more."""
        records = self._assemble(await self._run(params))
        if len(records) > 1:
            raise _not_one(len(records), "one or none was required")
        return records[0] if records else None


def prepare_graph(
    db_or_engine: Any,
    statement: Any,
    load: Mapping[Any, Any] | None = None,
    *,
    record_class: Callable[[str, Sequence[Any]], type] | None = None,
    order_by_key: bool = False,
) -> PreparedGraph:
    """Plan ``statement`` (``select(Entity)``) and the relationships in ``load``
    ({``Entity.rel``: nested load or ``{}``}) as one flight of statements; see the
    module docstring. ``db_or_engine`` is what :func:`pgflowrs.prepared.prepare`
    takes. Raises ``ArgumentError`` for shapes that cannot be planned safely.

    ``record_class(name, keys)`` makes the record class of every entity (default:
    a namedtuple). ``order_by_key`` orders related rows that have no
    ``order_by`` of their own by the target's primary key (and breaks ties of
    one that has by it), instead of leaving them in the database's order."""
    return PreparedGraph(db_or_engine, statement, load, record_class, order_by_key)
