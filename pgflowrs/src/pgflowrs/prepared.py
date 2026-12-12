"""pgflowrs.prepared: prepared reads with stateless records.

``FastDB`` runs a SQLAlchemy statement without the greenlet bridge, but every call
still builds the statement, its cache key and its coercions, and builds a
SQLAlchemy ``Result`` of ``Row`` objects. When the same statement runs many times
(a primary key lookup, a list page, the child query of a loop) none of that varies.
:func:`prepare` does it once::

    from sqlalchemy import bindparam, select
    from pgflowrs.fast import FastDB
    from pgflowrs.prepared import prepare

    db = FastDB.from_engine(engine)           # or pass the engine itself
    by_id = prepare(db, select(Item).where(Item.id == bindparam("id")))

    item = await by_id.one_or_none(id=42)     # a record: item.id, item.name, ...
    items = await by_id.all(id=42)
    names = await prepare(db, select(Item.name).where(Item.kind == bindparam("k"))).scalars(k="a")

At prepare time the statement is compiled with the engine's dialect (one compile, no
cache), its SQL translated for the driver, the order of its parameters and their
bind processors fixed, and the SQL checked to be a plain read. On the first
execution the result columns are known and the row decoder is generated: the
driver's per-type decoding plus exactly the SQLAlchemy result processors the column
types have (an ``Enum`` to its member, a ``Numeric`` to ``Decimal``...), nothing for
the columns that need none. A call then does a dictionary lookup per parameter, one
engine round trip, and builds the records; it never touches the statement, the
compiler, a cache key, a ``Result`` or a ``Row``.

Several queries in one round trip
---------------------------------

``await run_pipelined(session, [(q1, {"id": 1}), (q2, {})])`` sends the prepared queries
back to back on the session's own connection (so they see its uncommitted writes) and
returns each one's records after one round trip. ``any_of(column, "ids")`` is
``column = ANY(:ids)`` with the values bound as one array, which keeps the SQL text
fixed so the statement can be prepared.

Calls
-----

``await q.all(**params)``, ``first``, ``one``, ``one_or_none`` (the last two raise
SQLAlchemy's ``NoResultFound`` / ``MultipleResultsFound``), ``scalar`` (first column
of the first row, ``None`` for no row), ``scalar_one``, ``scalar_one_or_none``,
``scalars`` (a list of first columns) and ``mappings`` (a list of dicts). They
return plain lists and records, not ``Result`` objects. Parameters are the
statement's bind names as keyword arguments: ``bindparam("id")`` is ``id=...``; a
literal in the statement (``.limit(20)``, ``col == 5``) is a bind named like
``param_1`` / ``id_1`` that keeps its value and may be overridden by name. A missing
required parameter raises ``InvalidRequestError`` (as SQLAlchemy does) and an
unknown name raises ``TypeError``.

Records
-------

A row is an instance of a ``namedtuple`` class made once per prepared query: values
by position (``row[0]``, unpacking) and by attribute (``row.name``; pydantic's
``from_attributes`` reads them). ``select(Model)`` returns the model's columns as a
record named after the model, keyed like the attributes SQLAlchemy would load; no
``InstanceState``, no identity map, no lazy loading, nothing to expire. A column whose key is not a valid identifier, starts
with an underscore or repeats is renamed ``_<position>`` as a namedtuple does
(``mappings()`` keeps the real key).

Values equal what ``FastDB.execute(...).all()`` returns (they come from the same
type processors); the differential tests compare them for the column types the
dialect supports.

Parameters
----------

Bind processors apply as they do through SQLAlchemy: enums by value, ``Uuid``,
``Numeric``, ``JSON``/``JSONB``, arrays (``col == func.any(bindparam("ids",
type_=ARRAY(Integer)))`` takes a list: the way to batch a lookup). Statements whose
parameters are expanded or rendered into the SQL text at execution (``in_()`` with a
list, ``literal_execute=True``) raise ``ArgumentError`` at prepare
time: the SQL would differ per call, so it cannot be prepared. Bind processor errors
raise ``StatementError`` (the ones the driver raises, ``DBAPIError``), as through an
engine.

Errors and connections
----------------------

A database error is raised as SQLAlchemy's ``DBAPIError`` subclass
(``IntegrityError``, ``ProgrammingError``...), after the connection is returned to
the pool (dropped when the error is a disconnect). A cancelled call leaves its
connection to drain before the pool hands it out again; the pool stays usable. Each
call takes one connection of the ``FastDB`` pool for its duration, so concurrent
callers run concurrently on different connections.

Differences from ``FastDB.execute``
-----------------------------------

* Read-only: the same checks (``NotFast`` for DML, locks, ``INTO``, functions with
  side effects), made once at prepare time.
* Engine events (``before_cursor_execute``, ``after_cursor_execute``,
  ``handle_error``) are **not** replayed for prepared queries: that costs a
  stand-in connection and context per call, which is what this layer removes. Use
  ``FastDB.execute`` where those listeners (OpenTelemetry's instrumentation) must see
  the statement.
* Records, not ``Row``: no lookup by column object, no ``row._mapping``, no
  ``Result`` methods beyond the ones above.
* The SQL is fixed: it is compiled with the dialect as it was at prepare time.

Pipelining hook
---------------

``q._request(**params)`` returns ``(sql, payload, decode)`` without running
anything: ``sql`` is the translated statement (bytes) and ``payload`` its JSON
parameters, as ``AsyncConnection``'s state takes them in ``exec_query``; ``decode``
turns the engine's reply envelope into the list of records that ``all()`` returns.
Something that runs several statements on one connection (a pipeline) sends each
request itself and decodes each reply with its own ``decode``.
"""

from __future__ import annotations

import asyncio
import gc
import keyword
from collections import deque, namedtuple
from collections.abc import Callable, Mapping, Sequence
from itertools import repeat
from operator import itemgetter, setitem
from typing import Any

from sqlalchemy import exc as sa_exc
from sqlalchemy import text

from . import dbapi
from ._decode import build_decoders, columns_of, convert_columns, records_of
from ._orjson import orjson as _orjson
from .asyncapi import _columns_info, _statement
from .dbapi import (
    _apply_plan,
    _begin_statement,
    _dump_params,
    _dumps,
    _dumps_with_non_finite,
    _encode_column,
    _merge_aliases,
    _translate_paramstyle,
)
from .fast import FastDB, NotFast, _hide_parameters, _read_only

# meteorjson (or a fixed orjson) when installed, see _orjson.py
_orjson_dumps = None if _orjson is None else _orjson.dumps

# What orjson writes exactly as ``_dumps`` would: other types (floats: NaN, dates,
# Decimal, UUID ...) take the general encoder.
_PLAIN_KINDS = frozenset({int, str, bool, type(None)})

__all__ = ["PreparedQuery", "any_of", "prepare", "run_pipelined"]

_MISSING = object()

# A request's ``known`` word (see ``PreparedQuery._sig``): the engine's columns
# signature (below 2^56) with the columnar-reply request above it: ``_COLUMNAR`` and, from
# ``_COLS_SHIFT``, six bits with the number of rows up to which the engine sends the
# row form (a few rows are cheaper to turn into records from rows; measured crossover
# 5-8 rows whatever the width, so the row decoder's own limit is capped there).
_COLUMNAR = 1 << 62
_COLS_SHIFT = 56
_FIRST_COLS_ROWS = 6
# ``_cols_rows`` of a statement that returns at most one row: its replies are rows (the
# engine holds a columnar request's first rows before it knows whether there are more)
_ROWS_ONLY = -1


class _Layout:
    """What one result shape needs, built on the first reply that has it: the
    driver's decoder plan, the SQLAlchemy result processors that exist, the record
    class."""

    __slots__ = (
        "columns",
        "fast",
        "keys",
        "make",
        "make_native",
        "make_small",
        "native",
        "passes",
        "plan",
        "record",
        "small",
        "small_rows",
        "steps",
        "warm",
    )

    def __init__(
        self,
        columns: list[dict[str, Any]],
        plan: Sequence[Any],
        passes: tuple[tuple[int, Callable[[Any], Any], Any], ...],
        record: type,
        keys: tuple[str, ...],
        make_small: Callable[[], Callable[[list[list[Any]]], list[Any]]] | None,
        steps: tuple[tuple[int, Callable[[Sequence[Any]], Sequence[Any]]], ...],
        make_native: Callable[[int], Any] | None = None,
    ) -> None:
        self.columns = columns
        self.make_native = make_native
        self.native: Any = None
        self.plan = plan
        self.passes = passes
        self.record = record
        self.make = record._make  # type: ignore[attr-defined]
        self.keys = keys
        self.fast = make_small is not None
        self.warm = False
        self.make_small = make_small
        self.small: Callable[[list[list[Any]]], list[Any]] | None = None
        self.steps = steps
        # the row decoder costs per converted cell, the columnar one a fixed price per
        # column: the more columns are converted, the fewer rows the row decoder wins on
        self.small_rows = max(4, 48 // (1 + len(steps)))


class PreparedQuery:
    """A statement compiled once; see the module docstring. Made by
    :func:`prepare`."""

    __slots__ = (
        "_by_sig",
        "_cols_rows",
        "_db",
        "_dialect",
        "_engine",
        "_entity",
        "_groups",
        "_known",
        "_layout",
        "_loop_db",
        "_names",
        "_native",
        "_native_inet",
        "_native_ok",
        "_nreq",
        "_order",
        "_record_factory",
        "_required",
        "_result_columns",
        "_result_keys",
        "_sig",
        "_sql",
        "_sql_text",
        "_statement",
        "_values",
    )

    def __init__(
        self,
        db_or_engine: Any,
        statement: Any,
        *,
        record_class: Callable[[str, Sequence[Any]], type] | None = None,
        writes: bool = False,
        native: bool = False,
    ) -> None:
        if isinstance(db_or_engine, FastDB):
            self._db: FastDB | None = db_or_engine
            self._engine = None
            self._dialect = db_or_engine._dialect
        else:
            engine = getattr(db_or_engine, "sync_engine", db_or_engine)
            dialect = getattr(engine, "dialect", None)
            if dialect is None or "pgflowrs" not in str(
                getattr(engine.url, "drivername", "")
            ):
                raise sa_exc.ArgumentError(
                    "prepare() needs a FastDB or an engine on the pgflowrs driver"
                )
            self._db = None
            self._engine = engine
            self._dialect = dialect
        self._loop_db: tuple[Any, FastDB] | None = None
        self._layout: _Layout | None = None
        # The engine names a reply's columns by a signature (``_sig`` is the latest
        # it sent, 1 until one came) and leaves them out when it equals the one the
        # request carries: the layouts built so far by signature.
        self._sig = 1 | _COLUMNAR | (_FIRST_COLS_ROWS << _COLS_SHIFT)
        # the row count up to which a reply comes as rows, not columns (``None``: the
        # layout's row decoder limit, at most ``_FIRST_COLS_ROWS``)
        self._cols_rows: int | None = None
        self._by_sig: dict[int, _Layout] = {}
        self._native_inet = True
        # ``native``: the caller reads this statement's replies only through
        # ``_decode_records``, so the connection may hand records over built by the
        # native builder (``_native``, once a reply has told the shape's signature)
        self._native_ok = native
        self._native: Any = None
        self._record_factory = record_class or _record_class
        if isinstance(statement, str):
            statement = text(statement)
        if getattr(statement, "is_dml", False) and not writes:
            raise NotFast("prepared queries are reads; use a session for DML")
        self._statement = statement
        self._compile(statement, writes)

    # -- prepare time -----------------------------------------------------------

    def _compile(self, statement: Any, writes: bool = False) -> None:
        dialect = self._dialect
        compiled = statement._compile_w_cache(
            dialect,
            compiled_cache=None,
            column_keys=[],
            for_executemany=False,
            schema_translate_map=None,
            linting=0,
        )[0]
        if compiled.literal_execute_params or compiled.post_compile_params:
            raise sa_exc.ArgumentError(
                "a prepared query's SQL is fixed, but this statement renders its "
                "parameters into the SQL text at execution (an expanding IN list or "
                "literal_execute); batch with `col == func.any(bindparam('ids', "
                "type_=ARRAY(...)))` instead"
            )
        sql = compiled.string
        if not writes and not _read_only(sql):
            raise NotFast(
                "prepared queries are plain SELECT statements only (no DML, locks "
                "or functions with side effects); use a session for this one"
            )
        translated, order, kind, groups = _statement(sql)
        if kind >= 2:
            raise sa_exc.ArgumentError("positional placeholders cannot be prepared")
        self._sql_text = sql
        self._sql = translated
        self._order = order
        self._groups = groups
        cparams = compiled.construct_params(escape_names=False, _check=False)
        escaped = compiled.escaped_bind_names
        processors = compiled._bind_processors
        by_sql_name: dict[str, tuple[str, Any]] = {}
        required: list[str] = []
        defaults: dict[str, Any] = {}
        for bind, name in compiled.bind_names.items():
            if bind.callable is not None:
                raise sa_exc.ArgumentError(
                    f"bind parameter {name!r} is a callable; it cannot be prepared"
                )
            sql_name = escaped.get(name, name) if escaped else name
            by_sql_name[sql_name] = (name, bind)
            if bind.required:
                required.append(name)
            else:
                defaults[name] = cparams.get(name)
        names: list[str] = []
        for sql_name in order:
            if sql_name not in by_sql_name:
                raise sa_exc.ArgumentError(
                    f"placeholder {sql_name!r} of the compiled SQL has no bind parameter"
                )
            names.append(by_sql_name[sql_name][0])
        self._names = tuple(names)
        self._required = frozenset(n for n in names if n in required)
        self._nreq = len(self._required)
        self._known = frozenset(names)
        fixed = {
            n: processors[n](v) if n in processors else v
            for n, v in defaults.items()
            if n in self._known
        }
        self._values = _generate_encoder(names, self._required, fixed, processors)
        self._result_columns = None
        self._result_keys = None
        self._entity = "Row"
        if compiled._result_columns and not compiled.isplaintext:
            columns = compiled._result_columns
            keys = [column.keyname for column in columns]
            if compiled.statement._propagate_attrs.get("compile_state_plugin") == "orm":
                ormkeys = list(compiled.statement.selected_columns.keys())
                if len(ormkeys) == len(keys):
                    keys = ormkeys
            self._result_columns = columns
            self._result_keys = keys
            self._entity = _entity_name(compiled.statement)

    # -- one call ---------------------------------------------------------------

    def _pool(self) -> Any:
        db = self._db
        if db is not None:
            return db._pool
        loop = asyncio.get_running_loop()
        cached = self._loop_db
        if cached is None or cached[0] is not loop:
            from .session import _db_for

            found = _db_for(self._engine)
            if found is None:
                FastDB.from_engine(self._engine)  # raises the real reason, if it is one
                raise sa_exc.ArgumentError("the engine is not on the pgflowrs driver")
            cached = self._loop_db = (loop, found)
        return cached[1]._pool

    def _encode(self, params: Mapping[str, Any]) -> tuple[bytes, bytes | None]:
        try:
            values = self._values(params)
        except KeyError as exc:
            name = exc.args[0] if exc.args else None
            if name in self._required:
                raise sa_exc.InvalidRequestError(
                    f"A value is required for bind parameter {name!r}"
                ) from None
            raise self._statement_error(params, exc) from exc
        except Exception as exc:
            raise self._statement_error(params, exc) from exc
        if len(params) != self._nreq and not params.keys() <= self._known:
            extra = sorted(params.keys() - self._known)
            raise TypeError(
                f"unexpected parameter(s) {extra}; this query takes {sorted(self._known)}"
            )
        if self._groups:
            return self._encode_merged(values)
        if not self._names:
            return self._sql, None
        if _orjson_dumps is not None and _PLAIN_KINDS.issuperset(map(type, values)):
            try:
                return self._sql, _orjson_dumps(values)
            except TypeError:  # an int beyond 64 bits, a lone surrogate
                pass
        try:
            return self._sql, _dumps(values).encode("utf-8")
        except ValueError:
            return self._sql, _dump_params(values)
        except Exception as exc:
            raise self._statement_error(params, exc) from exc

    def _encode_merged(self, values: list[Any]) -> tuple[bytes, bytes | None]:
        """Binds that carry one cast and one value share a parameter, as the DBAPI's
        ``execute`` does (see ``_merge_aliases``)."""
        named = dict(zip(self._order, values))
        alias = _merge_aliases(self._groups, named)
        if not alias:
            return self._sql, _dump_params(values)
        translated, order = _translate_paramstyle(self._sql_text, alias)
        return translated.encode("utf-8"), _dump_params([named[n] for n in order])

    def _statement_error(self, params: Mapping[str, Any], exc: Exception) -> Exception:
        if isinstance(exc, dbapi.Error):
            return sa_exc.DBAPIError.instance(
                self._sql_text,
                dict(params),
                exc,
                self._dialect.dbapi.Error,
                hide_parameters=self._hides_parameters(),
                dialect=self._dialect,
            )
        return sa_exc.StatementError(
            f"({exc.__class__.__module__}.{exc.__class__.__name__}) {exc}",
            self._sql_text,
            dict(params),
            exc,
            hide_parameters=self._hides_parameters(),
        )

    def _hides_parameters(self) -> bool:
        """The engine's ``hide_parameters`` (of the FastDB's engine when this query was made from a FastDB)."""
        return _hide_parameters(self._engine if self._engine is not None else getattr(self._db, "_engine", None))

    async def _run(self, params: Mapping[str, Any], spec: bytes | None = None) -> Any:
        """Send the statement on a pooled connection; the reply envelope (with
        ``spec``, the engine's rendering of the rows: see ``exec_query_json``)."""
        sql, payload = self._encode(params)
        return await self._through_pool(sql, payload, params, False, spec)

    async def _run_many(self, rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        """An ``executemany``'s single-row INSERT sent with every row as one
        multi-row statement, on a pooled connection; the reply envelope."""
        sql, payload = self._encode_many(rows)
        return await self._through_pool(sql, payload, rows[0], True)

    async def _through_pool(
        self,
        sql: bytes,
        payload: bytes | None,
        params: Mapping[str, Any],
        many: bool,
        spec: bytes | None = None,
    ) -> Any:
        pool = self._pool()
        conn = pool._take()
        if conn is None:
            conn = await pool._acquire_conn()
        state = conn._state
        broken = False
        try:
            return await self._send(state, sql, payload, many, spec)
        except dbapi.Error as error:
            broken = self._dialect.is_disconnect(error, None, None)
            raise self._wrap(error, params) from error
        finally:
            if broken or state.in_transaction:
                await pool.give_back(conn, broken)
            else:
                pool.release(conn)

    async def _run_on(
        self, conn: Any, params: Mapping[str, Any], spec: bytes | None = None
    ) -> Any:
        """Send the statement on ``conn`` (a pgflowrs ``AsyncConnection`` the caller
        owns: its open transaction is joined, a connection that is not in autocommit
        opens one); the reply envelope."""
        sql, payload = self._encode(params)
        try:
            return await self._send(conn._state, sql, payload, False, spec)
        except dbapi.Error as error:
            raise self._wrap(error, params) from error

    async def _run_many_on(
        self, conn: Any, rows: Sequence[Mapping[str, Any]]
    ) -> dict[str, Any]:
        sql, payload = self._encode_many(rows)
        try:
            return await self._send(conn._state, sql, payload, True)
        except dbapi.Error as error:
            raise self._wrap(error, rows[0]) from error

    async def _send(
        self,
        state: Any,
        sql: bytes,
        payload: bytes | None,
        many: bool,
        spec: bytes | None = None,
    ) -> Any:
        if (
            state.rendering is not None
            or state.inflight
            or state._delivered is not None
        ):
            await state.idle()
        begin = state.begin_needed(self._sql_text)
        if begin and (state.readonly is not None or state.deferrable is not None):
            await state.exec_query(
                _begin_statement(state.readonly, state.deferrable), None
            )
            begin = False
        if spec is not None:
            return await state.exec_query_json(sql, payload, begin, spec)
        return await state.exec_query(
            sql, payload, begin, many, self._sig, self._native
        )

    def _encode_many(self, rows: Sequence[Mapping[str, Any]]) -> tuple[bytes, bytes]:
        """The single-row INSERT and the JSON array of parameter columns (one array
        per placeholder) that ``exec_query(..., many=True)`` takes."""
        values = self._values
        try:
            columns = list(zip(*map(values, rows)))
        except KeyError as exc:
            name = exc.args[0] if exc.args else None
            raise sa_exc.InvalidRequestError(
                f"A value is required for bind parameter {name!r}"
            ) from None
        except Exception as exc:
            raise self._statement_error(rows[0], exc) from exc
        encoded = [_encode_column(column) for column in columns]
        try:
            return self._sql, _dumps(encoded).encode("utf-8")
        except ValueError:
            return self._sql, _dumps_with_non_finite(encoded).encode("utf-8")
        except Exception as exc:
            raise self._statement_error(rows[0], exc) from exc

    def _wrap(self, error: BaseException, params: Mapping[str, Any]) -> Exception:
        return sa_exc.DBAPIError.instance(
            self._sql_text,
            dict(params),
            error,  # type: ignore[arg-type]
            self._dialect.dbapi.Error,
            hide_parameters=self._hides_parameters(),
            dialect=self._dialect,
        )

    # -- reply -> rows ----------------------------------------------------------

    def _layout_for(self, columns: list[dict[str, Any]]) -> _Layout:
        description, plan = _columns_info(columns, self._native_inet)
        names = [column[0] for column in description]
        result_columns = self._result_columns
        procs: list[Any] = [None] * len(names)
        types: list[Any] | None = None
        if result_columns is not None and len(result_columns) == len(names):
            keys = self._result_keys
            assert keys is not None
            dialect = self._dialect
            procs = [
                column.type._cached_result_processor(dialect, column_desc[1])
                for column, column_desc in zip(result_columns, description)
            ]
            types = [column.type for column in result_columns]
            record = self._record_factory(self._entity, keys)
        else:
            keys = names
            record = self._record_factory(self._entity, keys)
        passes = tuple(
            (i, proc, itemgetter(i)) for i, proc in enumerate(procs) if proc is not None
        )
        make_small, steps, make_native = build_decoders(
            record,
            len(names),
            plan,
            procs,
            types,
            self._dialect,
            [column[1] for column in description],
        )
        layout = _Layout(
            columns, plan, passes, record, tuple(keys), make_small, steps, make_native
        )
        self._layout = layout
        return layout

    def _layout_of(self, envelope: dict[str, Any]) -> _Layout | None:
        """The layout of the reply's columns (``None`` for a reply with none)."""
        columns = envelope.get("columns")
        sig = envelope.get("sig")
        if columns is None:
            if sig is None:
                return None
            # the engine left the columns out: they are the ones this signature
            # was sent for (a request names only a signature it was answered with)
            layout = self._by_sig[sig]
            if layout.native is None and self._native_ok and layout.make_native:
                # the shape is seen a second time: only now is its decoder worth making
                self._native = layout.native = layout.make_native(sig)
                self._sig = self._request_sig(sig, layout)
            return layout
        if not columns:
            return None
        layout = self._layout
        if layout is None or columns != layout.columns:
            layout = self._layout_for(columns)
        if sig is not None:
            self._by_sig[sig] = layout
            self._native = layout.native
            self._sig = self._request_sig(sig, layout)
        return layout

    def _request_sig(self, sig: int, layout: _Layout) -> int:
        rows = self._cols_rows
        if rows is None:
            rows = min(layout.small_rows, _FIRST_COLS_ROWS)
        elif rows == _ROWS_ONLY:
            return sig
        return sig | _COLUMNAR | (rows << _COLS_SHIFT)

    def _single_row(self) -> None:
        """The statement returns at most one row (a lookup by primary key, a write
        ``RETURNING`` its row): ask the engine for rows only."""
        self._cols_rows = _ROWS_ONLY
        self._sig = 1

    def _rows_of(self, envelope: dict[str, Any]) -> tuple[_Layout | None, list[Any]]:
        """The reply's layout and its rows as the engine sent them (a columnar reply
        is transposed)."""
        layout = self._layout_of(envelope)
        if layout is None:
            return None, []
        cols = envelope.get("cols")
        if cols is not None:
            return layout, list(map(list, zip(*cols)))
        return layout, envelope.get("rows") or []

    def _decode(
        self, envelope: dict[str, Any]
    ) -> tuple[_Layout | None, list[list[Any]]]:
        """The reply's rows with the driver's decoding and the type processors
        applied, and the layout to build records with."""
        layout, rows = self._rows_of(envelope)
        if not rows:
            return layout, []
        plan = layout.plan  # type: ignore[union-attr]
        if plan:
            rows = _apply_plan(rows, plan)
        for i, proc, getter in layout.passes:  # type: ignore[union-attr]
            deque(map(setitem, rows, repeat(i), map(proc, map(getter, rows))), maxlen=0)
        return layout, rows

    def _decode_columns(
        self, envelope: dict[str, Any]
    ) -> tuple[_Layout | None, list[Any], int]:
        """The reply as converted columns (see :mod:`pgflowrs._decode`) and the row
        count; no columns for no rows."""
        layout = self._layout_of(envelope)
        if layout is None:
            return None, [], 0
        cols = envelope.get("cols")
        if cols is not None:
            return layout, convert_columns(cols, layout.steps), len(cols[0])
        rows = envelope.get("rows")
        if not rows:
            return layout, [], 0
        return layout, columns_of(rows, layout.steps), len(rows)

    def _decode_records(self, envelope: dict[str, Any]) -> list[Any]:
        records = envelope.get("records")
        if records is not None:
            return records  # type: ignore[no-any-return]
        cols = envelope.get("cols")
        if cols is not None:
            layout = self._layout_of(envelope)
            # a burst of container allocations that all live on triggers young-generation
            # collections that free nothing: pause the collector for the burst
            collecting = gc.isenabled()
            if collecting:
                gc.disable()
            try:
                converted = convert_columns(cols, layout.steps)  # type: ignore[union-attr]
                if not layout.fast:  # type: ignore[union-attr]
                    return list(map(layout.make, zip(*converted)))  # type: ignore[union-attr]
                return records_of(layout.record, converted)  # type: ignore[union-attr]
            finally:
                if collecting:
                    gc.enable()
        layout, rows = self._rows_of(envelope)
        if not rows:
            return []
        if not layout.fast:  # type: ignore[union-attr]
            layout, rows = self._decode(envelope)
            return list(map(layout.make, rows))  # type: ignore[union-attr]
        if len(rows) <= layout.small_rows:  # type: ignore[union-attr]
            small = layout.small  # type: ignore[union-attr]
            if small is None and layout.warm:  # type: ignore[union-attr]
                small = layout.small = layout.make_small()  # type: ignore[union-attr,misc]
            if small is not None:
                return small(rows)
            # a shape's first small reply takes the columnar path: generating the row
            # decoder costs more than a shape that is seen once ever repays
            layout.warm = True  # type: ignore[union-attr]
            return records_of(layout.record, columns_of(rows, layout.steps))  # type: ignore[union-attr]
        # a burst of container allocations that all live on triggers young-generation
        # collections that free nothing: pause the collector for the burst
        collecting = gc.isenabled()
        if collecting:
            gc.disable()
        try:
            return records_of(layout.record, columns_of(rows, layout.steps))  # type: ignore[union-attr]
        finally:
            if collecting:
                gc.enable()

    # -- the pipelining hook ----------------------------------------------------

    def _request(
        self, **params: Any
    ) -> tuple[bytes, bytes | None, Callable[[dict[str, Any]], list[Any]]]:
        """``(sql, payload, decode)`` for one execution; see the module docstring."""
        sql, payload = self._encode(params)
        return sql, payload, self._decode_records

    # -- results ----------------------------------------------------------------

    async def all(self, /, **params: Any) -> list[Any]:
        """Every row, as records."""
        return self._decode_records(await self._run(params))

    async def first(self, /, **params: Any) -> Any:
        """The first row as a record, or ``None``."""
        records = self._decode_records(await self._run(params))
        return records[0] if records else None

    async def one(self, /, **params: Any) -> Any:
        """The only row; ``NoResultFound`` for none, ``MultipleResultsFound`` for more."""
        records = self._decode_records(await self._run(params))
        if len(records) != 1:
            raise _not_one(len(records), "one was required")
        return records[0]

    async def one_or_none(self, /, **params: Any) -> Any:
        """The only row, ``None`` for none; ``MultipleResultsFound`` for more."""
        records = self._decode_records(await self._run(params))
        if len(records) > 1:
            raise _not_one(len(records), "one or none was required")
        return records[0] if records else None

    async def scalar(self, /, **params: Any) -> Any:
        """The first column of the first row, ``None`` for no row."""
        _, rows = self._decode(await self._run(params))
        return rows[0][0] if rows else None

    async def scalar_one(self, /, **params: Any) -> Any:
        _, rows = self._decode(await self._run(params))
        if len(rows) != 1:
            raise _not_one(len(rows), "one was required")
        return rows[0][0]

    async def scalar_one_or_none(self, /, **params: Any) -> Any:
        _, rows = self._decode(await self._run(params))
        if len(rows) > 1:
            raise _not_one(len(rows), "one or none was required")
        return rows[0][0] if rows else None

    async def scalars(self, /, **params: Any) -> list[Any]:
        """The first column of every row."""
        _, rows = self._decode(await self._run(params))
        return list(map(_FIRST, rows))

    async def mappings(self, /, **params: Any) -> list[dict[str, Any]]:
        """Every row as a dict by column key."""
        layout, rows = self._decode(await self._run(params))
        if not rows:
            return []
        keys = layout.keys  # type: ignore[union-attr]
        return [dict(zip(keys, row)) for row in rows]

    @property
    def sql(self) -> str:
        """The compiled SQL (``%(name)s`` placeholders)."""
        return self._sql_text

    def __repr__(self) -> str:
        return f"<PreparedQuery {self._sql_text!r}>"


_FIRST = itemgetter(0)


def _not_one(found: int, wanted: str) -> Exception:
    if found == 0:
        return sa_exc.NoResultFound("No row was found when one was required")
    return sa_exc.MultipleResultsFound(f"Multiple rows were found when {wanted}")


def _entity_name(statement: Any) -> str:
    """The record class name: the model's, for ``select(Model)``; else ``Row``."""
    raw = getattr(statement, "_raw_columns", ())
    if len(raw) == 1 and not getattr(raw[0], "_is_column_element", True):
        entity = getattr(raw[0], "_annotations", {}).get("parententity")
        cls = getattr(entity, "class_", None)
        if cls is not None and cls.__name__.isidentifier():
            return cls.__name__
    return "Row"


def _record_class(name: str, keys: Sequence[Any]) -> type:
    fields = [
        key
        if isinstance(key, str)
        and key.isidentifier()
        and not key.startswith("_")
        and not keyword.iskeyword(key)
        else f"_{i}"
        for i, key in enumerate(keys)
    ]
    return namedtuple(name, fields, rename=True)  # type: ignore[return-value]


def _generate_encoder(
    names: Sequence[str],
    required: frozenset[str],
    defaults: Mapping[str, Any],
    processors: Mapping[str, Callable[[Any], Any]],
) -> Callable[[Mapping[str, Any]], list[Any]]:
    """``values(params) -> list``: the parameters in placeholder order with their
    bind processors applied, as generated code (no per-call loop or lookup of the
    plan)."""
    scope: dict[str, Any] = {"_MISSING": _MISSING}
    parts: list[str] = []
    for i, name in enumerate(names):
        process = processors.get(name)
        if process is not None:
            scope[f"_p{i}"] = process
        if name in required:
            access = f"p[{name!r}]"
            parts.append(f"_p{i}({access})" if process else access)
        else:
            scope[f"_d{i}"] = defaults.get(name)
            if process:
                parts.append(
                    f"(_p{i}(v) if (v := p.get({name!r}, _MISSING)) is not _MISSING "
                    f"else _d{i})"
                )
            else:
                parts.append(f"p.get({name!r}, _d{i})")
    source = f"def _values(p):\n    return [{', '.join(parts)}]\n"
    exec(source, scope)  # noqa: S102 - the source is built from bind names via repr()
    return scope["_values"]


def prepare(db_or_engine: Any, statement: Any) -> PreparedQuery:
    """Compile ``statement`` once for repeated execution; see the module docstring.

    ``db_or_engine`` is a :class:`pgflowrs.fast.FastDB` (its pool and dialect are
    used) or a pgflowrs SQLAlchemy engine (its ``FastDB`` for the running event loop
    is created on first use, the one ``FastAsyncSession`` shares). Raises
    ``NotFast`` for anything that is not a plain read and ``ArgumentError`` for a
    statement whose SQL would vary per call."""
    return PreparedQuery(db_or_engine, statement)


def any_of(column: Any, name: str = "ids", element_type: Any = None) -> Any:
    """``column = ANY(:name)`` with the values bound as ONE array parameter, so the SQL
    text does not depend on how many values there are and the statement can be
    prepared (an expanding ``in_()`` cannot). ``element_type`` defaults to the
    column's own type."""
    from sqlalchemy import bindparam, func
    from sqlalchemy.dialects.postgresql import ARRAY

    return column == func.any(bindparam(name, type_=ARRAY(element_type or column.type)))


async def run_pipelined(
    connection: Any,
    calls: Sequence[tuple[PreparedQuery, Mapping[str, Any]]],
) -> list[list[Any]]:
    """Run several prepared queries in ONE round trip and return each one's records,
    in order: ``results = await run_pipelined(session, [(q1, {"id": 1}), (q2, {})])``.

    ``connection`` is the connection the statements run on, so they see what that
    connection's transaction sees (rows the session flushed but did not commit):
    a SQLAlchemy ``AsyncSession`` (its transaction's connection is used and begun if
    needed), a SQLAlchemy ``AsyncConnection``, or a pgflowrs ``AsyncConnection``.
    The queries must belong to the same dialect as the connection's engine. Each
    query's result is exactly what ``await q.all(**params)`` returns; a failing
    statement raises SQLAlchemy's ``DBAPIError`` for that statement (the statements
    after it are never run). SQLAlchemy engine events and OpenTelemetry cursor spans
    do not see these statements, as for any prepared query.
    """
    if not calls:
        return []
    from .asyncapi import _pipeline_error, _sql_json

    driver = connection
    if hasattr(driver, "sync_session"):  # AsyncSession
        driver = await driver.connection()
    if hasattr(driver, "get_raw_connection"):  # SQLAlchemy AsyncConnection
        driver = (await driver.get_raw_connection()).driver_connection
    items: list[bytes] = []
    decoders = []
    for query, params in calls:
        sql, payload, decode = query._request(**params)
        decoders.append(decode)
        items.append(b"[" + _sql_json(sql) + b"," + (payload or b"null") + b"]")
    envelope = await driver._state_for_call().execute_pipeline_payload(
        b"[" + b",".join(items) + b"]", [query.sql for query, _ in calls]
    )
    entries = envelope["results"]
    for (query, params), entry in zip(calls, entries, strict=True):
        error = entry.get("error")
        if error is not None and not error.get("aborted"):
            raise query._wrap(_pipeline_error(error), params)
    sync_error = envelope.get("sync_error")
    if sync_error is not None:
        query, params = calls[0]
        raise query._wrap(_pipeline_error(sync_error), params)
    return [decode(entry) for decode, entry in zip(decoders, entries, strict=True)]
