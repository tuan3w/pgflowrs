"""pgflowrs.fast: SQLAlchemy statements at the driver's speed, for reads.

SQLAlchemy's async layer costs about 60 us a statement before the driver is
involved (a greenlet spawn per call, the pool checkout and reset, the
execution context). A read does not need any of it. :class:`FastDB` compiles a
SQLAlchemy statement with SQLAlchemy's own compiled cache, runs it on a
connection of its own pool, and returns an ordinary SQLAlchemy ``Result``
(``.all()``, ``.first()``, ``.scalars()``, ``.mappings()``, ``Row`` objects with
column-object access, bind and result type processors applied)::

    from pgflowrs.fast import FastDB

    db = FastDB.from_engine(engine)           # the engine the app already has
    rows = (await db.execute(select(Item).where(Item.id == 42))).all()
    rows = (await db.execute(text("SELECT * FROM t WHERE a = :a"), {"a": 1})).all()

What it is not:

* **Read-only.** Plain ``SELECT`` (and ``WITH ... SELECT``) only; anything that
  writes or locks (``FOR UPDATE``, advisory locks, DML) raises
  ``sqlalchemy.exc.ArgumentError``. Every call is its own statement outside a
  transaction, on a connection that is not the caller's session's, so it does not
  see the session's uncommitted writes and the session does not see it.
* **Columns, not entities.** An ORM entity in the select list is returned as its
  columns; no instance is built and no identity map is involved.
* **Engine events are replayed, not native.** ``before_cursor_execute``,
  ``after_cursor_execute`` and ``handle_error`` listeners on the engine (the
  OpenTelemetry SQLAlchemy instrumentation is one) are called for each statement
  with a stand-in connection and execution context; they see the SQL and the
  parameters, not a real ``Connection``. ``echo`` is not honoured.

``pgflowrs.session.FastAsyncSession`` builds on this: a drop-in ``AsyncSession``
that sends the reads that are safe to send here and everything else through
SQLAlchemy unchanged.
"""

from __future__ import annotations

import asyncio
import re
import sys
from collections.abc import Mapping, Sequence
from functools import cache, lru_cache
from operator import is_
from time import perf_counter
from typing import Any

from sqlalchemy import exc as sa_exc
from sqlalchemy import text
from sqlalchemy.engine.result import IteratorResult, SimpleResultMetaData
from sqlalchemy.util import LRUCache

from . import dbapi
from .asyncapi import (
    _SELECT_SIDE_EFFECTS,
    _SHAPES,
    _STMT_SELECT,
    Pool,
    _classify,
    _columns_info,
    _encode_params,
    _note_shape,
    _pipeline_error,
    _sql_json,
    create_pool,
)
from .dbapi import _apply_plan
from .sqlalchemy_pgflowrs import pool_options

__all__ = ["FastDB", "NotFast"]

_DML = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|TRUNCATE)\b", re.IGNORECASE)


@lru_cache(maxsize=4096)
def _read_only(sql: str) -> bool:
    if _classify(sql) == _STMT_SELECT:
        return True
    head = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
    return (
        head == "WITH"
        and _DML.search(sql) is None
        and _SELECT_SIDE_EFFECTS.search(sql) is None
    )


_MAX_FLIGHT = 32  # statements that share one flight at most
_FLIGHT_BUDGET = 400e-6  # seconds a flight may take: its statements run one after the other
_SERVICE_FIRST = 15e-6  # assumed seconds per statement of a flight until one has run
_SERVICE_FLOOR = 1e-6
_SERVICE_CEILING = 10.0
_ALONE = object()  # a statement's reply that says: run yourself, alone


class NotFast(sa_exc.ArgumentError):
    """The statement is not a plain read; raised before anything is sent."""


class _FastMetaData(SimpleResultMetaData):
    """Result metadata with the lookups a cursor result has: by name, by column
    object, by ORM attribute (``row._mapping[Model.id]``)."""

    __slots__ = ()

    def _key_fallback(self, key: Any, err: Any, raiseerr: bool = True) -> Any:
        if not raiseerr:
            return None
        raise sa_exc.NoSuchColumnError(
            f"Could not locate column in row for column {key!r}"
        ) from err

    def _index_for_key(self, key: Any, raiseerr: bool = True) -> Any:
        if isinstance(key, int):
            key = self._keys[key]
        try:
            record = self._keymap[key]
        except KeyError as error:
            if self._key_fallback(key, error, raiseerr) is None:
                return None
            raise
        if record[0] is None:
            self._raise_for_ambiguous_column_name(record)
        return record[0]

    def aliased(self, keys_by_index: Mapping[int, list[Any]]) -> _FastMetaData:
        """A copy that also finds column ``i`` by each key in ``keys_by_index[i]``."""
        cls = type(self)
        new = object.__new__(cls)
        for slot in _slots(cls):
            if hasattr(self, slot):
                setattr(new, slot, getattr(self, slot))
        keymap = dict(self._keymap)
        for index, keys in keys_by_index.items():
            record = (index, *self._keymap[self._keys[index]][1:])
            for key in keys:
                keymap[key] = record
        new._keymap = keymap
        new._key_to_index = new._make_key_to_index(keymap, 0)
        return new


@cache
def _slots(cls: type) -> tuple[str, ...]:
    return tuple(
        slot for owner in cls.__mro__ for slot in getattr(owner, "__slots__", ())
    )


def _listeners(dispatch: Any, name: str) -> Sequence[Any]:
    """The listeners of one event, as a list the caller may iterate while the
    collection changes (an empty collection costs one truth test)."""
    collection = getattr(dispatch, name, None)
    return list(collection) if collection else ()


def _selected(statement: Any) -> Sequence[Any]:
    try:
        return statement._all_selected_columns  # type: ignore[no-any-return]
    except (AttributeError, NotImplementedError):
        return ()


def _lookup_keys(column: Any) -> list[Any]:
    """The objects a caller may index a row by for ``column`` of a statement: the
    column itself and, for an ORM column, the mapped attribute."""
    keys = [column]
    annotations = getattr(column, "_annotations", None)
    if annotations:
        entity = annotations.get("parententity")
        name = annotations.get("proxy_key")
        attribute = (
            getattr(getattr(entity, "entity", None), name, None) if name else None
        )
        if attribute is not None:
            keys.append(attribute)
    return keys


class _ResultContext:
    """What the ORM's loader reads off ``result.context``."""

    __slots__ = ("compiled", "invoked_statement")
    _is_server_side = False
    execution_options: Mapping[str, Any] = {}

    def __init__(self, compiled: Any, statement: Any) -> None:
        self.compiled = compiled
        self.invoked_statement = statement


class _FastResult(IteratorResult):  # type: ignore[type-arg]
    """An ``IteratorResult`` that has the ``context`` of a cursor result."""

    context: _ResultContext


class _FastConnection:
    """What a ``before_cursor_execute`` listener reads from the connection."""

    __slots__ = ("dialect", "engine")

    def __init__(self, engine: Any) -> None:
        self.engine = engine
        self.dialect = engine.dialect


class _FastContext:
    """An execution context for the listeners to hang state on (the OpenTelemetry
    tracer keeps its span here)."""

    def __init__(self, engine: Any, statement: str, parameters: Any) -> None:
        self.engine = engine
        self.statement = statement
        self.parameters = parameters
        self.executemany = False
        self.execution_options: dict[str, Any] = {}


class _FastErrorContext:
    """The subset of ``ExceptionContext`` the ``handle_error`` listeners use."""

    def __init__(
        self,
        engine: Any,
        connection: Any,
        context: Any,
        statement: str,
        parameters: Any,
        original: BaseException,
        wrapped: BaseException,
    ) -> None:
        self.engine = engine
        self.connection = connection
        self.cursor = None
        self.statement = statement
        self.parameters = parameters
        self.original_exception = original
        self.sqlalchemy_exception = wrapped
        self.chained_exception = None
        self.execution_context = context
        self.is_disconnect = False
        self.invalidate_pool_on_disconnect = False
        self.is_pre_ping = False


def _flight_error(failure: BaseException) -> BaseException:
    """The error a statement raises when the flight that carried it failed: a database
    error or a pool timeout stays what it is (the statement fails as it would have
    alone), a cancelled flight (the pool is closing) becomes an interface error."""
    if isinstance(failure, asyncio.CancelledError):
        return dbapi.InterfaceError("the statement's flight was cancelled (the pool is closing)")
    if isinstance(failure, Exception):
        return failure
    return dbapi.InterfaceError(
        f"the statement's flight failed ({failure.__class__.__name__}: {failure})"
    )


def _hide_parameters(engine: Any) -> bool:
    """Whether the engine was made with ``hide_parameters=True``: the values bound to a failed statement stay out of its error text."""
    return bool(getattr(engine, "hide_parameters", False))


class FastDB:
    """A pool of connections that runs SQLAlchemy reads without SQLAlchemy's
    async machinery. See the module docstring for what that gives up."""

    def __init__(
        self,
        pool: Pool,
        dialect: Any,
        *,
        compiled_cache_size: int = 1000,
        engine: Any = None,
    ) -> None:
        self._pool = pool
        self._dialect = dialect
        self._engine = engine
        self._cache: LRUCache[Any, Any] = LRUCache(compiled_cache_size)
        self._metadata: dict[Any, Any] = {}
        self._aliased: dict[Any, tuple[Any, Any, Any]] = {}
        self._metadata_limit = compiled_cache_size
        # Reads of one event-loop turn share a connection (see ``_share``).
        self._active = 0  # statements and flights on the wire
        self._queue: list[tuple[bytes, Any, bytes, Any]] = []
        self._scheduled = False
        self._service = _SERVICE_FIRST
        self._flights: set[asyncio.Task[None]] = set()

    @classmethod
    def from_engine(
        cls,
        engine: Any,
        *,
        max_size: int | None = None,
        server_settings: dict[str, str] | None = None,
        compiled_cache_size: int = 1000,
    ) -> FastDB:
        """A FastDB for the database a pgflowrs SQLAlchemy engine points at (an
        ``AsyncEngine`` or its ``sync_engine``), with the engine's dialect, so the
        statements compile and the types process exactly as through the engine.

        ``max_size`` bounds the connections FastDB opens (default: the engine's
        pool size). They are opened lazily, so a service that runs a few reads at a
        time keeps a few, but the two pools together may hold up to twice what the
        engine alone would."""
        sync_engine = getattr(engine, "sync_engine", engine)
        dialect = sync_engine.dialect
        if not hasattr(dialect, "create_connect_args") or "pgflowrs" not in str(
            sync_engine.url.drivername
        ):
            raise sa_exc.ArgumentError(
                "FastDB needs an engine on the pgflowrs driver "
                f"(got {sync_engine.url.drivername!r})"
            )
        options = pool_options(sync_engine)
        options.pop("lazy_begin", None)
        size = max_size or getattr(sync_engine.pool, "size", lambda: 10)()
        pool = create_pool(
            max_size=int(size),
            server_settings=server_settings,
            lazy_begin=True,
            **options,
        )
        return cls(
            pool,
            dialect,
            compiled_cache_size=compiled_cache_size,
            engine=sync_engine,
        )

    async def close(self) -> None:
        flights = list(self._flights)
        for flight in flights:
            flight.cancel()
        if flights:
            await asyncio.gather(*flights, return_exceptions=True)
        await self._pool.close()

    async def __aenter__(self) -> FastDB:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    # -- statement -> (sql, parameters, result metadata) ---------------------

    def _prepare(
        self,
        statement: Any,
        parameters: Mapping[str, Any] | None,
    ) -> tuple[Any, str, dict[str, Any]]:
        if isinstance(statement, str):
            statement = text(statement)
        if getattr(statement, "is_dml", False):
            raise NotFast(
                "FastDB runs reads only; use a session for INSERT/UPDATE/DELETE"
            )
        dialect = self._dialect
        compiled, extracted = statement._compile_w_cache(
            dialect,
            compiled_cache=self._cache,
            column_keys=sorted(parameters) if parameters else [],
            for_executemany=False,
            schema_translate_map=None,
            linting=0,
        )[:2]
        cparams = compiled.construct_params(
            parameters, extracted_parameters=extracted, escape_names=False
        )
        processors = compiled._bind_processors
        sql = compiled.string
        if compiled.literal_execute_params or compiled.post_compile_params:
            state = compiled._process_parameters_for_postcompile(cparams)
            sql = state.statement
            processors = {**processors, **state.processors}
        if not _read_only(sql):
            raise NotFast(
                "FastDB runs plain SELECT statements only (no DML, locks or "
                "functions with side effects); use a session for this one"
            )
        escaped = compiled.escaped_bind_names
        values = {
            (escaped.get(key, key) if escaped else key): (
                processors[key](value) if key in processors else value
            )
            for key, value in cparams.items()
        }
        return compiled, sql, values

    def _result_metadata(
        self, compiled: Any, description: Sequence[Any], statement: Any = None
    ) -> Any:
        meta = self._metadata.get(compiled)
        if meta is None:
            meta = self._build_metadata(compiled, description)
            if len(self._metadata) >= self._metadata_limit:
                self._metadata.clear()
            self._metadata[compiled] = meta
        if statement is not None and statement is not compiled.statement:
            # A cached compilation serves statements whose column objects differ
            # (an alias made per call): index the row by this statement's too.
            selected = _selected(statement)
            memo = self._aliased.get(compiled)
            if (
                memo is not None
                and memo[0] is meta
                and len(memo[1]) == len(selected)
                and all(map(is_, memo[1], selected))
            ):
                return memo[2]
            base = meta
            keymap = meta._keymap
            if len(selected) == len(meta._keys) and any(
                column not in keymap for column in selected
            ):
                meta = meta.aliased(
                    {i: _lookup_keys(column) for i, column in enumerate(selected)}
                )
            if len(self._aliased) >= self._metadata_limit:
                self._aliased.clear()
            self._aliased[compiled] = (base, tuple(selected), meta)
        return meta

    def _build_metadata(self, compiled: Any, description: Sequence[Any]) -> Any:
        dialect = self._dialect
        names = [column[0] for column in description]
        columns = compiled._result_columns
        processors: list[Any] | None = None
        if columns and not compiled.isplaintext and len(columns) == len(names):
            keys = [column.keyname for column in columns]
            if compiled.statement._propagate_attrs.get("compile_state_plugin") == "orm":
                # the session names an ORM result's columns by the statement's
                # own keys ("count"), not by the compiled labels ("count_1")
                ormkeys = list(compiled.statement.selected_columns.keys())
                if len(ormkeys) == len(keys):
                    keys = ormkeys
            extra = [column.objects for column in columns]
            procs = [
                column.type._cached_result_processor(dialect, column_desc[1])
                for column, column_desc in zip(columns, description)
            ]
            if any(procs):
                processors = procs
        else:
            keys, extra = names, None
        meta = _FastMetaData(keys, extra=extra, _processors=processors)
        selected = _selected(compiled.statement)
        if extra is not None and len(selected) == len(keys):
            meta = meta.aliased(
                {i: _lookup_keys(column) for i, column in enumerate(selected)}
            )
        return meta

    # -- statements of one event-loop turn in one flight ----------------------
    #
    # Alone on the wire a read runs at once, on a connection of its own. While
    # other statements are on the wire, the reads of one event-loop turn leave
    # together on ONE connection (one write, one read, one wake-up for all of
    # them): each has its own Sync, so each is its own implicit transaction, fails
    # or commits alone, and sees a fresh snapshot, as it would on a connection of
    # its own. A read the engine did not send (another statement of its flight could
    # not be bound) runs again alone; one that was sent is never repeated.

    async def _share(self, sql: str, values: Any) -> Any:
        translated, payload = _encode_params(sql, values)
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        if not self._scheduled:
            loop.call_soon(self._flush)
            self._scheduled = True
        # the columns signature of the statement's last answer rides along: the engine
        # then leaves the columns out of an answer that repeats them (see ``_Shape``)
        shape = _SHAPES.get(translated)
        self._queue.append(
            (
                b"["
                + _sql_json(translated)
                + b","
                + (payload or b"null")
                + (b",1]" if shape is None else shape.suffix),
                future,
                translated,
                shape,
            )
        )
        return await future

    @staticmethod
    def _unpack(entry: dict[str, Any], native: bool) -> tuple[Any, Any]:
        rows = entry.get("rows") or []
        info = entry.get("_info")
        if info is None:
            columns = entry.get("columns")
            if not columns:
                return None, []
            info = _columns_info(columns, native)
        description, plan = info
        return description, _apply_plan(rows, plan)

    def _flush(self) -> None:
        """The loop's callback that sends the statements queued during its turn. It
        never raises: whatever goes wrong fails the statements it holds (a future
        left unresolved would leave its caller waiting for ever)."""
        self._scheduled = False
        queue = self._queue
        batch = [item for item in queue if not item[1].done()]
        queue.clear()
        if not batch:
            return
        try:
            self._dispatch(batch)
        except BaseException as error:
            self._service = _SERVICE_FIRST
            for _, future, _, _ in batch:
                if not future.done():
                    future.set_exception(_flight_error(error))
            if not isinstance(error, Exception):
                raise

    def _dispatch(self, batch: list[tuple[bytes, Any, bytes, Any]]) -> None:
        # Statements of a flight run one after the other on the server, those of
        # different flights in parallel: share a connection only as long as that
        # costs no more than ``_FLIGHT_BUDGET``, by the time a statement of the
        # recent flights took.
        service = self._service
        if not _SERVICE_FLOOR <= service < _SERVICE_CEILING:  # also false for NaN
            service = self._service = _SERVICE_FIRST
        limit = min(int(_FLIGHT_BUDGET / service), _MAX_FLIGHT)
        if limit < 2 or len(batch) == 1:
            self._service = max(service * 0.9, _SERVICE_FLOOR)
            for _, future, _, _ in batch:
                future.set_result(_ALONE)
            return
        flights = -(-len(batch) // limit)
        size = -(-len(batch) // flights)
        loop = asyncio.get_running_loop()
        for start in range(0, len(batch), size):
            part = batch[start : start + size]
            if len(part) == 1:
                part[0][1].set_result(_ALONE)
                continue
            flight = loop.create_task(self._flight(part))
            self._flights.add(flight)
            flight.add_done_callback(self._flights.discard)

    async def _flight(self, batch: list[tuple[bytes, Any, bytes, Any]]) -> None:
        self._active += 1
        pool = self._pool
        failure: BaseException | None = None
        try:
            conn = await pool._acquire_conn()
            broken = False
            started = perf_counter()
            try:
                envelope = await conn._state.execute_independent_payload(
                    b"[" + b",".join([item[0] for item in batch]) + b"]"
                )
            except dbapi.Error as error:
                broken = self._dialect.is_disconnect(error, None, None)
                raise
            finally:
                if broken:
                    await pool.discard(conn)
                else:
                    pool.release(conn)
            state = conn._state
            elapsed = state.replied - started
            if elapsed > 0:  # none when the engine answered without a round trip
                self._service = max(
                    min(elapsed / len(batch), self._service * 1.5), _SERVICE_FLOOR
                )
            native = state.native_inet_types
            results = envelope["results"]
            if len(results) != len(batch):
                results = ()  # a reply that does not match its statements one for one: each runs again alone (below)
            for (_, future, key, shape), entry in zip(batch, results):
                if future.done():
                    continue
                error = entry.get("error")
                if error is None:
                    if "sig" in entry:
                        _note_shape(key, shape, entry, native)
                    future.set_result((entry, native))
                elif error.get("aborted"):
                    future.set_result(_ALONE)
                else:
                    future.set_exception(_pipeline_error(error))
        except BaseException as error:
            failure = error
            if not isinstance(error, Exception):
                raise
        finally:
            self._active -= 1
            for _, future, _, _ in batch:
                if future.done():
                    continue
                if failure is None:
                    future.set_result(_ALONE)
                else:
                    future.set_exception(_flight_error(failure))

    # -- execution -----------------------------------------------------------

    async def execute(
        self,
        statement: Any,
        parameters: Mapping[str, Any] | None = None,
    ) -> IteratorResult[Any]:
        """Run a read and return a SQLAlchemy ``Result`` over its rows."""
        compiled, sql, values = self._prepare(statement, parameters)
        engine = self._engine
        dispatch = engine.dispatch if engine is not None else None
        before = _listeners(dispatch, "before_cursor_execute")
        after = _listeners(dispatch, "after_cursor_execute")
        errors = (
            _listeners(engine.dialect.dispatch, "handle_error")
            if engine is not None
            else ()
        )
        context = None
        if before or after or errors:
            context = _FastContext(engine, sql, values)
            fake = _FastConnection(engine)
            for hook in before:
                sql, values = hook(fake, None, sql, values, context, False)
        pool = self._pool
        conn = None
        broken = False
        reply: Any = _ALONE
        try:
            if self._active or self._queue:
                reply = await self._share(sql, values)
            if reply is _ALONE:
                self._active += 1
                try:
                    conn = pool._take()
                    if conn is None:
                        conn = await pool._acquire_conn()
                        if conn._state.peek_alive() is False:
                            await pool.discard(conn)
                            conn = await pool._acquire_conn()
                    cursor = conn.cursor()
                    await cursor.execute(sql, values)
                    description = cursor.description
                    rows = await cursor.fetchall() if description else []
                finally:
                    self._active -= 1
            else:
                description, rows = self._unpack(*reply)
        except dbapi.Error as error:
            broken = self._dialect.is_disconnect(error, None, None)
            wrapped = sa_exc.DBAPIError.instance(
                sql,
                values,
                error,
                self._dialect.dbapi.Error,
                hide_parameters=_hide_parameters(self._engine),
                dialect=self._dialect,
            )
            if errors:
                info = _FastErrorContext(
                    engine, fake, context, sql, values, error, wrapped
                )
                info.is_disconnect = broken
                for hook in errors:
                    hook(info)
            raise wrapped from error
        except BaseException:
            # Cancelled or interrupted: the statement may still be in flight, which
            # the connection drains before its next use; close the listeners' span.
            if errors:
                for hook in errors:
                    hook(
                        _FastErrorContext(
                            engine,
                            fake,
                            context,
                            sql,
                            values,
                            sys.exc_info()[1],  # type: ignore[arg-type]
                            sys.exc_info()[1],  # type: ignore[arg-type]
                        )
                    )
            raise
        finally:
            if conn is not None:
                if broken or conn._state.in_transaction:
                    await pool.give_back(conn, broken)
                else:
                    pool.release(conn)
        for hook in after:
            hook(fake, cursor, sql, values, context, False)
        if not description:
            result = _FastResult(_FastMetaData([]), iter(()))
        else:
            result = _FastResult(
                self._result_metadata(compiled, description, statement), iter(rows)
            )
        result.context = _ResultContext(compiled, statement)
        return result
