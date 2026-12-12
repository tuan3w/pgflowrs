"""pgflowrs.session: an ``AsyncSession`` that runs safe reads on a lighter path.

SQLAlchemy spends about 90 us a read before the driver is involved: the pool
checkout and its pre-ping and reset, the ``Connection`` and execution context, the
transaction bookkeeping. A read that nothing else depends on does not need any of
it. :class:`FastAsyncSession` is a drop-in ``AsyncSession``; where it is created is
the only change::

    from pgflowrs.session import FastAsyncSession
    Session = async_sessionmaker(engine, class_=FastAsyncSession, expire_on_commit=False)

Code that calls ``execute``, ``scalars``, ``scalar``, ``get``, ``refresh`` or
touches a lazy relationship stays as it is. Two layers decide, statement by
statement, and anything in doubt goes to SQLAlchemy unchanged:

* **Column and Core reads** (``select(Model.id, ...)``, ``text("SELECT ...")``) skip
  the greenlet bridge as well and run on :class:`pgflowrs.fast.FastDB` directly.
* **ORM reads** (``select(Model)``, ``session.get``, lazy loads, eager loaders,
  ``refresh``) go through SQLAlchemy's own ORM machinery (identity map, loader
  strategies, hydration), with the statement executed by FastDB instead of the
  session's connection.

A read takes the fast path only when all of these hold:

* it is a ``SELECT`` / ``WITH ... SELECT`` / ``UNION`` or a ``text()`` that is one:
  nothing that writes, locks (``FOR UPDATE``), or calls a function with side effects;
* the session has no transaction open and no pending, modified or deleted objects,
  so there is nothing to flush and the statement would run on a fresh READ COMMITTED
  snapshot either way;
* it carries no execution options other than the ones the session sets itself
  (so ``stream_results``, ``yield_per``, ``isolation_level`` or ``schema_translate_map``
  keep SQLAlchemy's path);
* no ``do_orm_execute`` listener is registered on the session;
* the bind is a pgflowrs engine with default isolation and no engine-level execution
  options.

The first reads of a request, before anything is written or locked, qualify. Once
the session begins a transaction (a ``add``, a changed attribute, DML, a locking
read, ``begin()``) every later statement runs through SQLAlchemy, so a session never
reads around its own writes.

What differs from the stock session, on the fast path:

* The read does not begin the session's transaction: ``session.in_transaction()``
  and ``session.get_transaction()`` stay ``False`` / ``None`` until something needs
  one, and ``session.connection()`` is not used. Code that insists on a transaction
  after a pure read (``get_transaction()`` returning ``None`` raises in some
  helpers) must start one first.
* Each fast read sees a fresh snapshot, like every statement of a READ COMMITTED
  transaction; a REPEATABLE READ or SERIALIZABLE session is not on this path.
* The connections belong to FastDB's pool, not the engine's: engine ``connect`` and
  ``checkout`` listeners and ``pool_pre_ping`` do not apply to them, and the engine
  can end up with up to twice its pool size in connections. Engine
  ``before_cursor_execute`` / ``after_cursor_execute`` / ``handle_error`` listeners
  (OpenTelemetry's SQLAlchemy instrumentation) are called with a stand-in
  connection and context; ``echo`` is not honoured.
* A Core result is a SQLAlchemy ``Result`` with ``Row`` objects, but not a
  ``CursorResult``.

Opt a statement out with ``execution_options={"pgflowrs_fast": False}`` and a whole
session with ``FastAsyncSession(..., fast_reads=False)``. Close the fast
connections with :func:`close_fast` where the application disposes of its engine
(disposing the engine also schedules it).
"""

from __future__ import annotations

import asyncio
import warnings
import weakref
from collections.abc import Mapping
from operator import attrgetter
from typing import Any

import sqlalchemy
from sqlalchemy import event, util
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session, loading
from sqlalchemy.orm import exc as orm_exc
from sqlalchemy.orm.context import QueryContext
from sqlalchemy.orm.session import SessionTransactionState
from sqlalchemy.sql.elements import TextClause
from sqlalchemy.sql.selectable import CompoundSelect, Select, SelectBase, SelectState
from sqlalchemy.util import await_only

from . import sqlalchemy_pgflowrs  # noqa: F401  registers the dialects
from .fast import FastDB, NotFast

try:
    from sqlalchemy.ext.asyncio.session import _AsyncSessionContextManager
except ImportError:  # pragma: no cover - a SQLAlchemy without the context manager class
    _AsyncSessionContextManager = None  # type: ignore[assignment,misc]

__all__ = ["FastAsyncSession", "FastSession", "close_fast", "fast_sessionmaker"]

_OPT_KEY = "pgflowrs_fast"
_BIND_KEYS = frozenset({"mapper", "clause"})

# engine -> loop -> FastDB (a FastDB's pool belongs to one event loop). An engine
# that cannot take the fast path is remembered with None.
_DBS: weakref.WeakKeyDictionary[Any, Any] = weakref.WeakKeyDictionary()
_UNSUPPORTED = object()


def _has_bare_entity(statement: Any) -> bool:
    """Whether ``statement`` selects a whole mapped entity or a bundle: those are
    built by SQLAlchemy's ORM loader, which needs the session."""
    if isinstance(statement, CompoundSelect):
        return any(_has_bare_entity(inner) for inner in statement.selects)
    for element in getattr(statement, "_raw_columns", ()):
        if getattr(element, "is_bundle", False):
            return True
        annotations = getattr(element, "_annotations", None)
        if annotations and "bundle" in annotations:
            return True
        if (
            annotations
            and "parententity" in annotations
            and "proxy_key" not in annotations
            and getattr(element, "is_selectable", False)
        ):
            return True
    return False


# Execution options the session's own machinery sets; nothing here changes how
# the statement reaches the database.
_SAFE_OPTIONS = frozenset(
    {
        "prebuffer_rows",
        "_sa_orm_load_options",
        "autoflush",
        "populate_existing",
        "_result_disable_adapt_to_context",
        "sa_top_level_orm_context",
        _OPT_KEY,
    }
)


def _options_ok(options: Mapping[str, Any]) -> bool:
    if not options:
        return True
    if not _SAFE_OPTIONS.issuperset(options):
        return False
    load_options = options.get("_sa_orm_load_options")
    return load_options is None or getattr(load_options, "_yield_per", None) is None


def _statement_eligible(statement: Any, *, entities: bool = False) -> bool:
    if isinstance(statement, TextClause):
        return not statement._execution_options
    if not isinstance(statement, SelectBase):
        return False
    if not entities and (
        statement._execution_options or getattr(statement, "_with_options", ())
    ):
        return False
    if entities and not _options_ok(statement._execution_options):
        return False
    if isinstance(statement, Select) and (
        statement._for_update_arg is not None
        or getattr(statement, "_with_context_options", ())
    ):
        return False
    return entities or not _has_bare_entity(statement)


_TRUSTED_MODULE = "opentelemetry.instrumentation.sqlalchemy"
_TRUSTED: set[Any] = set()
_TRUST_EPOCH = 0
_ENGINE_EVENTS = (
    "before_execute",
    "after_execute",
    "before_cursor_execute",
    "after_cursor_execute",
    "begin",
    "commit",
    "rollback",
    "savepoint",
    "rollback_savepoint",
    "release_savepoint",
    "begin_twophase",
    "prepare_twophase",
    "rollback_twophase",
    "commit_twophase",
    "set_connection_execution_options",
    "set_engine_execution_options",
)
_CONNECTION_EVENTS = (
    "engine_connect",
    "connect",
    "first_connect",
    "checkout",
    "checkin",
    "reset",
    "close",
    "detach",
    "invalidate",
    "soft_invalidate",
    "close_detached",
)
_DIALECT_EVENTS = (
    "handle_error",
    "do_connect",
    "do_executemany",
    "do_execute_no_params",
    "do_execute",
    "do_setinputsizes",
)
_WARNED: weakref.WeakSet[Any] = weakref.WeakSet()


def trust_listener(function: Any) -> None:
    """Declare that an engine event listener does not depend on its statements
    running on the engine's own connections, so it does not rule the fast path out.
    The listeners of OpenTelemetry's SQLAlchemy instrumentation are trusted already."""
    global _TRUST_EPOCH
    _TRUSTED.add(function)
    _TRUST_EPOCH += 1


def trust_connection_listeners(engine: Any) -> None:
    """Declare that the ``connect``, ``checkout``, ``checkin``, ``reset``,
    ``engine_connect`` ... listeners of ``engine`` do not change what a statement
    sees (no ``SET`` of session state): the fast connections do not run them."""
    getattr(engine, "sync_engine", engine)._pgflowrs_trust_connection_events = True


# Listeners SQLAlchemy and pgflowrs install themselves when an engine is created.
_BUILTIN_MODULES = (
    "sqlalchemy.engine.create",
    "sqlalchemy.engine.default",
    "sqlalchemy.util.langhelpers",
    "sqlalchemy.dialects.",
    "pgflowrs.",
)


def _wrapped_listeners(function: Any) -> list[Any]:
    """What SQLAlchemy wrapped into ``function``. A listener registered without ``retval=True`` (or with a legacy
    signature) is stored in a function of SQLAlchemy's own that holds it in its closure; the trust given to the
    listener must follow it there."""
    if not (getattr(function, "__module__", "") or "").startswith("sqlalchemy."):
        return []
    wrapped = []
    for cell in getattr(function, "__closure__", None) or ():
        try:
            inner = cell.cell_contents
        except ValueError:  # an empty cell
            continue
        if callable(inner) and inner is not function:
            wrapped.append(inner)
    return wrapped


def _trusted(function: Any, *, connection_event: bool = False, _depth: int = 0) -> bool:
    if function in _TRUSTED:
        return True
    module = getattr(function, "__module__", "") or ""
    if module.startswith(_TRUSTED_MODULE):
        return True
    if connection_event and module.startswith(_BUILTIN_MODULES):
        return True
    wrapped = _wrapped_listeners(function) if _depth < 3 else []
    return bool(wrapped) and all(
        _trusted(inner, connection_event=connection_event, _depth=_depth + 1) for inner in wrapped
    )


class _ListenerGroup:
    """The listener collections of one dispatch for a set of events, with the
    trust verdict reused while none of them changed: the collections are the same
    objects, the empty ones are still empty and the others hold the same functions.
    Asking a dispatch for an event it does not have raises, so the events it has
    are resolved once."""

    __slots__ = (
        "connection_event",
        "containers",
        "dispatch",
        "epoch",
        "fetch",
        "held",
        "names",
        "verdict",
        "watch",
    )

    def __init__(
        self, dispatch: Any, names: tuple[str, ...], connection_event: bool
    ) -> None:
        self.dispatch = dispatch
        self.names = tuple(n for n in names if getattr(dispatch, n, None) is not None)
        self.connection_event = connection_event
        if len(self.names) > 1:
            self.fetch = attrgetter(*self.names)
        elif self.names:
            only = attrgetter(self.names[0])
            self.fetch = lambda target: (only(target),)
        else:
            self.fetch = lambda target: ()
        self.containers: tuple[Any, ...] | None = None
        self.held: list[tuple[Any, tuple[Any, ...]]] = []
        self.watch: list[Any] = []
        self.epoch = -1
        self.verdict = True

    def trusted(self) -> bool:
        if (
            self.epoch == _TRUST_EPOCH
            and self.fetch(self.dispatch) == self.containers
            and not any(self.watch)
        ):
            for container, snapshot in self.held:
                if tuple(container) != snapshot:
                    break
            else:
                return self.verdict
        return self._evaluate()

    def _evaluate(self) -> bool:
        dispatch = self.dispatch
        connection_event = self.connection_event
        containers = tuple(getattr(dispatch, name) for name in self.names)
        held: list[tuple[Any, tuple[Any, ...]]] = []
        watch: list[Any] = []
        verdict = True
        for container in containers:
            if container:
                snapshot = tuple(container)
                held.append((container, snapshot))
                if not all(
                    _trusted(fn, connection_event=connection_event) for fn in snapshot
                ):
                    verdict = False
            else:
                for attribute in ("listeners", "parent_listeners"):
                    inner = getattr(container, attribute, None)
                    if inner is not None and not isinstance(inner, tuple):
                        watch.append(inner)
        self.containers = containers
        self.held = held
        self.watch = watch
        self.verdict = verdict
        self.epoch = _TRUST_EPOCH
        return verdict


def _listener_groups(engine: Engine) -> tuple[_ListenerGroup, ...]:
    return (
        _ListenerGroup(engine.dispatch, _ENGINE_EVENTS, False),
        _ListenerGroup(engine.dialect.dispatch, _DIALECT_EVENTS, False),
        _ListenerGroup(engine.dispatch, _CONNECTION_EVENTS, True),
        _ListenerGroup(engine.pool.dispatch, _CONNECTION_EVENTS, True),
    )


def _untrusted_listeners(engine: Engine) -> list[str]:
    """Names of the engine events whose listeners the fast path cannot honour."""
    found: list[str] = []
    trust_connections = getattr(engine, "_pgflowrs_trust_connection_events", False)
    for group in _listener_groups(engine):
        if group.connection_event and trust_connections:
            continue
        for name in group.names:
            if any(
                not _trusted(fn, connection_event=group.connection_event)
                for fn in getattr(group.dispatch, name)
            ):
                found.append(name)
    return found


def _listeners_trusted(engine: Engine) -> bool:
    """Whether every listener of ``engine`` is one the fast path honours."""
    state = engine.__dict__.get("_pgflowrs_listener_state")
    pool = engine.pool
    if state is None or state[0] is not pool:
        state = engine._pgflowrs_listener_state = (pool, _listener_groups(engine))
    trust_connections = getattr(engine, "_pgflowrs_trust_connection_events", False)
    for group in state[1]:
        if not (group.connection_event and trust_connections) and not group.trusted():
            return False
    return True


def _listeners_allow_fast(engine: Engine) -> bool:
    if _listeners_trusted(engine):
        return True
    untrusted = _untrusted_listeners(engine)
    if not untrusted:
        return True
    if engine not in _WARNED:
        _WARNED.add(engine)
        warnings.warn(
            "FastAsyncSession is running every statement through SQLAlchemy because "
            f"the engine has event listeners the fast path cannot honour: {sorted(set(untrusted))}. "
            "Connection and pool listeners that do not change session state can be "
            "declared with pgflowrs.session.trust_connection_listeners(engine); "
            "individual statement listeners with trust_listener(function).",
            stacklevel=3,
        )
    return False


def _default_isolation(engine: Engine) -> bool:
    return getattr(engine.dialect, "_on_connect_isolation_level", None) is None


def _session_ready(session: Session) -> bool:
    """Whether a read may run outside the session's connection: nothing has touched
    the database in this session's transaction yet, nothing is waiting to flush, and
    no listener expects the transaction's connection to begin with the first read."""
    if (
        not session.autobegin
        or session.dispatch.do_orm_execute
        or session.dispatch.after_begin
    ):
        return False
    transaction = session._transaction
    if transaction is not None and (
        transaction._connections
        or transaction.nested
        or transaction.parent is not None
        or transaction._state is not SessionTransactionState.ACTIVE
    ):
        return False
    return session._is_clean()


def _bind_ok(bind: Any) -> bool:
    return (
        isinstance(bind, Engine)
        and not bind._execution_options
        and _default_isolation(bind)
        and _listeners_allow_fast(bind)
    )


def _db_for(engine: Engine) -> FastDB | None:
    """The FastDB of ``engine`` for the running event loop, created on first use."""
    loop = asyncio.get_running_loop()
    per_loop = _DBS.get(engine)
    if per_loop is None:
        per_loop = _DBS[engine] = weakref.WeakKeyDictionary()
    db = per_loop.get(loop)
    if db is None:
        try:
            db = FastDB.from_engine(engine, max_size=_pool_size(engine))
        except Exception as error:  # noqa: BLE001 - not a pgflowrs engine: never retried
            if error.__class__.__name__ == "OpaqueEngineError":
                warnings.warn(
                    f"FastAsyncSession runs every statement through SQLAlchemy: {error}",
                    UserWarning,
                    stacklevel=2,
                )
            db = _UNSUPPORTED
        per_loop[loop] = db
        if db is not _UNSUPPORTED and not getattr(engine, "_pgflowrs_fast_hook", False):
            engine._pgflowrs_fast_hook = True
            event.listen(engine, "engine_disposed", _on_dispose)
    return None if db is _UNSUPPORTED else db


def _pool_size(engine: Engine) -> int:
    size = getattr(engine.pool, "size", None)
    return max(2, int(size())) if callable(size) else 10


_CLOSING: set[asyncio.Task[None]] = set()


def _close_on(loop: asyncio.AbstractEventLoop, db: FastDB) -> None:
    task = loop.create_task(db.close())
    _CLOSING.add(task)
    task.add_done_callback(_CLOSING.discard)


def _on_dispose(engine: Engine) -> None:
    per_loop = _DBS.pop(engine, None)
    if not per_loop:
        return
    for loop, db in list(per_loop.items()):
        if db is _UNSUPPORTED or loop.is_closed():
            continue
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            _close_on(loop, db)
        else:
            loop.call_soon_threadsafe(_close_on, loop, db)


async def close_fast(engine: Any) -> None:
    """Close the fast-path connections of ``engine`` for the running loop (call it
    where the application closes its engine)."""
    sync_engine = getattr(engine, "sync_engine", engine)
    per_loop = _DBS.get(sync_engine)
    if not per_loop:
        return
    db = per_loop.pop(asyncio.get_running_loop(), None)
    if db is not None and db is not _UNSUPPORTED:
        await db.close()


# -- Session.get: the statement of a primary key load, built once per mapper --------
#
# ``Session.get`` builds the same statement for a mapper on every call (the select,
# the primary key criteria, the compile and load options), and SQLAlchemy then
# generates its cache key again: a fifth of the CPU of a ``get``. The statement
# depends on the mapper only, so it is built by SQLAlchemy's own loader once (the
# loader runs against a recorder that keeps what it would have executed), kept on
# the mapper next to the mapper's criteria it was built from, and executed again
# for every get. Anything but the plain case (options, locking, refresh, listeners
# on ``do_orm_execute``) goes through SQLAlchemy's loader as before.

_STOCK_LOAD = getattr(loading, "load_on_pk_identity", None) or getattr(
    loading, "_load_on_pk_identity", None
)
_GET_ATTR = "_pgflowrs_get"
_GET_CACHE = sqlalchemy.__version__.startswith(("2.0.", "2.1.")) and (
    _STOCK_LOAD is not None
)


class _Captured(Exception):
    def __init__(self, statement: Any, execution_options: Any) -> None:
        self.statement = statement
        self.execution_options = execution_options


class _Recorder:
    def execute(
        self,
        statement: Any,
        params: Any = None,
        execution_options: Any = None,
        bind_arguments: Any = None,
    ) -> Any:
        raise _Captured(statement, execution_options)


def _load_on_pk_identity(
    session: Session,
    statement: Any,
    primary_key_identity: Any,
    *,
    load_options: Any = None,
    identity_token: Any = None,
    bind_arguments: Any = util.EMPTY_DICT,
    execution_options: Any = util.EMPTY_DICT,
    **rest: Any,
) -> Any:
    """``loading.load_on_pk_identity`` for ``Session.get``, with the statement of a
    mapper kept between calls."""
    try:
        mapper = statement._propagate_attrs["plugin_subject"]
        criteria = mapper._get_clause
    except (KeyError, AttributeError):
        mapper = criteria = None
    if (
        criteria is None
        or rest
        or identity_token is not None
        or execution_options
        or load_options is not QueryContext.default_load_options
        or None in primary_key_identity
        or statement._for_update_arg is not None
        or statement._with_options
        or statement._where_criteria
        or statement._compile_options is not SelectState.default_select_compile_options
        or statement._execution_options
        or session.dispatch.do_orm_execute
    ):
        return _STOCK_LOAD(  # type: ignore[misc]
            session,
            statement,
            primary_key_identity,
            load_options=load_options,
            identity_token=identity_token,
            bind_arguments=bind_arguments,
            execution_options=execution_options,
            **rest,
        )
    entry = mapper.__dict__.get(_GET_ATTR)
    if (
        entry is None
        or entry[0] is not criteria
        or entry[1] is not statement._label_style
    ):
        try:
            _STOCK_LOAD(  # type: ignore[misc]
                _Recorder(),
                statement,
                primary_key_identity,
                load_options=load_options,
                bind_arguments=bind_arguments,
                execution_options=execution_options,
            )
        except _Captured as captured:
            keys = tuple(criteria[1][column].key for column in mapper.primary_key)
            entry = (
                criteria,
                statement._label_style,
                captured.statement,
                captured.execution_options,
                keys,
            )
            mapper._pgflowrs_get = entry
        else:  # pragma: no cover - the loader always executes
            raise AssertionError("the loader did not execute a statement")
    result = (
        session.execute(
            entry[2],
            params=dict(zip(entry[4], primary_key_identity)),
            execution_options=entry[3],
            bind_arguments=bind_arguments,
        )
        .unique()
        .scalars()
    )
    try:
        return result.one()
    except orm_exc.NoResultFound:
        return None


_CLOSE_EVENTS = (
    "after_transaction_end",
    "persistent_to_detached",
    "deleted_to_detached",
    "pending_to_transient",
    "persistent_to_transient",
)


def _closes_without_io(session: Session) -> bool:
    """Whether ``session.close()`` has nothing to await: no connection to give back
    and no listener that might need the greenlet bridge. Then it can run in place
    instead of in a greenlet inside a shielded task of its own."""
    if type(session).close is not Session.close:
        return False
    dispatch = session.dispatch
    for name in _CLOSE_EVENTS:
        if getattr(dispatch, name):
            return False
    transaction = session._transaction
    while transaction is not None:
        if transaction._connections:
            return False
        transaction = transaction._parent
    return True


class _FastSyncConnection:
    """Stands in for the session's ``Connection`` while the ORM runs one read:
    ``execute`` goes to FastDB and the result carries what the loader needs."""

    __slots__ = ("db",)

    def __init__(self, db: FastDB) -> None:
        self.db = db

    def execute(
        self, statement: Any, parameters: Any = None, *, execution_options: Any = None
    ) -> Any:
        return await_only(self.db.execute(statement, parameters or None))

    def scalar(
        self, statement: Any, parameters: Any = None, *, execution_options: Any = None
    ) -> Any:
        return self.execute(statement, parameters).scalar()


class FastSession(Session):
    """The synchronous session behind :class:`FastAsyncSession`: an ORM read,
    including the ones SQLAlchemy issues itself (``get``, lazy loads, ``refresh``),
    goes to FastDB while the session has no transaction and nothing to flush."""

    _fast_reads = True
    _fast_connection: _FastSyncConnection | None = None

    def _fast_db_for(
        self,
        statement: Any,
        params: Any,
        execution_options: Any,
        bind_arguments: Any,
        remaining: Mapping[str, Any],
    ) -> FastDB | None:
        if not self._fast_reads or remaining.get("_parent_execute_state"):
            return None
        if remaining.get("_add_event") or (
            params is not None and not isinstance(params, Mapping)
        ):
            return None
        if execution_options and (
            execution_options.get(_OPT_KEY, True) is False
            or not _options_ok(execution_options)
        ):
            return None
        if not _statement_eligible(statement, entities=True):
            return None
        if not _session_ready(self):
            return None
        try:
            bind = self.get_bind(**(bind_arguments or {"clause": statement}))
        except Exception:  # noqa: BLE001 - let SQLAlchemy report the missing bind
            return None
        if not _bind_ok(bind):
            return None
        return _db_for(bind)

    def _execute_internal(
        self, statement: Any, params: Any = None, **kwargs: Any
    ) -> Any:
        execution_options = kwargs.get("execution_options")
        bind_arguments = kwargs.get("bind_arguments")
        if bind_arguments and not _BIND_KEYS.issuperset(bind_arguments):
            return super()._execute_internal(statement, params, **kwargs)
        rest = {
            k: v
            for k, v in kwargs.items()
            if k not in ("execution_options", "bind_arguments", "_scalar_result")
        }
        db = self._fast_db_for(
            statement, params, execution_options, bind_arguments, rest
        )
        if db is None:
            return super()._execute_internal(statement, params, **kwargs)
        self._fast_connection = _FastSyncConnection(db)
        try:
            result = super()._execute_internal(statement, params, **kwargs)
        except NotFast:
            self._fast_connection = None
            return super()._execute_internal(statement, params, **kwargs)
        finally:
            self._fast_connection = None
        if self._transaction is None:
            self._autobegin_t()
        return result

    if _GET_CACHE:

        def _get_impl(
            self, entity: Any, primary_key_identity: Any, db_load_fn: Any, **kw: Any
        ) -> Any:
            if (
                db_load_fn is _STOCK_LOAD
                and self._fast_reads
                and not kw.get("options")
                and not kw.get("with_for_update")
                and not kw.get("populate_existing")
            ):
                db_load_fn = _load_on_pk_identity
            return super()._get_impl(entity, primary_key_identity, db_load_fn, **kw)

    def _connection_for_bind(
        self, engine: Any, execution_options: Any = None, **kw: Any
    ) -> Any:
        fast = self._fast_connection
        if fast is not None:
            self._fast_connection = None
            return fast
        return super()._connection_for_bind(engine, execution_options, **kw)


_EXIT_EVENTS = (
    *_CLOSE_EVENTS,
    "before_commit",
    "after_commit",
    "after_rollback",
    "after_soft_rollback",
    "before_flush",
    "after_flush",
    "after_flush_postexec",
)


def _exits_without_io(session: Session) -> bool:
    """Whether ending the session's transaction and closing it has no database
    work and no listener that might await: nothing to flush, no connection."""
    dispatch = session.dispatch
    for name in _EXIT_EVENTS:
        if getattr(dispatch, name):
            return False
    return _closes_without_io(session) and session._is_clean()


if _AsyncSessionContextManager is not None:

    class _FastSessionContextManager(_AsyncSessionContextManager):  # type: ignore[type-arg,misc]
        """``async with sessionmaker.begin() as session``: SQLAlchemy runs the exit
        in a task of its own behind a shield so that a cancellation cannot abandon a
        commit or a close halfway. When the exit has nothing to wait for, it runs
        in place instead."""

        __slots__ = ()

        async def __aexit__(
            self, type_: object, value: object, traceback: object
        ) -> None:
            session = self.async_session
            if type(session).close is FastAsyncSession.close and _exits_without_io(
                session.sync_session
            ):
                await self.trans.__aexit__(type_, value, traceback)
                await session.__aexit__(type_, value, traceback)
                return
            await super().__aexit__(type_, value, traceback)


class FastAsyncSession(AsyncSession):
    """An ``AsyncSession`` that serves the reads that are safe to serve at driver
    speed (see the module docstring) and leaves everything else to SQLAlchemy."""

    _fast_reads: bool = True

    def __init__(
        self, *args: Any, fast_reads: bool | None = None, **kwargs: Any
    ) -> None:
        if type(self).sync_session_class is Session:
            kwargs.setdefault("sync_session_class", FastSession)
        super().__init__(*args, **kwargs)
        if fast_reads is not None:
            self._fast_reads = fast_reads
        self.sync_session._fast_reads = self._fast_reads  # type: ignore[attr-defined]

    def _fast_db(
        self,
        statement: Any,
        params: Any,
        execution_options: Any,
        bind_arguments: Any,
        kw: Mapping[str, Any],
    ) -> FastDB | None:
        if not self._fast_reads or bind_arguments or kw:
            return None
        if params is not None and not isinstance(params, Mapping):
            return None
        if not _statement_eligible(statement):
            return None
        session = self.sync_session
        if not _session_ready(session):
            return None
        try:
            bind = session.get_bind(clause=statement)
        except Exception:  # noqa: BLE001 - no bind for this statement: let SQLAlchemy say so
            return None
        if not _bind_ok(bind):
            return None
        return _db_for(bind)

    def _maker_context_manager(self) -> Any:
        if _AsyncSessionContextManager is None:
            return super()._maker_context_manager()
        return _FastSessionContextManager(self)

    async def close(self) -> None:
        session = self.sync_session
        if _closes_without_io(session):
            session.close()
            return
        await super().close()

    async def __aexit__(self, type_: object, value: object, traceback: object) -> None:
        session = self.sync_session
        if type(self).close is FastAsyncSession.close and _closes_without_io(session):
            session.close()
            return
        await super().__aexit__(type_, value, traceback)

    async def execute(  # type: ignore[override]
        self,
        statement: Any,
        params: Any = None,
        *,
        execution_options: Any = util.EMPTY_DICT,
        bind_arguments: Any = None,
        **kw: Any,
    ) -> Any:
        if execution_options and execution_options.get(_OPT_KEY, True) is False:
            return await super().execute(
                statement,
                params,
                execution_options=execution_options,
                bind_arguments=bind_arguments,
                **kw,
            )
        db = self._fast_db(statement, params, execution_options, bind_arguments, kw)
        if db is not None and not execution_options:
            try:
                result = await db.execute(statement, params)
            except NotFast:
                pass
            else:
                if self.sync_session._transaction is None:
                    self.sync_session._autobegin_t()
                return result
        return await super().execute(
            statement,
            params,
            execution_options=execution_options,
            bind_arguments=bind_arguments,
            **kw,
        )


def fast_sessionmaker(bind: Any, **kwargs: Any) -> async_sessionmaker[FastAsyncSession]:
    """``async_sessionmaker(bind, class_=FastAsyncSession, expire_on_commit=False)``."""
    kwargs.setdefault("expire_on_commit", False)
    return async_sessionmaker(bind, class_=FastAsyncSession, **kwargs)
