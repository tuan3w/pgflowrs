"""pgflowrs.asyncapi — a native asyncio PostgreSQL driver over the Rust engine.

The engine (libsqlahydrate.so) is a sans-IO PostgreSQL protocol core, one per
handle: it never touches a socket. The event loop's own transport owns the
connection; what it reads is fed to the engine and what the engine wants sent
is written back. This module is the asyncio surface: :func:`connect`,
:class:`AsyncConnection`, :class:`AsyncCursor`, and :class:`Pool`.

The driver never blocks the event loop, and no worker thread is involved per
statement; concurrency comes from holding several connections (a :class:`Pool`).

SQL, placeholders, parameter binding and the returned Python types are the
DBAPI's, unchanged: ``%s`` / ``%(name)s`` placeholders, the same SQLSTATE ->
exception mapping, and asyncpg's type surface (``Decimal``, ``uuid.UUID``,
``date``/``time``/``datetime``, ``timedelta``, ``bytes``). One source of truth:
this module imports the DBAPI's translation, decoding and error helpers rather
than re-implementing them.

Usage::

    import asyncio
    import pgflowrs.asyncapi as pg

    async def main():
        conn = await pg.connect("postgresql://user:pass@host/db")
        cur = conn.cursor()
        await cur.execute("SELECT id, name FROM users WHERE age > %s", (21,))
        for row in await cur.fetchall():
            print(row)
        await conn.commit()
        await conn.close()

    asyncio.run(main())

A pool reuses connections across tasks::

    pool = pg.create_pool("postgresql://user:pass@host/db", max_size=10)
    async with pool.acquire() as conn:
        cur = conn.cursor()
        await cur.execute("SELECT 1")
        print(await cur.fetchone())
    await pool.close()
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import ctypes
import json
import json.decoder
import os
import re
import socket
import ssl
from collections.abc import Mapping, Sequence
from functools import lru_cache
from operator import itemgetter
from time import perf_counter
from typing import Any

from ._lib import _finish, _lib, _take, _view
from ._tls import DEFAULT_CONNECT_TIMEOUT, TLSConfig, open_tls
from ._tls import resolve as resolve_tls
from ._tls import split as split_tls
from .dbapi import (
    _ITERSIZE,
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    TLSError,
    TLSNotSupportedError,
    Warning,
    _apply_plan,
    _begin_statement,
    _cast_groups,
    _connect_error,
    _declare_statement,
    _dump_params,
    _dump_rows,
    _dumps,
    _engine_args,
    _is_batchable_insert,
    _loads_envelope,
    _merge_aliases,
    _parse_dsn,
    _plan_for_oids,
    _quote_ident,
    _raise_for_envelope,
    _session_readonly_statement,
    _translate_paramstyle,
    _uniform_shape,
)

__all__ = [
    "AsyncConnection",
    "AsyncCursor",
    "DataError",
    "DatabaseError",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "Pipeline",
    "PipelineAborted",
    "PipelineResult",
    "Pool",
    "PoolTimeoutError",
    "ProgrammingError",
    "TLSError",
    "TLSNotSupportedError",
    "Warning",
    "connect",
    "create_pool",
]

# Set by pgflowrs.__init__ so a SQLAlchemy dialect can retrieve it (its
# import_dbapi returns these modules).
__version__: str

# The asyncio driver does TLS (``sslmode``, ``ssl``, ...); the synchronous one does not.
SUPPORTS_TLS = True


@lru_cache(maxsize=4096)
def _statement(
    sql: str,
) -> tuple[bytes, tuple[str | None, ...], int, tuple[tuple[str, ...], ...]]:
    """A statement's translated SQL (as the bytes the FFI takes), its parameter
    order, how it binds (0 none, 1 all named, 2 all positional, 3 mixed) and
    the groups of binds that may share a parameter (``_cast_groups``)."""
    translated, order = _translate_paramstyle(sql)
    named = sum(name is not None for name in order)
    if not order:
        kind = 0
    elif named == len(order):
        kind = 1
    elif named == 0:
        kind = 2
    else:
        kind = 3
    return translated.encode("utf-8"), order, kind, _cast_groups(sql)


def _encode_params(
    sql: str,
    params: Sequence[Any] | Mapping[str, Any] | None,
) -> tuple[bytes, bytes | None]:
    """Translate one statement's placeholders and encode its parameters.

    Returns the ``(sql, payload)`` pair the FFI takes: the SQL with ``%s`` /
    ``%(name)s`` translated to ``$n``, and the parameters as a JSON array
    (``None`` when the statement has no placeholders). Raises the same
    :class:`ProgrammingError` the DBAPI raises for a missing, extra or
    mis-shaped parameter, so an error means the same thing on both drivers.
    """
    translated, order, kind, groups = _statement(sql)
    if params is None:
        if order:
            raise InterfaceError(
                f"the statement has {len(order)} placeholder(s) but no "
                "parameters were given"
            )
        return translated, None
    if params.__class__ is dict or isinstance(params, Mapping):
        if kind >= 2:
            raise InterfaceError(
                "argument formats can't be mixed: positional placeholders "
                "with a mapping of parameters"
            )
        if groups:
            alias = _merge_aliases(groups, params)
            if alias:
                merged, order = _translate_paramstyle(sql, alias)
                translated = merged.encode("utf-8")
        try:
            values = [params[name] for name in order]
        except KeyError:
            for name in order:
                if name not in params:
                    raise InterfaceError(f"missing parameter {name!r}") from None
            raise
        payload = _dump_params(values)
    else:
        if kind == 1 or kind == 3:
            raise InterfaceError(
                "argument formats can't be mixed: named placeholders "
                "with a sequence of parameters"
            )
        if len(params) != len(order):
            raise InterfaceError(f"expected {len(order)} parameters, got {len(params)}")
        payload = _dump_params(params)
    return translated, payload


_NAME_OID = itemgetter("name", "oid")
# A statement returns the same columns every time, so the DBAPI description and
# the decoder plan are built once per distinct column list, not per execution.
_COLUMN_INFO: dict[tuple[Any, ...], tuple[list[tuple[Any, ...]], Any]] = {}


def _columns_info(
    columns: list[dict[str, Any]], native_inet_types: bool = True
) -> tuple[list[tuple[Any, ...]], Any]:
    try:
        sig = tuple(map(_NAME_OID, columns))
    except KeyError:
        sig = tuple((c.get("name", ""), c.get("oid", 0)) for c in columns)
    key = (native_inet_types, *sig)
    info = _COLUMN_INFO.get(key)
    if info is None:
        description = [
            (str(name), int(oid), None, None, None, None, None) for name, oid in sig
        ]
        plan = _plan_for_oids(tuple(int(oid) for _, oid in sig), native_inet_types)
        if len(_COLUMN_INFO) >= 4096:
            _COLUMN_INFO.clear()
        info = _COLUMN_INFO[key] = (description, plan)
    return info


class _Shape:
    """The columns of a statement's result as the engine named them: it answers a
    request that carries a result's signature (``known``) with ``"sig"`` and leaves
    the columns out. Holding the columns and their DBAPI description and decoder plan
    saves the engine rendering them, the parse of 18 small dicts and the lookup of
    the plan on every execution of the statement."""

    __slots__ = ("columns", "info", "sig", "suffix")

    def __init__(self, sig: int, columns: list[dict[str, Any]]) -> None:
        self.sig = sig
        self.columns = columns
        self.suffix = b"," + str(sig).encode("ascii") + b"]"
        self.info: dict[bool, tuple[list[tuple[Any, ...]], Any]] = {}


# Translated statement text -> the shape its last answer had. Only a request's own reference to a
# shape is used to read its reply, so the table can be emptied at any time.
_SHAPES: dict[bytes, _Shape] = {}
_SHAPES_LIMIT = 4096


def _note_shape(
    sql: bytes, shape: _Shape | None, item: dict[str, Any], native_inet_types: bool
) -> None:
    """Read the signature of a reply to ``sql`` (asked for with ``shape``, or with
    none): remember the columns it names; or, when the engine left them out (they
    are ``shape``'s), put the shape's description and plan in the reply as ``_info``."""
    columns = item.get("columns")
    if columns is None:
        if shape is not None and item["sig"] == shape.sig:
            info = shape.info.get(native_inet_types)
            if info is None:
                info = shape.info[native_inet_types] = _columns_info(
                    shape.columns, native_inet_types
                )
            item["_info"] = info
        return
    if columns and (shape is None or shape.sig != item["sig"]):
        if len(_SHAPES) >= _SHAPES_LIMIT:
            _SHAPES.clear()
        _SHAPES[sql] = _Shape(item["sig"], columns)


def _encode_rows(sql: str, rows: Sequence[Any]) -> tuple[bytes, bytes]:
    """Translate an ``executemany`` statement and encode its rows.

    ``rows`` is the per-row parameters (uniform: all mappings or all
    sequences). Returns the single-row ``INSERT ... VALUES`` the FFI takes and
    the JSON array of parameter columns; the engine renders the rows as
    one statement. Raises :class:`InterfaceError` when the statement has no
    VALUES clause or a row's shape does not match, as the DBAPI does.
    """
    translated, order = _translate_paramstyle(sql)
    payload = _dump_rows(order, rows, InterfaceError)
    if translated.upper().rfind("VALUES") < 0:
        raise InterfaceError("executemany batching needs a VALUES clause")
    return translated.encode("utf-8"), payload


# What the engine returns for a result large enough that rendering it is left
# to a worker thread (`ffi_conn_finish`): the rows are fetched, not yet encoded.
_DEFERRED = b'{"deferred":true}'

# The JSON decoder's scanner: `json.loads` wraps it in two Python-level calls
# and a whitespace match (~430 ns a statement) the engine's envelope needs none of.
_scan_once = json.decoder.JSONDecoder().scan_once

# Set to ``1``: the connections use the engine's separate calls (``ffi_conn_submit``,
# ``_feed``, ``_out``, ``_result``) instead of the combined ones (``ffi_conn_submit_io``,
# ``ffi_conn_feed_io``). Same results, a little more CPU per statement: a way to rule the
# combined calls out when something is wrong. Without them a reply's columns are
# never left out by signature either.
_NO_COMBINED_CALLS = os.environ.get(
    "PGFLOWRS_NO_COMBINED_CALLS", ""
).strip().lower() in ("1", "true", "yes", "on")

_LAZY_BEGIN_ENV = os.environ.get("PGFLOWRS_LAZY_BEGIN", "").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)


def _truthy(value: Any) -> bool:
    """A ``lazy_begin`` option: a bool, or the string a URL query carries."""
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return bool(value)


# What a statement does to the transaction block (see ``begin_needed``).
_STMT_OPENS = 0  # opens the block (the default)
_STMT_CONTROL = (
    1  # BEGIN / COMMIT / ROLLBACK / RELEASE / START (SAVEPOINT needs a block)
)
_STMT_SELECT = 2  # a plain SELECT: no block needed under lazy_begin
_STMT_SET = 3  # SET ...: may change the session isolation level

# A SELECT that writes or locks must stay inside the transaction block. A comment
# anywhere in it keeps it inside too: ``FOR /* x */ UPDATE`` hides the lock from
# the pattern, and a comment cannot be cut out without parsing the quoting.
_SELECT_SIDE_EFFECTS = re.compile(
    r"\bFOR\s+(NO\s+KEY\s+)?(UPDATE|SHARE)\b|\bFOR\s+KEY\s+SHARE\b|\bINTO\b"
    r"|\b(nextval|setval)\b|\bpg_\w*advisory\w*|\bset_config\b|\blo_\w+"
    r"|\bdblink\w*|\bpg_notify\b|\bpg_logical_emit_message\b|\bpg_export_snapshot\b"
    # what a transaction answers once for all its statements
    r"|\btxid_\w+|\bpg_current_(xact_id|snapshot)\w*|\bpg_snapshot_\w+"
    r"|/\*|--",
    re.IGNORECASE,
)
_ISOLATION = re.compile(
    r"(?:ISOLATION\s+LEVEL|\bdefault_transaction_isolation\s*(?:=|\bTO\b)\s*['\"]?)"
    r"\s*(READ\s+COMMITTED|READ\s+UNCOMMITTED|REPEATABLE\s+READ|SERIALIZABLE)",
    re.IGNORECASE,
)


@lru_cache(maxsize=8192)
def _classify(sql: str) -> int:
    stripped = sql.lstrip()
    head = stripped.split(None, 1)[0].upper() if stripped else ""
    if head in ("BEGIN", "COMMIT", "ROLLBACK", "RELEASE", "START"):
        return _STMT_CONTROL
    if head == "SET":
        return _STMT_SET
    if head == "SELECT" and not _SELECT_SIDE_EFFECTS.search(stripped):
        return _STMT_SELECT
    return _STMT_OPENS


@lru_cache(maxsize=4096)
def _sql_json(translated: bytes) -> bytes:
    return json.dumps(translated.decode("utf-8")).encode("ascii")


def _pipeline_item(sql: str, params: Any) -> bytes:
    """One statement of a pipeline payload: ``[sql, params]`` as JSON."""
    translated, payload = _encode_params(sql, params)
    return b"[" + _sql_json(translated) + b"," + (payload or b"null") + b"]"


_READS = re.compile(
    r"\s*(?:--[^\n]*\n\s*|/\*.*?\*/\s*)*\(*\s*(?:select|values|with)\b", re.IGNORECASE | re.DOTALL
)
_WRITES = re.compile(r"\b(?:insert|update|delete|merge)\b", re.IGNORECASE)


def _reads_only(sql: str) -> bool:
    """Whether ``sql`` can only read: it starts as a query and names no write keyword
    (conservative: ``FOR UPDATE`` or a quoted column named ``update`` count as writes)."""
    return _READS.match(sql) is not None and _WRITES.search(sql) is None


def _dump_documents(results: Sequence[Any]) -> bytes:
    """``[[{...}, ...], ...]`` for pipeline results, one array of row objects per statement:
    the shape the engine renders, built from the decoded rows."""
    documents = []
    for result in results:
        names = [column[0] for column in result.description] if result.description else []
        documents.append([dict(zip(names, row)) for row in result.rows])
    return _dumps(documents).encode("utf-8")

_ST_RESULT = 1  # a statement's envelope is ready (ffi_conn_result)
_ST_READY = 2  # the session is up
_ST_OUT = 4  # bytes are waiting to be written (ffi_conn_out)
_ST_FAILED = 8  # the connection has failed
_ST_DEFERRED = 16  # the result is the deferred marker (combined calls only)

# Statements waiting for a reply across every connection in the process. A large
# result is rendered on a worker thread only while another statement could be
# waiting for the event loop's thread.
_IN_FLIGHT = [0]

_RECV_BUFFER = 1 << 17  # what one read of a selector-loop connection takes at most
_RES_BUFFER = (
    1 << 16
)  # the largest envelope a combined call copies into Python's buffer


def _render_copy(lib: Any, handle: Any) -> bytes:
    """``_finish`` on a worker thread, copied out of the engine's buffer: the
    awaiter parses it after the thread is gone, when ``close`` may have freed it."""
    return bytes(_finish(lib, handle))


class _Reply:
    """The future the awaiter of a statement waits on.

    A stdlib future hands its waiter to the loop (``call_soon``): the task resumes one
    loop iteration after the reply was read, which costs the loop another turn (an
    ``epoll_wait`` and its bookkeeping, several microseconds, for what is a few
    lines of work). ``deliver`` runs the waiter's callbacks, each in its own context
    as the loop would, right away: the task resumes inside the protocol callback that
    read the reply. Only for a caller that is not itself inside a task (a protocol
    callback is not): a task cannot be resumed from inside another one. Everything
    else (``set_result`` from a task, ``cancel``, a result set after the waiter
    left) goes through the loop like a future's.
    """

    __slots__ = (
        "_asyncio_future_blocking",
        "_callbacks",
        "_exception",
        "_loop",
        "_message",
        "_state",
        "_value",
    )

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._asyncio_future_blocking = False
        self._callbacks: list[tuple[Any, Any]] = []
        self._exception: BaseException | None = None
        self._message: Any = None
        self._state = 0  # 0 pending, 1 finished, 2 cancelled
        self._value: Any = None

    def get_loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    def done(self) -> bool:
        return self._state != 0

    def cancelled(self) -> bool:
        return self._state == 2

    def result(self) -> Any:
        if self._state == 2:
            raise (
                asyncio.CancelledError(self._message)
                if self._message is not None
                else asyncio.CancelledError()
            )
        if self._state == 0:
            raise asyncio.InvalidStateError("Result is not set.")
        if self._exception is not None:
            raise self._exception
        return self._value

    def exception(self) -> BaseException | None:
        if self._state == 2:
            raise (
                asyncio.CancelledError(self._message)
                if self._message is not None
                else asyncio.CancelledError()
            )
        if self._state == 0:
            raise asyncio.InvalidStateError("Exception is not set.")
        return self._exception

    def add_done_callback(self, fn: Any, *, context: Any = None) -> None:
        if context is None:
            context = contextvars.copy_context()
        if self._state:
            self._loop.call_soon(fn, self, context=context)
        else:
            self._callbacks.append((fn, context))

    def remove_done_callback(self, fn: Any) -> int:
        kept = [item for item in self._callbacks if item[0] != fn]
        removed = len(self._callbacks) - len(kept)
        self._callbacks = kept
        return removed

    def set_result(self, value: Any) -> None:
        if self._state:
            raise asyncio.InvalidStateError(f"invalid state: {self}")
        self._value = value
        self._state = 1
        self._schedule()

    def set_exception(self, exception: BaseException | type[BaseException]) -> None:
        if self._state:
            raise asyncio.InvalidStateError(f"invalid state: {self}")
        if isinstance(exception, type):
            exception = exception()
        self._exception = exception
        self._state = 1
        self._schedule()

    def cancel(self, msg: Any = None) -> bool:
        if self._state:
            return False
        self._message = msg
        self._state = 2
        self._schedule()
        return True

    def deliver(self, value: Any) -> None:
        """``set_result`` that resumes the waiter now (see the class docstring)."""
        self._value = value
        self._state = 1
        callbacks = self._callbacks
        if not callbacks:
            return
        self._callbacks = []
        loop = self._loop
        for fn, context in callbacks:
            try:
                context.run(fn, self)
            except (KeyboardInterrupt, SystemExit):
                raise
            except BaseException as exc:  # noqa: BLE001  as the loop does for a callback
                loop.call_exception_handler(
                    {
                        "message": "Exception in callback of a statement's reply",
                        "exception": exc,
                    }
                )

    def _schedule(self) -> None:
        callbacks = self._callbacks
        if callbacks:
            self._callbacks = []
            call_soon = self._loop.call_soon
            for fn, context in callbacks:
                call_soon(fn, self, context=context)

    def __await__(self) -> Any:
        if not self._state:
            self._asyncio_future_blocking = True
            yield self
        if not self._state:
            raise RuntimeError("await wasn't used with future")
        return self.result()

    __iter__ = __await__


class _ConnState(asyncio.Protocol):
    """The connection's engine handle, transaction flag and in-flight state, and
    the asyncio protocol of its socket.

    The engine is a sans-IO protocol core: the event loop's transport owns the
    socket, ``data_received`` feeds what it read to the engine, and whatever the
    engine wants sent (``ffi_conn_out``) is written back to the transport. A
    statement is queued with ``ffi_conn_submit`` and its result envelope comes
    out of ``ffi_conn_result`` when the reply has been fed in.

    One connection has one statement in flight (its owner awaits each call).
    """

    __slots__ = (
        "_delivered",
        "_fd",
        "_feed",
        "_free_pending",
        "_h",
        "_io",
        "_job_running",
        "_len",
        "_res_keep",
        "_res_view",
        "_submit",
        "_tw",
        "_unpinned",
        "autocommit",
        "closed",
        "connected",
        "deferrable",
        "encrypted",
        "failed",
        "fut",
        "fut_pins",
        "handle",
        "in_transaction",
        "inflight",
        "isolated",
        "isolation_known",
        "lazy_begin",
        "lib",
        "loop",
        "native_inet_types",
        "readonly",
        "rendering",
        "replied",
        "session_dirty",
        "session_readonly",
        "target",
        "transport",
    )

    def __init__(self, handle: Any, lib: Any, loop: asyncio.AbstractEventLoop) -> None:
        self.handle: Any = handle
        self.lib = lib
        self.loop = loop
        self.in_transaction = False
        self.closed = False
        self.encrypted = False  # set by ``_tls.open_tls`` once the session is TLS
        self.failed = False
        self.inflight = False
        self.fut: asyncio.Future[bytes] | None = None
        self.rendering: asyncio.Future[bytes] | None = None
        # The engine's result buffer (and a deferred result's rows) must outlive
        # whoever still reads it: ``_delivered`` is the future whose awaiter has
        # not yet parsed its result, ``_job_running`` a render on a worker
        # thread. ``close`` frees the handle only once neither is left.
        self.fut_pins = False
        self.replied = 0.0  # perf_counter() when the last result came in
        self._delivered: asyncio.Future[bytes] | None = None
        self._job_running = False
        self._free_pending: Any = None
        self._unpinned: asyncio.Future[None] | None = None
        self.lazy_begin = False
        self.isolated = False
        self.isolation_known = False
        self.autocommit = False
        self.readonly: bool | None = None
        self.deferrable: bool | None = None
        # An autocommit connection's ``readonly`` is the session's
        # ``default_transaction_read_only`` (a ``BEGIN READ ONLY`` never happens there):
        # ``session_readonly`` is what the server holds, ``session_dirty`` that it
        # differs from what the connection asks for (``note_session``)
        self.session_readonly: bool | None = None
        self.session_dirty = False
        self.native_inet_types = True
        self.transport: asyncio.Transport | None = None
        self.target: dict[str, Any] = {}
        self.connected: asyncio.Future[None] | None = None
        self._len = ctypes.c_size_t()
        # The combined engine calls (see ``enable_io``); None until then
        self._io: Any = None
        self._fd = -1  # the socket the engine may write to itself, or -1
        self._tw = False  # the transport may hold bytes of its own
        self._h: Any = None
        self._submit: Any = None
        self._feed: Any = None
        self._res_keep: Any = None
        self._res_view: Any = None

    # -- the transport's side --------------------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        keepalive = self.target.get("keepalive")
        sock = transport.get_extra_info("socket")
        if (
            keepalive is not None
            and sock is not None
            and sock.family != getattr(socket, "AF_UNIX", None)
        ):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                sock.setsockopt(
                    socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, keepalive["idle"]
                )
                if keepalive.get("interval"):
                    sock.setsockopt(
                        socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, keepalive["interval"]
                    )
                if keepalive.get("retries"):
                    sock.setsockopt(
                        socket.IPPROTO_TCP, socket.TCP_KEEPCNT, keepalive["retries"]
                    )
            except (OSError, AttributeError):
                pass
        try:
            self._flush()
        except BaseException as exc:  # noqa: BLE001
            self._callback_failed(exc)

    # Every method the loop calls (``connection_made``, ``data_received``,
    # ``buffer_updated``, ``connection_lost``) catches what its callee raises: the
    # loop would log an exception that escapes a callback and carry on, and the
    # statement waiting for the reply this callback was to deliver would wait for ever.
    # What is not known after a failure (how far the engine got) cannot be repaired, so
    # the connection is dropped (``_callback_failed``) and its waiters fail.

    def data_received(self, data: bytes) -> None:
        handle = self.handle
        if handle is not None:
            try:
                if self._io is not None:
                    fd = self._out_fd()
                    self._after(
                        self._feed(self._h, data, len(data), fd, self._io), True
                    )
                else:
                    self._after(self.lib.ffi_conn_feed(handle, data, len(data)))
            except BaseException as exc:  # noqa: BLE001
                self._callback_failed(exc)

    def _callback_failed(self, exc: BaseException) -> None:
        """A protocol callback raised: the connection's state is unknown. Fail whoever
        waits on it and drop it (the pool will not hand it out again); a
        ``KeyboardInterrupt`` or ``SystemExit`` goes on to the loop once that is done."""
        self.failed = True
        self._abort(exc)
        transport = self.transport
        if transport is not None:
            with contextlib.suppress(Exception):  # nothing left to do for a dead transport
                transport.abort()
        if not isinstance(exc, Exception):
            raise exc

    @staticmethod
    def _as_error(exc: BaseException) -> Error:
        """``exc`` if it is a DBAPI error, else an ``InterfaceError`` that says what
        happened to the connection."""
        if isinstance(exc, Error):
            return exc
        error = InterfaceError(
            "connection closed: its engine call or callback failed "
            f"({exc.__class__.__name__}: {exc})"
        )
        error.__cause__ = exc
        return error

    def _submit_failed(self, exc: Exception) -> Error:
        """Sending a statement or reading its result raised: how far the engine got is
        unknown, so the connection is dropped. The error the caller raises."""
        self._callback_failed(exc)
        return self._as_error(exc)

    def _abort(self, exc: BaseException) -> None:
        """Fail what waits on this connection with ``exc`` (see ``_as_error``)."""
        self.inflight = False
        error = self._as_error(exc)
        for fut in (self.fut, self.connected):
            if fut is not None and not fut.done():
                fut.set_exception(error)
                fut.exception()  # retrieved: a waiter that left must not leave a log behind
        self.fut = None

    def connection_lost(self, exc: Exception | None) -> None:
        self.transport = None
        self._fd = -1
        handle = self.handle
        if handle is not None:
            self.failed = True
            try:
                self._after(self.lib.ffi_conn_eof(handle))
            except BaseException as error:
                self._abort(error)
                if not isinstance(error, Exception):
                    raise
            # whoever still waits has nothing to wait for: no reply comes on a lost
            # connection, whatever the engine made of the end of the stream
            connected = self.connected
            if (
                self.inflight
                or self.fut is not None
                or (connected is not None and not connected.done())
            ):
                self._abort(
                    InterfaceError("connection closed: the server closed the connection")
                )

    def _flush(self) -> None:
        ptr = self.lib.ffi_conn_out(self.handle, ctypes.byref(self._len))
        if ptr:
            transport = self.transport
            if transport is not None:
                self._tw = True
                transport.write(ctypes.string_at(ptr, self._len.value))

    def _result(self) -> bytes | memoryview:
        """The finished statement's envelope, read from the engine's buffer."""
        ptr = self.lib.ffi_conn_result(self.handle, ctypes.byref(self._len))
        return _view(ptr, self._len.value)

    def enable_io(self) -> None:
        """Use the engine's combined calls from now on (``ffi_conn_submit_io``,
        ``ffi_conn_feed_io``): a statement is submitted, its request written to the
        socket and its result handed over in one call. The engine writes the
        request to the socket itself while the transport holds no bytes of its own
        (``_tw``), and copies the envelope into a buffer of ours (``_res_view``)
        instead of lending its own."""
        lib = self.lib
        io = (ctypes.c_size_t * 8)()
        res = bytearray(_RES_BUFFER)
        keep = (ctypes.c_char * _RES_BUFFER).from_buffer(res)
        io[4] = ctypes.addressof(keep)
        io[5] = _RES_BUFFER
        transport = self.transport
        # Under TLS the engine must not write to the socket itself: its bytes would
        # bypass the encryption. Its requests then go out through the transport.
        # Fail closed: the engine never writes to the socket itself of a connection that
        # is, or might be, encrypted (its bytes would bypass the encryption).
        encrypted = self.encrypted or (
            transport is not None and transport.get_extra_info("ssl_object") is not None
        )
        sock = (
            transport.get_extra_info("socket") if transport and not encrypted else None
        )
        try:
            self._fd = sock.fileno() if sock is not None else -1
        except (OSError, AttributeError):
            self._fd = -1
        self._tw = True  # the first statement finds out whether the transport is empty
        self._res_keep = (res, keep)
        self._res_view = memoryview(res)
        self._h = ctypes.c_void_p(self.handle)
        self._submit = lib.submit_io
        self._feed = lib.feed_io
        self._io = io

    def _out_fd(self) -> int:
        """The socket to let the engine write to, or -1: not while the transport is
        closing (its descriptor may be closed already and taken by another socket) and
        not while it holds bytes of its own that must go first."""
        transport = self.transport
        if transport is None or transport.is_closing():
            return -1
        if self._tw:
            if transport.get_write_buffer_size():
                return -1
            self._tw = False
        return self._fd

    def _write_rest(self) -> None:
        """Write what the engine did not (``_io[1]`` bytes at ``_io[0]``) through the
        transport."""
        io = self._io
        transport = self.transport
        if transport is not None and io[1]:
            self._tw = True
            transport.write(ctypes.string_at(io[0], io[1]))

    def _after(self, status: int, fast: bool = False) -> None:
        """React to what the engine reported after it was fed or asked (``fast``:
        by a combined call, which already wrote what it could and put the result
        in ``_io``)."""
        if status & _ST_OUT:
            if fast:
                self._write_rest()
            else:
                self._flush()
        if status & _ST_FAILED:
            self.failed = True
        connected = self.connected
        if connected is not None and not connected.done():
            if status & _ST_READY:
                connected.set_result(None)
            elif status & _ST_FAILED:
                connected.set_exception(self._failure())
        if status & _ST_RESULT:
            self.replied = perf_counter()
            raw = self._io_result(status) if fast else self._result()
            self.inflight = False
            fut = self.fut
            if fut is not None:
                self.fut = None
                if not fut.done():
                    if self.fut_pins:
                        self._delivered = fut
                    # last: a ``_Reply`` resumes its waiter right here, which may
                    # use the connection again
                    if fut.__class__ is _Reply:
                        fut.deliver(raw)
                    else:
                        fut.set_result(raw)

    def _io_result(self, status: int) -> bytes | memoryview:
        """The envelope a combined call reported: the deferred marker, a view of
        our buffer, or (too large for it) the engine's own."""
        if status & _ST_DEFERRED:
            return _DEFERRED
        io = self._io
        size = io[2]
        ptr = io[3]
        if ptr:
            return _view(ptr, size)
        return self._res_view[:size]

    def _failure(self) -> OperationalError:
        """The exception for the connection's failure before it was up (the server's
        ErrorResponse with its SQLSTATE, or a closed or malformed stream)."""
        raw = _take(self.lib, self.lib.ffi_conn_failure(self.handle))
        return _connect_error(raw, prefix="connect: ")

    # -- statements ------------------------------------------------------------------------

    def note_session(self) -> None:
        """Recompute whether the session's read-only default is out of date: it is
        ``readonly`` on an autocommit connection and the server's own otherwise."""
        want = self.readonly if self.autocommit else None
        self.session_dirty = want is not self.session_readonly

    async def _apply_session(self) -> None:
        """Send the ``SET`` that brings ``default_transaction_read_only`` to what the
        connection asks for, before the statement that found it out of date: once
        per change, in the statement's own wait for an idle connection."""
        await self.idle()
        if not self.session_dirty:
            return
        previous = self.session_readonly
        want = self.readonly if self.autocommit else None
        self.session_readonly = want
        self.session_dirty = False
        try:
            await self.exec_query(_session_readonly_statement(want), None)
        except BaseException:
            self.session_readonly = previous  # not known to be in force: send it again
            self.note_session()
            raise

    async def exec_query(
        self,
        sql: str | bytes,
        params_json: bytes | None,
        begin: bool = False,
        many: bool = False,
        known: int = 0,
        native: Any = None,
    ) -> dict[str, Any]:
        """Run one statement, opening a transaction first in the same engine
        call when ``begin``; return the parsed envelope, raising the DBAPI's
        exception for an error envelope. With ``many`` the statement is an
        ``executemany``'s single-row INSERT and ``params_json`` the array of
        parameter columns (one array per placeholder). A nonzero ``known`` asks
        for the result's columns as a signature (``sig``), and to leave them out
        when it is the one given (see ``PreparedQuery``). ``native``: the shape's
        ``pgflowrs_native.Decoder``, which builds the records of the reply while
        parsing it (they come back under ``records``)."""
        if self.session_dirty:
            await self._apply_session()
        while (
            self.rendering is not None or self.inflight or self._delivered is not None
        ):
            await self._settle()
        handle = self.handle
        if handle is None:
            raise InterfaceError("connection is closed")
        sql_bytes = sql if sql.__class__ is bytes else sql.encode("utf-8")
        io = self._io
        if io is not None:
            track = not known and not many
            shape = None
            if track:
                # the caller leaves the columns to us: ask for their signature, and
                # have the engine leave them out when the statement's are known
                shape = _SHAPES.get(sql_bytes)
                known = 1 if shape is None else shape.sig
            try:
                io[6] = known
                status = self._submit(
                    self._h,
                    sql_bytes,
                    params_json,
                    (1 if begin else 0)
                    | (2 if many else 0)
                    | (4 if _IN_FLIGHT[0] else 0),
                    self._out_fd(),
                    io,
                )
                if status & _ST_OUT:
                    self._write_rest()
            except Exception as exc:
                raise self._submit_failed(exc) from exc
            if status & _ST_RESULT:
                envelope = await self._complete(status, True, False, native)
                if track and "sig" in envelope:
                    _note_shape(sql_bytes, shape, envelope, self.native_inet_types)
                return envelope
            # the reply is still to come: ``_complete``'s wait, without its frame
            self.inflight = True
            fut = self.fut = _Reply(self.loop)
            self.fut_pins = True
            in_flight = _IN_FLIGHT
            in_flight[0] += 1
            try:
                try:
                    raw = await fut
                finally:
                    in_flight[0] -= 1
                if raw.__class__ is bytes and raw == _DEFERRED:
                    raw = await self._render()
                envelope = self._parse(raw, native)
                if track and "sig" in envelope:
                    _note_shape(sql_bytes, shape, envelope, self.native_inet_types)
                return envelope
            finally:
                if self._delivered is fut:
                    self._delivered = None
                    self._released()
        try:
            status = self.lib.ffi_conn_submit(
                handle, sql_bytes, params_json, begin, many, 1 if _IN_FLIGHT[0] else 0
            )
            if status & _ST_OUT:
                self._flush()
        except Exception as exc:
            raise self._submit_failed(exc) from exc
        return await self._complete(status, False, False, native)

    async def exec_query_json(
        self, sql: bytes, params_json: bytes | None, begin: bool, spec: bytes
    ) -> bytes | dict[str, Any]:
        """``exec_query`` for ``find_json``: the engine renders the rows by ``spec``
        (see ``pgflowrs.orm.reader``) and the result is the finished JSON array as
        ``bytes``; or the envelope ``{"json_unsupported": True}`` when the engine
        could not render this result (an error raises, as for ``exec_query``). Like
        any statement it waits for the connection to be idle, goes out in the
        engine's combined call and is delivered by the protocol callback."""
        if self.session_dirty:
            await self._apply_session()
        while (
            self.rendering is not None or self.inflight or self._delivered is not None
        ):
            await self._settle()
        handle = self.handle
        if handle is None:
            raise InterfaceError("connection is closed")
        io = self._io
        try:
            if io is not None:
                status = self.lib.submit_json_io(
                    self._h, sql, params_json, 1 if begin else 0, spec, self._out_fd(), io
                )
                if status & _ST_OUT:
                    self._write_rest()
            else:
                status = self.lib.ffi_conn_submit_json(
                    handle, sql, params_json, begin, spec
                )
                if status & _ST_OUT:
                    self._flush()
        except Exception as exc:
            raise self._submit_failed(exc) from exc
        return await self._complete(status, io is not None, True)

    async def _complete(
        self,
        status: int,
        fast: bool = False,
        json_out: bool = False,
        native: Any = None,
    ) -> Any:
        """Wait for the statement just submitted (``status``: what the submit
        reported; ``fast``: by a combined call, which left the result in ``_io``)
        and return its parsed envelope (``json_out``: a finished JSON array stays
        ``bytes``)."""
        in_flight = _IN_FLIGHT
        if status & _ST_RESULT:
            try:
                raw = self._io_result(status) if fast else self._result()
            except Exception as exc:
                raise self._submit_failed(exc) from exc
            if raw.__class__ is bytes and raw == _DEFERRED:
                raw = await self._render()
            return self._parse_json(raw) if json_out else self._parse(raw, native)
        self.inflight = True
        fut = self.fut = _Reply(self.loop)
        self.fut_pins = True
        in_flight[0] += 1
        try:
            try:
                raw = await fut
            finally:
                in_flight[0] -= 1
            if raw.__class__ is bytes and raw == _DEFERRED:
                raw = await self._render()
            return self._parse_json(raw) if json_out else self._parse(raw, native)
        finally:
            if self._delivered is fut:
                self._delivered = None
                self._released()

    def exec_nowait(self, sql: bytes) -> bool:
        """Send one statement and leave without waiting for its reply: the reply is
        read and dropped as the statement of a caller that gave up is, and the next
        statement of the connection waits for it (``_settle``). For a statement
        whose outcome nobody needs (the end of a transaction that wrote nothing,
        a ROLLBACK). False, and nothing sent, when the connection is not idle."""
        io = self._io
        if (
            io is None
            or self.handle is None
            or self.rendering is not None
            or self.inflight
            or self._delivered is not None
        ):
            return False
        try:
            io[6] = 0
            status = self._submit(self._h, sql, None, 0, self._out_fd(), io)
            if status & _ST_OUT:
                self._write_rest()
        except Exception as exc:
            raise self._submit_failed(exc) from exc
        if status & _ST_FAILED:
            self.failed = True
        if not status & _ST_RESULT:
            self.inflight = True
            self.fut = None
        return True

    def _parse_json(self, raw: bytes | memoryview) -> bytes | dict[str, Any]:
        if raw[:1] == b"[":
            return raw if raw.__class__ is bytes else bytes(raw)
        return self._parse(raw)

    async def _settle(self) -> None:
        """Wait until the connection can take a statement: no render on a worker
        thread, no statement in flight (an earlier caller abandoned it: its
        result is discarded) and no delivered result left to parse. Every wait
        leaves the future it waits on alone: a cancelled waiter must not cancel
        what the others wait for."""
        job = self.rendering
        if job is not None:
            await asyncio.wait([job])
            if self.rendering is job:
                self.rendering = None
        elif self.inflight:
            fut = self.fut
            if fut is None or fut.done():
                fut = self.fut = self.loop.create_future()
                self.fut_pins = False
            await asyncio.wait([fut])
        else:
            unpinned = self._unpinned
            if unpinned is None:
                unpinned = self._unpinned = self.loop.create_future()
            await asyncio.wait([unpinned])

    async def idle(self) -> None:
        """Wait until the connection can take a statement (see ``_settle``). A caller
        that decides whether to open a transaction (``begin_needed``) does it after
        this: a decision taken before the wait and abandoned by a cancellation during
        it would leave the transaction flag set with no ``BEGIN`` sent."""
        while (
            self.rendering is not None or self.inflight or self._delivered is not None
        ):
            await self._settle()

    def _released(self) -> None:
        """A reader of the engine's buffers is done: wake the statements waiting
        for it and run a free that ``close`` postponed."""
        if self._delivered is not None or self._job_running:
            return
        unpinned = self._unpinned
        if unpinned is not None:
            self._unpinned = None
            if not unpinned.done():
                unpinned.set_result(None)
        handle = self._free_pending
        if handle is not None:
            self._free_pending = None
            self.lib.ffi_conn_free(handle)

    async def _render(self) -> bytes | memoryview:
        """Render a deferred result on a worker thread. A cancelled wait leaves
        the thread running on the handle, so the next call waits for it."""
        handle = self.handle
        if handle is None:
            raise InterfaceError("connection is closed")
        try:
            job = self.loop.run_in_executor(None, _render_copy, self.lib, handle)
            self.rendering = job
            self._job_running = True
            job.add_done_callback(self._job_done)
            raw = await asyncio.shield(job)
        except Exception as exc:
            # the engine's result was not taken: what it holds is unknown
            raise self._submit_failed(exc) from exc
        self.rendering = None
        return raw

    def _job_done(self, _job: asyncio.Future[bytes]) -> None:
        self._job_running = False
        self._released()

    def _parse(self, raw: bytes | memoryview, native: Any = None) -> dict[str, Any]:
        value = native.loads(raw) if native is not None else None
        if value is None:
            value = _loads_envelope(raw)
        if value is None:
            text = bytes(raw).decode("utf-8") if raw else ""
            try:
                value = _scan_once(text, 0)[0]
            except (json.JSONDecodeError, StopIteration) as exc:
                raise InterfaceError(
                    f"engine returned non-JSON: {text[:200]!r}"
                ) from exc
        if isinstance(value, dict) and "error" in value:
            self._sync_transaction()
            _raise_for_envelope(value)
        return value if isinstance(value, dict) else {}

    def _sync_transaction(self) -> None:
        """A statement failed: if this connection believes a block is open (its
        ``BEGIN`` rode with the statement) but the server, whose last ReadyForQuery
        says idle, never opened one (the statement was refused before its flight
        went out), the next statement must open it: no block is open to hold it."""
        handle = self.handle
        if (
            self.in_transaction
            and handle is not None
            and self.lib.ffi_conn_txn_status(handle) == 73  # "I": idle
        ):
            self.in_transaction = False

    def begin_needed(self, sql: str) -> bool:
        """Whether the statement must open a transaction first (autocommit=False,
        PEP 249): the first statement outside one. Transaction-control
        statements do not open one, and with ``lazy_begin`` neither does a plain
        ``SELECT``. Marks the transaction open; the statement's engine call
        performs the BEGIN in the same pipeline."""
        if self.autocommit:
            return False
        if self.in_transaction and not self.lazy_begin:
            return False
        kind = _classify(sql)
        if kind == _STMT_SET and self.lazy_begin:
            self.note_isolation(sql)
        if self.in_transaction:
            return False
        if kind == _STMT_CONTROL:
            return False
        if (
            kind == _STMT_SELECT
            and self.lazy_begin
            and not self.isolated
            and self.readonly is None
            and self.deferrable is None
        ):
            return False
        self.in_transaction = True
        return True

    def note_isolation(self, sql: str) -> None:
        """Track the session's default isolation level from a statement that sets
        it: REPEATABLE READ and SERIALIZABLE need the transaction block for the
        snapshot to span statements."""
        match = _ISOLATION.search(sql)
        if match:
            level = " ".join(match.group(1).upper().split())
            self.isolated = level in ("REPEATABLE READ", "SERIALIZABLE")

    async def learn_isolation(self) -> None:
        """Read the session's default isolation level, once per connection, for the
        lazy transaction block: a block that does not open at a plain ``SELECT`` is
        sound only under READ COMMITTED (where a statement's snapshot is its own),
        and the level may come from the database, the role or the server's
        configuration, none of which the connection is told. Run outside a block."""
        if self.isolation_known:
            return
        envelope = await self.exec_query("SHOW default_transaction_isolation", None)
        rows = envelope.get("rows") or []
        level = str(rows[0][0]).lower() if rows and rows[0] else ""
        self.isolated = level != "read committed" and level != "read uncommitted"
        self.isolation_known = True

    async def _begin(self, sql: str) -> bool:
        """``begin_needed``, with a transaction that has characteristics
        (``readonly``/``deferrable``) opened by its own ``BEGIN`` here: the engine's
        pipelined BEGIN carries none. True when the engine is to open it."""
        if self.rendering is not None or self.inflight or self._delivered is not None:
            await self.idle()
        begin = self.begin_needed(sql)
        if begin and (self.readonly is not None or self.deferrable is not None):
            await self.exec_query(
                _begin_statement(self.readonly, self.deferrable), None
            )
            return False
        return begin

    async def execute(
        self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None
    ) -> dict[str, Any]:
        translated, payload = _encode_params(sql, params)
        return await self.exec_query(translated, payload, await self._begin(sql))

    async def execute_multi(self, sql: str, rows: Sequence[Any]) -> dict[str, Any]:
        translated, payload = _encode_rows(sql, rows)
        return await self.exec_query(
            translated.decode("utf-8"), payload, await self._begin(sql), many=True
        )

    async def execute_pipeline(
        self, statements: Sequence[tuple[str, Any]]
    ) -> dict[str, Any]:
        """Send ``statements`` (``(sql, params)`` pairs) as one pipeline and
        return the envelope: ``results`` (one result or error per statement) and
        ``sync_error`` when the commit of the implicit transaction failed.

        A transaction the statements need is opened first, in the same flight
        (``begin_needed`` over all of them: the first that needs one opens it);
        in an open transaction the pipeline joins it."""
        known = _SHAPES.get
        items: list[bytes] = []
        keys: list[bytes] = []
        shapes: list[_Shape | None] = []
        for sql, params in statements:
            translated, payload = _encode_params(sql, params)
            shape = known(translated)
            keys.append(translated)
            shapes.append(shape)
            # the signature the engine names the statement's columns by, and leaves
            # them out for when it is the one carried (``_Shape``)
            items.append(
                b"["
                + _sql_json(translated)
                + b","
                + (payload or b"null")
                + (b",1]" if shape is None else shape.suffix)
            )
        envelope = await self.execute_pipeline_payload(
            b"[" + b",".join(items) + b"]", [sql for sql, _ in statements]
        )
        entries = envelope.get("results")
        if entries:
            native = self.native_inet_types
            for key, shape, entry in zip(keys, shapes, entries):
                if "sig" in entry:
                    _note_shape(key, shape, entry, native)
        return envelope

    async def execute_pipeline_payload(
        self, payload: bytes, sqls: Sequence[str], spec: bytes | None = None
    ) -> Any:
        """``execute_pipeline`` for a payload already encoded as a JSON array of
        ``[sql, params]`` items; ``sqls`` are the statements' texts, which decide
        whether a transaction is opened (``begin_needed``). With ``spec`` (see
        ``pgflowrs.orm.reader``) the engine renders and assembles the rows and a
        clean flight returns the finished JSON array as ``bytes``; any other
        outcome is the usual envelope."""
        if self.session_dirty:
            await self._apply_session()
        while (
            self.rendering is not None or self.inflight or self._delivered is not None
        ):
            await self._settle()
        begin = False
        for sql in sqls:
            begin = self.begin_needed(sql) or begin
        if begin and (self.readonly is not None or self.deferrable is not None):
            begin = False
            await self.exec_query(
                _begin_statement(self.readonly, self.deferrable), None
            )
            while (
                self.rendering is not None
                or self.inflight
                or self._delivered is not None
            ):
                await self._settle()
        handle = self.handle
        if handle is None:
            raise InterfaceError("connection is closed")
        io = self._io
        try:
            if io is not None:
                fd = self._out_fd()
                if spec is None:
                    status = self.lib.submit_pipeline_io(
                        self._h, payload, 1 if begin else 0, fd, io
                    )
                else:
                    status = self.lib.submit_pipeline_json_io(
                        self._h, payload, 1 if begin else 0, spec, fd, io
                    )
                if status & _ST_OUT:
                    self._write_rest()
            else:
                if spec is None:
                    status = self.lib.ffi_conn_submit_pipeline(handle, payload, begin)
                else:
                    status = self.lib.ffi_conn_submit_pipeline_json(
                        handle, payload, begin, spec
                    )
                if status & _ST_OUT:
                    self._flush()
        except Exception as exc:
            raise self._submit_failed(exc) from exc
        return await self._complete(status, io is not None, spec is not None)

    async def execute_independent_payload(self, payload: bytes) -> dict[str, Any]:
        """Statements of independent callers (a JSON array of ``[sql, params]``
        items) in one flight on an autocommit connection outside a transaction:
        every statement has its own Sync, so each is its own implicit transaction
        and one that fails skips nothing behind it. The envelope has ``results``,
        one result or error per statement."""
        if self.session_dirty:
            await self._apply_session()
        while (
            self.rendering is not None or self.inflight or self._delivered is not None
        ):
            await self._settle()
        handle = self.handle
        if handle is None:
            raise InterfaceError("connection is closed")
        io = self._io
        try:
            if io is not None:
                status = self.lib.submit_independent_io(
                    self._h, payload, self._out_fd(), io
                )
                if status & _ST_OUT:
                    self._write_rest()
            else:
                status = self.lib.ffi_conn_submit_independent(handle, payload)
                if status & _ST_OUT:
                    self._flush()
        except Exception as exc:
            raise self._submit_failed(exc) from exc
        return await self._complete(status, io is not None)

    async def commit(self) -> None:
        if self.in_transaction:
            self.in_transaction = False
            await self.exec_query("COMMIT", None)

    async def rollback(self) -> None:
        if self.in_transaction:
            self.in_transaction = False
            await self.exec_query("ROLLBACK", None)

    async def execute_one_shot(
        self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None
    ) -> dict[str, Any]:
        """Run one statement as a statement of its own: no transaction block is
        opened for it, so it commits when it returns (an open block is joined). A
        connection that is not in autocommit and has ``readonly`` set opens its
        ``READ ONLY`` block as ``execute`` does, so the guarantee holds. A block
        the statement itself leaves open (``BEGIN``) is noted as the connection's
        transaction, so ``rollback`` and the pool's release can end it."""
        if not self.autocommit and not self.in_transaction and self.readonly is not None:
            return await self.execute(sql, params)
        translated, payload = _encode_params(sql, params)
        envelope = await self.exec_query(translated, payload)
        handle = self.handle
        if (
            not self.in_transaction
            and handle is not None
            and _classify(sql) != _STMT_SELECT
            and self.lib.ffi_conn_txn_status(handle) != 73  # "I": idle
        ):
            self.in_transaction = True
        return envelope

    def peek_alive(self) -> bool:
        """Whether the connection is still up: not closed here, not dropped or
        ended by the server (its FATAL arrives on the transport). No round trip."""
        return not (self.closed or self.failed or self.transport is None)

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            try:
                if self.in_transaction:
                    self.in_transaction = False
                    try:
                        await self.exec_query("ROLLBACK", None)
                    except DatabaseError:
                        pass
            finally:
                handle = self.handle
                if handle is not None:
                    transport = self.transport
                    if transport is not None:
                        if not self.failed:
                            self.lib.ffi_conn_terminate(handle)
                            self._flush()
                        transport.close()
                    self.handle = None
                    self._abort(InterfaceError("connection is closed"))
                    if self._delivered is None and not self._job_running:
                        self.lib.ffi_conn_free(handle)
                    else:
                        self._free_pending = handle

    def terminate(self) -> None:
        """Drop the connection now, without a ROLLBACK or the Terminate message
        and without awaiting: the transport is aborted and the handle freed (once
        no reader of the engine's buffers is left). For a connection that cannot
        be closed gracefully, such as one whose ``close`` was cancelled."""
        self.closed = True
        self.in_transaction = False
        transport = self.transport
        if transport is not None:
            transport.abort()
        handle = self.handle
        if handle is not None:
            self.handle = None
            self._abort(InterfaceError("connection is closed"))
            if self._delivered is None and not self._job_running:
                self.lib.ffi_conn_free(handle)
            else:
                self._free_pending = handle


class _BufferedConnState(_ConnState, asyncio.BufferedProtocol):
    """``_ConnState`` for the stdlib selector loop: it reads into a buffer of its
    own (``recv_into``) and feeds the engine from there. The plain ``Protocol``
    path makes the transport ``recv`` into a fresh 256 KiB ``bytes`` for every read
    and shrink it, which costs several microseconds of a small reply's round trip."""

    __slots__ = ("_rx", "_rx_address", "_rx_array", "_rx_view")

    def __init__(self, handle: Any, lib: Any, loop: asyncio.AbstractEventLoop) -> None:
        super().__init__(handle, lib, loop)
        self._rx = bytearray(_RECV_BUFFER)
        self._rx_view = memoryview(self._rx)
        self._rx_array = (ctypes.c_char * _RECV_BUFFER).from_buffer(self._rx)
        self._rx_address = ctypes.addressof(self._rx_array)

    def get_buffer(self, sizehint: int) -> memoryview:
        return self._rx_view

    def buffer_updated(self, nbytes: int) -> None:
        handle = self.handle
        if handle is not None:
            try:
                if self._io is not None:
                    fd = self._out_fd()
                    self._after(
                        self._feed(self._h, self._rx_array, nbytes, fd, self._io), True
                    )
                else:
                    self._after(
                        self.lib.ffi_conn_feed(handle, self._rx_address, nbytes)
                    )
            except BaseException as exc:  # noqa: BLE001
                self._callback_failed(exc)


def _decode_envelope(
    envelope: dict[str, Any], native_inet: bool, limit: int | None = None
) -> tuple[list[Any], list[tuple[Any, ...]] | None]:
    """A statement's rows as Python values (at most ``limit`` of them) and its
    column description (None when it returns no columns): what the cursor loads
    and the one-shot reads return."""
    rows = envelope.get("rows") or []
    if limit is not None:
        rows = rows[:limit]
    info = envelope.get("_info")
    if info is None:
        columns = envelope.get("columns")
        if columns:
            info = _columns_info(columns, native_inet)
    if info is None:
        return rows, None
    description, plan = info
    return _apply_plan(rows, plan), description


class AsyncCursor:
    """An asyncio cursor over one :class:`AsyncConnection`.

    The engine returns every row of a statement at once (no server-side
    cursors), so ``fetchone``/``fetchmany``/``fetchall`` page through the
    buffered result; ``rowcount`` is the statement's affected-row count for DML
    and the returned-row count for a query.
    """

    def __init__(
        self,
        connection: AsyncConnection,
        name: str | None = None,
        *,
        withhold: bool = False,
    ) -> None:
        self._connection = connection
        self.name = name
        self.withhold = withhold
        self.itersize = _ITERSIZE
        self._declared = False
        self._rows: list[Sequence[Any]] = []
        self._description: list[tuple[Any, ...]] | None = None
        self._rowcount = -1
        self._pos = 0
        self._closed = False
        self.arraysize = 1
        self.lastrowid: int | None = None

    @property
    def description(self) -> list[tuple[Any, ...]] | None:
        """A sequence of 7-item sequences describing the result columns, or
        None when the statement returns no rows (the DBAPI's shape)."""
        return self._description

    @property
    def rowcount(self) -> int:
        """The number of rows the statement affected (DML) or returned
        (query); -1 when unknown."""
        return self._rowcount

    def _close_now(self) -> None:
        self._closed = True
        self._rows = []
        self._declared = False

    def _held(self) -> bool:
        """Whether the server-side cursor outlives transactions."""
        return self.withhold or self._connection._state.autocommit

    async def close(self) -> None:
        """Close the cursor. The connection stays open. A server-side cursor
        is closed on the server too."""
        declared = self._declared and not self._closed
        self._close_now()
        state = self._connection._state
        if (
            declared
            and not self._connection._closed
            and (state.in_transaction or self._held())
        ):
            await state.execute(f"CLOSE {_quote_ident(self.name or '')}", None)

    async def execute(
        self,
        operation: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> AsyncCursor:
        """Prepare and execute a database operation (query or command).

        ``operation`` uses pyformat placeholders (``%s`` or ``%(name)s``);
        ``parameters`` is a sequence for ``%s`` or a mapping for
        ``%(name)s``. The event loop waits on the connection's socket, so it
        is free while the statement is in flight.
        """
        if self._closed:
            raise InterfaceError("cursor is closed")
        state = self._connection._state_for_call()
        if self.name is not None:
            return await self._declare(state, operation, parameters)
        self._load(await state.execute(operation, parameters))
        return self

    def _load(self, envelope: dict[str, Any]) -> None:
        """Take a statement's result: its rows, row count and column
        description."""
        self._rowcount = int(
            envelope.get("rows_affected", len(envelope.get("rows") or ()))
        )
        self._pos = 0
        self._rows, self._description = _decode_envelope(
            envelope, self._connection._state.native_inet_types
        )

    async def _declare(
        self,
        state: _ConnState,
        operation: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
    ) -> AsyncCursor:
        if self._declared:
            raise ProgrammingError(
                "can't call .execute() on named cursors more than once"
            )
        name = _quote_ident(self.name or "")
        await state.execute(
            _declare_statement(name, operation, self._held()), parameters
        )
        self._declared = True
        self._load(await state.execute(f"FETCH FORWARD 0 FROM {name}", None))
        self._rowcount = -1
        return self

    async def _fetch_server_side(self, count: str) -> list[Sequence[Any]]:
        if not self._declared:
            raise ProgrammingError("named cursor isn't valid anymore")
        previous = self._description
        envelope = await self._connection._state_for_call().execute(
            f"FETCH FORWARD {count} FROM {_quote_ident(self.name or '')}", None
        )
        self._load(envelope)
        self._description = previous
        rows, self._rows = self._rows, []
        return rows

    async def executemany(
        self,
        operation: str,
        seq_of_parameters: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> AsyncCursor:
        """Execute the operation against all parameters in the sequence.

        The rows are bound as ONE multi-row statement (the VALUES clause
        repeated per row, placeholders renumbered by occurrence) when the
        statement is an INSERT with a VALUES clause and every row has the
        same shape; otherwise one statement per row. A failing row raises and
        the earlier rows stay applied (the caller decides whether to roll
        back), exactly as the DBAPI's ``executemany`` does.
        """
        if self._closed:
            raise InterfaceError("cursor is closed")
        if self.name is not None:
            raise ProgrammingError("can't call .executemany() on named cursors")
        rows = list(seq_of_parameters)
        if not rows:
            self._rowcount = 0
            return self
        if _is_batchable_insert(operation) and _uniform_shape(rows):
            envelope = await self._connection._state_for_call().execute_multi(
                operation, rows
            )
            self._rowcount = int(envelope.get("rows_affected", 0))
            self._rows = []
            self._pos = 0
            self._description = None
            return self
        total = 0
        for parameters in rows:
            await self.execute(operation, parameters)
            total += max(self._rowcount, 0)
        self._rowcount = total
        return self

    async def fetchone(self) -> Sequence[Any] | None:
        """Fetch the next row, or None when the result is exhausted."""
        if self._closed:
            raise InterfaceError("cursor is closed")
        if self.name is not None:
            rows = await self._fetch_server_side("1")
            return rows[0] if rows else None
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    async def fetchmany(self, size: int | None = None) -> list[Sequence[Any]]:
        """Fetch the next ``size`` rows (default ``self.arraysize``)."""
        if self._closed:
            raise InterfaceError("cursor is closed")
        if size is None:
            size = self.arraysize
        if self.name is not None:
            return await self._fetch_server_side(str(max(int(size), 0)))
        end = min(self._pos + size, len(self._rows))
        rows = self._rows[self._pos : end]
        self._pos = end
        return rows

    async def fetchall(self) -> list[Sequence[Any]]:
        """Fetch all remaining rows."""
        if self._closed:
            raise InterfaceError("cursor is closed")
        if self.name is not None:
            return await self._fetch_server_side("ALL")
        rows = self._rows[self._pos :]
        self._pos = len(self._rows)
        return rows

    def __aiter__(self) -> AsyncCursor:
        return self

    async def __anext__(self) -> Sequence[Any]:
        if self.name is not None and self._pos >= len(self._rows):
            self._rows = await self._fetch_server_side(str(self.itersize))
            self._pos = 0
        if self._pos >= len(self._rows):
            raise StopAsyncIteration
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def setinputsizes(self, sizes: Sequence[Any]) -> None:
        """No-op: the engine binds every parameter by value."""

    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """No-op: the engine has no output buffers."""

    async def __aenter__(self) -> AsyncCursor:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


class PipelineAborted(OperationalError):
    """A statement of a pipeline that did not run: an earlier statement of the
    same pipeline failed, and the server skips what follows a failure until the
    pipeline's end."""


class PoolTimeoutError(TimeoutError):
    """No connection of a :class:`Pool` became free within its
    ``acquire_timeout``. The pool is unchanged: the acquisition held no
    connection and no slot, so the next one is served as usual."""


class PipelineResult:
    """The outcome of one statement of a pipeline: what a cursor holds after
    ``execute`` and ``fetchall``.

    ``description`` and ``rows`` are the cursor's (``None`` and ``[]`` when the
    statement returns no rows), ``rowcount`` the affected-row count of a DML
    statement or the number of rows a query returned, ``error`` the exception
    the statement raised (a :class:`PipelineAborted` when it did not run), else
    ``None``. A result queued with :meth:`Pipeline.execute` is empty, and
    ``ready`` false, until the pipeline has run.
    """

    __slots__ = ("description", "error", "ready", "rowcount", "rows")

    def __init__(self) -> None:
        self.description: list[tuple[Any, ...]] | None = None
        self.rows: list[Sequence[Any]] = []
        self.rowcount = -1
        self.error: Error | None = None
        self.ready = False

    def _load(self, item: dict[str, Any], native_inet_types: bool) -> Any:
        """Take the statement's entry of the envelope; the rows stay as the
        engine sent them. Returns the decoder plan the rows still need (see
        ``Pipeline.run``), or None."""
        self.ready = True
        err = item.get("error")
        if err is not None:
            self.error = _pipeline_error(err)
            return None
        rows = self.rows = item.get("rows") or []
        self.rowcount = int(item.get("rows_affected", len(rows)))
        info = item.get("_info")
        if info is None:
            columns = item.get("columns")
            if not columns:
                return None
            info = _columns_info(columns, native_inet_types)
        self.description, plan = info
        return plan

    def __repr__(self) -> str:
        if not self.ready:
            return "<PipelineResult pending>"
        if self.error is not None:
            return f"<PipelineResult error={self.error!r}>"
        return f"<PipelineResult rowcount={self.rowcount} rows={len(self.rows)}>"


def _pipeline_error(envelope: dict[str, Any]) -> Error:
    """The exception an error entry of a pipeline envelope stands for."""
    if envelope.get("aborted"):
        error: Error = PipelineAborted(
            str(envelope.get("message") or "pipeline aborted")
        )
        return error
    try:
        _raise_for_envelope({"error": envelope})
    except Error as exc:
        return exc
    raise AssertionError("unreachable")  # pragma: no cover


class Pipeline:
    """Statements sent back to back and answered after one round trip
    (PostgreSQL's pipeline mode: every statement's Bind/Execute, then ONE Sync).

    Two forms, both from :meth:`AsyncConnection.pipeline`::

        results = await conn.pipeline([(sql1, params1), (sql2, params2)])

        async with conn.pipeline() as p:
            first = p.execute(sql1, params1)
            second = p.execute(sql2, params2)
        first.rows, second.rowcount   # filled when the block exits

    Semantics, the server's:

    - Statements run in order. The first one that fails ends the pipeline: the
      statements behind it do not run and carry :class:`PipelineAborted`. The
      raised error is the failing statement's, never an aborted one's.
    - Outside a transaction the pipeline is ONE implicit transaction (the single
      Sync commits it): a failure rolls back every statement of the pipeline,
      the ones that returned results included. That is the case in autocommit
      mode and, under ``lazy_begin``, for a pipeline of plain SELECTs.
      Otherwise (the default, ``autocommit=False``) the pipeline opens the
      connection's transaction like ``execute`` would, in the same flight, and
      a failure leaves it aborted until ``rollback()``. In an open transaction
      the pipeline simply joins it.
    - The commit of an implicit transaction can fail after every statement
      succeeded (a deferred constraint): that error is raised and no result is
      valid.
    - Statements are prepared like ``execute`` does and share its statement
      cache; statements the connection has not prepared yet cost one extra round
      trip, all together. A statement the server rejects at that point (syntax
      error, unknown table) fails the pipeline before anything runs: the
      statements before it are reported :class:`PipelineAborted` as well, and
      the open transaction, as with any failed statement, is aborted.
    - Transaction control (``BEGIN``, ``COMMIT``, ``SAVEPOINT`` ...) and DDL
      (``CREATE``, ``DROP``, ``ALTER``, ``TRUNCATE``, ``SET``, ``RESET``) are
      refused (:class:`NotSupportedError`): a later statement could not be
      prepared before an earlier one has run.

    By default the first statement error is raised once every result is in
    (``exc.results`` holds them all); ``raise_on_error=False`` returns the
    results with ``error`` set on the ones that failed. The connection is usable
    afterwards either way, and a cancelled ``await`` leaves it so too: the
    pipeline's answers are drained and dropped before its next statement.
    """

    __slots__ = ("_connection", "_raise", "_results", "_run_done", "_statements")

    def __init__(
        self,
        connection: AsyncConnection,
        statements: Sequence[Any] | None = None,
        raise_on_error: bool = True,
    ) -> None:
        self._connection = connection
        self._raise = raise_on_error
        self._statements: list[tuple[str, Any]] = []
        self._results: list[PipelineResult] = []
        self._run_done = False
        for statement in statements or ():
            if isinstance(statement, str):
                self.execute(statement)
            else:
                self.execute(*statement)

    def execute(
        self,
        operation: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> PipelineResult:
        """Queue a statement; its result is filled in when the pipeline runs."""
        if self._run_done:
            raise InterfaceError("the pipeline has already run")
        result = PipelineResult()
        self._statements.append((operation, parameters))
        self._results.append(result)
        return result

    async def run(self) -> list[PipelineResult]:
        """Send the queued statements and wait for every result."""
        if self._run_done:
            raise InterfaceError("the pipeline has already run")
        self._run_done = True
        state = self._connection._state_for_call()
        results = self._results
        if not results:
            return results
        envelope = await state.execute_pipeline(self._statements)
        return self._finish(envelope, state)

    def _finish(self, envelope: dict[str, Any], state: _ConnState) -> list[PipelineResult]:
        """The results an envelope stands for; raises the error it carries."""
        results = self._results
        entries = envelope.get("results") or []
        native = state.native_inet_types
        # The statements of a pipeline often return the same columns (one
        # query, many parameters): their rows are decoded in one pass per
        # distinct column list, where a result of a handful of rows would be
        # converted cell by cell on its own.
        groups: dict[int, tuple[Any, list[Any]]] = {}
        for result, entry in zip(results, entries):
            plan = result._load(entry, native)
            if plan and result.rows:
                groups.setdefault(id(plan), (plan, []))[1].extend(result.rows)
        for plan, rows in groups.values():
            _apply_plan(rows, plan)
        sync_error = envelope.get("sync_error")
        if sync_error is not None:
            exc = _pipeline_error(sync_error)
            exc.results = results
            raise exc
        if self._raise:
            for result in results:
                error = result.error
                if error is not None and not isinstance(error, PipelineAborted):
                    error.results = results
                    raise error
        return results

    def __await__(self):
        return self.run().__await__()

    async def __aenter__(self) -> Pipeline:
        return self

    async def __aexit__(self, exc_type: object, *exc: object) -> None:
        if exc_type is None:
            await self.run()


_INTEGER = re.compile(r"[+-]?\d+")


def _connect_timeout_is_unlimited(dsn: str) -> bool:
    """Whether the (canonical) connection string has a ``connect_timeout`` that is an
    integer of 0 or less (``0``, ``00``, ``+0``, ``-1``): no limit, as in libpq. The
    engine drops such a value, so it is read here."""
    if "connect_timeout" not in dsn:
        return False
    return any(
        key == "connect_timeout"
        and _INTEGER.fullmatch(value.strip()) is not None
        and int(value) <= 0
        for key, value in _parse_dsn(dsn).params
    )


async def _open_server(
    state: _ConnState,
    server: dict[str, Any],
    tls: TLSConfig | None,
    limit: float | None,
) -> None:
    """Connect the state's protocol to one server: over a Unix socket, over TCP, or
    over TCP upgraded to TLS (``_tls.open_tls``)."""
    loop = state.loop
    if "unix" in server:
        await loop.create_unix_connection(lambda: state, server["unix"])
    elif tls is None:
        await loop.create_connection(lambda: state, server["host"], server["port"])
    else:
        await open_tls(
            loop,
            state,
            server["host"],
            server["port"],
            tls,
            limit,
        )


async def _open_transport(
    state: _ConnState, tls: TLSConfig | None = None, unlimited: bool = False
) -> None:
    """Connect the state's protocol to the server and wait for the session to be
    up (startup and authentication run through the engine as bytes arrive).
    The target's servers are tried in order until one accepts the connection.
    With ``tls`` a TCP server is asked for TLS first, as the mode says."""
    loop = state.loop
    target = state.target
    timeout = target.get("connect_timeout_ms")
    # connect_timeout=0 means no limit (libpq's and tokio's reading: the engine
    # drops it, so ``unlimited`` comes from the connection string); an absent
    # connect_timeout gets the default
    limit = (
        timeout / 1000
        if timeout
        else None
        if unlimited
        else DEFAULT_CONNECT_TIMEOUT
    )
    state.connected = loop.create_future()
    try:
        error: BaseException | None = None
        for server in target["targets"]:
            opening = _open_server(state, server, tls, limit)
            try:
                await asyncio.wait_for(opening, limit)
            except (OSError, asyncio.TimeoutError, TLSError) as exc:
                error = exc
                continue
            try:
                await asyncio.wait_for(state.connected, limit)
            except asyncio.TimeoutError:
                raise OperationalError("connect: timeout expired") from None
            return
        if isinstance(error, asyncio.TimeoutError):
            raise OperationalError("connect: timeout expired") from None
        if isinstance(error, TLSError):
            raise error
        if isinstance(error, ssl.SSLError):
            raise TLSError(f"connect: TLS handshake failed: {error}") from error
        raise OperationalError(f"connect: {error or type(error).__name__}") from error
    except OSError as exc:
        raise OperationalError(f"connect: {exc}") from exc
    finally:
        state.connected = None


class AsyncConnection:
    """An asyncio connection to one PostgreSQL database.

    One connection owns one Rust-side protocol core and the event loop's
    transport for its socket, so it is never blocked by a query. Transactions are explicit: ``commit()`` /
    ``rollback()`` send the SQL the server expects; the connection is in
    autocommit until the first statement opens a transaction block (the
    PostgreSQL default), exactly as the DBAPI's.

    With ``lazy_begin`` a plain ``SELECT`` does not open the transaction block:
    it runs as its own statement, so a read-only request costs no ``BEGIN`` and
    no ``ROLLBACK`` round trip. The first statement of any other kind opens the
    block as before. Under READ COMMITTED a statement sees the same data either
    way, so the results do not change; what does is a ``SELECT`` that writes (a
    volatile function) or locks: those are kept inside the block when they show
    (``FOR UPDATE``/``SHARE``, ``nextval``, ``setval``, advisory locks,
    ``set_config``, ``dblink``, large objects, ``pg_notify``, ``SELECT INTO``),
    but a user function with side effects cannot be seen, which is why this is
    opt-in. A connection whose isolation level is REPEATABLE READ or SERIALIZABLE
    always uses the block.
    """

    def __init__(self, state: _ConnState) -> None:
        self._loop = state.loop
        self._state = state
        self._closed = False
        self._notices: list[str] = []

    @property
    def notices(self) -> list[str]:
        """The server's notices (``NOTICE``, ``WARNING``, ...) as libpq prints
        them, oldest first, the latest 50 kept; the list is the caller's to
        clear."""
        state = self._state
        if state.handle is not None:
            raw = _take(state.lib, state.lib.ffi_conn_take_notices(state.handle))
            if raw:
                self._notices.extend(json.loads(raw))
                del self._notices[:-50]
        return self._notices

    @classmethod
    async def _connect(
        cls,
        dsn: str,
        server_settings: dict[str, str] | None,
        lazy_begin: bool = False,
        tls: TLSConfig | None = None,
    ) -> AsyncConnection:
        lib = _lib()
        err = ctypes.c_char_p()
        dsn_bytes, params_json = _engine_args(dsn, server_settings)
        handle = lib.ffi_conn_open(dsn_bytes, params_json, ctypes.byref(err))
        if not handle:
            raise _connect_error(err.value, dsn)
        loop = asyncio.get_running_loop()
        selector = isinstance(loop, asyncio.selector_events.BaseSelectorEventLoop)
        state_class = _BufferedConnState if tls is None and selector else _ConnState
        state = state_class(handle, lib, loop)
        state.lazy_begin = lazy_begin or _LAZY_BEGIN_ENV
        state.target = json.loads(_take(lib, lib.ffi_conn_target(handle)))
        level = (server_settings or {}).get("default_transaction_isolation")
        if level is not None:
            state.note_isolation(f"ISOLATION LEVEL {level}")
        try:
            await _open_transport(state, tls, _connect_timeout_is_unlimited(dsn))
        except BaseException:
            state.handle = None
            if state.transport is not None:
                state.transport.close()
            lib.ffi_conn_free(handle)
            raise
        if not _NO_COMBINED_CALLS:
            state.enable_io()
        return cls(state)

    def _state_for_call(self) -> _ConnState:
        if self._closed:
            raise InterfaceError("connection is closed")
        return self._state

    def cursor(self, name: str | None = None, *, withhold: bool = False) -> AsyncCursor:
        """Return a new :class:`AsyncCursor` over this connection.

        With a ``name`` the cursor is a server-side one: ``execute`` declares a
        PostgreSQL cursor and the fetch methods read from it as they are
        called, so a large result is not held in memory. ``withhold`` keeps it
        open past the end of its transaction; on an autocommit connection every
        cursor is held, as no block exists to hold it."""
        if self._closed:
            raise InterfaceError("connection is closed")
        return AsyncCursor(self, name, withhold=withhold)

    @property
    def in_transaction(self) -> bool:
        """Whether a transaction block is open (a statement ran since the last
        ``commit`` or ``rollback``)."""
        return self._state.in_transaction

    @property
    def autocommit(self) -> bool:
        """Whether statements run outside a transaction block, each committing
        on its own. Changing it inside a transaction is an error."""
        return self._state.autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        state = self._state
        value = bool(value)
        if value != state.autocommit and state.in_transaction:
            raise ProgrammingError("autocommit cannot be used inside a transaction")
        state.autocommit = value
        if state.readonly is not None or state.session_readonly is not None:
            state.note_session()

    @property
    def readonly(self) -> bool | None:
        """Whether the connection's transactions are ``READ ONLY`` (None: the
        server's default). On an autocommit connection every statement is its own
        transaction, so it makes the session's ``default_transaction_read_only``
        ``on`` / ``off``; the ``SET`` goes out before the next statement, once per
        change."""
        return self._state.readonly

    @readonly.setter
    def readonly(self, value: bool | None) -> None:
        self._set_characteristic("readonly", value)

    @property
    def deferrable(self) -> bool | None:
        """Whether the connection's transactions are ``DEFERRABLE`` (None: the
        server's default). It only means something inside a transaction block, so
        an autocommit connection ignores it."""
        return self._state.deferrable

    @deferrable.setter
    def deferrable(self, value: bool | None) -> None:
        self._set_characteristic("deferrable", value)

    @property
    def native_inet_types(self) -> bool:
        """Whether inet/cidr arrive as ``ipaddress`` objects (asyncpg's) rather
        than the server's text (psycopg2's)."""
        return self._state.native_inet_types

    @native_inet_types.setter
    def native_inet_types(self, value: bool) -> None:
        self._state.native_inet_types = bool(value)

    def _set_characteristic(self, attribute: str, value: bool | None) -> None:
        state = self._state
        setattr(state, attribute, None if value is None else bool(value))
        if attribute == "readonly":
            state.note_session()

    def pipeline(
        self, statements: Sequence[Any] | None = None, *, raise_on_error: bool = True
    ) -> Pipeline:
        """Send statements as one pipeline: one round trip for all of them.

        ``await conn.pipeline([(sql, params), ...])`` runs the statements and
        returns one :class:`PipelineResult` per statement;
        ``async with conn.pipeline() as p:`` queues them with ``p.execute`` and
        runs them when the block exits. See :class:`Pipeline` for the
        transaction and error semantics."""
        self._state_for_call()
        return Pipeline(self, statements, raise_on_error)

    async def pipeline_json(self, statements: Sequence[Any]) -> bytes:
        """``pipeline``, answered as finished JSON: one array of row objects per statement,
        ``[[{...}, ...], [...]]`` as UTF-8 ``bytes``, rendered by the engine straight from the
        wire cells. No Python row, dict or JSON encoding is involved, so this is the cheap way to
        answer a request whose rows go out unchanged.

        ``statements`` are ``(sql, params)`` pairs (or bare SQL strings), run as one pipeline with
        the semantics of :meth:`pipeline`. An object's keys are the result's column names in
        order; values are rendered as ``find_json`` does: ints, floats and bools natively, text
        escaped, uuid lower-case hyphenated, date / time / timestamp as ``isoformat()`` (``+00:00``
        for timestamptz), numeric as ``str(Decimal)``, an enum as its label, JSON and JSONB as
        they are, arrays nested.

        A result the engine cannot render (interval, bytea, range, an infinite date ...) is
        rendered from Python rows instead, when every statement only reads (``SELECT``,
        ``VALUES`` or ``WITH`` without ``INSERT`` / ``UPDATE`` / ``DELETE`` / ``MERGE``); a
        pipeline that writes raises :class:`NotSupportedError` rather than run twice.
        A statement that fails raises its error, as :meth:`pipeline` does."""
        items = [(s, None) if isinstance(s, str) else (s[0], s[1] if len(s) > 1 else None) for s in statements]
        if not items:
            return b"[]"
        state = self._state_for_call()
        payload = b"[" + b",".join(_pipeline_item(sql, p) for sql, p in items) + b"]"
        out = await state.execute_pipeline_payload(
            payload, [sql for sql, _ in items], b'{"docs":%d}' % len(items)
        )
        if out.__class__ is bytes:
            return out  # type: ignore[no-any-return]
        if out.get("json_unsupported") is not True:
            # an error envelope: raise the statement's own error
            Pipeline(self, items)._finish(out, state)
            raise InterfaceError("pipeline_json: unexpected reply")
        if not all(_reads_only(sql) for sql, _ in items):
            raise NotSupportedError(
                "pipeline_json: a result cannot be rendered as JSON by the engine and the "
                "pipeline writes, so it is not run again"
            )
        results = await Pipeline(self, items).run()
        return _dump_documents(results)

    async def fetch_json(self, sql: str, params: Any = None) -> bytes:
        """The rows of one statement as a JSON array of objects (``bytes``); see
        :meth:`pipeline_json`."""
        return (await self.pipeline_json([(sql, params)]))[1:-1]

    async def _one_shot(self, sql: str, params: Any, limit: int | None = None) -> list[Any]:
        """The rows (at most ``limit``) of a statement run on its own, see :meth:`fetch`."""
        state = self._state_for_call()
        envelope = await state.execute_one_shot(sql, params)
        return _decode_envelope(envelope, state.native_inet_types, limit)[0]

    async def fetch(self, sql: str, params: Any = None) -> list[Any]:
        """The rows of one statement, as ``await cursor.fetchall()`` returns them
        after ``cursor.execute(sql, params)``, without a cursor.

        The statement runs on its own: no transaction block is opened for it, so it
        is committed when the call returns, whatever ``autocommit`` is. On a
        connection that holds a transaction block it joins the block and sees its
        writes. ``params`` as for ``execute`` (``%s``, ``%(name)s`` or ``$n``)."""
        return await self._one_shot(sql, params)

    async def fetchrow(self, sql: str, params: Any = None) -> Any:
        """The first row of :meth:`fetch`, or ``None``; only that row is converted."""
        rows = await self._one_shot(sql, params, 1)
        return rows[0] if rows else None

    async def fetchval(self, sql: str, params: Any = None) -> Any:
        """The first column of the first row of :meth:`fetch`, or ``None``."""
        row = await self.fetchrow(sql, params)
        return row[0] if row else None

    async def commit(self) -> None:
        """Commit the current transaction."""
        await self._state_for_call().commit()

    async def rollback(self) -> None:
        """Roll back the current transaction."""
        await self._state_for_call().rollback()

    async def close(self) -> None:
        """Close the connection. An open transaction is rolled back first, so a
        closed connection leaves no side effects (PEP 249)."""
        if not self._closed:
            self._closed = True
            await self._state.close()

    async def __aenter__(self) -> AsyncConnection:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


async def connect(
    dsn: str = "",
    *,
    user: str | None = None,
    password: str | None = None,
    host: str | None = None,
    port: int | None = None,
    database: str | None = None,
    **kwargs: Any,
) -> AsyncConnection:
    """Connect to a PostgreSQL database and return an :class:`AsyncConnection`.

    ``dsn`` is a libpq-style connection string
    (``postgresql://user:pass@host:port/dbname``). The keyword arguments are
    the PEP 249 alternatives; they override the DSN's components when given.
    ``server_settings`` (a mapping) is sent in the connection startup packet,
    so it survives every ROLLBACK. ``lazy_begin`` (default: the
    ``PGFLOWRS_LAZY_BEGIN`` environment variable) runs plain ``SELECT``
    statements outside a transaction; see :class:`AsyncConnection`.

    TLS is asked for with ``sslmode`` (``disable``, ``allow``, ``prefer``,
    ``require``, ``verify-ca``, ``verify-full``), ``sslrootcert``, ``sslcert``,
    ``sslkey``, ``sslpassword``, ``sslcrl``, ``sslsni``, or asyncpg's ``ssl``
    (``True``, a mode name or an ``ssl.SSLContext``), in the DSN or as keyword
    arguments; with none of them the connection is in clear. See
    ``pgflowrs._tls`` for what each mode does.
    """
    server_settings = kwargs.pop("server_settings", None)
    lazy_begin = _truthy(kwargs.pop("lazy_begin", None))
    dsn, tls = resolve_tls(dsn, user, password, host, port, database, kwargs)
    return await AsyncConnection._connect(dsn, server_settings, lazy_begin, tls)


class Pool:
    """A pool of :class:`AsyncConnection` objects, up to ``max_size``.

    Connections are created lazily (on the first acquisition that needs one,
    in a worker thread) and kept until :meth:`close`; ``acquire()`` returns a
    handle that is both awaitable and an async context manager::

        async with pool.acquire() as conn:   # released on exit
            ...
        conn = await pool.acquire()          # released by pool.release(conn)

    A connection that died (the server or the network dropped it) is never
    handed out or kept: ``acquire`` replaces a dead idle connection with a new
    one, ``release`` drops a dead one, and ``discard`` followed by the release
    of ``async with`` is a single return.

    The event loop is never blocked by pool management.
    """

    def __init__(
        self,
        dsn: str,
        *,
        max_size: int = 10,
        server_settings: dict[str, str] | None = None,
        lazy_begin: bool = False,
        autocommit: bool = False,
        acquire_timeout: float | None = None,
        ssl: Any = None,
    ) -> None:
        if max_size < 1:
            raise ValueError("max_size must be >= 1")
        if acquire_timeout is not None and not acquire_timeout >= 0:
            raise ValueError("acquire_timeout must be >= 0 (or None to wait forever)")
        self._dsn, pairs = split_tls(dsn)
        if isinstance(ssl, TLSConfig):
            if pairs:
                raise OperationalError(
                    "connect: conflicting TLS parameters: the DSN has TLS parameters "
                    "and a TLS configuration is given too"
                )
            self._tls: TLSConfig | None = ssl
        else:
            if ssl is not None:
                pairs.append(("ssl", ssl))
            self._tls = TLSConfig.from_pairs(pairs)
        self._max_size = max_size
        self._server_settings = server_settings
        self._lazy_begin = lazy_begin
        self._autocommit = autocommit
        self._acquire_timeout = acquire_timeout
        self._idle: asyncio.Queue[AsyncConnection] = asyncio.Queue(max_size)
        self._all: list[AsyncConnection] = []
        self._sem = asyncio.Semaphore(max_size)
        self._closed = False
        self._lock = asyncio.Lock()
        self._closing: set[asyncio.Task[None]] = set()

    def _take(self) -> AsyncConnection | None:
        """The idle connection ``_acquire_conn`` would hand out when nobody waits,
        taken without a coroutine, or ``None`` (the caller then awaits
        ``_acquire_conn``). It touches the semaphore's counter and the idle queue's
        deque directly: with no waiter that is exactly what ``acquire`` and
        ``get_nowait`` do, minus their bookkeeping for waiters."""
        sem = self._sem
        idle = self._idle._queue  # type: ignore[attr-defined]
        if self._closed or not idle or sem._value <= 0 or sem._waiters:  # type: ignore[attr-defined]
            return None
        conn = idle[0]
        if conn not in self._all or not self._alive(conn):
            return None
        idle.popleft()
        sem._value -= 1  # type: ignore[attr-defined]
        return conn

    async def _wait_for_slot(self) -> None:
        """Take one slot of the semaphore, waiting for a release at most
        ``acquire_timeout`` seconds. A slot that is free is taken without a timer
        (also with a timeout of 0). On a timeout, or when the task is cancelled
        while it waits, no slot is held: ``Semaphore.acquire`` gives back a slot
        it was handed after the cancellation."""
        sem = self._sem
        timeout = self._acquire_timeout
        if timeout is None or not sem.locked():
            await sem.acquire()
            return
        if timeout > 0:
            try:
                await asyncio.wait_for(sem.acquire(), timeout)
                return
            except asyncio.TimeoutError:
                pass
        raise PoolTimeoutError(
            f"no connection of the pool (max_size={self._max_size}) became free "
            f"within acquire_timeout={timeout:g}s"
        )

    async def _acquire_conn(self) -> AsyncConnection:
        """One acquisition: a live free connection, or a new one while below the
        maximum; at the maximum it waits for a release (at most
        ``acquire_timeout`` seconds, then :class:`PoolTimeoutError`)."""
        if self._closed:
            raise InterfaceError("pool is closed")
        if self._acquire_timeout is None or not self._sem.locked():
            await self._sem.acquire()  # no timer, no extra frame: the common case
        else:
            await self._wait_for_slot()
        if self._closed:
            self._sem.release()  # passes the wake-up of ``close`` on to the next waiter
            raise InterfaceError("pool is closed")
        try:
            while True:
                try:
                    conn = self._idle.get_nowait()
                except asyncio.QueueEmpty:
                    async with self._lock:
                        if len(self._all) < self._max_size:
                            return await self._create()
                    conn = await self._idle.get()
                if conn in self._all and self._alive(conn):
                    return conn
                await self._forget(conn)
        except BaseException:
            self._sem.release()
            raise

    async def _create(self) -> AsyncConnection:
        conn = await AsyncConnection._connect(
            self._dsn, self._server_settings, self._lazy_begin, self._tls
        )
        conn.autocommit = self._autocommit
        self._all.append(conn)
        return conn

    def acquire(self) -> _PooledConnection:
        """Return a handle for one pooled connection (see the class docstring)."""
        return _PooledConnection(self)

    async def pipeline_json(self, statements: Sequence[Any]) -> bytes:
        """:meth:`AsyncConnection.pipeline_json` on a pooled connection."""
        async with self.acquire() as conn:
            return await conn.pipeline_json(statements)

    async def fetch_json(self, sql: str, params: Any = None) -> bytes:
        """:meth:`AsyncConnection.fetch_json` on a pooled connection."""
        async with self.acquire() as conn:
            return await conn.fetch_json(sql, params)

    async def _one_shot(
        self, sql: str, params: Any, limit: int | None = None
    ) -> list[Any]:
        """Acquire a connection, run the statement on its own, release: the rows of
        the statement (at most ``limit``). However the call ends (an error, a
        cancellation) the connection goes back through :meth:`release`, which ends
        a transaction it holds and drops a dead one, and its slot comes back."""
        conn = self._take()
        if conn is None:
            conn = await self._acquire_conn()
        try:
            return await conn._one_shot(sql, params, limit)
        finally:
            self.release(conn)

    async def fetch(self, sql: str, params: Any = None) -> list[Any]:
        """The rows of one statement, as ``await cursor.fetchall()`` returns them
        after ``cursor.execute(sql, params)``, on a pooled connection acquired and
        released by the call: no ``acquire()``, cursor or ``fetchall()``.

        The statement is its own transaction (committed when the call returns,
        whatever the pool's ``autocommit``). A statement that fails raises what a
        cursor would raise and leaves the pool whole."""
        return await self._one_shot(sql, params)

    async def fetchrow(self, sql: str, params: Any = None) -> Any:
        """The first row of :meth:`fetch`, or ``None``; only that row is converted."""
        rows = await self._one_shot(sql, params, 1)
        return rows[0] if rows else None

    async def fetchval(self, sql: str, params: Any = None) -> Any:
        """The first column of the first row of :meth:`fetch`, or ``None``."""
        row = await self.fetchrow(sql, params)
        return row[0] if row else None

    def release(self, conn: AsyncConnection) -> None:
        """Return a connection to the pool. A dead one is dropped instead; a
        connection already discarded (or never the pool's) is ignored. However the
        return fails, the connection's slot is given back: a slot lost here is a
        connection fewer for good, and a pool that has lost them all hangs.

        A connection that still holds a transaction (an error inside one, a read on
        a connection that is not in autocommit) is rolled back before anyone else
        can have it: the ``ROLLBACK`` is sent now without waiting for its reply
        (the connection's next statement waits for it, as it does for any statement
        still in flight); when it cannot be sent yet, a task sends it and hands the
        connection to the idle queue afterwards, dropping it if that fails. A
        connection with no transaction open costs nothing extra."""
        if self._closed or conn not in self._all:
            return
        held = False
        try:
            if self._alive(conn):
                state = conn._state
                if state.in_transaction and not self._rollback_now(state):
                    held = self._rollback_then_idle(conn)
                    return
                idle = self._idle
                queue = idle._queue  # type: ignore[attr-defined]
                if len(queue) < idle.maxsize and not idle._getters:  # type: ignore[attr-defined]
                    queue.append(conn)  # what put_nowait does when nobody waits
                else:
                    idle.put_nowait(conn)
            else:
                self._drop(conn)
        except Exception:  # noqa: BLE001
            self._drop(conn)  # not known to be usable: not kept
        finally:
            if not held:
                self._give_slot()

    def _give_slot(self) -> None:
        sem = self._sem
        if sem._waiters:  # type: ignore[attr-defined]
            sem.release()
        else:
            sem._value += 1  # type: ignore[attr-defined]

    @staticmethod
    def _rollback_now(state: _ConnState) -> bool:
        """Send a ``ROLLBACK`` for the open transaction without waiting for its reply;
        False (nothing sent) when the connection is busy or sends no combined calls."""
        if state.exec_nowait(b"ROLLBACK"):
            state.in_transaction = False
            return True
        return False

    def _rollback_then_idle(self, conn: AsyncConnection) -> bool:
        """Roll the connection back in a task (it waits for the statement still on the
        wire), then make it available. The connection keeps its slot until then, so
        a caller that needs one waits for the semaphore, and one that fails to roll
        back is dropped. False when no task can be made: the connection is dropped
        and the caller gives the slot back."""

        async def reset() -> None:
            try:
                await conn._state.rollback()
                if not self._closed and conn in self._all and self._alive(conn):
                    self._idle.put_nowait(conn)
                else:
                    self._drop(conn)
            except BaseException as exc:
                self._drop(conn)
                if not isinstance(exc, Exception):
                    raise
            finally:
                self._give_slot()

        resetting = reset()
        try:
            task = asyncio.get_running_loop().create_task(resetting)
        except Exception:  # noqa: BLE001  no running loop, a loop that is closing
            resetting.close()
            self._drop(conn)
            return False
        self._closing.add(task)
        task.add_done_callback(self._closing.discard)
        return True

    @staticmethod
    def _alive(conn: AsyncConnection) -> bool:
        """``peek_alive``; a connection that cannot even say is not alive."""
        try:
            return conn._state.peek_alive()
        except Exception:  # noqa: BLE001
            return False

    def _drop(self, conn: AsyncConnection) -> None:
        """Forget a connection that is not going back to the idle queue and close it
        in the background; when no task can be made, drop it on the spot."""
        if conn in self._all:
            self._all.remove(conn)
        closing = self._close_quietly(conn)
        try:
            task = asyncio.get_running_loop().create_task(closing)
        except Exception:  # noqa: BLE001  no running loop, a loop that is closing
            closing.close()
            conn._state.terminate()
            return
        self._closing.add(task)
        task.add_done_callback(self._closing.discard)

    async def give_back(self, conn: AsyncConnection, broken: bool) -> None:
        """Return the connection a statement ran on: dropped when ``broken``; one that
        still holds a transaction is rolled back first and dropped when that fails
        (or is cancelled): whatever happens, the slot comes back."""
        if broken:
            await self.discard(conn)
            return
        state = conn._state
        if state.in_transaction:
            try:
                await conn.rollback()
            except BaseException as exc:
                state.terminate()
                self.release(conn)
                if not isinstance(exc, Exception):
                    raise
                return
        self.release(conn)

    async def _close_quietly(self, conn: AsyncConnection) -> None:
        try:
            await conn.close()
        except Error:
            pass

    async def _forget(self, conn: AsyncConnection) -> None:
        """Drop a dead connection that holds no slot of the semaphore."""
        if conn in self._all:
            self._all.remove(conn)
        await self._close_quietly(conn)

    async def discard(self, conn: AsyncConnection) -> None:
        """Drop a connection that is broken (its server went away) instead of
        returning it, and free its slot for a new one."""
        if conn in self._all:
            self._all.remove(conn)
            self._sem.release()
        await self._close_quietly(conn)

    async def close(self) -> None:
        """Close every connection in the pool."""
        if self._closed:
            return
        self._closed = True
        self._sem.release()  # wakes the first waiter, each passes it on (see _acquire_conn)
        for conn in list(self._all):
            await self._close_quietly(conn)
        self._all.clear()
        if self._closing:
            await asyncio.gather(*self._closing)

    async def __aenter__(self) -> Pool:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


class _PooledConnection:
    """The handle :meth:`Pool.acquire` returns: awaitable (yields the
    connection) and an async context manager (releases it back to the pool on
    exit)."""

    __slots__ = ("_conn", "_pool")

    def __init__(self, pool: Pool) -> None:
        self._pool = pool
        self._conn: AsyncConnection | None = None

    def __await__(self):
        return self._get().__await__()

    async def _get(self) -> AsyncConnection:
        if self._conn is None:
            self._conn = await self._pool._acquire_conn()
        return self._conn

    async def __aenter__(self) -> AsyncConnection:
        conn = self._conn
        if conn is None:
            pool = self._pool
            conn = pool._take()  # an idle live connection, without a coroutine
            if conn is None:
                conn = await pool._acquire_conn()
            self._conn = conn
        return conn

    async def __aexit__(self, *exc: object) -> None:
        if self._conn is not None:
            self._pool.release(self._conn)
            self._conn = None


def create_pool(
    dsn: str = "",
    *,
    max_size: int = 10,
    server_settings: dict[str, str] | None = None,
    autocommit: bool = False,
    acquire_timeout: float | None = None,
    user: str | None = None,
    password: str | None = None,
    host: str | None = None,
    port: int | None = None,
    database: str | None = None,
    **kwargs: Any,
) -> Pool:
    """Create a :class:`Pool` over ``dsn`` (the same components as
    :func:`connect`, TLS parameters included: every connection of the pool is
    opened as ``connect`` would; ``server_settings`` rides in the startup packet).
    ``autocommit`` is the initial mode of every connection the pool opens.
    ``acquire_timeout`` (seconds; default ``None``: wait without limit) bounds
    the wait for a free connection when all ``max_size`` are in use, after which
    :class:`PoolTimeoutError` is raised."""
    lazy_begin = _truthy(kwargs.pop("lazy_begin", None))
    given = kwargs.pop("ssl", None) if isinstance(kwargs.get("ssl"), TLSConfig) else None
    dsn, tls = resolve_tls(dsn, user, password, host, port, database, kwargs)
    if given is not None:  # the facades' configuration, resolved from URL + connect_args
        if tls is not None:
            raise OperationalError(
                "connect: conflicting TLS parameters: a TLS configuration and "
                "TLS parameters are both given"
            )
        tls = given
    return Pool(
        dsn,
        max_size=max_size,
        server_settings=server_settings,
        lazy_begin=lazy_begin,
        autocommit=autocommit,
        acquire_timeout=acquire_timeout,
        ssl=tls,
    )
