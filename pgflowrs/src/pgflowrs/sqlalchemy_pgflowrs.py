"""pgflowrs SQLAlchemy dialect: the ``postgresql+pgflowrs`` driver.

Two engines, one DBAPI:

- ``create_engine("postgresql+pgflowrs://user:pass@host/db")`` drives
  :mod:`pgflowrs.dbapi` directly — its statements are synchronous FFI calls
  into the Rust engine, so a plain QueuePool and the stock PostgreSQL
  dialect's compilation and reflection apply unchanged.
- ``create_async_engine("postgresql+pgflowrs_async://user:pass@host/db")``
  drives :mod:`pgflowrs.asyncapi`, the native asyncio driver: every statement
  is a real await (the loop waits on the connection's socket), so the event
  loop is never blocked by a query.

The dialect class extends the stock :class:`PGDialect` (PostgreSQL's
compilation, reflection and DDL rules, the colspecs that keep NUMERIC/JSONB
faithful to the driver's output) and replaces only the DBAPI surface, the
isolation-level commands and the disconnect check.
"""

from __future__ import annotations

import decimal
import itertools
import json
import logging
from collections.abc import Mapping
from typing import Any, cast

from sqlalchemy import exc, pool
from sqlalchemy.connectors.asyncio import (
    AsyncAdapt_dbapi_connection,
    AsyncAdapt_dbapi_cursor,
    AsyncAdapt_dbapi_module,
    AsyncAdapt_dbapi_ss_cursor,
    AsyncAdapt_terminate,
)
from sqlalchemy.dialects.postgresql import json as _pg_json
from sqlalchemy.dialects.postgresql.array import ARRAY as _PGARRAY
from sqlalchemy.dialects.postgresql.base import (
    _DECIMAL_TYPES,
    _FLOAT_TYPES,
    _INT_TYPES,
    ENUM,
    INTERVAL,
    OID,
    REGCLASS,
    REGCONFIG,
    PGCompiler,
    PGExecutionContext,
    PGIdentifierPreparer,
)
from sqlalchemy.dialects.postgresql.base import PGDialect as _PGDialect
from sqlalchemy.dialects.postgresql.json import JSONB as _JSONB
from sqlalchemy.dialects.postgresql.types import BIT, CITEXT
from sqlalchemy.engine import URL, processors
from sqlalchemy.engine.interfaces import IsolationLevel
from sqlalchemy.pool import AsyncAdaptedQueuePool
from sqlalchemy.types import (
    JSON as _JSON,
)
from sqlalchemy.types import (
    ARRAY,
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Enum,
    Float,
    CHAR,
    Integer,
    Interval,
    LargeBinary,
    Numeric,
    SmallInteger,
    String,
    Time,
)

try:
    from sqlalchemy.util import parse_version_string
except ImportError:  # SQLAlchemy 2.0: no version hook, no parser
    parse_version_string = None  # type: ignore[assignment]

try:
    from sqlalchemy.util.concurrency import await_
except ImportError:  # SQLAlchemy 2.0: the old name
    from sqlalchemy.util.concurrency import await_only as await_

from . import asyncapi, dbapi
from ._sa_ranges import RANGE_COLSPECS
from ._tls import TLS_KEYS

__all__ = ["dialect", "dialect_async"]

# The DBAPI decodes the engine's JSON to the Python types asyncpg returns
# (Decimal, UUID, date, time, datetime, bytes, timedelta). A result processor
# here is a pass-through where that value is already the one the type asks for,
# and a conversion where the type asks for another (``asdecimal=False``).
# The bind casts type a parameter where the statement gives the server nothing
# to infer from.


class _PGNumeric(Numeric):
    """NUMERIC arrives as Decimal (the DBAPI decodes the engine's text), a
    float column as float, an integer column as int; ``asdecimal`` converts
    from whichever of them the column is, as the psycopg2 dialect does.

    The ``::NUMERIC`` cast types the parameter where the statement gives the
    server nothing to infer from (``avg(CASE WHEN ... THEN $1 ELSE $2 END)``
    would otherwise resolve both to text and fail with ``avg(text)``)."""

    render_bind_cast = True

    def result_processor(self, dialect, coltype):
        if self.asdecimal:
            if coltype in _FLOAT_TYPES:
                return processors.to_decimal_processor_factory(
                    decimal.Decimal, self._effective_decimal_return_scale
                )
            if coltype in _DECIMAL_TYPES or coltype in _INT_TYPES:
                return None
        elif coltype in _FLOAT_TYPES:
            return None
        elif coltype in _DECIMAL_TYPES or coltype in _INT_TYPES:
            return processors.to_float
        raise exc.InvalidRequestError(f"Unknown PG numeric type: {coltype}")


class _PGFloat(Float):
    """FLOAT binds with its ``::FLOAT`` cast like NUMERIC. It is a ``Float`` only:
    mixing :class:`_PGNumeric` in put ``Float.__init__`` ahead of ``Numeric.__init__``,
    so SQLAlchemy 2.1's ``adapt`` (which passes ``scale``) raised ``TypeError``."""

    render_bind_cast = True


class _PGInteger(Integer):
    """Integer binds render ``::INTEGER`` (see :class:`_PGNumeric`)."""

    render_bind_cast = True


class _PGSmallInteger(SmallInteger):
    render_bind_cast = True


class _PGBigInteger(BigInteger):
    render_bind_cast = True


class _PGBoolean(Boolean):
    render_bind_cast = True


class _PGDateTime(DateTime):
    """TIMESTAMP/TIMESTAMPTZ arrive as datetime (the DBAPI decodes). The bind
    cast types the parameter where the statement gives the server nothing to
    infer from (``extract(field FROM $1)``)."""

    render_bind_cast = True

    def result_processor(self, dialect, coltype):
        return None


class _PGDate(Date):
    """DATE arrives as date (the DBAPI decodes); binds with its cast like
    :class:`_PGDateTime`."""

    render_bind_cast = True

    def result_processor(self, dialect, coltype):
        return None


class _PGTime(Time):
    """TIME arrives as time (the DBAPI decodes); binds with its cast like
    :class:`_PGDateTime`."""

    render_bind_cast = True

    def result_processor(self, dialect, coltype):
        return None


def _parsed_json_processor(dialect):
    """A JSON result arrives as the parsed object (the engine's serde_json), which
    is what the default ``json.loads`` would return, so no processor is needed. A
    dialect configured with its own ``json_deserializer`` gets the document's text
    to deserialize, as it would from any other driver."""
    deserializer = dialect._json_deserializer
    if deserializer is None:
        return None

    def process(value):
        if value is None:
            return None
        return deserializer(json.dumps(value))

    return process


class _PGJSON(_pg_json.JSON):
    def result_processor(self, dialect, coltype):
        return _parsed_json_processor(dialect)


class _PGJSONB(_JSONB):
    def result_processor(self, dialect, coltype):
        return _parsed_json_processor(dialect)


class _PGString(String):
    """A plain string bind param renders its ``::VARCHAR`` cast. Without the
    cast the server cannot infer the parameter's type where its only context
    is a variadic ``any`` function (``jsonb_build_object($1, ...)``), and the
    statement fails with SQLSTATE 42P18."""

    render_bind_cast = True


class _PGLargeBinary(LargeBinary):
    """BYTEA arrives as bytes (the DBAPI decodes the engine's hex text), so
    the value passes through unchanged."""

    render_bind_cast = True

    def result_processor(self, dialect, coltype):
        return None


class _PGInterval(INTERVAL):
    """INTERVAL arrives as timedelta; the bind cast keeps a timedelta parameter an
    interval where the statement alone would let the server read it as the other
    operand's type (``CAST($1 AS TIMESTAMP) + $2``)."""

    render_bind_cast = True

    @classmethod
    def adapt_emulated_to_native(cls, interval, **kw):
        return _PGInterval(precision=interval.second_precision)


class _PGJSONIntIndex(_JSON.JSONIntIndexType):
    __visit_name__ = "json_int_index"

    render_bind_cast = True


class _PGJSONStrIndex(_JSON.JSONStrIndexType):
    __visit_name__ = "json_str_index"

    render_bind_cast = True


class _PGJSONPath(_pg_json.JSONPathType):
    """A path binds as a list of keys, which the engine sends as ``text[]``; a
    string is already in the ``{a,b}`` path format (``cast`` of a path literal)."""

    def bind_processor(self, dialect):
        def process(value):
            if isinstance(value, str):
                return value
            if value:
                return [str(element) for element in value]
            return []

        return process


class _PGArray(_PGARRAY):
    render_bind_cast = True


class _PGBit(BIT):
    render_bind_cast = True


class _PGEnum(ENUM):
    render_bind_cast = True


class _PGOid(OID):
    render_bind_cast = True


class _PGRegClass(REGCLASS):
    render_bind_cast = True


class _PGRegConfig(REGCONFIG):
    render_bind_cast = True


class _PGChar(CHAR):
    render_bind_cast = True


_TYPE_COLSPEC: dict[type, type] = {
    _JSON: _PGJSON,
    _pg_json.JSON: _PGJSON,
    _JSONB: _PGJSONB,
    _JSON.JSONIntIndexType: _PGJSONIntIndex,
    _JSON.JSONStrIndexType: _PGJSONStrIndex,
    _JSON.JSONPathType: _PGJSONPath,
    String: _PGString,
    Integer: _PGInteger,
    SmallInteger: _PGSmallInteger,
    BigInteger: _PGBigInteger,
    Boolean: _PGBoolean,
    Float: _PGFloat,
    Numeric: _PGNumeric,
    DateTime: _PGDateTime,
    Date: _PGDate,
    Time: _PGTime,
    LargeBinary: _PGLargeBinary,
    Interval: _PGInterval,
    INTERVAL: _PGInterval,
    ARRAY: _PGArray,
    BIT: _PGBit,
    CITEXT: CITEXT,
    Enum: _PGEnum,
    ENUM: _PGEnum,
    OID: _PGOid,
    REGCLASS: _PGRegClass,
    REGCONFIG: _PGRegConfig,
    CHAR: _PGChar,
}

# PostgreSQL isolation levels this driver can set. AUTOCOMMIT is not a
# server-level setting: the connection runs its statements without the
# engine's implicit BEGIN (the engine's `do_begin` is a no-op here), so
# every statement commits on its own.
_ISOLATION_LEVELS: tuple[IsolationLevel, ...] = (
    "AUTOCOMMIT",
    "SERIALIZABLE",
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
)


class _DBAPIShim:
    """The DBAPI module surface the engine expects.

    `import_dbapi` must return the module whose exception classes the engine
    catches and translates (`dialect.dbapi.Error`, ...); the driver module is
    re-exported through this shim so those classes are the real ones.
    """

    def __init__(self, module: Any) -> None:
        self._module = module

    def __getattr__(self, name: str) -> Any:
        return getattr(self._module, name)


logger = logging.getLogger("sqlalchemy.dialects.postgresql")

_server_side_id = itertools.count().__next__


def _cursor_name(owner: object) -> str:
    return f"c_{id(owner):x}_{_server_side_id():x}"


class _NoticeLogging:
    """Server notices are logged at INFO on ``sqlalchemy.dialects.postgresql``
    after each statement, as the psycopg2 dialect does; the connection is only
    asked for them when that logger would emit them."""

    def pre_exec(self) -> None:
        # Whatever arrived while nothing was logging is not this statement's.
        if logger.isEnabledFor(logging.INFO):
            self._dbapi_connection.notices[:] = []  # type: ignore[attr-defined]

    def post_exec(self) -> None:
        if not logger.isEnabledFor(logging.INFO):
            return
        notices = self._dbapi_connection.notices  # type: ignore[attr-defined]
        for notice in notices:
            logger.info(notice.rstrip())
        notices[:] = []


class _PGExecutionContext(_NoticeLogging, PGExecutionContext):
    def create_server_side_cursor(self) -> Any:
        return self._dbapi_connection.cursor(_cursor_name(self))


class _PGExecutionContext_async(_NoticeLogging, PGExecutionContext):
    def create_server_side_cursor(self) -> Any:
        return self._dbapi_connection.cursor(server_side=True)


def _utf8_only(encoding: Any) -> str | None:
    """The engine speaks UTF-8 on the wire (the startup packet pins it), so
    ``client_encoding`` may only name UTF-8; any other encoding would need
    every statement and result transcoded."""
    if encoding is None:
        return None
    if str(encoding).lower().replace("-", "").replace("_", "") not in (
        "utf8",
        "unicode",
    ):
        raise NotImplementedError(
            f"client_encoding={encoding!r}: the pgflowrs driver speaks UTF-8 only"
        )
    return "utf8"


class PGDialect_pgflowrs(_PGDialect):
    """The pgflowrs driver: the stock PostgreSQL dialect over pgflowrs.dbapi."""

    driver = "pgflowrs"

    @classmethod
    def load_provisioning(cls) -> None:
        # SQLAlchemy imports the ``provision`` module that sits beside the
        # dialect's own module; ours lives in this package, so point it at the
        # PostgreSQL one that the built-in drivers use. SQLAlchemy's test suite
        # (``pytest --dburi postgresql+pgflowrs://...``) creates its schemas and
        # upserts through it.
        import sqlalchemy.dialects.postgresql.provision  # noqa: F401

    def retrieve_dbapi_version(self, dbapi: Any) -> Any:
        # The DBAPI shim re-exports the driver module's attributes, so the
        # version is on the shim's wrapped module. SQLAlchemy 2.0 has no
        # version hook, so this is only reached on 2.1+.
        if parse_version_string is None:  # pragma: no cover - 2.0 never calls
            return None
        module = getattr(dbapi, "_module", dbapi)
        return parse_version_string(getattr(module, "__version__", None))

    supports_statement_cache = True
    supports_server_side_cursors = True
    execution_ctx_cls = _PGExecutionContext
    supports_sane_rowcount = True
    supports_sane_multi_rowcount = True
    supports_unicode_statements = True
    # The driver binds a Decimal exactly (the engine writes the numeric's digits);
    # False made SQLAlchemy convert every Decimal parameter through float.
    supports_native_decimal = True
    default_paramstyle = "pyformat"

    statement_compiler = PGCompiler
    preparer = PGIdentifierPreparer

    # The base class declares colspecs as a plain instance annotation
    # (DefaultDialect.colspecs: MutableMapping[...] = {}); a ClassVar here
    # would trip ty's Liskov check, so the assignment matches the base.
    colspecs = dict(_PGDialect.colspecs)  # noqa: RUF012
    colspecs.update(cast(dict, _TYPE_COLSPEC))
    colspecs.update(cast(dict, RANGE_COLSPECS))

    @classmethod
    def import_dbapi(cls) -> Any:
        return _DBAPIShim(dbapi)

    # What ``native_inet_types`` defaults to: the reference driver's behaviour
    # (psycopg2 returns the server's text, asyncpg ``ipaddress`` objects).
    _default_native_inet_types = False

    def __init__(
        self,
        use_native_hstore: bool = True,
        client_encoding: str | None = None,
        **kwargs: Any,
    ) -> None:
        # Accepted for psycopg2's URLs and engine options. HSTORE values are
        # converted by SQLAlchemy's own type either way: the engine returns the
        # server's text for the type, so there is no driver adapter to switch.
        super().__init__(**kwargs)
        self.use_native_hstore = use_native_hstore
        self.client_encoding = _utf8_only(client_encoding)
        if self._native_inet_types is None:
            self._native_inet_types = self._default_native_inet_types
        elif self._native_inet_types and not self._default_native_inet_types:
            raise NotImplementedError(
                "The pgflowrs dialect does not implement ipaddress type "
                "handling; native_inet_types cannot be set to ``True`` when "
                "using this dialect."
            )

    def on_connect(self) -> Any:
        inherited = super().on_connect()
        native_inet_types = self._native_inet_types

        def connect(dbapi_connection: Any) -> None:
            dbapi_connection.native_inet_types = native_inet_types
            if inherited is not None:
                inherited(dbapi_connection)

        return connect

    # Query parameters the dialect consumes itself; they must not reach the
    # DBAPI's DSN builder (a stray key there makes libpq reject the string).
    _DIALECT_QUERY_KEYS = frozenset({"lazy_begin"})  # async-only option

    # The synchronous driver has no TLS: its dialect refuses a URL that asks for it
    # (the async dialect passes the TLS parameters on to the asyncio driver).
    _tls_supported = False

    def create_connect_args(self, url: URL) -> tuple[list[Any], dict[str, Any]]:
        opts = self._connect_options(url)
        if not self._tls_supported:
            for key, value in opts.items():
                for each in value if isinstance(value, tuple) else (value,):
                    dbapi._refuse_tls(key, each)
        return ([], opts)

    def _connect_options(self, url: URL) -> dict[str, Any]:
        opts = url.translate_connect_args(username="user")
        multihosts, multiports = self._split_multihost_from_url(url)
        _utf8_only(url.query.get("client_encoding"))
        for key, value in url.query.items():
            if key not in self._DIALECT_QUERY_KEYS and key != "client_encoding":
                opts[key] = value
        if multihosts:
            opts["host"] = ",".join(host or "" for host in multihosts)
            comma_ports = ",".join(str(port) if port else "" for port in multiports)
            if comma_ports:
                opts["port"] = comma_ports
        return opts

    # -- isolation -----------------------------------------------------------

    def get_isolation_level_values(self, dbapi_conn: Any) -> tuple[IsolationLevel, ...]:
        return _ISOLATION_LEVELS

    def set_isolation_level(self, dbapi_connection: Any, level: IsolationLevel) -> None:
        if level == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        dbapi_connection.autocommit = False
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(
                f"SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {level}"
            )
        finally:
            cursor.close()
        # The SET ran inside the transaction the driver opened for it; the engine's
        # reset after the checkout rolls back, which would undo the setting.
        dbapi_connection.commit()

    def get_isolation_level(self, dbapi_connection: Any) -> IsolationLevel:
        if dbapi_connection.autocommit:
            return "AUTOCOMMIT"
        # The SHOW opens a transaction block; leave the connection as it was found, or the
        # next ``autocommit = True`` (Alembic's autocommit_block reads the level, then
        # switches to AUTOCOMMIT) fails with "autocommit cannot be used inside a transaction".
        was_open = dbapi_connection.in_transaction
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SHOW transaction isolation level")
            row = cursor.fetchone()
        finally:
            cursor.close()
        if not was_open and dbapi_connection.in_transaction:
            dbapi_connection.rollback()
        # The server's reported level is one of the five this driver sets;
        # the cast documents that the Literal's domain is exactly this set.
        return cast(IsolationLevel, str(row[0]).upper() if row else "READ COMMITTED")

    def set_readonly(self, connection: Any, value: bool) -> None:
        connection.readonly = value

    def get_readonly(self, connection: Any) -> bool:
        return bool(connection.readonly)

    def set_deferrable(self, connection: Any, value: bool) -> None:
        connection.deferrable = value

    def get_deferrable(self, connection: Any) -> bool:
        return bool(connection.deferrable)

    def get_default_isolation_level(self, dbapi_conn: Any) -> IsolationLevel:
        return self.get_isolation_level(dbapi_conn)

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        return dbapi_conn.autocommit

    # -- lifecycle -----------------------------------------------------------

    def do_begin(self, dbapi_connection: Any) -> None:
        # PostgreSQL opens a transaction with the first statement; there is
        # nothing to send, and an AUTOCOMMIT connection must not BEGIN.
        pass

    def is_disconnect(self, e: Any, connection: Any, cursor: Any) -> bool:
        if connection is not None and getattr(connection, "_closed", False):
            return True
        if isinstance(e, dbapi.Error):
            sqlstate = getattr(e, "sqlstate", None)
            if sqlstate:
                # An error the server answered says what it is: a refused login
                # (28P01, 28000), a missing database (3D000) or a full server (53300)
                # is no lost connection, whatever its text says (a role named
                # "closed"). The server going away is class 08, the 57P shutdowns, or
                # a backend terminated for another reason (conflict with recovery).
                return (
                    sqlstate.startswith("08")
                    or sqlstate in ("57P01", "57P02", "57P05")
                    or "terminating connection" in str(e).lower()
                )
            text = str(e).lower()
            return (
                "closed" in text
                or "terminating connection" in text
                or "could not receive data from server" in text
                or "server closed the connection" in text
            )
        return False

    def do_ping(self, dbapi_connection: Any) -> bool:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
            return True
        finally:
            cursor.close()


class _TupleRows:
    """The adapter cursors hand out tuples, as PEP 249 sequences and asyncpg's
    ``Record`` (equal to a tuple) do; the driver's async cursor holds lists. SQLAlchemy
    builds a ``Row`` from ``tuple(row)``, which returns a tuple unchanged, so the
    conversion happens once either way."""

    __slots__ = ()

    def fetchone(self) -> Any:
        row = super().fetchone()  # type: ignore[misc]
        return None if row is None else tuple(row)

    def fetchmany(self, size: int | None = None) -> Any:
        return list(map(tuple, super().fetchmany(size)))  # type: ignore[misc]

    def fetchall(self) -> Any:
        return list(map(tuple, super().fetchall()))  # type: ignore[misc]

    def __iter__(self) -> Any:
        return map(tuple, super().__iter__())  # type: ignore[misc]


class _AsyncCursor(_TupleRows, AsyncAdapt_dbapi_cursor):
    """The adapter cursor over a :class:`pgflowrs.asyncapi.AsyncCursor`.

    The generic adapter already buffers the rows on execute and awaits the
    driver's async ``close()``; only ``nextset`` is missing from the generic
    cursor (the driver has no multi-statement results).
    """

    __slots__ = ()

    def nextset(self) -> None:
        raise NotImplementedError("pgflowrs has no multi-statement results")

    def _aenter_cursor(self, cursor: Any) -> Any:
        # AsyncCursor.__aenter__ does no IO. Awaiting it would make a lazy
        # load outside a greenlet fail while the cursor is created, before the
        # execution context exists, and SQLAlchemy would then wrap the
        # MissingGreenlet in a StatementError; the asyncpg dialect raises it
        # from execute() unwrapped, and callers catch that.
        return cursor

    def close(self) -> None:
        # AsyncCursor.close does no IO, so awaiting it from the greenlet is a
        # pointless switch; mark it closed directly.
        self._rows.clear()
        cursor = self._cursor
        if cursor is not None:
            cursor._close_now()


class _AsyncSSCursor(_TupleRows, AsyncAdapt_dbapi_ss_cursor):
    """The adapter's server-side cursor: a named :class:`pgflowrs.asyncapi.AsyncCursor`,
    whose fetches read the PostgreSQL cursor it declared."""

    __slots__ = ()

    def _make_new_cursor(self, connection: Any) -> Any:
        return connection.cursor(_cursor_name(self))

    def _aenter_cursor(self, cursor: Any) -> Any:
        return cursor


class _AsyncConnection(AsyncAdapt_terminate, AsyncAdapt_dbapi_connection):
    """The adapter connection: a sync DBAPI facade over one
    :class:`pgflowrs.asyncapi.AsyncConnection`.

    ``autocommit``, ``readonly`` and ``deferrable`` are the driver
    connection's own settings (see :class:`pgflowrs.asyncapi.AsyncConnection`),
    exposed here because the dialect reads and sets them on the DBAPI
    connection it holds.
    """

    __slots__ = ()

    _cursor_cls = _AsyncCursor
    _ss_cursor_cls = _AsyncSSCursor

    @property
    def in_transaction(self) -> bool:
        return self._connection.in_transaction

    @property
    def autocommit(self) -> bool:
        return self._connection.autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._connection.autocommit = value

    @property
    def notices(self) -> list[str]:
        return self._connection.notices

    @property
    def native_inet_types(self) -> bool:
        return self._connection.native_inet_types

    @native_inet_types.setter
    def native_inet_types(self, value: bool) -> None:
        self._connection.native_inet_types = value

    @property
    def readonly(self) -> bool | None:
        return self._connection.readonly

    @readonly.setter
    def readonly(self, value: bool | None) -> None:
        self._connection.readonly = value

    @property
    def deferrable(self) -> bool | None:
        return self._connection.deferrable

    @deferrable.setter
    def deferrable(self, value: bool | None) -> None:
        self._connection.deferrable = value

    def ping(self) -> None:
        # pool_pre_ping runs this on every checkout. A closed or reset socket
        # is visible without a statement, so a healthy connection costs no
        # round trip (and is not left inside a transaction the ping opened).
        if not self._connection._state.peek_alive():
            raise dbapi.InterfaceError("connection is closed")

    async def _terminate_graceful_close(self) -> None:
        await self._connection.close()

    def _terminate_force_close(self) -> None:
        self._connection._closed = True
        self._connection._state.terminate()

    def commit(self) -> None:
        connection = self._connection
        if connection._closed or connection._state.in_transaction:
            super().commit()

    def rollback(self) -> None:
        # Nothing to end outside a transaction (the pool's reset after every
        # checkin lands here): skip the greenlet round trip for a no-op.
        connection = self._connection
        if connection._closed or connection._state.in_transaction:
            super().rollback()


class _AsyncDBAPI(AsyncAdapt_dbapi_module):
    """The DBAPI module surface for the async engine: the driver's own
    exception classes and ``connect`` returning adapted connections.

    The engine catches ``dialect.dbapi.Error`` to translate database errors,
    so the adapter re-exports the driver's hierarchy verbatim (the driver
    already raises the PEP 249 classes from the server's SQLSTATE).
    """

    def __init__(self, module: Any) -> None:
        if AsyncAdapt_dbapi_module.__init__ is object.__init__:
            self.driver = module  # SQLAlchemy 2.0: the base class has no __init__
        else:
            super().__init__(module)
        self.paramstyle = "pyformat"
        for name in (
            "Warning",
            "Error",
            "InterfaceError",
            "DatabaseError",
            "DataError",
            "OperationalError",
            "IntegrityError",
            "InternalError",
            "ProgrammingError",
            "NotSupportedError",
        ):
            setattr(self, name, getattr(module, name))

    def __getattr__(self, name: str) -> Any:
        # The PEP 249 names the async driver shares with the DBAPI (``Binary``,
        # ``Date``, ...): SQLAlchemy reads them off ``dialect.dbapi``.
        return getattr(dbapi, name)

    def connect(self, *arg: Any, **kw: Any) -> _AsyncConnection:
        creator_fn = kw.pop("async_creator_fn", None)
        if creator_fn is not None:
            connection = creator_fn(*arg, **kw)
        else:
            connection = self.driver.connect(*arg, **kw)
        return _AsyncConnection(self, await_(connection))


class PGDialect_pgflowrs_async(PGDialect_pgflowrs):
    """The native async engine: :mod:`pgflowrs.asyncapi` under an
    :class:`AsyncAdaptedQueuePool`.

    Each statement is a real await: the event loop waits on the connection's
    socket, so it is free while a query is in flight.
    """

    is_async = True
    # _supports_statement_cache reads this from the class's own __dict__,
    # not inherited attributes, so the async subclass must set it too.
    supports_statement_cache = True
    driver = "pgflowrs_async"
    _default_native_inet_types = True
    execution_ctx_cls = _PGExecutionContext_async
    has_terminate = True
    # `lazy_begin` in the URL's query reaches the driver (see AsyncConnection).
    _DIALECT_QUERY_KEYS = frozenset()
    _tls_supported = True

    @classmethod
    def import_dbapi(cls) -> Any:
        return _AsyncDBAPI(asyncapi)

    def retrieve_dbapi_version(self, dbapi: Any) -> Any:
        # The adapter wraps the driver module as `.driver`. SQLAlchemy 2.0 has
        # no version hook, so this is only reached on 2.1+.
        if parse_version_string is None:  # pragma: no cover - 2.0 never calls
            return None
        module = getattr(dbapi, "driver", dbapi)
        return parse_version_string(getattr(module, "__version__", None))

    def get_driver_connection(self, connection: Any) -> Any:
        return connection._connection

    def do_terminate(self, dbapi_connection: Any) -> None:
        dbapi_connection.terminate()

    @classmethod
    def get_pool_class(cls, url: URL) -> type[pool.Pool]:
        return AsyncAdaptedQueuePool

    def do_ping(self, dbapi_connection: Any) -> bool:
        dbapi_connection.ping()
        return True


# `postgresql+pgflowrs` -> the sync dialect; `postgresql+pgflowrs_async` ->
# the async one. SQLAlchemy's URL parser allows only word chars and `+` in a
# driver name (and resolves `a+b` to the registry key `a.b`), so the async
# driver must be a `_`-suffixed name, not a `.`-suffixed one.
dialect = PGDialect_pgflowrs
dialect_async = PGDialect_pgflowrs_async


def _connect_args_of(sync_engine: Any) -> Mapping[str, Any] | None:
    """The connection arguments ``create_engine`` bound into the engine's pool (the
    URL's and ``connect_args``), read off the closure of the creator it built, or
    ``None`` when that cannot be established: a ``creator=`` of the caller's, or a
    SQLAlchemy that builds it differently."""
    creator = getattr(sync_engine.pool, "_creator", None)
    code = getattr(creator, "__code__", None)
    if (
        code is None
        or getattr(creator, "__module__", None) != "sqlalchemy.engine.create"
        or "cparams" not in code.co_freevars
    ):
        return None
    for name, cell in zip(code.co_freevars, creator.__closure__ or ()):
        if name == "cparams":
            try:
                return cell.cell_contents  # type: ignore[no-any-return]
            except ValueError:
                return None
    return None


class OpaqueEngineError(exc.ArgumentError):
    """A facade cannot tell whether the engine it is given connects with TLS."""


def pool_options(sync_engine: Any) -> dict[str, Any]:
    """The keyword arguments of :func:`pgflowrs.asyncapi.create_pool` for the
    database a pgflowrs engine points at, for the facades (``Orm``, ``FastDB``,
    ``FastAsyncSession``, ``prepare(engine)``) that open their own connections (over
    the asyncio driver, TLS included) instead of the engine's pool: what the URL
    says, the TLS parameters of the engine's ``connect_args``
    (``connect_args={"ssl": ctx}``: ignoring them would connect in clear where the
    engine connects encrypted), and ``acquire_timeout`` from the engine pool's
    ``pool_timeout``. The other ``connect_args`` are not applied by the facades.

    When the connect arguments cannot be read (a ``creator``, an ``async_creator``, a
    ``do_connect`` listener) and the URL itself has no TLS parameter, the facade could
    be building a plaintext pool for an engine that is encrypted: that raises."""
    options = sync_engine.dialect._connect_options(sync_engine.url)
    pairs: list[tuple[str, Any]] = []
    for key in [k for k in options if k in TLS_KEYS]:
        value = options.pop(key)
        pairs.extend((key, each) for each in (value if isinstance(value, tuple) else (value,)))
    args = _connect_args_of(sync_engine)
    opaque = (
        args is None
        or "async_creator_fn" in args
        or bool(getattr(sync_engine.dialect.dispatch, "do_connect", None))
    )
    if opaque and not pairs:
        raise OpaqueEngineError(
            "the facade opens its own connections and cannot see how this engine "
            "connects (creator, async_creator, a do_connect listener, or a "
            "SQLAlchemy that builds connect_args differently): it might be building "
            "a plaintext pool for an engine that is encrypted. Add ?sslmode=disable "
            "to the engine's URL if the connection is plain, or sslmode=<mode> (with "
            "sslrootcert, ...) for TLS"
        )
    if args is not None:
        for key, value in args.items():
            if key in TLS_KEYS and value is not None:
                pairs.append((key, value))
    tls = asyncapi.TLSConfig.from_pairs(pairs)
    if tls is not None:
        options["ssl"] = tls
    timeout = getattr(sync_engine.pool, "timeout", None)
    options["acquire_timeout"] = timeout() if callable(timeout) else None
    return options


def _register() -> None:
    """Register the driver in SQLAlchemy's dialect registry.

    `registry.register` is the supported third-party hook: the URL's driver
    resolves through `sqlalchemy.dialects`'s PluginLoader, which consults
    the registered impls before its auto-import. Doing this at import time
    keeps the driver usable from any environment without a wheel rebuild.
    """
    from sqlalchemy.dialects import registry

    mod = __name__
    registry.register("postgresql.pgflowrs", mod, "dialect")
    registry.register("postgresql.pgflowrs_async", mod, "dialect_async")


_register()
