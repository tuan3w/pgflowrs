"""pgflowrs.dbapi — a PEP 249 (DB-API 2.0) PostgreSQL driver over the
sqlahydrate Rust engine.

The engine (libsqlahydrate.so) owns one tokio runtime and one connection; this
module is the Python surface: connect(), Connection, Cursor, the exception
hierarchy, and the type constructors PEP 249 requires. Parameters are bound
with the types the server declared for each ``$n`` placeholder, so a Python
``int`` binds as int2/int4/int8 to match the column, a ``str`` to a UUID column
parses as a UUID, and a ``Decimal``-style string to NUMERIC binds in the
base-10000 binary form the server expects.

Usage::

    import pgflowrs.dbapi as pg

    conn = pg.connect("postgresql://user:pass@host/db")
    cur = conn.cursor()
    cur.execute("SELECT id, name FROM users WHERE age > %s", (21,))
    for row in cur.fetchall():
        print(row)
    conn.commit()
    conn.close()

The SQL text uses ``%s`` placeholders (PEP 249 ``paramstyle = "pyformat"``);
the driver translates them to PostgreSQL's ``$n`` before binding. Literal
``%`` inside a string must be doubled (``'50%%'``), as with psycopg2.
"""

from __future__ import annotations

import ctypes
import datetime
import decimal
import ipaddress
import json
import re
import sys
import threading
import warnings
import uuid as uuid_module
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from functools import lru_cache
from itertools import repeat
from operator import itemgetter
from typing import Any, cast
from urllib.parse import quote, unquote_to_bytes

from ._lib import _exec, _lib, _take
from ._orjson import orjson as _orjson
from ._range import RANGE_ARRAY_ELEMENT_OID, RANGE_DECODERS, Range, range_to_text

# meteorjson (or a fixed orjson) when installed, see _orjson.py
_orjson_loads = None if _orjson is None else _orjson.loads


def _loads_envelope(raw: bytes) -> Any:
    """Parse the engine's JSON envelope with orjson when it is installed.

    The engine writes only what orjson reads back unchanged (finite floats,
    integers within 64 bits; numeric and out-of-range jsonb numbers travel as
    text), so orjson is used as is. A document it refuses (it is stricter than
    ``json``) returns ``None`` and the caller falls back to the standard library.
    """
    if _orjson_loads is None or not raw:
        return None
    try:
        return _orjson_loads(raw)
    except ValueError:
        return None


# PEP 249 module globals -----------------------------------------------------

apilevel = "2.0"
threadsafety = 1  # modules may be shared, connections may not
paramstyle = "pyformat"

# Set by pgflowrs.__init__ so a SQLAlchemy dialect can retrieve it (its
# import_dbapi returns these modules).
__version__: str

# The engine returns one JSON document per call; a row is a JSON array whose
# values are already decoded (numbers, strings, bools, nulls, nested objects
# for JSON/JSONB). The DBAPI maps them to Python objects below.


# Exception hierarchy (PEP 249 §2.7) ------------------------------------------


class Warning(Exception):
    """Exception raised for important warnings like data truncations."""


class Error(Exception):
    """Exception raised for errors that are related to the database.

    A server error carries its SQLSTATE as ``pgcode`` (psycopg2's name) and
    ``sqlstate`` (asyncpg's), and the server's message as ``pgerror``. The error
    of a pipelined statement also carries every result of its pipeline as
    ``results``."""

    pgcode: str | None = None
    sqlstate: str | None = None
    pgerror: str | None = None
    # The fields of the server's ErrorResponse (asyncpg's names; ``message_primary`` is
    # psycopg2's ``diag.message_primary``: ``pgerror`` also carries the severity, the
    # detail and the hint). None for an error that is not the server's.
    severity: str | None = None
    message_primary: str | None = None
    detail: str | None = None
    hint: str | None = None
    # The results of the pipeline whose failure this is (``asyncapi.Pipeline``).
    results: list[Any] | None = None


class InterfaceError(Error):
    """Exception raised for errors that are related to the database interface
    rather than the database itself."""


class DatabaseError(Error):
    """Exception raised for errors that are related to the database."""


class DataError(DatabaseError):
    """Exception raised for errors due to problems with the processed data."""


class OperationalError(DatabaseError):
    """Exception raised for errors that are related to the database's
    operation and not necessarily under the control of the programmer."""


class IntegrityError(DatabaseError):
    """Exception raised when the relational integrity of the database is
    affected (e.g. a foreign key check fails)."""


class InternalError(DatabaseError):
    """Exception raised when the database encounters an internal error."""


class ProgrammingError(DatabaseError):
    """Exception raised for programming errors (e.g. table not found)."""


class NotSupportedError(DatabaseError):
    """Exception raised when a method or database API is not supported."""


class TLSNotSupportedError(InterfaceError):
    """TLS was asked for where pgflowrs cannot do it: through the synchronous
    driver (``pgflowrs.dbapi``, its SQLAlchemy dialect, ``pgflowrs.Batch``), which
    has no TLS yet, or with a TLS parameter the asyncio driver does not implement.
    It is raised before any socket is opened, so a request for an encrypted
    connection never becomes a plain one."""


class TLSError(OperationalError):
    """The asyncio driver could not set up the TLS session: the server does not
    do TLS where the ``sslmode`` requires it, or the handshake or the
    certificate verification failed."""


# SQLSTATE -> exception mapping. The engine reports the server's SQLSTATE
# (five characters, e.g. "23505"); the mapping follows the classes PEP 249
# names. An unmapped class falls back to DatabaseError.
_SQLSTATE_MAP: dict[str, type[DatabaseError]] = {
    "03": OperationalError,  # SQL statement not yet complete
    "08": OperationalError,  # connection exception
    "09": OperationalError,  # triggered action exception
    "0A": NotSupportedError,  # feature not supported
    "0F": OperationalError,  # locator exception
    "0L": OperationalError,  # invalid grantor, operator
    "0P": OperationalError,  # invalid role specification
    "20": OperationalError,  # case not found
    "21": ProgrammingError,  # cardinality violation
    "22": DataError,  # data exception
    "23": IntegrityError,  # integrity constraint violation
    "24": OperationalError,  # invalid cursor state
    "25": OperationalError,  # invalid transaction state
    "26": ProgrammingError,  # invalid SQL statement name
    "27": OperationalError,  # triggered data change violation
    "28": OperationalError,  # invalid authorization specification
    "2B": OperationalError,  # dependent privilege still exist
    "2D": OperationalError,  # invalid transaction termination
    "2F": OperationalError,  # SQL routine exception
    "34": OperationalError,  # invalid cursor name
    "38": OperationalError,  # external routine exception
    "39": OperationalError,  # external routine invocation exception
    "3B": OperationalError,  # savepoint exception
    "3D": OperationalError,  # invalid catalog name
    "3F": OperationalError,  # invalid schema name
    "40": OperationalError,  # transaction rollback
    "42": ProgrammingError,  # syntax error or access rule violation
    "44": IntegrityError,  # with check option violation
    "53": OperationalError,  # insufficient resources
    "54": OperationalError,  # program limit exceeded
    "55": OperationalError,  # object not in prerequisite state
    "57": OperationalError,  # operator intervention
    "58": InternalError,  # system error
    "72": OperationalError,  # snapshot failure
}


def _exception_for(
    err: Mapping[str, Any], cls: type[DatabaseError] | None = None
) -> DatabaseError:
    """The PEP 249 exception for an error body ``{"message", "sqlstate", ...}``: of
    ``cls``, or of the class the SQLSTATE's first two characters map to (DatabaseError
    when there is none), with the server's fields set."""
    message = str(err.get("message") or "database error")
    sqlstate = str(err.get("sqlstate") or "")
    error = (cls or _SQLSTATE_MAP.get(sqlstate[:2], DatabaseError))(message)
    error.pgcode = error.sqlstate = sqlstate or None
    error.pgerror = message
    error.severity = err.get("severity")
    error.message_primary = err.get("message_primary")
    error.detail = err.get("detail")
    error.hint = err.get("hint")
    return error


def _raise_for_envelope(envelope: dict[str, Any]) -> None:
    """Raise the PEP 249 exception for an error envelope.

    The envelope is ``{"error": {"message": ..., "sqlstate": ...}}`` (the server's
    severity, primary message, detail and hint too when it sent them); an empty or
    missing sqlstate maps to DatabaseError.
    """
    raise _exception_for(envelope.get("error") or {})


def _connect_error(raw: bytes | str | None, dsn: str = "", prefix: str = "") -> OperationalError:
    """The exception for a failed connect, from the engine's error envelope.

    Every failure to connect is an :class:`OperationalError` (as psycopg2 raises it);
    one the server answered (bad password ``28P01``, missing database ``3D000``, too
    many connections ``53300``, ...) carries its ``sqlstate`` / ``pgcode``, ``severity``,
    ``detail`` and ``hint``, anything else (a bad connection string, DNS, a refused
    socket, a ``require_auth`` refusal) has no SQLSTATE. ``prefix`` goes before the
    engine's text."""
    err: Mapping[str, Any] = {}
    try:
        decoded = json.loads(raw) if raw else None
        if isinstance(decoded, dict) and isinstance(decoded.get("error"), dict):
            err = decoded["error"]
    except ValueError:
        pass
    message = err.get("message")
    text = prefix + _connect_failure(str(message), dsn) if message else "connect failed"
    body = {**err, "message": text}
    return cast(OperationalError, _exception_for(body, OperationalError))


# Parameter encoding ----------------------------------------------------------

# The engine's FFI takes parameters as a JSON array. JSON has no date, time,
# UUID or Decimal types, so those are serialised to the forms the engine
# understands: dates/times/datetimes to their ISO text (the engine parses them
# against the server-declared column type), UUIDs to their string form, and
# Decimals to their decimal string (the engine encodes NUMERIC from text).


def _timedelta_to_iso8601(td: datetime.timedelta) -> str:
    """Serialise a ``datetime.timedelta`` to an ISO-8601 duration string, the
    form the engine parses into PostgreSQL's interval text (``P[n]Y[n]M[n]DT[n]H
    [n]M[n[.n]S]``). A timedelta carries no calendar part, so it maps to the
    days/time part only; a negative duration gets the leading '-'."""
    neg = td < datetime.timedelta(0)
    td = abs(td)
    days = td.days
    seconds = td.seconds
    microseconds = td.microseconds
    hours, rem = divmod(seconds, 3600)
    minutes, seconds = divmod(rem, 60)
    sign = "-" if neg else ""
    body = "P"
    if days:
        body += f"{days}D"
    if hours or minutes or seconds or microseconds:
        body += "T"
        if hours:
            body += f"{hours}H"
        if minutes:
            body += f"{minutes}M"
        if microseconds:
            frac = f"{seconds}.{microseconds:06d}".rstrip("0")
            body += f"{frac}S"
        elif seconds:
            body += f"{seconds}S"
    elif not days:
        # Zero duration: ISO-8601 requires a time part ("PT0S").
        body += "T0S"
    return sign + body


def _json_default(value: Any) -> Any:
    """Serialise a Python parameter the JSON encoder does not know natively
    (it handles None, bool, int, float, str, list, tuple and dict itself) to
    the shape the engine binds."""
    encoder = _COLUMN_ENCODERS.get(value.__class__)
    if encoder is not None:
        return encoder(value)
    if isinstance(value, datetime.timedelta):
        return _timedelta_to_iso8601(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(
        value,
        (
            ipaddress.IPv4Address,
            ipaddress.IPv6Address,
            ipaddress.IPv4Interface,
            ipaddress.IPv6Interface,
            ipaddress.IPv4Network,
            ipaddress.IPv6Network,
        ),
    ):
        return str(value)
    if isinstance(value, uuid_module.UUID):
        return str(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        # BYTEA columns bind from the hex text the engine decodes.
        return bytes(value).hex()
    if isinstance(value, Range):
        return range_to_text(value)
    raise InterfaceError(f"cannot bind parameter of type {type(value).__name__}")


_dumps = json.JSONEncoder(
    separators=(",", ":"), default=_json_default, allow_nan=False
).encode


def _c_encoder() -> Callable[[Any, int], Any] | None:
    """The standard library's C encoder with ``_dumps``'s settings, built once.

    ``JSONEncoder.encode`` rebuilds it on every call, which costs more than encoding a
    statement's few parameters. None when this interpreter has no C encoder or it takes other
    arguments, which leaves ``_dumps`` in use."""
    try:
        from json.encoder import c_make_encoder, encode_basestring_ascii

        if c_make_encoder is None:
            return None
        encode = c_make_encoder(
            None, _json_default, encode_basestring_ascii, None, ":", ",", False, False, False
        )
        if "".join(encode([1, "a", None, 1.5, True], 0)) != '[1,"a",null,1.5,true]':
            return None
        try:
            encode([float("nan")], 0)
        except ValueError:
            return encode  # type: ignore[no-any-return]
    except Exception:  # noqa: BLE001 - any difference in this interpreter's encoder
        pass
    return None


_encode_chunks = _c_encoder()
_orjson_dumps = None if _orjson is None else _orjson.dumps


def _finite(value: Any) -> Any:
    """``value`` with every NaN/Infinity float replaced by its text (JSON has no
    such number; the engine parses the text for a float or numeric parameter)."""
    if isinstance(value, float):
        if value != value:
            return "NaN"
        return (
            value if value - value == 0 else ("Infinity" if value > 0 else "-Infinity")
        )
    if isinstance(value, (list, tuple)):
        return [_finite(v) for v in value]
    if isinstance(value, dict):
        return {k: _finite(v) for k, v in value.items()}
    return value


def _dumps_with_non_finite(value: Any) -> str:
    try:
        return _dumps(value)
    except ValueError as exc:
        if "float" not in str(exc):
            raise
        return _dumps(_finite(value))


def _dump_params(values: Sequence[Any]) -> bytes:
    """The JSON array of one statement's parameters, as the engine takes it."""
    if values.__class__ is not list and values.__class__ is not tuple:
        values = list(values)
    if _orjson_dumps is not None and _orjson_can_encode(values):
        try:
            return _orjson_dumps(values, default=_json_default)  # type: ignore[no-any-return]
        except (TypeError, ValueError):
            pass  # an int past 64 bits, a lone surrogate...: the standard path decides
    if _encode_chunks is not None:
        try:
            return "".join(_encode_chunks(values, 0)).encode("utf-8")
        except (ValueError, RecursionError):
            # a NaN or an infinity: the standard path turns it into text; a circular structure
            # (this encoder keeps no markers): the standard path reports it as a ValueError
            pass
    try:
        return _dumps(values).encode("utf-8")
    except ValueError:
        return _dumps_with_non_finite(values).encode("utf-8")


_NATIVE_KINDS = frozenset({int, float, str, bool, type(None)})
_NONE_KIND = type(None)

# What each parameter class serialises to, for a column whose values are all one
# of these (the JSON encoder's per-value ``default`` hook is the general path).
_COLUMN_ENCODERS: dict[type, Callable[[Any], Any]] = {
    datetime.datetime: datetime.datetime.isoformat,
    datetime.date: datetime.date.isoformat,
    datetime.time: datetime.time.isoformat,
    datetime.timedelta: _timedelta_to_iso8601,
    uuid_module.UUID: str,
    decimal.Decimal: str,
    bytes: bytes.hex,
    Range: range_to_text,
}

# The classes whose parameters the fast library (when installed) serialises exactly as the standard
# encoder does: anything else (a subclass, an Enum, a dataclass, a container that may hold a NaN) takes
# the standard path, so a value never binds differently because the library is installed.
_ORJSON_SAFE = _NATIVE_KINDS | frozenset(_COLUMN_ENCODERS)


def _orjson_can_encode(values: Sequence[Any]) -> bool:
    for value in values:
        cls = value.__class__
        if cls not in _ORJSON_SAFE or (cls is float and value - value != 0):
            return False
    return True


def _encode_column(column: Sequence[Any]) -> Sequence[Any]:
    """One column's values in the JSON shape the engine binds, converted in
    bulk when they share one class (the usual shape of an ``executemany``)."""
    kinds = set(map(type, column))
    if kinds <= _NATIVE_KINDS:
        return column
    has_none = _NONE_KIND in kinds
    if has_none:
        kinds.discard(_NONE_KIND)
    if len(kinds) == 1:
        encode = _COLUMN_ENCODERS.get(next(iter(kinds)))
        if encode is not None:
            if has_none:
                return [None if v is None else encode(v) for v in column]
            return list(map(encode, column))
    return column


def _dump_rows(
    order: tuple[str | None, ...],
    rows: Sequence[Sequence[Any] | Mapping[str, Any]],
    error: type[Exception],
) -> bytes:
    """The JSON array of an ``executemany``'s parameter columns: one array per
    placeholder holding that parameter's value in every row. ``rows`` is
    non-empty and uniform (every row a mapping, or every row a sequence).
    Raises ``error`` for a missing, extra or mis-shaped parameter."""
    n = len(order)
    if n == 0:
        raise error("the statement has no placeholder")
    columns: list[Sequence[Any]] | None = None
    if isinstance(rows[0], Mapping):
        if None in order:
            raise error(
                "argument formats can't be mixed: positional placeholders "
                "with a mapping of parameters"
            )
        if set(map(type, rows)) == {dict}:
            try:
                columns = [list(map(itemgetter(name), rows)) for name in order]  # type: ignore[arg-type]
            except KeyError:
                columns = None
        if columns is None:
            for row in rows:
                for name in order:
                    if name not in row:  # type: ignore[operator]
                        raise error(f"missing parameter {name!r}")
            columns = [[row[name] for row in rows] for name in order]  # type: ignore[index]
    else:
        if any(name is not None for name in order):
            raise error(
                "argument formats can't be mixed: named placeholders "
                "with a sequence of parameters"
            )
        for row in rows:
            if len(row) != n:  # type: ignore[arg-type]
                raise error(f"expected {n} parameters, got {len(row)}")  # type: ignore[arg-type]
        columns = list(zip(*rows))
    encoded = [_encode_column(column) for column in columns]
    try:
        return _dumps(encoded).encode("utf-8")
    except ValueError:
        return _dumps_with_non_finite(encoded).encode("utf-8")


# SQL translation: pyformat (%s / %(name)s) -> PostgreSQL ($n) ---------------

# A pyformat placeholder is a %s or a %(name)s outside a quoted string.
# Literal % inside a string is doubled (%% -> %), as psycopg2 does; a % inside
# a quoted string is passed through untouched. The scan tracks single quotes
# and double quotes so a placeholder-looking sequence inside a string literal
# is not translated.
_NAME_PLACEHOLDER_RE = re.compile(r"%\(([^)]*)\)s")

# The explicit cast that follows a placeholder, as the dialect renders it
# (``::VARCHAR``, ``::NUMERIC(10, 2)``, ``::TIMESTAMP WITH TIME ZONE``,
# ``::INTEGER[]``). It must take the whole type: a cast read short
# (``CHARACTER`` of ``CHARACTER VARYING``) would make two types look alike.
_CAST_RE = re.compile(
    r"::[\w.\"]+"
    r"(?:\s+(?:PRECISION|VARYING|WITH|WITHOUT|TIME|ZONE|YEAR|MONTH|DAY|HOUR|MINUTE|SECOND|TO))*"
    r"(?:\([\d, ]*\))?"
    r"(?:\s+WITH(?:OUT)?\s+TIME\s+ZONE)?"
    r"(?:\[\d*\])*",
    re.IGNORECASE,
)


@lru_cache(maxsize=1024)
def _translate_paramstyle(
    sql: str, alias: tuple[tuple[str, str], ...] = ()
) -> tuple[str, tuple[str | None, ...]]:
    """``sql`` with its pyformat placeholders translated to ``$n`` (see
    ``_scan_placeholders``); ``alias`` merges the named placeholders it lists."""
    return _scan_placeholders(sql, dict(alias), None)


def _scan_placeholders(
    sql: str,
    alias: dict[str, str],
    casts: dict[str, set[str | None]] | None,
) -> tuple[str, tuple[str | None, ...]]:
    """Translate pyformat placeholders to ``$n``; return the SQL and the
    parameter order.

    ``alias`` renames a named placeholder before it is numbered (see
    ``_merge_aliases``); ``casts``, when given, collects for each name the
    casts that follow its occurrences (None for an occurrence with none).

    ``%s`` placeholders bind positionally (the order entry is None);
    ``%(name)s`` placeholders bind by name (the entry is the name), and a name
    that repeats keeps one ``$n``: SQLAlchemy renders the same bind in SELECT
    and GROUP BY, and the server only matches the two expressions when they
    are the same parameter. Literal ``%%`` (an escaped percent) becomes a
    single ``%``, inside a quoted string too (SQLAlchemy doubles every ``%`` of
    a ``text()``, quoted or not, and psycopg2 undoes it). Any other ``%`` inside
    a single- or double-quoted string is left as-is.
    """
    out: list[str] = []
    order: list[str | None] = []
    named: dict[str, int] = {}
    i = 0
    n = 0
    in_single = False
    in_double = False
    while i < len(sql):
        ch = sql[i]
        if in_single or in_double:
            if ch == "%" and sql.startswith("%%", i):
                out.append("%")
                i += 2
                continue
            out.append(ch)
            if ch == ("'" if in_single else '"'):
                in_single = in_double = False
            i += 1
            continue
        if ch == "'":
            in_single = True
            out.append(ch)
            i += 1
            continue
        if ch == '"':
            in_double = True
            out.append(ch)
            i += 1
            continue
        if ch == "%":
            m = _NAME_PLACEHOLDER_RE.match(sql, i)
            if m:
                name = m.group(1)
                if casts is not None:
                    cast = _CAST_RE.match(sql, m.end())
                    casts.setdefault(name, set()).add(
                        " ".join(cast.group().upper().split()) if cast else None
                    )
                name = alias.get(name, name)
                if name not in named:
                    n += 1
                    named[name] = n
                    order.append(name)
                out.append(f"${named[name]}")
                i = m.end()
                continue
            if i + 1 < len(sql) and sql[i + 1] == "%":
                out.append("%")
                i += 2
                continue
            if i + 1 < len(sql) and sql[i + 1] == "s":
                n += 1
                out.append(f"${n}")
                order.append(None)
                i += 2
                continue
            raise ProgrammingError(f"unsupported format character '%' at {i}")
        out.append(ch)
        i += 1
    return "".join(out), tuple(order)


@lru_cache(maxsize=1024)
def _cast_groups(sql: str) -> tuple[tuple[str, ...], ...]:
    """The named placeholders that always carry one and the same explicit cast,
    grouped by that cast (groups of two or more): the binds whose values
    `_merge_aliases` may find equal."""
    casts: dict[str, set[str | None]] = {}
    _scan_placeholders(sql, {}, casts)
    by_cast: dict[str, list[str]] = {}
    for name, kinds in casts.items():
        if len(kinds) == 1:
            (cast,) = kinds
            if cast is not None:
                by_cast.setdefault(cast, []).append(name)
    return tuple(tuple(names) for names in by_cast.values() if len(names) > 1)


_MERGEABLE_BINDS = frozenset(
    {
        str,
        int,
        bool,
        float,
        decimal.Decimal,
        datetime.date,
        datetime.datetime,
        datetime.time,
        uuid_module.UUID,
        bytes,
    }
)
# Classes whose equal values can still print differently (``-0.0``, ``1.0`` vs
# ``1.00``, one instant in two zones); those must match to the last digit.
_EXACT_BINDS = frozenset({float, decimal.Decimal, datetime.datetime, datetime.time})


def _same_bind(first: Any, second: Any) -> bool:
    kind = first.__class__
    if kind is not second.__class__ or kind not in _MERGEABLE_BINDS or first != second:
        return False
    return kind not in _EXACT_BINDS or repr(first) == repr(second)


def _merge_aliases(
    groups: tuple[tuple[str, ...], ...], params: Mapping[str, Any]
) -> tuple[tuple[str, str], ...]:
    """``(name, kept)`` pairs for binds that can be sent as one parameter.

    The server matches a SELECT expression to the GROUP BY / ORDER BY one only
    when both use the same parameter, but SQLAlchemy gives each occurrence of
    ``users.name LIKE 'x'`` its own bind (psycopg2 inlines the values, so the
    expressions are equal there). Two binds with the same explicit cast and
    the same value are the same expression, so they share one ``$n``."""
    alias: list[tuple[str, str]] = []
    for names in groups:
        kept: list[str] = []
        for name in names:
            if name not in params:
                continue
            for earlier in kept:
                if _same_bind(params[earlier], params[name]):
                    alias.append((name, earlier))
                    break
            else:
                kept.append(name)
    return tuple(alias)


# Type constructors (PEP 249 §2.4) --------------------------------------------

Date = datetime.date
Time = datetime.time
Timestamp = datetime.datetime
DateFromTicks = datetime.date.fromtimestamp


# datetime.time has no fromtimestamp; PEP 249 names it anyway. Build the time
# from the tick count's seconds-of-day (the DB-API's ticks are Unix seconds).
def _time_from_ticks(ticks: float) -> datetime.time:
    return datetime.datetime.fromtimestamp(ticks).time()


TimeFromTicks = _time_from_ticks
TimestampFromTicks = datetime.datetime.fromtimestamp

_BINARY = memoryview


def Binary(value: bytes) -> bytes:
    """Return an object objects can include in a WHERE clause to match a
    binary column."""
    return bytes(value)


class _DBAPITypeObject:
    """A PEP 249 type object: compares equal to every type code (a type's OID,
    the ``type_code`` of ``cursor.description``) of its family."""

    __slots__ = ("values",)

    def __init__(self, *values: int) -> None:
        self.values = frozenset(values)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, _DBAPITypeObject):
            return self.values == other.values
        return other in self.values

    def __hash__(self) -> int:
        return hash(self.values)

    def __repr__(self) -> str:
        return f"<DBAPITypeObject {sorted(self.values)}>"


STRING = _DBAPITypeObject(18, 19, 25, 1042, 1043)
BINARY = _DBAPITypeObject(17)
NUMBER = _DBAPITypeObject(20, 21, 23, 700, 701, 790, 1700)
DATETIME = _DBAPITypeObject(702, 703, 1082, 1083, 1114, 1184, 1186, 1266)
ROWID = _DBAPITypeObject(26)


def _begin_statement(readonly: bool | None, deferrable: bool | None) -> str:
    """``BEGIN`` with the transaction characteristics a connection was given."""
    parts = ["BEGIN"]
    if readonly is not None:
        parts.append("READ ONLY" if readonly else "READ WRITE")
    if deferrable is not None:
        parts.append("DEFERRABLE" if deferrable else "NOT DEFERRABLE")
    return " ".join(parts)


def _session_readonly_statement(readonly: bool | None) -> str:
    """The statement that gives a session the read-only default an autocommit
    connection's ``readonly`` asks for (``None``: the server's own default)."""
    value = "DEFAULT" if readonly is None else ("on" if readonly else "off")
    return f"SET default_transaction_read_only = {value}"


# Connection ------------------------------------------------------------------


class Connection:
    """A DBAPI connection to one PostgreSQL database.

    One connection owns one Rust-side handle (its own tokio runtime and
    connection); cursors on it share the handle and serialise through it.
    Transactions are explicit: ``commit()``/``rollback()`` send the SQL the
    server expects; the connection is in autocommit until the first statement
    opens a transaction block (the PostgreSQL default).
    """

    def __init__(self, handle: Any, lib: Any) -> None:
        self._handle = handle
        self._lib = lib
        self._closed = False
        self._lock = threading.Lock()
        self._open = [True]  # popped by the one close() that frees the handle
        # PEP 249: the connection is in a transaction by default
        # (autocommit=False). The engine runs each statement in its own
        # implicit transaction, so the driver opens one explicitly before
        # the first statement and closes it on commit()/rollback().
        self._in_transaction = False
        self._autocommit = False
        self._readonly: bool | None = None
        self._deferrable: bool | None = None
        # The ``default_transaction_read_only`` the session holds because of
        # ``readonly`` (autocommit connections only; ``None``: untouched)
        self._session_readonly: bool | None = None
        # inet/cidr arrive as ipaddress objects (asyncpg's); False leaves the
        # server's text, as psycopg2 does.
        self.native_inet_types = True
        self._notices: list[str] = []

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:  # noqa: BLE001, S110 - best-effort cleanup in __del__
            pass

    # -- PEP 249 connection methods ------------------------------------------

    def close(self) -> None:
        """Close the connection. The handle is freed once; further calls are
        no-ops. An open transaction is rolled back first: PEP 249 requires a
        closed connection to leave no side effects, and dropping the handle
        with a transaction still open would silently discard its writes."""
        if self._closed:
            return
        try:
            self._open.pop()  # whoever pops the one token frees the handle; list.pop is atomic, and no lock can deadlock a signal handler
        except IndexError:
            return
        self._closed = True
        if self._in_transaction:
            self._in_transaction = False
            try:
                self._execute_simple("ROLLBACK", closing=True)
            except Error:
                pass
        self._lib.ffi_conn_free(self._handle)

    def commit(self) -> None:
        """Commit the current transaction."""
        if self._in_transaction:
            self._in_transaction = False
            self._execute_simple("COMMIT")

    def rollback(self) -> None:
        """Roll back the current transaction."""
        if self._in_transaction:
            self._in_transaction = False
            self._execute_simple("ROLLBACK")

    @property
    def notices(self) -> list[str]:
        """The server's notices (``NOTICE``, ``WARNING``, ...) as libpq prints
        them, oldest first, the latest 50 kept; the list is the caller's to
        clear (psycopg2's ``connection.notices``)."""
        if not self._closed:
            with self._lock:
                raw = _take(self._lib, self._lib.ffi_conn_take_notices(self._handle))
            if raw:
                self._notices.extend(json.loads(raw))
                del self._notices[:-50]
        return self._notices

    def cursor(self, name: str | None = None, *, withhold: bool = False) -> Cursor:
        """Return a new Cursor object using this connection.

        With a ``name`` the cursor is a server-side one (psycopg2's named
        cursor): ``execute`` declares a PostgreSQL cursor and the fetch methods
        read from it as they are called, so a large result is not held in memory.
        ``withhold`` keeps it open past the end of its transaction; on an
        autocommit connection every cursor is held, as no block exists to hold
        it."""
        if self._closed:
            raise InterfaceError("connection is closed")
        return Cursor(self, name, withhold=withhold)

    @property
    def in_transaction(self) -> bool:
        """Whether a transaction block is open (a statement ran since the last
        ``commit`` or ``rollback``)."""
        return self._in_transaction

    @property
    def autocommit(self) -> bool:
        """Whether statements run outside a transaction block, each committing
        on its own. Changing it inside a transaction is an error (psycopg2's
        rule)."""
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        value = bool(value)
        if value != self._autocommit and self._in_transaction:
            raise ProgrammingError("autocommit cannot be used inside a transaction")
        self._autocommit = value

    @property
    def readonly(self) -> bool | None:
        """Whether the connection's transactions are ``READ ONLY`` (None: the
        server's default). On an autocommit connection every statement is its own
        transaction, so it makes the session's ``default_transaction_read_only``
        ``on`` / ``off`` (psycopg2's ``set_session(readonly=..., autocommit=True)``);
        the ``SET`` goes out before the next statement, once per change."""
        return self._readonly

    @readonly.setter
    def readonly(self, value: bool | None) -> None:
        self._set_characteristic("_readonly", value)

    @property
    def deferrable(self) -> bool | None:
        """Whether the connection's transactions are ``DEFERRABLE`` (None: the
        server's default). It only means something inside a transaction block, so
        an autocommit connection ignores it."""
        return self._deferrable

    @deferrable.setter
    def deferrable(self, value: bool | None) -> None:
        self._set_characteristic("_deferrable", value)

    def _set_characteristic(self, attribute: str, value: bool | None) -> None:
        setattr(self, attribute, None if value is None else bool(value))

    # -- internals -------------------------------------------------------------

    def _execute_simple(self, sql: str, *, closing: bool = False) -> dict[str, Any]:
        """Run one statement with no parameters; return the parsed envelope. A closed connection's handle is freed: nothing may use it
        (``closing``: the ROLLBACK ``close()`` itself sends before it frees the handle)."""
        if self._closed and not closing:
            raise InterfaceError("connection is closed")
        self._begin_if_needed(sql)
        with self._lock:
            raw = _exec(
                self._lib,
                self._lib.ffi_conn_exec_query,
                self._handle,
                sql.encode("utf-8"),
                None,
            )
        return self._parse(raw)

    def _begin_if_needed(self, sql: str) -> None:
        """Open a transaction before the first statement (PEP 249
        autocommit=False). Transaction-control statements themselves do not
        open one; they end the current one. An autocommit connection never
        opens one."""
        if self._autocommit:
            if self._readonly is not self._session_readonly:
                self._apply_session_readonly(self._readonly)
            return
        if self._session_readonly is not None:
            self._apply_session_readonly(None)  # autocommit was switched off
        head = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
        if head in ("BEGIN", "COMMIT", "ROLLBACK", "RELEASE", "START"):
            return
        if not self._in_transaction:
            self._in_transaction = True
            with self._lock:
                raw = _exec(
                    self._lib,
                    self._lib.ffi_conn_exec_query,
                    self._handle,
                    self._begin_statement().encode("ascii"),
                    None,
                )
            self._parse(raw)

    def _apply_session_readonly(self, value: bool | None) -> None:
        """Bring the session's ``default_transaction_read_only`` to ``value`` (before
        any ``BEGIN``: inside a block a ``SET`` would be rolled back with it)."""
        with self._lock:
            raw = _exec(
                self._lib,
                self._lib.ffi_conn_exec_query,
                self._handle,
                _session_readonly_statement(value).encode("ascii"),
                None,
            )
        self._parse(raw)
        self._session_readonly = value

    def _begin_statement(self) -> str:
        """``BEGIN`` with the connection's ``readonly``/``deferrable``
        characteristics, as psycopg2 sends them."""
        return _begin_statement(self._readonly, self._deferrable)

    def _execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        """Run one statement with parameters; return the parsed envelope.

        ``params`` is a sequence for ``%s`` placeholders or a mapping for
        ``%(name)s`` placeholders; a mapping with no matching key is an error.
        """
        if self._closed:
            raise InterfaceError("connection is closed")
        self._begin_if_needed(sql)
        translated, order = _translate_paramstyle(sql)
        if params is None:
            if order:
                raise ProgrammingError(
                    f"the statement has {len(order)} placeholder(s) but no "
                    "parameters were given"
                )
            payload = None
        elif isinstance(params, Mapping):
            if any(name is None for name in order):
                raise ProgrammingError(
                    "argument formats can't be mixed: positional placeholders "
                    "with a mapping of parameters"
                )
            groups = _cast_groups(sql)
            if groups:
                alias = _merge_aliases(groups, params)
                if alias:
                    translated, order = _translate_paramstyle(sql, alias)
            values: list[Any] = []
            for name in order:
                if name is None:  # unreachable: the any() guard above excludes it
                    continue
                if name not in params:
                    raise ProgrammingError(f"missing parameter {name!r}")
                values.append(params[name])
            payload = _dump_params(values)
        else:
            if any(name is not None for name in order):
                raise ProgrammingError(
                    "argument formats can't be mixed: named placeholders "
                    "with a sequence of parameters"
                )
            if len(params) != len(order):
                raise ProgrammingError(
                    f"expected {len(order)} parameters, got {len(params)}"
                )
            payload = _dump_params(params)
        with self._lock:
            raw = _exec(
                self._lib,
                self._lib.ffi_conn_exec_query,
                self._handle,
                translated.encode("utf-8"),
                payload,
            )
        return self._parse(raw)

    def _execute_multi(
        self,
        sql: str,
        rows: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> dict[str, Any]:
        """Run one multi-row INSERT: the same statement's VALUES clause
        repeated per row, one round-trip.

        ``rows`` is the per-row parameter sequences (positional SQL) or
        mappings (named SQL); every row must have the same shape. Returns
        the parsed envelope of the single statement."""
        if self._closed:
            raise InterfaceError("connection is closed")
        self._begin_if_needed(sql)
        translated, order = _translate_paramstyle(sql)
        payload = _dump_rows(order, rows, ProgrammingError)
        if translated.upper().rfind("VALUES") < 0:
            raise ProgrammingError("executemany batching needs a VALUES clause")
        with self._lock:
            raw = _exec(
                self._lib,
                self._lib.ffi_conn_exec_many,
                self._handle,
                translated.encode("utf-8"),
                payload,
            )
        return self._parse(raw)

    def _parse(self, raw: bytes) -> dict[str, Any]:
        value = _loads_envelope(raw)
        if value is None:
            text = raw.decode("utf-8") if raw else ""
            try:
                value = json.loads(text)
            except json.JSONDecodeError as exc:
                raise InternalError(
                    f"engine returned non-JSON: {text[:200]!r}"
                ) from exc
        if isinstance(value, dict) and "error" in value:
            _raise_for_envelope(value)
        return value if isinstance(value, dict) else {}


def connect(
    dsn: str = "",
    *,
    user: str | None = None,
    password: str | None = None,
    host: str | None = None,
    port: int | None = None,
    database: str | None = None,
    **kwargs: Any,
) -> Connection:
    """Connect to a PostgreSQL database.

    ``dsn`` is a libpq-style connection string
    (``postgresql://user:pass@host:port/dbname``). The keyword arguments are
    the PEP 249 alternatives; they override the DSN's components when given.
    """
    # Server startup parameters (libpq's application_name, search_path, ...)
    # travel in the connection startup packet, so they are set before any
    # statement and survive every ROLLBACK. They are not DSN query parameters:
    # a post-connect SET is undone by the first transaction rollback.
    server_settings = kwargs.pop("server_settings", None)
    dsn = _resolve_dsn(dsn, user, password, host, port, database, kwargs)
    lib = _lib()
    err = ctypes.c_char_p()
    dsn_bytes, params_json = _engine_args(dsn, server_settings)
    handle = lib.ffi_conn_connect(dsn_bytes, params_json, ctypes.byref(err))
    if not handle:
        raise _connect_error(err.value, dsn)
    return Connection(handle, lib)


# libpq's ``require_auth`` is a connection option, not a DSN parameter the engine's
# parser knows: it leaves the (canonical) connection string here and travels next to
# the startup parameters, as the pair ``["require_auth", value]`` of ``params_json``.
_REQUIRE_AUTH = "require_auth"


def _engine_args(
    dsn: str, server_settings: Mapping[str, Any] | None
) -> tuple[bytes, bytes | None]:
    """The connection string and the ``params_json`` an engine call takes: the
    server settings as startup parameters, and the DSN's ``require_auth`` (the last
    one, as libpq reads it; empty means not given) as the engine's connection option
    of that name. ``server_settings`` cannot carry it: it is no server setting."""
    pairs = [[str(k), str(v)] for k, v in (server_settings or {}).items()]
    if any(key == _REQUIRE_AUTH for key, _ in pairs):
        raise OperationalError(
            "connect: require_auth is a connection parameter, not a server setting: "
            "give it in the connection string or as a keyword of connect()"
        )
    if _REQUIRE_AUTH in dsn:
        parts = _parse_dsn(dsn)
        given = [v for k, v in parts.params if k == _REQUIRE_AUTH]
        if given:
            parts.params = [(k, v) for k, v in parts.params if k != _REQUIRE_AUTH]
            dsn = _render_dsn(parts)
            if given[-1].strip():
                pairs.append([_REQUIRE_AUTH, given[-1]])
    return dsn.encode("utf-8"), json.dumps(pairs).encode("utf-8") if pairs else None


def _server_list(value: str | int | Sequence[str | int] | None) -> list[str]:
    """A ``host`` or ``port`` argument as its list of entries: a comma list
    splits, a sequence maps to strings, None is empty."""
    if value is None:
        return []
    if isinstance(value, str):
        return value.split(",")
    if isinstance(value, int):
        return [str(value)]
    return [str(entry) for entry in value]


class _Parts:
    """A connection string taken apart the way tokio-postgres takes it apart.

    ``hosts`` are the servers of the authority part with their (optional) ports;
    ``params`` are the query parameters (or the other pairs of a keyword/value
    string), in order, percent-decoded."""

    __slots__ = ("dbname", "hosts", "params", "password", "user")

    def __init__(self) -> None:
        self.user: str | None = None
        self.password: str | None = None
        self.hosts: list[tuple[str, str | None]] = []
        self.dbname: str | None = None
        self.params: list[tuple[str, str]] = []


def _bad_dsn(what: str) -> OperationalError:
    return OperationalError(f"connect: invalid connection string: {what}")


def _unquote(text: str, what: str, *, lenient: bool = False) -> str:
    """``text`` percent-decoded. The engine reads the password as bytes, so a
    ``lenient`` decoding keeps bytes that are not UTF-8 as lone surrogates (and
    ``_render_dsn`` writes them back); everything else must be UTF-8."""
    try:
        return unquote_to_bytes(text).decode(
            "utf-8", "surrogateescape" if lenient else "strict"
        )
    except UnicodeDecodeError:
        raise _bad_dsn(f"{what} is not valid UTF-8 once percent-decoded") from None


_SECRET_PARAMS = frozenset({"sslpassword"})


def _bad_param(key: str, value: Any) -> OperationalError:
    """The error for an invalid value of a connection parameter (a secret's value
    never shown)."""
    shown = "<secret>" if key in _SECRET_PARAMS else repr(value)
    return OperationalError(
        f"connect: invalid connection string: invalid value {shown} for parameter {key!r}"
    )


def _parse_url(rest: str) -> _Parts:
    """``UrlParser`` of tokio-postgres 0.7, step for step: the FIRST ``@`` of the
    string ends the credentials (a ``?`` before it belongs to the password), the
    host runs to the first ``/`` or ``?``, the database to the next ``?``, the
    parameters are ``key=value`` pairs split on ``&``; there is no fragment and
    ``+`` is not a space. The engine parses the string with that code, so this is
    what it sees: the driver decides on TLS from the same reading."""
    parts = _Parts()
    at = rest.find("@")
    if at >= 0:
        creds, rest = rest[:at], rest[at + 1 :]
        user, colon, password = creds.partition(":")
        parts.user = _unquote(user, "the user")
        if colon:
            parts.password = _unquote(password, "the password", lenient=True)
    end = next((i for i, c in enumerate(rest) if c in "/?"), len(rest))
    host, rest = rest[:end], rest[end:]
    if host:
        for chunk in host.split(","):
            if chunk.startswith("["):
                close = chunk.find("]")
                if close < 0:
                    raise _bad_dsn("invalid host")
                name, tail = chunk[1:close], chunk[close + 1 :]
                if tail.startswith(":"):
                    port: str | None = tail[1:]
                elif not tail:
                    port = None
                else:
                    raise _bad_dsn("invalid host")
            else:
                name, colon, port_text = chunk.partition(":")
                port = port_text if colon else None
            parts.hosts.append(
                (
                    _unquote(name, "the host"),
                    None if port is None else _unquote(port, "the port"),
                )
            )
    if rest.startswith("/"):
        rest = rest[1:]
        end = rest.find("?")
        name, rest = (rest[:end], rest[end:]) if end >= 0 else (rest, "")
        if name:
            parts.dbname = _unquote(name, "the database")
    if rest.startswith("?"):
        rest = rest[1:]
        while rest:
            eq = rest.find("=")
            if eq < 0:
                raise _bad_dsn("unterminated parameter")
            key = _unquote(rest[:eq], "a parameter name")
            rest = rest[eq + 1 :]
            amp = rest.find("&")
            value, rest = (rest[:amp], rest[amp + 1 :]) if amp >= 0 else (rest, "")
            parts.params.append((key, _unquote(value, f"the value of {key!r}")))
    return parts


def _keyword_pairs(dsn: str) -> list[tuple[str, str]]:
    """The pairs of a libpq keyword/value string (``host=h sslmode='require'``):
    keys end at ``=`` or white space, a value is bare (to the next white space) or
    in single quotes, a backslash escapes the next character."""
    pairs: list[tuple[str, str]] = []
    i, n = 0, len(dsn)
    while True:
        while i < n and dsn[i].isspace():
            i += 1
        if i >= n:
            return pairs
        start = i
        while i < n and dsn[i] != "=" and not dsn[i].isspace():
            i += 1
        key = dsn[start:i]
        while i < n and dsn[i].isspace():
            i += 1
        if i >= n or dsn[i] != "=" or not key:
            raise _bad_dsn("expected key=value")
        i += 1
        while i < n and dsn[i].isspace():
            i += 1
        chars: list[str] = []
        if i < n and dsn[i] == "'":
            i += 1
            while i < n and dsn[i] != "'":
                if dsn[i] == "\\" and i + 1 < n:
                    i += 1
                chars.append(dsn[i])
                i += 1
            if i >= n:
                raise _bad_dsn("unterminated quoted value")
            i += 1
        else:
            while i < n and not dsn[i].isspace():
                if dsn[i] == "\\" and i + 1 < n:
                    i += 1
                chars.append(dsn[i])
                i += 1
        pairs.append((key, "".join(chars)))


def _parse_dsn(dsn: str) -> _Parts:
    """``dsn`` (a ``postgres://`` / ``postgresql://`` URL, or a keyword/value
    string) as its components; anything else raises."""
    for prefix in ("postgres://", "postgresql://"):
        if dsn.startswith(prefix):
            return _parse_url(dsn[len(prefix) :])
    # anything else is a keyword/value string, whatever its values hold (``://`` in a
    # password or an application_name is a value, not a URL)
    parts = _Parts()
    names: list[str] = []
    ports: list[str] = []
    rest: list[tuple[str, str]] = []
    for key, value in _keyword_pairs(dsn):
        if key == "user":
            parts.user = value
        elif key == "password":
            parts.password = value
        elif key == "dbname":
            parts.dbname = value
        elif key == "host":
            names.extend(
                chunk[1:-1] if chunk.startswith("[") and chunk.endswith("]") else chunk
                for chunk in value.split(",")
            )
        elif key == "port":
            ports.extend(value.split(","))  # whichever side of ``host`` it is on
        else:
            rest.append((key, value))
    if ports and not names:
        rest.append(("port", ",".join(ports)))
        ports = []
    if len(ports) > 1 and len(ports) != len(names):
        raise _bad_dsn(
            f"could not match {len(ports)} port numbers to {len(names)} hosts"
        )
    for number, name in enumerate(names):
        port = ports[number] if len(ports) > 1 else (ports[0] if ports else None)
        parts.hosts.append((name, port or None))
    parts.params = rest
    return parts


def _render_dsn(parts: _Parts) -> str:
    """The canonical URL for ``parts``: every component percent-encoded, so that
    the engine reads back exactly the components given, whatever characters they
    hold (``@ : / ? # % & = +``, white space, non-ASCII)."""
    out = "postgresql://"
    if parts.user is not None or parts.password is not None:
        out += quote(parts.user or "", safe="")
        if parts.password is not None:
            out += ":" + quote(parts.password, safe="", errors="surrogateescape")
        out += "@"
    chunks = []
    for name, port in parts.hosts:
        text = f"[{quote(name, safe=':')}]" if ":" in name else quote(name, safe="")
        if port is None and len(parts.hosts) > 1:
            port = "5432"
        chunks.append(text if port is None else f"{text}:{quote(port, safe='')}")
    out += ",".join(chunks)
    if parts.dbname:
        out += "/" + quote(parts.dbname, safe="")
    if parts.params:
        out += "?" + "&".join(
            f"{quote(key, safe='')}={quote(value, safe='')}"
            for key, value in parts.params
        )
    return out


def _merge_dsn(
    parts: _Parts,
    user: str | None,
    password: str | None,
    host: str | Sequence[str] | None,
    port: int | str | Sequence[int | str] | None,
    database: str | None,
    extra: Mapping[str, Any],
) -> None:
    """Override ``parts`` with the components of a ``connect`` call.

    ``host`` and ``port`` may name several servers, as libpq's lists do
    (``"a,b"`` / ``"5432,5433"``, or a sequence of each); one port serves
    every host, and a blank port is the default. Naming a user drops the URL's
    password (it belonged to the old user). ``extra`` becomes query parameters,
    replacing a parameter of the same name; a value of ``None`` is no value and
    leaves the DSN's alone."""
    if user is not None:
        # naming a user drops the password of the old one; a password with no user
        # (a keyword string) belongs to the user named
        parts.user, parts.password = (
            user,
            (parts.password if parts.user is None else None),
        )
    if password is not None:
        parts.password = password
        if parts.user is None:
            parts.user = ""
    names = _server_list(host)
    numbers = _server_list(port)
    if names:
        if len(numbers) == 1:
            numbers = numbers * len(names)
        elif numbers and len(numbers) != len(names):
            raise OperationalError(
                f"could not match {len(numbers)} port numbers to {len(names)} hosts"
            )
        elif not numbers and len(names) == 1 and parts.hosts:
            numbers = [parts.hosts[0][1] or ""]
        parts.hosts = [
            (name, (numbers[i] if numbers else "") or None)
            for i, name in enumerate(names)
        ]
    elif numbers and parts.hosts:
        if len(numbers) == 1:
            numbers = numbers * len(parts.hosts)
        elif len(numbers) != len(parts.hosts):
            raise OperationalError(
                f"could not match {len(numbers)} port numbers to {len(parts.hosts)} hosts"
            )
        parts.hosts = [(h, n or None) for (h, _), n in zip(parts.hosts, numbers)]
    elif numbers:
        parts.hosts = [("", numbers[0] or None)]
    if database is not None:
        parts.dbname = database
    for key, value in extra.items():
        if value is None:
            continue
        parts.params = [(k, v) for k, v in parts.params if k != key]
        parts.params.append((key, str(value)))


def _build_dsn(
    dsn: str,
    user: str | None,
    password: str | None,
    host: str | Sequence[str] | None,
    port: int | str | Sequence[int | str] | None,
    database: str | None,
    extra: Mapping[str, Any],
) -> str:
    """The canonical DSN of ``dsn`` overridden by the components of a call (see
    :func:`_merge_dsn`)."""
    parts = _parse_dsn(dsn) if dsn else _Parts()
    _merge_dsn(parts, user, password, host, port, database, extra)
    _require_user(parts)
    return _render_dsn(parts)


# TLS and the synchronous driver ------------------------------------------------
#
# The synchronous driver (this module, the cdylib's blocking socket) has no TLS.
# A request for it used to be dropped or rejected with ``invalid connection string``
# (tokio-postgres' ``NoTls`` fails a ``require`` after the SSLRequest; a ``prefer``
# connects in clear); it is now refused, before any socket is opened, through every
# synchronous entry point (DSN, keyword arguments, SQLAlchemy URL or
# ``connect_args``). The asyncio driver does TLS: see ``pgflowrs._tls``.
#
# Every entry point reads its connection string ONCE, with ``_parse_dsn`` (the
# reading of tokio-postgres' own parser), takes the TLS parameters out and hands the
# engine ``_render_dsn``'s canonical URL: the engine can neither see a TLS
# parameter the driver did not, nor miss one the driver acted on.

# Values that ask for TLS, as libpq (``sslmode``), asyncpg (``ssl``) and the usual
# boolean spellings write them.
_TLS_VALUES = frozenset(
    {"require", "verify-ca", "verify-full", "true", "1", "yes", "on", "t", "y"}
)
_FALSE_VALUES = frozenset({"", "0", "false", "no", "off", "f", "n"})
# Parameters that only configure a TLS session: giving one means TLS was wanted.
_TLS_PARAMS = frozenset(
    {
        "sslcert",
        "sslkey",
        "sslpassword",
        "sslrootcert",
        "sslcrl",
        "sslcrldir",
        "sslcertmode",
        "sslsni",
        "sslcompression",
        "ssl_min_protocol_version",
        "ssl_max_protocol_version",
    }
)
# Every TLS parameter the drivers know (the asyncio driver implements most).
TLS_PARAM_KEYS = _TLS_PARAMS | {"sslmode", "ssl", "sslnegotiation", "requiressl"}
# What is echoed of a refused parameter: a secret's value never.
_TLS_ECHO = frozenset({"sslmode", "ssl", "sslnegotiation", "requiressl"})


def _wants_tls(key: str, value: Any) -> bool:
    """Whether the connection parameter ``key=value`` asks for TLS.

    ``sslmode`` and asyncpg's ``ssl`` ask for it with ``require``, ``verify-ca``,
    ``verify-full``, a true boolean or an ``ssl.SSLContext`` (any object that is
    not a string, bool or int); ``disable``, ``allow``, ``prefer`` and a false
    value do not (``prefer`` and ``allow`` are plain connections here: they
    never upgrade). ``sslnegotiation=direct`` and the file parameters
    (``sslrootcert``, ``sslcert``, ...) only make sense with TLS."""
    if key in ("sslmode", "ssl"):
        if value is None or value is False:
            return False
        if value is True or not isinstance(value, (str, int)):
            return True
        return str(value).strip().lower() in _TLS_VALUES
    if key == "sslnegotiation":
        return str(value).strip().lower() == "direct"
    if key == "requiressl":
        return str(value).strip().lower() not in _FALSE_VALUES
    return key in _TLS_PARAMS


_SSLMODE_NAMES = frozenset(
    {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
)
_SSL_NAMES = _SSLMODE_NAMES | _TLS_VALUES | _FALSE_VALUES - {""}


def _refuse_tls(key: str, value: Any) -> None:
    """Raise :class:`TLSNotSupportedError` when ``key=value`` asks for TLS, and
    :class:`OperationalError` when ``sslmode`` / ``ssl`` holds something that is
    not a value of theirs (a typo must not read as "no TLS")."""
    if (
        key in ("sslmode", "ssl")
        and isinstance(value, (str, int))
        and not isinstance(value, bool)
        and str(value).strip().lower()
        not in (_SSLMODE_NAMES if key == "sslmode" else _SSL_NAMES)
    ):
        raise _bad_param(key, value)
    if not _wants_tls(key, value):
        return
    if key not in _TLS_ECHO:
        shown = key
    elif isinstance(value, (str, int)):
        shown = f"{key}={value}"
    else:
        shown = f"{key}=<{type(value).__name__}>"
    raise TLSNotSupportedError(
        "TLS is supported by the asyncio driver only; the synchronous driver does "
        f"not support it yet ({shown}). Use pgflowrs.asyncapi, or sslmode=disable "
        "(or prefer, which never upgrades to TLS on the synchronous driver)"
    )


_WARNED: set[str] = set()
_IGNORED_WARNING = {
    "target_session_attrs": (
        "target_session_attrs is ignored by the asyncio and synchronous drivers of "
        "pgflowrs: the first host of the list is used even when it is a read-only "
        "standby (for read-write), and there is no failover between hosts by "
        "attribute (only pgflowrs.Batch honours it)"
    ),
    "load_balance_hosts": (
        "load_balance_hosts is ignored by the asyncio and synchronous drivers of "
        "pgflowrs: the hosts are tried in the order given (only pgflowrs.Batch "
        "honours it)"
    ),
}


def _check_ignored(params: Iterable[tuple[str, Any]]) -> None:
    """The parameters the engine accepts and ignores. ``channel_binding=require``
    and a non-empty ``hostaddr`` are refused: a guarantee that is asked for must
    never be silently dropped (with ``hostaddr`` the host NAME would be resolved by
    DNS and the credentials would go to wherever it resolves, instead of the address
    that was pinned). ``target_session_attrs`` and ``load_balance_hosts`` were
    ignored before and still are, with one :class:`UserWarning` per key and
    process."""
    for key, value in params:
        text = str(value).strip().lower()
        if key == "channel_binding" and text == "require":
            raise NotSupportedError(
                "channel_binding=require is not supported: SCRAM channel binding "
                "is not used"
            )
        if key == "hostaddr" and text:
            raise NotSupportedError(
                "hostaddr is not supported by the asyncio/sync drivers of pgflowrs: "
                "the host NAME would be resolved by DNS and credentials would go to "
                "whatever it resolves to instead of the pinned address; use the "
                "address as the host, or use pgflowrs.Batch"
            )
        if key in _IGNORED_WARNING and key not in _WARNED:
            _WARNED.add(key)
            warnings.warn(_IGNORED_WARNING[key], UserWarning, stacklevel=2)


def _require_user(parts: _Parts) -> None:
    """A password with no user (a keyword string, after the call's own ``user=``
    was applied) is ``user missing``, as the engine says."""
    if parts.password is not None and parts.user is None:
        raise OperationalError("connect: user missing")


def _prepare_request(
    dsn: str,
    user: str | None,
    password: str | None,
    host: str | Sequence[str] | None,
    port: int | str | Sequence[int | str] | None,
    database: str | None,
    kwargs: Mapping[str, Any],
    *,
    honoured: bool = False,
) -> tuple[_Parts, list[tuple[str, Any]]]:
    """A ``connect(dsn, **kwargs)`` call as the components for the engine (no TLS
    parameter among them) and the TLS parameters, the DSN's then the keyword
    arguments', as ``(key, value)`` pairs. A keyword argument that is ``None`` is
    not given (it must not override the DSN). Any parameter starting with ``ssl``
    that is not one of ours is refused: the engine would reject or ignore it."""
    parts = _parse_dsn(dsn) if dsn else _Parts()
    tls: list[tuple[str, Any]] = []
    plain: list[tuple[str, str]] = []
    for key, value in parts.params:
        if key in TLS_PARAM_KEYS:
            tls.append((key, value))
        elif key.lower().startswith("ssl"):
            raise _bad_dsn(f"unknown TLS parameter {key!r}")
        else:
            plain.append((key, value))
    parts.params = plain
    extra: dict[str, Any] = {}
    for key, value in kwargs.items():
        if value is None:
            continue
        if key in TLS_PARAM_KEYS:
            tls.extend(
                (key, each)
                for each in (value if isinstance(value, tuple) else (value,))
            )
        elif key.lower().startswith("ssl"):
            raise _bad_dsn(f"unknown TLS parameter {key!r}")
        else:
            extra[key] = value
    _merge_dsn(parts, user, password, host, port, database, extra)
    _require_user(parts)
    if honoured and any(key == _REQUIRE_AUTH for key, _ in parts.params):
        raise NotSupportedError(
            "require_auth is not supported by pgflowrs.Batch (it connects through "
            "tokio-postgres, which does not check the method); use pgflowrs.dbapi or "
            "pgflowrs.asyncapi"
        )
    if not honoured:  # ``Batch`` goes through tokio-postgres, which honours them
        # an empty hostaddr is no address: ignored (the engine would reject it)
        parts.params = [
            (k, v) for k, v in parts.params if not (k == "hostaddr" and not v.strip())
        ]
        _check_ignored(parts.params)
    return parts, tls


def _resolve_dsn(
    dsn: str,
    user: str | None,
    password: str | None,
    host: str | Sequence[str] | None,
    port: int | str | Sequence[int | str] | None,
    database: str | None,
    kwargs: Mapping[str, Any],
    *,
    honoured: bool = False,
) -> str:
    """The canonical connection string of a synchronous ``connect(dsn, **kwargs)``
    call, or a :class:`TLSNotSupportedError` when it asks for TLS."""
    if not (
        dsn
        or kwargs
        or user is not None
        or password is not None
        or host is not None
        or port is not None
        or database is not None
    ):
        return ""
    parts, tls = _prepare_request(
        dsn, user, password, host, port, database, kwargs, honoured=honoured
    )
    for key, value in tls:
        _refuse_tls(key, value)
    return _render_dsn(parts)


def _checked_dsn(dsn: str) -> str:
    """:func:`_resolve_dsn` of a bare DSN (``pgflowrs.Batch``)."""
    return _resolve_dsn(dsn, None, None, None, None, None, {}, honoured=True)


def _rejected_parameter(dsn: str) -> str | None:
    """The first parameter of ``dsn`` the engine's parser does not accept, found
    by offering the parameters to it one at a time (no connection is made), or
    ``None``."""
    lib = _lib()
    try:
        params = _parse_dsn(dsn).params
    except OperationalError:
        return None
    for key, value in params:
        if key == _REQUIRE_AUTH:  # not the engine's parser's: ``_engine_args`` takes it out
            continue
        probe = f"postgresql://u@h/d?{quote(key, safe='')}={quote(value, safe='')}"
        handle = lib.ffi_conn_open(
            probe.encode("utf-8"), None, ctypes.byref(ctypes.c_char_p())
        )
        if not handle:
            return key
        lib.ffi_conn_free(handle)
    return None


def _connect_failure(message: str, dsn: str) -> str:
    """The engine's connect error ``message``; for ``invalid connection string``
    it names the parameter that is not accepted (an asyncpg-only key such as
    ``statement_cache_size``, a misspelling, a bad value)."""
    if "invalid connection string" not in message:
        return message
    key = _rejected_parameter(dsn)
    if key is None:
        return message
    return (
        f"connect: invalid connection string: unsupported or invalid parameter {key!r}"
    )


# Cursor ----------------------------------------------------------------------


class Cursor:
    """A DBAPI cursor over one connection.

    The engine returns every row of a statement at once (no server-side
    cursors), so ``fetchone``/``fetchmany``/``fetchall`` page through the
    buffered result; ``rowcount`` is the statement's affected-row count for
    DML and the returned-row count for a query.
    """

    def __init__(
        self, connection: Connection, name: str | None = None, *, withhold: bool = False
    ) -> None:
        self._connection = connection
        self._rows: list[Sequence[Any]] = []
        self._description: list[tuple[Any, ...]] | None = None
        self._rowcount = -1
        self._pos = 0
        self._closed = False
        self._soft_closed = False
        self.arraysize = 1
        self.lastrowid: int | None = None
        self._message: str | None = None
        self.name = name
        self.withhold = withhold
        self.itersize = _ITERSIZE
        self._declared = False

    # -- PEP 249 cursor attributes --------------------------------------------

    @property
    def description(self) -> list[tuple[Any, ...]] | None:
        """A sequence of 7-item sequences describing the result columns, or
        None when the statement returns no rows.

        The engine reports each column's name and type OID; the 7-item tuple
        follows the DB-API convention (name, type_code, display_size,
        internal_size, precision, scale, null_ok). The type_code is the OID
        as an int; the other fields are None (the engine does not fetch
        catalog metadata for them).
        """
        return self._description

    @property
    def rowcount(self) -> int:
        """The number of rows the statement affected (DML) or returned
        (query); -1 when unknown."""
        return self._rowcount

    # -- PEP 249 cursor methods -------------------------------------------------

    def close(self) -> None:
        """Close the cursor. The connection stays open. A server-side cursor
        is closed on the server too."""
        if self._closed:
            return
        self._closed = True
        self._rows = []
        if self._declared and not self._connection._closed:
            self._declared = False
            if self._connection._in_transaction or self._held():
                self._connection._execute_simple(
                    f"CLOSE {_quote_ident(self.name or '')}"
                )

    def _held(self) -> bool:
        """Whether the server-side cursor outlives transactions, so it is closed
        explicitly even outside one."""
        return self.withhold or self._connection._autocommit

    async def _async_soft_close(self) -> None:
        """SQLAlchemy's async result wrapper awaits this before it fetches
        the rows. The rows are already materialized in ``self._rows`` (the
        engine returned the whole result set), so the close keeps them
        pending — only the cursor's "open" flag is set; ``fetchall`` still
        returns the rows until the cursor is really closed."""
        self._soft_closed = True

    def execute(
        self,
        operation: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Cursor:
        """Prepare and execute a database operation (query or command).

        ``operation`` uses pyformat placeholders (``%s`` or ``%(name)s``);
        ``parameters`` is a sequence for ``%s`` or a mapping for ``%(name)s``.
        """
        if self._closed:
            raise InterfaceError("cursor is closed")
        self._soft_closed = False
        if self.name is not None:
            return self._declare(operation, parameters)
        self._load(self._connection._execute(operation, parameters))
        return self

    def _load(self, envelope: dict[str, Any]) -> None:
        """Take a statement's result: its rows, row count and column
        description."""
        columns = envelope.get("columns") or []
        rows = envelope.get("rows") or []
        self._rowcount = int(envelope.get("rows_affected", len(rows)))
        oids = [int(c.get("oid", 0)) for c in columns] if columns else []
        self._rows = list(
            map(tuple, _decode_rows(rows, oids, self._connection.native_inet_types))
        )
        self._pos = 0
        self._description = (
            [
                (
                    str(c.get("name", "")),
                    int(c.get("oid", 0)),
                    None,
                    None,
                    None,
                    None,
                    None,
                )
                for c in columns
            ]
            if columns
            else None
        )

    def _declare(
        self, operation: str, parameters: Sequence[Any] | Mapping[str, Any] | None
    ) -> Cursor:
        if self._declared:
            raise ProgrammingError(
                "can't call .execute() on named cursors more than once"
            )
        name = _quote_ident(self.name or "")
        self._connection._execute(
            _declare_statement(name, operation, self._held()), parameters
        )
        self._declared = True
        self._load(self._connection._execute_simple(f"FETCH FORWARD 0 FROM {name}"))
        self._rowcount = -1
        return self

    def _fetch_server_side(self, count: str) -> list[Sequence[Any]]:
        if not self._declared:
            raise ProgrammingError("named cursor isn't valid anymore")
        previous = self._description
        self._load(
            self._connection._execute_simple(
                f"FETCH FORWARD {count} FROM {_quote_ident(self.name or '')}"
            )
        )
        self._description = previous
        rows, self._rows = self._rows, []
        return rows

    def executemany(
        self,
        operation: str,
        seq_of_parameters: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> Cursor:
        """Execute the operation against all parameters in the sequence.

        The rows are bound as ONE multi-row statement (the VALUES clause
        repeated per row, placeholders renumbered by occurrence) when the
        statement is an INSERT with a VALUES clause and every row has the
        same shape; otherwise one statement per row. A failing row raises
        and the earlier rows stay applied (the caller decides whether to
        roll back)."""
        if self._closed:
            raise InterfaceError("cursor is closed")
        if self.name is not None:
            raise ProgrammingError("can't call .executemany() on named cursors")
        rows = list(seq_of_parameters)
        if not rows:
            self._rowcount = 0
            return self
        if _is_batchable_insert(operation) and _uniform_shape(rows):
            envelope = self._connection._execute_multi(operation, rows)
            self._rowcount = int(envelope.get("rows_affected", 0))
            self._rows = []
            self._pos = 0
            self._description = None
            return self
        total = 0
        for parameters in rows:
            self.execute(operation, parameters)
            total += max(self._rowcount, 0)
        self._rowcount = total
        return self

    def fetchone(self) -> Sequence[Any] | None:
        """Fetch the next row, or None when the result is exhausted."""
        if self._closed:
            raise InterfaceError("cursor is closed")
        if self.name is not None:
            rows = self._fetch_server_side("1")
            return rows[0] if rows else None
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[Sequence[Any]]:
        """Fetch the next ``size`` rows (default ``self.arraysize``)."""
        if self._closed:
            raise InterfaceError("cursor is closed")
        if size is None:
            size = self.arraysize
        if self.name is not None:
            return self._fetch_server_side(str(max(int(size), 0)))
        end = min(self._pos + size, len(self._rows))
        rows = self._rows[self._pos : end]
        self._pos = end
        return rows

    def fetchall(self) -> list[Sequence[Any]]:
        """Fetch all remaining rows."""
        if self._closed:
            raise InterfaceError("cursor is closed")
        if self.name is not None:
            return self._fetch_server_side("ALL")
        rows = self._rows[self._pos :]
        self._pos = len(self._rows)
        return rows

    def __iter__(self) -> Cursor:
        return self

    def __next__(self) -> Sequence[Any]:
        if self.name is not None and self._pos >= len(self._rows):
            self._rows = self._fetch_server_side(str(self.itersize))
            self._pos = 0
        if self._pos >= len(self._rows):
            raise StopIteration
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def setinputsizes(self, sizes: Sequence[Any]) -> None:
        """No-op: the engine binds every parameter by value."""

    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """No-op: the engine has no output buffers."""


# Rows a server-side cursor fetches per round trip while it is iterated.
_ITERSIZE = 2000


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _declare_statement(quoted_name: str, operation: str, hold: bool) -> str:
    return (
        f"DECLARE {quoted_name} NO SCROLL CURSOR {'WITH' if hold else 'WITHOUT'} HOLD "
        f"FOR {operation}"
    )


# PostgreSQL type OIDs the engine's JSON cannot carry natively, mapped here to
# the Python type asyncpg (and psycopg2) return, so this driver is a drop-in
# replacement for either. The engine emits JSON; this module decodes it.
_OID_BOOL = 16
_OID_BYTEA = 17
_OID_INT8 = 20
_OID_INT2 = 21
_OID_INT4 = 23
_OID_TEXT = 25
_OID_OID = 26
_OID_JSON = 114
_OID_FLOAT4 = 700
_OID_FLOAT8 = 701
_OID_NUMERIC = 1700
_OID_UUID = 2950
_OID_DATE = 1082
_OID_TIME = 1083
_OID_TIMESTAMP = 1114
_OID_TIMESTAMPTZ = 1184
_OID_INTERVAL = 1186
_OID_JSONB = 3802
_OID_INET = 869
_OID_CIDR = 650
_OID_TIMETZ = 1266

# Array OIDs (the element type's OID + a fixed offset per kind). The engine
# reports the array's own OID; the element type comes from the member, which
# the DBAPI recovers by subtracting the array base for the common kinds.
_OID_INT2_ARRAY = 1005
_OID_INT4_ARRAY = 1007
_OID_INT8_ARRAY = 1016
_OID_TEXT_ARRAY = 1009
_OID_NUMERIC_ARRAY = 1231
_OID_DATE_ARRAY = 1182
_OID_TIME_ARRAY = 1183
_OID_TIMESTAMP_ARRAY = 1115
_OID_TIMESTAMPTZ_ARRAY = 1185
_OID_INTERVAL_ARRAY = 1187
_OID_UUID_ARRAY = 2951
_OID_BYTEA_ARRAY = 1001
_OID_BOOL_ARRAY = 1000
_OID_FLOAT4_ARRAY = 1021
_OID_FLOAT8_ARRAY = 1022
_OID_JSON_ARRAY = 199
_OID_JSONB_ARRAY = 3807
_OID_INET_ARRAY = 1041
_OID_CIDR_ARRAY = 651
_OID_TIMETZ_ARRAY = 1270


# One field of interval_out text: "<n> year[s]", "<n> mon[s]", "<n> day[s]" or the
# time "[+-]HH:MM:SS[.ffffff]", each with an optional sign.
_INTERVAL_FIELD = re.compile(
    r"\s*(?:(?P<n>[+-]?\d+)\s+(?P<unit>year|mon|day)s?"
    r"|(?P<tsign>[+-])?(?P<h>\d+):(?P<m>\d{2}):(?P<s>\d{2})(?:\.(?P<f>\d{1,6}))?)\s*"
)
_INTERVAL_UNIT_DAYS = {"year": 365, "mon": 30, "day": 1}


def _parse_interval(text: str) -> datetime.timedelta:
    """Parse PostgreSQL's interval text form into a ``datetime.timedelta``.

    The engine decodes the binary interval to ``interval_out`` text
    (``"1 year 1 mon 1 day 02:03:04"``, ``"-1 years -2 mons +3 days 04:05:06.7"``).
    Each field carries its own sign, as ``interval_out`` prints it (a positive field
    after a negative one gets an explicit ``+``); a field without a sign has the
    sign of the field before it. A year counts 365 days and a month 30, as asyncpg
    (and psycopg) fold them. ``infinity`` and ``-infinity`` do not fit a timedelta
    and raise ``OverflowError``; other text that is not an interval raises
    ``ValueError``.
    """
    if text.strip() in ("infinity", "-infinity"):
        raise OverflowError(f"interval {text.strip()} does not fit a timedelta")
    days = 0
    micros = 0
    sign = 1
    pos = 0
    while pos < len(text):
        m = _INTERVAL_FIELD.match(text, pos)
        if m is None:
            raise ValueError(f"cannot parse interval {text!r}")
        pos = m.end()
        if m["unit"] is not None:
            number = m["n"]
            if number[0] in "+-":
                sign = -1 if number[0] == "-" else 1
                number = number[1:]
            days += sign * int(number) * _INTERVAL_UNIT_DAYS[m["unit"]]
        else:
            if m["tsign"] is not None:
                sign = -1 if m["tsign"] == "-" else 1
            micros += sign * (
                ((int(m["h"]) * 60 + int(m["m"])) * 60 + int(m["s"])) * 1_000_000
                + int((m["f"] or "").ljust(6, "0"))
            )
    if not text.strip():
        raise ValueError(f"cannot parse interval {text!r}")
    return datetime.timedelta(days=days, microseconds=micros)


if sys.version_info >= (3, 11):
    # 3.11+'s fromisoformat accepts the trailing "Z" natively.
    _timestamptz = datetime.datetime.fromisoformat
else:

    def _timestamptz(value: str) -> datetime.datetime:
        # Python 3.10's fromisoformat rejects a trailing "Z".
        return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))


_TIMETZ = re.compile(
    r"(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?([+-])(\d{2})(?::(\d{2}))?(?::(\d{2}))?$"
)


def _parse_timetz(text: str) -> datetime.time:
    """Parse ``timetz_out`` text (``12:00:00+05:30``, ``04:05:06.789-08``) into a
    ``datetime.time`` carrying the zone as a fixed ``timezone``, as asyncpg does."""
    m = _TIMETZ.match(text)
    if m is None:
        raise ValueError(f"cannot parse timetz {text!r}")
    hour, minute, second, fraction, sign, zone_h, zone_m, zone_s = m.groups()
    offset = datetime.timedelta(
        hours=int(zone_h), minutes=int(zone_m or 0), seconds=int(zone_s or 0)
    )
    return datetime.time(
        int(hour),
        int(minute),
        int(second),
        int((fraction or "").ljust(6, "0")),
        tzinfo=datetime.timezone(-offset if sign == "-" else offset),
    )


def _parse_inet(text: str) -> Any:
    """``inet_out`` text to what asyncpg returns: an address for a host
    (``inet_out`` omits the full-length mask), an interface when a shorter mask
    is stored."""
    if "/" in text:
        return ipaddress.ip_interface(text)
    return ipaddress.ip_address(text)


# OID -> converter from the engine's string form to the Python type asyncpg
# returns: NUMERIC's text to ``Decimal``, UUID's text to ``uuid.UUID``, the
# temporal ISO text to ``date``/``time``/``datetime``, INTERVAL's server text
# to ``timedelta``, BYTEA's hex to ``bytes``, inet/cidr to ``ipaddress``
# objects, timetz to a ``time`` with a fixed-offset zone, and ranges to
# ``Range`` (multiranges to a list of them) of the element type. JSON/JSONB stay
# parsed objects (asyncpg returns text, but a parsed object is what every ORM
# consumer expects and what psycopg2 returns). Every other type (money, bit,
# macaddr, tsvector, hstore, citext, jsonpath, reg*, enums, ...) arrives as the
# server's text and stays a ``str``, as in asyncpg.
_SCALAR_DECODERS: dict[int, Callable[[str], Any]] = {
    _OID_INET: _parse_inet,
    _OID_CIDR: ipaddress.ip_network,
    _OID_TIMETZ: _parse_timetz,
    _OID_NUMERIC: decimal.Decimal,
    _OID_UUID: uuid_module.UUID,
    _OID_BYTEA: bytes.fromhex,
    _OID_INTERVAL: _parse_interval,
    _OID_DATE: datetime.date.fromisoformat,
    _OID_TIME: datetime.time.fromisoformat,
    _OID_TIMESTAMP: datetime.datetime.fromisoformat,
    _OID_TIMESTAMPTZ: _timestamptz,
    **RANGE_DECODERS,
}


# The same without inet/cidr, for a connection that keeps the server's text.
_TEXT_INET_DECODERS = {
    oid: decoder
    for oid, decoder in _SCALAR_DECODERS.items()
    if oid not in (_OID_INET, _OID_CIDR)
}

# A float array element that is NaN or infinite arrives as its name (JSON has no
# number for it); a float column's own values are numbers (a non-finite one is a
# literal the JSON parser reads), so only the array elements are converted.
_FLOAT_ELEMENT_DECODERS = {_OID_FLOAT4: float, _OID_FLOAT8: float}


# Array OID -> element OID, for the element types a consumer decodes.
_ARRAY_ELEMENT_OID = {
    _OID_BOOL_ARRAY: _OID_BOOL,
    _OID_BYTEA_ARRAY: _OID_BYTEA,
    _OID_INT2_ARRAY: _OID_INT2,
    _OID_INT4_ARRAY: _OID_INT4,
    _OID_INT8_ARRAY: _OID_INT8,
    _OID_TEXT_ARRAY: _OID_TEXT,
    _OID_FLOAT4_ARRAY: _OID_FLOAT4,
    _OID_FLOAT8_ARRAY: _OID_FLOAT8,
    _OID_NUMERIC_ARRAY: _OID_NUMERIC,
    _OID_UUID_ARRAY: _OID_UUID,
    _OID_DATE_ARRAY: _OID_DATE,
    _OID_TIME_ARRAY: _OID_TIME,
    _OID_TIMESTAMP_ARRAY: _OID_TIMESTAMP,
    _OID_TIMESTAMPTZ_ARRAY: _OID_TIMESTAMPTZ,
    _OID_INTERVAL_ARRAY: _OID_INTERVAL,
    _OID_JSON_ARRAY: _OID_JSON,
    _OID_JSONB_ARRAY: _OID_JSONB,
    _OID_INET_ARRAY: _OID_INET,
    _OID_CIDR_ARRAY: _OID_CIDR,
    _OID_TIMETZ_ARRAY: _OID_TIMETZ,
    **RANGE_ARRAY_ELEMENT_OID,
}


def _uuid_column(values: list[Any]) -> list[Any]:
    """Convert a column of UUID hex strings (hyphenated or not) and nulls.

    ``uuid.UUID(text)`` costs ~440 ns of interpreted code per value; building
    each instance from its integer with C-level ``map`` calls costs ~140 ns."""
    try:
        ints = list(map(int, values, repeat(16)))
    except TypeError:
        present = [v for v in values if v is not None]
        if len(present) == len(values):
            raise
        converted = iter(_uuid_column(present))
        return [None if v is None else next(converted) for v in values]
    uuids = list(map(_uuid_new, repeat(uuid_module.UUID, len(ints))))
    deque(map(_set_uuid_int, uuids, ints), maxlen=0)
    deque(map(_set_uuid_safe, uuids, repeat(_SAFE_UNKNOWN)), maxlen=0)
    return uuids


def _uuid_column_works() -> bool:
    """Whether `_uuid_column` builds what ``uuid.UUID(text)`` builds on this
    interpreter (the slots ``UUID`` declares)."""
    sample = "6ba7b8109dad11d180b400c04fd430c8"
    try:
        built = _uuid_column([sample])[0]
        expected = uuid_module.UUID(sample)
        return (
            built == expected
            and built.__class__ is uuid_module.UUID
            and built.int == expected.int
            and built.is_safe == expected.is_safe
            and str(built) == str(expected)
            and hash(built) == hash(expected)
        )
    except Exception:
        return False


_uuid_new = uuid_module.UUID.__new__
_set_attr = object.__setattr__
# the slot descriptors' setters skip the attribute-name argument of `object.__setattr__`
_set_uuid_int = getattr(getattr(uuid_module.UUID, "int", None), "__set__", None) or (
    lambda uuid, value: _set_attr(uuid, "int", value)
)
_set_uuid_safe = getattr(
    getattr(uuid_module.UUID, "is_safe", None), "__set__", None
) or (lambda uuid, value: _set_attr(uuid, "is_safe", value))
_SAFE_UNKNOWN = uuid_module.SafeUUID.unknown

# OID -> converter of a whole column of the engine's string values, where one
# is cheaper than mapping `_SCALAR_DECODERS` over the column.
_COLUMN_DECODERS: dict[int, Callable[[list[Any]], list[Any]]] = (
    {_OID_UUID: _uuid_column} if _uuid_column_works() else {}
)


@lru_cache(maxsize=4096)
def _plan_for_oids(
    oids: tuple[int, ...], native_inet_types: bool = True
) -> tuple[
    tuple[
        int,
        Callable[[str], Any] | None,
        Callable[[str], Any] | None,
        Callable[[list[Any]], list[Any]] | None,
    ],
    ...,
]:
    """The columns a result needs converted, as ``(index, scalar, element,
    column)``, for a result whose columns have these OIDs (cached: a statement
    returns the same columns every time).

    ``scalar`` converts a string value of the column's own type, ``element``
    a string element of an array column, ``column`` (when there is one) a
    whole column of such strings and nulls. Columns whose JSON form already
    is the Python form (numbers, text, bools, JSON/JSONB, arrays of those) get
    no entry, so a result made only of such columns is not touched at all.
    """
    plan = []
    decoders = _SCALAR_DECODERS if native_inet_types else _TEXT_INET_DECODERS
    for i, oid in enumerate(oids):
        scalar = decoders.get(oid)
        element_oid = _ARRAY_ELEMENT_OID.get(oid, 0)
        element = decoders.get(element_oid) or _FLOAT_ELEMENT_DECODERS.get(element_oid)
        if scalar is not None or element is not None:
            plan.append((i, scalar, element, _COLUMN_DECODERS.get(oid)))
    return tuple(plan)


def _decoder_plan(oids: Sequence[int]) -> list[Any]:
    return list(_plan_for_oids(tuple(oids)))


# Up to this many rows a column is converted cell by cell: the whole-column
# pass costs more than it saves for a handful of values (an ORM lookup returns one).
_SMALL_RESULT = 8


def _convert_elements(values: list[Any], element: Callable[[str], Any]) -> list[Any]:
    """An array's elements converted, through as many nested lists as it has
    dimensions."""
    return [
        element(item)
        if item.__class__ is str
        else _convert_elements(item, element)
        if item.__class__ is list
        else item
        for item in values
    ]


def _apply_plan(rows: list[list[Any]], plan: Sequence[Any]) -> list[list[Any]]:
    """Map the engine's JSON rows to Python values, asyncpg's type surface,
    in place, by a decoder plan (see ``_plan_for_oids``). Nulls pass through;
    JSON/JSONB stay parsed objects."""
    if not plan:
        return rows
    column_pass = len(rows) > _SMALL_RESULT
    for i, scalar, element, column in plan:
        if scalar is not None and column_pass:
            # A scalar column holds strings and nulls: convert the whole column
            # in one C-level pass; a null (or any non-string) makes the pass
            # raise, and the cell-by-cell path below handles that column.
            try:
                values = [row[i] for row in rows]
                converted = (
                    column(values) if column is not None else list(map(scalar, values))
                )
            except (TypeError, ValueError, AttributeError):
                pass
            else:
                for row, value in zip(rows, converted):
                    row[i] = value
                continue
        for row in rows:
            value = row[i]
            if value is None:
                continue
            if value.__class__ is list:
                if element is not None:
                    row[i] = _convert_elements(value, element)
            elif scalar is not None and value.__class__ is str:
                row[i] = scalar(value)
    return rows


def _decode_rows(
    rows: list[list[Any]], oids: Sequence[int], native_inet_types: bool = True
) -> list[list[Any]]:
    """Map the engine's JSON rows to Python values for columns with these OIDs."""
    return _apply_plan(rows, _plan_for_oids(tuple(oids), native_inet_types))


def _is_batchable_insert(operation: str) -> bool:
    """True for an INSERT that ends with its VALUES row and has a placeholder in
    it (the shape the ORM's flush uses for a multi-row bind). The engine repeats
    the row after ``VALUES``; a tail after it (``ON CONFLICT ... SET x = %s``,
    ``RETURNING``) would be repeated with it, and with no placeholder there is
    nothing to repeat per row. Those statements run once per row."""
    if not operation.lstrip().upper().startswith("INSERT"):
        return False
    translated, order = _translate_paramstyle(operation)
    at = translated.upper().rfind("VALUES")
    if at < 0 or not order:
        return False
    return _is_one_group(translated[at + 6 :].strip().rstrip(";").rstrip())


def _is_one_group(text: str) -> bool:
    """Whether ``text`` is exactly one parenthesised group (quotes respected)."""
    if not text.startswith("(") or not text.endswith(")"):
        return False
    depth = 0
    quote = ""
    for position, ch in enumerate(text):
        if quote:
            if ch == quote:
                quote = ""
        elif ch in "'\"":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return position == len(text) - 1
    return False


def _uniform_shape(
    rows: Sequence[Sequence[Any] | Mapping[str, Any]],
) -> bool:
    """True when every row is a mapping or every row is a sequence (the
    mixed form cannot be flattened into one positional payload)."""
    kinds = set(map(type, rows))
    if kinds == {dict} or kinds <= {list, tuple}:
        return True
    first = rows[0]
    if isinstance(first, Mapping):
        return all(isinstance(r, Mapping) for r in rows)
    return all(not isinstance(r, Mapping) for r in rows)
