"""The write path: explicit statements, no unit of work.

Every write is one prepared DML statement built from SQLAlchemy Core on first use
of its shape (the model and the column names it sets) and cached:

* ``insert``:   ``INSERT INTO t (cols given) VALUES (...) RETURNING *``; columns the
  caller omits take their server default.
* ``insert_many``: the same ``INSERT`` without ``RETURNING``, sent as ONE multi-row
  statement through the driver's ``executemany`` path (rows of different shapes are
  grouped by shape and run in one transaction).
* ``update``:   ``UPDATE t SET ... WHERE pk = ... RETURNING *`` (no row: ``None``).
* ``update_where`` / ``delete``: ``UPDATE`` / ``DELETE`` with the row count.

Parameters are named after the column (``INSERT``) or ``s__<column>`` (``SET``) and
``w__<column>`` (``WHERE``), so the values the caller passes are bound as they are:
no per-call statement construction. Python-side column defaults are not applied (see
:mod:`pgflowrs.orm.schema`).
"""

from __future__ import annotations

import datetime
import decimal
import json as _json
from collections.abc import Callable, Mapping, Sequence
from operator import itemgetter as _itemgetter
from typing import Any

from sqlalchemy import (
    ARRAY,
    JSON,
    Boolean,
    Date,
    DateTime,
    Enum,
    Float,
    Integer,
    LargeBinary,
    Numeric,
    String,
    Time,
    Uuid,
    bindparam,
    delete,
    insert,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql import visitors
from sqlalchemy.sql.elements import BindParameter

from .._orjson import orjson as _orjson
from ..dbapi import _json_default
from ..fast import FastDB
from ..prepared import PreparedQuery
from .reader import WhereShape, _condition
from .records import named
from .schema import ModelInfo


__all__ = [
    "ShapeMismatch",
    "WriteQuery",
    "build_delete",
    "build_insert",
    "build_insert_many",
    "build_update",
    "build_update_where",
]

_MISSING = object()
_JSON_TYPES = (JSON, JSONB)
_PLAIN_ITEMS = (String, Uuid, Boolean, Integer)


class ShapeMismatch(Exception):
    """The rows of an ``insert_many`` do not all set the same columns (found while
    encoding them: the rows' keys are not compared beforehand)."""


class _NonFinite(Exception):
    """A NaN / Infinity parameter: JSON has no such number (orjson would write
    null), so the driver's encoder, which sends it as text, takes the call."""


def _non_finite(value: Any) -> Any:
    raise _NonFinite


def _integer(value: Any) -> Any:
    """An integer parameter that is not a plain int8: a JSON number beyond int64
    reaches the engine as a float and would be rounded into range, so such an int
    travels as its digits and the server refuses it; a float is a NaN / Infinity (or
    the driver's business), anything else (a bool, a Decimal) is left alone."""
    if value.__class__ is int:
        return str(value)
    if value.__class__ is float:
        return _non_finite(value)
    return value


def _checked_array(value: Any) -> Any:
    """An array parameter whose items may be floats: NaN / Infinity and nested
    arrays go to the driver's encoder."""
    if value is None:
        return value
    if value.__class__ is not list:
        raise _NonFinite
    for item in value:
        if item.__class__ is float:
            if item - item != 0:
                raise _NonFinite
        elif item.__class__ is list or item.__class__ is tuple:
            raise _NonFinite
    return value


def _enum_lookup(column_type: Any, process: Any) -> dict[Any, Any] | None:
    """The member -> database value table of an ``Enum`` column when its bind
    processor does nothing else than that lookup (checked on every entry)."""
    lookup = getattr(column_type, "_valid_lookup", None)
    if process is None or not isinstance(lookup, dict):
        return None
    try:
        if all(process(key) == value for key, value in lookup.items()):
            return dict(lookup)
    except Exception:  # noqa: BLE001
        return None
    return None


def _json_text(value: Any) -> str:
    """A JSON document as the text a ``JSON`` bind processor makes of it (the
    standard ``json.dumps``), written by orjson; a document with a null or a
    non-finite float anywhere in it (orjson writes null for NaN) takes the
    standard library."""
    try:
        text = _orjson.dumps(value).decode()
    except (TypeError, ValueError):  # non-string keys, integers over 64 bits...
        return _json.dumps(value)
    if "null" in text:
        return _json.dumps(value)
    return text


def _json_text_is_dumps(column_type: Any, process: Any, dialect: Any) -> bool:
    """Whether the bind processor of this JSON column does no more than
    ``json.dumps`` of a document (its type is JSON or JSONB itself, the dialect
    has no serializer of its own)."""
    if (
        type(column_type) not in _JSON_TYPES
        or getattr(dialect, "_json_serializer", None) is not None
    ):
        return False
    try:
        sample = {"a": [1, "é", None, 1.5]}
        return bool(process(sample) == _json.dumps(sample))
    except Exception:  # noqa: BLE001
        return False


def _array_kind(column_type: Any, dialect: Any) -> str:
    """``"plain"``: an array of items that need no bind processing and are no
    floats; ``"float"``: one that may hold floats; ``""``: anything else."""
    item = column_type.item_type
    if item.dialect_impl(dialect).bind_processor(dialect) is not None:
        return ""
    if isinstance(item, (Float, Numeric)):
        return "float"
    return "plain" if isinstance(item, _PLAIN_ITEMS) else ""


def _expression(
    name: str,
    column_type: Any,
    dialect: Any,
    scope: dict[str, Any],
    i: int,
    row: str = "p",
) -> str | None:
    """The generated-code expression of one parameter: its bind processor applied
    and the values the JSON encoder would pass to its ``default`` hook turned into
    JSON scalars; None for a type the generator does not know. ``row`` names the
    variable that holds the parameters."""
    access = f"{row}[{name!r}]"
    try:
        process = column_type._cached_bind_processor(dialect)
    except Exception:  # noqa: BLE001
        return None
    if process is not None:
        scope[f"_p{i}"] = process
    base = f"_p{i}({access})" if process is not None else access
    if isinstance(column_type, Enum):
        lookup = _enum_lookup(column_type, process)
        if lookup is None:
            return base
        scope[f"_l{i}"] = lookup
        return (
            f"(_r if (_r := _l{i}.get((_v := {access}), _MISSING)) is not _MISSING "
            f"else _p{i}(_v))"
        )
    if isinstance(column_type, Boolean):
        if process is None:
            return access
        return f"(_v if (_v := {access}) is True or _v is False else _p{i}(_v))"
    if isinstance(column_type, (DateTime, Date, Time)):
        # orjson writes datetimes itself; only an offset with seconds (a historic
        # zone) prints differently from isoformat(), so aware ones other than UTC
        # are formatted here
        return (
            f"(_v if (_v := {base}).__class__ is not _datetime or _v.tzinfo is None "
            f"or _v.tzinfo is _utc else _v.isoformat())"
        )
    if isinstance(column_type, (Float, Numeric)):
        return (
            f"(str(_v) if (_v := {base}).__class__ is _Decimal else "
            f"_v if _v.__class__ is not float or _v - _v == 0 else _non_finite(_v))"
        )
    if isinstance(column_type, Integer):
        return (
            f"(_v if (_v := {base}) is None or (_v.__class__ is int "
            f"and -_I64 <= _v < _I64) else _integer(_v))"
        )
    if isinstance(column_type, ARRAY):
        kind = _array_kind(column_type, dialect)
        if kind == "plain" and process is not None:
            return (
                f"(_v if (_v := {access}).__class__ is _list or _v is None "
                f"else _p{i}(_v))"
            )
        if kind == "float" and process is not None:
            return (
                f"_checked(_v if (_v := {access}).__class__ is _list or _v is None "
                f"else _p{i}(_v))"
            )
        return None
    if isinstance(column_type, JSON):
        if process is not None and _json_text_is_dumps(column_type, process, dialect):
            return (
                f"(_json_text(_v) if (_v := {access}).__class__ is _dict "
                f"or _v.__class__ is _list else _p{i}(_v))"
            )
        return base
    if isinstance(column_type, (String, Uuid, LargeBinary)):
        return base
    return None


def _fast_values(
    names: Sequence[str], types: Mapping[str, Any], dialect: Any
) -> (
    tuple[
        Callable[[Mapping[str, Any]], list[Any]],
        Callable[[Sequence[Mapping[str, Any]]], list[list[Any]]],
    ]
    | None
):
    """``values(params) -> list`` in placeholder order, each value a JSON scalar or
    a list of them, and ``columns(rows) -> list`` of one such list per placeholder,
    as generated code; None when a parameter's type is not known to the generator."""
    scope: dict[str, Any] = {
        "_MISSING": _MISSING,
        "_datetime": datetime.datetime,
        "_utc": datetime.timezone.utc,
        "_Decimal": decimal.Decimal,
        "_non_finite": _non_finite,
        "_checked": _checked_array,
        "_I64": 1 << 63,
        "_integer": _integer,
        "_list": list,
        "_dict": dict,
        "_json_text": _json_text,
        "_map": map,
    }
    parts = []
    columns = []
    for i, name in enumerate(names):
        column_type = types.get(name)
        if column_type is None:
            return None
        expression = _expression(name, column_type, dialect, scope, i)
        if expression is None:
            return None
        parts.append(expression)
        if expression == f"p[{name!r}]":  # nothing to convert: a C-level column pick
            scope[f"_g{i}"] = _itemgetter(name)
            columns.append(f"list(_map(_g{i}, rows))")
        else:
            per_row = _expression(name, column_type, dialect, scope, i, "r")
            columns.append(f"[{per_row} for r in rows]")
    source = (
        f"def _values(p):\n    return [{', '.join(parts)}]\n"
        f"def _columns(rows):\n    return [{', '.join(columns)}]\n"
    )
    exec(source, scope)  # noqa: S102 - built from bind names via repr() and fixed templates
    return scope["_values"], scope["_columns"]


class WriteQuery(PreparedQuery):
    """A prepared DML statement whose parameters are encoded by generated code and
    orjson; the driver's encoder takes over when orjson is missing, for a parameter
    type the generator does not know and for a NaN / Infinity value."""

    __slots__ = ("_fast", "_fast_columns")

    def __init__(
        self,
        db: FastDB,
        statement: Any,
        *,
        record_class: Callable[[str, Sequence[Any]], type] | None = None,
        native: bool = False,
    ) -> None:
        super().__init__(
            db, statement, record_class=record_class, writes=True, native=native
        )
        # Binds with one cast and one value share a parameter in a SELECT (so that
        # GROUP BY matches); in DML that cannot matter.
        self._groups = ()
        self._fast = self._fast_columns = None
        if _orjson is not None and self._names:
            types = {
                node.key: node.type
                for node in visitors.iterate(statement)
                if isinstance(node, BindParameter)
            }
            generated = _fast_values(self._names, types, self._dialect)
            if generated is not None:
                self._fast, self._fast_columns = generated

    def _encode(self, params: Mapping[str, Any]) -> tuple[bytes, bytes | None]:
        fast = self._fast
        if fast is not None:
            try:
                return self._sql, _orjson.dumps(fast(params), default=_json_default)
            except Exception:  # noqa: BLE001, S110 - the general path decides and reports
                pass
        return super()._encode(params)

    def _encode_many(self, rows: Sequence[Mapping[str, Any]]) -> tuple[bytes, bytes]:
        columns = self._fast_columns
        if columns is not None:
            try:
                return self._sql, _orjson.dumps(columns(rows), default=_json_default)
            except KeyError:
                if len({tuple(row) for row in rows}) > 1:
                    raise ShapeMismatch from None
            except Exception:  # noqa: BLE001, S110
                pass
        return super()._encode_many(rows)


def _values(info: ModelInfo, names: tuple[str, ...], prefix: str) -> dict[str, Any]:
    out = {}
    for name in names:
        column = info.column(name)
        out[name] = bindparam(f"{prefix}{name}", type_=column.type)
    return out


def _by_pk(info: ModelInfo) -> list[Any]:
    return [
        column == bindparam(f"w__{column.key}", type_=column.type)
        for column in info.pk_columns
    ]


def build_insert(db: FastDB, info: ModelInfo, names: tuple[str, ...]) -> PreparedQuery:
    statement = (
        insert(info.table).values(_values(info, names, "")).returning(*info.columns)
    )
    query = WriteQuery(db, statement, record_class=named(info.name), native=True)
    query._single_row()
    return query


def build_insert_many(
    db: FastDB, info: ModelInfo, names: tuple[str, ...]
) -> PreparedQuery:
    # inline(): no implicit RETURNING of the primary key, the statement is batched
    statement = insert(info.table).inline().values(_values(info, names, ""))
    return WriteQuery(db, statement)


def build_update(db: FastDB, info: ModelInfo, names: tuple[str, ...]) -> PreparedQuery:
    statement = (
        update(info.table)
        .where(*_by_pk(info))
        .values(_values(info, names, "s__"))
        .returning(*info.columns)
    )
    query = WriteQuery(db, statement, record_class=named(info.name), native=True)
    query._single_row()
    return query


def build_update_where(
    db: FastDB, info: ModelInfo, where: WhereShape, names: tuple[str, ...]
) -> PreparedQuery:
    statement = (
        update(info.table)
        .where(*[_condition(info, item) for item in where])
        .values(_values(info, names, "s__"))
    )
    return WriteQuery(db, statement)


def build_delete(db: FastDB, info: ModelInfo) -> PreparedQuery:
    statement = delete(info.table).where(*_by_pk(info))
    return WriteQuery(db, statement)
