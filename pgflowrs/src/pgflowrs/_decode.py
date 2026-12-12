"""Records from the engine's JSON rows, one column at a time.

The engine's reply is a list of JSON rows whose cells are strings for the types
Python builds an object for (``numeric``, ``uuid``, the temporal types, ...). Per
result shape (columns and their SQLAlchemy types, fixed by a prepared statement)
this module builds, once, what turns those rows into records:

* a **columnar** decoder for results of more than a few rows: the rows are
  transposed once (``zip(*rows)``), every column that needs conversion goes
  through one C-level ``map`` of its constructor (``Decimal``, ``datetime.fromisoformat``,
  a column-wide UUID builder...) and the records are built from the converted
  columns by ``tuple.__new__`` over ``zip`` (no Python bytecode per cell or per row);
* a **row** decoder for a handful of rows (a primary key lookup): generated
  straight-line code that unpacks a row, converts its cells and builds the record
  in one expression, because transposing one row costs more than it saves.

Both apply exactly the driver's decoder plan (:func:`pgflowrs.dbapi._plan_for_oids`)
followed by the SQLAlchemy result processor of the column's type, so the values are
the ones the row-at-a-time path (``_apply_plan`` and the processors) produces. A few
processors have a cheaper equivalent that is recognised structurally and verified
before it is used: ``Float``'s ``to_float`` (``float``), an ``Enum``'s member lookup
(the type's own dictionary, probed against the processor), and an ``ARRAY`` whose
items need no processor (the processor only copies the list the parser made).
"""

from __future__ import annotations

import datetime
import decimal
import uuid as uuid_module
from collections import namedtuple
from collections.abc import Callable, Sequence
from functools import partial
from itertools import repeat
from typing import Any

from sqlalchemy.engine import processors as sa_processors

from . import _native
from .dbapi import (
    _COLUMN_DECODERS,
    _OID_UUID,
    _SAFE_UNKNOWN,
    _convert_elements,
    _set_uuid_int,
    _set_uuid_safe,
)

__all__ = ["NEW_RECORD", "build_decoders", "is_fast_record"]

NEW_RECORD: Any = tuple.__new__

_NAMEDTUPLE_MAKE = namedtuple("_Probe", "a")._make.__func__.__code__  # type: ignore[attr-defined]
_TO_FLOAT = sa_processors.to_float

_Step = Callable[[Sequence[Any]], Sequence[Any]]


def is_fast_record(record: type) -> bool:
    """Whether ``tuple.__new__(record, values)`` builds what ``record._make(values)``
    does: a namedtuple class whose ``_make`` is the stock one."""
    make = getattr(record, "_make", None)
    return (
        isinstance(record, type)
        and issubclass(record, tuple)
        and getattr(getattr(make, "__func__", None), "__code__", None)
        is _NAMEDTUPLE_MAKE
    )


# -- what a column needs ------------------------------------------------------------


def _processor_kind(
    type_: Any, dialect: Any, coltype: Any, proc: Callable[[Any], Any] | None
) -> tuple[str, Any]:
    """How the SQLAlchemy result processor ``proc`` of a column is best applied:
    ``("none", None)`` (no processor), ``("identity", None)`` (the processor only
    copies what the parser built), ``("float", None)``, ``("enum", lookup)`` or the
    general ``("proc", proc)``."""
    if proc is None:
        return "none", None
    if proc is _TO_FLOAT:
        return "float", None
    try:
        impl = type_.dialect_impl(dialect)
        lookup = getattr(impl, "_object_lookup", None)
        if isinstance(lookup, dict) and all(
            proc(label) is member for label, member in lookup.items()
        ):
            return "enum", lookup
        from sqlalchemy.dialects.postgresql import ARRAY as PG_ARRAY

        if (
            isinstance(impl, PG_ARRAY)
            and getattr(impl.result_processor, "__func__", None)
            is PG_ARRAY.result_processor
            and not impl.as_tuple
            and not getattr(impl, "_against_native_enum", True)
            and impl.item_type.dialect_impl(dialect).result_processor(dialect, coltype)
            is None
        ):
            return "identity", None
    except Exception:  # noqa: BLE001, S110 - anything unexpected: the processor itself
        pass
    return "proc", proc


def _uuid_cell(text: str) -> uuid_module.UUID:
    """``uuid.UUID(text)`` for the engine's 32 hex digits, built from the integer the
    way the column pass builds it (about half the cost of the constructor)."""
    if len(text) != 32:
        return uuid_module.UUID(text)
    value = uuid_module.UUID.__new__(uuid_module.UUID)
    _set_uuid_int(value, int(text, 16))
    _set_uuid_safe(value, _SAFE_UNKNOWN)
    return value


def _cell_scalar(scalar: Callable[[str], Any]) -> Callable[[str], Any]:
    if scalar is uuid_module.UUID and _COLUMN_DECODERS.get(_OID_UUID) is not None:
        return _uuid_cell
    return scalar


def _driver_cell(
    scalar: Callable[[str], Any] | None, element: Callable[[str], Any] | None
) -> Callable[[Any], Any]:
    """One cell as ``_apply_plan`` converts it: a string through ``scalar``, a list
    through ``element``, anything else (null, number, bool, parsed JSON) as it is."""

    def cell(value: Any) -> Any:
        if value.__class__ is list:
            return _convert_elements(value, element) if element is not None else value
        if scalar is not None and value.__class__ is str:
            return scalar(value)
        return value

    return cell


def _driver_step(
    scalar: Callable[[str], Any] | None,
    element: Callable[[str], Any] | None,
    column: Callable[[list[Any]], list[Any]] | None,
) -> _Step:
    """A column through the driver's decoder: the whole column in one C-level pass
    where every cell is a string, cell by cell (nulls pass through) otherwise."""
    if scalar is None:
        assert element is not None

        def arrays(col: Sequence[Any]) -> list[Any]:
            return [
                _convert_elements(value, element) if value.__class__ is list else value
                for value in col
            ]

        return arrays
    batch = column or (lambda col: list(map(scalar, col)))
    if element is None:

        def step(col: Sequence[Any]) -> Sequence[Any]:
            try:
                return batch(col)
            except (TypeError, ValueError, AttributeError):
                return [scalar(v) if v.__class__ is str else v for v in col]

        return step
    cell = _driver_cell(scalar, element)

    def mixed(col: Sequence[Any]) -> Sequence[Any]:
        try:
            return batch(col)
        except (TypeError, ValueError, AttributeError):
            return list(map(cell, col))

    return mixed


def _float_step(col: Sequence[Any]) -> Sequence[Any]:
    try:
        return list(map(float, col))
    except TypeError:
        return [None if v is None else float(v) for v in col]


def _processor_step(kind: str, extra: Any, proc: Callable[[Any], Any]) -> _Step | None:
    if kind in ("none", "identity"):
        return None
    if kind == "float":
        return _float_step
    if kind == "enum":
        get = extra.__getitem__

        def members(col: Sequence[Any]) -> Sequence[Any]:
            try:
                return list(map(get, col))
            except KeyError:
                return list(map(proc, col))  # raises SQLAlchemy's LookupError

        return members

    def process(col: Sequence[Any]) -> Sequence[Any]:
        return list(map(proc, col))

    return process


def _compose(first: _Step | None, second: _Step | None) -> _Step | None:
    if first is None or second is None:
        return first or second

    def both(col: Sequence[Any]) -> Sequence[Any]:
        return second(first(col))

    return both


# -- the two decoders ---------------------------------------------------------------


def _small_source(
    ncols: int,
    drivers: dict[int, tuple[Any, ...]],
    kinds: dict[int, tuple[str, Any, Any]],
) -> tuple[str, dict[str, Any]]:
    scope: dict[str, Any] = {"_new": NEW_RECORD}
    parts = []
    for i in range(ncols):
        expr = f"c{i}"
        driver = drivers.get(i)
        if driver is not None:
            scalar, element, _column = driver
            if element is None:
                scope[f"_s{i}"] = _cell_scalar(scalar)
                expr = f"(_s{i}(v) if (v := c{i}).__class__ is str else v)"
            else:
                scope[f"_d{i}"] = _driver_cell(scalar, element)
                expr = f"_d{i}({expr})"
        kind, extra, proc = kinds.get(i, ("none", None, None))
        if kind == "float":
            expr = f"(float(v) if (v := {expr}) is not None else None)"
        elif kind == "enum":
            scope[f"_l{i}"] = extra
            scope[f"_p{i}"] = proc
            expr = f"(_l{i}[v] if (v := {expr}) in _l{i} else _p{i}(v))"
        elif kind == "proc":
            scope[f"_p{i}"] = proc
            expr = f"_p{i}({expr})"
        parts.append(expr)
    names = ", ".join(f"c{i}" for i in range(ncols)) + ("," if ncols == 1 else "")
    tail = "," if ncols == 1 else ""
    source = (
        "def _small(rows):\n"
        f"    return [_new(_record, ({', '.join(parts)}{tail})) for {names} in rows]\n"
    )
    return source, scope


_CODE: dict[str, Any] = {}
_CODE_LIMIT = 512


def _small_function(
    record: type,
    ncols: int,
    drivers: dict[int, tuple[Any, ...]],
    kinds: dict[int, tuple[str, Any, Any]],
) -> Callable[[list[list[Any]]], list[Any]]:
    """The row decoder. The source only names column positions and kinds, so shapes
    that convert the same way share one compiled code object."""
    source, scope = _small_source(ncols, drivers, kinds)
    code = _CODE.get(source)
    if code is None:
        code = compile(source, "<pgflowrs-rows>", "exec")
        if len(_CODE) < _CODE_LIMIT:
            _CODE[source] = code
    scope["_record"] = record
    exec(code, scope)  # noqa: S102 - generated from indexes; values live in the scope
    return scope["_small"]


def _cell_function(
    driver: tuple[Any, ...] | None, kind: str, extra: Any, proc: Callable[[Any], Any] | None
) -> Callable[[Any], Any]:
    """One parsed JSON cell of a column as the row decoder converts it: the driver's
    conversion (a string through the scalar decoder, a list through the element one),
    then the type's result processor."""
    cell: Callable[[Any], Any] | None = None
    if driver is not None:
        scalar, element, _column = driver
        if element is None:
            convert = _cell_scalar(scalar)

            def cell(value: Any) -> Any:  # noqa: F811
                return convert(value) if value.__class__ is str else value

        else:
            cell = _driver_cell(scalar, element)
    post: Callable[[Any], Any] | None = None
    if kind == "float":

        def post(value: Any) -> Any:  # noqa: F811
            return float(value) if value is not None else None

    elif kind == "enum":
        lookup = extra

        def post(value: Any) -> Any:  # noqa: F811
            return lookup[value] if value in lookup else proc(value)  # type: ignore[misc]

    elif kind == "proc":
        post = proc
    if cell is None:
        assert post is not None
        return post
    if post is None:
        return cell
    first, second = cell, post

    def both(value: Any) -> Any:
        return second(first(value))

    return both


_NATIVE_SCALARS: tuple[tuple[Any, int], ...] = (
    (decimal.Decimal, _native.K.DECIMAL),
    (uuid_module.UUID, _native.K.UUID),
    (datetime.date.fromisoformat, _native.K.DATE),
    (datetime.datetime.fromisoformat, _native.K.DATETIME),
    (datetime.time.fromisoformat, _native.K.TIME),
)


def _native_spec(
    driver: tuple[Any, ...] | None, kind: str, extra: Any, proc: Callable[[Any], Any] | None
) -> tuple[int, Any, Any]:
    """``(kind, object, fallback)`` of a column for ``pgflowrs_native.Decoder``: the
    conversions it does itself, and a per-cell Python function for every other one."""
    K = _native.K
    if driver is None:
        if kind in ("none", "identity"):
            return K.ANY, None, None
        if kind == "float":
            return K.FLOAT, None, None
        if kind == "enum":
            try:
                if proc is not None and proc(None) is None:
                    return K.ENUM, extra, None
            except Exception:  # noqa: BLE001 - the generic cell function takes it
                pass
    else:
        scalar, element, _column = driver
        if element is None and scalar is not None and kind in ("none", "identity"):
            for known, code in _NATIVE_SCALARS:
                if scalar == known:
                    return code, known if code == K.DECIMAL else None, scalar
    return K.CALL, _cell_function(driver, kind, extra, proc), None


def build_decoders(
    record: type,
    ncols: int,
    plan: Sequence[Any],
    procs: Sequence[Callable[[Any], Any] | None],
    types: Sequence[Any] | None,
    dialect: Any,
    coltypes: Sequence[Any],
) -> tuple[
    Callable[[], Callable[[list[list[Any]]], list[Any]]] | None,
    tuple[tuple[int, _Step], ...],
    Callable[[int], Any] | None,
]:
    """``(make_small, steps, make_native)`` for a result shape.

    ``steps`` are the ``(column index, converter)`` pairs the columnar decoder
    applies to the transposed columns (a converter takes a column and returns the
    converted one). ``small(rows)`` builds the records of a few JSON rows, or is
    ``None`` when the records are not plain namedtuples (the caller then builds
    them through ``record._make``). ``make_native(sig)`` makes the native decoder
    of the shape for replies carrying that signature (``None``: the records are not
    plain namedtuples, or the native builder is not available)."""
    drivers = {i: (scalar, element, column) for i, scalar, element, column in plan}
    kinds: dict[int, tuple[str, Any, Any]] = {}
    steps = []
    for i in range(ncols):
        proc = procs[i]
        kind, extra = _processor_kind(
            types[i] if types is not None else None, dialect, coltypes[i], proc
        )
        driver = drivers.get(i)
        step = _compose(
            _driver_step(*driver) if driver is not None else None,
            _processor_step(kind, extra, proc) if proc is not None else None,
        )
        if step is not None:
            steps.append((i, step))
        kinds[i] = (kind, extra, proc)
    if not is_fast_record(record):
        return None, tuple(steps), None
    make_native = None
    if _native.available():
        make_native = partial(_native_decoder, record, ncols, drivers, kinds)
    return partial(_small_function, record, ncols, drivers, kinds), tuple(steps), make_native


def _native_decoder(
    record: type,
    ncols: int,
    drivers: dict[int, tuple[Any, ...]],
    kinds: dict[int, tuple[str, Any, Any]],
    sig: int,
) -> Any:
    specs = [
        _native_spec(drivers.get(i), *kinds.get(i, ("none", None, None)))
        for i in range(ncols)
    ]
    return _native.Decoder(sig, record, specs)


def columns_of(rows: list[list[Any]], steps: Sequence[tuple[int, _Step]]) -> list[Any]:
    """The converted columns of ``rows``."""
    columns = list(zip(*rows))
    for i, step in steps:
        columns[i] = step(columns[i])
    return columns


def convert_columns(columns: list[Any], steps: Sequence[tuple[int, _Step]]) -> list[Any]:
    """``columns`` (the engine's columnar reply: one list per column) converted in place."""
    for i, step in steps:
        columns[i] = step(columns[i])
    return columns


def records_of(record: type, columns: Sequence[Sequence[Any]]) -> list[Any]:
    """Records from converted columns."""
    return list(map(NEW_RECORD, repeat(record), zip(*columns)))
