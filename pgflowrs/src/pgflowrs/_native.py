"""The optional native record builder (``pgflowrs_native``, crate ``engine/pyext``).

**Opt-in and experimental: off unless ``PGFLOWRS_NATIVE`` asks for it** (``1`` / ``auto`` for the
one packaged with the wheel, or a path to a build). In a real application the extension was neutral
(some endpoints slightly slower, heavy ones equal), so the pure-Python decoders are the default.

With the extension enabled and importable, a statement whose result shape is known gets a
``Decoder`` that parses the engine's reply, in the row form (``"rows"``) or the
columnar form (``"cols"``, one array per column) it sends, and builds the records in one
pass (no intermediate rows of Python lists, no per-cell constructor calls for UUID,
dates, timestamps and enum members). Without it, or when the interpreter's object
layouts are not the ones it was written against (checked once, below), every
statement keeps the pure-Python decoders of :mod:`pgflowrs._decode`; a reply the
builder does not take comes back as ``None`` and goes the Python way, which also
raises whatever there is to raise.
"""

from __future__ import annotations

import datetime
import decimal
import gc
import importlib.util
import os
import sys
import sysconfig
import uuid
import warnings
from collections import namedtuple
from types import ModuleType
from typing import Any

__all__ = ["Decoder", "K", "available", "enabled", "unavailable_reason"]

_OFF = {"", "0", "off", "false", "no", "none", "disable", "disabled"}
_PACKAGED = {"1", "on", "true", "yes", "auto"}


def enabled() -> bool:
    """Whether ``PGFLOWRS_NATIVE`` asks for the native builder (``1`` / ``on`` / ``true`` /
    ``yes`` / ``auto``: the packaged one; anything else that is not ``0`` / ``off`` /
    ``false`` / ``no`` / empty: a path to a build). Unset it is off."""
    return os.environ.get("PGFLOWRS_NATIVE", "").strip().lower() not in _OFF


def _load() -> tuple[ModuleType | None, str]:
    """The extension module and, when there is none, why not. ``PGFLOWRS_NATIVE``:
    unset / ``0`` / ``off``: never (the default); ``1`` / ``auto``: the one that ships
    inside the package, if it is there; a path: that build of the extension."""
    setting = os.environ.get("PGFLOWRS_NATIVE", "").strip()
    if setting.lower() in _OFF:
        return None, "not enabled (opt in with PGFLOWRS_NATIVE=1)"
    if sys.implementation.name != "cpython":
        return None, f"{sys.implementation.name} is not CPython"
    if sysconfig.get_config_var("Py_GIL_DISABLED"):
        return None, "free-threaded builds are not supported"
    explicit = setting.lower() not in _PACKAGED
    try:
        if explicit:
            spec = importlib.util.spec_from_file_location("pgflowrs.pgflowrs_native", setting)
            if spec is None or spec.loader is None:
                raise ImportError(f"{setting!r} is not an extension module")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
        else:
            from . import pgflowrs_native as module  # type: ignore[attr-defined,no-redef]
    except Exception as error:  # noqa: BLE001 - not built, wrong interpreter, wrong platform
        if explicit:
            warnings.warn(
                f"PGFLOWRS_NATIVE={setting!r} could not be loaded: {error}",
                RuntimeWarning,
                stacklevel=2,
            )
        return None, f"not importable ({error})"
    return module, ""


_module, _reason = _load()

(
    K_ANY,
    K_UUID,
    K_DECIMAL,
    K_DATE,
    K_DATETIME,
    K_TIME,
    K_FLOAT,
    K_ENUM,
    K_CALL,
) = _module.KINDS if _module is not None else (0, 1, 2, 3, 4, 5, 6, 7, 8)


class K:
    ANY = K_ANY
    UUID = K_UUID
    DECIMAL = K_DECIMAL
    DATE = K_DATE
    DATETIME = K_DATETIME
    TIME = K_TIME
    FLOAT = K_FLOAT
    ENUM = K_ENUM
    CALL = K_CALL


Decoder: Any = _module.Decoder if _module is not None else None

_state: bool | None = None


def _selftest() -> bool:
    """Build a record of every kind of cell and compare it with what Python builds."""
    assert _module is not None
    if not _module.init(uuid.UUID, uuid.SafeUUID.unknown):
        return False
    record = namedtuple("_NativeProbe", "a b c d e f g h i j k")  # type: ignore[misc]
    members = {"alpha": "ALPHA", "beta": "BETA"}
    specs = [
        (K_ANY, None, None),
        (K_UUID, None, uuid.UUID),
        (K_DECIMAL, decimal.Decimal, None),
        (K_DATE, None, datetime.date.fromisoformat),
        (K_DATETIME, None, datetime.datetime.fromisoformat),
        (K_TIME, None, datetime.time.fromisoformat),
        (K_FLOAT, None, None),
        (K_ENUM, members, None),
        (K_CALL, len, None),
        (K_DATETIME, None, datetime.datetime.fromisoformat),
        (K_ANY, None, None),
    ]
    decoder = _module.Decoder(7, record, specs)
    raw = (
        b'{"sig":7,"rows":[[1,"6ba7b8109dad11d180b400c04fd430c8","10.50","2020-01-02",'
        b'"2024-01-27T19:55:50.5Z","08:23:52.000123",3,"alpha","xy",'
        b'"2024-01-27T19:55:50","caf\\u00e9 \\ud83d\\ude00 {\\"k\\": [1, 2.5, null]}"],'
        b'[null,null,null,null,null,null,null,null,"",'
        b'"2024-01-27T19:55:50+05:30",{"k":[1,2.5,null,true,false,-9223372036854775808,'
        b"18446744073709551615]}]],"
        b'"rows_affected":2}'
    )
    columns = (
        b'{"sig":7,"cols":[[1,null],["6ba7b8109dad11d180b400c04fd430c8",null],'
        b'["10.50",null],["2020-01-02",null],["2024-01-27T19:55:50.5Z",null],'
        b'["08:23:52.000123",null],[3,null],["alpha",null],["xy",""],'
        b'["2024-01-27T19:55:50","2024-01-27T19:55:50+05:30"],'
        b'["caf\\u00e9 \\ud83d\\ude00 {\\"k\\": [1, 2.5, null]}",'
        b'{"k":[1,2.5,null,true,false,-9223372036854775808,18446744073709551615]}]],'
        b'"rows_affected":2}'
    )
    out = decoder.loads(raw)
    if out is None or out.get("rows_affected") != 2 or "rows" in out:
        return False
    rows = out["records"]
    by_columns = decoder.loads(columns)
    if by_columns is None or "cols" in by_columns or by_columns.get("rows_affected") != 2:
        return False
    if _unequal(by_columns["records"], rows):
        return False
    sample = "6ba7b8109dad11d180b400c04fd430c8"
    first = record(
        1,
        uuid.UUID(sample),
        decimal.Decimal("10.50"),
        datetime.date(2020, 1, 2),
        datetime.datetime(2024, 1, 27, 19, 55, 50, 500000, tzinfo=datetime.timezone.utc),
        datetime.time(8, 23, 52, 123),
        3.0,
        "ALPHA",
        2,
        datetime.datetime(2024, 1, 27, 19, 55, 50),
        'café 😀 {"k": [1, 2.5, null]}',
    )
    second = record(
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        datetime.datetime.fromisoformat("2024-01-27T19:55:50+05:30"),
        {"k": [1, 2.5, None, True, False, -(2**63), 2**64 - 1]},
    )
    if len(rows) != 2 or rows[0] != first or rows[1] != second:
        return False
    for got, want in zip(rows[0] + rows[1], first + second):
        if got.__class__ is not want.__class__:
            return False
    built = rows[0][1]
    expected = uuid.UUID(sample)
    return (
        built.int == expected.int
        and built.is_safe == expected.is_safe
        and str(built) == str(expected)
        and hash(built) == hash(expected)
        and rows[0][4].tzinfo is datetime.timezone.utc
        and type(rows[0]) is record
        and rows[0]._asdict() == first._asdict()
        and decoder.loads(b'{"sig":8,"rows":[[1]]}') == {"sig": 8, "rows": [[1]]}
        and decoder.loads(b'{"sig":7,"rows":[[1,2]]}') is None
        and decoder.loads(b'{"sig":7,"cols":[[1],[2]]}') is None
        and decoder.loads(b'{"sig":8,"cols":[[1]]}') == {"sig": 8, "cols": [[1]]}
        and decoder.loads(columns.replace(b'"xy",""', b'"xy"')) is None
        and decoder.loads(b"nonsense") is None
        and hash(rows[0]) == hash(first)
        and tuple(rows[0]) == tuple(first)
        and rows[0][-1] == first[-1]
        and _holds_references()
    )


def _holds_references() -> bool:
    """Records built from rows and from columns hold exactly one reference to each
    cell (a converter's result is shared between records here, so a missing or a
    doubled reference shows in its count), whatever the collector does."""
    assert _module is not None
    token = object()
    record = namedtuple("_NativeRefs", "a b")  # type: ignore[misc]
    decoder = _module.Decoder(3, record, [(K_CALL, lambda _: token, None), (K_ANY, None, None)])
    before = sys.getrefcount(token)
    for raw in (
        b'{"sig":3,"rows":[[1,2],[3,4],[5,6]]}',
        b'{"sig":3,"cols":[[1,3,5],[2,4,6]]}',
    ):
        out = decoder.loads(raw)
        if out is None or sys.getrefcount(token) != before + 3:
            return False
        if [tuple(r) for r in out["records"]] != [(token, 2), (token, 4), (token, 6)]:
            return False
        del out
        gc.collect()
        if sys.getrefcount(token) != before:
            return False
    return True


def _unequal(left: list[Any], right: list[Any]) -> bool:
    """Whether two lists of records differ in a value or in the type of a cell."""
    return len(left) != len(right) or any(
        a != b or any(x.__class__ is not y.__class__ for x, y in zip(a, b))
        for a, b in zip(left, right)
    )


def available() -> bool:
    """Whether the native builder is importable and checked against this interpreter."""
    global _state, _reason
    if _state is None:
        try:
            _state = _module is not None and _selftest()
        except Exception as error:  # noqa: BLE001 - a failed check is "not available"
            _state = False
            _reason = f"self-test raised {error!r}"
        if not _state and not _reason:
            _reason = "this interpreter's object layouts are not the ones it knows"
    return _state


def unavailable_reason() -> str:
    """Why :func:`available` is False (empty when it is True)."""
    available()
    return "" if _state else _reason
