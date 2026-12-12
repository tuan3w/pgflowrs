"""Helpers of the native-extension tests: a reference for what the pure-Python route
builds from a reply, and an equality that tells values *and* types apart."""

from __future__ import annotations

import datetime
import decimal
import json
import math
import re
import sys
import uuid
from collections import namedtuple
from typing import Any

from pgflowrs import _native

K = _native.K


def same(a: Any, b: Any, path: str = "") -> str | None:
    """The first difference between two values (type and value, floats bit-wise for
    the sign of zero, NaN equal to NaN), ``None`` if there is none."""
    if a.__class__ is not b.__class__:
        return f"{path}: type {a.__class__!r} != {b.__class__!r}"
    if isinstance(a, float):
        if math.isnan(a) and math.isnan(b):
            return None
        if a != b or math.copysign(1, a) != math.copysign(1, b):
            return f"{path}: {a!r} != {b!r}"
        return None
    if hasattr(a, "_fields") and isinstance(a, tuple):
        if a._fields != b._fields:
            return f"{path}: fields {a._fields} != {b._fields}"
        for name, x, y in zip(a._fields, a, b):
            diff = same(x, y, f"{path}.{name}")
            if diff:
                return diff
        return None
    if isinstance(a, (list, tuple)):
        if len(a) != len(b):
            return f"{path}: length {len(a)} != {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            diff = same(x, y, f"{path}[{i}]")
            if diff:
                return diff
        return None
    if isinstance(a, dict):
        if list(a) != list(b):
            return f"{path}: keys {list(a)} != {list(b)}"
        for key in a:
            diff = same(a[key], b[key], f"{path}[{key!r}]")
            if diff:
                return diff
        return None
    if isinstance(a, decimal.Decimal):
        if str(a) != str(b) or a.as_tuple() != b.as_tuple():
            return f"{path}: decimal {a!r} != {b!r}"
        return None
    if a != b:
        return f"{path}: {a!r} != {b!r}"
    if isinstance(a, uuid.UUID) and (a.int != b.int or a.is_safe != b.is_safe or str(a) != str(b)):
        return f"{path}: uuid {a!r} != {b!r}"
    if isinstance(a, (datetime.datetime, datetime.time)) and (
        a.tzinfo != b.tzinfo or a.utcoffset() != b.utcoffset() or a.fold != b.fold
    ):
        return f"{path}: tz {a.tzinfo!r} != {b.tzinfo!r}"
    return None


if sys.version_info >= (3, 11):
    iso_datetime = datetime.datetime.fromisoformat
    iso_time = datetime.time.fromisoformat
else:  # 3.10 reads only 3 or 6 fraction digits and no ``Z``: the grammar the builder follows is 3.11's

    def _modern(value: str) -> str:
        value = re.sub(r"\.(\d{1,6})(?=$|[+\-Z])", lambda m: "." + m.group(1).ljust(6, "0"), value)
        return value[:-1] + "+00:00" if value.endswith("Z") else value

    def iso_datetime(value: str) -> datetime.datetime:
        return datetime.datetime.fromisoformat(_modern(value))

    def iso_time(value: str) -> datetime.time:
        return datetime.time.fromisoformat(_modern(value))


MEMBERS = {"alpha": "ALPHA", "beta": "BETA", 'od"d,\\ é': "ODD"}

# one column of every kind, with the converter the driver gives each (``(kind, object, fallback)``)
SPECS: list[tuple[int, Any, Any]] = [
    (K.ANY, None, None),
    (K.UUID, None, uuid.UUID),
    (K.DECIMAL, decimal.Decimal, None),
    (K.DATE, None, datetime.date.fromisoformat),
    (K.DATETIME, None, iso_datetime),
    (K.TIME, None, iso_time),
    (K.FLOAT, None, None),
    (K.ENUM, MEMBERS, None),
    (K.CALL, len, None),
]
NAMES = "any uuid decimal date datetime time flt enum call"
Record = namedtuple("Record", NAMES)  # type: ignore[misc]


def convert(spec: tuple[int, Any, Any], value: Any) -> Any:
    """One parsed cell as the Python route converts it (raises when that route does)."""
    kind, obj, fallback = spec
    if value is None:
        return obj(None) if kind == K.CALL else None
    if kind == K.ANY:
        return value
    if kind == K.FLOAT:
        return float(value)
    if kind == K.ENUM:
        return obj[value]
    if kind == K.CALL:
        return obj(value)
    if not isinstance(value, str):
        return value
    if kind == K.DECIMAL:
        return obj(value)
    return fallback(value)


def reference(raw: bytes, sig: int, specs: list[tuple[int, Any, Any]], record: type) -> dict[str, Any]:
    """What the Python route makes of ``raw``: the envelope parsed by ``json`` (which,
    like the engine's output, may hold NaN / Infinity) with ``rows`` / ``cols`` turned
    into ``records``. Raises what the Python route raises."""
    envelope = json.loads(raw)
    if not isinstance(envelope, dict):
        return envelope
    out = {}
    names = [spec for spec in specs]
    for key, value in envelope.items():
        if key == "rows" and envelope.get("sig") == sig and "columns" not in envelope:
            rows = value
        elif key == "cols" and envelope.get("sig") == sig and "columns" not in envelope:
            width = {len(col) for col in value}
            if len(value) != len(specs) or len(width) > 1:
                raise ValueError("ragged columns")
            rows = list(map(list, zip(*value))) if value and value[0] else []
        else:
            out[key] = value
            continue
        built = []
        for row in rows:
            if len(row) != len(names):
                raise ValueError("ragged row")
            built.append(record(*(convert(spec, cell) for spec, cell in zip(names, row))))
        out["records"] = built
    return out
