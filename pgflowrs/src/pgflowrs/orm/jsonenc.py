"""``find_json``: records rendered as a UTF-8 JSON array.

Design and cost: the rows are read exactly as ``find`` reads them (decoded by the
driver, type processors applied, relationships attached) and then rendered with
the standard library's ``json`` in one pass; so the JSON form of a value is
defined on the Python value the column type returns (``isoformat()`` of a
datetime, ``str`` of a ``Decimal`` / ``UUID``, an ``Enum`` member's database
label). The cost centres are the double conversion (wire -> Python objects ->
JSON text) and the dict made per object; rendering from the wire data would
avoid both.
"""

from __future__ import annotations

import datetime
import decimal
import enum
import json
import uuid
from collections.abc import Sequence
from typing import Any

from .schema import ModelInfo

__all__ = ["JsonNode", "render"]


class JsonNode:
    """How the records of one entity of a result become JSON objects: the field
    names in record order, the fields that need their own conversion (an index and
    a function) and the loaded relationships (an index, whether it is a list, the
    node of the related entity)."""

    __slots__ = ("convert", "keys", "rels")

    def __init__(self, info: ModelInfo, steps: Sequence[Any]) -> None:
        names = [*info.names, *(step.name for step in steps)]
        self.keys = tuple(names)
        self.convert = tuple(
            (index, info.labels[name])
            for index, name in enumerate(info.names)
            if name in info.labels
        )
        base = len(info.names)
        self.rels = tuple(
            (base + i, step.uselist, JsonNode(step.info, step.children))
            for i, step in enumerate(steps)
        )


def _objects(node: JsonNode, records: Sequence[Any]) -> list[dict[str, Any]]:
    keys = node.keys
    objects = [dict(zip(keys, record)) for record in records]
    for index, convert in node.convert:
        key = keys[index]
        for obj in objects:
            obj[key] = convert(obj[key])
    for index, uselist, child in node.rels:
        key = keys[index]
        if uselist:
            for obj in objects:
                obj[key] = _objects(child, obj[key])
        else:
            for obj in objects:
                value = obj[key]
                if value is not None:
                    obj[key] = _objects(child, (value,))[0]
    return objects


def _default(value: Any) -> Any:
    if isinstance(value, (decimal.Decimal, uuid.UUID, datetime.timedelta)):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, enum.Enum):
        return value.name
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, (set, frozenset)):
        return list(value)
    raise TypeError(f"cannot serialise {type(value).__name__} to JSON")


_encode = json.JSONEncoder(default=_default, separators=(",", ":")).encode


def render(node: JsonNode, records: Sequence[Any]) -> bytes:
    """The records of ``node``'s entity as a JSON array (``bytes``, ASCII: other
    characters are ``\\u`` escapes, so any string is valid)."""
    return _encode(_objects(node, records)).encode("ascii")
