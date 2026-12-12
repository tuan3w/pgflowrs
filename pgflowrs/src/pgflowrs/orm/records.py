"""The records an ``Orm`` returns: namedtuples with a nesting ``_asdict``.

A record is a plain ``tuple`` subclass made once per result shape (the prepared
statements ask :func:`record_class` for it): fields by position and by attribute,
nothing tracked, nothing lazy, valid for as long as anyone keeps it. ``_asdict``
returns a dict of column -> value, with the records of loaded relationships turned
into dicts (a list of dicts for a to-many relationship) as well.
"""

from __future__ import annotations

import keyword
from collections import namedtuple
from collections.abc import Callable, Sequence
from functools import cache
from typing import Any

__all__ = ["Record", "named", "record_class"]


class Record:
    """Mixin of every record class (``isinstance(value, Record)``)."""

    __slots__ = ()
    _keys: tuple[str, ...] = ()
    _nested: tuple[str, ...] = ()  # the fields that hold loaded relationships

    def _asdict(self) -> dict[str, Any]:  # type: ignore[override]
        out = dict(zip(self._keys, self))  # type: ignore[call-overload]
        for key in self._nested:
            value = out[key]
            if value.__class__ is list:
                out[key] = [item._asdict() for item in value]
            elif value is not None:
                out[key] = value._asdict()
        return out


@cache
def _make(name: str, keys: tuple[str, ...], nested: int) -> type:
    fields = [
        key
        if key.isidentifier() and not key.startswith("_") and not keyword.iskeyword(key)
        else f"_{i}"
        for i, key in enumerate(keys)
    ]
    base = namedtuple(name, fields, rename=True)  # type: ignore[misc]
    return type(
        name,
        (Record, base),
        {"__slots__": (), "_keys": keys, "_nested": keys[len(keys) - nested :]},
    )


def record_class(name: str, keys: Sequence[Any], nested: int = 0) -> type:
    """The record class for ``keys`` (the same class for the same arguments, so
    records of one shape compare and ``isinstance`` alike). A key that is not an
    identifier or starts with an underscore is readable by position only. The last
    ``nested`` keys are loaded relationships: their values are records (or lists of
    them, or ``None``) that ``_asdict`` turns into dicts."""
    return _make(name, tuple(map(str, keys)), nested)


# the graph planner passes the number of relationship fields to a factory that says so
record_class.nested = True  # type: ignore[attr-defined]


def named(name: str) -> Callable[[str, Sequence[Any]], type]:
    """A record-class factory that names every class ``name`` (a statement that is
    not ``select(Model)`` has no entity name of its own)."""

    def make(_entity: str, keys: Sequence[Any]) -> type:
        return record_class(name, keys)

    return make
