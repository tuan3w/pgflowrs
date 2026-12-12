"""SQLAlchemy range and multirange types for the pgflowrs dialects.

The DBAPI returns :class:`pgflowrs.dbapi.Range` (asyncpg's ``Range``) for a range
column and a list of them for a multirange; these types convert to and from
:class:`sqlalchemy.dialects.postgresql.Range` / ``MultiRange`` as the asyncpg
dialect's ``_AsyncpgRange`` does.
"""

from __future__ import annotations

from typing import Any, cast

from sqlalchemy.dialects.postgresql import ranges

from ._range import Range, multirange_to_text

__all__ = ["RANGE_COLSPECS"]


def _to_driver(value: Any) -> Any:
    if isinstance(value, ranges.Range):
        return Range(
            value.lower,
            value.upper,
            lower_inc=value.bounds[0] == "[",
            upper_inc=value.bounds[1] == "]",
            empty=value.empty,
        )
    return value


def _from_driver(value: Any) -> Any:
    if not isinstance(value, Range):
        return value
    empty = value.isempty
    lower = "[" if empty or value.lower_inc else "("
    upper = "]" if not empty and value.upper_inc else ")"
    return ranges.Range(
        value.lower,
        value.upper,
        bounds=cast("Any", lower + upper),
        empty=empty,
    )


def _multirange_to_driver(value: Any) -> Any:
    # A list would bind as an array literal, which a multirange does not parse.
    if value is None or isinstance(value, str):
        return value
    return multirange_to_text(_to_driver(element) for element in value)


def _multirange_from_driver(value: Any) -> Any:
    if value is None or isinstance(value, str):
        return value
    return ranges.MultiRange(_from_driver(element) for element in value)


class _PGRange(ranges.AbstractSingleRangeImpl):
    def bind_processor(self, dialect):
        return _to_driver

    def result_processor(self, dialect, coltype):
        return _from_driver


class _PGMultiRange(ranges.AbstractMultiRangeImpl):
    def bind_processor(self, dialect):
        return _multirange_to_driver

    def result_processor(self, dialect, coltype):
        return _multirange_from_driver


RANGE_COLSPECS: dict[type, type] = {
    ranges.AbstractSingleRange: _PGRange,
    ranges.AbstractMultiRange: _PGMultiRange,
}
