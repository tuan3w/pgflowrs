"""Range and multirange values, as asyncpg returns and binds them.

The engine moves range types in the server's text form (``[1,5)``,
``{[1,3),[5,9)}``): neither side has a binary codec for them. This module is the
Python side: :class:`Range` (asyncpg's ``Range``), the parsers that turn a
column of a range type into ``Range`` / ``list[Range]`` of the element type
(``int``, ``Decimal``, ``date``, ``datetime``), and the encoders of a ``Range``
parameter. Infinite temporal bounds follow asyncpg: ``infinity`` is
``date.max`` / ``datetime.max``, ``-infinity`` is ``date.min`` /
``datetime.min``, and a ``timestamptz`` is in UTC.
"""

from __future__ import annotations

import datetime
import decimal
import re
from collections.abc import Callable, Iterable
from typing import Any

__all__ = ["Range"]


class Range:
    """A range value: ``lower`` and ``upper`` bounds (``None`` where infinite),
    whether each is inclusive, or the empty range."""

    __slots__ = ("_empty", "_lower", "_lower_inc", "_upper", "_upper_inc")

    def __init__(
        self,
        lower: Any = None,
        upper: Any = None,
        *,
        lower_inc: bool = True,
        upper_inc: bool = False,
        empty: bool = False,
    ) -> None:
        self._empty = empty
        if empty:
            self._lower = self._upper = None
            self._lower_inc = self._upper_inc = False
        else:
            self._lower = lower
            self._upper = upper
            self._lower_inc = lower is not None and lower_inc
            self._upper_inc = upper is not None and upper_inc

    @property
    def lower(self) -> Any:
        return self._lower

    @property
    def upper(self) -> Any:
        return self._upper

    @property
    def lower_inc(self) -> bool:
        return self._lower_inc

    @property
    def upper_inc(self) -> bool:
        return self._upper_inc

    @property
    def lower_inf(self) -> bool:
        return self._lower is None and not self._empty

    @property
    def upper_inf(self) -> bool:
        return self._upper is None and not self._empty

    @property
    def isempty(self) -> bool:
        return self._empty

    def _key(self) -> tuple[Any, ...]:
        return (self._lower, self._upper, self._lower_inc, self._upper_inc, self._empty)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Range):
            return NotImplemented
        return self._key() == other._key()

    def __hash__(self) -> int:
        return hash(self._key())

    def __repr__(self) -> str:
        if self._empty:
            return "<Range empty>"
        return (
            f"<Range {'[' if self._lower_inc else '('}{self._lower!r}, "
            f"{self._upper!r}{']' if self._upper_inc else ')'}>"
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (
            _rebuild_range,
            (self._lower, self._upper, self._lower_inc, self._upper_inc, self._empty),
        )


def _rebuild_range(
    lower: Any, upper: Any, lower_inc: bool, upper_inc: bool, empty: bool
) -> Range:
    return Range(lower, upper, lower_inc=lower_inc, upper_inc=upper_inc, empty=empty)


_TIMESTAMP = re.compile(
    r"(\d{4,})-(\d\d)-(\d\d)"
    r"(?: (\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?)?"
    r"(?:([+-])(\d\d)(?::(\d\d)(?::(\d\d))?)?)?"
)


def _parse_date(text: str) -> datetime.date:
    if text == "infinity":
        return datetime.date.max
    if text == "-infinity":
        return datetime.date.min
    return datetime.date.fromisoformat(text)


def _parse_timestamp(text: str) -> datetime.datetime:
    if text == "infinity":
        return datetime.datetime.max
    if text == "-infinity":
        return datetime.datetime.min
    match = _TIMESTAMP.fullmatch(text)
    if match is None:
        raise ValueError(f"invalid timestamp in a range: {text!r}")
    year, month, day, hour, minute, second, fraction, sign, oh, om, os_ = match.groups()
    value = datetime.datetime(
        int(year),
        int(month),
        int(day),
        int(hour or 0),
        int(minute or 0),
        int(second or 0),
        int((fraction or "").ljust(6, "0")),
    )
    if sign is None:
        return value
    offset = datetime.timedelta(
        hours=int(oh), minutes=int(om or 0), seconds=int(os_ or 0)
    )
    zone = datetime.timezone(-offset if sign == "-" else offset)
    return value.replace(tzinfo=zone).astimezone(datetime.timezone.utc)


def _scan_element(text: str, i: int) -> tuple[str | None, int]:
    """Read one bound starting at ``i`` with the server's rules: ``\\`` escapes
    the next character, ``"`` toggles a quoted run in which ``""`` is a quote.
    Returns ``None`` for an absent (infinite) bound."""
    chars: list[str] = []
    quoted = in_quote = False
    n = len(text)
    while i < n:
        c = text[i]
        if c == "\\":
            chars.append(text[i + 1])
            i += 2
            continue
        if c == '"':
            quoted = True
            if not in_quote:
                in_quote = True
            elif text[i + 1 : i + 2] == '"':
                chars.append('"')
                i += 1
            else:
                in_quote = False
        elif not in_quote and c in ",)]":
            break
        else:
            chars.append(c)
        i += 1
    if not chars and not quoted:
        return None, i
    return "".join(chars), i


def _scan_range(text: str, i: int, parse: Callable[[str], Any]) -> tuple[Range, int]:
    if text.startswith("empty", i):
        return Range(empty=True), i + 5
    lower_inc = text[i] == "["
    lower, i = _scan_element(text, i + 1)
    if text[i] != ",":
        raise ValueError(f"malformed range literal: {text!r}")
    upper, i = _scan_element(text, i + 1)
    return (
        Range(
            None if lower is None else parse(lower),
            None if upper is None else parse(upper),
            lower_inc=lower_inc,
            upper_inc=text[i] == "]",
        ),
        i + 1,
    )


def _range_decoder(parse: Callable[[str], Any]) -> Callable[[str], Range]:
    return lambda text: _scan_range(text, 0, parse)[0]


def _multirange_decoder(parse: Callable[[str], Any]) -> Callable[[str], list[Range]]:
    def decode(text: str) -> list[Range]:
        result: list[Range] = []
        i = 1
        while text[i] != "}":
            value, i = _scan_range(text, i, parse)
            result.append(value)
            if text[i] == ",":
                i += 1
        return result

    return decode


# (range OID, range[] OID, multirange OID, multirange[] OID), element parser
_FAMILIES: tuple[tuple[tuple[int, int, int, int], Callable[[str], Any]], ...] = (
    ((3904, 3905, 4451, 6150), int),
    ((3926, 3927, 4536, 6157), int),
    ((3906, 3907, 4532, 6151), decimal.Decimal),
    ((3912, 3913, 4535, 6155), _parse_date),
    ((3908, 3909, 4533, 6152), _parse_timestamp),
    ((3910, 3911, 4534, 6153), _parse_timestamp),
)

# OID -> converter of the engine's text for a range or multirange column.
RANGE_DECODERS: dict[int, Callable[[str], Any]] = {}
# Array OID -> element OID, for arrays of ranges and of multiranges.
RANGE_ARRAY_ELEMENT_OID: dict[int, int] = {}
for (_range, _range_array, _multi, _multi_array), _parse in _FAMILIES:
    RANGE_DECODERS[_range] = _range_decoder(_parse)
    RANGE_DECODERS[_multi] = _multirange_decoder(_parse)
    RANGE_ARRAY_ELEMENT_OID[_range_array] = _range
    RANGE_ARRAY_ELEMENT_OID[_multi_array] = _multi

_QUOTE_NEEDED = re.compile(r'[\s"\\,()\[\]{}]|^$')


def _format_element(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime.datetime):
        if value == datetime.datetime.max:
            return "infinity"
        if value == datetime.datetime.min:
            return "-infinity"
        text = value.isoformat()
    elif isinstance(value, datetime.date):
        if value == datetime.date.max:
            return "infinity"
        if value == datetime.date.min:
            return "-infinity"
        text = value.isoformat()
    else:
        text = str(value)
    if _QUOTE_NEEDED.search(text):
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return text


def range_to_text(value: Range) -> str:
    """The literal the server parses for ``value`` (``[1,5)``, ``empty``)."""
    if value.isempty:
        return "empty"
    return (
        f"{'[' if value.lower_inc else '('}{_format_element(value.lower)},"
        f"{_format_element(value.upper)}{']' if value.upper_inc else ')'}"
    )


def multirange_to_text(values: Iterable[Range]) -> str:
    """The literal the server parses for a multirange of ``values``."""
    return "{" + ",".join(map(range_to_text, values)) + "}"
