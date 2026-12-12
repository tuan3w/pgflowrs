"""The frozen canonical serializer: SQLAlchemy/asyncpg row values -> canonical JSON bytes.

This is the oracle's output contract. It is NOT a hand-written description of
SQLAlchemy's behavior: the values come from SQLAlchemy running live against
PostgreSQL, and this module only converts each value the way a typical
pydantic-serialising stack does (`model_dump(mode="json")` semantics). The Rust
port must match these bytes exactly.

Rules, pinned empirically against pydantic 2.14.4:
  - UUID            -> lowercase hyphenated str
  - datetime (UTC)  -> 'YYYY-MM-DDTHH:MM:SS' + '.ffffff' (omitted when micro == 0) + 'Z'
  - datetime (off)  -> same + '+HH:MM' / '-HH:MM'
  - datetime naive  -> same, no suffix
  - date            -> 'YYYY-MM-DD'
  - time            -> 'HH:MM:SS' + '.ffffff' (omitted when micro == 0), no tz ever (naive column)
  - float           -> shortest round-trip (repr), Python float formatting
  - Decimal         -> float (the models declare float for Numeric), then float rule
  - bool            -> true / false
  - int             -> decimal
  - str             -> verbatim
  - None            -> null
  - dict/list       -> recursive; dict keys keep driver order (json preserves insertion
                       order, jsonb is sorted by PostgreSQL at storage time)
  - jsonb/json      -> asyncpg hands back a str; decode with json.loads, then recurse
                       (this reproduces the driver's own decode, including jsonb's
                       key sorting and big-int handling)
"""

from __future__ import annotations

import datetime
import decimal
import json
import uuid


def canon(value):
    """One value -> a JSON-able Python value (str/int/float/bool/None/dict/list)."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, datetime.datetime):
        return _fmt_datetime(value)
    if isinstance(value, datetime.date):
        return _fmt_date(value)
    if isinstance(value, datetime.time):
        return _fmt_time(value)
    if isinstance(value, decimal.Decimal):
        return _fmt_float(float(value))
    if isinstance(value, float):
        return _fmt_float(value)
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        return {k: canon(v) for k, v in value.items()}
    if isinstance(value, list):
        return [canon(v) for v in value]
    if isinstance(value, tuple):
        return [canon(v) for v in value]
    raise TypeError(f"cannot canonicalize {type(value).__name__}: {value!r}")


def _fmt_float(f: float) -> float:
    """Python's shortest round-trip float. Returned as a float so json.dumps
    applies the same repr an orjson/pydantic path applies."""
    return f


def _fmt_datetime(dt: datetime.datetime) -> str:
    s = dt.isoformat()
    # isoformat: microsecond omitted when 0; offset '+HH:MM' when tz-aware, none when naive.
    # pydantic renders UTC as 'Z'; other offsets keep '+HH:MM'.
    if dt.tzinfo is not None:
        off = dt.utcoffset()
        if off == datetime.timedelta(0):
            s = s[:-6] + "Z"
    return s


def _fmt_date(d: datetime.date) -> str:
    return d.isoformat()


def _fmt_time(t: datetime.time) -> str:
    return t.isoformat()


def decode_json_cell(raw):
    """A jsonb/json column value as the driver handed it back.

    asyncpg decodes jsonb/json to a str (verified). The oracle passes that str
    through json.loads and re-encodes canonically; the port must do the same.
    jsonb keys arrive already sorted by PostgreSQL; json keeps insertion order.
    """
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):  # SQLAlchemy may hand back a decoded value
        return canon(raw)
    return canon(json.loads(raw))


def canonical_bytes(value) -> bytes:
    """The frozen output format: compact JSON, keys in driver/declaration order,
    values per canon(). This is what both the oracle and the port must produce."""
    return json.dumps(canon(value), separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )


def canonical_bytes_pretty(value) -> bytes:
    """Same, for human-readable scenario fixtures (expected outputs are compared
    canonical_bytes-to-canonical_bytes, never the pretty form)."""
    return json.dumps(canon(value), separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
