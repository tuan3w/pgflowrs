"""``dbapi._dump_params``: the C encoder reused across calls and the fast library for flat finite values.

Both are optimisations of the standard encoder: a parameter list must encode to the same JSON, fail the
same way, and take the standard path for anything the fast library might render differently.
"""

from __future__ import annotations

import datetime
import decimal
import enum
import json
import math
import uuid

import pytest

from pgflowrs import dbapi
from pgflowrs.dbapi import InterfaceError, Range


def reference(values) -> bytes:
    """The standard encoder, as every call took it before the shortcuts."""
    values = list(values)
    try:
        return dbapi._dumps(values).encode("utf-8")
    except ValueError:
        return dbapi._dumps_with_non_finite(values).encode("utf-8")


class Colour(enum.Enum):
    RED = "red"


class Text(str):
    pass


UTC = datetime.timezone.utc

CASES = {
    "scalars": [1, -2, 0, 2**63 - 1, True, False, None, 1.5, -0.0, 1e22, 1e-7, "x", ""],
    "text": ['q"u\\o\nté 😀', "\u2028\u0000", "a" * 1000],
    "temporal": [
        datetime.datetime(2024, 3, 4, 5, 6, 7, 80901),
        datetime.datetime(2024, 3, 4, 5, 6, tzinfo=UTC),
        datetime.datetime(2024, 3, 4, 5, 6, tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30))),
        datetime.date(2024, 3, 4),
        datetime.time(12, 34, 56, 700000),
        datetime.timedelta(days=1, hours=2),
    ],
    "uuid decimal bytes": [uuid.UUID(int=5), decimal.Decimal("-1.50"), decimal.Decimal("NaN"), b"\x01\x02"],
    "non finite": [float("nan"), float("inf"), -math.inf, 1.0],
    "past 64 bits": [2**70, -(2**70), 1],
    "lone surrogate": ["a\ud800b"],
    "containers": [[1, 2.5, None], {"a": [1, {"b": "c"}]}, (1, 2)],
    "container with nan": [[float("nan")], {"k": float("inf")}],
    "range": [Range(1, 5)],
    "empty": [],
}


@pytest.mark.parametrize("name", CASES)
def test_dump_params_encodes_what_the_standard_encoder_encodes(name: str) -> None:
    values = CASES[name]
    assert json.loads(dbapi._dump_params(values)) == json.loads(reference(values))


@pytest.mark.parametrize("name", CASES)
def test_dump_params_accepts_a_tuple_and_any_sequence(name: str) -> None:
    values = CASES[name]
    expected = json.loads(reference(values))
    assert json.loads(dbapi._dump_params(tuple(values))) == expected


@pytest.mark.parametrize("value", [Colour.RED, Text("x"), object(), {1, 2}, complex(1, 2)])
def test_a_value_that_cannot_bind_fails_the_same_way_on_every_path(value) -> None:
    """An Enum or a str subclass must not bind just because the fast library is installed."""
    try:
        expected = reference([1, value])
    except Exception as exc:  # noqa: BLE001
        with pytest.raises(type(exc)):
            dbapi._dump_params([1, value])
    else:
        assert json.loads(dbapi._dump_params([1, value])) == json.loads(expected)


def test_a_failing_default_is_an_interface_error() -> None:
    with pytest.raises(InterfaceError):
        dbapi._dump_params([object()])


def test_the_c_encoder_is_built_and_agrees_with_the_standard_one() -> None:
    encode = dbapi._encode_chunks
    if encode is None:
        pytest.skip("this interpreter has no usable C JSON encoder")
    for name, values in CASES.items():
        try:
            expected = dbapi._dumps(values)
        except ValueError:
            with pytest.raises(ValueError):
                "".join(encode(values, 0))
            continue
        assert "".join(encode(values, 0)) == expected, name


@pytest.fixture
def with_fast_library(monkeypatch: pytest.MonkeyPatch):
    fast = pytest.importorskip("meteorjson")
    monkeypatch.setattr(dbapi, "_orjson_dumps", fast.dumps)
    return fast


@pytest.mark.parametrize("name", CASES)
def test_the_fast_library_path_encodes_what_the_standard_encoder_encodes(with_fast_library, name: str) -> None:
    values = CASES[name]
    assert json.loads(dbapi._dump_params(values)) == json.loads(reference(values))


def test_the_fast_library_is_not_asked_about_values_it_might_render_differently(with_fast_library) -> None:
    assert dbapi._orjson_can_encode([1, "a", None, datetime.date(2024, 1, 1), uuid.UUID(int=1)])
    assert not dbapi._orjson_can_encode([Colour.RED])  # orjson would bind an Enum as its value
    assert not dbapi._orjson_can_encode([Text("x")])
    assert not dbapi._orjson_can_encode([float("nan")])  # orjson writes null
    assert not dbapi._orjson_can_encode([[1]])  # a container may hold a NaN
    # and the call that follows still yields the text the engine reads
    assert json.loads(dbapi._dump_params([float("nan")])) == ["NaN"]


def test_a_circular_structure_is_still_a_value_error() -> None:
    """The reused C encoder keeps no markers: it recurses until Python stops it, and the standard path
    then reports the cycle as it always did."""
    cycle: list = []
    cycle.append(cycle)
    with pytest.raises(ValueError, match="[Cc]ircular"):
        dbapi._dump_params([1, cycle])
