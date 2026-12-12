"""The optional native record builder (``pgflowrs_native``, ``engine/pyext``).

The extension is opt-in and experimental: with ``PGFLOWRS_NATIVE`` unset (or ``0``) it is
never loaded. Run with it (``PGFLOWRS_NATIVE=1`` for the one inside the package, or
``PGFLOWRS_NATIVE=/path/to/pgflowrs_native.abi3.so``) and every test of the first and
second part runs; without it they are skipped and the last part checks that the package
behaves the same without it. The ORM and driver suites run in both modes
too: with the extension the facade's reads are built by it.

1. ``Decoder`` on hand-written replies: every kind of cell (values and exact types),
   both reply shapes, sizes around the row/column crossover, declined replies,
   exceptions raised by converters, reference counts, threads, record classes it must
   refuse, a differential over damaged and truncated replies against the pure-Python
   reading of the same bytes.
2. The same prepared statements through the driver in five modes (builder or not, rows
   or columns) over a table with every cell kind; every mode must return equal values of
   equal types.
3. ``PGFLOWRS_NATIVE`` and the availability check.
"""

from __future__ import annotations

import asyncio
import copy
import datetime
import decimal
import gc
import json
import math
import pathlib
import pickle
import random
import sys
import threading
import uuid
from collections import namedtuple
from typing import Any

import pytest
from native_support import SPECS, Record, convert, reference, same

from pgflowrs import _native

K = _native.K
needs_native = pytest.mark.skipif(
    not _native.available(),
    reason=f"pgflowrs_native is not available: {_native.unavailable_reason()}",
)

SIG = 7


def decoder(specs: list[tuple[int, Any, Any]] = SPECS, record: type = Record, sig: int = SIG) -> Any:
    return _native.Decoder(sig, record, specs)


def one(spec: tuple[int, Any, Any], cell: bytes, shape: str = "rows") -> Any:
    """The record the builder makes of one cell of a one-column result (``None``
    when it declined the reply)."""
    rec = namedtuple("One", "v")  # type: ignore[misc]
    body = b"[[" + cell + b"]]"
    key = b"rows" if shape == "rows" else b"cols"
    out = decoder([spec], rec).loads(b'{"sig":7,"' + key + b'":' + body + b',"rows_affected":1}')
    return None if out is None else out["records"][0].v


# -- 1. values and types ----------------------------------------------------------------

UUID_TEXT = "6ba7b8109dad11d180b400c04fd430c8"

CELLS: list[tuple[str, tuple[int, Any, Any], bytes, Any]] = [
    ("any int", SPECS[0], b"-9223372036854775808", -(2**63)),
    ("any max int64", SPECS[0], b"9223372036854775807", 2**63 - 1),
    ("any u64", SPECS[0], b"18446744073709551615", 2**64 - 1),
    ("any zero", SPECS[0], b"0", 0),
    ("any neg zero int", SPECS[0], b"-0", 0),
    ("any float", SPECS[0], b"1.5e300", 1.5e300),
    ("any neg zero float", SPECS[0], b"-0.0", -0.0),
    ("any float exp", SPECS[0], b"1E5", 1e5),
    ("any overflow float", SPECS[0], b"1e400", math.inf),
    ("any nan", SPECS[0], b"NaN", math.nan),
    ("any inf", SPECS[0], b"Infinity", math.inf),
    ("any -inf", SPECS[0], b"-Infinity", -math.inf),
    ("any true", SPECS[0], b"true", True),
    ("any false", SPECS[0], b"false", False),
    ("any null", SPECS[0], b"null", None),
    ("any text", SPECS[0], b'"caf\\u00e9 \\ud83d\\ude00 {\\"k\\": 1}"', 'café 😀 {"k": 1}'),
    ("any escapes", SPECS[0], b'"a\\"b\\\\c\\/d\\b\\f\\n\\r\\t\\u0000"', 'a"b\\c/d\x08\x0c\n\r\t\x00'),
    ("any raw utf8", SPECS[0], '"é✓😀"'.encode(), "é✓😀"),
    ("any nested", SPECS[0], b'{"k":[1,2.5,null,true,{"z":[]}],"e":{}}', {"k": [1, 2.5, None, True, {"z": []}], "e": {}}),
    ("any array", SPECS[0], b"[[1,2],[3,null]]", [[1, 2], [3, None]]),
    ("any spaces", SPECS[0], b' [ 1 , 2 ] ', [1, 2]),
    ("any duplicate keys", SPECS[0], b'{"a":1,"a":2}', {"a": 2}),
    ("uuid", SPECS[1], b'"' + UUID_TEXT.encode() + b'"', uuid.UUID(UUID_TEXT)),
    ("uuid upper", SPECS[1], b'"' + UUID_TEXT.upper().encode() + b'"', uuid.UUID(UUID_TEXT)),
    ("uuid zero", SPECS[1], b'"00000000000000000000000000000000"', uuid.UUID(int=0)),
    ("uuid max", SPECS[1], b'"ffffffffffffffffffffffffffffffff"', uuid.UUID(int=2**128 - 1)),
    ("uuid hyphens (fallback)", SPECS[1], b'"6ba7b810-9dad-11d1-80b4-00c04fd430c8"', uuid.UUID(UUID_TEXT)),
    ("decimal", SPECS[2], b'"10.50"', decimal.Decimal("10.50")),
    ("decimal nan", SPECS[2], b'"NaN"', decimal.Decimal("NaN")),
    ("decimal inf", SPECS[2], b'"Infinity"', decimal.Decimal("Infinity")),
    ("decimal -inf", SPECS[2], b'"-Infinity"', decimal.Decimal("-Infinity")),
    ("decimal tiny", SPECS[2], b'"1E-7"', decimal.Decimal("1E-7")),
    ("decimal long", SPECS[2], b'"' + b"9" * 60 + b'.' + b"1" * 40 + b'"', decimal.Decimal("9" * 60 + "." + "1" * 40)),
    ("decimal neg zero", SPECS[2], b'"-0.00"', decimal.Decimal("-0.00")),
    ("decimal number", SPECS[2], b"5", 5),
    ("date", SPECS[3], b'"2020-01-02"', datetime.date(2020, 1, 2)),
    ("date year 1", SPECS[3], b'"0001-01-01"', datetime.date(1, 1, 1)),
    ("date year 9999", SPECS[3], b'"9999-12-31"', datetime.date(9999, 12, 31)),
    ("date leap day", SPECS[3], b'"2024-02-29"', datetime.date(2024, 2, 29)),
    ("datetime", SPECS[4], b'"2024-01-27T19:55:50"', datetime.datetime(2024, 1, 27, 19, 55, 50)),
    ("datetime micro", SPECS[4], b'"2024-01-27T19:55:50.000001"', datetime.datetime(2024, 1, 27, 19, 55, 50, 1)),
    ("datetime milli", SPECS[4], b'"2024-01-27T19:55:50.5"', datetime.datetime(2024, 1, 27, 19, 55, 50, 500000)),
    ("datetime year 1", SPECS[4], b'"0001-01-01T00:00:00"', datetime.datetime(1, 1, 1)),
    ("datetime year 9999", SPECS[4], b'"9999-12-31T23:59:59.999999"', datetime.datetime(9999, 12, 31, 23, 59, 59, 999999)),
    ("datetime z", SPECS[4], b'"2024-01-27T19:55:50.5Z"', datetime.datetime(2024, 1, 27, 19, 55, 50, 500000, tzinfo=datetime.timezone.utc)),
    ("datetime +00:00", SPECS[4], b'"2024-01-27T19:55:50+00:00"', datetime.datetime(2024, 1, 27, 19, 55, 50, tzinfo=datetime.timezone.utc)),
    (
        "datetime +05:30",
        SPECS[4],
        b'"2024-01-27T19:55:50+05:30"',
        datetime.datetime(2024, 1, 27, 19, 55, 50, tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30))),
    ),
    (
        "datetime -03:30",
        SPECS[4],
        b'"2024-01-27T19:55:50-03:30"',
        datetime.datetime(2024, 1, 27, 19, 55, 50, tzinfo=datetime.timezone(-datetime.timedelta(hours=3, minutes=30))),
    ),
    ("time", SPECS[5], b'"08:23:52.000123"', datetime.time(8, 23, 52, 123)),
    ("time midnight", SPECS[5], b'"00:00:00"', datetime.time(0, 0, 0)),
    ("time end", SPECS[5], b'"23:59:59.999999"', datetime.time(23, 59, 59, 999999)),
    ("float int", SPECS[6], b"3", 3.0),
    ("float nan", SPECS[6], b"NaN", math.nan),
    ("float -0", SPECS[6], b"-0.0", -0.0),
    ("float -0 int", SPECS[6], b"-0", 0.0),
    ("float inf", SPECS[6], b"-Infinity", -math.inf),
    ("float big int", SPECS[6], b"9007199254740993", 9007199254740992.0),
    ("float max", SPECS[6], b"1.7976931348623157e308", 1.7976931348623157e308),
    ("float denormal", SPECS[6], b"5e-324", 5e-324),
    ("enum", SPECS[7], b'"alpha"', "ALPHA"),
    ("enum label with quote", SPECS[7], b'"od\\"d,\\\\ \\u00e9"', "ODD"),
    ("call", SPECS[8], b'"xyz"', 3),
]


@needs_native
@pytest.mark.parametrize("shape", ["rows", "cols"])
@pytest.mark.parametrize(("label", "spec", "cell", "want"), CELLS, ids=[c[0] for c in CELLS])
def test_each_kind_of_cell_has_python_value_and_type(label, spec, cell, want, shape):
    got = one(spec, cell, shape)
    assert got is not None or want is None, f"{label}: the builder declined"
    assert same(got, want) is None, same(got, want)


@needs_native
@pytest.mark.parametrize("shape", ["rows", "cols"])
def test_null_cells_of_every_kind(shape):
    for spec in SPECS:
        if spec[0] == K.CALL:  # a call converter sees None too (len(None) raises: declined)
            assert one(spec, b"null", shape) is None
            seen = one((K.CALL, lambda v: ("seen", v), None), b"null", shape)
            assert seen == ("seen", None)
            continue
        want = convert(spec, None)
        assert same(one(spec, b"null", shape), want) is None

@needs_native
def test_a_uuid_is_a_real_uuid():
    got = one(SPECS[1], b'"' + UUID_TEXT.encode() + b'"')
    want = uuid.UUID(UUID_TEXT)
    assert got.__class__ is uuid.UUID
    assert (got.int, got.is_safe, str(got), got.hex, got.bytes, got.version, got.fields) == (
        want.int,
        want.is_safe,
        str(want),
        want.hex,
        want.bytes,
        want.version,
        want.fields,
    )
    assert got == want and hash(got) == hash(want) and {got: 1}[want] == 1
    assert pickle.loads(pickle.dumps(got)) == want
    assert copy.deepcopy(got) == want
    assert repr(got) == repr(want)
    with pytest.raises(TypeError):
        got.int = 5  # immutable, like the real one


@needs_native
def test_datetimes_are_the_interpreters_own_types():
    got = one(SPECS[4], b'"2024-01-27T19:55:50.5Z"')
    assert got.__class__ is datetime.datetime and got.tzinfo is datetime.timezone.utc
    assert one(SPECS[3], b'"2020-01-02"').__class__ is datetime.date
    assert one(SPECS[5], b'"08:23:52"').__class__ is datetime.time
    # arithmetic, comparison with the Python-built ones, pickling
    base = datetime.datetime(2024, 1, 27, 19, 55, 50, 500000, tzinfo=datetime.timezone.utc)
    assert got - base == datetime.timedelta(0) and got == base and hash(got) == hash(base)
    assert pickle.loads(pickle.dumps(got)) == got


@needs_native
@pytest.mark.parametrize(
    ("spec", "cell"),
    [
        (SPECS[2], b'"not a number"'),
        (SPECS[3], b'"2020-13-01"'),
        (SPECS[3], b'"2023-02-29"'),
        (SPECS[3], b'"0000-01-01"'),
        (SPECS[3], b'"infinity"'),
        (SPECS[4], b'"infinity"'),
        (SPECS[4], b'"2024-01-27T25:00:00"'),
        (SPECS[4], b'"2024-01-27 19:55:50"'),
        (SPECS[4], b'"2024-01-27T19:55:50.1234567"'),
        (SPECS[5], b'"24:00:00"'),
        (SPECS[5], b'"08:23:52.1234567"'),
        (SPECS[6], b'"abc"'),
        (SPECS[7], b'"gamma"'),
        (SPECS[7], b"5"),
        (SPECS[1], b'"zz"'),
        (SPECS[0], b"1e"),
        (SPECS[0], b"--1"),
        (SPECS[0], b"1.2.3"),
        (SPECS[0], b"18446744073709551616"),
        (SPECS[0], b"-9223372036854775809"),
        (SPECS[0], b"123456789012345678901234567890"),
        (SPECS[0], b'"\\ud800"'),
        (SPECS[0], b'"\\udc00"'),
        (SPECS[0], b'"\\ud800\\u0041"'),
        (SPECS[0], b'"\\x41"'),
        (SPECS[0], b'"unterminated'),
        (SPECS[0], b'"\xff\xfe"'),
        (SPECS[0], b"nul"),
        (SPECS[0], b"tru"),
        (SPECS[0], b"{"),
        (SPECS[0], b'{"a"}'),
        (SPECS[0], b'{"a":1,}'),
        (SPECS[0], b"[1,]"),
        (SPECS[0], b"[1 2]"),
    ],
)
@pytest.mark.parametrize("shape", ["rows", "cols"])
def test_what_it_cannot_build_is_declined_without_an_exception(spec, cell, shape):
    # None = "parse it the Python way, which raises what it raises"; never an error here
    out = decoder([spec], namedtuple("One", "v")).loads(
        b'{"sig":7,"' + (b"rows" if shape == "rows" else b"cols") + b'":[[' + cell + b"]]}"
    )
    assert out is None or isinstance(out, dict)
    if out is not None:  # accepted: the Python route must read the same thing
        ref = reference(
            b'{"sig":7,"' + (b"rows" if shape == "rows" else b"cols") + b'":[[' + cell + b"]]}",
            7,
            [spec],
            namedtuple("One", "v"),
        )
        assert same(out["records"][0].v, ref["records"][0].v) is None


# -- both shapes, sizes ----------------------------------------------------------------

ROW_CELLS = [
    b"1",
    b'"' + UUID_TEXT.encode() + b'"',
    b'"10.50"',
    b'"2020-01-02"',
    b'"2024-01-27T19:55:50.5Z"',
    b'"08:23:52.000123"',
    b"3",
    b'"alpha"',
    b'"xy"',
]


def reply(rows: int, shape: str, extra: bytes = b"") -> bytes:
    """A reply of ``rows`` rows of ROW_CELLS (every other row's cells NULL, except the
    converted-by-call one) in the row or the columnar form."""
    cells = [ROW_CELLS if i % 2 == 0 else [b"null"] * 8 + [b'""'] for i in range(rows)]
    if shape == "rows":
        body = b"[" + b",".join(b"[" + b",".join(row) + b"]" for row in cells) + b"]"
        return b'{"sig":7,"rows":' + body + b',"rows_affected":' + str(rows).encode() + extra + b"}"
    columns = [b"[" + b",".join(row[k] for row in cells) + b"]" for k in range(9)]
    return b'{"sig":7,"cols":[' + b",".join(columns) + b'],"rows_affected":' + str(rows).encode() + extra + b"}"


@needs_native
@pytest.mark.parametrize("rows", [0, 1, 2, 5, 6, 7, 8, 99, 100, 1000])
def test_both_shapes_give_the_python_routes_records(rows):
    results = {}
    for shape in ("rows", "cols"):
        raw = reply(rows, shape)
        out = decoder().loads(raw)
        assert out is not None, (rows, shape)
        assert set(out) == {"sig", "records", "rows_affected"}
        ref = reference(raw, SIG, SPECS, Record)
        assert same(out, ref) is None, (rows, shape, same(out, ref))
        assert len(out["records"]) == rows
        assert all(type(r) is Record for r in out["records"])
        results[shape] = out["records"]
    assert same(results["rows"], results["cols"]) is None


@needs_native
def test_other_keys_of_the_envelope_are_parsed_like_json_does():
    extra = b',"notices":[{"message":"caf\\u00e9"}],"x":{"a":[1,2.5,null]},"n":NaN'
    for shape in ("rows", "cols"):
        raw = reply(3, shape, extra)
        out = decoder().loads(raw)
        assert out is not None and len(out["records"]) == 3
        assert out["notices"] == [{"message": "café"}] and out["x"] == {"a": [1, 2.5, None]}
        assert math.isnan(out["n"]) and list(out)[:2] == ["sig", "records"]
        # a reply that carries its own ``columns`` before its rows is not built: the Python
        # route reads those columns first
        carried = raw.replace(b'{"sig":7,', b'{"sig":7,"columns":[{"name":"a","oid":23}],', 1)
        out = decoder().loads(carried)
        assert out is not None and "records" not in out and ("rows" in out or "cols" in out)
        assert same(out, json.loads(carried)) is None


@needs_native
def test_replies_of_another_shape_or_without_rows_pass_through():
    d = decoder()
    other = b'{"sig":8,"rows":[[1,2]],"rows_affected":1}'
    assert d.loads(other) == {"sig": 8, "rows": [[1, 2]], "rows_affected": 1}
    assert d.loads(b'{"sig":8,"cols":[[1],[2]]}') == {"sig": 8, "cols": [[1], [2]]}
    assert d.loads(b'{"rows_affected":3}') == {"rows_affected": 3}
    assert d.loads(b"{}") == {}
    assert d.loads(b'{"columns":[{"name":"a","oid":23}],"rows":[[1]]}') == {
        "columns": [{"name": "a", "oid": 23}],
        "rows": [[1]],
    }
    # the signature must come first (the engine writes it first): after the rows it is too late
    late = b'{"rows":[[1]],"sig":7}'
    assert d.loads(late) == {"rows": [[1]], "sig": 7}
    # a signature that is not the integer of the shape
    assert d.loads(b'{"sig":7.0,"rows":[[1]]}') == {"sig": 7.0, "rows": [[1]]}
    assert d.loads(b'{"sig":"7","rows":[[1]]}') == {"sig": "7", "rows": [[1]]}
    assert d.loads(b"[1,2]") == [1, 2]
    assert d.loads(b" 5 ") == 5


@needs_native
def test_signatures_beyond_64_bits_compare_exactly():
    big = (1 << 62) | (6 << 56) | 12345
    d = _native.Decoder(big, namedtuple("One", "v"), [(K.ANY, None, None)])
    out = d.loads(b'{"sig":%d,"rows":[[1]]}' % big)
    assert out is not None and out["records"][0].v == 1
    out = d.loads(b'{"sig":%d,"rows":[[1]]}' % (big + 1))
    assert out == {"sig": big + 1, "rows": [[1]]}


@needs_native
@pytest.mark.parametrize(
    "raw",
    [
        b'{"sig":7,"rows":[[1,2]]}',  # a row with too many cells
        b'{"sig":7,"rows":[[1]]}',  # too few
        b'{"sig":7,"rows":[[]]}',
        b'{"sig":7,"rows":[1]}',
        b'{"sig":7,"rows":{}}',
        b'{"sig":7,"rows":[[1],[2,3]]}',
        b'{"sig":7,"cols":[[1],[2]]}',  # too many columns
        b'{"sig":7,"cols":[]}',
        b'{"sig":7,"cols":[[1,2],[3]]}',  # ragged columns
        b'{"sig":7,"cols":[[1],[3,4]]}',
        b'{"sig":7,"cols":[[],[1]]}',
        b'{"sig":7,"cols":[[1],[]]}',
        b'{"sig":7,"cols":{}}',
        b'{"sig":7,"cols":[1,2]}',
        b'{"sig":7,"cols":[[1,2]',
        b'{"sig":7,"rows":[[1]]',
        b'{"sig":7,"rows":[[1]]}trailing',
        b'{"sig":7,"rows":[[1]]} {}',
        b"",
        b" ",
        b"{",
        b'{"sig"',
        b'{"sig":}',
        b'{"sig":7,}',
    ],
)
def test_a_damaged_reply_of_two_columns_is_declined(raw):
    record = namedtuple("Two", "a b")
    d = _native.Decoder(7, record, [(K.ANY, None, None), (K.ANY, None, None)])
    out = d.loads(raw)
    if out is not None:
        # only when it is, to the letter, what the Python route reads too
        assert same(out, reference(raw, 7, [(K.ANY, None, None)] * 2, record)) is None


@needs_native
def test_non_bytes_arguments_are_declined():
    d = decoder()
    for bad in (None, 1, "text", object(), [b"{}"], 1.5):
        assert d.loads(bad) is None


@needs_native
def test_bytes_like_arguments_are_read_in_place():
    raw = reply(3, "rows")
    want = reference(raw, SIG, SPECS, Record)
    for arg in (raw, bytearray(raw), memoryview(raw), memoryview(bytearray(raw))):
        assert same(decoder().loads(arg), want) is None
    # a non-contiguous view cannot be read as bytes
    assert decoder().loads(memoryview(raw)[::2]) is None


@needs_native
def test_deeply_nested_json_is_declined_not_a_stack_overflow():
    d = _native.Decoder(7, namedtuple("One", "v"), [(K.ANY, None, None)])
    for depth in (150, 199, 200, 201, 1000, 100_000, 1_000_000):
        cell = b"[" * depth + b"]" * depth
        out = d.loads(b'{"sig":7,"rows":[[' + cell + b"]]}")
        assert out is None or out["records"][0].v is not None
        out = d.loads(b'{"sig":7,"rows":[[' + b"[" * depth)
        assert out is None
        out = d.loads(b'{"x":' + b'{"a":' * depth + b"1" + b"}" * depth + b"}")
        assert out is None or isinstance(out, dict)


# -- the Python-side contract of a converter ------------------------------------------


@needs_native
def test_a_converter_that_raises_makes_the_builder_decline():
    def boom(_value):
        raise ValueError("no")

    d = _native.Decoder(7, namedtuple("One", "v"), [(K.CALL, boom, None)])
    assert d.loads(b'{"sig":7,"rows":[[1]]}') is None
    assert d.loads(b'{"sig":7,"cols":[[1,2]]}') is None
    d = _native.Decoder(7, namedtuple("One", "v"), [(K.DECIMAL, decimal.Decimal, None)])
    assert d.loads(b'{"sig":7,"rows":[["nope"]]}') is None


@needs_native
@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit, GeneratorExit, asyncio.CancelledError])
@pytest.mark.parametrize("shape", ["rows", "cols"])
def test_a_base_exception_in_a_converter_propagates(error, shape):
    # swallowing a KeyboardInterrupt would lose the signal for good
    def boom(_value):
        raise error

    d = _native.Decoder(7, namedtuple("One", "v"), [(K.CALL, boom, None)])
    with pytest.raises(error):
        d.loads(b'{"sig":7,"' + shape.encode() + b'":[[1]]}')
    # and the next call is clean
    assert _native.Decoder(7, namedtuple("One", "v"), [(K.ANY, None, None)]).loads(b'{"sig":7,"rows":[[1]]}')


@needs_native
def test_a_converter_may_reenter_the_decoder_and_the_interpreter():
    inner = namedtuple("In", "a")
    d_in = _native.Decoder(1, inner, [(K.ANY, None, None)])

    def nested(value):
        out = d_in.loads(b'{"sig":1,"rows":[[%d]]}' % value)
        gc.collect()
        return out["records"][0].a * 2

    d = _native.Decoder(7, namedtuple("One", "v"), [(K.CALL, nested, None)])
    out = d.loads(b'{"sig":7,"rows":[[1],[2],[3]]}')
    assert [r.v for r in out["records"]] == [2, 4, 6]


@needs_native
def test_a_converter_that_collects_garbage_or_allocates_a_lot():
    junk = []

    def busy(value):
        junk.append([[i] for i in range(200)])
        gc.collect()
        return value

    d = _native.Decoder(7, namedtuple("Two", "a b"), [(K.CALL, busy, None), (K.ANY, None, None)])
    rows = b",".join(b"[%d,[%d]]" % (i, i) for i in range(300))
    out = d.loads(b'{"sig":7,"rows":[' + rows + b"]}")
    assert [tuple(r) for r in out["records"]] == [(i, [i]) for i in range(300)]
    columns = b'{"sig":7,"cols":[[' + b",".join(b"%d" % i for i in range(300)) + b"],[" + b",".join(b"[%d]" % i for i in range(300)) + b"]]}"
    out = d.loads(columns)
    assert [tuple(r) for r in out["records"]] == [(i, [i]) for i in range(300)]


# -- reference counts ------------------------------------------------------------------


@needs_native
@pytest.mark.parametrize(
    "raw",
    [
        b'{"sig":3,"rows":[[1,2],[3,4],[5,6]]}',
        b'{"sig":3,"cols":[[1,3,5],[2,4,6]]}',
        # every way to fail after some cells were made (and some records)
        b'{"sig":3,"rows":[[1,2],[3,4],[5,6],[7]]}',
        b'{"sig":3,"rows":[[1,2],[3,4],[5,6],[7,8,9]]}',
        b'{"sig":3,"rows":[[1,2],[3,4],[5,6],[7,x]]}',
        b'{"sig":3,"rows":[[1,2],[3,4],[5,6],[7,"\\ud800"]]}',
        b'{"sig":3,"rows":[[1,2],[3,4],[5,6],[7,8]',
        b'{"sig":3,"cols":[[1,3,5],[2,4]]}',
        b'{"sig":3,"cols":[[1,3,5],[2,4,6,7]]}',
        b'{"sig":3,"cols":[[1,3,5],[2,4,x]]}',
        b'{"sig":3,"cols":[[1,3,5],[2,4,6]],}',
        b'{"sig":3,"cols":[[1,3,5],[2,4,6]],"x":[1,2',
        b'{"sig":3,"cols":[[1,3,5],[2,4,6],[7,8,9]]}',
        b'{"sig":3,"cols":[[1,3,5],[2,4,6]]} extra',
    ],
)
def test_every_path_holds_exactly_the_references_it_made(raw):
    token = object()
    record = namedtuple("Refs", "a b")  # type: ignore[misc]
    d = _native.Decoder(3, record, [(K.CALL, lambda _: token, None), (K.ANY, None, None)])
    none_before = sys.getrefcount(None)
    before = sys.getrefcount(token)
    for _ in range(5):
        out = d.loads(raw)
        if out is not None:
            assert sys.getrefcount(token) >= before
        del out
        gc.collect()
        assert sys.getrefcount(token) == before, raw
    assert abs(sys.getrefcount(None) - none_before) < 50


@needs_native
def test_a_record_survives_its_decoder_and_the_envelope():
    token = object()
    before = sys.getrefcount(token)
    d = _native.Decoder(1, namedtuple("R", "a"), [(K.CALL, lambda _: token, None)])
    out = d.loads(b'{"sig":1,"rows":[[1],[2]]}')
    records = out["records"]
    del out, d
    gc.collect()
    assert [r.a for r in records] == [token, token]
    assert sys.getrefcount(token) == before + 2
    del records
    gc.collect()
    assert sys.getrefcount(token) == before


@needs_native
def test_records_behave_as_the_namedtuples_they_are():
    out = decoder().loads(reply(3, "rows"))
    built = out["records"]
    made = [Record(*(convert(spec, c) for spec, c in zip(SPECS, json.loads(b"[" + b",".join(row) + b"]")))) for row in
            ([ROW_CELLS[0], ROW_CELLS[1], ROW_CELLS[2], ROW_CELLS[3], ROW_CELLS[4], ROW_CELLS[5], ROW_CELLS[6], ROW_CELLS[7], ROW_CELLS[8]],)]
    rec = built[0]
    assert type(rec) is Record and isinstance(rec, tuple) and len(rec) == 9
    assert rec == made[0] and hash(rec) == hash(made[0]) and repr(rec) == repr(made[0])
    assert rec._asdict() == made[0]._asdict()
    assert rec._replace(any=5).any == 5 and rec.any == 1
    assert rec[-1] == 2 and rec[2:4] == made[0][2:4] and list(reversed(rec)) == list(reversed(made[0]))
    assert pickle.loads(pickle.dumps(rec)) == rec
    assert copy.copy(rec) == rec and copy.deepcopy(rec) == rec
    assert sys.getsizeof(rec) == sys.getsizeof(made[0])
    assert rec in {rec: 1} and {rec: 1}[made[0]] == 1
    assert (rec.any, *rec[1:]) == tuple(rec)
    assert min([built[1], built[0]], key=lambda r: r.any is None) is built[0]
    # the collector walks them (and what they hold) without trouble
    assert any(rec in gc.get_referrers(rec.decimal) for _ in range(1))
    assert gc.is_tracked(rec) == gc.is_tracked(made[0])
    del built
    gc.collect()


@needs_native
def test_a_record_class_must_be_a_plain_tuple_subclass():
    specs = [(K.ANY, None, None)]

    class WithDict(tuple):
        pass

    class NotATuple:
        pass

    good = namedtuple("Good", "v")  # type: ignore[misc]

    class Sub(good):  # type: ignore[valid-type,misc]
        __slots__ = ()

    for bad in (WithDict, NotATuple, object, list, int, 5, None, "Good", (), good(1)):
        with pytest.raises(TypeError):
            _native.Decoder(1, bad, specs)
    d = _native.Decoder(1, Sub, specs)
    assert type(d.loads(b'{"sig":1,"rows":[[1]]}')["records"][0]) is Sub
    assert d.loads(b'{"sig":1,"cols":[[1]]}')["records"][0] == good(1)


@needs_native
def test_a_decoder_refuses_bad_specs():
    rec = namedtuple("One", "v")
    with pytest.raises(ValueError):
        _native.Decoder(1, rec, [(K.ENUM, None, None)])
    with pytest.raises(TypeError):
        _native.Decoder(1, rec, [(K.ENUM, [1, 2], None)])
    with pytest.raises((TypeError, ValueError)):
        _native.Decoder(1, rec, [(K.ANY,)])
    with pytest.raises(TypeError):
        _native.Decoder("1", rec, [(K.ANY, None, None)])
    with pytest.raises((TypeError, OverflowError)):
        _native.Decoder(1, rec, [(300, None, None)])
    # an unknown kind or one missing its converter never matches: the reply is declined
    for spec in ((99, None, None), (K.DECIMAL, None, None), (K.CALL, None, None), (K.UUID, None, None)):
        d = _native.Decoder(1, rec, [spec])
        assert d.loads(b'{"sig":1,"rows":[["abc"]]}') is None


@needs_native
def test_an_enum_with_a_none_label_and_non_string_keys_never_matches_them():
    d = _native.Decoder(1, namedtuple("E", "v"), [(K.ENUM, {None: "n", "a": "A", 5: "five"}, None)])
    assert d.loads(b'{"sig":1,"rows":[["a"]]}')["records"][0].v == "A"
    assert d.loads(b'{"sig":1,"rows":[["5"]]}') is None
    assert d.loads(b'{"sig":1,"rows":[["null"]]}') is None
    assert d.loads(b'{"sig":1,"rows":[[null]]}')["records"][0].v is None


# -- threads ---------------------------------------------------------------------------


@needs_native
def test_a_decoder_is_shared_by_threads():
    d = decoder()
    raws = [reply(n, shape) for n in (1, 7, 50, 300) for shape in ("rows", "cols")]
    wants = [reference(raw, SIG, SPECS, Record) for raw in raws]
    errors: list[str] = []

    def work(seed: int) -> None:
        rnd = random.Random(seed)
        for _ in range(60):
            i = rnd.randrange(len(raws))
            out = d.loads(raws[i])
            diff = same(out, wants[i]) if out is not None else "declined"
            if diff:
                errors.append(diff)

    threads = [threading.Thread(target=work, args=(s,)) for s in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors[:3]


@needs_native
def test_converters_that_release_the_gil_interleave_safely():
    import time

    def slow(value):
        time.sleep(0.0002)
        return value

    d = _native.Decoder(1, namedtuple("S", "a b"), [(K.CALL, slow, None), (K.ANY, None, None)])
    out: dict[int, Any] = {}

    def work(k: int) -> None:
        rows = b",".join(b"[%d,%d]" % (k * 1000 + i, i) for i in range(40))
        out[k] = d.loads(b'{"sig":1,"rows":[' + rows + b"]}")

    threads = [threading.Thread(target=work, args=(k,)) for k in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for k in range(8):
        assert [tuple(r) for r in out[k]["records"]] == [(k * 1000 + i, i) for i in range(40)]


# -- untrusted sizes -------------------------------------------------------------------


@needs_native
def test_a_big_reply_is_built_and_freed():
    n = 200_000
    raw = b'{"sig":1,"rows":[' + b",".join([b"[1,2]"] * n) + b"]}"
    d = _native.Decoder(1, namedtuple("T", "a b"), [(K.ANY, None, None)] * 2)
    out = d.loads(raw)
    assert len(out["records"]) == n and out["records"][-1] == (1, 2)
    cols = b'{"sig":1,"cols":[[' + b",".join([b"1"] * n) + b"],[" + b",".join([b"2"] * n) + b"]]}"
    out = d.loads(cols)
    assert len(out["records"]) == n and out["records"][n // 2] == (1, 2)


@needs_native
def test_a_columnar_reply_of_many_columns_and_one_long_column_is_declined_cheaply():
    # the first column claims 100k cells; there is nothing behind it for the other 999
    ncols = 1000
    rec = namedtuple("Wide", [f"c{i}" for i in range(ncols)])
    d = _native.Decoder(1, rec, [(K.ANY, None, None)] * ncols)
    raw = b'{"sig":1,"cols":[[' + b",".join([b"1"] * 100_000) + b"]}"
    assert d.loads(raw) is None


# -- damaged replies: the builder never accepts what the Python route would not read ----


def _bases() -> list[tuple[bytes, list[tuple[int, Any, Any]], type]]:
    one_spec = [(K.ANY, None, None)]
    return [
        (reply(3, "rows", b',"notices":[{"message":"x"}]'), SPECS, Record),
        (reply(4, "cols"), SPECS, Record),
        (b'{"sig":7,"rows":[[{"a":[1,2.5,"x\\n"]}]],"rows_affected":1}', one_spec, namedtuple("One", "v")),
        (b'{"sig":7,"cols":[[[1,[2]],null,"s"]]}', one_spec, namedtuple("One", "v")),
    ]


def _mutate(rnd: random.Random, raw: bytes) -> bytes:
    data = bytearray(raw)
    for _ in range(rnd.choice((1, 1, 1, 2, 3))):
        kind = rnd.randrange(7)
        if not data:
            break
        pos = rnd.randrange(len(data))
        if kind == 0:
            data[pos] = rnd.randrange(256)
        elif kind == 1:
            del data[pos]
        elif kind == 2:
            data.insert(pos, rnd.choice(b'[]{}",:\\ 0123456789.eE+-tfnNI'))
        elif kind == 3:
            data = data[:pos]
        elif kind == 4:
            end = min(len(data), pos + rnd.randrange(1, 12))
            data[pos:end] = data[pos:end][::-1]
        elif kind == 5:
            data[pos:pos] = rnd.choice((b"[", b"]", b",null", b",1", b'"\\u12"', b"\xff", b"\x00", b"1e999", b"NaN"))
        else:
            end = min(len(data), pos + rnd.randrange(1, 40))
            data[pos:pos] = data[pos:end]
    return bytes(data)


def _check_against_python(raw: bytes, sig: int, specs: list, record: type, d: Any) -> None:
    out = d.loads(raw)
    if out is None:
        return
    try:
        ref = reference(raw, sig, specs, record)
    except Exception as error:  # noqa: BLE001
        pytest.fail(f"the builder accepted what the Python route rejects ({error!r}): {raw!r}")
    if isinstance(out, dict) and "records" not in out and ("rows" in out or "cols" in out):
        ref = json.loads(raw)  # not built: the reply as plain JSON
    diff = same(out, ref)
    assert diff is None, f"{diff}: {raw!r}"


@needs_native
@pytest.mark.parametrize("base", range(4))
def test_truncated_replies_never_crash_and_never_disagree(base):
    raw, specs, record = _bases()[base]
    d = _native.Decoder(7, record, specs)
    for cut in range(len(raw) + 1):
        _check_against_python(raw[:cut], 7, specs, record, d)
        _check_against_python(raw[cut:], 7, specs, record, d)


@needs_native
@pytest.mark.parametrize("seed", range(8))
def test_mutated_replies_never_crash_and_never_disagree(seed):
    rnd = random.Random(f"native-mutation-{seed}")
    for raw, specs, record in _bases():
        d = _native.Decoder(7, record, specs)
        for _ in range(2500):
            _check_against_python(_mutate(rnd, raw), 7, specs, record, d)


@needs_native
def test_random_json_values_in_any_cell_match_json_loads():
    rnd = random.Random("native-values")
    d = _native.Decoder(7, namedtuple("One", "v"), [(K.ANY, None, None)])

    def value(depth=0):
        kind = rnd.randrange(9 if depth < 4 else 6)
        if kind == 0:
            return rnd.choice([0, 1, -1, 2**31, -(2**31), 2**53 + 1, 2**63 - 1, -(2**63), 2**64 - 1, 7, 10**18])
        if kind == 1:
            return rnd.choice([0.0, -0.0, 1.5, 1e-9, 1e300, 5e-324, 0.1, 123456.789, -2.5e-10])
        if kind == 2:
            return "".join(rnd.choice('abc "\\\n\té✓😀\x00\x1f/') for _ in range(rnd.randrange(8)))
        if kind == 3:
            return rnd.choice([True, False, None])
        if kind == 4:
            return rnd.choice([math.nan, math.inf, -math.inf])
        if kind == 5:
            return ""
        if kind == 6:
            return [value(depth + 1) for _ in range(rnd.randrange(4))]
        if kind == 7:
            return {f"k{rnd.randrange(3)}": value(depth + 1) for _ in range(rnd.randrange(4))}
        return [[value(depth + 1)], []]

    for _ in range(3000):
        v = value()
        text = json.dumps(v, ensure_ascii=rnd.random() < 0.5).encode()
        raw = b'{"sig":7,"rows":[[' + text + b"]]}"
        out = d.loads(raw)
        want = json.loads(raw)["rows"][0][0]
        assert out is not None, raw
        assert same(out["records"][0].v, want) is None, raw


# -- the module-level state ------------------------------------------------------------


@needs_native
def test_init_is_idempotent_and_keeps_to_one_uuid_class():
    module = _native._module
    assert module.init(uuid.UUID, uuid.SafeUUID.unknown) is True
    assert module.init(uuid.UUID, uuid.SafeUUID.unknown) is True

    class Other(uuid.UUID):
        pass

    assert module.init(Other, uuid.SafeUUID.unknown) is False
    assert module.init(5, None) is False
    assert module.init(uuid.UUID, uuid.SafeUUID.safe) is False


def _probe(env: dict[str, str | None]) -> tuple[bool, str]:
    """``(available, reason)`` of a fresh interpreter with these ``PGFLOWRS_NATIVE`` settings
    (``None`` unsets it)."""
    import json
    import os
    import subprocess
    import sys

    child = {k: v for k, v in os.environ.items() if k != "PGFLOWRS_NATIVE"}
    child.update({k: v for k, v in env.items() if v is not None})
    child["PYTHONPATH"] = str(pathlib.Path(_native.__file__).resolve().parent.parent)
    code = (
        "import json, pgflowrs._native as n; "
        "print(json.dumps([n.available(), n.unavailable_reason(), n.enabled()]))"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], env=child, capture_output=True, text=True, check=True
    ).stdout
    available, reason, enabled = json.loads(out.strip().splitlines()[-1])
    return available, f"{reason}|{enabled}"


def test_the_extension_is_off_unless_asked_for():
    for setting in (None, "", "0", "off", "false", "no"):
        available, info = _probe({"PGFLOWRS_NATIVE": setting})
        assert available is False, setting
        assert info == "not enabled (opt in with PGFLOWRS_NATIVE=1)|False", (setting, info)


def test_the_packaged_extension_loads_with_one_and_a_path_loads_that_build():
    packaged = pathlib.Path(_native.__file__).parent / "pgflowrs_native.abi3.so"
    if not packaged.exists():
        pytest.skip("no extension is packaged in this tree")
    for setting in ("1", "auto", "on", str(packaged)):
        available, info = _probe({"PGFLOWRS_NATIVE": setting})
        assert info.endswith("|True"), (setting, info)
        if sys.implementation.name == "cpython":
            assert available, (setting, info)
    available, info = _probe({"PGFLOWRS_NATIVE": "/nonexistent/pgflowrs_native.so"})
    assert not available and "not importable" in info


def test_the_check_is_part_of_availability():
    assert isinstance(_native.available(), bool)
    assert (_native.unavailable_reason() == "") == _native.available()


# -- 2. through the driver, in five modes -------------------------------------------------

sa = pytest.importorskip("sqlalchemy")

import enum as _enum

from sqlalchemy import ARRAY, Enum, Uuid, bindparam, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

from pgflowrs import asyncapi, sqlalchemy_pgflowrs  # noqa: F401 - the import registers the dialect
from pgflowrs.prepared import _COLS_SHIFT, _COLUMNAR, PreparedQuery


class Base(DeclarativeBase):
    pass


class Mood(_enum.Enum):
    happy = "happy"
    sad = "sad"
    odd = 'od"d,\\ é'


def _labels(members: Any) -> list[str]:
    return [member.value for member in members]


class Cell(Base):
    __tablename__ = "nx_cell"
    id = mapped_column(sa.Integer, primary_key=True)
    small = mapped_column(sa.SmallInteger)
    big = mapped_column(sa.BigInteger)
    f8 = mapped_column(sa.Float)
    f4 = mapped_column(sa.REAL)
    num = mapped_column(sa.Numeric)
    num2 = mapped_column(sa.Numeric(12, 2))
    flag = mapped_column(sa.Boolean)
    word = mapped_column(sa.String)
    note = mapped_column(sa.Text)
    ident = mapped_column(Uuid)
    born = mapped_column(sa.Date)
    at = mapped_column(sa.DateTime)
    atz = mapped_column(sa.DateTime(timezone=True))
    clock = mapped_column(sa.Time)
    mood = mapped_column(Enum(Mood, name="nx_mood", values_callable=_labels))
    moods = mapped_column(ARRAY(Enum(Mood, name="nx_mood", create_type=False, values_callable=_labels)))
    doc = mapped_column(JSONB)
    ints = mapped_column(ARRAY(sa.Integer))
    ints2 = mapped_column(ARRAY(sa.Integer, dimensions=2))
    words = mapped_column(ARRAY(sa.String))
    floats = mapped_column(ARRAY(sa.Float))
    dates = mapped_column(ARRAY(sa.Date))
    raw = mapped_column(sa.LargeBinary)
    span = mapped_column(sa.Interval)


class Rare(Base):
    """Values the builder or the Python decoders may decline or raise on."""

    __tablename__ = "nx_rare"
    id = mapped_column(sa.Integer, primary_key=True)
    at = mapped_column(sa.DateTime)
    atz = mapped_column(sa.DateTime(timezone=True))
    born = mapped_column(sa.Date)
    doc = mapped_column(JSONB)
    num = mapped_column(sa.Numeric)


SPECIAL = [
    {"f8": "'NaN'", "f4": "'NaN'", "num": "'NaN'", "born": "'0001-01-01'", "at": "'0001-01-01 00:00:00'",
     "atz": "'0001-01-01 00:00:00+00'", "clock": "'00:00:00'"},
    {"f8": "'Infinity'", "f4": "'-Infinity'", "num": "'Infinity'", "born": "'9999-12-31'",
     "at": "'9999-12-31 23:59:59.999999'", "atz": "'9999-12-31 23:59:59.999999+00'", "clock": "'23:59:59.999999'"},
    {"f8": "'-Infinity'", "f4": "'Infinity'", "num": "'-Infinity'", "atz": "'2024-01-27 19:55:50.5+05:30'",
     "at": "'2024-01-27 19:55:50.000001'", "clock": "'08:23:52.000123'"},
    {"atz": "'2024-01-27 19:55:50-03:30'", "num": "'-0.000000000000000000001'", "num2": "'-0.00'",
     "f8": "'-0'", "born": "'2024-02-29'"},
    {"doc": "'{\"a\\\"b\\\\c\\u00e9\": \"line\\nbreak \\ud83d\\ude00 tab\\t\", \"n\": [1, 2.5, null, true, false]}'",
     "word": "E'quote\" back\\\\ new\\nline'", "note": "'caf\u00e9 \U0001f600 \u2713'"},
    {"doc": "'{\"big\": 123456789012345678901234567890, \"neg\": -9223372036854775808, \"u64\": 18446744073709551615, \"f\": 1.5e300, \"e\": []}'"},
    {"doc": "'[]'", "ints": "'{}'", "moods": "'{}'", "words": "'{}'", "floats": "'{}'"},
    {"doc": "'null'", "ints": "NULL", "moods": "'{happy,NULL,sad}'",
     "words": "'{\"a,b\",NULL,\"\\\"q\\\"\",\"\"}'", "floats": "'{NaN,Infinity,-Infinity,1.5,NULL}'"},
    {"ints2": "'{{1,2},{3,NULL}}'", "moods": "'{\"od\\\"d,\\\\ \u00e9\",happy}'",
     "dates": "'{0001-01-01,9999-12-31,NULL}'", "ints": "'{-2147483648,2147483647}'"},
    {"big": "-9223372036854775808", "small": "-32768", "raw": "'\\x00ff10'",
     "span": "'1 year 2 mons 3 days 04:05:06.789'"},
    {"big": "9223372036854775807", "small": "32767", "raw": "''", "flag": "false"},
]
SIZES = (0, 1, 2, 5, 6, 7, 8, 20, 100, 120)
MODES = ("py-rows", "py-cols", "nat-rows", "nat-cols", "nat-6")


@pytest.fixture(scope="module")
def nx_schema(dsn):
    engine = sa.create_engine(dsn.replace("postgresql://", "postgresql+pgflowrs://", 1))
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS nx_cell, nx_rare"))
        conn.execute(text("DROP TYPE IF EXISTS nx_mood CASCADE"))
    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        for i, special in enumerate(SPECIAL, start=1):
            names = ["id", *special]
            conn.execute(
                text(f"INSERT INTO nx_cell ({', '.join(names)}) VALUES ({i}, " + ", ".join(special.values()) + ")")
            )
        conn.execute(
            text(
                """
            INSERT INTO nx_cell
              (id, small, big, f8, f4, num, num2, flag, word, note, ident, born, at, atz, clock,
               mood, moods, doc, ints, ints2, words, floats, dates, raw, span)
            SELECT g, (g % 100)::smallint, g * 1000003::bigint, g / 7.0, (g / 3.0)::real,
                   g * 1.0001, g / 4.0,
                   CASE WHEN g % 5 = 0 THEN NULL ELSE g % 2 = 0 END,
                   'w' || (g % 13), CASE WHEN g % 4 = 0 THEN NULL ELSE 'note ' || g END,
                   CASE WHEN g % 6 = 0 THEN NULL ELSE md5(g::text)::uuid END,
                   date '2020-01-01' + g, timestamp '2024-01-01' + g * interval '1 second 7 microseconds',
                   timestamptz '2024-01-01 00:00:00+00' + g * interval '1 hour 3 microseconds',
                   time '00:00:00' + g * interval '1 second 5 microseconds',
                   CASE g % 4 WHEN 0 THEN NULL WHEN 1 THEN 'happy' WHEN 2 THEN 'sad' ELSE E'od"d,\\\\ \u00e9' END::nx_mood,
                   CASE WHEN g % 3 = 0 THEN NULL ELSE ARRAY['happy','sad']::nx_mood[] END,
                   CASE WHEN g % 5 = 0 THEN NULL ELSE jsonb_build_object('i', g, 't', 'x' || g, 'n', NULL) END,
                   CASE WHEN g % 7 = 0 THEN NULL ELSE ARRAY[g, g + 1] END,
                   CASE WHEN g % 9 = 0 THEN NULL ELSE ARRAY[[g, 1], [2, g]] END,
                   CASE WHEN g % 8 = 0 THEN NULL ELSE ARRAY['a' || g, NULL, 'b'] END,
                   ARRAY[g / 8.0, 2.5], ARRAY[date '2020-01-01' + g],
                   decode(lpad(to_hex(g), 4, '0'), 'hex'), g * interval '1 minute'
            FROM generate_series(100, 220) g
            """
            )
        )
        conn.execute(text("UPDATE nx_cell SET id = id - 88 WHERE id >= 100"))
        conn.execute(
            text(
                """
            INSERT INTO nx_rare (id, at, atz, born, doc, num) VALUES
              (1, 'infinity', 'infinity', 'infinity', '{"a": 1}', '1.5'),
              (2, '-infinity', '-infinity', '-infinity', '[1, 2, 3]', '-1.5'),
              (3, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '2024-01-01', '1e400', '1e1000'),
              (4, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '2024-01-01', '[18446744073709551616]', '0'),
              (5, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '2024-01-01', '"x"', '0')
            """
            )
        )
    yield dsn
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS nx_cell, nx_rare"))
        conn.execute(text("DROP TYPE IF EXISTS nx_mood CASCADE"))
    engine.dispose()


def _statements() -> dict[str, Any]:
    c = Cell
    r = Rare
    return {
        "all": select(c).where(c.id <= bindparam("n")).order_by(c.id),
        "few": select(c.id, c.atz, c.moods, c.doc).where(c.id <= bindparam("n")).order_by(c.id),
        "one": select(c.ident).where(c.id <= bindparam("n")).order_by(c.id),
        "numbers": select(c.id, c.f8, c.f4, c.num, c.num2, c.small, c.big, c.flag)
        .where(c.id <= bindparam("n"))
        .order_by(c.id),
        "times": select(c.born, c.at, c.atz, c.clock, c.dates).where(c.id <= bindparam("n")).order_by(c.id),
        "arrays": select(c.ints, c.ints2, c.words, c.floats, c.moods).where(c.id <= bindparam("n")).order_by(c.id),
        "text": select(c.id, c.word, c.note, c.raw, c.span).where(c.id <= bindparam("n")).order_by(c.id),
        "rare": select(r.id, r.at, r.atz, r.born, r.doc, r.num).where(r.id <= bindparam("n")).order_by(r.id),
        "rare-times": select(r.at, r.atz, r.born).where(r.id <= bindparam("n")).order_by(r.id),
    }


def _set_mode(query: PreparedQuery, mode: str) -> None:
    sig = next(iter(query._by_sig))
    layout = query._by_sig[sig]
    if mode.startswith("py"):
        query._native = None
        query._native_ok = False
    else:
        query._native_ok = True
        query._native = layout.native
    if mode.endswith("rows"):
        query._sig = sig
    elif mode.endswith("cols"):
        query._sig = sig | _COLUMNAR | (0 << _COLS_SHIFT)
    else:
        query._sig = sig | _COLUMNAR | (6 << _COLS_SHIFT)


async def _run(query: PreparedQuery, n: int) -> Any:
    try:
        return await query.all(n=n)
    except Exception as exc:  # noqa: BLE001 - the error is what is compared
        return (type(exc).__name__, str(exc))


@pytest.mark.parametrize("name", list(_statements()))
def test_five_modes_agree_on_values_and_types(nx_schema, monkeypatch, name):
    engaged: dict[str, bool] = {}
    original = asyncapi._ConnState._parse

    def parse(self: Any, raw: Any, native: Any = None) -> Any:
        out = original(self, raw, native)
        engaged["native"] = isinstance(out, dict) and "records" in out
        engaged["asked"] = native is not None
        return out

    monkeypatch.setattr(asyncapi._ConnState, "_parse", parse)
    statement = _statements()[name]
    sizes = (1, 2, 3, 4, 5) if name.startswith("rare") else SIZES
    modes = MODES if _native.available() else MODES[:2]
    failures: list[str] = []
    compared = 0

    async def main() -> None:
        nonlocal compared
        engine = create_async_engine(nx_schema.replace("postgresql://", "postgresql+pgflowrs_async://", 1), pool_size=2)
        try:
            query = PreparedQuery(engine, statement, native=True)
            for _ in range(3):  # the shape's second use makes its decoder
                await _run(query, 3)
            if _native.available() and query._native is None:
                failures.append(f"{name}: no native decoder was made")
                return
            for n in sizes:
                reference = None
                for mode in modes:
                    _set_mode(query, mode)
                    engaged.clear()
                    got = await _run(query, n)
                    if mode.startswith("nat"):
                        if not engaged.get("asked"):
                            failures.append(f"{name} n={n} {mode}: decoder not asked")
                        elif not engaged.get("native") and not name.startswith("rare") and n:
                            failures.append(f"{name} n={n} {mode}: builder declined the reply")
                    if reference is None:
                        reference = got
                        continue
                    compared += 1
                    if isinstance(reference, tuple) or isinstance(got, tuple):
                        if reference != got:
                            failures.append(f"{name} n={n} {mode}: {reference!r:.200} != {got!r:.200}")
                        continue
                    if len(reference) != len(got):
                        failures.append(f"{name} n={n} {mode}: {len(reference)} rows != {len(got)}")
                        continue
                    for i, (a, b) in enumerate(zip(reference, got)):
                        diff = same(a, b, f"row{i}")
                        if diff:
                            failures.append(f"{name} n={n} {mode}: {diff}")
                            break
        finally:
            await engine.dispose()

    asyncio.run(main())
    assert not failures, failures[:10]
    assert compared >= len(sizes)


@pytest.mark.parametrize("name", ["all", "arrays", "times"])
def test_the_native_records_equal_the_python_ones_when_the_connection_is_reused(nx_schema, name):
    """One connection answers many statements in a row; the builder's state is per
    call, so interleaving shapes and sizes changes nothing."""
    statement = _statements()[name]
    if not _native.available():
        pytest.skip("pgflowrs_native is not available")

    async def main() -> None:
        engine = create_async_engine(nx_schema.replace("postgresql://", "postgresql+pgflowrs_async://", 1), pool_size=1)
        try:
            query = PreparedQuery(engine, statement, native=True)
            for _ in range(3):
                await query.all(n=3)
            reference = {}
            for n in (7, 1, 120, 0, 6, 5):
                _set_mode(query, "py-rows")
                reference[n] = await query.all(n=n)
            rnd = random.Random(5)
            for _ in range(60):
                n = rnd.choice(list(reference))
                _set_mode(query, rnd.choice(MODES))
                got = await query.all(n=n)
                assert same(reference[n], got) is None
        finally:
            await engine.dispose()

    asyncio.run(main())
