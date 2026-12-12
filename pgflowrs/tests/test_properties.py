"""Property tests for the pure functions of ``dbapi`` and ``asyncapi``.

No database is needed here. Every property compares the implementation with an
oracle written differently from it (a regex tokenizer against the hand-rolled
scanner, an arithmetic model against the interval parser, a generative renderer
that knows the expected output while it builds the input), so a bug has to be
made twice to go unnoticed.
"""

from __future__ import annotations

import collections
import datetime
import decimal
import itertools
import json
import math
import re
import string
import uuid

import pytest
from hypothesis import assume, example, given
from hypothesis import strategies as st

import qa_support  # noqa: F401  (registers the hypothesis profiles)
from pgflowrs import asyncapi, dbapi

# -- _translate_paramstyle -------------------------------------------------------

_TEXT = st.text(alphabet=" \n\tabcXYZ019(),.;=<>*$_-:", max_size=8)
_QUOTED = st.text(alphabet=" \n%()sab\\_$", max_size=6)
_NAME = st.text(alphabet=string.ascii_letters + string.digits + "_ .%'\"", max_size=6)

_PIECE = st.one_of(
    st.tuples(st.just("text"), _TEXT),
    st.tuples(st.just("pct"), st.just("")),
    st.tuples(st.just("pos"), st.just("")),
    st.tuples(st.just("named"), _NAME),
    st.tuples(st.just("sq"), _QUOTED),
    st.tuples(st.just("dq"), _QUOTED),
)


def _render(pieces):
    """The pyformat SQL, the expected PostgreSQL SQL and the expected order."""
    source, expected, order = [], [], []
    for kind, arg in pieces:
        if kind == "text":
            source.append(arg)
            expected.append(arg)
        elif kind == "pct":
            source.append("%%")
            expected.append("%")
        elif kind == "pos":
            order.append(None)
            source.append("%s")
            expected.append(f"${len(order)}")
        elif kind == "named":
            if arg not in order:
                order.append(arg)
            source.append(f"%({arg})s")
            expected.append(f"${order.index(arg) + 1}")
        elif kind == "sq":
            source.append(f"'{arg}'")
            expected.append(f"'{arg.replace('%%', '%')}'")
        else:
            source.append(f'"{arg}"')
            expected.append(f'"{arg.replace("%%", "%")}"')
    return "".join(source), "".join(expected), tuple(order)


@given(st.lists(_PIECE, max_size=12))
def test_translate_generated_sql(pieces):
    """Positional, named, repeated and quoted pieces translate to ``$n`` in
    order of first occurrence; ``%%`` is one ``%``; quoted text is verbatim."""
    source, expected, order = _render(pieces)
    translated, got_order = dbapi._translate_paramstyle(source)
    assert translated == expected
    assert got_order == order


_REF_TOKEN = re.compile(
    r"""'[^']*(?:'|\Z)|"[^"]*(?:"|\Z)|%\(([^)]*)\)s|%%|%s|(%)|[^%'"]+""", re.S
)


def _reference_translate(sql):
    out, order, named = [], [], {}
    for m in _REF_TOKEN.finditer(sql):
        token = m.group(0)
        if token[0] in "'\"":
            out.append(token.replace("%%", "%"))
        elif m.group(2):
            raise dbapi.ProgrammingError(
                f"unsupported format character '%' at {m.start()}"
            )
        elif token == "%%":
            out.append("%")
        elif token == "%s":
            order.append(None)
            out.append(f"${len(order)}")
        elif token.startswith("%("):
            name = m.group(1)
            if name not in named:
                order.append(name)
                named[name] = len(order)
            out.append(f"${named[name]}")
        else:
            out.append(token)
    return "".join(out), tuple(order)


@example("%")
@example("'%")
@example("%(")
@example("%(a)")
@example("a%(b)s%(b)s%s")
@given(st.text(alphabet="%s()'\"ab \n", max_size=14))
def test_translate_matches_regex_reference(sql):
    """On arbitrary text, with unterminated quotes and stray ``%``, the scanner
    agrees with a regex tokenizer, including the error and its position."""
    try:
        expected = _reference_translate(sql)
    except dbapi.ProgrammingError as exc:
        with pytest.raises(dbapi.ProgrammingError) as info:
            dbapi._translate_paramstyle(sql)
        assert str(info.value) == str(exc)
    else:
        assert dbapi._translate_paramstyle(sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 'a%%'", "SELECT 'a%'"),
        ('SELECT "a%%b"', 'SELECT "a%b"'),
        ("SELECT 'a%'", "SELECT 'a%'"),
        ("SELECT '%%%%' || '%s'", "SELECT '%%' || '%s'"),
        ("SELECT 'x%%y' LIKE 'x%%%%'", "SELECT 'x%y' LIKE 'x%%'"),
    ],
)
def test_translate_collapses_doubled_percent_inside_quotes(sql, expected):
    """SQLAlchemy doubles every % of a text() (quoted or not) and psycopg2 undoes it,
    so text("SELECT 'a%'") reached the server as 'a%%'; a quoted %% is one %."""
    assert dbapi._translate_paramstyle(sql) == (expected, ())


@given(st.lists(_PIECE, max_size=12))
def test_translate_statement_kind(pieces):
    """``asyncapi._statement`` names how a statement binds: 0 none, 1 all
    named, 2 all positional, 3 mixed; its SQL is the translation as bytes."""
    source, expected, order = _render(pieces)
    sql_bytes, got_order, kind, _groups = asyncapi._statement(source)
    assert sql_bytes == expected.encode()
    assert got_order == order
    named = [n for n in order if n is not None]
    if not order:
        assert kind == 0
    elif len(named) == len(order):
        assert kind == 1
    elif not named:
        assert kind == 2
    else:
        assert kind == 3


# -- parameter encoding ------------------------------------------------------------

_JSON_SCALARS = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(-(2**70), 2**70),
    st.floats(allow_nan=False, allow_infinity=False),
    st.text(),
)
_JSON_VALUES = st.recursive(
    _JSON_SCALARS,
    lambda inner: st.one_of(
        st.lists(inner, max_size=4),
        st.dictionaries(st.text(max_size=5), inner, max_size=4),
    ),
    max_leaves=10,
)
_TZ = st.timezones() | st.just(None)
_FINITE_DECIMALS = st.decimals(allow_nan=False, allow_infinity=False)
_RICH_SCALARS = st.one_of(
    _JSON_SCALARS,
    st.dates(),
    st.datetimes(timezones=_TZ),
    st.times(timezones=_TZ),
    st.timedeltas(),
    st.uuids(),
    _FINITE_DECIMALS,
    st.binary(max_size=20),
    st.binary(max_size=20).map(bytearray),
    st.binary(max_size=20).map(memoryview),
)


def _expect_json(value):
    """What the engine is sent for a parameter, by the documented rules."""
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return _iso_duration(value)
    if isinstance(value, (uuid.UUID, decimal.Decimal)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, (list, tuple)):
        return [_expect_json(v) for v in value]
    if isinstance(value, dict):
        return {k: _expect_json(v) for k, v in value.items()}
    return value


def _iso_duration(td):
    """ISO-8601 duration of a timedelta, by arithmetic on total microseconds."""
    total = (td.days * 86400 + td.seconds) * 10**6 + td.microseconds
    sign = "-" if total < 0 else ""
    total = abs(total)
    days, rest = divmod(total, 86400 * 10**6)
    hours, rest = divmod(rest, 3600 * 10**6)
    minutes, rest = divmod(rest, 60 * 10**6)
    seconds, micros = divmod(rest, 10**6)
    date = f"{days}D" if days else ""
    time_part = ""
    if hours:
        time_part += f"{hours}H"
    if minutes:
        time_part += f"{minutes}M"
    if seconds or micros:
        time_part += f"{seconds}" + (f".{micros:06d}".rstrip("0") if micros else "") + "S"
    if not date and not time_part:
        time_part = "0S"
    return f"{sign}P{date}" + (f"T{time_part}" if time_part else "")


@given(st.lists(_RICH_SCALARS | st.lists(_RICH_SCALARS, max_size=3), max_size=8))
def test_dump_params_is_the_documented_json(values):
    payload = dbapi._dump_params(values)
    assert isinstance(payload, bytes)
    expected = [_expect_json(v) for v in values]
    assert json.loads(payload) == expected
    if dbapi._orjson_dumps is None:
        # the standard encoder's exact text; the fast library writes the same values in its own
        # spelling (4.8e-8 for 4.8e-08, UTF-8 for \u escapes), which the engine parses alike
        assert payload == json.dumps(expected, separators=(",", ":")).encode()


@given(st.lists(_RICH_SCALARS, max_size=6))
def test_dump_params_accepts_any_sequence(values):
    """A tuple, a list and a one-shot iterator give the same payload."""
    as_list = dbapi._dump_params(values)
    assert dbapi._dump_params(tuple(values)) == as_list
    assert dbapi._dump_params(iter(values)) == as_list


@given(st.timedeltas())
def test_timedelta_iso8601_parses_back(td):
    text = dbapi._timedelta_to_iso8601(td)
    assert text == _iso_duration(td)
    m = re.fullmatch(
        r"(-)?P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)(?:\.(\d+))?S)?)?", text
    )
    assert m, text
    sign, d, h, mi, s, frac = m.groups()
    back = datetime.timedelta(
        days=int(d or 0),
        hours=int(h or 0),
        minutes=int(mi or 0),
        seconds=int(s or 0),
        microseconds=int((frac or "").ljust(6, "0") or 0),
    )
    assert (-back if sign else back) == td


@pytest.mark.parametrize(
    ("td", "text"),
    [
        (datetime.timedelta(0), "PT0S"),
        (datetime.timedelta(days=1), "P1D"),
        (datetime.timedelta(days=-1), "-P1D"),
        (datetime.timedelta(hours=1), "PT1H"),
        (datetime.timedelta(microseconds=1), "PT0.000001S"),
        (datetime.timedelta(seconds=1.5), "PT1.5S"),
        (datetime.timedelta(days=2, minutes=3), "P2DT3M"),
    ],
)
def test_timedelta_iso8601_examples(td, text):
    assert dbapi._timedelta_to_iso8601(td) == text


@pytest.mark.parametrize("bad", [object(), {1, 2}, 1j, range(3), type])
def test_dump_params_rejects_unknown_types(bad):
    with pytest.raises(dbapi.InterfaceError, match="cannot bind parameter of type"):
        dbapi._dump_params([bad])


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_dump_params_non_finite_float_is_valid_json(value):
    payload = dbapi._dump_params([value])

    def refuse(token):
        raise ValueError(token)

    json.loads(payload, parse_constant=refuse)
    expected = {"nan": "NaN", "inf": "Infinity", "-inf": "-Infinity"}[str(value)]
    assert json.loads(payload) == [expected]


@given(st.lists(st.one_of(st.floats(), st.integers(), st.text(max_size=3), st.none()), max_size=6))
def test_dump_params_with_non_finite_floats_matches_the_finite_encoding(values):
    """Only the NaN/Infinity entries change: they become their text, the rest is untouched."""
    def text_of(x):
        if isinstance(x, float) and math.isnan(x):
            return "NaN"
        if isinstance(x, float) and math.isinf(x):
            return "Infinity" if x > 0 else "-Infinity"
        return x

    assert json.loads(dbapi._dump_params(values)) == [text_of(v) for v in values]


def test_dump_params_non_finite_floats_nested_and_in_columns():
    nan, inf = float("nan"), float("inf")
    assert json.loads(dbapi._dump_params([[1.5, nan], {"a": [-inf]}])) == [[1.5, "NaN"], {"a": ["-Infinity"]}]
    columns = json.loads(dbapi._dump_rows((None,), [(nan,), (1.0,), (-inf,)], dbapi.InterfaceError))
    assert columns == [["NaN", 1.0, "-Infinity"]]


def test_dump_params_circular_structures_are_still_a_value_error():
    loop: list = []
    loop.append(loop)
    with pytest.raises(ValueError, match="Circular"):
        dbapi._dump_params([loop])


# -- _encode_params / _dump_rows ----------------------------------------------------


@given(st.lists(_PIECE, max_size=10), st.data())
def test_encode_params_positional_and_named(pieces, data):
    source, expected, order = _render(pieces)
    kind = asyncapi._statement(source)[2]
    values = [data.draw(_JSON_VALUES) for _ in order]
    if kind in (0, 2):
        sql, payload = asyncapi._encode_params(source, values)
        assert sql == expected.encode()
        assert payload == dbapi._dump_params(values)
        with pytest.raises(asyncapi.InterfaceError):
            asyncapi._encode_params(source, [*values, 1])
        if values:
            with pytest.raises(asyncapi.InterfaceError):
                asyncapi._encode_params(source, values[:-1])
    if kind in (0, 1):
        named = dict(zip(order, values))
        sql, payload = asyncapi._encode_params(source, {**named, "extra": 1})
        assert sql == expected.encode()
        assert payload == dbapi._dump_params(values)
        if order:
            missing = dict(named)
            del missing[order[0]]
            with pytest.raises(asyncapi.InterfaceError, match="missing parameter"):
                asyncapi._encode_params(source, missing)
    if kind == 0:
        assert asyncapi._encode_params(source, None) == (expected.encode(), None)
    else:
        with pytest.raises(asyncapi.InterfaceError, match="placeholder"):
            asyncapi._encode_params(source, None)
    if kind == 1:
        with pytest.raises(asyncapi.InterfaceError, match="can't be mixed"):
            asyncapi._encode_params(source, values)
    if kind in (2, 3) and order:
        with pytest.raises(asyncapi.InterfaceError, match="can't be mixed"):
            asyncapi._encode_params(source, {"a": 1})


def test_encode_params_mixed_statement_rejects_both_shapes():
    sql = "select %s, %(a)s"
    with pytest.raises(asyncapi.InterfaceError, match="can't be mixed"):
        asyncapi._encode_params(sql, (1, 2))
    with pytest.raises(asyncapi.InterfaceError, match="can't be mixed"):
        asyncapi._encode_params(sql, {"a": 1})


def test_encode_params_mapping_subclass_is_a_mapping():
    sql, payload = asyncapi._encode_params(
        "select %(a)s", collections.OrderedDict(a=1)
    )
    assert payload == b"[1]"


_ROW_VALUE = st.one_of(_JSON_SCALARS, st.dates(), st.uuids(), _FINITE_DECIMALS)


@given(
    st.integers(1, 4),
    st.integers(1, 6),
    st.data(),
    st.booleans(),
)
def test_dump_rows_is_the_transpose(n_cols, n_rows, data, named):
    names = [f"c{i}" for i in range(n_cols)]
    rows = [[data.draw(_ROW_VALUE) for _ in names] for _ in range(n_rows)]
    if named:
        order = tuple(names)
        given_rows = [dict(zip(names, r)) for r in rows]
    else:
        order = (None,) * n_cols
        given_rows = rows
    payload = dbapi._dump_rows(order, given_rows, dbapi.ProgrammingError)
    expected = [[_expect_json(r[i]) for r in rows] for i in range(n_cols)]
    assert json.loads(payload) == expected


@given(st.integers(1, 4), st.integers(1, 5), st.data())
def test_dump_rows_errors(n_cols, n_rows, data):
    names = [f"c{i}" for i in range(n_cols)]
    rows = [[1] * n_cols for _ in range(n_rows)]
    positional = (None,) * n_cols
    error = dbapi.ProgrammingError
    with pytest.raises(error, match="no placeholder"):
        dbapi._dump_rows((), rows, error)
    bad = data.draw(st.integers(0, n_rows - 1))
    short = [list(r) for r in rows]
    short[bad] = short[bad] + [1]
    with pytest.raises(error, match="expected %d parameters" % n_cols):
        dbapi._dump_rows(positional, short, error)
    with pytest.raises(error, match="can't be mixed"):
        dbapi._dump_rows(tuple(names), rows, error)
    maps = [dict(zip(names, r)) for r in rows]
    with pytest.raises(error, match="can't be mixed"):
        dbapi._dump_rows(positional, maps, error)
    del maps[bad][names[-1]]
    with pytest.raises(error, match="missing parameter"):
        dbapi._dump_rows(tuple(names), maps, error)
    mixed_order = (None, *names[1:]) if n_cols > 1 else (None,)
    with pytest.raises(error, match="can't be mixed"):
        dbapi._dump_rows(mixed_order, [dict(zip(names, r)) for r in rows], error)


def test_dump_rows_non_dict_mappings():
    rows = [collections.OrderedDict(a=1, b=2), collections.OrderedDict(a=3, b=4)]
    assert json.loads(dbapi._dump_rows(("a", "b"), rows, ValueError)) == [[1, 3], [2, 4]]
    rows = [collections.OrderedDict(a=1), collections.OrderedDict(b=1)]
    with pytest.raises(ValueError, match="missing parameter 'a'"):
        dbapi._dump_rows(("a",), rows, ValueError)


@given(st.lists(st.one_of(st.none(), st.dates()), min_size=1, max_size=6))
def test_encode_column_converts_uniform_columns(column):
    got = dbapi._encode_column(column)
    assert list(got) == [None if v is None else v.isoformat() for v in column]
    assert dbapi._dump_rows((None,), [[v] for v in column], ValueError) == json.dumps(
        [[None if v is None else v.isoformat() for v in column]], separators=(",", ":")
    ).encode()


@given(st.lists(st.one_of(st.integers(), st.text(), st.none(), st.booleans()), max_size=6))
def test_encode_column_leaves_native_columns_alone(column):
    assert dbapi._encode_column(column) is column


def test_encode_column_mixed_classes_use_the_generic_encoder():
    column = [datetime.date(2000, 1, 1), "x", datetime.datetime(2000, 1, 1, 1)]
    assert dbapi._encode_column(column) is column
    payload = dbapi._dump_rows((None,), [[v] for v in column], ValueError)
    assert json.loads(payload) == [["2000-01-01", "x", "2000-01-01T01:00:00"]]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("INSERT INTO t VALUES (%s)", True),
        ("  \n insert into t values (%s)", True),
        ("insert into t(a) values(%s)", True),
        ("INSERT INTO t SELECT 1", False),
        ("UPDATE t SET a = 'values'", False),
        ("SELECT 'INSERT VALUES'", False),
        ("", False),
        ("WITH x AS (SELECT 1) INSERT INTO t VALUES (1)", False),
    ],
)
def test_is_batchable_insert(sql, expected):
    assert dbapi._is_batchable_insert(sql) is expected


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        ([{"a": 1}, {"a": 2}], True),
        ([(1,), [2]], True),
        ([(1,), {"a": 1}], False),
        ([{"a": 1}, (1,)], False),
        ([collections.OrderedDict(a=1), {"a": 1}], True),
        ([collections.OrderedDict(a=1), (1,)], False),
        ([(1,), collections.OrderedDict(a=1)], False),
    ],
)
def test_uniform_shape(rows, expected):
    assert dbapi._uniform_shape(rows) is expected


# -- error envelope ----------------------------------------------------------------


@pytest.mark.parametrize("state", sorted(dbapi._SQLSTATE_MAP))
def test_raise_for_envelope_maps_every_class(state):
    cls = dbapi._SQLSTATE_MAP[state]
    with pytest.raises(cls) as info:
        dbapi._raise_for_envelope({"error": {"message": "m", "sqlstate": state + "xyz"}})
    assert type(info.value) is cls
    assert str(info.value) == "m"


@given(
    st.one_of(st.none(), st.text(max_size=8)),
    st.one_of(st.none(), st.text(alphabet=string.ascii_uppercase + string.digits, max_size=5)),
)
def test_raise_for_envelope_defaults(message, state):
    envelope = {"error": {"message": message, "sqlstate": state}}
    with pytest.raises(dbapi.DatabaseError) as info:
        dbapi._raise_for_envelope(envelope)
    expected_cls = dbapi._SQLSTATE_MAP.get((state or "")[:2], dbapi.DatabaseError)
    assert type(info.value) is expected_cls
    assert str(info.value) == (message or "database error")


@pytest.mark.parametrize("envelope", [{}, {"error": None}, {"error": {}}])
def test_raise_for_envelope_without_detail(envelope):
    with pytest.raises(dbapi.DatabaseError, match="database error") as info:
        dbapi._raise_for_envelope(envelope)
    assert type(info.value) is dbapi.DatabaseError


# -- statement classification ------------------------------------------------------

_WS = st.sampled_from([" ", "  ", "\n", "\t", " \n ", "\r\n"])
_CASE = st.sampled_from([str.lower, str.upper, str.title, str.swapcase])


@st.composite
def _spaced(draw, *words):
    """Words joined by random whitespace in random letter case."""
    return draw(_WS).join(draw(_CASE)(w) for w in words)


_LOCKS = st.one_of(
    _spaced("for", "update"),
    _spaced("for", "no", "key", "update"),
    _spaced("for", "share"),
    _spaced("for", "key", "share"),
)
_SIDE_EFFECT_FRAGMENTS = st.one_of(
    _LOCKS,
    _LOCKS.map(lambda s: s + " of t skip locked"),
    _LOCKS.map(lambda s: s + " nowait"),
    _spaced("into", "x"),
    st.sampled_from(["nextval('s')", "NEXTVAL('s')", "setval('s', 1)", "pg_advisory_lock(1)",
                     "pg_advisory_xact_lock(1)", "pg_try_advisory_lock(1)", "PG_ADVISORY_UNLOCK_ALL()",
                     "set_config('a','b',false)", "lo_create(0)", "lo_unlink(1)", "dblink('x','y')",
                     "dblink_exec('x','y')", "pg_notify('c','p')"]),
    _LOCKS.map(lambda s: s.replace(" ", " /* c */ ", 1)),
    _LOCKS.map(lambda s: s.replace(" ", " -- c\n ", 1)),
)
_BODY = st.sampled_from(["1", "a, b from t", "* from t where x = %s", "count(*) from t", "now()"])


@given(_WS, _CASE, _BODY, _SIDE_EFFECT_FRAGMENTS, _BODY, _WS)
def test_select_with_side_effects_is_never_lazy(lead, case, head, fragment, tail, ws):
    sql = f"{lead}{case('select')}{ws}{head}{ws}{fragment}{ws}{tail}"
    assert asyncapi._classify(sql) != asyncapi._STMT_SELECT, sql


@given(_WS, _CASE, _BODY, _WS, st.sampled_from(["", " limit 5", " order by 1", " group by 1", " where a in (1,2)"]))
def test_plain_select_is_lazy(lead, case, body, ws, tail):
    sql = f"{lead}{case('select')}{ws}{body}{tail}"
    assert asyncapi._classify(sql) == asyncapi._STMT_SELECT, sql


@given(_WS, st.sampled_from(["WITH x AS (SELECT 1) SELECT * FROM x", "WITH d AS (DELETE FROM t RETURNING 1) SELECT * FROM d",
                             "(SELECT 1)", "VALUES (1)", "TABLE t", "INSERT INTO t VALUES (1)", "UPDATE t SET a=1",
                             "DELETE FROM t", "CREATE TABLE t(a int)", "SAVEPOINT s", "EXPLAIN ANALYZE SELECT 1",
                             "COPY t TO STDOUT", "CALL p()", "DO $$ begin end $$", "SHOW x", "LOCK t", "NOTIFY c",
                             "LISTEN c", "PREPARE p AS SELECT 1", "EXECUTE p", "SELECT1", "/* c */ SELECT 1",
                             "-- c\nSELECT 1", "selected"]), _CASE)
def test_other_statements_open_a_block(lead, sql, case):
    assert asyncapi._classify(lead + case(sql)) == asyncapi._STMT_OPENS


@given(_WS, st.sampled_from(["begin", "commit", "rollback", "release", "start", "BEGIN ISOLATION LEVEL SERIALIZABLE",
                             "start transaction", "RELEASE SAVEPOINT s", "ROLLBACK TO s", "COMMIT AND CHAIN"]), _CASE)
def test_transaction_control_never_opens_a_block(lead, sql, case):
    text = lead + case(sql)
    assert asyncapi._classify(text) == asyncapi._STMT_CONTROL
    for lazy, in_tx, isolated in itertools.product([False, True], repeat=3):
        state = _state(lazy, in_tx, isolated)
        assert state.begin_needed(text) is False
        assert state.in_transaction is in_tx


@given(_WS, _CASE)
def test_savepoint_opens_a_block(lead, case):
    sql = lead + case("savepoint sp1")
    for lazy in (False, True):
        state = _state(lazy, False, False)
        assert state.begin_needed(sql) is True
        assert state.in_transaction is True
    state = _state(False, True, False)
    assert state.begin_needed(sql) is False


@pytest.mark.parametrize(
    "statement",
    [
        "SET default_transaction_isolation = 'serializable'",
        "set default_transaction_isolation to serializable",
        "SET SESSION default_transaction_isolation = \"repeatable read\"",
        "SET default_transaction_isolation='REPEATABLE READ'",
    ],
)
def test_set_default_transaction_isolation_is_noted(statement):
    """SET default_transaction_isolation used to go unnoticed: under lazy_begin a
    SELECT on a SERIALIZABLE session then ran outside the block and lost its snapshot."""
    state = _state(True, False, False)
    state.begin_needed(statement)
    state.in_transaction = False
    assert state.begin_needed("SELECT 1") is True


@pytest.mark.parametrize("sql", ["", "   ", "\n\t"])
def test_blank_statement_opens_a_block(sql):
    assert asyncapi._classify(sql) == asyncapi._STMT_OPENS


@pytest.mark.parametrize(
    ("sql", "kind"),
    [("SET x = 1", asyncapi._STMT_SET), ("  set\nlocal x to 2", asyncapi._STMT_SET),
     ("SETTINGS", asyncapi._STMT_OPENS), ("RESET x", asyncapi._STMT_OPENS)],
)
def test_set_statements(sql, kind):
    assert asyncapi._classify(sql) == kind


def _state(lazy, in_tx, isolated):
    s = asyncapi._ConnState(None, None, None)
    s.lazy_begin = lazy
    s.in_transaction = in_tx
    s.isolated = isolated
    return s


# An oracle for the lazy-begin decision, written over a word list instead of
# the module's regexes.
_FORBIDDEN_WORDS = {"into", "nextval", "setval", "set_config", "pg_notify"}
_FORBIDDEN_PREFIXES = ("pg_advisory", "lo_", "dblink")


def _oracle_kind(sql):
    words = re.findall(r"[A-Za-z_][A-Za-z_0-9]*", sql)
    if not sql.strip():
        return "opens"
    lead = sql.split(None, 1)[0].upper()
    if lead in {"BEGIN", "COMMIT", "ROLLBACK", "RELEASE", "START"}:
        return "control"
    if lead == "SET":
        return "set"
    if lead != "SELECT":
        return "opens"
    lowered = [w.lower() for w in words]
    for i, w in enumerate(lowered):
        if w in _FORBIDDEN_WORDS or w.startswith(_FORBIDDEN_PREFIXES):
            return "opens"
        if w == "for":
            rest = lowered[i + 1 : i + 4]
            if rest[:1] in (["update"], ["share"]) or rest[:2] in (["no", "key"], ["key", "share"]):
                return "opens"
    return "select"


_STATEMENTS = st.one_of(
    st.sampled_from(
        ["SELECT 1", "select * from t where a = %s for update", "SELECT nextval('s')", "begin", "COMMIT", "rollback",
         "SAVEPOINT a", "RELEASE a", "INSERT INTO t VALUES (1)", "SET search_path = x",
         "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
         "set session characteristics as transaction isolation level serializable",
         "SET default_transaction_isolation = 'read committed'",
         "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
         "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
         "WITH a AS (SELECT 1) SELECT * FROM a", "START TRANSACTION", "SELECT 1 INTO x", "SHOW all"]
    ),
    st.builds(lambda a, b, c: f"{a}{b}{c}", _WS, st.sampled_from(["select", "SELECT", "Insert", "set", "begin"]), st.sampled_from([" 1", " x", ""])),
)


@given(st.booleans(), st.lists(_STATEMENTS, min_size=1, max_size=10))
def test_begin_needed_state_machine(lazy, statements):
    """``begin_needed`` over a statement sequence follows the transaction rules:
    the first statement that is not control (or, when lazy, a plain SELECT on
    a connection with a read-committed default) opens the block and nothing
    inside the block opens another."""
    state = asyncapi._ConnState(None, None, None)
    state.lazy_begin = lazy
    in_tx, isolated = False, False
    for sql in statements:
        kind = _oracle_kind(sql)
        if kind == "set" and lazy:
            m = re.search(
                r"ISOLATION\s+LEVEL\s+(READ\s+COMMITTED|READ\s+UNCOMMITTED|REPEATABLE\s+READ|SERIALIZABLE)",
                sql, re.I,
            )
            if m:
                isolated = re.sub(r"\s+", " ", m.group(1).upper()) in ("REPEATABLE READ", "SERIALIZABLE")
        if in_tx:
            expected = False
        elif kind == "control":
            expected = False
        elif kind == "select" and lazy and not isolated:
            expected = False
        else:
            expected = True
        got = state.begin_needed(sql)
        assert got is expected, (sql, lazy, in_tx, isolated)
        in_tx = in_tx or expected
        assert state.in_transaction is in_tx
        assert state.isolated is isolated


@pytest.mark.parametrize(
    ("sql", "isolated"),
    [
        ("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ", True),
        ("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE", True),
        ("set  session characteristics as transaction isolation\nlevel  serializable", True),
        ("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", False),
        ("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED", False),
    ],
)
def test_note_isolation(sql, isolated):
    state = _state(True, False, not isolated)
    state.note_isolation(sql)
    assert state.isolated is isolated


def test_note_isolation_ignores_other_statements():
    state = _state(True, False, True)
    state.note_isolation("SET search_path = x")
    assert state.isolated is True


@pytest.mark.parametrize(
    ("value", "expected"),
    [(True, True), (False, False), (None, False), (0, False), (1, True), ("1", True), (" TRUE ", True),
     ("yes", True), ("on", True), ("0", False), ("off", False), ("", False), ("no", False), ("false", False)],
)
def test_truthy(value, expected):
    assert asyncapi._truthy(value) is expected


@given(_WS, _BODY, _SIDE_EFFECT_FRAGMENTS)
def test_lazy_select_stays_out_of_the_block_only_when_plain(ws, body, fragment):
    plain = _state(True, False, False)
    assert plain.begin_needed(f"select {body}") is False
    assert plain.in_transaction is False
    locked = _state(True, False, False)
    assert locked.begin_needed(f"select {body}{ws}{fragment}") is True
    assert locked.in_transaction is True
    isolated = _state(True, False, True)
    assert isolated.begin_needed(f"select {body}") is True
    eager = _state(False, False, False)
    assert eager.begin_needed(f"select {body}") is True


@pytest.mark.parametrize(
    "sql",
    [
        "select * from t for /* x */ update",
        "select * from t for -- x\n update",
        "select * from t for /* a */ no /* b */ key /* c */ update",
        "select * from t /* the lock */ for share",
        "select 1 -- note",
    ],
)
def test_select_with_a_comment_is_never_lazy(sql):
    """A comment between FOR and UPDATE hid the lock from the classifier, so under
    lazy_begin the lock was taken in autocommit and released at once."""
    assert asyncapi._classify(sql) != asyncapi._STMT_SELECT


@pytest.mark.parametrize(
    "sql",
    [
        "select * from t for update",
        "select * from t\nFOR\tNO KEY UPDATE",
        "select pg_advisory_lock(1)",
        "select * from a, lateral (select nextval('s')) x",
    ],
)
def test_read_only_dml_detection_on_fast_path(sql):
    from pgflowrs import fast

    assert fast._read_only(sql) is False


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("select 1", True),
        ("with a as (select 1) select * from a", True),
        ("WITH a AS (DELETE FROM t RETURNING 1) SELECT * FROM a", False),
        ("with a as (select 1) select * from a for update", False),
        ("with a as (insert into t values (1) returning 1) select * from a", False),
        ("with a as (update t set x=1 returning 1) select * from a", False),
        ("with a as (merge into t using s on true when matched then delete returning 1) select * from a", False),
        ("with a as (select nextval('s')) select * from a", False),
        ("insert into t values (1)", False),
        ("", False),
        ("  \n", False),
        ("explain select 1", False),
        ("(select 1)", False),
        ("truncate t", False),
    ],
)
def test_fast_read_only(sql, expected):
    from pgflowrs import fast

    assert fast._read_only(sql) is expected


# -- _loads_envelope ---------------------------------------------------------------

_ENGINE_VALUE = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(-(2**63), 2**64 - 1),
    st.floats(allow_nan=False, allow_infinity=False),
    st.text(),
)
_ENGINE_JSON = st.recursive(
    _ENGINE_VALUE,
    lambda inner: st.one_of(st.lists(inner, max_size=3), st.dictionaries(st.text(max_size=4), inner, max_size=3)),
    max_leaves=6,
)
_ENVELOPE = st.fixed_dictionaries(
    {
        "columns": st.lists(
            st.fixed_dictionaries({"name": st.text(max_size=6), "oid": st.integers(1, 100000)}), max_size=4
        ),
        "rows": st.lists(st.lists(_ENGINE_JSON, max_size=4), max_size=5),
        "rows_affected": st.integers(0, 2**40),
    }
)


@given(_ENVELOPE, st.booleans())
def test_loads_envelope_matches_json_loads(envelope, ensure_ascii):
    raw = json.dumps(envelope, separators=(",", ":"), ensure_ascii=ensure_ascii).encode()
    got = dbapi._loads_envelope(raw)
    expected = json.loads(raw)
    if dbapi._orjson_loads is None:
        assert got is None
    else:
        assert got == expected
        assert _same_types(got, expected)


def _same_types(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(_same_types(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(_same_types(a[k], b[k]) for k in a)
    if isinstance(a, float):
        return a == b and math.copysign(1, a) == math.copysign(1, b)
    return True


@given(st.binary(max_size=40))
def test_loads_envelope_never_raises_and_never_disagrees(raw):
    assume(not re.search(rb"\d{19}", raw))
    got = dbapi._loads_envelope(raw)
    if got is not None:
        assert got == json.loads(raw)


@pytest.mark.parametrize(
    "raw",
    [b"", b"{", b'{"a":NaN}', b'{"a":Infinity}', b"[1,]", b'{"a":1}x', b"\xff", b"null"],
)
def test_loads_envelope_falls_back_cleanly(raw):
    got = dbapi._loads_envelope(raw)
    if got is not None:
        assert got == json.loads(raw)


@pytest.mark.xfail(
    condition=dbapi._orjson_loads is not None,  # only the opt-in fast path (PGFLOWRS_ORJSON=1) rounds
    strict=True,
    reason="orjson reads an integer beyond 64 bits as a float instead of refusing it, so the "
    "fast path loses digits the standard library keeps (the engine does not emit such "
    "integers today; see the jsonb differential test)",
)
@pytest.mark.parametrize("raw", [b'{"a":123456789012345678901234567890}', b'{"a":-9223372036854775809}'])
def test_loads_envelope_does_not_round_big_integers(raw):
    got = dbapi._loads_envelope(raw)
    assert got is None or got == json.loads(raw)


def test_loads_envelope_without_orjson(monkeypatch):
    monkeypatch.setattr(dbapi, "_orjson_loads", None)
    assert dbapi._loads_envelope(b'{"a":1}') is None


@given(_ENVELOPE)
def test_conn_state_parse_equals_json(envelope):
    state = asyncapi._ConnState(None, None, None)
    raw = json.dumps(envelope, separators=(",", ":")).encode()
    assert state._parse(raw) == envelope
    assert state._parse(memoryview(raw)) == envelope


def test_conn_state_parse_fallback_without_orjson(monkeypatch):
    monkeypatch.setattr(asyncapi, "_loads_envelope", lambda raw: None)
    state = asyncapi._ConnState(None, None, None)
    big = b'{"rows":[[123456789012345678901234567890,1.5e300]],"rows_affected":1}'
    assert state._parse(big) == {"rows": [[123456789012345678901234567890, 1.5e300]], "rows_affected": 1}
    assert state._parse(memoryview(big)) == state._parse(big)
    assert state._parse(b"[1]") == {}
    assert state._parse(b"7") == {}
    with pytest.raises(asyncapi.InterfaceError, match="non-JSON"):
        state._parse(b"not json")
    with pytest.raises(asyncapi.InterfaceError, match="non-JSON"):
        state._parse(b"")
    with pytest.raises(dbapi.IntegrityError):
        state._parse(b'{"error":{"message":"dup","sqlstate":"23505"}}')


def test_connection_parse_fallbacks(monkeypatch):
    conn = dbapi.Connection.__new__(dbapi.Connection)
    assert conn._parse(b'{"rows":[]}') == {"rows": []}
    assert conn._parse(b"[1]") == {}
    with pytest.raises(dbapi.InternalError, match="non-JSON"):
        conn._parse(b"nope")
    with pytest.raises(dbapi.InternalError, match="non-JSON"):
        conn._parse(b"")
    monkeypatch.setattr(dbapi, "_orjson_loads", None)
    assert conn._parse(b'{"x":123456789012345678901234567890}') == {"x": 123456789012345678901234567890}
    with pytest.raises(dbapi.OperationalError):
        conn._parse(b'{"error":{"message":"gone","sqlstate":"08006"}}')


# -- decoders: _plan_for_oids / _apply_plan / _uuid_column ----------------------------


def _hex_uuid(u):
    return u.hex


def _interval_text(td):
    """PostgreSQL's interval_out for a day/time interval."""
    total = (td.days * 86400 + td.seconds) * 10**6 + td.microseconds
    sign = "-" if total < 0 else ""
    total = abs(total)
    days, rest = divmod(total, 86400 * 10**6)
    hours, rest = divmod(rest, 3600 * 10**6)
    minutes, rest = divmod(rest, 60 * 10**6)
    seconds, micros = divmod(rest, 10**6)
    parts = []
    if days:
        parts.append(f"{sign}{days} day{'s' if days != 1 else ''}")
    if hours or minutes or seconds or micros or not parts:
        frac = f".{micros:06d}".rstrip("0") if micros else ""
        parts.append(f"{sign}{hours:02d}:{minutes:02d}:{seconds:02d}{frac}")
    return " ".join(parts)


_TZ_UTC = datetime.timezone.utc
# (oid, strategy of the Python value, engine's string form of that value)
_KINDS = {
    "numeric": (dbapi._OID_NUMERIC, st.decimals(allow_nan=False, allow_infinity=False), str),
    "uuid": (dbapi._OID_UUID, st.uuids(), _hex_uuid),
    "uuid_dashes": (dbapi._OID_UUID, st.uuids(), str),
    "bytea": (dbapi._OID_BYTEA, st.binary(max_size=12), bytes.hex),
    "date": (dbapi._OID_DATE, st.dates(), datetime.date.isoformat),
    "time": (dbapi._OID_TIME, st.times(), datetime.time.isoformat),
    "timestamp": (dbapi._OID_TIMESTAMP, st.datetimes(), datetime.datetime.isoformat),
    "timestamptz": (
        dbapi._OID_TIMESTAMPTZ,
        st.datetimes(timezones=st.just(_TZ_UTC)),
        lambda d: d.isoformat().replace("+00:00", "Z"),
    ),
    "interval": (
        dbapi._OID_INTERVAL,
        st.timedeltas(min_value=datetime.timedelta(days=-10**6), max_value=datetime.timedelta(days=10**6)),
        _interval_text,
    ),
}
_PASSTHROUGH = {
    "int4": (dbapi._OID_INT4, st.integers(-(2**31), 2**31 - 1)),
    "int8": (dbapi._OID_INT8, st.integers(-(2**63), 2**63 - 1)),
    "text": (dbapi._OID_TEXT, st.text(max_size=8) | st.uuids().map(str) | st.dates().map(str)),
    "bool": (dbapi._OID_BOOL, st.booleans()),
    "float8": (dbapi._OID_FLOAT8, st.floats(allow_nan=False, allow_infinity=False)),
    "jsonb": (dbapi._OID_JSONB, _JSON_VALUES),
    "json": (dbapi._OID_JSON, _JSON_VALUES),
    "unknown": (999999, st.text(max_size=5) | st.integers()),
    "uuid_text_array_as_text": (dbapi._OID_TEXT_ARRAY, st.lists(st.text(max_size=5), max_size=3)),
}
_ARRAYS = {
    "numeric": dbapi._OID_NUMERIC_ARRAY,
    "uuid": dbapi._OID_UUID_ARRAY,
    "bytea": dbapi._OID_BYTEA_ARRAY,
    "date": dbapi._OID_DATE_ARRAY,
    "time": dbapi._OID_TIME_ARRAY,
    "timestamp": dbapi._OID_TIMESTAMP_ARRAY,
    "timestamptz": dbapi._OID_TIMESTAMPTZ_ARRAY,
    "interval": dbapi._OID_INTERVAL_ARRAY,
}


@st.composite
def _column(draw, n_rows):
    """One result column: its OID, the cells in engine form, the cells decoded."""
    choice = draw(st.sampled_from(["scalar", "array", "pass"]))
    nulls = draw(st.sampled_from(["none", "none", "some", "all"]))

    def cells(strategy):
        if nulls == "all":
            return [None] * n_rows
        if nulls == "some":
            strategy = st.one_of(st.none(), strategy)
        return draw(st.lists(strategy, min_size=n_rows, max_size=n_rows))

    if choice == "scalar":
        oid, strategy, encode = _KINDS[draw(st.sampled_from(sorted(_KINDS)))]
        values = cells(strategy)
        return oid, [None if v is None else encode(v) for v in values], values
    if choice == "array":
        name = draw(st.sampled_from(sorted(_ARRAYS)))
        _, strategy, encode = _KINDS[name]
        if name == "uuid":
            encode = str
        values = cells(st.lists(st.one_of(st.none(), strategy), max_size=3))
        return (
            _ARRAYS[name],
            [None if c is None else [None if v is None else encode(v) for v in c] for c in values],
            values,
        )
    oid, strategy = _PASSTHROUGH[draw(st.sampled_from(sorted(_PASSTHROUGH)))]
    values = cells(strategy)
    return oid, values, values


def _decoded_equal(got, expected):
    if type(got) is not type(expected):
        return False
    if isinstance(expected, list):
        return len(got) == len(expected) and all(map(_decoded_equal, got, expected))
    if isinstance(expected, dict):
        return got == expected
    if isinstance(expected, datetime.datetime):
        return got == expected and got.tzinfo == expected.tzinfo
    return got == expected


@given(st.integers(0, 20), st.data())
def test_apply_plan_decodes_like_cell_by_cell_construction(n_rows, data):
    n_cols = data.draw(st.integers(1, 4))
    columns = [data.draw(_column(n_rows)) for _ in range(n_cols)]
    oids = tuple(c[0] for c in columns)
    rows = [[c[1][r] for c in columns] for r in range(n_rows)]
    plan = dbapi._plan_for_oids(oids)
    got = dbapi._apply_plan(rows, plan)
    assert got is rows
    for r in range(n_rows):
        for c, (_, _, expected) in enumerate(columns):
            assert _decoded_equal(rows[r][c], expected[r]), (oids[c], r, rows[r][c], expected[r])


@given(st.integers(0, 20), st.data())
def test_decode_rows_equals_apply_plan(n_rows, data):
    columns = [data.draw(_column(n_rows)) for _ in range(data.draw(st.integers(1, 3)))]
    oids = [c[0] for c in columns]
    rows_a = [[c[1][r] for c in columns] for r in range(n_rows)]
    rows_b = [list(r) for r in rows_a]
    assert dbapi._decode_rows(rows_a, oids) == dbapi._apply_plan(rows_b, dbapi._decoder_plan(oids))


@given(st.lists(st.sampled_from(sorted({*[k[0] for k in _KINDS.values()], *_ARRAYS.values(), 23, 25, 114, 3802, 12345})), max_size=8))
def test_plan_for_oids_lists_exactly_the_decoded_columns(oids):
    plan = dbapi._plan_for_oids(tuple(oids))
    assert plan is dbapi._plan_for_oids(tuple(oids))
    decoded = {i for i, oid in enumerate(oids) if oid in dbapi._SCALAR_DECODERS or oid in _ARRAYS.values()}
    assert {entry[0] for entry in plan} == decoded
    assert [entry[0] for entry in plan] == sorted(decoded)
    for index, scalar, element, column in plan:
        oid = oids[index]
        assert scalar is dbapi._SCALAR_DECODERS.get(oid)
        assert element is dbapi._SCALAR_DECODERS.get(dbapi._ARRAY_ELEMENT_OID.get(oid, 0))
        assert column is dbapi._COLUMN_DECODERS.get(oid)
        assert (scalar is None) != (element is None)


def test_array_element_oids_pair_up():
    """Every decoded array OID names a different element OID that has a
    decoder; no array of a passthrough type is listed with a decoder."""
    for array_oid, element_oid in dbapi._ARRAY_ELEMENT_OID.items():
        assert array_oid != element_oid
        assert array_oid not in dbapi._SCALAR_DECODERS
    decoded_elements = {dbapi._ARRAY_ELEMENT_OID[a] for a in _ARRAYS.values()}
    assert decoded_elements <= set(dbapi._SCALAR_DECODERS)


def test_apply_plan_no_plan_returns_rows_untouched():
    rows = [["x"]]
    assert dbapi._apply_plan(rows, ()) is rows
    assert dbapi._apply_plan(rows, []) is rows


@given(st.lists(st.one_of(st.none(), st.uuids()), max_size=20))
def test_uuid_column_matches_uuid_constructor(values):
    texts = [None if v is None else v.hex for v in values]
    if dbapi._uuid_column_works():
        got = dbapi._uuid_column(list(texts))
        assert got == values
        assert all(g is None or (g.__class__ is uuid.UUID and g.is_safe == uuid.SafeUUID.unknown and str(g) == str(v)
                                  and hash(g) == hash(v) and g.int == v.int)
                   for g, v in zip(got, values))
        assert all(g is None for g, v in zip(got, values) if v is None)


def test_uuid_column_rejects_garbage():
    with pytest.raises((ValueError, TypeError)):
        dbapi._uuid_column(["zz" * 16])
    with pytest.raises(TypeError):
        dbapi._uuid_column([None, None, 1.5])


def test_uuid_column_works_on_this_interpreter():
    assert dbapi._uuid_column_works() is True
    assert dbapi._COLUMN_DECODERS == {dbapi._OID_UUID: dbapi._uuid_column}


@given(st.lists(st.uuids(), min_size=9, max_size=15))
def test_dashed_uuid_columns_decode_through_the_cell_path(values):
    rows = [[str(v)] for v in values]
    dbapi._apply_plan(rows, dbapi._plan_for_oids((dbapi._OID_UUID,)))
    assert [r[0] for r in rows] == values


# -- intervals -------------------------------------------------------------------------


_INTERVAL_PART = st.integers(0, 10**5)


@st.composite
def _interval_case(draw):
    """PostgreSQL ``interval_out`` text for months/days/time fields, each with its
    own sign (``+`` wherever the sign flips from negative to positive, sometimes
    elsewhere too), and the timedelta asyncpg builds from the same fields (a year is
    365 days, a month 30)."""
    years = draw(st.integers(-1000, 1000))
    mons = draw(st.integers(-11, 11))
    days = draw(st.integers(-(10**5), 10**5))
    time_us = draw(st.integers(-(10**5) * 3600 * 10**6, 10**5 * 3600 * 10**6))
    if draw(st.booleans()):
        time_us = draw(st.integers(-(10**6), 10**6))
    parts = []
    previous = 0

    def sign_of(value):
        nonlocal previous
        if value < 0:
            sign = "-"
        elif previous < 0 or (previous > 0 and draw(st.booleans())):
            sign = "+"
        else:
            sign = ""
        previous = value
        return sign

    def number(value, unit):
        plural = "" if abs(value) == 1 else "s"
        parts.append(f"{sign_of(value)}{abs(value)} {unit}{plural}")

    if years:
        number(years, "year")
    if mons:
        number(mons, "mon")
    if days:
        number(days, "day")
    if time_us or not parts:
        t = abs(time_us)
        hours, rest = divmod(t, 3600 * 10**6)
        minutes, rest = divmod(rest, 60 * 10**6)
        seconds, micros = divmod(rest, 10**6)
        frac = f".{micros:06d}".rstrip("0") if micros else ""
        parts.append(f"{sign_of(time_us)}{hours:02d}:{minutes:02d}:{seconds:02d}{frac}")
    expected = datetime.timedelta(days=years * 365 + mons * 30 + days, microseconds=time_us)
    return " ".join(parts), expected


@given(_interval_case())
def test_parse_interval_matches_field_arithmetic(case):
    text, expected = case
    assert dbapi._parse_interval(text) == expected, text


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1 day -01:00:00", datetime.timedelta(hours=23)),
        ("-1 days +01:00:00", datetime.timedelta(days=-1, hours=1)),
        ("-1 years -2 mons +3 days 04:05:06.7",
         datetime.timedelta(days=-425 + 3, hours=4, minutes=5, seconds=6, microseconds=700000)),
        ("1 year 1 mon 1 day 02:03:04", datetime.timedelta(days=365 + 30 + 1, hours=2, minutes=3, seconds=4)),
        ("-00:00:00.000001", datetime.timedelta(microseconds=-1)),
        ("100:00:00", datetime.timedelta(hours=100)),
        ("00:00:00", datetime.timedelta(0)),
        ("1 day ", datetime.timedelta(days=1)),
        # the engine's own form: one leading minus for an interval negative throughout
        ("-1 year 2 mons 3 days 04:05:06.700000",
         datetime.timedelta(days=-(365 + 60 + 3), hours=-4, minutes=-5, seconds=-6, microseconds=-700000)),
        ("-1 day 23:59:59.999999", datetime.timedelta(days=-2, microseconds=1)),
    ],
)
def test_parse_interval_examples(text, expected):
    assert dbapi._parse_interval(text) == expected


@pytest.mark.parametrize("text", ["garbage", "1 fortnight", "", "1 day garbage", "1:2:3"])
def test_parse_interval_refuses_what_it_cannot_read(text):
    with pytest.raises(ValueError):
        dbapi._parse_interval(text)


@pytest.mark.parametrize("text", ["infinity", "-infinity", " infinity "])
def test_parse_interval_infinity_does_not_fit_a_timedelta(text):
    """An infinite interval used to read as timedelta(0)."""
    with pytest.raises(OverflowError):
        dbapi._parse_interval(text)


# -- _columns_info ----------------------------------------------------------------------


@given(st.lists(st.tuples(st.text(max_size=5), st.sampled_from([16, 17, 20, 23, 25, 1114, 1184, 1186, 1700, 2950, 3802, 1009, 1231])), max_size=6))
def test_columns_info_description_and_plan(cols):
    columns = [{"name": n, "oid": o} for n, o in cols]
    description, plan = asyncapi._columns_info(columns)
    assert description == [(n, o, None, None, None, None, None) for n, o in cols]
    assert plan == dbapi._plan_for_oids(tuple(o for _, o in cols))
    again = asyncapi._columns_info([dict(c) for c in columns])
    assert again[0] is description
    assert again[1] is plan


def test_columns_info_is_keyed_by_name_and_oid():
    a = asyncapi._columns_info([{"name": "x_qa", "oid": 23}])
    b = asyncapi._columns_info([{"name": "y_qa", "oid": 23}])
    c = asyncapi._columns_info([{"name": "x_qa", "oid": 25}])
    assert a[0][0][0] == "x_qa" and b[0][0][0] == "y_qa"
    assert a[0][0][1] == 23 and c[0][0][1] == 25
    assert a[0] is not b[0] and a[0] is not c[0]


def test_columns_info_tolerates_missing_keys():
    description, plan = asyncapi._columns_info([{"name": "only_name_qa"}, {"oid": 1700}])
    assert description == [("only_name_qa", 0, None, None, None, None, None), ("", 1700, None, None, None, None, None)]
    assert [entry[0] for entry in plan] == [1]
    assert asyncapi._columns_info([]) == ([], ())


def test_columns_info_oid_strings_are_ints():
    description, plan = asyncapi._columns_info([{"name": 5, "oid": "1700"}])
    assert description == [("5", 1700, None, None, None, None, None)]
    assert [entry[0] for entry in plan] == [0]


def test_columns_info_cache_is_bounded(monkeypatch):
    monkeypatch.setattr(asyncapi, "_COLUMN_INFO", {})
    for i in range(4096):
        asyncapi._columns_info([{"name": f"c{i}", "oid": 23}])
    assert len(asyncapi._COLUMN_INFO) == 4096
    asyncapi._columns_info([{"name": "one_more", "oid": 23}])
    assert len(asyncapi._COLUMN_INFO) == 1
    kept = asyncapi._columns_info([{"name": "one_more", "oid": 23}])
    assert kept is asyncapi._columns_info([{"name": "one_more", "oid": 23}])


# -- DSN building -----------------------------------------------------------------------


_DSN_WORD = st.text(alphabet=string.ascii_lowercase + string.digits + "_-.", min_size=1, max_size=8)


@given(st.one_of(st.none(), _DSN_WORD), st.one_of(st.none(), _DSN_WORD),
       st.one_of(st.none(), st.integers(1, 65535)), st.one_of(st.none(), _DSN_WORD))
def test_build_dsn_components_override_the_url(user, host, port, database):
    """Each keyword replaces its component and leaves the others as the URL has
    them; naming a user drops the URL's password (it belonged to the old user)."""
    from urllib.parse import urlsplit

    dsn = dbapi._build_dsn("postgresql://u0:p0@h0:1/d0", user, None, host, port, database, {})
    parts = urlsplit(dsn)
    assert parts.scheme == "postgresql"
    assert parts.hostname == (host or "h0")
    assert parts.port == (port or 1)
    assert parts.username == (user or "u0")
    assert parts.password == (None if user else "p0")
    assert parts.path == "/" + (database or "d0")


def test_build_dsn_password_override_replaces_only_the_password():
    from urllib.parse import urlsplit

    parts = urlsplit(dbapi._build_dsn("postgresql://u:p@h/d", None, "new", None, None, None, {}))
    assert (parts.username, parts.password) == ("u", "new")


@given(st.dictionaries(_DSN_WORD, _DSN_WORD, max_size=3))
def test_build_dsn_extra_become_query(extra):
    from urllib.parse import parse_qsl, urlsplit

    dsn = dbapi._build_dsn("postgresql://u@h:5/d?sslmode=disable", None, None, None, None, None, extra)
    query = dict(parse_qsl(urlsplit(dsn).query))
    assert query["sslmode"] == "disable"
    for key, value in extra.items():
        assert query[key] == value


def test_build_dsn_without_dsn():
    assert dbapi._build_dsn("", "u", "p", "h", 5, "d", {}) == "postgresql://u:p@h:5/d"
    assert dbapi._build_dsn("", None, None, "h", None, None, {}) == "postgresql://h"
    assert dbapi._build_dsn("postgresql://[::1]:5432/d", None, None, None, 6, None, {}) == "postgresql://[::1]:6/d"
    assert dbapi._build_dsn("postgresql://[::1]/d", None, None, None, None, None, {}) == "postgresql://[::1]/d"
    assert dbapi._build_dsn("postgresql://h/d", None, "q", None, None, None, {}) == "postgresql://:q@h/d"


@given(
    st.text(st.characters(blacklist_categories=("Cs",), blacklist_characters="\x00"), max_size=12),
    st.text(st.characters(blacklist_categories=("Cs",), blacklist_characters="\x00"), min_size=1, max_size=12),
)
@example("a/b", "u")
@example("q?x", "u")
@example("h#s", "u")
@example("100%", "u@x")
def test_build_dsn_escapes_special_characters(password, user):
    """A user, password or database keyword with @ / ? # % : used to be spliced into
    the URL unescaped and no longer parsed back to itself."""
    from urllib.parse import unquote, urlsplit

    dsn = dbapi._build_dsn("postgresql://h/d", user, password, None, None, user + "/db?x", {})
    parts = urlsplit(dsn)
    assert unquote(parts.username or "") == user
    assert unquote(parts.password or "") == password
    assert parts.hostname == "h"
    assert unquote(parts.path) == "/" + user + "/db?x"
    assert parts.query == ""
