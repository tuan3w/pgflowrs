"""Types the engine has no binary codec for, through the DBAPI and the asyncio driver.

SQLAlchemy's own suite exercises these types (inet, money, bit, tsvector, hstore,
citext, "char", timetz, multi-dimensional arrays, enums, domains, reg*) and the
reference drivers return the server's own rendering of them, as the engine now
does: a type without a binary codec is requested and bound in text format, so
the server renders and parses it. Each test runs against both drivers.
"""

from __future__ import annotations

import asyncio
import datetime
import ipaddress
from decimal import Decimal

import pytest

from pgflowrs import asyncapi, dbapi

psycopg2 = pytest.importorskip("psycopg2")

TZ_PLUS_530 = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
TZ_MINUS_8 = datetime.timezone(datetime.timedelta(hours=-8))


@pytest.fixture(scope="module", autouse=True)
def _extensions(dsn: str):
    admin = psycopg2.connect(dsn)
    admin.autocommit = True
    cur = admin.cursor()
    cur.execute("CREATE EXTENSION IF NOT EXISTS hstore")
    cur.execute("CREATE EXTENSION IF NOT EXISTS citext")
    admin.close()


@pytest.fixture(params=["sync", "async"])
def query(request: pytest.FixtureRequest, dsn: str):
    """``query(sql, params) -> (rows, type_codes)`` over one connection of the
    driver under test; the connection rolls back and closes after the test."""
    if request.param == "sync":
        conn = dbapi.connect(dsn)
        cur = conn.cursor()

        def run_sync(sql: str, params=()):
            cur.execute(sql, params)
            if cur.description is None:
                return None, []
            return cur.fetchall(), [d[1] for d in cur.description]

        yield run_sync
        conn.rollback()
        conn.close()
        return

    loop = asyncio.new_event_loop()
    conn = loop.run_until_complete(asyncapi.connect(dsn))
    cur = conn.cursor()

    async def go(sql: str, params):
        await cur.execute(sql, params)
        if cur.description is None:
            return None, []
        return await cur.fetchall(), [d[1] for d in cur.description]

    def run_async(sql: str, params=()):
        return loop.run_until_complete(go(sql, params))

    yield run_async
    loop.run_until_complete(conn.rollback())
    loop.run_until_complete(conn.close())
    loop.close()


def one(query, sql: str, params=()):
    rows, _ = query(sql, params)
    assert len(rows) == 1
    return tuple(rows[0])


# -- "char" ---------------------------------------------------------------------------------


def test_empty_char_is_the_empty_string_not_nul(query) -> None:
    """The binary form of the empty "char" is one NUL byte: pg_attribute.attgenerated
    and attidentity are "char" and SQLAlchemy reflects a Computed/Identity column
    for every truthy value."""
    assert one(query, "SELECT ''::\"char\", 'a'::\"char\", 'ab'::\"char\"") == (
        "",
        "a",
        "a",
    )


def test_char_column_of_the_catalog_is_empty_for_a_plain_column(query) -> None:
    query(
        "CREATE TEMP TABLE qa_char (id int, g int GENERATED ALWAYS AS (id + 1) STORED)"
    )
    rows, _ = query(
        "SELECT attname, attgenerated, attidentity FROM pg_attribute "
        "WHERE attrelid = 'qa_char'::regclass AND attnum > 0 ORDER BY attnum"
    )
    assert [tuple(r) for r in rows] == [("id", "", ""), ("g", "s", "")]


def test_char_roundtrips_through_a_parameter(query) -> None:
    assert one(query, 'SELECT %s::"char", %s::"char"', ("", "x")) == ("", "x")
    assert one(query, "SELECT ARRAY[''::\"char\", 'a'::\"char\"]") == (["", "a"],)


# -- results in text format -----------------------------------------------------------------


RESULTS = [
    ("'10.0.0.1'::inet", ipaddress.ip_address("10.0.0.1")),
    ("'10.0.0.1/24'::inet", ipaddress.ip_interface("10.0.0.1/24")),
    ("'::1'::inet", ipaddress.ip_address("::1")),
    ("'10.0.0.0/8'::cidr", ipaddress.ip_network("10.0.0.0/8")),
    ("'fe80::/10'::cidr", ipaddress.ip_network("fe80::/10")),
    ("'08:00:2b:01:02:03'::macaddr", "08:00:2b:01:02:03"),
    ("'08:00:2b:01:02:03:04:05'::macaddr8", "08:00:2b:01:02:03:04:05"),
    ("'$12.30'::money", "$12.30"),
    ("B'0101'::bit(4)", "0101"),
    ("B'01'::varbit", "01"),
    ("'a b'::tsvector", "'a' 'b'"),
    ("'a & b'::tsquery", "'a' & 'b'"),
    ("'$.a'::jsonpath", '$."a"'),
    ("'x=>1'::hstore", '"x"=>"1"'),
    ("'Ab'::citext", "Ab"),
    ("'pg_class'::regclass", "pg_class"),
    ("'int4'::regtype", "integer"),
    ("int4range(1, 5)", dbapi.Range(1, 5)),
    ("'(1,2)'::point", "(1,2)"),
]


@pytest.mark.parametrize("expr,expected", RESULTS, ids=[r[0] for r in RESULTS])
def test_exotic_scalar_results(query, expr: str, expected) -> None:
    assert one(query, f"SELECT {expr}") == (expected,)
    assert one(query, f"SELECT {expr} WHERE true") == (expected,)


def test_type_code_is_the_column_oid_of_every_type(query) -> None:
    _, codes = query(
        "SELECT '1.2.3.4'::inet, '1.2.3.0/24'::cidr, '$1'::money, B'1'::bit(1), '1'::\"char\", "
        "'12:00+01'::timetz, 'a'::tsvector, 'x=>1'::hstore, 'a'::citext, 1::oid, 'pg_class'::regclass, "
        "ARRAY['1.2.3.4']::inet[], ARRAY[[1,2]], int4range(1,2)"
    )
    assert codes == [
        869,
        650,
        790,
        1560,
        18,
        1266,
        3614,
        codes[7],
        codes[8],
        26,
        2205,
        1041,
        1007,
        3904,
    ]


def test_timetz_result_carries_its_zone(query) -> None:
    got = one(
        query,
        "SELECT '12:00:00+05:30'::timetz, '04:05:06.789-08'::timetz, '00:00:00+00'::timetz",
    )
    assert got == (
        datetime.time(12, 0, tzinfo=TZ_PLUS_530),
        datetime.time(4, 5, 6, 789000, tzinfo=TZ_MINUS_8),
        datetime.time(0, 0, tzinfo=datetime.timezone.utc),
    )
    assert got[0].utcoffset() == datetime.timedelta(hours=5, minutes=30)
    assert got[1].utcoffset() == datetime.timedelta(hours=-8)


def test_null_exotic_results_are_none(query) -> None:
    assert one(
        query,
        'SELECT NULL::inet, NULL::money, NULL::timetz, NULL::inet[], NULL::"char"',
    ) == (
        None,
        None,
        None,
        None,
        None,
    )


# -- arrays ---------------------------------------------------------------------------------


def test_multi_dimensional_arrays_nest_by_dimension(query) -> None:
    got = one(
        query,
        "SELECT ARRAY[[1,2],[3,4]], ARRAY[[['a'],['b']],[['c'],['d']]], "
        "ARRAY[[1.5,2],[3,4]]::numeric[], ARRAY[[true,false]], ARRAY[[NULL,'x']], '{}'::int[]",
    )
    assert got == (
        [[1, 2], [3, 4]],
        [[["a"], ["b"]], [["c"], ["d"]]],
        [[Decimal("1.5"), Decimal(2)], [Decimal(3), Decimal(4)]],
        [[True, False]],
        [[None, "x"]],
        [],
    )


def test_multi_dimensional_array_elements_are_decoded_like_flat_ones(query) -> None:
    got = one(
        query,
        "SELECT ARRAY[['2020-01-02'::date],['2021-02-03'::date]], "
        "ARRAY[['12:00'::time],['13:30:15.5'::time]], "
        "ARRAY[[gen_random_uuid()]]::text[]",
    )
    assert got[0] == [[datetime.date(2020, 1, 2)], [datetime.date(2021, 2, 3)]]
    assert got[1] == [[datetime.time(12, 0)], [datetime.time(13, 30, 15, 500000)]]


def test_text_arrays_keep_unicode_quotes_and_nulls(query) -> None:
    assert one(
        query,
        "SELECT ARRAY[['mää'],['möö']], ARRAY['thr''ee', 'révé 🐍 illé', 'a \"b\" \\ c', 'x,y', '{z}'], "
        "ARRAY['NULL', NULL, 'a b', '']",
    ) == (
        [["mää"], ["möö"]],
        ["thr'ee", "révé 🐍 illé", 'a "b" \\ c', "x,y", "{z}"],
        ["NULL", None, "a b", ""],
    )


def test_array_with_dimension_decoration(query) -> None:
    assert one(
        query, "SELECT '[0:1]={x,y}'::text[], '[1:2][1:2]={{1,2},{3,4}}'::int[]"
    ) == (
        ["x", "y"],
        [[1, 2], [3, 4]],
    )


def test_arrays_of_types_without_a_binary_codec(query) -> None:
    got = one(
        query,
        "SELECT ARRAY['10.0.0.1', '10.0.0.1/24']::inet[], ARRAY['10.0.0.0/8']::cidr[], "
        "ARRAY['12:00:00+05:30']::timetz[], ARRAY['$1.50', NULL]::money[], "
        "ARRAY[B'01', B'10'], ARRAY['a b']::tsvector[], ARRAY['x=>1']::hstore[], "
        "ARRAY[['08:00:2b:01:02:03']]::macaddr[], ARRAY[int4range(1, 3)], ARRAY['pg_class']::regclass[]",
    )
    assert got == (
        [ipaddress.ip_address("10.0.0.1"), ipaddress.ip_interface("10.0.0.1/24")],
        [ipaddress.ip_network("10.0.0.0/8")],
        [datetime.time(12, 0, tzinfo=TZ_PLUS_530)],
        ["$1.50", None],
        ["01", "10"],
        ["'a' 'b'"],
        ['"x"=>"1"'],
        [["08:00:2b:01:02:03"]],
        [dbapi.Range(1, 3)],
        ["pg_class"],
    )


def test_box_arrays_split_on_their_own_delimiter(query) -> None:
    assert one(query, "SELECT ARRAY['(1,2),(0,1)'::box, '(4,5),(3,4)'::box]") == (
        ["(1,2),(0,1)", "(4,5),(3,4)"],
    )


# -- enums and domains ----------------------------------------------------------------------


@pytest.fixture()
def user_types(query):
    query("CREATE TYPE pg_temp.qa_mood AS ENUM ('sad', 'ok', 'happy, very')")
    query("CREATE DOMAIN pg_temp.qa_posint AS integer CHECK (VALUE > 0)")
    query("CREATE DOMAIN pg_temp.qa_label AS text")
    query("CREATE DOMAIN pg_temp.qa_addr AS inet")
    query(
        "CREATE TEMP TABLE qa_user (id serial PRIMARY KEY, mood pg_temp.qa_mood, moods pg_temp.qa_mood[], "
        "n pg_temp.qa_posint, ns pg_temp.qa_posint[], l pg_temp.qa_label, a pg_temp.qa_addr, "
        "grid pg_temp.qa_posint[][])"
    )
    return query


def test_enum_domain_and_their_arrays_roundtrip(user_types) -> None:
    query = user_types
    query(
        "INSERT INTO qa_user (mood, moods, n, ns, l, a, grid) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (
            "happy, very",
            ["sad", "happy, very", None],
            7,
            [1, 2, 3],
            "label",
            ipaddress.ip_address("10.0.0.9"),
            [[1, 2], [3, 4]],
        ),
    )
    assert one(query, "SELECT mood, moods, n, ns, l, a, grid FROM qa_user") == (
        "happy, very",
        ["sad", "happy, very", None],
        7,
        [1, 2, 3],
        "label",
        ipaddress.ip_address("10.0.0.9"),
        [[1, 2], [3, 4]],
    )


def test_domain_parameter_travels_in_its_base_type_form(user_types) -> None:
    query = user_types
    query("INSERT INTO qa_user (n) VALUES (%s)", (5,))
    assert one(query, "SELECT id FROM qa_user WHERE n = %s", (5,)) == (1,)
    assert one(
        query, "SELECT count(*) FROM qa_user WHERE n = ANY(%s)", ([4, 5, 6],)
    ) == (1,)


# -- binds in text format -------------------------------------------------------------------


BINDS = [
    ("inet", "10.0.0.1/24", ipaddress.ip_interface("10.0.0.1/24")),
    (
        "inet",
        ipaddress.ip_interface("10.0.0.1/24"),
        ipaddress.ip_interface("10.0.0.1/24"),
    ),
    ("inet", ipaddress.ip_address("::1"), ipaddress.ip_address("::1")),
    ("cidr", ipaddress.ip_network("10.0.0.0/8"), ipaddress.ip_network("10.0.0.0/8")),
    ("macaddr", "08:00:2b:01:02:03", "08:00:2b:01:02:03"),
    ("macaddr8", "08:00:2b:01:02:03:04:05", "08:00:2b:01:02:03:04:05"),
    ("money", "12.50", "$12.50"),
    ("money", 12, "$12.00"),
    ("money", 1.5, "$1.50"),
    ("bit(4)", "0101", "0101"),
    ("varbit", "010", "010"),
    ("tsvector", "a b", "'a' 'b'"),
    ("tsquery", "a & b", "'a' & 'b'"),
    ("jsonpath", "$.a", '$."a"'),
    ("hstore", '"x"=>"1"', '"x"=>"1"'),
    ("citext", "Ab", "Ab"),
    ("regclass", "pg_class", "pg_class"),
    ("regtype", "int4", "integer"),
    ("int4range", "[1,5)", dbapi.Range(1, 5)),
    ("timetz", "12:00:00+05:30", datetime.time(12, 0, tzinfo=TZ_PLUS_530)),
    (
        "timetz",
        datetime.time(1, 2, 3, tzinfo=TZ_MINUS_8),
        datetime.time(1, 2, 3, tzinfo=TZ_MINUS_8),
    ),
    ("point", "(1,2)", "(1,2)"),
]


@pytest.mark.parametrize(
    "sql_type,value,expected",
    BINDS,
    ids=[f"{b[0]}-{type(b[1]).__name__}" for b in BINDS],
)
def test_exotic_parameters_bind_in_text_format(
    query, sql_type: str, value, expected
) -> None:
    assert one(query, f"SELECT %s::{sql_type}", (value,)) == (expected,)


def test_exotic_parameter_compared_in_a_where_clause(query) -> None:
    query("CREATE TEMP TABLE qa_net (id int, n inet, c citext, m macaddr)")
    query(
        "INSERT INTO qa_net VALUES (%s, %s, %s, %s)",
        (1, ipaddress.ip_address("192.168.1.1"), "Hello", "08:00:2b:01:02:03"),
    )
    assert one(query, "SELECT id FROM qa_net WHERE n = %s", ("192.168.1.1",)) == (1,)
    assert one(query, "SELECT id FROM qa_net WHERE c = %s", ("hello",)) == (1,)
    assert one(query, "SELECT id FROM qa_net WHERE m = %s", ("08:00:2b:01:02:03",)) == (
        1,
    )


def test_array_parameters_of_any_dimension_and_element_type(query) -> None:
    assert one(
        query,
        "SELECT %s::int[], %s::text[], %s::inet[], %s::citext[], %s::numeric[], %s::text[]",
        (
            [[1, 2], [3, 4]],
            "{a,b}",
            [ipaddress.ip_address("10.0.0.1"), None],
            ["NULL", None, "a b", "", 'q"t\\'],
            [[1.5, 2], [3, 4]],
            [["a"], ["b"]],
        ),
    ) == (
        [[1, 2], [3, 4]],
        ["a", "b"],
        [ipaddress.ip_address("10.0.0.1"), None],
        ["NULL", None, "a b", "", 'q"t\\'],
        [[Decimal("1.5"), Decimal(2)], [Decimal(3), Decimal(4)]],
        [["a"], ["b"]],
    )


def test_text_array_literal_parameter_is_a_path_for_json_operators(query) -> None:
    """SQLAlchemy sends ``'{a,b}'`` for ``data #> $1``."""
    assert one(query, "SELECT %s::jsonb #>> %s", ('{"a": {"b": "deep"}}', "{a,b}")) == (
        "deep",
    )
    assert one(
        query, "SELECT %s::jsonb #>> %s", ('{"a": {"b": "deep"}}', ["a", "b"])
    ) == ("deep",)


def test_json_parameter_keeps_the_text_it_was_sent_as(query) -> None:
    """json stores its input verbatim: re-serialising it changed `[1, 2, 3]` to `[1,2,3]`."""
    text = '{"k1":   {"r6v1": [1, 2, 3]}}'
    assert one(
        query, "SELECT %s::json::text, (%s::json #>> %s)", (text, text, ["k1", "r6v1"])
    ) == (
        text,
        "[1, 2, 3]",
    )
    assert one(query, "SELECT (%s::json[])[1]::text", (['{"a":  1}', "[1]"],)) == (
        '{"a":  1}',
    )
    assert one(query, "SELECT %s::jsonb::text", (text,)) == (
        '{"k1": {"r6v1": [1, 2, 3]}}',
    )


def test_json_scalars_bind_as_json(query) -> None:
    assert one(query, "SELECT %s::jsonb, %s::jsonb, %s::json", (5, True, 1.5)) == (
        5,
        True,
        1.5,
    )


def test_bool_and_numbers_bind_to_text_declared_parameters(query) -> None:
    assert one(query, "SELECT %s::text, %s::text", (True, 12)) == ("true", "12")


def test_unparsable_strings_reach_the_server_for_a_proper_error(query) -> None:
    with pytest.raises(dbapi.DataError):
        query("SELECT %s::uuid", ("not-a-uuid",))
