"""pgflowrs.dbapi vs psycopg2: the same statements through both drivers must
produce the same values.

Each test runs a query (and, where the value round-trips, an INSERT then
SELECT) through psycopg2 and through pgflowrs and compares the rows. This is
the PEP 249 conformance claim in executable form: pyformat placeholders,
parameter binding by the declared column type, error classes, rowcount and
fetch semantics all agree with the reference driver.

The two drivers hand back different Python shapes for the same column (psycopg2
returns tuples, Decimal and datetime; the engine returns JSON-decoded lists,
strings and ISO text), so comparisons go through `_canon`, which normalises a
row to one comparable form. A failed statement aborts its transaction, so a
test that expects an error must roll the failing driver back before reusing it.

Both drivers hold their transactions open until commit/rollback (PEP 249
autocommit=False), so a test that touches a table through one driver must not
touch the same table through the other while that transaction is open (the
second driver's DDL waits on the first's lock). Every round-trip test gives
each driver its own table; read-only statements need no such care.

psycopg2 is a test-only dependency (pyproject.toml, test extra); the suite
skips cleanly when it is absent.
"""

from __future__ import annotations

import datetime
import decimal
import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from pgflowrs import dbapi as pg


@pytest.fixture()
def pg2(dsn):
    """A psycopg2 connection; closed after the test."""
    c = psycopg2.connect(dsn)
    try:
        yield c
    finally:
        c.close()


def _canon(v):
    """Normalise one value to a driver-independent comparable form."""
    if isinstance(v, tuple):
        return [_canon(x) for x in v]
    if isinstance(v, list):
        return [_canon(x) for x in v]
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, datetime.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(datetime.timezone.utc)
            return v.isoformat().replace("+00:00", "Z")
        return v.isoformat()
    if isinstance(v, (datetime.date, datetime.time)):
        return v.isoformat()
    return v


def _rows(cur) -> list:
    return [_canon(r) for r in cur.fetchall()]


def _one(cur):
    row = cur.fetchone()
    return None if row is None else _canon(row)


# -- parameter binding -------------------------------------------------------


def test_int_binds_by_width(pg2, conn):
    # int2/int4/int8 columns refuse a wider int; the driver must narrow.
    sql = "SELECT %s::int2, %s::int4, %s::int8"
    args = (32767, 2147483647, 2**62)
    p = pg2.cursor()
    g = conn.cursor()
    p.execute(sql, args)
    g.execute(sql, args)
    assert _one(g) == _one(p)


def test_text_and_bool(pg2, conn):
    sql = "SELECT %s::text, %s::bool"
    args = ("x", True)
    p = pg2.cursor()
    g = conn.cursor()
    p.execute(sql, args)
    g.execute(sql, args)
    assert _one(g) == _one(p)


def test_none_param(pg2, conn):
    sql = "SELECT %s IS NULL"
    p = pg2.cursor()
    g = conn.cursor()
    p.execute(sql, (None,))
    g.execute(sql, (None,))
    assert _one(g) == _one(p) == [True]


def test_named_param(pg2, conn):
    sql = "SELECT %(v)s::int, %(w)s::text"
    args = {"v": 7, "w": "n"}
    p = pg2.cursor()
    g = conn.cursor()
    p.execute(sql, args)
    g.execute(sql, args)
    assert _one(g) == _one(p)


def test_percent_escaping(pg2, conn):
    # A literal % inside a string must survive (as %% -> %): psycopg2 collapses
    # the pair once arguments are given, even an empty tuple, which is what
    # SQLAlchemy always passes (it doubles every % of a text()).
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("SELECT '50%%' AS v", ())
    g.execute("SELECT '50%%' AS v", ())
    assert _one(g) == _one(p)


# -- type round-trips through a real column -----------------------------------


def test_numeric_roundtrip(pg2, conn):
    d = decimal.Decimal("123.45")
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_num_p (n numeric(10,2))")
    g.execute("CREATE TABLE _cf_num_g (n numeric(10,2))")
    p.execute("INSERT INTO _cf_num_p VALUES (%s)", (d,))
    g.execute("INSERT INTO _cf_num_g VALUES (%s)", (d,))
    p.execute("SELECT n FROM _cf_num_p")
    g.execute("SELECT n FROM _cf_num_g")
    assert _one(g) == _one(p) == ["123.45"]
    p.execute("DROP TABLE _cf_num_p")
    g.execute("DROP TABLE _cf_num_g")


def test_datetime_roundtrip(pg2, conn):
    args = (
        datetime.datetime(2026, 1, 2, 3, 4, 5),
        datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
        datetime.date(2026, 1, 2),
        datetime.time(3, 4, 5),
    )
    p = pg2.cursor()
    g = conn.cursor()
    p.execute(
        "CREATE TABLE _cf_dt_p (ts timestamp, tstz timestamptz, d date, t time)"
    )
    g.execute(
        "CREATE TABLE _cf_dt_g (ts timestamp, tstz timestamptz, d date, t time)"
    )
    p.execute("INSERT INTO _cf_dt_p VALUES (%s, %s, %s, %s)", args)
    g.execute("INSERT INTO _cf_dt_g VALUES (%s, %s, %s, %s)", args)
    p.execute("SELECT ts, tstz, d, t FROM _cf_dt_p")
    g.execute("SELECT ts, tstz, d, t FROM _cf_dt_g")
    pg_row = _one(g)
    p_row = _one(p)
    # timestamp, date and time render identically; timestamptz compares by
    # epoch because the drivers render the same instant with different text.
    assert pg_row[0] == p_row[0] == "2026-01-02T03:04:05"
    assert pg_row[2] == p_row[2] == "2026-01-02"
    assert pg_row[3] == p_row[3] == "03:04:05"
    p.execute("SELECT extract(epoch FROM tstz) FROM _cf_dt_p")
    g.execute("SELECT extract(epoch FROM tstz) FROM _cf_dt_g")
    assert _one(g) == _one(p)
    p.execute("DROP TABLE _cf_dt_p")
    g.execute("DROP TABLE _cf_dt_g")


def test_json_roundtrip(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_j_p (j jsonb)")
    g.execute("CREATE TABLE _cf_j_g (j jsonb)")
    p.execute("INSERT INTO _cf_j_p VALUES (%s)", ('{"a": 1, "b": [1,2]}',))
    g.execute("INSERT INTO _cf_j_g VALUES (%s)", ('{"a": 1, "b": [1,2]}',))
    p.execute("SELECT j FROM _cf_j_p")
    g.execute("SELECT j FROM _cf_j_g")
    assert _one(g) == _one(p) == [{"a": 1, "b": [1, 2]}]
    p.execute("DROP TABLE _cf_j_p")
    g.execute("DROP TABLE _cf_j_g")


def test_array_roundtrip(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_arr_p (a text[], b int[], c float8[])")
    g.execute("CREATE TABLE _cf_arr_g (a text[], b int[], c float8[])")
    p.execute(
        "INSERT INTO _cf_arr_p VALUES (%s, %s, %s)",
        (["x", "y"], [1, 2], [1.5, 2.5]),
    )
    g.execute(
        "INSERT INTO _cf_arr_g VALUES (%s, %s, %s)",
        (["x", "y"], [1, 2], [1.5, 2.5]),
    )
    p.execute("SELECT a, b, c FROM _cf_arr_p")
    g.execute("SELECT a, b, c FROM _cf_arr_g")
    assert _one(g) == _one(p) == [["x", "y"], [1, 2], [1.5, 2.5]]
    p.execute("DROP TABLE _cf_arr_p")
    g.execute("DROP TABLE _cf_arr_g")


def test_uuid_roundtrip(pg2, conn):
    u = uuid.uuid4()
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_uuid_p (u uuid)")
    g.execute("CREATE TABLE _cf_uuid_g (u uuid)")
    p.execute("INSERT INTO _cf_uuid_p VALUES (%s)", (str(u),))
    g.execute("INSERT INTO _cf_uuid_g VALUES (%s)", (str(u),))
    p.execute("SELECT u FROM _cf_uuid_p")
    g.execute("SELECT u FROM _cf_uuid_g")
    assert str(_one(g)[0]) == str(_one(p)[0]) == str(u)
    p.execute("DROP TABLE _cf_uuid_p")
    g.execute("DROP TABLE _cf_uuid_g")


# -- error classes ------------------------------------------------------------


def test_syntax_error_class(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    with pytest.raises(psycopg2.ProgrammingError):
        p.execute("SELEC 1")
    with pytest.raises(pg.ProgrammingError):
        g.execute("SELEC 1")


def test_integrity_error_class(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_pk_p (id int PRIMARY KEY)")
    g.execute("CREATE TABLE _cf_pk_g (id int PRIMARY KEY)")
    p.execute("INSERT INTO _cf_pk_p VALUES (%s)", (1,))
    g.execute("INSERT INTO _cf_pk_g VALUES (%s)", (1,))
    # Commit the seed so a failed second insert only aborts that statement,
    # not the table creation.
    p.connection.commit()
    conn.commit()
    with pytest.raises(psycopg2.IntegrityError):
        p.execute("INSERT INTO _cf_pk_p VALUES (%s)", (1,))
    with pytest.raises(pg.IntegrityError):
        g.execute("INSERT INTO _cf_pk_g VALUES (%s)", (1,))
    # The failed insert aborts each driver's transaction; roll back before
    # reusing either connection.
    p.execute("ROLLBACK")
    conn.rollback()
    p.execute("DROP TABLE _cf_pk_p")
    p.connection.commit()
    g.execute("DROP TABLE _cf_pk_g")
    conn.commit()


def test_mixed_params_rejected(pg2, conn):
    # psycopg2 rejects mixing positional and named placeholders; match it.
    p = pg2.cursor()
    g = conn.cursor()
    with pytest.raises(psycopg2.ProgrammingError):
        p.execute("SELECT %s AS a, %(v)s AS b", (1, {"v": 2}))
    with pytest.raises(pg.ProgrammingError):
        g.execute("SELECT %s AS a, %(v)s AS b", (1, {"v": 2}))


# -- cursor semantics ---------------------------------------------------------


def test_rowcount(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_rc_p (id int, v text)")
    g.execute("CREATE TABLE _cf_rc_g (id int, v text)")
    p.execute("INSERT INTO _cf_rc_p VALUES (%s, %s), (%s, %s)", (1, "a", 2, "b"))
    g.execute("INSERT INTO _cf_rc_g VALUES (%s, %s)", (1, "a"))
    g.execute("INSERT INTO _cf_rc_g VALUES (%s, %s)", (2, "b"))
    p.execute("SELECT id FROM _cf_rc_p")
    g.execute("SELECT id FROM _cf_rc_g")
    assert p.rowcount == g.rowcount == 2
    p.execute("UPDATE _cf_rc_p SET v = %s", ("c",))
    g.execute("UPDATE _cf_rc_g SET v = %s", ("c",))
    assert p.rowcount == g.rowcount == 2
    p.execute("DROP TABLE _cf_rc_p")
    g.execute("DROP TABLE _cf_rc_g")


def test_fetch_sequence(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_f_p (n int)")
    g.execute("CREATE TABLE _cf_f_g (n int)")
    p.executemany("INSERT INTO _cf_f_p VALUES (%s)", [(1,), (2,), (3,), (4,), (5,)])
    g.executemany("INSERT INTO _cf_f_g VALUES (%s)", [(1,), (2,), (3,), (4,), (5,)])
    p.execute("SELECT n FROM _cf_f_p ORDER BY n")
    g.execute("SELECT n FROM _cf_f_g ORDER BY n")
    assert _one(g) == _one(p) == [1]
    assert _canon(g.fetchmany(2)) == _canon(p.fetchmany(2)) == [[2], [3]]
    assert _canon(g.fetchall()) == _canon(p.fetchall()) == [[4], [5]]
    assert g.fetchone() is None
    assert p.fetchone() is None
    p.execute("DROP TABLE _cf_f_p")
    g.execute("DROP TABLE _cf_f_g")


def test_cursor_iteration(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_i_p (n int)")
    g.execute("CREATE TABLE _cf_i_g (n int)")
    p.execute("INSERT INTO _cf_i_p VALUES (1), (2), (3)")
    g.execute("INSERT INTO _cf_i_g VALUES (1), (2), (3)")
    p.execute("SELECT n FROM _cf_i_p ORDER BY n")
    g.execute("SELECT n FROM _cf_i_g ORDER BY n")
    assert [list(r) for r in p] == [list(r) for r in g] == [[1], [2], [3]]
    p.execute("DROP TABLE _cf_i_p")
    g.execute("DROP TABLE _cf_i_g")


def test_executemany(pg2, conn):
    p = pg2.cursor()
    g = conn.cursor()
    p.execute("CREATE TABLE _cf_em_p (id int, v text)")
    g.execute("CREATE TABLE _cf_em_g (id int, v text)")
    p.executemany(
        "INSERT INTO _cf_em_p VALUES (%s, %s)", [(1, "a"), (2, "b"), (3, "c")]
    )
    g.executemany(
        "INSERT INTO _cf_em_g VALUES (%s, %s)", [(1, "a"), (2, "b"), (3, "c")]
    )
    p.execute("SELECT id, v FROM _cf_em_p ORDER BY id")
    g.execute("SELECT id, v FROM _cf_em_g ORDER BY id")
    assert _rows(g) == _rows(p) == [[1, "a"], [2, "b"], [3, "c"]]
    p.execute("DROP TABLE _cf_em_p")
    g.execute("DROP TABLE _cf_em_g")