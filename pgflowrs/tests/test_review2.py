"""Regressions of the second review of the write path and the lazy transaction block.

Each test names the defect it pins; all of them fail on the tree as the campaign left it
(``merged6``).

* the ORM's lazy transaction block ignored a REPEATABLE READ / SERIALIZABLE default
  (database, role or server setting) and read outside the block;
* ``prepare_fitting`` answered a failed Parse inside a transaction block with a ROLLBACK,
  discarding the block's earlier writes while the caller believed it was still in it;
* a statement the engine refused before its flight went out left ``in_transaction`` set
  with no ``BEGIN`` sent, so the following statements autocommitted;
* the lazy classifier let transaction-scoped SELECTs (``pg_try_advisory_xact_lock``,
  ``now()``, ``txid_current()``) run outside the block;
* ``executemany`` through the ``unnest`` form: a time-zone offset that puts the UTC moment
  beyond year 9999 aborted the process, NUMERIC text that is no number was stored as
  garbage digits, a huge exponent allocated gigabytes, an integer past int8 lost its digits
  in a NUMERIC column, a ``real`` out of range became Infinity, an offset of ``+05:99`` was
  taken, one malformed call disabled the ``unnest`` form of its statement, an empty batch
  was reported as ragged.
"""

from __future__ import annotations

import asyncio
import decimal
import os
import subprocess
import sys
import textwrap

import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import Integer, String, create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

from pgflowrs import asyncapi, dbapi, sqlalchemy_pgflowrs  # noqa: F401 - registers the dialect
from pgflowrs.asyncapi import _STMT_OPENS, _STMT_SELECT, _classify
from pgflowrs.orm import Orm, OrmError


class Base(DeclarativeBase):
    pass


class Item(Base):
    __tablename__ = "rv2_item"
    id = mapped_column(Integer, primary_key=True)
    label = mapped_column(String)


def _sync_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs://", 1)


def _async_url(dsn):
    return dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def _admin(dsn, *statements):
    conn = dbapi.connect(dsn)
    conn.autocommit = True
    try:
        cur = conn.cursor()
        for statement in statements:
            cur.execute(statement)
    finally:
        conn.close()


def _database(dsn):
    return dsn.rsplit("/", 1)[1].split("?")[0]


@pytest.fixture(scope="module")
def schema(dsn):
    engine = create_engine(_sync_url(dsn))
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS rv2_item, rv2_num, rv2_ts, rv2_real CASCADE"))
        conn.execute(text("CREATE TABLE rv2_item (id int primary key, label text)"))
        conn.execute(text("CREATE TABLE rv2_num (n numeric(30,0), m numeric, b bigint)"))
        conn.execute(text("CREATE TABLE rv2_ts (ts timestamptz, d timestamp, r real)"))
        conn.execute(text("INSERT INTO rv2_item VALUES (1, 'one'), (2, 'two')"))
    yield dsn
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS rv2_item, rv2_num, rv2_ts CASCADE"))
    engine.dispose()


@pytest.fixture(params=["asyncio", "uvloop"])
def run(request, schema):
    def go(scenario, pool_size=2):
        async def main():
            engine = create_async_engine(_async_url(schema), pool_size=pool_size)
            orm = Orm(engine)
            try:
                return await scenario(orm)
            finally:
                await orm.close()
                await engine.dispose()

        if request.param == "uvloop":
            uvloop = pytest.importorskip("uvloop")
            return uvloop.run(main())
        return asyncio.run(main())

    return go


def _reset(dsn):
    _admin(
        dsn,
        "TRUNCATE rv2_num, rv2_ts",
        "DELETE FROM rv2_item WHERE id > 2",
    )


# -- the lazy block under a default isolation level -------------------------------------


@pytest.mark.parametrize("level", ["repeatable read", "serializable"])
def test_a_lazy_transaction_keeps_one_snapshot_when_the_database_defaults_to_it(schema, run, level):
    """Without the isolation probe a read before the first write ran outside any block:
    every read had a snapshot of its own (non-repeatable), and SERIALIZABLE saw none."""
    database = _database(schema)
    _admin(schema, f"ALTER DATABASE {database} SET default_transaction_isolation = '{level}'")
    try:

        async def scenario(orm):
            async with orm.transaction() as tx:
                first = await tx.count(Item)
                assert tx._conn._state.in_transaction, "the block is open: a snapshot spans its statements"
                _admin(schema, "INSERT INTO rv2_item VALUES (100, 'late')")
                second = await tx.count(Item)
                assert second == first, "a repeatable read does not see a row committed after its snapshot"
            assert await orm.count(Item) == first + 1

        try:
            run(scenario, pool_size=2)
        finally:
            _admin(schema, "DELETE FROM rv2_item WHERE id = 100")
    finally:
        _admin(schema, f"ALTER DATABASE {database} RESET default_transaction_isolation")


def test_a_lazy_transaction_under_read_committed_sends_no_block_for_reads(schema, run):
    async def scenario(orm):
        async with orm.transaction() as tx:
            assert await tx.count(Item) >= 2
            assert not tx._conn._state.in_transaction, "a block that only read sends no BEGIN"
            await tx.insert(Item, {"id": 101, "label": "w"})
            assert tx._conn._state.in_transaction, "the first write opens the block"
            assert (await tx.get(Item, 101)).label == "w"
        assert await orm.get(Item, 101) is not None
        await orm.delete(Item, 101)

    run(scenario)


def test_the_isolation_is_asked_once_per_connection(schema, run):
    async def scenario(orm):
        calls = []
        original = asyncapi._ConnState.learn_isolation

        async def counting(self):
            calls.append(self.isolation_known)
            await original(self)

        asyncapi._ConnState.learn_isolation = counting
        try:
            for _ in range(5):
                async with orm.transaction() as tx:
                    await tx.count(Item)
        finally:
            asyncapi._ConnState.learn_isolation = original
        # the first entry on each connection of the pool asks: the others find it known
        assert calls.count(False) <= 2

    run(scenario, pool_size=2)


def test_cancelling_the_probe_leaves_the_pool_usable(schema, run):
    async def scenario(orm):
        for turns in range(6):
            task = asyncio.ensure_future(_enter_and_read(orm))
            for _ in range(turns):
                await asyncio.sleep(0)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        async with orm.transaction() as tx:
            assert await tx.count(Item) >= 2
        assert await orm.count(Item) >= 2

    async def _enter_and_read(orm):
        async with orm.transaction() as tx:
            await tx.count(Item)

    run(scenario, pool_size=1)


def test_the_orm_refuses_an_isolation_level_it_would_not_apply(schema):
    for options in ({"isolation_level": "SERIALIZABLE"},):
        engine = create_async_engine(_async_url(schema), **options)
        with pytest.raises(sa.exc.ArgumentError, match="isolation_level"):
            Orm(engine)
    engine = create_async_engine(_async_url(schema)).execution_options(isolation_level="REPEATABLE READ")
    with pytest.raises(sa.exc.ArgumentError, match="isolation_level"):
        Orm(engine)


def test_no_isolation_knob_is_exposed_by_the_transaction(schema, run):
    async def scenario(orm):
        with pytest.raises(TypeError):
            orm.transaction(isolation_level="SERIALIZABLE")
        with pytest.raises(TypeError):
            orm.transaction(readonly=True)

    run(scenario)


# -- a transaction that reads, writes, reads behaves like READ COMMITTED ---------------------


class _Leave(Exception):
    pass


def test_read_write_read_blocks_match_a_real_read_committed_transaction(schema, run):
    """The script, run through the lazy ORM block and through a PostgreSQL transaction opened
    eagerly by BEGIN, gives the same observations."""
    script = ["read", "other", "read", "write", "other", "read", "other", "read"]

    def reference():
        _admin(schema, "DELETE FROM rv2_item WHERE id >= 200")
        conn = dbapi.connect(schema)
        conn.autocommit = False
        cur = conn.cursor()
        seen = []
        other = 0
        for step in script:
            if step == "read":
                cur.execute("SELECT count(*) FROM rv2_item")
                seen.append(cur.fetchone()[0])
            elif step == "other":
                other += 1
                _admin(schema, f"INSERT INTO rv2_item VALUES ({200 + other}, 'o')")
            else:
                cur.execute("INSERT INTO rv2_item VALUES (300, 'mine')")
        conn.rollback()
        conn.close()
        _admin(schema, "DELETE FROM rv2_item WHERE id >= 200")
        return seen

    expected = reference()
    _admin(schema, "DELETE FROM rv2_item WHERE id >= 200")

    async def scenario(orm):
        seen: list[int] = []
        other = 0
        try:
            async with orm.transaction() as tx:
                for step in script:
                    if step == "read":
                        seen.append(await tx.count(Item))
                    elif step == "other":
                        other += 1
                        _admin(schema, f"INSERT INTO rv2_item VALUES ({200 + other}, 'o')")
                    else:
                        await tx.insert(Item, {"id": 300, "label": "mine"})
                raise _Leave
        except _Leave:
            pass
        assert await orm.get(Item, 300) is None, "rolled back"
        return seen

    seen = run(scenario, pool_size=2)
    _admin(schema, "DELETE FROM rv2_item WHERE id >= 200")
    assert seen == expected


# -- the transaction flag and a statement refused before its flight --------------------------


def test_a_statement_refused_before_the_wire_does_not_leave_a_phantom_block(schema):
    async def scenario():
        conn = await asyncapi.connect(schema)
        try:
            state = conn._state
            deep = b"[" * 200 + b"]" * 200
            with pytest.raises(dbapi.Error):
                # a parameter nested past the parser's limit: refused before any byte is sent
                await state.execute_pipeline_payload(
                    b'[["insert into rv2_item values (400, $1)", ' + deep + b"]]",
                    ["insert into rv2_item values (400, 'x')"],
                )
            assert state.in_transaction is False, "no BEGIN went out: no block is open"
            cur = conn.cursor()
            await cur.execute("insert into rv2_item values (401, 'y')")
            assert state.in_transaction is True
            await conn.rollback()
            await cur.execute("select count(*) from rv2_item where id = 401")
            assert (await cur.fetchone())[0] == 0, "the insert was in a block, and is rolled back"
        finally:
            await conn.close()

    asyncio.run(scenario())


# -- the classifier of what the lazy block may leave outside ---------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT pg_try_advisory_xact_lock(1)",
        "select pg_try_advisory_lock(7)",
        "SELECT txid_current()",
        "select txid_current_snapshot()",
        "SELECT pg_current_xact_id()",
        "SELECT pg_logical_emit_message(true, 'p', 'x')",
        "SELECT pg_export_snapshot()",
        "SELECT nextval('s')",
        "SELECT * FROM t FOR UPDATE",
    ],
)
def test_transaction_scoped_selects_open_the_block(sql):
    assert _classify(sql) == _STMT_OPENS, sql


@pytest.mark.parametrize(
    "sql",
    ["SELECT 1", "select a, b from t where c = $1", "SELECT count(*) FROM t", "select coalesce(a, 0) from t"],
)
def test_plain_selects_stay_outside_the_block(sql):
    assert _classify(sql) == _STMT_SELECT, sql


# -- a failed Parse in a block must not roll the block back -----------------------------------


def test_a_failed_parse_in_a_block_keeps_the_block_and_its_writes(schema):
    """``SELECT %s IS NULL`` with None cannot be typed by the server (42P18): the engine used to
    run ROLLBACK and retry, which in a block threw its INSERT away without a word. It is now
    undone back to a savepoint: the statement works (as with psycopg2) and the write stays."""
    conn = dbapi.connect(schema)
    conn.autocommit = False
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO rv2_item VALUES (500, 'kept')")
        cur.execute("SELECT %s IS NULL", (None,))
        assert cur.fetchone()[0] is True
        conn.rollback()
        cur.execute("SELECT count(*) FROM rv2_item WHERE id = 500")
        assert cur.fetchone()[0] == 0, "the block was one block: its rollback undid the insert"
        cur.execute("INSERT INTO rv2_item VALUES (500, 'kept')")
        cur.execute("SELECT %s IS NULL", (None,))
        conn.commit()
        cur.execute("SELECT count(*) FROM rv2_item WHERE id = 500")
        assert cur.fetchone()[0] == 1, "the write survived the failed inference and the commit"
        cur.execute("DELETE FROM rv2_item WHERE id = 500")
        conn.commit()
    finally:
        conn.close()


def test_a_failed_parse_outside_a_block_is_still_recovered(schema):
    conn = dbapi.connect(schema)
    conn.autocommit = True
    try:
        cur = conn.cursor()
        cur.execute("SELECT %s IS NULL", (None,))
        assert cur.fetchone()[0] is True
        cur.execute("SELECT 1")
        assert cur.fetchone()[0] == 1
    finally:
        conn.close()


def test_a_missing_table_with_a_null_parameter_does_not_roll_back_the_block(schema):
    conn = dbapi.connect(schema)
    conn.autocommit = False
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO rv2_item VALUES (501, 'kept')")
        with pytest.raises(dbapi.Error):
            cur.execute("INSERT INTO rv2_missing VALUES (%s)", (None,))
        with pytest.raises(dbapi.Error):
            cur.execute("SELECT 1")  # the block is aborted
        conn.rollback()
    finally:
        conn.close()


def test_an_aborted_lazy_orm_block_does_not_continue_as_autocommit(schema, run):
    async def scenario(orm):
        try:
            async with orm.transaction() as tx:
                await tx.insert(Item, {"id": 502, "label": "first"})
                with pytest.raises(OrmError):
                    await tx.insert(Item, {"id": 502, "label": "dup"})
                with pytest.raises(OrmError):
                    await tx.get(Item, 1)  # aborted until the block ends
                raise _Stop
        except _Stop:
            pass
        assert await orm.get(Item, 502) is None

    class _Stop(Exception):
        pass

    run(scenario)


# -- executemany through the unnest form -----------------------------------------------------


def _run_python(code: str, limit_bytes: int | None = None, timeout: float = 120.0) -> subprocess.CompletedProcess:
    """``code`` in a child interpreter (a crash is then a failed assertion, not the end of
    the test run), with an address-space limit when asked."""
    prologue = ""
    if limit_bytes is not None:
        prologue = f"import resource; resource.setrlimit(resource.RLIMIT_AS, ({limit_bytes}, {limit_bytes}))\n"
    src = os.path.join(os.path.dirname(__file__), "..", "src")
    env = dict(os.environ, PYTHONPATH=os.path.abspath(src) + os.pathsep + os.environ.get("PYTHONPATH", ""))
    return subprocess.run(
        [sys.executable, "-c", prologue + textwrap.dedent(code)],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def _executemany(dsn, sql, rows):
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.executemany(sql, rows)
        conn.commit()
    finally:
        conn.close()


def _count(dsn, table):
    conn = dbapi.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT count(*) FROM {table}")
        return cur.fetchone()[0]
    finally:
        conn.close()


def test_a_timestamp_whose_utc_moment_is_past_year_9999_is_an_error_not_an_abort(schema):
    """``OffsetDateTime::to_sql`` panicked in an ``extern "C"`` function: the whole process aborted."""
    _reset(schema)
    done = _run_python(
        f"""
        from pgflowrs import dbapi
        conn = dbapi.connect({schema!r})
        cur = conn.cursor()
        for rows in (8, 1):
            try:
                cur.executemany(
                    "insert into rv2_ts(ts) values (%s)", [("9999-12-31T23:00:00-05:00",)] * rows
                )
            except dbapi.Error as error:
                print("error", type(error).__name__)
            else:
                print("stored")
            conn.rollback()
        print("alive")
        """
    )
    assert done.returncode == 0, (done.returncode, done.stderr[-500:])
    assert done.stdout.split() == ["error", "DataError"] * 1 + ["error", "DataError", "alive"] or done.stdout.endswith("alive\n")
    assert "stored" not in done.stdout


@pytest.mark.parametrize("rows", [8, 20])
def test_numeric_text_that_is_no_number_is_refused_not_stored_as_digits(schema, rows):
    _reset(schema)
    for bad in ("12x4", "", "+", "-", ".", "1,234.50", "abc", "1 2", "0x10", "1e", "e5", "--1"):
        with pytest.raises(dbapi.Error):
            _executemany(schema, "insert into rv2_num(m) values (%s)", [(bad,)] * rows)
        assert _count(schema, "rv2_num") == 0, bad
    # what the server accepts as numbers still goes through, whitespace included
    _executemany(schema, "insert into rv2_num(m) values (%s)", [(" 12.50 ",), ("+3",), ("-.5",), ("1e2",)] * (rows // 4 + 2))
    conn = dbapi.connect(schema)
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT m FROM rv2_num ORDER BY m")
    assert [row[0] for row in cur.fetchall()] == [decimal.Decimal("-0.5"), decimal.Decimal(3), decimal.Decimal("12.50"), decimal.Decimal(100)]
    conn.close()


def test_a_huge_exponent_is_refused_without_allocating_it(schema):
    """``1e1000000000`` expanded to a string of a billion zeros (and ``1e2147483647`` overflowed
    ``i32``: abort)."""
    _reset(schema)
    done = _run_python(
        f"""
        from pgflowrs import dbapi
        conn = dbapi.connect({schema!r})
        cur = conn.cursor()
        for text in ("1e1000000000", "1e2147483647", "1E+99999999999", "1e-1000000000", "1e20001"):
            for rows in (1, 8):
                try:
                    cur.executemany("insert into rv2_num(m) values (%s)", [(text,)] * rows)
                except dbapi.Error:
                    print("error")
                else:
                    print("stored", text)
                conn.rollback()
        print("alive")
        """,
        limit_bytes=3 << 29,
    )
    assert done.returncode == 0, (done.returncode, done.stderr[-500:])
    assert "stored" not in done.stdout and done.stdout.rstrip().endswith("alive")
    assert _count(schema, "rv2_num") == 0


def test_an_integer_past_int8_keeps_its_digits_in_a_numeric_column(schema):
    _reset(schema)
    values = [2**64 - 1, 2**63, 2**63 + 1, -(2**63), 9223372036854775807, 0] * 2
    _executemany(schema, "insert into rv2_num(m) values (%s)", [(v,) for v in values])
    conn = dbapi.connect(schema)
    cur = conn.cursor()
    cur.execute("SELECT m FROM rv2_num")
    stored = sorted(row[0] for row in cur.fetchall())
    conn.close()
    assert stored == sorted(decimal.Decimal(v) for v in values)
    # an integer column refuses what does not fit int8
    with pytest.raises(dbapi.Error):
        _executemany(schema, "insert into rv2_num(b) values (%s)", [(2**64 - 1,)] * 8)
    with pytest.raises(dbapi.Error):
        _executemany(schema, "insert into rv2_num(b) values (%s)", [(2**64 - 1,)])


def test_a_real_out_of_range_is_refused_not_stored_as_infinity(schema):
    _reset(schema)
    for rows in (1, 8):
        with pytest.raises(dbapi.Error):
            _executemany(schema, "insert into rv2_ts(r) values (%s)", [(1e39,)] * rows)
    assert _count(schema, "rv2_ts") == 0
    _executemany(schema, "insert into rv2_ts(r) values (%s)", [(3.4e38,)] * 8)


@pytest.mark.parametrize("text", ["2024-01-02T03:04:05+05:99", "2024-01-02T03:04:05+99:99", "2024-01-02T03:04:05-26:00"])
def test_a_time_zone_offset_out_of_range_is_refused(schema, text):
    _reset(schema)
    for rows in (1, 8):
        with pytest.raises(dbapi.Error):
            _executemany(schema, "insert into rv2_ts(ts) values (%s)", [(text,)] * rows)
        with pytest.raises(dbapi.Error):
            _executemany(schema, "insert into rv2_ts(d) values (%s)", [(text,)] * rows)
    assert _count(schema, "rv2_ts") == 0


def test_an_empty_batch_is_not_reported_as_ragged(schema):
    conn = dbapi.connect(schema)
    try:
        cur = conn.cursor()
        cur.executemany("insert into rv2_num(m) values (%s)", [])  # PEP 249: nothing to do
        assert _count(schema, "rv2_num") == 0
    finally:
        conn.close()


def test_one_wrong_call_does_not_disable_the_unnest_form_of_its_statement(schema):
    """A call whose rows have the wrong number of columns must not make the statement's later,
    correct calls fall back to the slower multi-row form for the life of the connection."""
    _reset(schema)
    conn = dbapi.connect(schema)
    try:
        cur = conn.cursor()
        sql = "insert into rv2_num(n, m) values (%s, %s)"
        with pytest.raises(dbapi.Error):
            cur.executemany(sql, [(1,)] * 8)  # one value for two placeholders
        conn.rollback()
        cur.executemany(sql, [(i, i) for i in range(8)])
        cur.execute("SELECT count(*) FROM pg_prepared_statements WHERE statement ILIKE '%unnest%'")
        assert cur.fetchone()[0] >= 1, "the unnest form of the statement was prepared"
        conn.commit()
    finally:
        conn.close()


def test_naive_and_aware_timestamps_in_range_still_go_through_the_fast_path(schema):
    _reset(schema)
    rows = [
        ("2024-01-02T03:04:05+00:00",),
        ("2024-01-02T03:04:05Z",),
        ("2024-01-02T03:04:05.123456+05:30",),
        ("9999-12-31T23:59:59.999999+00:00",),
        ("0001-01-01T00:00:00+00:00",),
        ("9999-12-31T23:00:00+05:00",),  # UTC moment inside the range
        ("0001-01-01T05:00:00+05:00",),
        ("2024-01-02T03:04:05-25:59",),
    ]
    _executemany(schema, "insert into rv2_ts(ts) values (%s)", rows)
    assert _count(schema, "rv2_ts") == len(rows)


def test_the_orm_refuses_an_aware_datetime_past_9999_instead_of_aborting(schema):
    done = _run_python(
        f"""
        import asyncio, datetime
        from sqlalchemy import Column, DateTime, Integer
        from sqlalchemy.ext.asyncio import create_async_engine
        from sqlalchemy.orm import DeclarativeBase
        from pgflowrs import sqlalchemy_pgflowrs
        from pgflowrs.orm import Orm, OrmError

        class Base(DeclarativeBase):
            pass

        class T(Base):
            __tablename__ = "rv2_ts"
            ts = Column(DateTime(timezone=True), primary_key=True)

        async def main():
            engine = create_async_engine({_async_url(schema)!r}, pool_size=1)
            orm = Orm(engine)
            tz = datetime.timezone(datetime.timedelta(hours=-5))
            late = datetime.datetime(9999, 12, 31, 23, 0, tzinfo=tz)
            try:
                await orm.insert_many(T, [{{"ts": late}}] * 8)
            except OrmError:
                print("refused")
            else:
                print("stored")
            await orm.close()
            await engine.dispose()

        asyncio.run(main())
        print("alive")
        """
    )
    assert done.returncode == 0, (done.returncode, done.stderr[-500:])
    assert done.stdout.split() == ["refused", "alive"]


# -- the flight-size estimate under a long run of single-statement flights -----------------


def test_the_service_estimate_survives_a_long_run_of_single_statement_flights(schema, run):
    """``_service *= 0.9`` per lone statement decays to a denormal after ~7000 of them (about a
    minute under load); the budget division must not overflow, the flush must resolve every
    future, and the flight size must stay sane."""

    async def scenario(orm):
        loop = asyncio.get_running_loop()
        results = []
        for _ in range(120_000):
            future = loop.create_future()
            orm._queue.append((None, {}, "select 1", None, future))
            orm._flush()
            results.append(future.result())
        assert all(r is not None for r in results[:10])
        assert orm._service >= 0.0
        # a flush of several statements still forms a sane flight, not an infinite one
        from pgflowrs.orm import core

        limit = min(int(core._FLIGHT_BUDGET / max(orm._service, core._SERVICE_FLOOR)), core._MAX_FLIGHT)
        assert 2 <= limit <= core._MAX_FLIGHT

    run(scenario)
