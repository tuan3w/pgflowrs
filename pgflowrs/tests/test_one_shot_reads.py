"""One-shot reads: ``Pool.fetch`` / ``fetchrow`` / ``fetchval`` and the same three on ``AsyncConnection``.

One call acquires a connection, runs the statement as its own transaction and releases it: no
``acquire()``, cursor or ``fetchall()``. The rows are those ``cursor.fetchall()`` returns; a statement
error or a cancellation leaves the pool whole.
"""

from __future__ import annotations

import asyncio
import datetime
import decimal
import random
import uuid

import pytest
import qa_support

from pgflowrs import asyncapi, dbapi
from pgflowrs.asyncapi import InterfaceError, Pool

run = qa_support.run

TYPES = "one_types"
ACCOUNTS = "one_accounts"


@pytest.fixture()
def types_table(dsn: str):
    c = dbapi.connect(dsn)
    c.autocommit = True
    cur = c.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TYPES}")
    cur.execute(
        f"CREATE TABLE {TYPES} (i int primary key, big bigint, t text, n numeric, f float8, b bool,"
        " ts timestamptz, d date, j jsonb, u uuid, ia int[], ta text[], by bytea, ip inet)"
    )
    cur.execute(
        f"INSERT INTO {TYPES} VALUES"
        " (1, 9007199254740993, 'héllo', 12345.6789, 1.5, true, '2024-02-29 12:34:56.789012+00', '2024-02-29',"
        "  '{\"a\": [1, 2, {\"b\": null}]}', '6f1c1e0a-8c1e-4f6e-9d57-1b2c3d4e5f60', '{1,2,3}', '{a,NULL,\"c d\"}',"
        "  '\\xdeadbeef', '10.0.0.1'),"
        " (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),"
        " (3, -1, '', -0.5, -2.25, false, '1999-12-31 23:59:59+05', '1999-12-31', '[]', NULL, '{}', '{}',"
        "  '\\x', '::1')"
    )
    try:
        yield TYPES
    finally:
        cur.execute(f"DROP TABLE IF EXISTS {TYPES}")
        c.close()


@pytest.fixture()
def accounts(dsn: str):
    c = dbapi.connect(dsn)
    c.autocommit = True
    cur = c.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {ACCOUNTS}")
    cur.execute(f"CREATE TABLE {ACCOUNTS} (id int primary key, name text not null unique)")
    cur.execute(f"INSERT INTO {ACCOUNTS} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    try:
        yield ACCOUNTS
    finally:
        cur.execute(f"DROP TABLE IF EXISTS {ACCOUNTS}")
        c.close()


def pool_cases(fn):
    """The same test on a pool in each of its three transaction modes."""
    return pytest.mark.parametrize(
        "options",
        [{}, {"autocommit": True}, {"lazy_begin": True}],
        ids=["default", "autocommit", "lazy_begin"],
    )(fn)


async def via_cursor(conn, sql: str, params=None):
    cur = conn.cursor()
    await cur.execute(sql, params)
    rows = await cur.fetchall()
    if not conn.autocommit:
        await conn.rollback()
    return rows


def signature(rows):
    """Values with their Python types: equality alone would let ``1 == 1.0`` through."""
    return [[(type(v), v) for v in row] for row in rows]


async def backend_pids(pool: Pool, count: int) -> set[int]:
    return set(await asyncio.gather(*(pool.fetchval("SELECT pg_backend_pid(), pg_sleep(0.01)") for _ in range(count))))


# -- results equal the cursor's --------------------------------------------------------------------


@pool_cases
def test_rows_equal_the_cursors_for_every_column_type(dsn: str, types_table: str, options) -> None:
    columns = "i, big, t, n, f, b, ts, d, j, u, ia, ta, by, ip"

    async def go() -> None:
        async with Pool(dsn, max_size=2, **options) as pool, pool.acquire() as conn:
            for sql in (
                f"SELECT {columns} FROM {TYPES} ORDER BY i",
                *(f"SELECT {c} FROM {TYPES} ORDER BY i" for c in columns.split(", ")),
                f"SELECT {columns} FROM {TYPES} WHERE i = 2",
                f"SELECT {columns} FROM {TYPES} WHERE i < 0",
            ):
                expected = signature(await via_cursor(conn, sql))
                assert signature(await pool.fetch(sql)) == expected, sql
                assert signature(await conn.fetch(sql)) == expected, sql
                await conn.rollback()
            rows = await pool.fetch(f"SELECT {columns} FROM {TYPES} ORDER BY i")
            first = rows[0]
            assert first[2] == "héllo" and first[3] == decimal.Decimal("12345.6789")
            assert first[6] == datetime.datetime(2024, 2, 29, 12, 34, 56, 789012, tzinfo=datetime.timezone.utc)
            assert first[8] == {"a": [1, 2, {"b": None}]}
            assert first[9] == uuid.UUID("6f1c1e0a-8c1e-4f6e-9d57-1b2c3d4e5f60")
            assert first[10] == [1, 2, 3] and first[11] == ["a", None, "c d"]
            assert rows[1][1:] == [None] * 13

    run(go())


def test_the_connections_inet_setting_is_honoured(dsn: str, types_table: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            for native in (True, False):
                async with pool.acquire() as conn:
                    conn.native_inet_types = native
                    expected = signature(await via_cursor(conn, f"SELECT ip FROM {TYPES} ORDER BY i"))
                    assert signature(await conn.fetch(f"SELECT ip FROM {TYPES} ORDER BY i")) == expected
                # the setting stays with the pool's only connection
                assert signature(await pool.fetch(f"SELECT ip FROM {TYPES} ORDER BY i")) == expected

    run(go())


def test_a_statement_with_no_result_columns_returns_no_rows(dsn: str, accounts: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            assert await pool.fetch(f"UPDATE {ACCOUNTS} SET name = name WHERE id = 99") == []
            assert await pool.fetchrow(f"UPDATE {ACCOUNTS} SET name = name WHERE id = 99") is None
            assert await pool.fetchval(f"UPDATE {ACCOUNTS} SET name = name WHERE id = 99") is None
            assert await pool.fetch(f"UPDATE {ACCOUNTS} SET name = name WHERE id = 1") == []

    run(go())


# -- fetchrow / fetchval ---------------------------------------------------------------------------


def test_fetchrow_none_one_many(dsn: str, types_table: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=2) as pool, pool.acquire() as conn:
            for target in (pool, conn):
                assert await target.fetchrow(f"SELECT i FROM {TYPES} WHERE i < 0") is None
                one = await target.fetchrow(f"SELECT i, t, n, ia FROM {TYPES} WHERE i = 1")
                assert signature([one]) == signature(
                    [[1, "héllo", decimal.Decimal("12345.6789"), [1, 2, 3]]]
                )
                many = await target.fetchrow(f"SELECT i, t, n, u FROM {TYPES} ORDER BY i")
                all_rows = await pool.fetch(f"SELECT i, t, n, u FROM {TYPES} ORDER BY i")
                assert signature([many]) == signature([all_rows[0]])
                assert len(all_rows) == 3
                null_row = await target.fetchrow(f"SELECT i, t FROM {TYPES} WHERE i = 2")
                assert null_row == [2, None]

    run(go())


def test_fetchval_none_first_column_and_null(dsn: str, types_table: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=2) as pool, pool.acquire() as conn:
            for target in (pool, conn):
                assert await target.fetchval(f"SELECT i FROM {TYPES} WHERE i < 0") is None
                assert await target.fetchval(f"SELECT t, i FROM {TYPES} WHERE i = 1") == "héllo"
                assert await target.fetchval(f"SELECT i, t FROM {TYPES} ORDER BY i DESC") == 3
                assert await target.fetchval(f"SELECT t FROM {TYPES} WHERE i = 2") is None
                value = await target.fetchval(f"SELECT n FROM {TYPES} WHERE i = 1")
                assert value == decimal.Decimal("12345.6789") and type(value) is decimal.Decimal

    run(go())


# -- parameters ------------------------------------------------------------------------------------


@pool_cases
def test_parameters_in_every_style_the_cursor_accepts(dsn: str, accounts: str, options) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=2, **options) as pool, pool.acquire() as conn:
            styles = [
                (f"SELECT id, name FROM {ACCOUNTS} WHERE id = %s AND name = %s", [2, "b"]),
                (f"SELECT id, name FROM {ACCOUNTS} WHERE id = %s AND name = %s", (2, "b")),
                (f"SELECT id, name FROM {ACCOUNTS} WHERE id = %(i)s AND name = %(n)s", {"i": 2, "n": "b"}),
                (f"SELECT id, name FROM {ACCOUNTS} WHERE id = ANY(%s)", [[1, 2]]),
                (f"SELECT id, name FROM {ACCOUNTS} WHERE name LIKE 'a%%' OR id = %s", [3]),
            ]
            for sql, params in styles:
                expected = await via_cursor(conn, sql, params)
                assert expected, sql
                assert await pool.fetch(sql, params) == expected, sql
                assert await conn.fetch(sql, params) == expected, sql
                assert await pool.fetchrow(sql, params) == expected[0]
                assert await pool.fetchval(sql, params) == expected[0][0]
            assert await pool.fetch(f"SELECT id FROM {ACCOUNTS} WHERE id = %s", [99]) == []
            assert await pool.fetch("SELECT 7") == [[7]]
            assert await pool.fetch("SELECT 7", None) == [[7]]

    run(go())


def test_dollar_placeholders_are_refused_as_the_cursor_refuses_them(dsn: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            conn = await pool.acquire()
            with pytest.raises(dbapi.InterfaceError) as expected:
                await conn.cursor().execute("SELECT $1::int", [1])
            await conn.rollback()
            pool.release(conn)
            with pytest.raises(dbapi.InterfaceError) as got:
                await pool.fetch("SELECT $1::int", [1])
            assert str(got.value) == str(expected.value)
            assert await pool.fetchval("SELECT 1") == 1

    run(go())


# -- one call, one statement of its own ------------------------------------------------------------


@pool_cases
def test_a_write_through_fetch_is_committed_when_it_returns(dsn: str, accounts: str, options) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1, **options) as pool:
            row = await pool.fetchrow(f"INSERT INTO {ACCOUNTS} VALUES (10, 'x') RETURNING id, name")
            assert row == [10, "x"]
            conn = await asyncapi.connect(dsn)
            try:
                assert await conn.fetchval(f"SELECT name FROM {ACCOUNTS} WHERE id = 10") == "x"
            finally:
                await conn.close()

    run(go())


def test_a_reader_leaves_the_connection_outside_a_transaction(dsn: str, accounts: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            await pool.fetch(f"SELECT * FROM {ACCOUNTS}")
            async with pool.acquire() as conn:
                assert not conn.in_transaction
            await pool.fetch("BEGIN")
            await pool.fetch(f"INSERT INTO {ACCOUNTS} VALUES (11, 'y') RETURNING id")
            async with pool.acquire() as conn:
                assert not conn.in_transaction
            # committed on its own, not left in the block BEGIN opened: another connection sees it
            other = await asyncapi.connect(dsn)
            try:
                assert await other.fetchval(f"SELECT count(*) FROM {ACCOUNTS} WHERE id = 11") == 1
            finally:
                await other.close()

    run(go())


# -- errors ----------------------------------------------------------------------------------------


@pool_cases
def test_a_statement_error_does_not_poison_the_pool(dsn: str, accounts: str, options) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=2, **options) as pool:
            await asyncio.gather(*(pool.fetch("SELECT 1") for _ in range(2)))
            size = len(pool._all)
            for sql, error in (
                ("SELEC 1", dbapi.ProgrammingError),
                ("SELECT 1/0", dbapi.DataError),
                (f"INSERT INTO {ACCOUNTS} VALUES (1, 'dup') RETURNING id", dbapi.IntegrityError),
                (f"INSERT INTO {ACCOUNTS} VALUES (50, NULL)", dbapi.IntegrityError),
                ("SELECT * FROM one_no_such_table", dbapi.ProgrammingError),
            ):
                for call in (pool.fetch, pool.fetchrow, pool.fetchval):
                    with pytest.raises(error):
                        await call(sql)
                    for _ in range(4):  # every connection the pool has is clean afterwards
                        assert await pool.fetchval(f"SELECT count(*) FROM {ACCOUNTS}") == 3
                    assert len(pool._all) == size
            assert len(await backend_pids(pool, 20)) <= 2
            assert pool._sem._value == 2

    run(go())


def test_an_error_is_the_cursors_error(dsn: str, accounts: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            async with pool.acquire() as conn:
                with pytest.raises(dbapi.IntegrityError) as expected:
                    await conn.cursor().execute(f"INSERT INTO {ACCOUNTS} VALUES (1, 'dup')")
                await conn.rollback()
            with pytest.raises(dbapi.IntegrityError) as got:
                await pool.fetch(f"INSERT INTO {ACCOUNTS} VALUES (1, 'dup')")
            assert str(got.value) == str(expected.value)
            with pytest.raises(dbapi.IntegrityError):
                await pool.fetch(f"INSERT INTO {ACCOUNTS} VALUES (1, 'dup')")

    run(go())


def test_a_transaction_left_open_by_a_caller_is_not_inherited(dsn: str, accounts: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            # an error inside a block: "current transaction is aborted" for whoever comes next
            conn = await pool.acquire()
            with pytest.raises(dbapi.Error):
                await conn.cursor().execute("SELECT 1/0")
            assert conn.in_transaction
            pool.release(conn)
            assert await pool.fetch("SELECT 1") == [[1]]
            # uncommitted writes of a block nobody ended
            conn = await pool.acquire()
            await conn.cursor().execute(f"INSERT INTO {ACCOUNTS} VALUES (20, 'pending')")
            pool.release(conn)
            assert await pool.fetchval(f"SELECT count(*) FROM {ACCOUNTS} WHERE id = 20") == 0
            # a block the one-shot statement itself opened
            await pool.fetch("BEGIN")
            assert await pool.fetch("SELECT 2") == [[2]]
            assert len(pool._all) == 1

    run(go())


def test_the_pool_is_closed(dsn: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1)
        assert await pool.fetchval("SELECT 1") == 1
        await pool.close()
        for call in (pool.fetch, pool.fetchrow, pool.fetchval):
            with pytest.raises(InterfaceError, match="pool is closed"):
                await call("SELECT 1")
        empty = Pool(dsn, max_size=1)
        await empty.close()
        with pytest.raises(InterfaceError, match="pool is closed"):
            await empty.fetch("SELECT 1")

    run(go())


def test_a_closed_connection_raises(dsn: str) -> None:
    async def go() -> None:
        conn = await asyncapi.connect(dsn)
        await conn.close()
        for call in (conn.fetch, conn.fetchrow, conn.fetchval):
            with pytest.raises(InterfaceError, match="connection is closed"):
                await call("SELECT 1")

    run(go())


# -- concurrency and cancellation ------------------------------------------------------------------


@pool_cases
def test_two_hundred_concurrent_fetches(dsn: str, options) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=4, **options) as pool:
            rows = await asyncio.gather(
                *(pool.fetch("SELECT %s::int AS n, %s::text", [i, str(i)]) for i in range(200))
            )
            assert rows == [[[i, str(i)]] for i in range(200)]
            vals = await asyncio.gather(*(pool.fetchval("SELECT %s::int", [i]) for i in range(200)))
            assert vals == list(range(200))
            assert len(pool._all) <= 4 and pool._sem._value == 4

    run(go())


def test_more_callers_than_connections_all_complete(dsn: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=3) as pool:
            started = asyncio.get_running_loop().time()
            out = await asyncio.gather(
                *(pool.fetchval("SELECT %s::int + 0 * length(pg_sleep(0.02)::text)", [i]) for i in range(30))
            )
            assert out == list(range(30))
            assert len(pool._all) <= 3 and pool._sem._value == 3
            assert asyncio.get_running_loop().time() - started >= 0.02 * 30 / 3 * 0.9  # they did queue

    run(go())


@pool_cases
def test_cancellation_at_many_points_leaves_the_pool_usable(dsn: str, accounts: str, options) -> None:
    rng = random.Random(7)
    max_size = 3

    async def go() -> None:
        async with Pool(dsn, max_size=max_size, **options) as pool:
            sleeps = ("SELECT pg_sleep(0.005), %s::int", "SELECT %s::int", "SELECT count(*), %s::int FROM " + ACCOUNTS)
            for round_ in range(200):
                sql = sleeps[round_ % len(sleeps)]
                call = (pool.fetch, pool.fetchrow, pool.fetchval)[round_ % 3]
                if round_ % 2:
                    try:
                        await asyncio.wait_for(call(sql, [round_]), rng.choice([0.0001, 0.0005, 0.002, 0.01]))
                    except asyncio.TimeoutError:
                        pass
                else:
                    task = asyncio.ensure_future(call(sql, [round_]))
                    for _ in range(rng.randrange(0, 8)):
                        await asyncio.sleep(0)
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                assert len(pool._all) <= max_size
            # more callers than connections, a part of them cancelled while they wait or run
            tasks = [asyncio.ensure_future(pool.fetchval("SELECT %s::int, pg_sleep(0.01)", [i])) for i in range(12)]
            await asyncio.sleep(0.005)
            for task in tasks[::2]:
                task.cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            assert [r for r in results[1::2]] == list(range(1, 12, 2))
            assert all(isinstance(r, asyncio.CancelledError) for r in results[::2])
            assert await pool.fetchval("SELECT 42") == 42
            assert len(pool._all) <= max_size
            assert len(await backend_pids(pool, 12)) <= max_size
            assert pool._sem._value == max_size  # every slot is back
            assert not pool._sem._waiters

    run(go())


def test_a_cancelled_waiter_for_a_slot_gives_nothing_up(dsn: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            slow = asyncio.ensure_future(pool.fetchval("SELECT pg_sleep(0.2), 1"))
            await asyncio.sleep(0.05)
            for _ in range(20):
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(pool.fetch("SELECT 2"), 0.001)
            await slow
            assert await pool.fetchval("SELECT 3") == 3
            assert pool._sem._value == 1 and len(pool._all) == 1

    run(go())


def test_the_next_call_gets_its_own_rows_after_a_cancelled_one(dsn: str) -> None:
    async def go() -> None:
        async with Pool(dsn, max_size=1) as pool:
            for i in range(30):
                task = asyncio.ensure_future(pool.fetchval("SELECT %s::int, pg_sleep(0.01)", [-i - 1]))
                await asyncio.sleep(0.002)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert await pool.fetchval("SELECT %s::int", [i]) == i

    run(go())


# -- on a connection -------------------------------------------------------------------------------


@pytest.mark.parametrize("options", [{}, {"lazy_begin": True}], ids=["default", "lazy_begin"])
def test_conn_fetch_sees_the_writes_of_its_own_transaction(dsn: str, accounts: str, options) -> None:
    async def go() -> None:
        conn = await asyncapi.connect(dsn, **options)
        other = await asyncapi.connect(dsn)
        try:
            await conn.cursor().execute(f"INSERT INTO {ACCOUNTS} VALUES (30, 'mine')")
            assert conn.in_transaction
            assert await conn.fetchval(f"SELECT name FROM {ACCOUNTS} WHERE id = 30") == "mine"
            assert await conn.fetch(f"SELECT id FROM {ACCOUNTS} WHERE id >= 30") == [[30]]
            assert await conn.fetchrow(f"INSERT INTO {ACCOUNTS} VALUES (31, 'also') RETURNING id") == [31]
            assert await conn.fetchval(f"SELECT count(*) FROM {ACCOUNTS}") == 5
            assert conn.in_transaction  # the block is still the caller's
            assert await other.fetchval(f"SELECT count(*) FROM {ACCOUNTS}") == 3  # not committed
            await conn.rollback()
            assert await conn.fetchval(f"SELECT count(*) FROM {ACCOUNTS}") == 3
            await conn.cursor().execute(f"INSERT INTO {ACCOUNTS} VALUES (32, 'kept')")
            await conn.commit()
            assert await other.fetchval(f"SELECT count(*) FROM {ACCOUNTS}") == 4
        finally:
            await other.close()
            await conn.close()

    run(go())


def test_conn_fetch_outside_a_transaction_is_its_own_transaction(dsn: str, accounts: str) -> None:
    async def go() -> None:
        conn = await asyncapi.connect(dsn)
        other = await asyncapi.connect(dsn)
        try:
            assert await conn.fetchval(f"INSERT INTO {ACCOUNTS} VALUES (40, 'solo') RETURNING id") == 40
            assert not conn.in_transaction
            assert await other.fetchval(f"SELECT count(*) FROM {ACCOUNTS} WHERE id = 40") == 1
            with pytest.raises(dbapi.IntegrityError):
                await conn.fetch(f"INSERT INTO {ACCOUNTS} VALUES (40, 'again')")
            assert not conn.in_transaction
            assert await conn.fetchval("SELECT 1") == 1  # no "current transaction is aborted"
            # an error inside a block the caller opened aborts the block, as for a cursor
            await conn.cursor().execute("SELECT 1")
            assert conn.in_transaction
            with pytest.raises(dbapi.Error):
                await conn.fetch("SELECT 1/0")
            with pytest.raises(dbapi.Error, match="aborted"):
                await conn.fetch("SELECT 1")
            await conn.rollback()
            assert await conn.fetchval("SELECT 1") == 1
        finally:
            await other.close()
            await conn.close()

    run(go())


def test_a_read_only_connection_keeps_its_guarantee(dsn: str, accounts: str) -> None:
    async def go() -> None:
        conn = await asyncapi.connect(dsn)
        try:
            conn.readonly = True
            assert await conn.fetchval(f"SELECT count(*) FROM {ACCOUNTS}") == 3
            await conn.rollback()
            with pytest.raises(dbapi.Error, match="read-only"):
                await conn.fetch(f"INSERT INTO {ACCOUNTS} VALUES (60, 'no') RETURNING id")
            await conn.rollback()
            assert await conn.fetchval(f"SELECT count(*) FROM {ACCOUNTS} WHERE id = 60") == 0
            await conn.rollback()
            conn.autocommit = True
            with pytest.raises(dbapi.Error, match="read-only"):
                await conn.fetch(f"INSERT INTO {ACCOUNTS} VALUES (60, 'no') RETURNING id")
            assert await conn.fetchval("SELECT 1") == 1
        finally:
            await conn.close()

    run(go())
