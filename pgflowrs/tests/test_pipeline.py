"""Protocol pipelining (``AsyncConnection.pipeline``): several statements, one round trip.

Live tests against a server. The chaos side (fragmenting proxy, cuts, hangs, cancellation at
random moments) is in ``test_chaos.py``; the protocol core's own tests are in ``engine/tests``.
"""

from __future__ import annotations

import asyncio
import datetime
import decimal
import ipaddress
import json
import uuid

import pytest
import qa_support

from pgflowrs import asyncapi
from pgflowrs.asyncapi import (
    AsyncConnection,
    InterfaceError,
    NotSupportedError,
    Pipeline,
    PipelineAborted,
    PipelineResult,
)
from pgflowrs.dbapi import (
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    OperationalError,
    ProgrammingError,
)

run = qa_support.run
D = decimal.Decimal


def live(fn=None, **connect_kwargs):
    """A test body ``async def fn(conn)`` run on a fresh connection to the test database."""

    def wrap(fn):
        def test(dsn: str) -> None:
            async def go():
                conn = await asyncapi.connect(dsn, **connect_kwargs)
                try:
                    return await fn(conn)
                finally:
                    await conn.close()

            run(go())

        test.__name__ = fn.__name__
        return test

    return wrap(fn) if fn is not None else wrap


async def scalar(conn: AsyncConnection, sql: str, params=None):
    cur = conn.cursor()
    await cur.execute(sql, params)
    return (await cur.fetchone())[0]


async def table(
    conn: AsyncConnection, name: str, ddl: str = "i int primary key, v text"
) -> None:
    cur = conn.cursor()
    await cur.execute(f"CREATE TEMP TABLE {name} ({ddl})")
    await conn.commit()


# -- results ---------------------------------------------------------------------------------------


@live
async def test_each_statement_gets_the_result_a_cursor_would_give(conn) -> None:
    statements = [
        ("SELECT %s::int4 AS a, %s::text AS b", (7, "x")),
        (
            "SELECT %s::numeric, %s::uuid, %s::date, %s::timestamptz",
            (
                D("1.50"),
                uuid.UUID(int=5),
                datetime.date(2024, 3, 4),
                datetime.datetime(2024, 3, 4, 5, 6, tzinfo=datetime.timezone.utc),
            ),
        ),
        (
            "SELECT '{\"k\": [1, 2]}'::jsonb, '{1,2}'::int4[], '10.0.0.1'::inet, 'x'::bytea",
            None,
        ),
        ("SELECT g, g::text FROM generate_series(1, 30) g", None),
        ("SELECT %s::int4 WHERE false", (1,)),
        ("SELECT 1 AS one", None),
    ]
    expected = []
    cur = conn.cursor()
    for sql, params in statements:
        await cur.execute(sql, params)
        expected.append((cur.description, await cur.fetchall(), cur.rowcount))
    results = await conn.pipeline(statements)
    assert len(results) == len(statements)
    for result, (description, rows, rowcount) in zip(results, expected):
        assert (
            isinstance(result, PipelineResult) and result.ready and result.error is None
        )
        assert result.description == description
        assert [list(r) for r in result.rows] == [list(r) for r in rows]
        assert result.rowcount == rowcount
    assert results[2].rows[0][2] == ipaddress.ip_address("10.0.0.1")
    assert results[1].rows[0][0] == D("1.50")


@live
async def test_dml_counts_and_returning(conn) -> None:
    await table(conn, "pl_dml")
    results = await conn.pipeline(
        [
            ("INSERT INTO pl_dml VALUES (%s, %s)", (1, "a")),
            (
                "INSERT INTO pl_dml VALUES (%s, %s), (%s, %s) RETURNING i",
                (2, "b", 3, "c"),
            ),
            ("UPDATE pl_dml SET v = 'u' WHERE i > %s", (1,)),
            ("DELETE FROM pl_dml WHERE i = %s", (99,)),
            ("SELECT i, v FROM pl_dml ORDER BY i", None),
        ]
    )
    assert [r.rowcount for r in results] == [1, 2, 2, 0, 3]
    assert results[0].description is None and results[0].rows == []
    assert [list(r) for r in results[1].rows] == [[2], [3]]
    assert [list(r) for r in results[4].rows] == [[1, "a"], [2, "u"], [3, "u"]]
    await conn.rollback()


@live
async def test_named_placeholders_nulls_and_repeated_statements(conn) -> None:
    results = await conn.pipeline(
        [
            ("SELECT %(a)s::int4 + %(b)s::int4", {"a": 1, "b": 2}),
            ("SELECT %s", (None,)),
            ("SELECT %s::text", (7,)),
            ("SELECT %s::int4", (1,)),
            ("SELECT %s::int4", (2,)),
            ("SELECT %s::int4", (None,)),
        ]
    )
    assert [list(r.rows[0]) for r in results] == [[3], [None], ["7"], [1], [2], [None]]


@live
async def test_an_empty_pipeline_and_a_statement_without_parameters_given_as_a_string(
    conn,
) -> None:
    assert await conn.pipeline([]) == []
    results = await conn.pipeline(["SELECT 1", ("SELECT 2",), ("SELECT %s::int4", [3])])
    assert [r.rows[0][0] for r in results] == [1, 2, 3]


@live
async def test_a_large_pipeline_keeps_its_order(conn) -> None:
    n = 700
    results = await conn.pipeline(
        [("SELECT %s::int4, repeat('x', %s)", (i, i % 50)) for i in range(n)]
    )
    assert [r.rows[0][0] for r in results] == list(range(n))
    assert all(len(r.rows[0][1]) == i % 50 for i, r in enumerate(results))


@live
async def test_pipeline_results_are_independent_lists(conn) -> None:
    a, b = await conn.pipeline([("SELECT 1", None), ("SELECT 1", None)])
    a.rows.append("x")
    assert b.rows == [[1]] and a.rows == [[1], "x"]


# -- the context manager form --------------------------------------------------------------------------------


@live
async def test_the_block_form_fills_the_queued_results_on_exit(conn) -> None:
    async with conn.pipeline() as p:
        assert isinstance(p, Pipeline)
        first = p.execute("SELECT %s::int4", (5,))
        second = p.execute("SELECT 'x'::text")
        assert not first.ready and first.rows == [] and first.rowcount == -1
        assert "pending" in repr(first)
    assert first.ready and first.rows == [[5]] and second.rows == [["x"]]
    assert "rows=1" in repr(first)
    with pytest.raises(InterfaceError, match="already run"):
        p.execute("SELECT 1")
    with pytest.raises(InterfaceError, match="already run"):
        await p.run()


@live
async def test_an_exception_in_the_block_sends_nothing(conn) -> None:
    await table(conn, "pl_blk")
    cur = conn.cursor()
    with pytest.raises(RuntimeError):
        async with conn.pipeline() as p:
            p.execute("INSERT INTO pl_blk VALUES (1, 'a')")
            raise RuntimeError("body failed")
    await cur.execute("SELECT count(*) FROM pl_blk")
    assert (await cur.fetchone())[0] == 0


@live
async def test_the_block_form_raises_the_first_error_on_exit(conn) -> None:
    with pytest.raises(DataError) as caught:
        async with conn.pipeline() as p:
            p.execute("SELECT 1")
            p.execute("SELECT 1/0")
            tail = p.execute("SELECT 3")
    assert [r.error.__class__ for r in caught.value.results] == [
        type(None),
        DataError,
        PipelineAborted,
    ]
    assert tail.error.__class__ is PipelineAborted


@live
async def test_the_block_form_can_keep_the_errors_instead_of_raising(conn) -> None:
    async with conn.pipeline(raise_on_error=False) as p:
        p.execute("SELECT 1/0")
        ok = p.execute("SELECT 2")
    assert isinstance(p._results[0].error, DataError) and isinstance(
        ok.error, PipelineAborted
    )


# -- errors ------------------------------------------------------------------------------------------------


@live
async def test_the_first_error_is_raised_with_every_result_attached(conn) -> None:
    await table(conn, "pl_err")
    with pytest.raises(IntegrityError) as caught:
        await conn.pipeline(
            [
                ("INSERT INTO pl_err VALUES (1, 'a')", None),
                ("INSERT INTO pl_err VALUES (1, 'dup')", None),
                ("INSERT INTO pl_err VALUES (2, 'b')", None),
            ]
        )
    exc = caught.value
    assert exc.sqlstate == "23505" and "duplicate key" in str(exc)
    first, second, third = exc.results
    assert first.error is None and first.rowcount == 1
    assert second.error is exc
    assert isinstance(third.error, PipelineAborted) and isinstance(
        third.error, OperationalError
    )
    assert third.error.sqlstate is None and "aborted" in str(third.error)
    assert third.rows == [] and third.description is None
    await conn.rollback()


@live
async def test_errors_are_returned_in_place_with_raise_on_error_off(conn) -> None:
    results = await conn.pipeline(
        [
            ("SELECT 1", None),
            ("SELECT 1/0", None),
            ("SELECT 3", None),
            ("SELECT 4", None),
        ],
        raise_on_error=False,
    )
    assert results[0].error is None and results[0].rows == [[1]]
    assert (
        isinstance(results[1].error, DataError) and results[1].error.pgcode == "22012"
    )
    assert all(isinstance(r.error, PipelineAborted) for r in results[2:])
    await conn.rollback()


@live
async def test_each_sqlstate_class_maps_like_a_single_statement(conn) -> None:
    await table(conn, "pl_map", "i int primary key, n int not null")
    cur = conn.cursor()
    for sql, kind in [
        ("INSERT INTO pl_map VALUES (1, 1), (1, 2)", IntegrityError),
        ("INSERT INTO pl_map VALUES (1, NULL)", IntegrityError),
        ("SELECT 1/0", DataError),
        ("SELECT * FROM pl_nothing", ProgrammingError),
        ("SELEC 1", ProgrammingError),
    ]:
        with pytest.raises(kind) as single:
            await cur.execute(sql)
        await conn.rollback()
        with pytest.raises(kind) as piped:
            await conn.pipeline([("SELECT 1", None), (sql, None)])
        await conn.rollback()
        assert piped.value.sqlstate == single.value.sqlstate
        assert str(piped.value) == str(single.value)


@live
async def test_the_connection_is_usable_after_a_failed_pipeline(conn) -> None:
    for _ in range(3):
        with pytest.raises(DatabaseError):
            await conn.pipeline([("SELECT 1/0", None), ("SELECT 2", None)])
        await conn.rollback()
        assert await scalar(conn, "SELECT %s::int4", (9,)) == 9
        assert [
            r.rows[0][0]
            for r in await conn.pipeline([("SELECT 1", None), ("SELECT 2", None)])
        ] == [1, 2]
        await conn.rollback()


@live
async def test_a_statement_that_cannot_be_parsed_fails_the_pipeline_before_anything_runs(
    conn,
) -> None:
    await table(conn, "pl_pre")
    results = await conn.pipeline(
        [
            ("INSERT INTO pl_pre VALUES (1, 'a')", None),
            ("SELEC 2", None),
            ("INSERT INTO pl_pre VALUES (2, 'b')", None),
        ],
        raise_on_error=False,
    )
    assert isinstance(results[0].error, PipelineAborted)
    assert (
        isinstance(results[1].error, ProgrammingError)
        and results[1].error.sqlstate == "42601"
    )
    assert isinstance(results[2].error, PipelineAborted)
    await conn.rollback()
    assert await scalar(conn, "SELECT count(*) FROM pl_pre") == 0


@live
async def test_bad_parameters_raise_before_anything_is_sent_or_state_changes(
    conn,
) -> None:
    state = conn._state
    with pytest.raises(InterfaceError):
        await conn.pipeline([("SELECT 1", None), ("SELECT %s::int4", None)])
    with pytest.raises(InterfaceError):
        await conn.pipeline([("SELECT %s::int4, %s::int4", (1,))])
    with pytest.raises(InterfaceError):
        await conn.pipeline([("SELECT %(a)s::int4", {"b": 1})])
    assert not state.in_transaction and not state.inflight
    assert await scalar(conn, "SELECT 1") == 1


@live
async def test_transaction_control_and_ddl_are_refused(conn) -> None:
    for sql in [
        "BEGIN",
        "commit",
        "ROLLBACK",
        "SAVEPOINT s",
        "RELEASE s",
        "CREATE TABLE pl_never (i int)",
        "DROP TABLE pl_never",
        "ALTER TABLE x ADD y int",
        "TRUNCATE x",
        "SET search_path = public",
        "RESET ALL",
        "-- c\nROLLBACK",
    ]:
        with pytest.raises(NotSupportedError, match="cannot run inside a pipeline"):
            await conn.pipeline([("SELECT 1", None), (sql, None)])
        await conn.rollback()
    assert await scalar(conn, "SELECT 1") == 1


@live
async def test_a_deferred_constraint_failing_at_commit_is_raised_and_no_result_is_valid(
    conn,
) -> None:
    await table(
        conn,
        "pl_def",
        "i int, CONSTRAINT pl_def_u UNIQUE (i) DEFERRABLE INITIALLY DEFERRED",
    )
    conn.autocommit = True
    with pytest.raises(IntegrityError) as caught:
        await conn.pipeline(
            [
                ("INSERT INTO pl_def VALUES (1)", None),
                ("INSERT INTO pl_def VALUES (1)", None),
            ]
        )
    assert [r.error for r in caught.value.results] == [None, None]
    assert caught.value.sqlstate == "23505"
    assert await scalar(conn, "SELECT count(*) FROM pl_def") == 0


# -- transactions ---------------------------------------------------------------------------------------------


@live
async def test_by_default_a_pipeline_opens_the_transaction_like_execute(conn) -> None:
    await table(conn, "pl_tx")
    state = conn._state
    assert not state.in_transaction
    await conn.pipeline(
        [
            ("INSERT INTO pl_tx VALUES (1, 'a')", None),
            ("INSERT INTO pl_tx VALUES (2, 'b')", None),
        ]
    )
    assert state.in_transaction
    assert await scalar(conn, "SELECT count(*) FROM pl_tx") == 2
    await conn.rollback()
    assert await scalar(conn, "SELECT count(*) FROM pl_tx") == 0
    await conn.pipeline([("INSERT INTO pl_tx VALUES (1, 'a')", None)])
    await conn.commit()
    assert not state.in_transaction
    assert await scalar(conn, "SELECT count(*) FROM pl_tx") == 1
    await conn.rollback()


@live
async def test_inside_an_open_transaction_a_pipeline_joins_it_and_an_error_aborts_it(
    conn,
) -> None:
    await table(conn, "pl_join")
    cur = conn.cursor()
    await cur.execute("INSERT INTO pl_join VALUES (0, 'before')")
    await conn.pipeline([("INSERT INTO pl_join VALUES (1, 'a')", None)])
    with pytest.raises(DataError):
        await conn.pipeline(
            [("INSERT INTO pl_join VALUES (2, 'b')", None), ("SELECT 1/0", None)]
        )
    with pytest.raises(OperationalError) as aborted:
        await cur.execute("SELECT 1")
    assert aborted.value.sqlstate == "25P02"
    await conn.rollback()
    assert await scalar(conn, "SELECT count(*) FROM pl_join") == 0
    assert await scalar(conn, "SELECT 5::int4") == 5
    await conn.rollback()


@live
async def test_in_autocommit_a_pipeline_is_one_implicit_transaction(conn) -> None:
    await table(conn, "pl_auto")
    conn.autocommit = True
    state = conn._state
    await conn.pipeline(
        [
            ("INSERT INTO pl_auto VALUES (1, 'a')", None),
            ("INSERT INTO pl_auto VALUES (2, 'b')", None),
        ]
    )
    assert not state.in_transaction
    assert await scalar(conn, "SELECT count(*) FROM pl_auto") == 2
    results = await conn.pipeline(
        [
            ("INSERT INTO pl_auto VALUES (3, 'c')", None),
            ("INSERT INTO pl_auto VALUES (1, 'dup')", None),
            ("INSERT INTO pl_auto VALUES (4, 'd')", None),
        ],
        raise_on_error=False,
    )
    assert results[0].error is None and isinstance(results[1].error, IntegrityError)
    assert await scalar(conn, "SELECT count(*) FROM pl_auto") == 2, (
        "the whole pipeline rolled back, statement 0 included"
    )
    assert await scalar(conn, "SELECT 7::int4") == 7


@live(lazy_begin=True)
async def test_with_lazy_begin_a_pipeline_of_selects_opens_no_transaction(conn) -> None:
    state = conn._state
    await conn.pipeline([("SELECT 1", None), ("SELECT %s::int4", (2,))])
    assert not state.in_transaction
    await table(conn, "pl_lazy")
    await conn.pipeline(
        [("SELECT 1", None), ("INSERT INTO pl_lazy VALUES (1, 'a')", None)]
    )
    assert state.in_transaction, (
        "one statement that writes opens it, for the whole pipeline"
    )
    await conn.rollback()
    assert await scalar(conn, "SELECT count(*) FROM pl_lazy") == 0


@live
async def test_characteristics_of_the_connections_transactions_apply_to_a_pipeline(
    conn,
) -> None:
    cur = conn.cursor()
    await cur.execute("DROP TABLE IF EXISTS pl_ro")
    await cur.execute("CREATE TABLE pl_ro (i int, v text)")
    await conn.commit()
    try:
        conn.readonly = True
        results = await conn.pipeline(
            [("SELECT 1", None), ("INSERT INTO pl_ro VALUES (1, 'a')", None)],
            raise_on_error=False,
        )
        assert results[0].error is None
        assert (
            isinstance(results[1].error, Error) and results[1].error.sqlstate == "25006"
        )
        await conn.rollback()
        conn.readonly = None
        assert await scalar(conn, "SELECT count(*) FROM pl_ro") == 0
        await conn.rollback()
    finally:
        conn.readonly = None
        await conn.rollback()
        await cur.execute("DROP TABLE pl_ro")
        await conn.commit()


# -- the statement cache ---------------------------------------------------------------------------------------


@live
async def test_statements_are_prepared_once_and_shared_with_execute(conn) -> None:
    cur = conn.cursor()

    async def prepared() -> int:
        return await scalar(conn, "SELECT count(*) FROM pg_prepared_statements")

    # Count by statement text through a fresh connection's view: the first pipeline prepares the
    # distinct statements, repeating it prepares nothing, and execute reuses the same ones.
    statements = [
        ("SELECT %s::int4 + 1 AS pl_cache_probe_a", (i,)) for i in range(20)
    ] + [("SELECT %s::text || 'x' AS pl_cache_probe_b", ("t",)) for _ in range(20)]
    before = await prepared()
    await conn.pipeline(statements)
    after_first = await prepared()
    assert after_first - before == 2
    for _ in range(3):
        await conn.pipeline(statements)
    assert await prepared() == after_first
    await cur.execute("SELECT %s::int4 + 1 AS pl_cache_probe_a", (1,))
    assert await prepared() == after_first
    await conn.pipeline([("SELECT %s::int4 + 1 AS pl_cache_probe_a", (5,))])
    assert await prepared() == after_first


@live
async def test_a_schema_change_re_prepares_statements_used_in_a_pipeline(conn) -> None:
    cur = conn.cursor()
    await cur.execute("CREATE TEMP TABLE pl_ddl (a int)")
    await conn.commit()
    await cur.execute("INSERT INTO pl_ddl VALUES (1)")
    await conn.commit()
    assert [
        list(r) for r in (await conn.pipeline([("SELECT * FROM pl_ddl", None)]))[0].rows
    ] == [[1]]
    await cur.execute("ALTER TABLE pl_ddl ADD COLUMN b text DEFAULT 'x'")
    await conn.commit()
    res = (await conn.pipeline([("SELECT * FROM pl_ddl", None)]))[0]
    assert [d[0] for d in res.description] == ["a", "b"] and [
        list(r) for r in res.rows
    ] == [[1, "x"]]
    await conn.rollback()


# -- cancellation, other users of the connection ----------------------------------------------------------------


@live
async def test_a_cancelled_pipeline_leaves_the_connection_usable(conn) -> None:
    warm = [("SELECT pg_sleep(%s), %s::int4", (0.0, 1)), ("SELECT 2", None)]
    await conn.pipeline(warm)
    await conn.rollback()
    for delay in (0.0001, 0.01, 0.05, 0.1):
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(
                conn.pipeline(
                    [("SELECT pg_sleep(%s), %s::int4", (0.4, 1)), ("SELECT 2", None)]
                ),
                delay,
            )
        assert await scalar(conn, "SELECT %s::int4", (222,)) == 222
        await conn.rollback()


@live
async def test_a_pipeline_cancelled_while_its_statements_are_being_prepared(
    conn,
) -> None:
    for delay in (0.0001, 0.0005, 0.002):
        sql = f"SELECT pg_sleep(0.2), {int(delay * 1e4)}::int4 AS pl_cancel_prep"
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(
                conn.pipeline([(sql, None), ("SELECT 2", None)]), delay
            )
        assert await scalar(conn, "SELECT %s::int4", (5,)) == 5
        await conn.rollback()


@live
async def test_a_statement_started_during_a_pipeline_waits_for_it(conn) -> None:
    pipelined = asyncio.ensure_future(
        conn.pipeline([("SELECT pg_sleep(0.2), 1", None), ("SELECT 2", None)])
    )
    await asyncio.sleep(0.02)
    follower = asyncio.ensure_future(scalar(conn, "SELECT 3"))
    second_pipeline = asyncio.ensure_future(conn.pipeline([("SELECT 4", None)]))
    results = await pipelined
    assert [r.rows[0][-1] for r in results] == [1, 2]
    assert await follower == 3
    assert (await second_pipeline)[0].rows == [[4]]
    await conn.rollback()


@live
async def test_a_pipeline_on_a_closed_connection_raises_interface_error(conn) -> None:
    await conn.close()
    with pytest.raises(InterfaceError):
        conn.pipeline([("SELECT 1", None)])


def test_a_connection_killed_mid_pipeline_raises_and_stays_dead(dsn: str) -> None:
    async def go() -> None:
        conn = await asyncapi.connect(dsn)
        killer = await asyncapi.connect(dsn)
        try:
            pid = await scalar(conn, "SELECT pg_backend_pid()")
            await conn.rollback()
            await conn.pipeline([("SELECT pg_sleep(%s)", (0.0,)), ("SELECT 2", None)])
            await conn.rollback()

            async def kill() -> None:
                await asyncio.sleep(0.2)
                await killer.cursor().execute("SELECT pg_terminate_backend(%s)", (pid,))

            task = asyncio.ensure_future(kill())
            with pytest.raises(Error) as caught:
                await conn.pipeline(
                    [
                        ("SELECT 1", None),
                        ("SELECT pg_sleep(%s)", (5.0,)),
                        ("SELECT 3", None),
                    ]
                )
            await task
            results = caught.value.results
            assert (
                results[0].error is None
                and results[1].error is not None
                and results[2].error is not None
            )
            assert not conn._state.peek_alive()
            with pytest.raises(Error):
                await conn.pipeline([("SELECT 1", None)])
            with pytest.raises(Error):
                await conn.cursor().execute("SELECT 1")
        finally:
            await killer.close()
            await conn.close()

    run(go())


# -- pools ------------------------------------------------------------------------------------------------------


def test_a_pooled_connection_pipelines_and_is_reusable(dsn: str) -> None:
    async def go() -> list[int]:
        pool = asyncapi.create_pool(dsn, max_size=2)
        try:
            out = []
            for i in range(5):
                async with pool.acquire() as conn:
                    results = await conn.pipeline(
                        [("SELECT %s::int4", (i,)), ("SELECT %s::int4 * 2", (i,))]
                    )
                    out.append(results[1].rows[0][0])
                    await conn.rollback()
            return out
        finally:
            await pool.close()

    assert run(go()) == [0, 2, 4, 6, 8]


def test_two_connections_pipeline_concurrently(dsn: str) -> None:
    async def one(i: int) -> int:
        conn = await asyncapi.connect(dsn)
        try:
            total = 0
            for _ in range(10):
                rs = await conn.pipeline([("SELECT %s::int4", (i,)) for _ in range(30)])
                total += sum(r.rows[0][0] for r in rs)
                await conn.rollback()
            return total
        finally:
            await conn.close()

    async def go() -> list[int]:
        return await asyncio.gather(*(one(i) for i in range(1, 5)))

    assert run(go()) == [300 * i for i in range(1, 5)]


def test_a_pipeline_of_many_distinct_statements_completes(dsn):
    """More than 30 distinct statements that all need preparing: ``futures::join_all`` of that many
    futures polls only the ones a waker named, and the engine's futures never register one."""

    async def body() -> None:
        conn = await asyncapi.connect(dsn)
        try:
            for count in (25, 31, 64, 150):
                items = [(f"select {i} as v{i}", ()) for i in range(count)]
                results = await asyncio.wait_for(conn.pipeline(items), 30)
                assert [r.rows for r in results] == [[[i]] for i in range(count)]
        finally:
            await conn.close()

    qa_support.run(body(), 120)


# -- pipeline_json / fetch_json: the engine renders the rows ---------------------------------------


def _decoded_documents(results) -> list:
    """What ``pipeline`` decodes, in the shape ``pipeline_json`` renders (the Python reference)."""
    return json.loads(asyncapi._dump_documents(results))


@live
async def test_pipeline_json_equals_the_decoded_rows(conn) -> None:
    statements = [
        ("SELECT %s::int4 AS a, %s::text AS b, %s::bool AS c, NULL::int4 AS n", (7, 'q"u\\o\nté 😀', True)),
        (
            "SELECT %s::numeric AS num, %s::uuid AS id, %s::date AS d, %s::timestamptz AS tz, "
            "'2024-03-04 05:06:07.080901'::timestamp AS ts, '12:34:56.7'::time AS t",
            (
                D("-1.50"),
                uuid.UUID(int=5),
                datetime.date(2024, 3, 4),
                datetime.datetime(2024, 3, 4, 5, 6, tzinfo=datetime.timezone.utc),
            ),
        ),
        (
            "SELECT '{\"k\": [1, 2.5, null]}'::jsonb AS j, '{\"a\":1}'::json AS j2, "
            "'{1,2}'::int4[] AS arr, '{a,b}'::text[] AS words, 1.25::float8 AS f, 9007199254740993::int8 AS big",
            None,
        ),
        ("SELECT g, g::text AS t FROM generate_series(1, 40) g", None),
        ("SELECT %s::int4 AS x WHERE false", (1,)),
        ('SELECT 1 AS "a""b", 2 AS "é", 3 AS "with space"', None),
    ]
    rendered = await conn.pipeline_json(statements)
    assert rendered.__class__ is bytes
    results = await conn.pipeline(statements)
    assert json.loads(rendered) == _decoded_documents(results)
    assert json.loads(rendered)[4] == []
    assert json.loads(rendered)[0][0]["b"] == 'q"u\\o\nté 😀'
    assert list(json.loads(rendered)[5][0]) == ['a"b', "é", "with space"]
    # compact, in column order
    assert rendered.startswith(b'[[{"a":7,"b":"q\\"u')


@live
async def test_fetch_json_is_the_rows_of_one_statement(conn) -> None:
    assert await conn.fetch_json("SELECT 1 AS a, 'x' AS b") == b'[{"a":1,"b":"x"}]'
    assert await conn.fetch_json("SELECT %s::int4 AS a WHERE false", (1,)) == b"[]"
    assert await conn.pipeline_json([]) == b"[]"
    assert await conn.pipeline_json(["SELECT 1 AS a", ("SELECT %s::int4 AS b", (2,))]) == b'[[{"a":1}],[{"b":2}]]'


@live
async def test_pipeline_json_renders_dml_returning_and_leaves_the_transaction_open(conn) -> None:
    await table(conn, "plj_dml")
    out = await conn.pipeline_json(
        [
            ("INSERT INTO plj_dml VALUES (%s, %s) RETURNING i, v", (1, "a")),
            ("INSERT INTO plj_dml VALUES (2, 'b')", None),
            ("SELECT i, v FROM plj_dml ORDER BY i", None),
        ]
    )
    assert json.loads(out) == [[{"i": 1, "v": "a"}], [], [{"i": 1, "v": "a"}, {"i": 2, "v": "b"}]]
    await conn.rollback()
    assert await scalar(conn, "SELECT count(*) FROM plj_dml") == 0


@live
async def test_a_result_the_engine_cannot_render_is_rendered_from_python_rows(conn) -> None:
    out = await conn.pipeline_json(
        ["SELECT 1 AS a", "SELECT interval '1 day 2 hours' AS i, '\\x0102'::bytea AS b"]
    )
    documents = json.loads(out)
    assert documents[0] == [{"a": 1}]
    assert documents[1] == [{"i": "P1DT2H", "b": "0102"}]


@live
async def test_a_pipeline_that_writes_is_not_run_twice_when_it_cannot_be_rendered(conn) -> None:
    await table(conn, "plj_twice", "i int, span interval")
    with pytest.raises(NotSupportedError):
        await conn.pipeline_json(
            [("INSERT INTO plj_twice VALUES (1, interval '1 day') RETURNING span", None)]
        )
    # the statement ran once (the pipeline is one transaction of the connection)
    assert await scalar(conn, "SELECT count(*) FROM plj_twice") == 1
    await conn.rollback()


@live
async def test_pipeline_json_raises_the_failing_statements_error_and_the_connection_survives(conn) -> None:
    with pytest.raises(ProgrammingError):
        await conn.pipeline_json(["SELECT 1", "SELECT nope", "SELECT 3"])
    await conn.rollback()
    with pytest.raises(DataError):
        await conn.pipeline_json([("SELECT %s::int4 / 0", (1,))])
    await conn.rollback()
    assert await conn.fetch_json("SELECT 5 AS ok") == b'[{"ok":5}]'


@live
async def test_pipeline_json_in_autocommit_is_one_implicit_transaction(conn) -> None:
    await table(conn, "plj_auto")
    conn.autocommit = True
    await conn.pipeline_json([("INSERT INTO plj_auto VALUES (1, 'a')", None)])
    assert await scalar(conn, "SELECT count(*) FROM plj_auto") == 1
    with pytest.raises(ProgrammingError):
        await conn.pipeline_json(
            [("INSERT INTO plj_auto VALUES (2, 'b')", None), ("SELECT nope", None)]
        )
    assert await scalar(conn, "SELECT count(*) FROM plj_auto") == 1


def test_the_pool_runs_pipeline_json_and_fetch_json(dsn) -> None:
    async def body() -> None:
        pool = asyncapi.create_pool(dsn, max_size=3)
        try:
            docs = await asyncio.gather(
                *[pool.pipeline_json([(f"SELECT {i} AS v", None), ("SELECT 'x' AS w", None)]) for i in range(8)]
            )
            assert [json.loads(d) for d in docs] == [[[{"v": i}], [{"w": "x"}]] for i in range(8)]
            assert await pool.fetch_json("SELECT %s::int4 AS v", (3,)) == b'[{"v":3}]'
        finally:
            await pool.close()

    qa_support.run(body(), 60)


def test_reads_only_is_conservative() -> None:
    reads = asyncapi._reads_only
    assert reads("SELECT 1") and reads("  \n(select 1)") and reads("-- c\nWITH x AS (SELECT 1) SELECT * FROM x")
    assert reads("/* c */ VALUES (1)")
    assert not reads("INSERT INTO t VALUES (1)")
    assert not reads("WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x")
    assert not reads("SELECT * FROM t FOR UPDATE")
    assert not reads("EXPLAIN SELECT 1")
