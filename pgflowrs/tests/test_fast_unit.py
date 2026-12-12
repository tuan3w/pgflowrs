"""``pgflowrs.fast.FastDB``: construction, statement preparation and error paths."""

from __future__ import annotations

import decimal
import enum

import pytest

sa = pytest.importorskip("sqlalchemy")

from sqlalchemy import (  # noqa: E402
    Column,
    Enum,
    MetaData,
    Numeric,
    String,
    Table,
    Uuid,
    bindparam,
    exc,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402
from sqlalchemy.pool import NullPool  # noqa: E402

import qa_support  # noqa: E402
from pgflowrs import sqlalchemy_pgflowrs  # noqa: E402,F401  (registers the dialects)
from pgflowrs.fast import FastDB, _read_only  # noqa: E402

URL = "postgresql+pgflowrs_async://u:p@h:1/d"


class Color(enum.Enum):
    red = "red"


def things() -> Table:
    return Table(
        "t", MetaData(),
        Column("a", String), Column("j", JSONB), Column("c", Enum(Color, name="qa_color")),
        Column("u", Uuid), Column("n", Numeric(12, 2)),
    )


@pytest.mark.parametrize(
    ("sql", "read_only"),
    [
        ("SELECT 1", True), ("  select a from t where b = %s", True), ("SELECT a FROM t ORDER BY 1", True),
        ("WITH c AS (SELECT 1) SELECT * FROM c", True), ("with c as (select 1) select * from c", True),
        ("SELECT a FROM t FOR UPDATE", False), ("SELECT nextval('s')", False), ("SELECT pg_advisory_lock(1)", False),
        ("WITH c AS (INSERT INTO t VALUES (1) RETURNING a) SELECT * FROM c", False),
        ("WITH c AS (UPDATE t SET a = 1 RETURNING a) SELECT * FROM c", False),
        ("WITH c AS (DELETE FROM t RETURNING a) SELECT * FROM c", False),
        ("WITH c AS (MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE RETURNING 1) SELECT 1", False),
        ("WITH c AS (SELECT 1) SELECT nextval('s')", False), ("WITH c AS (SELECT 1 FOR UPDATE) SELECT 1", False),
        ("INSERT INTO t VALUES (1)", False), ("UPDATE t SET a = 1", False), ("", False), ("   ", False),
        ("VALUES (1)", False), ("WITHOUT x", False), ("SELECT 1 /* c */", False),
    ],
)
def test_read_only_classification(sql: str, read_only: bool) -> None:
    assert _read_only(sql) is read_only


def test_a_wrong_engine_is_refused_with_its_driver_named() -> None:
    with pytest.raises(exc.ArgumentError, match="pgflowrs driver.*postgresql\\+psycopg2"):
        FastDB.from_engine(sa.create_engine("postgresql+psycopg2://u:p@h/d"))
    with pytest.raises(exc.ArgumentError, match="sqlite"):
        FastDB.from_engine(sa.create_engine("sqlite://"))


def test_from_engine_defaults_and_options() -> None:
    engine = create_async_engine(URL + "?lazy_begin=1", pool_size=7)
    db = FastDB.from_engine(engine)
    assert db._pool._max_size == 7
    assert db._pool._lazy_begin is True
    assert db._pool._dsn == "postgresql://u:p@h:1/d"
    assert db._pool._server_settings is None
    assert db._cache.capacity == db._metadata_limit == 1000

    db = FastDB.from_engine(
        create_async_engine(URL, poolclass=NullPool),
        server_settings={"application_name": "x"}, compiled_cache_size=5,
    )
    assert db._pool._max_size == 10  # a pool without a size: the default
    assert db._pool._server_settings == {"application_name": "x"}
    assert db._cache.capacity == db._metadata_limit == 5

    assert FastDB.from_engine(create_async_engine(URL, pool_size=7), max_size=3)._pool._max_size == 3
    assert FastDB.from_engine(create_async_engine(URL))._pool._max_size == 5  # SQLAlchemy's default pool size
    assert FastDB.from_engine(sa.create_engine("postgresql+pgflowrs://u:p@h:1/d"))._pool._max_size == 5


def test_a_string_statement_is_wrapped_in_text_and_dml_is_refused() -> None:
    db = FastDB.from_engine(create_async_engine(URL))
    _, sql, values = db._prepare("SELECT :a, :b", {"a": 1, "b": 2})
    assert sql == "SELECT %(a)s, %(b)s" and values == {"a": 1, "b": 2}
    t = things()
    for dml in (t.insert().values(a="x"), t.update().values(a="x"), t.delete()):
        with pytest.raises(exc.ArgumentError, match="reads only"):
            db._prepare(dml, None)
    with pytest.raises(exc.ArgumentError, match="plain SELECT"):
        db._prepare(select(t.c.a).with_for_update(), None)
    with pytest.raises(exc.ArgumentError, match="plain SELECT"):
        db._prepare(text("SELECT nextval('s')"), None)


def test_parameters_are_processed_like_the_engine_does() -> None:
    db = FastDB.from_engine(create_async_engine(URL))
    t = things()
    cases = [
        (select(t.c.a).where(t.c.a == bindparam("a%b")), {"a%b": "x"}, {"aPb": "x"}),  # the escaped name the SQL uses
        (select(t.c.a).where(t.c.j == bindparam("j")), {"j": {"k": 1}}, {"j": '{"k": 1}'}),
        (select(t.c.a).where(t.c.c == bindparam("c")), {"c": Color.red}, {"c": "red"}),
        (select(t.c.a).where(t.c.n == bindparam("n")), {"n": decimal.Decimal("1.50")}, {"n": decimal.Decimal("1.50")}),
        (select(t.c.a).where(t.c.a.in_(["a", "b"])), None, {"a_1_1": "a", "a_1_2": "b"}),
    ]
    for statement, params, expected in cases:
        _, sql, values = db._prepare(statement, params)
        assert values == expected, sql
        assert all(f"%({name})s" in sql for name in values), sql


def test_a_statement_is_compiled_once_and_cached() -> None:
    db = FastDB.from_engine(create_async_engine(URL), compiled_cache_size=2)
    t = things()
    first = select(t.c.a).where(t.c.a == bindparam("x"))
    compiled, _, _ = db._prepare(first, {"x": 1})
    again, _, _ = db._prepare(first, {"x": 2})
    assert again is compiled and len(db._cache) == 1
    for k in range(3):
        db._prepare(select(t.c.a).where(t.c.a == k), None)
    assert len(db._cache) <= 4  # LRUCache keeps a bounded number (capacity plus its slack)


def test_result_metadata_is_cached_per_statement_and_bounded() -> None:
    db = FastDB.from_engine(create_async_engine(URL), compiled_cache_size=2)
    t = things()
    desc = [("a", 25, None, None, None, None, None)]
    compiled, _, _ = db._prepare(select(t.c.a), None)
    meta = db._result_metadata(compiled, desc)
    assert db._result_metadata(compiled, desc) is meta
    for k in range(3):
        c, _, _ = db._prepare(select(t.c.a).where(t.c.a == str(k)), None)
        db._result_metadata(c, desc)
    assert len(db._metadata) <= 2  # cleared when it reaches the limit, never grows past it
    assert list(meta.keys) == ["a"]


def test_result_metadata_uses_the_driver_oid_of_each_column() -> None:
    """The result processor of each column is looked up by that column's own type OID
    (description[i][1]), not by its name or position."""
    db = FastDB.from_engine(create_async_engine(URL))
    t = things()
    compiled, _, _ = db._prepare(select(t.c.n, t.c.u), None)
    desc = [("n", 1700, None, None, None, None, None), ("u", 2950, None, None, None, None, None)]
    meta = db._result_metadata(compiled, desc)
    assert list(meta.keys) == ["n", "u"]
    plain, _, _ = db._prepare(text("SELECT 1 AS x, 2 AS y"), None)
    assert list(db._result_metadata(plain, [("x", 23, None, None, None, None, None), ("y", 23, None, None, None, None, None)]).keys) == ["x", "y"]


def test_a_text_statement_takes_its_column_names_from_the_description() -> None:
    db = FastDB.from_engine(create_async_engine(URL))
    compiled, _, _ = db._prepare(text("SELECT a AS first, b AS second FROM t"), None)
    names = [("first", 25, None, None, None, None, None), ("second", 25, None, None, None, None, None)]
    assert list(db._result_metadata(compiled, names).keys) == ["first", "second"]


# -- against the server --------------------------------------------------------------------------------


def run(coro):
    return qa_support.run(coro, timeout=60)


def test_errors_keep_the_statement_and_parameters(dsn: str) -> None:
    async def go() -> exc.DBAPIError:
        engine = create_async_engine(dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1))
        db = FastDB.from_engine(engine, max_size=1)
        try:
            with pytest.raises(exc.ProgrammingError) as info:
                await db.execute(text("SELECT * FROM qa_fast_no_such WHERE x = :v"), {"v": 5})
            return info.value
        finally:
            await db.close()
            await engine.dispose()

    error = run(go())
    assert error.params == {"v": 5}  # parameters are not hidden
    assert "qa_fast_no_such" in error.statement
    assert isinstance(error.orig, sqlalchemy_pgflowrs.dbapi.ProgrammingError)


def test_a_statement_without_rows_returns_an_empty_result(dsn: str) -> None:
    async def go() -> tuple:
        engine = create_async_engine(dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1))
        db = FastDB.from_engine(engine, max_size=1)
        try:
            result = await db.execute("SELECT")
            return result.all(), list(result.keys())
        finally:
            await db.close()
            await engine.dispose()

    assert run(go()) == ([], [])


def test_the_connection_is_released_after_every_statement_and_a_disconnect_is_discarded(dsn: str) -> None:
    async def go() -> list:
        engine = create_async_engine(dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1))
        db = FastDB.from_engine(engine, max_size=1)
        out = []
        try:
            for i in range(3):
                out.append((await db.execute(text("SELECT :i + 0"), {"i": i})).scalar())
            conn = db._pool._all[0]
            out.append(len(db._pool._all))
            pid = (await db.execute(text("SELECT pg_backend_pid()"))).scalar()
            async with engine.connect() as killer:
                await killer.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
            for _ in range(100):
                if conn._state.peek_alive() is False:
                    break
                await __import__("asyncio").sleep(0.02)
            out.append((await db.execute(text("SELECT 1"))).scalar())
            out.append(db._pool._all[0] is not conn)  # the dead one was replaced, not reused
            return out
        finally:
            await db.close()
            await engine.dispose()

    assert run(go()) == [0, 1, 2, 1, 1, True]


def test_close_and_context_manager_close_the_pool(dsn: str) -> None:
    async def go() -> list:
        engine = create_async_engine(dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1))
        out = []
        try:
            async with FastDB.from_engine(engine, max_size=1) as db:
                await db.execute(text("SELECT 1"))
                out.append(db._pool._closed)
            out.append(db._pool._closed)
            db2 = FastDB.from_engine(engine, max_size=1)
            await db2.close()
            out.append(db2._pool._closed)
            return out
        finally:
            await engine.dispose()

    assert run(go()) == [False, True, True]
