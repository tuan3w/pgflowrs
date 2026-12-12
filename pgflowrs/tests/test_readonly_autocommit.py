"""``readonly`` on an autocommit connection.

An autocommit connection never sends a ``BEGIN``, so the ``READ ONLY`` of ``BEGIN READ ONLY`` never
reached it and ``readonly = True`` let every write through. The setting is the session's
``default_transaction_read_only`` there (psycopg2's ``set_session(readonly=True, autocommit=True)``):
sent once per change, before the next statement, and taken back when autocommit is switched off.
"""

from __future__ import annotations

import pytest

sa = pytest.importorskip("sqlalchemy")

import qa_support
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from pgflowrs import asyncapi, dbapi
from pgflowrs.asyncapi import Pool, _ConnState

run = qa_support.run

TABLE = "ro_autocommit_t"


@pytest.fixture()
def table(dsn: str):
    c = dbapi.connect(dsn)
    c.autocommit = True
    cur = c.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    cur.execute(f"CREATE TABLE {TABLE} (i int)")
    try:
        yield TABLE
    finally:
        cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
        c.close()


def _count(dsn: str) -> int:
    c = dbapi.connect(dsn)
    try:
        cur = c.cursor()
        cur.execute(f"SELECT count(*) FROM {TABLE}")
        return cur.fetchone()[0]
    finally:
        c.close()


def _is_read_only_error(error: BaseException) -> bool:
    return isinstance(error, dbapi.Error) and error.sqlstate == "25006"


# -- the synchronous DBAPI -----------------------------------------------------------------------------------


def test_sync_readonly_refuses_writes_on_an_autocommit_connection(dsn: str, table: str) -> None:
    c = dbapi.connect(dsn)
    try:
        c.autocommit = True
        c.readonly = True
        cur = c.cursor()
        cur.execute("SELECT 1")
        assert cur.fetchone() == (1,)
        with pytest.raises(dbapi.OperationalError) as caught:
            cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
        assert _is_read_only_error(caught.value)
        with pytest.raises(dbapi.OperationalError):
            cur.execute(f"INSERT INTO {TABLE} VALUES (2)")  # every statement, not the first only
        assert _count(dsn) == 0
    finally:
        c.close()


def test_sync_readonly_false_allows_writes_when_the_session_was_made_read_only(dsn: str, table: str) -> None:
    c = dbapi.connect(dsn)
    try:
        c.autocommit = True
        cur = c.cursor()
        cur.execute("SET default_transaction_read_only = on")
        with pytest.raises(dbapi.OperationalError):
            cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
        c.readonly = False
        cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
        c.readonly = None  # DEFAULT: the server's own setting, not the SET above
        cur.execute("SHOW default_transaction_read_only")
        assert cur.fetchone() == ("off",)
    finally:
        c.close()
    assert _count(dsn) == 1


def test_sync_readonly_none_restores_the_server_default(dsn: str, table: str) -> None:
    c = dbapi.connect(dsn)
    try:
        c.autocommit = True
        c.readonly = True
        cur = c.cursor()
        with pytest.raises(dbapi.OperationalError):
            cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
        c.readonly = None
        cur.execute(f"INSERT INTO {TABLE} VALUES (2)")
    finally:
        c.close()
    assert _count(dsn) == 1


def test_sync_the_setting_is_sent_once_per_change(dsn: str, table: str) -> None:
    c = dbapi.connect(dsn)
    sent: list[bool | None] = []
    real = c._apply_session_readonly

    def spy(value: bool | None) -> None:
        sent.append(value)
        real(value)

    c._apply_session_readonly = spy  # type: ignore[method-assign]
    try:
        c.autocommit = True
        cur = c.cursor()
        cur.execute("SELECT 1")
        assert sent == []  # nothing asked for: nothing sent
        c.readonly = True
        for _ in range(5):
            cur.execute("SELECT 1")
        assert sent == [True]
        c.readonly = False
        cur.execute("SELECT 1")
        cur.execute("SELECT 1")
        assert sent == [True, False]
    finally:
        c.close()


def test_sync_switching_autocommit_off_gives_the_session_back_and_on_asks_again(dsn: str, table: str) -> None:
    c = dbapi.connect(dsn)
    try:
        c.autocommit = True
        c.readonly = True
        cur = c.cursor()
        cur.execute("SHOW default_transaction_read_only")
        assert cur.fetchone() == ("on",)
        c.autocommit = False
        cur.execute("SHOW default_transaction_read_only")
        assert cur.fetchone() == ("off",)  # the session is the server's again ...
        cur.execute("SHOW transaction_read_only")
        assert cur.fetchone() == ("on",)  # ... and the transaction is READ ONLY by its BEGIN
        c.rollback()
        c.autocommit = True
        cur.execute("SHOW default_transaction_read_only")
        assert cur.fetchone() == ("on",)
        with pytest.raises(dbapi.OperationalError):
            cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
    finally:
        c.close()


def test_sync_deferrable_is_ignored_outside_a_transaction(dsn: str, table: str) -> None:
    c = dbapi.connect(dsn)
    try:
        c.autocommit = True
        c.deferrable = True
        cur = c.cursor()
        cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
    finally:
        c.close()
    assert _count(dsn) == 1


# -- the asyncio driver --------------------------------------------------------------------------------------


def test_async_readonly_refuses_writes_on_an_autocommit_connection(dsn: str, table: str) -> None:
    async def go() -> None:
        conn = await asyncapi.connect(dsn)
        try:
            conn.autocommit = True
            conn.readonly = True
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            assert await cur.fetchone() == [1]
            for value in (1, 2):
                with pytest.raises(dbapi.OperationalError) as caught:
                    await cur.execute(f"INSERT INTO {TABLE} VALUES ({value})")
                assert _is_read_only_error(caught.value)
            conn.readonly = False
            await cur.execute(f"INSERT INTO {TABLE} VALUES (3)")
            conn.readonly = True
            conn.readonly = None
            await cur.execute(f"INSERT INTO {TABLE} VALUES (4)")
        finally:
            await conn.close()

    run(go())
    assert _count(dsn) == 2


def test_async_readonly_holds_on_every_statement_path(dsn: str, table: str) -> None:
    """A pipeline, ``pipeline_json`` and the independent flights of ``FastDB`` are not cursor
    statements: each of them must find the setting in force."""

    async def go() -> None:
        conn = await asyncapi.connect(dsn)
        try:
            conn.autocommit = True
            conn.readonly = True
            results = await conn.pipeline(
                [(f"INSERT INTO {TABLE} VALUES (1)", None)], raise_on_error=False
            )
            assert _is_read_only_error(results[0].error)
            with pytest.raises(dbapi.OperationalError):
                await conn.pipeline_json([(f"INSERT INTO {TABLE} VALUES (2)", None)])
            payload = b'[["INSERT INTO ' + TABLE.encode() + b' VALUES (3)",null]]'
            envelope = await conn._state.execute_independent_payload(payload)
            assert envelope["results"][0]["error"]["sqlstate"] == "25006"
        finally:
            await conn.close()

    run(go())
    assert _count(dsn) == 0


def test_async_a_failed_setting_is_sent_again(dsn: str, table: str, monkeypatch) -> None:
    async def go() -> None:
        conn = await asyncapi.connect(dsn)
        try:
            conn.autocommit = True
            conn.readonly = True
            state = conn._state
            real = _ConnState.exec_query
            calls = []

            async def failing(self, sql, *args, **kwargs):
                if isinstance(sql, str) and sql.startswith("SET default_transaction_read_only") and not calls:
                    calls.append(sql)
                    raise dbapi.OperationalError("boom")
                return await real(self, sql, *args, **kwargs)

            monkeypatch.setattr(_ConnState, "exec_query", failing)
            cur = conn.cursor()
            with pytest.raises(dbapi.OperationalError, match="boom"):
                await cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
            assert state.session_dirty is True
            with pytest.raises(dbapi.OperationalError) as caught:
                await cur.execute(f"INSERT INTO {TABLE} VALUES (1)")
            assert _is_read_only_error(caught.value)
        finally:
            await conn.close()

    run(go())
    assert _count(dsn) == 0


def test_async_the_setting_is_sent_once_per_change(dsn: str, table: str, monkeypatch) -> None:
    async def go() -> list[str]:
        conn = await asyncapi.connect(dsn)
        try:
            sent: list[str] = []
            real = _ConnState.exec_query

            async def spy(self, sql, *args, **kwargs):
                if isinstance(sql, str) and sql.startswith("SET default_transaction_read_only"):
                    sent.append(sql)
                return await real(self, sql, *args, **kwargs)

            monkeypatch.setattr(_ConnState, "exec_query", spy)
            conn.autocommit = True
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            assert sent == []
            conn.readonly = True
            for _ in range(5):
                await cur.execute("SELECT 1")
            conn.readonly = True  # no change
            await cur.execute("SELECT 1")
            conn.autocommit = False
            conn.autocommit = True
            await cur.execute("SELECT 1")
            conn.readonly = None
            await cur.execute("SELECT 1")
            await cur.execute("SELECT 1")
            return sent
        finally:
            await conn.close()

    assert run(go()) == [
        "SET default_transaction_read_only = on",
        "SET default_transaction_read_only = DEFAULT",
    ]


def test_async_switching_autocommit_off_gives_the_session_back(dsn: str, table: str) -> None:
    async def go() -> list[str]:
        conn = await asyncapi.connect(dsn)
        seen = []
        try:
            conn.autocommit = True
            conn.readonly = True
            cur = conn.cursor()
            await cur.execute("SHOW default_transaction_read_only")
            seen.append((await cur.fetchone())[0])
            conn.autocommit = False
            await cur.execute("SHOW default_transaction_read_only")
            seen.append((await cur.fetchone())[0])
            await cur.execute("SHOW transaction_read_only")
            seen.append((await cur.fetchone())[0])
            await conn.rollback()
            conn.autocommit = True
            await cur.execute("SHOW default_transaction_read_only")
            seen.append((await cur.fetchone())[0])
            return seen
        finally:
            await conn.close()

    assert run(go()) == ["on", "off", "on", "on"]


def test_async_pool_connection_in_autocommit_honours_readonly(dsn: str, table: str) -> None:
    async def go() -> None:
        pool = Pool(dsn, max_size=1, autocommit=True)
        try:
            async with pool.acquire() as conn:
                conn.readonly = True
                with pytest.raises(dbapi.OperationalError):
                    await conn.cursor().execute(f"INSERT INTO {TABLE} VALUES (1)")
        finally:
            await pool.close()

    run(go())
    assert _count(dsn) == 0


# -- SQLAlchemy -----------------------------------------------------------------------------------------------


def test_sqlalchemy_readonly_execution_option_on_an_autocommit_connection(dsn: str, table: str) -> None:
    engine = sa.create_engine(dsn.replace("postgresql://", "postgresql+pgflowrs://", 1), pool_size=1)
    try:
        with engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT", postgresql_readonly=True)
            with pytest.raises(sa.exc.OperationalError) as caught:
                conn.execute(text(f"INSERT INTO {TABLE} VALUES (1)"))
            assert caught.value.orig.sqlstate == "25006"
        # the pooled connection comes back with the characteristics reset: writes work again
        with engine.connect() as conn:
            conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            conn.execute(text(f"INSERT INTO {TABLE} VALUES (2)"))
    finally:
        engine.dispose()
    assert _count(dsn) == 1


def test_sqlalchemy_async_readonly_execution_option_on_an_autocommit_connection(dsn: str, table: str) -> None:
    async def go() -> None:
        engine = create_async_engine(
            dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1), pool_size=1
        )
        try:
            async with engine.connect() as conn:
                conn = await conn.execution_options(isolation_level="AUTOCOMMIT", postgresql_readonly=True)
                with pytest.raises(sa.exc.OperationalError) as caught:
                    await conn.execute(text(f"INSERT INTO {TABLE} VALUES (1)"))
                assert caught.value.orig.sqlstate == "25006"
            async with engine.connect() as conn:
                conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
                await conn.execute(text(f"INSERT INTO {TABLE} VALUES (2)"))
        finally:
            await engine.dispose()

    run(go())
    assert _count(dsn) == 1
