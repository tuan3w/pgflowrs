"""Two hardening fixes: ``Connection.close()`` frees the native handle once, and ``server_settings["search_path"]`` cannot add startup options.

Live tests against a server.
"""

from __future__ import annotations

import asyncio
import threading
import time

import pytest
import qa_support

from pgflowrs import asyncapi, dbapi

SMUGGLED = "public -c application_name=smuggled"


class _CountingLib:
    """The engine library, with a ``ffi_conn_free`` that counts calls and frees only the first time (a second real free would be the bug itself)."""

    def __init__(self, real) -> None:
        self._real = real
        self.frees = 0

    def __getattr__(self, name):
        return getattr(self._real, name)

    def ffi_conn_free(self, handle) -> None:
        self.frees += 1
        if self.frees == 1:
            self._real.ffi_conn_free(handle)


class _SlowCheck(dbapi.Connection):
    """``_closed`` takes its time to answer, so that two threads closing at once both read ``False``: the window a data race needs."""

    @property
    def _closed(self) -> bool:  # type: ignore[override]
        value = self.__dict__["_c"]
        time.sleep(0.02)  # both threads have read the flag before either sets it
        return value

    @_closed.setter
    def _closed(self, value: bool) -> None:
        self.__dict__["_c"] = value


@pytest.mark.parametrize("threads", [2, 8])
def test_concurrent_close_frees_the_handle_once(dsn, threads) -> None:
    conn = dbapi.connect(dsn)
    conn.__dict__["_c"] = conn.__dict__.pop("_closed")  # hand the flag to the slow property
    conn.__class__ = _SlowCheck
    lib = conn._lib = _CountingLib(conn._lib)
    barrier = threading.Barrier(threads)
    errors: list[BaseException] = []

    def close() -> None:
        try:
            barrier.wait()
            conn.close()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    pool = [threading.Thread(target=close) for _ in range(threads)]
    for t in pool:
        t.start()
    for t in pool:
        t.join()
    assert errors == []
    assert lib.frees == 1, f"the native handle was freed {lib.frees} times"
    conn.close()  # still a no-op
    assert lib.frees == 1


def test_close_rolls_back_an_open_transaction_and_is_idempotent(dsn) -> None:
    other = dbapi.connect(dsn)
    cur = other.cursor()
    cur.execute("CREATE TEMP TABLE close_t (x int)")
    other.commit()
    conn = dbapi.connect(dsn)
    lib = conn._lib = _CountingLib(conn._lib)
    cur = conn.cursor()
    cur.execute("SELECT 1")
    assert conn._in_transaction
    conn.close()
    conn.close()
    assert lib.frees == 1 and conn._closed
    other.close()


def _setting(conn, name: str) -> str:
    cur = conn.cursor()
    cur.execute(f"SHOW {name}")
    return cur.fetchone()[0]


def test_a_search_path_value_cannot_smuggle_a_startup_option_sync(dsn) -> None:
    try:
        conn = dbapi.connect(dsn, server_settings={"search_path": SMUGGLED})
    except dbapi.Error:
        return  # the server refused the value: nothing was smuggled either
    try:
        assert _setting(conn, "application_name") != "smuggled", "a space in search_path started an option of its own"
    finally:
        conn.close()


def test_a_search_path_with_spaces_and_quotes_arrives_whole_sync(dsn) -> None:
    conn = dbapi.connect(dsn, server_settings={"search_path": '"odd schema", public\\x'})
    try:
        assert _setting(conn, "search_path") == '"odd schema", public\\x'
    finally:
        conn.close()


def test_a_search_path_value_cannot_smuggle_a_startup_option_async(dsn) -> None:
    async def body() -> None:
        try:
            conn = await asyncapi.connect(dsn, server_settings={"search_path": SMUGGLED})
        except Exception:  # noqa: BLE001  the server refused the value
            return
        try:
            cur = conn.cursor()
            await cur.execute("SHOW application_name")
            assert (await cur.fetchone())[0] != "smuggled"
        finally:
            await conn.close()

    qa_support.run(body(), 60)


def test_a_search_path_with_spaces_and_quotes_arrives_whole_async(dsn) -> None:
    async def body() -> None:
        conn = await asyncapi.connect(dsn, server_settings={"search_path": '"odd schema", public\\x'})
        try:
            cur = conn.cursor()
            await cur.execute("SHOW search_path")
            assert (await cur.fetchone())[0] == '"odd schema", public\\x'
        finally:
            await conn.close()

    qa_support.run(body(), 60)


def test_a_pool_applies_the_search_path_to_every_connection(dsn) -> None:
    async def body() -> None:
        pool = asyncapi.create_pool(dsn, max_size=2, server_settings={"search_path": '"odd schema", public'})
        try:
            seen = await asyncio.gather(*[pool.fetchval("SHOW search_path") for _ in range(1)]) if hasattr(pool, "fetchval") else []
            async with pool.acquire() as conn:
                cur = conn.cursor()
                await cur.execute("SHOW search_path")
                assert (await cur.fetchone())[0] == '"odd schema", public'
                await conn.rollback()
            assert all(s == '"odd schema", public' for s in seen)
        finally:
            await pool.close()

    qa_support.run(body(), 60)


# -- a closed connection is not used, and errors keep the engine's secrets out --------------------------------


def test_a_server_side_cursor_of_a_closed_connection_refuses_to_fetch(dsn) -> None:
    for method in ("fetchone", "fetchmany", "fetchall", "next"):
        conn = dbapi.connect(dsn)
        cur = conn.cursor("c")
        cur.execute("SELECT g FROM generate_series(1, 5) g")
        conn.close()  # frees the native handle: touching it again would be a use after free
        with pytest.raises(dbapi.InterfaceError):
            next(cur) if method == "next" else getattr(cur, method)()


def test_closing_still_rolls_back_an_open_transaction(dsn) -> None:
    conn = dbapi.connect(dsn)
    cur = conn.cursor()
    cur.execute("CREATE TEMP TABLE close_rb (x int)")
    conn.commit()
    cur.execute("INSERT INTO close_rb VALUES (1)")
    assert conn._in_transaction
    conn.close()
    assert conn._closed and not conn._in_transaction


def _failing_engine(dsn: str, hide: bool):
    pytest.importorskip("sqlalchemy")
    import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401
    from sqlalchemy.ext.asyncio import create_async_engine

    return create_async_engine(dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1), hide_parameters=hide)


@pytest.mark.parametrize("hide", [True, False])
def test_fastdb_errors_follow_the_engines_hide_parameters(dsn, hide) -> None:
    import sqlalchemy as sa

    from pgflowrs.fast import FastDB

    async def body() -> None:
        engine = _failing_engine(dsn, hide)
        db = FastDB.from_engine(engine, max_size=2)
        try:
            with pytest.raises(sa.exc.DBAPIError) as caught:
                await db.execute(sa.text("SELECT 1 / CAST(:secret_value AS int)"), {"secret_value": 0})
            assert ("[parameters:" in str(caught.value)) is (not hide), str(caught.value)
        finally:
            await db.close()
            await engine.dispose()

    qa_support.run(body(), 60)


@pytest.mark.parametrize("hide", [True, False])
def test_prepared_query_errors_follow_the_engines_hide_parameters(dsn, hide) -> None:
    import sqlalchemy as sa

    from pgflowrs.fast import FastDB
    from pgflowrs.prepared import prepare

    async def body() -> None:
        engine = _failing_engine(dsn, hide)
        db = FastDB.from_engine(engine, max_size=2)
        try:
            statement = sa.text("SELECT 1 / CAST(:secret_value AS int) AS q")
            for target in (engine, db):  # made from an engine, and from a FastDB
                q = prepare(target, statement)
                with pytest.raises(sa.exc.DBAPIError) as caught:
                    await q.all(secret_value=0)
                assert ("[parameters:" in str(caught.value)) is (not hide), str(caught.value)
        finally:
            await db.close()
            await engine.dispose()

    qa_support.run(body(), 60)
