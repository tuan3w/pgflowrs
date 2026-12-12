"""Regression tests for the counterexamples TLC found in verification/tla/Conn.tla.

Every test drives the REAL driver (`pgflowrs.asyncapi`) against a live server and
forces the interleaving the model's trace describes, either with real timing
(a `pg_sleep` statement) or by hooking the protocol callbacks so that a second
actor runs between two steps of the first. Each one failed on the v0.4.0 driver.

    PGFLOWRS_LIB=engine/target/release/libsqlahydrate.so \
    PYTHONPATH=pgflowrs/src PGFLOWRS_TEST_DSN=postgresql://pgflowrs:pgflowrs@localhost:5433/qa_verify \
    python -m pytest verification/tests -q
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import textwrap
import threading

import pytest

import pgflowrs.asyncapi as pg

DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://pgflowrs:pgflowrs@localhost:5433/qa_verify")

BIG = "select g, g::text from generate_series(1, 2000) g"  # 4000 cells: deferred when others wait
HUGE = "select repeat('x', 400000)"  # one 400 KB cell: handed to the parser as a view


class LibProxy:
    """The ctypes library, recording when the handle is freed."""

    def __init__(self, lib):
        self._lib = lib
        self.freed = threading.Event()
        self.free_calls = 0

    def __getattr__(self, name):
        return getattr(self._lib, name)

    def ffi_conn_free(self, handle):
        self.free_calls += 1
        self.freed.set()
        return self._lib.ffi_conn_free(handle)


async def _hang_or_result(task, timeout=4.0):
    done, _ = await asyncio.wait([task], timeout=timeout)
    if not done:
        task.cancel()
        await asyncio.wait([task], timeout=1)
        return "HANG"
    return task.exception() or task.result()


def test_close_fails_the_statement_in_flight():
    """TLC: Liveness violated (shipped). close() outside a transaction frees the
    handle while another task awaits its reply: nothing ever resolves that
    future, so the awaiting task hangs for good."""

    async def main():
        conn = await pg.connect(DSN, lazy_begin=True)
        cur = conn.cursor()
        waiter = asyncio.ensure_future(cur.execute("select pg_sleep(1.0)"))
        await asyncio.sleep(0.2)
        await conn.close()
        return await _hang_or_result(waiter)

    outcome = asyncio.run(main())
    assert outcome != "HANG", "the statement in flight was orphaned by close()"
    assert isinstance(outcome, pg.InterfaceError), outcome


def test_close_in_transaction_does_not_orphan_the_statement_in_flight():
    """TLC: InvNoOrphan violated (shipped). close() rolls back through exec_query,
    whose _drain REPLACES self.fut: the statement in flight then resolves the
    drain future and its own awaiter never wakes."""

    async def main():
        conn = await pg.connect(DSN)
        cur = conn.cursor()
        waiter = asyncio.ensure_future(cur.execute("select pg_sleep(0.6)"))
        await asyncio.sleep(0.2)
        await asyncio.wait_for(conn.close(), 5)
        return await _hang_or_result(waiter)

    outcome = asyncio.run(main())
    assert outcome != "HANG", "the statement in flight was orphaned by close()'s ROLLBACK drain"
    assert not isinstance(outcome, BaseException), outcome


def test_close_does_not_free_the_handle_under_a_render_thread(monkeypatch):
    """TLC: InvHandleLifetime violated (shipped, FreeWhileRender). A deferred
    result is rendered by `ffi_conn_finish` on an executor thread; close() outside
    a transaction freed the handle while that thread was still inside it."""
    real_finish = pg._finish
    started, gate = threading.Event(), threading.Event()

    def gated_finish(lib, handle):
        started.set()
        gate.wait(10)
        if lib.freed.is_set():  # the real call would be a use after free
            return b'{"error":{"message":"handle freed under the render thread"}}'
        return real_finish(lib._lib, handle)

    monkeypatch.setattr(pg, "_finish", gated_finish)
    monkeypatch.setattr(pg, "_IN_FLIGHT", [1])  # "another statement waits": defer big results

    async def main():
        conn = await pg.connect(DSN, lazy_begin=True)
        state = conn._state
        proxy = state.lib = LibProxy(state.lib)
        cur = conn.cursor()
        waiter = asyncio.ensure_future(cur.execute(BIG))
        for _ in range(100):
            if started.is_set():
                break
            await asyncio.sleep(0.05)
        assert started.is_set(), "the result was not deferred to a render thread"
        await conn.close()
        freed_under_thread = proxy.freed.is_set()
        gate.set()
        outcome = await _hang_or_result(waiter)
        await asyncio.sleep(0.1)
        return freed_under_thread, proxy.free_calls, outcome

    freed_under_thread, free_calls, outcome = asyncio.run(main())
    assert not freed_under_thread, "ffi_conn_free ran while ffi_conn_finish was running"
    assert free_calls == 1
    assert outcome != "HANG"


# -- interleavings that need a second actor to run BETWEEN two steps of the first ------------

_HOOK = textwrap.dedent(
    """
    import asyncio, os, sys, threading
    import pgflowrs.asyncapi as pg
    DSN = os.environ["PGFLOWRS_TEST_DSN"]
    armed = {"state": None}
    real_dr = pg._ConnState.data_received

    class LibProxy:
        def __init__(self, lib):
            self._lib = lib
            self.freed = False
        def __getattr__(self, name):
            return getattr(self._lib, name)
        def ffi_conn_free(self, handle):
            self.freed = True
            return self._lib.ffi_conn_free(handle)

    def hooked(self, data):
        real_dr(self, data)
        # the statement just completed: its future is resolved and its awaiter's wake-up
        # is queued. A second task whose step was already in the loop's queue closes the
        # connection now, BEFORE that wake-up runs (close() without a transaction never suspends).
        if armed["state"] is self and not self.inflight:
            armed["state"] = None
            coro = self.close()
            try:
                coro.send(None)
            except StopIteration:
                pass

    pg._ConnState.data_received = hooked
    """
)


def _run_scenario(body: str) -> subprocess.CompletedProcess[str]:
    script = _HOOK + textwrap.dedent(body)
    env = dict(os.environ, PGFLOWRS_TEST_DSN=DSN)
    return subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=60)


def test_close_between_deferred_delivery_and_render():
    """TLC: InvHandleLifetime violated (fixed model without RenderChecksHandle). The
    result is delivered as {"deferred":true}; before its awaiter wakes, close() sets
    self.handle = None; `_render` then calls ffi_conn_finish(NULL): a crash."""
    result = _run_scenario(
        """
        async def main():
            pg._IN_FLIGHT[0] = 1
            conn = await pg.connect(DSN, lazy_begin=True)
            cur = conn.cursor()
            armed["state"] = conn._state
            try:
                await asyncio.wait_for(cur.execute("select g, g::text from generate_series(1, 2000) g"), 10)
            except pg.InterfaceError as exc:
                print("OK", type(exc).__name__)
            else:
                print("OK completed")
        asyncio.run(main())
        """
    )
    assert result.returncode == 0, f"crashed (rc={result.returncode}): {result.stderr[-300:]}"
    assert result.stdout.startswith("OK")


def test_close_between_view_delivery_and_parse():
    """TLC: InvViews violated (shipped). A result of 256 KB or more reaches its awaiter
    as a view of FfiConn.hold; close() freed the handle (and so the view's memory)
    before the awaiter's step parsed it."""
    result = _run_scenario(
        """
        async def main():
            conn = await pg.connect(DSN, lazy_begin=True)
            state = conn._state
            proxy = state.lib = LibProxy(state.lib)
            seen = {}
            real_parse = pg._ConnState._parse
            def parse(self, raw):
                seen["freed_at_parse"] = proxy.freed
                seen["view"] = isinstance(raw, memoryview)
                return real_parse(self, raw)
            pg._ConnState._parse = parse
            cur = conn.cursor()
            armed["state"] = state
            try:
                await asyncio.wait_for(cur.execute("select repeat('x', 400000)"), 10)
            except pg.InterfaceError:
                pass
            print("freed_at_parse", seen.get("freed_at_parse"), "view", seen.get("view"))
        asyncio.run(main())
        """
    )
    assert result.returncode == 0, f"crashed (rc={result.returncode}): {result.stderr[-300:]}"
    assert "freed_at_parse False" in result.stdout or "freed_at_parse None" in result.stdout, result.stdout


def test_new_statement_does_not_overwrite_a_result_view_still_to_be_parsed():
    """TLC: InvViews violated (fixed model without the wait on pinned views). A 256 KB+
    result reaches its awaiter as a view of FfiConn.hold. Before that awaiter runs, the
    connection breaks and another task starts a statement: on a failed engine the error
    envelope is ready at once and `ffi_conn_result` replaces `hold`, freeing the bytes the
    first awaiter is about to parse. The new statement must wait for the parse."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            _HOOK_BREAK_THEN_STATEMENT
            + textwrap.dedent(
                """
                async def main():
                    conn = await pg.connect(DSN, lazy_begin=True)
                    state = conn._state
                    proxy = state.lib = ResultCounter(state.lib)
                    seen = {}
                    real_parse = pg._ConnState._parse
                    def parse(self, raw):
                        seen["replaced"] = proxy.calls - seen["at_delivery"]
                        return real_parse(self, raw)
                    pg._ConnState._parse = parse
                    armed["on_delivery"] = lambda: seen.__setitem__("at_delivery", proxy.calls)
                    cur = conn.cursor()
                    armed["state"] = state
                    await asyncio.wait_for(cur.execute("select repeat('x', 400000)"), 10)
                    print("OK second", armed["second"], "hold replaced before parse:", seen["replaced"])
                asyncio.run(main())
                """
            ),
        ],
        env=dict(os.environ, PGFLOWRS_TEST_DSN=DSN),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, f"crashed (rc={result.returncode}): {result.stderr[-300:]}"
    assert "hold replaced before parse: 0" in result.stdout, result.stdout


_HOOK_BREAK_THEN_STATEMENT = textwrap.dedent(
    """
    import asyncio, os, sys
    import pgflowrs.asyncapi as pg
    DSN = os.environ["PGFLOWRS_TEST_DSN"]
    armed = {"state": None, "second": None}
    real_dr = pg._ConnState.data_received

    class ResultCounter:
        def __init__(self, lib):
            self._lib = lib
            self.calls = 0
        def __getattr__(self, name):
            return getattr(self._lib, name)
        def ffi_conn_result(self, handle, length):
            self.calls += 1
            return self._lib.ffi_conn_result(handle, length)

    def hooked(self, data):
        real_dr(self, data)
        # the statement just completed and its awaiter's wake-up is queued; before it runs the
        # connection breaks and a second task starts a statement
        if armed["state"] is self and not self.inflight:
            armed["state"] = None
            armed["on_delivery"]()
            self.failed = True
            self._after(self.lib.ffi_conn_eof(self.handle))
            coro = self.exec_query("select 1", None)
            try:
                coro.send(None)
                armed["second"] = "waits"
                coro.close()
            except StopIteration:
                armed["second"] = "ran at once"
            except pg.Error as exc:
                armed["second"] = "failed: " + type(exc).__name__

    pg._ConnState.data_received = hooked
    """
)
