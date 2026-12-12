"""A seeded concurrency fuzzer for the request path: shared flights, one-shot reads, the column-signature memo.

Every episode is a function of its seed (a failure prints it: ``PGFLOWRS_FUZZ_SEED_BASE=<seed> PGFLOWRS_FUZZ_EPISODES=1 pytest -k fuzz``). An episode picks a
pool configuration (``autocommit``, size), an API (lease + cursor, ``pool.fetch``, ``conn.fetch``, a pipeline, ``FastAsyncSession``), and then runs
phases. A phase is a burst of concurrent operations drawn from a catalogue: reads of many shapes, statements that fail (undefined column, division by zero,
syntax, unique violation), writes that must be committed when the call returns, locking reads, the transaction clock, long results, and cancellations at random
moments. Between phases the schema of one table changes (add / drop / rename a column, change a type) while the statements that read it repeat.

The oracle is the plain path, run one statement at a time on a connection of its own (a lease and a cursor, sharing off), which the rest of the suite checks
against psycopg2 and asyncpg. After each phase the invariants are: every completed read equals the oracle, a failing statement raised the class the plain path
raises and no other call failed, no connection is left in a transaction, the server sees no more client connections than the pool's size, no task of the pool
outlives the phase, and the loop's exception handler saw nothing (an exception never retrieved).
"""

from __future__ import annotations

import asyncio
import os
import random
import uuid

import pytest
import qa_support

from pgflowrs import asyncapi

EPISODES = int(os.environ.get("PGFLOWRS_FUZZ_EPISODES", "24"))
SEED_BASE = int(os.environ.get("PGFLOWRS_FUZZ_SEED_BASE", "1000"))
PHASES = int(os.environ.get("PGFLOWRS_FUZZ_PHASES", "5"))
HANG_AFTER = float(os.environ.get("PGFLOWRS_FUZZ_HANG_AFTER", "20"))

SCHEMA = [
    "DROP TABLE IF EXISTS fz_a, fz_b, fz_u, fz_w CASCADE",
    "CREATE TABLE fz_a (id int PRIMARY KEY, grp int, name text, n numeric(10,2), ts timestamptz, doc jsonb, tags text[], flag bool, u uuid)",
    "INSERT INTO fz_a SELECT g, g %% 7, CASE WHEN g %% 11 = 0 THEN NULL ELSE 'name ' || g || repeat('é', g %% 5) END, g * 1.25, "
    "'2026-01-01'::timestamptz + g * interval '1 minute', CASE WHEN g %% 3 = 0 THEN NULL ELSE jsonb_build_object('k', g, 'l', jsonb_build_array(1, g)) END, "
    "ARRAY['a', g::text], g %% 2 = 0, ('00000000-0000-0000-0000-' || lpad(g::text, 12, '0'))::uuid FROM generate_series(1, 120) g",
    "CREATE TABLE fz_b (id int PRIMARY KEY, v text, w int)",
    "INSERT INTO fz_b SELECT g, 'v' || g, g FROM generate_series(1, 20) g",
    "CREATE TABLE fz_u (k int PRIMARY KEY)",
    "INSERT INTO fz_u VALUES (1)",
    "CREATE TABLE fz_w (id serial PRIMARY KEY, tag text NOT NULL, n int)",
]

READS = [
    ("SELECT id, grp, name, n, ts, doc, tags, flag, u FROM fz_a WHERE id = %(id)s", lambda r: {"id": r.randint(1, 130)}),
    ("SELECT name, n FROM fz_a WHERE id = %(id)s", lambda r: {"id": r.randint(1, 130)}),
    ("SELECT id, name FROM fz_a WHERE grp = %(g)s ORDER BY id LIMIT %(l)s", lambda r: {"g": r.randint(0, 7), "l": r.randint(1, 25)}),
    ("SELECT grp, count(*) AS c, sum(n) AS s FROM fz_a WHERE grp < %(g)s GROUP BY grp ORDER BY grp", lambda r: {"g": r.randint(0, 8)}),
    ("SELECT * FROM fz_b ORDER BY id", lambda r: {}),
    ("SELECT id FROM fz_a WHERE id < 0", lambda r: {}),
    ("SELECT doc, tags, u FROM fz_a WHERE id = %(id)s", lambda r: {"id": r.randint(1, 130)}),
    ("SELECT repeat('é', %(k)s) AS t", lambda r: {"k": r.choice([0, 1, 50, 5000, 70000])}),
    ("SELECT %(a)s::int + %(b)s::int AS s", lambda r: {"a": r.randint(-5, 5), "b": r.randint(-5, 5)}),
    ("SELECT a.id, b.v FROM fz_a a JOIN fz_b b ON b.id = a.id WHERE a.grp = %(g)s ORDER BY a.id", lambda r: {"g": r.randint(0, 7)}),
    ("SELECT NULL::int AS a, NULL::text AS b", lambda r: {}),
]
FAILS = [
    ("SELECT nope FROM fz_a", lambda r: {}),
    ("SELECT 1 / %(z)s AS q", lambda r: {"z": 0}),
    ("SELEC 1", lambda r: {}),
    ("INSERT INTO fz_u (k) VALUES (1)", lambda r: {}),
]
ALONE = [  # reads that must not share a flight, or whose result is the transaction's
    ("SELECT id FROM fz_a WHERE id = %(id)s FOR UPDATE", lambda r: {"id": r.randint(1, 120)}),
    ("SELECT now() IS NOT NULL AS ok", lambda r: {}),
    ("SELECT pg_sleep(0.001), %(i)s::int AS i", lambda r: {"i": r.randint(0, 9)}),
]


def rows_of(rows):
    return [[_norm(v) for v in row] for row in rows]


def _norm(v):
    if isinstance(v, (list, tuple)):
        return [_norm(x) for x in v]
    if isinstance(v, dict):
        return {k: _norm(x) for k, x in v.items()}
    return v


class Episode:
    def __init__(self, dsn: str, seed: int) -> None:
        self.dsn, self.seed = dsn, seed
        self.r = random.Random(seed)
        self.problems: list[str] = []
        self.loop_errors: list[str] = []

    def fail(self, what: str) -> None:
        self.problems.append(f"seed {self.seed}: {what}")

    # -- the oracle: the plain path, one statement at a time on its own connection ---------------------------------

    async def oracle(self, sql: str, params: dict):
        conn = self.oracle_conn
        cur = conn.cursor()
        try:
            await cur.execute(sql, params)
            rows = rows_of(await cur.fetchall()) if cur.description else []
            await conn.rollback()
            return ("ok", rows)
        except Exception as exc:  # noqa: BLE001
            await conn.rollback()
            return ("err", type(exc).__name__)

    # -- the APIs under test ----------------------------------------------------------------------------------------

    def api(self, name: str):
        pool = self.pool

        async def lease_cursor(sql, params):
            async with pool.acquire() as conn:
                try:
                    cur = conn.cursor()
                    await cur.execute(sql, params)
                    return rows_of(await cur.fetchall()) if cur.description else []
                finally:
                    await conn.rollback()

        async def pool_fetch(sql, params):
            return rows_of(await pool.fetch(sql, params))

        async def conn_fetch(sql, params):
            async with pool.acquire() as conn:
                try:
                    return rows_of(await conn.fetch(sql, params))
                finally:
                    await conn.rollback()

        async def pipeline1(sql, params):
            async with pool.acquire() as conn:
                try:
                    res = (await conn.pipeline([(sql, params)]))[0]
                    return rows_of(res.rows) if res.description else []
                finally:
                    await conn.rollback()

        async def fast_session(sql, params):
            import sqlalchemy as sa

            from pgflowrs.session import FastAsyncSession

            import re

            text = re.sub(r"%\((\w+)\)s::(\w+)", r"CAST(:\1 AS \2)", sql)
            text = re.sub(r"%\((\w+)\)s", r":\1", text)
            async with FastAsyncSession(bind=self.engine, expire_on_commit=False) as s:
                res = await s.execute(sa.text(text), params)
                return rows_of(res.all())

        return {"lease_cursor": lease_cursor, "pool_fetch": pool_fetch, "conn_fetch": conn_fetch, "pipeline1": pipeline1, "fast_session": fast_session}[name]

    # -- the episode ----------------------------------------------------------------------------------------------

    async def run(self) -> None:
        r = self.r
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _l, ctx: self.loop_errors.append(str(ctx.get("message")) + " " + repr(ctx.get("exception"))))

        def dump() -> None:
            print(f"\n--- seed {self.seed}: no progress after {HANG_AFTER}s; tasks:", flush=True)
            for t in asyncio.all_tasks():
                if t is not asyncio.current_task():
                    t.print_stack(limit=6)

        watchdog = loop.call_later(HANG_AFTER, dump)
        admin = await asyncapi.connect(self.dsn)
        admin.autocommit = True
        cur = admin.cursor()
        for stmt in SCHEMA:
            await cur.execute(stmt)
        self.oracle_conn = await asyncapi.connect(self.dsn)
        await cur.execute("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()")
        baseline = (await cur.fetchone())[0]
        autocommit = r.random() < 0.5
        size = r.choice([1, 2, 3, 4, 6])
        apis = ["lease_cursor", "pipeline1"]
        probe = asyncapi.create_pool(self.dsn, max_size=1)
        if hasattr(probe, "fetch"):
            apis += ["pool_fetch", "conn_fetch"]
        await probe.close()
        try:
            import pgflowrs.sqlalchemy_pgflowrs  # noqa: F401
            from sqlalchemy.ext.asyncio import create_async_engine

            self.engine = create_async_engine(self.dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1), pool_size=size, max_overflow=0)
            apis.append("fast_session")
        except ImportError:
            self.engine = None
        only = [a for a in os.environ.get("PGFLOWRS_FUZZ_APIS", "").split(",") if a in apis]
        apis = only or apis
        self.pool = asyncapi.create_pool(self.dsn, max_size=size, autocommit=autocommit)
        label = f"[autocommit={autocommit} size={size}]"
        try:
            for phase in range(PHASES):
                api_name = r.choice(apis)
                await self.phase(api_name, label, phase, baseline, size, cur)
                if r.random() < 0.7:
                    await self.change_schema(cur)
            await self.leases(label)
        finally:
            await self.pool.close()
            if self.engine is not None:
                await self.engine.dispose()
            await self.oracle_conn.close()
            await admin.close()
        watchdog.cancel()
        for msg in self.loop_errors:
            self.fail(f"{label} the loop's exception handler saw: {msg}")

    async def change_schema(self, cur) -> None:
        r = self.r
        cols = [row[0] for row in await self._cols(cur)]
        op = r.choice(["add", "drop", "rename", "type", "none"])
        try:
            if op == "add":
                await cur.execute(f"ALTER TABLE fz_b ADD COLUMN c{r.randint(0, 99)} {r.choice(['int', 'text', 'numeric', 'jsonb'])}")
            elif op == "drop" and len(cols) > 2:
                await cur.execute(f'ALTER TABLE fz_b DROP COLUMN "{r.choice([c for c in cols if c not in ("id",)])}"')
            elif op == "rename" and len(cols) > 1:
                await cur.execute(f'ALTER TABLE fz_b RENAME COLUMN "{r.choice([c for c in cols if c != "id"])}" TO "r{r.randint(0, 999)}"')
            elif op == "type":
                col = r.choice([c for c in cols if c != "id"] or ["v"])
                await cur.execute(f'ALTER TABLE fz_b ALTER COLUMN "{col}" TYPE text USING "{col}"::text')
        except Exception:  # noqa: BLE001  (a rename onto an existing name, a type that cannot convert...): the schema stays as it was
            pass

    async def _cols(self, cur):
        await cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 'fz_b' ORDER BY ordinal_position")
        return await cur.fetchall()

    def pick(self):
        r = self.r
        k = r.random()
        if k < 0.62:
            sql, gen = r.choice(READS)
            return "read", sql, gen(r)
        if k < 0.80:
            sql, gen = r.choice(FAILS)
            return "fail", sql, gen(r)
        if k < 0.92:
            sql, gen = r.choice(ALONE)
            return "read", sql, gen(r)
        return "write", None, {"t": f"fz-{self.seed}-{uuid.uuid4().hex[:6]}", "n": r.randint(0, 99)}

    async def phase(self, api_name: str, label: str, phase: int, baseline: int, size: int, admin_cur) -> None:
        r = self.r
        call = self.api(api_name)
        if os.environ.get("PGFLOWRS_FUZZ_TRACE"):
            print(f"seed {self.seed} {label} phase {phase} api={api_name}", flush=True)
        ops = [self.pick() for _ in range(r.choice([1, 2, 3, 8, 13, 24, 40]))]
        expected = []
        for kind, sql, params in ops:
            expected.append(await self.oracle(sql, params) if kind != "write" else None)
        tasks_before = {t for t in asyncio.all_tasks()}

        async def one(i: int):
            kind, sql, params = ops[i]
            await asyncio.sleep(r_delay[i])
            if kind == "write":
                if api_name not in ("pool_fetch", "lease_cursor"):
                    return ("skip", None)
                if api_name == "lease_cursor":
                    async with self.pool.acquire() as conn:
                        try:
                            cur = conn.cursor()
                            await cur.execute("INSERT INTO fz_w (tag, n) VALUES (%(t)s, %(n)s) RETURNING tag", params)
                            got = rows_of(await cur.fetchall())
                            await conn.commit()
                        finally:
                            await conn.rollback()
                    seen = await call("SELECT count(*) FROM fz_w WHERE tag = %(t)s", {"t": params["t"]})
                else:
                    got = await call("INSERT INTO fz_w (tag, n) VALUES (%(t)s, %(n)s) RETURNING tag", params)
                    seen = await call("SELECT count(*) FROM fz_w WHERE tag = %(t)s", {"t": params["t"]})
                return ("write", (got, seen))
            return ("ok", await call(sql, params))

        r_delay = [r.choice([0, 0, 0, 0.0005, 0.002]) for _ in ops]
        cancel_at = {i: r.choice([0.0002, 0.001, 0.004]) for i in range(len(ops)) if r.random() < 0.2}
        if api_name == "fast_session" and len(ops) > size:
            # a call cancelled while it waits for a slot of SQLAlchemy's own async pool queue can lose the wakeup and leave other waiters to time out;
            # reproduced on pgflowrs main without any of the request-path code, so it is not what this test is for
            cancel_at = {}
        tasks = [asyncio.ensure_future(one(i)) for i in range(len(ops))]

        async def canceller():
            for i, at in sorted(cancel_at.items(), key=lambda kv: kv[1]):
                await asyncio.sleep(max(0, at - 0.0001))
                tasks[i].cancel()

        c = asyncio.ensure_future(canceller())
        results = await asyncio.gather(*tasks, return_exceptions=True)
        c.cancel()
        await asyncio.gather(c, return_exceptions=True)
        tag = f"{label} phase {phase} api={api_name}"
        for i, ((kind, sql, params), res) in enumerate(zip(ops, results)):
            what = f"{tag} op {i} {kind} {str(sql)[:50]!r} {params}"
            if isinstance(res, asyncio.CancelledError):
                if i not in cancel_at:
                    self.fail(f"{what}: cancelled without being asked")
                continue
            if kind == "write":
                if isinstance(res, BaseException):
                    self.fail(f"{what}: write raised {res!r}")
                elif res[0] == "write":
                    got, seen = res[1]
                    if got != [[params["t"]]] or seen != [[1]]:
                        self.fail(f"{what}: write result {got} then count {seen}")
                continue
            exp = expected[i]
            if exp[0] == "err":
                if not isinstance(res, BaseException) or type(res).__name__ != exp[1]:
                    self.fail(f"{what}: expected {exp[1]}, got {res!r}"[:300])
            else:
                if isinstance(res, BaseException):
                    self.fail(f"{what}: raised {res!r}"[:300])
                elif res[1] != exp[1] and "pg_sleep" not in (sql or ""):
                    self.fail(f"{what}: rows differ\n  got {str(res[1])[:200]}\n  want {str(exp[1])[:200]}")
                elif "pg_sleep" in (sql or "") and [row[1:] for row in res[1]] != [row[1:] for row in exp[1]]:
                    self.fail(f"{what}: rows differ")
        # invariants
        await asyncio.sleep(0.01)
        for conn in list(self.pool._all):
            if not conn._closed and conn._state.in_transaction and (self.pool._autocommit or api_name in ("pool_fetch",)):
                self.fail(f"{tag}: a connection is left in a transaction")
        await admin_cur.execute("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()")
        clients = (await admin_cur.fetchone())[0]
        engine_conns = (self.engine.pool.checkedout() + self.engine.pool.checkedin()) if self.engine is not None else 0
        if clients - baseline - engine_conns > size + (size if self.engine is not None else 0) + 1:
            self.fail(f"{tag}: {clients - baseline - engine_conns} client connections for a pool of {size} (+{engine_conns} of the SQLAlchemy engine)")
        if self.pool._sem._value != size:
            self.fail(f"{tag}: pool slots leaked ({self.pool._sem._value} free of {size})")
        leaked = [t for t in asyncio.all_tasks() - tasks_before if not t.done() and t is not asyncio.current_task()]
        if leaked:
            await asyncio.sleep(0.05)
            leaked = [t for t in leaked if not t.done()]
        if leaked:
            self.fail(f"{tag}: {len(leaked)} task(s) outlive the phase: {[repr(t)[:80] for t in leaked[:2]]}")

    async def leases(self, label: str) -> None:
        """Transactions on leases next to sharing: read-your-writes, isolation between connections, rollback, repeatable read."""
        pool = self.pool
        tag = f"ls-{self.seed}-{uuid.uuid4().hex[:6]}"

        async def lease(i: int):
            async with pool.acquire() as conn:
                prev = conn.autocommit
                conn.autocommit = False
                try:
                    cur = conn.cursor()
                    await cur.execute("SELECT 1")
                    await cur.execute("INSERT INTO fz_w (tag, n) VALUES (%(t)s, %(n)s)", {"t": f"{tag}-{i}", "n": i})
                    await cur.execute("SELECT count(*) FROM fz_w WHERE tag = %(t)s", {"t": f"{tag}-{i}"})
                    mine = (await cur.fetchone())[0]
                    if i % 2:
                        await conn.commit()
                    return mine
                finally:
                    await conn.rollback()
                    conn.autocommit = prev

        noise = [asyncio.ensure_future(pool.fetch("SELECT 1") if hasattr(pool, "fetch") else _lease_read(pool)) for _ in range(6)]
        mine = await asyncio.gather(*[lease(i) for i in range(min(4, pool._max_size + 2))])
        await asyncio.gather(*noise, return_exceptions=True)
        if mine != [1] * len(mine):
            self.fail(f"{label} lease read-your-writes: {mine}")
        for i in range(len(mine)):
            seen = (await self.oracle("SELECT count(*) FROM fz_w WHERE tag = %(t)s", {"t": f"{tag}-{i}"}))[1]
            if seen != [[i % 2]]:
                self.fail(f"{label} lease {i} {'committed' if i % 2 else 'rolled back'}: another connection sees {seen}")


async def _lease_read(pool):
    async with pool.acquire() as conn:
        try:
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            return await cur.fetchall()
        finally:
            await conn.rollback()


@pytest.mark.parametrize("episode", range(EPISODES))
def test_request_path_fuzz(dsn, episode) -> None:
    ep = Episode(dsn, SEED_BASE + episode)
    qa_support.run(ep.run(), 240)
    assert not ep.problems, "\n".join(ep.problems[:6])
