"""Driver benchmark: pgflowrs vs asyncpg vs psycopg3 over a generic workload.

A neutral schema (accounts, projects, events, tags) with realistic row counts
and query shapes — no application-specific tables, columns or data. Each arm
runs the same statements against the same seeded database; only the driver
changes. The point is the driver's per-statement cost and type-hydration cost
over work a real service does: point reads, filtered lists, aggregates,
joins, inserts and type round-trips across the whole PostgreSQL type surface.

Arms:
  - pgflowrs-dbapi   the PEP 249 driver (raw SQL, %s placeholders)
  - pgflowrs-sa      the SQLAlchemy dialect over the same DBAPI
  - asyncpg          the async reference driver (native protocol)
  - psycopg3         the sync reference driver (libpq, pyformat)

Usage:
    python tools/bench_drivers.py [--rounds N] [--dsn URL] [--arm ARMS]

Requires: asyncpg, psycopg, sqlalchemy, pgflowrs (src on sys.path).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import decimal
import json
import random
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pgflowrs" / "src"))

import asyncpg
import pgflowrs.dbapi as pg
import psycopg
from sqlalchemy import create_engine, text

DSN = "postgresql://bench:bench@127.0.0.1:5432/pgbench"

# The neutral schema: four tables, no application semantics.
SCHEMA = """
DROP TABLE IF EXISTS bench_tags;
DROP TABLE IF EXISTS bench_events;
DROP TABLE IF EXISTS bench_projects;
DROP TABLE IF EXISTS bench_accounts;

CREATE TABLE bench_accounts (
    id          uuid PRIMARY KEY,
    name        varchar(120) NOT NULL,
    email       text NOT NULL UNIQUE,
    balance     numeric(18,4) NOT NULL DEFAULT 0,
    active      boolean NOT NULL DEFAULT true,
    score       float8 NOT NULL DEFAULT 0,
    meta        jsonb NOT NULL DEFAULT '{}',
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    birth_date  date,
    birth_time  time,
    tags        text[] NOT NULL DEFAULT '{}',
    avatar      bytea
);

CREATE TABLE bench_projects (
    id          uuid PRIMARY KEY,
    account_id  uuid NOT NULL REFERENCES bench_accounts(id) ON DELETE CASCADE,
    slug        varchar(80) NOT NULL UNIQUE,
    title       text NOT NULL,
    status      varchar(20) NOT NULL DEFAULT 'active',
    priority    int2 NOT NULL DEFAULT 0,
    weight      numeric(10,2) NOT NULL DEFAULT 0,
    duration    interval NOT NULL DEFAULT '0',
    config      json NOT NULL DEFAULT '{}',
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE bench_events (
    id          uuid PRIMARY KEY,
    project_id  uuid NOT NULL REFERENCES bench_projects(id) ON DELETE CASCADE,
    account_id  uuid NOT NULL REFERENCES bench_accounts(id) ON DELETE CASCADE,
    kind        varchar(30) NOT NULL,
    payload     jsonb NOT NULL DEFAULT '{}',
    amount      numeric(12,2) NOT NULL DEFAULT 0,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    latency     interval NOT NULL DEFAULT '0'
);

CREATE TABLE bench_tags (
    id          serial PRIMARY KEY,
    name        text NOT NULL UNIQUE,
    colour      varchar(10) NOT NULL DEFAULT '#000000'
);

CREATE INDEX bench_projects_account ON bench_projects(account_id);
CREATE INDEX bench_events_project ON bench_events(project_id);
CREATE INDEX bench_events_account ON bench_events(account_id);
CREATE INDEX bench_events_occurred ON bench_events(occurred_at);
"""

N_ACCOUNTS = 500
N_PROJECTS = 2000
N_EVENTS = 50000
N_TAGS = 50


def _seed(dsn: str, seed: int = 42) -> tuple[list[uuid.UUID], list[uuid.UUID]]:
    """Seed the neutral schema with deterministic random data; return (account_ids, project_ids)."""
    rng = random.Random(seed)
    conn = pg.connect(dsn)
    cur = conn.cursor()
    for stmt in SCHEMA.split(";"):
        if stmt.strip():
            cur.execute(stmt)
    conn.commit()

    now = datetime.datetime.now(datetime.UTC)

    # Tags.
    for i in range(N_TAGS):
        cur.execute(
            "INSERT INTO bench_tags (name, colour) VALUES (%s, %s)",
            (f"tag-{i}", f"#{rng.randrange(16**6):06x}"),
        )

    # Accounts.
    account_ids: list[uuid.UUID] = []
    batch: list[tuple] = []
    for i in range(N_ACCOUNTS):
        aid = uuid.UUID(int=rng.getrandbits(128))
        account_ids.append(aid)
        batch.append(
            (
                aid,
                f"account-{i}",
                f"account-{i}@example.test",
                decimal.Decimal(rng.randrange(10**9)).scaleb(4),
                rng.random() < 0.8,
                rng.uniform(0, 100),
                json.dumps(
                    {"level": rng.randint(0, 10), "verified": rng.random() < 0.5}
                ),
                now - datetime.timedelta(days=rng.randint(0, 700)),
                now - datetime.timedelta(days=rng.randint(0, 700)),
                datetime.date(2000, 1, 1)
                + datetime.timedelta(days=rng.randint(0, 18000)),
                datetime.time(rng.randrange(24), rng.randrange(60), rng.randrange(60)),
                [f"tag-{rng.randrange(N_TAGS)}" for _ in range(rng.randint(0, 4))],
                bytes(rng.randrange(256) for _ in range(rng.randint(0, 64))),
            )
        )
        if len(batch) >= 200:
            cur.executemany(
                "INSERT INTO bench_accounts (id, name, email, balance, active, score, "
                "meta, created_at, updated_at, birth_date, birth_time, tags, avatar) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                batch,
            )
            batch = []
    if batch:
        cur.executemany(
            "INSERT INTO bench_accounts (id, name, email, balance, active, score, "
            "meta, created_at, updated_at, birth_date, birth_time, tags, avatar) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            batch,
        )

    # Projects.
    project_ids: list[uuid.UUID] = []
    batch = []
    for i in range(N_PROJECTS):
        pid = uuid.UUID(int=rng.getrandbits(128))
        project_ids.append(pid)
        batch.append(
            (
                pid,
                rng.choice(account_ids),
                f"project-{i}",
                f"Project {i}",
                rng.choice(["active", "paused", "archived"]),
                rng.randint(-32768, 32767),
                decimal.Decimal(rng.randrange(10**6)).scaleb(2),
                datetime.timedelta(days=rng.randint(0, 400), hours=rng.randrange(24)),
                json.dumps({"visibility": rng.choice(["public", "private"])}),
                now - datetime.timedelta(days=rng.randint(0, 700)),
            )
        )
        if len(batch) >= 200:
            cur.executemany(
                "INSERT INTO bench_projects (id, account_id, slug, title, status, "
                "priority, weight, duration, config, created_at) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                batch,
            )
            batch = []
    if batch:
        cur.executemany(
            "INSERT INTO bench_projects (id, account_id, slug, title, status, "
            "priority, weight, duration, config, created_at) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            batch,
        )

    # Events.
    batch = []
    for i in range(N_EVENTS):
        batch.append(
            (
                uuid.UUID(int=rng.getrandbits(128)),
                rng.choice(project_ids),
                rng.choice(account_ids),
                rng.choice(["click", "view", "purchase", "refund", "signup"]),
                json.dumps({"i": i, "ok": rng.random() < 0.9}),
                decimal.Decimal(rng.randrange(10**8)).scaleb(2),
                now
                - datetime.timedelta(days=rng.randint(0, 90), hours=rng.randrange(24)),
                datetime.timedelta(milliseconds=rng.randrange(1, 5000)),
            )
        )
        if len(batch) >= 500:
            cur.executemany(
                "INSERT INTO bench_events (id, project_id, account_id, kind, payload, "
                "amount, occurred_at, latency) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                batch,
            )
            batch = []
    if batch:
        cur.executemany(
            "INSERT INTO bench_events (id, project_id, account_id, kind, payload, "
            "amount, occurred_at, latency) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
            batch,
        )

    conn.commit()
    for t in ("bench_accounts", "bench_projects", "bench_events", "bench_tags"):
        cur.execute(f"ANALYZE {t}")
    conn.commit()
    conn.close()
    return account_ids, project_ids


# ---------------------------------------------------------------------------
# The workload: each query is a dict {name, sql, params} run N times per round.
# Placeholder style is adapted per arm (%s for pgflowrs/psycopg3, $n for asyncpg).
# ---------------------------------------------------------------------------


def _workload(
    account_ids: list[uuid.UUID], project_ids: list[uuid.UUID], rng: random.Random
) -> list[dict]:
    """Each query carries its SQL with :name binds and a params dict. The
    DBAPI/psycopg3 arms convert :name to %s; asyncpg converts to $n."""
    aid = rng.choice(account_ids)
    pid = rng.choice(project_ids)
    return [
        {
            "name": "point_read",
            "sql": "SELECT * FROM bench_accounts WHERE id = :aid",
            "params": {"aid": aid},
        },
        {
            "name": "filtered_list",
            "sql": "SELECT id, name, balance, active FROM bench_accounts WHERE active = :active ORDER BY name LIMIT 50",
            "params": {"active": True},
        },
        {
            "name": "aggregate",
            "sql": "SELECT kind, count(*), sum(amount), avg(amount) FROM bench_events GROUP BY kind ORDER BY kind",
            "params": {},
        },
        {
            "name": "join",
            "sql": "SELECT a.name, p.title, count(e.id) FROM bench_accounts a JOIN bench_projects p ON p.account_id = a.id JOIN bench_events e ON e.project_id = p.id GROUP BY a.name, p.title ORDER BY count(e.id) DESC LIMIT 20",
            "params": {},
        },
        {
            "name": "type_roundtrip",
            "sql": "SELECT balance, score, meta, created_at, updated_at, birth_date, birth_time, tags, avatar FROM bench_accounts WHERE id = :aid",
            "params": {"aid": aid},
        },
        {
            "name": "insert",
            "sql": "INSERT INTO bench_events (id, project_id, account_id, kind, payload, amount, occurred_at, latency) VALUES (:eid, :pid, :aid, :kind, :payload, :amount, :occurred_at, :latency) RETURNING id",
            "params": {
                "eid": uuid.UUID(int=rng.getrandbits(128)),
                "pid": pid,
                "aid": aid,
                "kind": "click",
                "payload": json.dumps({"bench": True}),
                "amount": decimal.Decimal("1.23"),
                "occurred_at": datetime.datetime.now(datetime.UTC),
                "latency": datetime.timedelta(milliseconds=42),
            },
        },
        {
            "name": "update",
            "sql": "UPDATE bench_accounts SET balance = balance + :delta, updated_at = :now WHERE id = :aid RETURNING balance",
            "params": {
                "delta": decimal.Decimal("10.00"),
                "now": datetime.datetime.now(datetime.UTC),
                "aid": aid,
            },
        },
        {
            "name": "array_filter",
            "sql": "SELECT id, name, tags FROM bench_accounts WHERE :tag = ANY(tags) LIMIT 20",
            "params": {"tag": "tag-1"},
        },
        {
            "name": "jsonb_query",
            "sql": "SELECT id, meta FROM bench_accounts WHERE meta @> :meta LIMIT 20",
            "params": {"meta": json.dumps({"verified": True})},
        },
        {
            "name": "temporal_range",
            "sql": "SELECT count(*) FROM bench_events WHERE occurred_at >= :start AND occurred_at < :end",
            "params": {
                "start": datetime.datetime.now(datetime.UTC)
                - datetime.timedelta(days=7),
                "end": datetime.datetime.now(datetime.UTC),
            },
        },
    ]


def _to_pyformat(sql: str, params: dict) -> tuple[str, list]:
    """Rewrite :name binds to %s and return (sql, positional params)."""
    import re

    order: list[str] = []

    def repl(m):
        order.append(m.group(1))
        return "%s"

    out = re.sub(r":(\w+)", repl, sql)
    return out, [params[n] for n in order]


def _to_dollar_named(sql: str, params: dict) -> tuple[str, list]:
    """Rewrite :name binds to $n and return (sql, positional params in order)."""
    import re

    order: list[str] = []

    def repl(m):
        order.append(m.group(1))
        return f"${len(order)}"

    out = re.sub(r":(\w+)", repl, sql)
    return out, [params[n] for n in order]


def _bench_pgflowrs_dbapi(
    dsn: str, workload: list[dict], rounds: int, iters: int
) -> dict:
    conn = pg.connect(dsn)
    results = {}
    for q in workload:
        sql, params = _to_pyformat(q["sql"], q["params"])
        times = []
        for _ in range(rounds):
            t0 = time.perf_counter()
            for it in range(iters):
                p = list(params)
                if q["name"] == "insert":
                    p[0] = uuid.uuid4()
                cur = conn.cursor()
                cur.execute(sql, p)
                if q["name"] == "insert":
                    conn.commit()
                cur.fetchall()
            times.append(time.perf_counter() - t0)
        results[q["name"]] = min(times)
    conn.close()
    return results


def _bench_pgflowrs_sa(dsn: str, workload: list[dict], rounds: int, iters: int) -> dict:
    url = dsn.replace("postgresql://", "postgresql+pgflowrs://")
    eng = create_engine(url)
    results = {}
    for q in workload:
        times = []
        for _ in range(rounds):
            t0 = time.perf_counter()
            for it in range(iters):
                p = dict(q["params"])
                if q["name"] == "insert":
                    p["eid"] = uuid.uuid4()
                with eng.begin() as conn:
                    conn.execute(text(q["sql"]), p)
            times.append(time.perf_counter() - t0)
        results[q["name"]] = min(times)
    eng.dispose()
    return results


def _bench_asyncpg(dsn: str, workload: list[dict], rounds: int, iters: int) -> dict:
    async def run():
        conn = await asyncpg.connect(dsn)
        results = {}
        for q in workload:
            sql, params = _to_dollar_named(q["sql"], q["params"])
            times = []
            for _ in range(rounds):
                t0 = time.perf_counter()
                for it in range(iters):
                    p = list(params)
                    if q["name"] == "insert":
                        p[0] = uuid.uuid4()
                    await conn.execute(sql, *p)
                times.append(time.perf_counter() - t0)
            results[q["name"]] = min(times)
        await conn.close()
        return results

    return asyncio.run(run())


def _bench_psycopg3(dsn: str, workload: list[dict], rounds: int, iters: int) -> dict:
    conn = psycopg.connect(dsn)
    results = {}
    for q in workload:
        sql, params = _to_pyformat(q["sql"], q["params"])
        times = []
        for _ in range(rounds):
            t0 = time.perf_counter()
            for it in range(iters):
                p = list(params)
                if q["name"] == "insert":
                    p[0] = uuid.uuid4()
                cur = conn.cursor()
                cur.execute(sql, p)
                if q["name"] == "insert":
                    conn.commit()
                cur.fetchall()
            times.append(time.perf_counter() - t0)
        results[q["name"]] = min(times)
    conn.close()
    return results


ARMS = {
    "pgflowrs-dbapi": _bench_pgflowrs_dbapi,
    "pgflowrs-sa": _bench_pgflowrs_sa,
    "asyncpg": _bench_asyncpg,
    "psycopg3": _bench_psycopg3,
}


def _load_ids(dsn: str) -> tuple[list[uuid.UUID], list[uuid.UUID]]:
    """Load existing account/project ids from a seeded database."""
    conn = pg.connect(dsn)
    cur = conn.cursor()
    cur.execute("SELECT id FROM bench_accounts ORDER BY id")
    account_ids = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT id FROM bench_projects ORDER BY id")
    project_ids = [r[0] for r in cur.fetchall()]
    conn.close()
    return account_ids, project_ids


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--dsn", default=DSN)
    ap.add_argument("--arm", default="all", help="comma-separated arm names or 'all'")
    ap.add_argument(
        "--seed-db", action="store_true", help="(re)seed the benchmark database"
    )
    args = ap.parse_args()

    account_ids, project_ids = _seed(args.dsn) if args.seed_db else _load_ids(args.dsn)
    rng = random.Random(7)
    workload = _workload(account_ids, project_ids, rng)
    arms = list(ARMS) if args.arm == "all" else args.arm.split(",")

    results = {}
    for name in arms:
        print(f"running {name}...", file=sys.stderr)
        results[name] = ARMS[name](args.dsn, workload, args.rounds, args.iters)

    # Report: per-iteration cost (the min-round time divided by iters), which is
    # the driver's per-statement cost, free of the round's fixed overhead.
    query_names = [q["name"] for q in workload]
    header = f"{'query':<18}" + "".join(f"{a:>16}" for a in arms)
    print(header)
    print("-" * len(header))
    for qname in query_names:
        row = f"{qname:<18}"
        for arm in arms:
            t = results[arm].get(qname)
            per_iter = (t / args.iters * 1000) if t is not None else None
            row += f"{per_iter:>14.3f}ms" if per_iter is not None else f"{'--':>16}"
        print(row)

    # Total per arm (sum of per-iteration costs).
    print("-" * len(header))
    totals = {
        arm: sum((results[arm].get(q, 0) or 0) / args.iters for q in query_names)
        for arm in arms
    }
    row = f"{'TOTAL/iter':<18}"
    for arm in arms:
        row += f"{totals[arm] * 1000:>14.3f}ms"
    print(row)

    # Speedup vs the slowest arm.
    base = max(totals.values())
    row = f"{'speedup':<18}"
    for arm in arms:
        row += f"{base / totals[arm]:>15.2f}x"
    print(row)
    return 0


if __name__ == "__main__":
    sys.exit(main())
