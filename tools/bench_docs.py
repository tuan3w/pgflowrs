#!/usr/bin/env python3
"""Reproducible benchmark of pgflowrs against its competitors; writes docs/benchmarks.md.

    python tools/bench_docs.py --dsn postgresql://user:pass@host:5432/db --out docs/benchmarks.md \
        [--json results.json] [--rounds N] [--only raw|orm] [--quick]

Two levels, the same data and statements for every arm:

  raw  asyncio arms (pgflowrs.asyncapi, asyncpg, psycopg 3 async) and synchronous arms
       (pgflowrs.dbapi, psycopg 3, psycopg2) on six workloads: point read, 100-row list,
       13 concurrent reads, 13 statements as one pipeline, a write transaction, 13 reads
       returned as JSON bytes.
  orm  SQLAlchemy 2.x async over asyncpg and over the pgflowrs dialect, pgflowrs
       FastAsyncSession, pgflowrs.orm.Orm, and SQLAlchemy sync over psycopg2 and over the
       pgflowrs dialect, on four workloads: load by primary key, filtered list of 100,
       13 independent selects each on its own session, insert + commit.

Method: the script owns a schema (``bench_docs``) that it creates, seeds deterministically
(generate_series, no random numbers) and drops at the end. Every arm answers every workload
once and the answers are compared before anything is timed (an arm that differs is excluded
and the page says why). Then each (workload, arm) is warmed up and calibrated to a
segment of about --segment-seconds, and ``--rounds`` rounds run with the arms interleaved
(the order rotates each round, so drift and position hit every arm alike). Per segment: the
median and p95 of the per-operation wall latency, and the client process CPU time
(``time.process_time()``, all threads) per operation. Per (workload, arm) the page reports
the median over rounds, and the relative standard deviation of the round medians (spread).

An arm whose library is not installed is skipped and the page says so. The libraries are
imported lazily; the only hard requirement is pgflowrs itself.

``--render results.json`` writes the page from a saved run without a database;
``--compare other.json`` adds the run-to-run difference against a second run of the same
script.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import datetime as dt
import decimal
import gc
import hashlib
import importlib
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import time
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

REPO = Path(__file__).resolve().parent.parent
SCHEMA = "bench_docs"
N_ACCOUNTS = 20_000
REGIONS = 50
CONC = 13  # fan-out width of the concurrent / pipeline / fan-out workloads
LIST_LIMIT = 100
JSON_ROWS = 10  # rows per statement of the JSON workload
NOISE_FLAG = 0.10  # run-to-run difference above which a row is flagged
FORMAT = 1


# --------------------------------------------------------------------------- imports


def need(*modules: str) -> str | None:
    """None when every module imports, else the reason one does not."""
    for name in modules:
        try:
            importlib.import_module(name)
        except Exception as exc:  # noqa: BLE001 - any import failure is a reason to skip
            return f"`{name}` is not importable ({type(exc).__name__}: {exc})"
    return None


def ensure_pgflowrs() -> None:
    try:
        importlib.import_module("pgflowrs")
    except ImportError:
        sys.path.insert(0, str(REPO / "pgflowrs" / "src"))


def version_of(module: str, attr: str = "__version__") -> str | None:
    try:
        return str(getattr(importlib.import_module(module), attr))
    except Exception:  # noqa: BLE001 - a library that fails to import is reported as absent
        return None


# --------------------------------------------------------------------------- data

ACCOUNT_COLUMNS = (
    "id",
    "region",
    "name",
    "email",
    "balance",
    "active",
    "created_at",
    "profile",
    "bio",
)
SELECT_LIST = ", ".join(ACCOUNT_COLUMNS)

SETUP_SQL = [
    f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE",
    f"CREATE SCHEMA {SCHEMA}",
    f"""CREATE TABLE {SCHEMA}.account (
        id bigint PRIMARY KEY,
        region integer NOT NULL,
        name text NOT NULL,
        email text NOT NULL,
        balance numeric(12, 2) NOT NULL,
        active boolean NOT NULL,
        created_at timestamptz NOT NULL,
        profile jsonb NOT NULL,
        bio text
    )""",
    f"""INSERT INTO {SCHEMA}.account
       SELECT g,
              g % {REGIONS},
              'account ' || g,
              'user' || g || '@example.com',
              (g * 37 % 100000)::numeric / 100,
              g % 3 <> 0,
              timestamptz '2025-01-01 00:00:00+00' + g * interval '1 minute',
              jsonb_build_object('n', g, 'tags', jsonb_build_array('a', 'b', g % 7),
                                 'plan', CASE g % 3 WHEN 0 THEN 'free' WHEN 1 THEN 'team' ELSE 'pro' END),
              CASE WHEN g % 4 = 0 THEN NULL ELSE repeat('lorem ipsum ', 3 + g % 8) END
         FROM generate_series(1, {N_ACCOUNTS}) AS g""",
    f"CREATE INDEX account_region_id ON {SCHEMA}.account (region, id)",
    f"""CREATE TABLE {SCHEMA}.note (
        id bigserial PRIMARY KEY,
        account_id bigint NOT NULL,
        label text NOT NULL,
        amount numeric(12, 2) NOT NULL,
        body text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now()
    )""",
    f"ANALYZE {SCHEMA}.account",
    f"ANALYZE {SCHEMA}.note",
]


def pk(i: int) -> int:
    return 1 + (i * 7919) % N_ACCOUNTS


def region(i: int) -> int:
    return (i * 7) % REGIONS


def pks(i: int) -> list[int]:
    return [pk(i * CONC + k) for k in range(CONC)]


def note_values(label: str, i: int) -> tuple[int, str, decimal.Decimal, str]:
    return (pk(i), label, decimal.Decimal(f"{i % 100}.{i % 97:02d}"), f"note {i}")


class Admin:
    """Setup, verification and cleanup connection: any one of the libraries installed."""

    def __init__(self, dsn: str) -> None:
        self.kind = ""
        errors = []
        for name in ("psycopg", "psycopg2", "pgflowrs.dbapi"):
            try:
                module = importlib.import_module(name)
                if name == "psycopg":
                    self.conn: Any = module.connect(dsn, autocommit=True)
                else:
                    self.conn = module.connect(dsn)
                    self.conn.autocommit = True
                self.kind = name
                return
            except ImportError as exc:
                errors.append(f"{name}: {exc}")
        raise SystemExit("no PostgreSQL library installed: " + "; ".join(errors))

    def execute(self, sql: str, params: Any = None) -> list[Any]:
        if self.kind == "psycopg":
            cur = self.conn.execute(sql, params)
            return cur.fetchall() if cur.description else []
        cur = self.conn.cursor()
        cur.execute(sql, params)
        rows = cur.fetchall() if cur.description else []
        cur.close()
        return rows

    def scalar(self, sql: str, params: Any = None) -> Any:
        return self.execute(sql, params)[0][0]

    def close(self) -> None:
        self.conn.close()


# --------------------------------------------------------------------------- SQL text

POINT_SQL = f"SELECT {SELECT_LIST} FROM {SCHEMA}.account WHERE id = {{}}"
LIST_SQL = f"SELECT {SELECT_LIST} FROM {SCHEMA}.account WHERE region = {{}} ORDER BY id LIMIT {LIST_LIMIT}"
JSON_SQL = f"SELECT {SELECT_LIST} FROM {SCHEMA}.account WHERE region = {{}} ORDER BY id LIMIT {JSON_ROWS}"
INSERT_SQL = f"INSERT INTO {SCHEMA}.note (account_id, label, amount, body) VALUES ({{}}, {{}}, {{}}, {{}})"


def percent_style(template: str) -> str:
    return template.format(*(["%s"] * template.count("{}")))


def dollar_style(template: str) -> str:
    return template.format(*[f"${n + 1}" for n in range(template.count("{}"))])


def _json_default(value: Any) -> Any:
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    raise TypeError(f"cannot encode {type(value).__name__}")


def encode_documents(documents: list[tuple[list[str], list[Any]]]) -> bytes:
    """What an API does with rows it returns unchanged: rows to dicts to JSON bytes."""
    return json.dumps(
        [[dict(zip(cols, row)) for row in rows] for cols, rows in documents],
        default=_json_default,
        separators=(",", ":"),
    ).encode()


# --------------------------------------------------------------------------- arms


class Arm:
    key = ""
    label = ""
    family = "other"  # "pgflowrs" or "other"
    mode = "async"  # "async" or "sync"
    level = "raw"
    blurb = ""
    notes: ClassVar[dict[str, str]] = {}

    async def setup(self, ctx: SimpleNamespace) -> None:
        raise NotImplementedError

    async def close(self) -> None:
        raise NotImplementedError


# ---- raw, asyncio


class PgflowrsAsync(Arm):
    key = "pgflowrs-async"
    label = "pgflowrs asyncio driver"
    family = "pgflowrs"
    blurb = (
        "`pgflowrs.asyncapi` pool, `cursor().execute/fetchall`; reads on autocommit connections, "
        "`conn.pipeline([...])` for the pipeline, `pool.pipeline_json` for the JSON workload"
    )
    notes: ClassVar[dict[str, str]] = {}

    async def setup(self, ctx: SimpleNamespace) -> None:
        import pgflowrs.asyncapi as pg

        self.point_sql = percent_style(POINT_SQL)
        self.list_sql = percent_style(LIST_SQL)
        self.json_sql = percent_style(JSON_SQL)
        self.insert_sql = percent_style(INSERT_SQL)
        self.rp = pg.create_pool(ctx.dsn, max_size=CONC, autocommit=True)
        self.wp = pg.create_pool(ctx.dsn, max_size=1)
        self._fetch = None
        if hasattr(self.rp, "fetch"):  # not in every tree: used only when it works
            try:
                if list(map(list, await self.rp.fetch("SELECT %s::int", (1,)))) == [
                    [1]
                ]:
                    self._fetch = self.rp.fetch
            except Exception:  # noqa: BLE001 - any failure of the optional API means: use the cursor path
                self._fetch = None

    async def close(self) -> None:
        await self.rp.close()
        await self.wp.close()

    async def _rows(self, sql: str, params: tuple[Any, ...]) -> Any:
        if self._fetch is not None:
            return await self._fetch(sql, params)
        async with self.rp.acquire() as conn:
            cur = conn.cursor()
            await cur.execute(sql, params)
            return await cur.fetchall()

    async def point(self, i: int) -> Any:
        return await self._rows(self.point_sql, (pk(i),))

    async def list100(self, i: int) -> Any:
        return await self._rows(self.list_sql, (region(i),))

    async def concurrent13(self, i: int) -> Any:
        return await asyncio.gather(*[self._rows(self.point_sql, (p,)) for p in pks(i)])

    async def pipeline13(self, i: int) -> Any:
        async with self.rp.acquire() as conn:
            results = await conn.pipeline([(self.point_sql, (p,)) for p in pks(i)])
            return [r.rows for r in results]

    async def write(self, i: int) -> None:
        async with self.wp.acquire() as conn:
            cur = conn.cursor()
            await cur.execute(self.insert_sql, note_values(self.key, i))
            await conn.commit()

    async def json13(self, i: int) -> Any:
        return await self.rp.pipeline_json(
            [(self.json_sql, (region(i + k),)) for k in range(CONC)]
        )


class AsyncpgArm(Arm):
    key = "asyncpg"
    label = "asyncpg"
    blurb = (
        "`asyncpg.create_pool`, `pool.fetch`; a `jsonb` codec (`json.loads`) so the rows carry "
        "the same Python values as the other arms; writes in `conn.transaction()`"
    )
    notes: ClassVar[dict[str, str]] = {
        "pipeline13": "no pipeline API: the 13 statements run one after the other on one connection",
        "json13": "no pipeline API: 13 sequential fetches on one connection, then `json.dumps`",
    }

    async def setup(self, ctx: SimpleNamespace) -> None:
        import asyncpg

        async def init(conn: Any) -> None:
            await conn.set_type_codec(
                "jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog"
            )

        self.point_sql = dollar_style(POINT_SQL)
        self.list_sql = dollar_style(LIST_SQL)
        self.json_sql = dollar_style(JSON_SQL)
        self.insert_sql = dollar_style(INSERT_SQL)
        self.rp = await asyncpg.create_pool(
            ctx.dsn, min_size=CONC, max_size=CONC, init=init
        )
        self.wp = await asyncpg.create_pool(ctx.dsn, min_size=1, max_size=1, init=init)

    async def close(self) -> None:
        await self.rp.close()
        await self.wp.close()

    async def point(self, i: int) -> Any:
        return await self.rp.fetch(self.point_sql, pk(i))

    async def list100(self, i: int) -> Any:
        return await self.rp.fetch(self.list_sql, region(i))

    async def concurrent13(self, i: int) -> Any:
        return await asyncio.gather(*[self.rp.fetch(self.point_sql, p) for p in pks(i)])

    async def pipeline13(self, i: int) -> Any:
        async with self.rp.acquire() as conn:
            return [await conn.fetch(self.point_sql, p) for p in pks(i)]

    async def write(self, i: int) -> None:
        async with self.wp.acquire() as conn, conn.transaction():
            await conn.execute(self.insert_sql, *note_values(self.key, i))

    async def json13(self, i: int) -> Any:
        async with self.rp.acquire() as conn:
            docs = []
            for k in range(CONC):
                rows = await conn.fetch(self.json_sql, region(i + k))
                docs.append((list(ACCOUNT_COLUMNS), [tuple(r.values()) for r in rows]))
        return encode_documents(docs)


class PsycopgAsyncArm(Arm):
    key = "psycopg-async"
    label = "psycopg 3 async"
    blurb = (
        "`psycopg_pool.AsyncConnectionPool` (autocommit connections for reads), "
        "`conn.execute`, `conn.pipeline()` for the pipeline; writes commit when the "
        "pool's connection block exits"
    )
    notes: ClassVar[dict[str, str]] = {}

    async def setup(self, ctx: SimpleNamespace) -> None:
        from psycopg_pool import AsyncConnectionPool

        self.point_sql = percent_style(POINT_SQL)
        self.list_sql = percent_style(LIST_SQL)
        self.json_sql = percent_style(JSON_SQL)
        self.insert_sql = percent_style(INSERT_SQL)
        self.rp = AsyncConnectionPool(
            ctx.dsn,
            min_size=CONC,
            max_size=CONC,
            kwargs={"autocommit": True},
            open=False,
        )
        self.wp = AsyncConnectionPool(ctx.dsn, min_size=1, max_size=1, open=False)
        await self.rp.open(wait=True)
        await self.wp.open(wait=True)

    async def close(self) -> None:
        await self.rp.close()
        await self.wp.close()

    async def _rows(self, sql: str, params: tuple[Any, ...]) -> Any:
        async with self.rp.connection() as conn:
            cur = await conn.execute(sql, params)
            return await cur.fetchall()

    async def point(self, i: int) -> Any:
        return await self._rows(self.point_sql, (pk(i),))

    async def list100(self, i: int) -> Any:
        return await self._rows(self.list_sql, (region(i),))

    async def concurrent13(self, i: int) -> Any:
        return await asyncio.gather(*[self._rows(self.point_sql, (p,)) for p in pks(i)])

    async def pipeline13(self, i: int) -> Any:
        async with self.rp.connection() as conn:
            async with conn.pipeline():
                curs = [await conn.execute(self.point_sql, (p,)) for p in pks(i)]
            return [await c.fetchall() for c in curs]

    async def write(self, i: int) -> None:
        async with self.wp.connection() as conn:
            await conn.execute(self.insert_sql, note_values(self.key, i))

    async def json13(self, i: int) -> Any:
        async with self.rp.connection() as conn:
            async with conn.pipeline():
                curs = [
                    await conn.execute(self.json_sql, (region(i + k),))
                    for k in range(CONC)
                ]
            docs = []
            for cur in curs:
                cols = [d.name for d in cur.description]
                docs.append((cols, await cur.fetchall()))
        return encode_documents(docs)


# ---- raw, asyncio, one connection held for the whole run (no pool acquire/release per operation)


class _Held(Arm):
    """Connections taken once at setup and used for every operation: one for reads (autocommit),
    one for writes (explicit transaction + commit)."""

    conns = 2

    def sql(self, style: Callable[[str], str]) -> None:
        self.point_sql = style(POINT_SQL)
        self.list_sql = style(LIST_SQL)
        self.insert_sql = style(INSERT_SQL)


class PgflowrsAsyncHeld(_Held):
    key = "pgflowrs-async-held"
    label = "pgflowrs asyncio driver"
    family = "pgflowrs"
    blurb = "held connection: `pgflowrs.asyncapi.connect`, `cursor().execute/fetchall`, no pool"

    async def setup(self, ctx: SimpleNamespace) -> None:
        import pgflowrs.asyncapi as pg

        self.sql(percent_style)
        self.rc = await pg.connect(ctx.dsn)
        self.rc.autocommit = True
        self.wc = await pg.connect(ctx.dsn)

    async def close(self) -> None:
        await self.rc.close()
        await self.wc.close()

    async def _rows(self, sql: str, params: tuple[Any, ...]) -> Any:
        cur = self.rc.cursor()
        await cur.execute(sql, params)
        return await cur.fetchall()

    async def held_point(self, i: int) -> Any:
        return await self._rows(self.point_sql, (pk(i),))

    async def held_list100(self, i: int) -> Any:
        return await self._rows(self.list_sql, (region(i),))

    async def held_write(self, i: int) -> None:
        cur = self.wc.cursor()
        await cur.execute(self.insert_sql, note_values(self.key, i))
        await self.wc.commit()


class AsyncpgHeld(_Held):
    key = "asyncpg-held"
    label = "asyncpg"
    blurb = "held connection: `asyncpg.connect` with the same `jsonb` codec, `conn.fetch`, no pool"

    async def setup(self, ctx: SimpleNamespace) -> None:
        import asyncpg

        self.sql(dollar_style)
        self.rc = await asyncpg.connect(ctx.dsn)
        self.wc = await asyncpg.connect(ctx.dsn)
        for conn in (self.rc, self.wc):
            await conn.set_type_codec(
                "jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog"
            )

    async def close(self) -> None:
        await self.rc.close()
        await self.wc.close()

    async def held_point(self, i: int) -> Any:
        return await self.rc.fetch(self.point_sql, pk(i))

    async def held_list100(self, i: int) -> Any:
        return await self.rc.fetch(self.list_sql, region(i))

    async def held_write(self, i: int) -> None:
        async with self.wc.transaction():
            await self.wc.execute(self.insert_sql, *note_values(self.key, i))


class PsycopgAsyncHeld(_Held):
    key = "psycopg-async-held"
    label = "psycopg 3 async"
    blurb = (
        "held connection: one `psycopg.AsyncConnection` (autocommit for reads), no pool"
    )

    async def setup(self, ctx: SimpleNamespace) -> None:
        import psycopg

        self.sql(percent_style)
        self.rc = await psycopg.AsyncConnection.connect(ctx.dsn, autocommit=True)
        self.wc = await psycopg.AsyncConnection.connect(ctx.dsn)

    async def close(self) -> None:
        await self.rc.close()
        await self.wc.close()

    async def _rows(self, sql: str, params: tuple[Any, ...]) -> Any:
        cur = await self.rc.execute(sql, params)
        return await cur.fetchall()

    async def held_point(self, i: int) -> Any:
        return await self._rows(self.point_sql, (pk(i),))

    async def held_list100(self, i: int) -> Any:
        return await self._rows(self.list_sql, (region(i),))

    async def held_write(self, i: int) -> None:
        await self.wc.execute(self.insert_sql, note_values(self.key, i))
        await self.wc.commit()


# ---- raw, synchronous


class _SyncRaw(Arm):
    mode = "sync"
    style = staticmethod(percent_style)

    def connect(self, dsn: str, autocommit: bool) -> Any:
        raise NotImplementedError

    async def setup(self, ctx: SimpleNamespace) -> None:
        self.point_sql = self.style(POINT_SQL)
        self.list_sql = self.style(LIST_SQL)
        self.json_sql = self.style(JSON_SQL)
        self.insert_sql = self.style(INSERT_SQL)
        self.rc = self.connect(ctx.dsn, True)
        self.wc = self.connect(ctx.dsn, False)

    async def close(self) -> None:
        self.rc.close()
        self.wc.close()

    def _rows(self, sql: str, params: tuple[Any, ...]) -> Any:
        cur = self.rc.cursor()
        cur.execute(sql, params)
        rows = cur.fetchall()
        cur.close()
        return rows

    def point(self, i: int) -> Any:
        return self._rows(self.point_sql, (pk(i),))

    def list100(self, i: int) -> Any:
        return self._rows(self.list_sql, (region(i),))

    def pipeline13(self, i: int) -> Any:
        return [self._rows(self.point_sql, (p,)) for p in pks(i)]

    def write(self, i: int) -> None:
        cur = self.wc.cursor()
        cur.execute(self.insert_sql, note_values(self.key, i))
        cur.close()
        self.wc.commit()

    def json13(self, i: int) -> Any:
        docs = []
        for k in range(CONC):
            cur = self.rc.cursor()
            cur.execute(self.json_sql, (region(i + k),))
            docs.append(([d[0] for d in cur.description], cur.fetchall()))
            cur.close()
        return encode_documents(docs)


class PgflowrsDbapi(_SyncRaw):
    key = "pgflowrs-dbapi"
    label = "pgflowrs DBAPI"
    family = "pgflowrs"
    blurb = "`pgflowrs.dbapi`, one autocommit connection for reads, one for writes"
    notes: ClassVar[dict[str, str]] = {
        "pipeline13": "the synchronous driver has no pipeline API: the 13 statements run one after the other on one connection",
        "json13": "the synchronous driver has no `pipeline_json`: 13 sequential reads, then `json.dumps`",
    }

    def connect(self, dsn: str, autocommit: bool) -> Any:
        import pgflowrs.dbapi as pg

        conn = pg.connect(dsn)
        conn.autocommit = autocommit
        return conn


class Psycopg2Arm(_SyncRaw):
    key = "psycopg2"
    label = "psycopg2"
    blurb = "`psycopg2`, one autocommit connection for reads, one for writes"
    notes: ClassVar[dict[str, str]] = {
        "pipeline13": "no pipeline API: the 13 statements run one after the other on one connection",
        "json13": "13 sequential reads, then `json.dumps`",
    }

    def connect(self, dsn: str, autocommit: bool) -> Any:
        import psycopg2

        conn = psycopg2.connect(dsn)
        conn.autocommit = autocommit
        return conn


class PsycopgSyncArm(_SyncRaw):
    key = "psycopg-sync"
    label = "psycopg 3 sync"
    blurb = "`psycopg` (libpq), one autocommit connection for reads, one for writes; `conn.pipeline()` for the pipeline"
    notes: ClassVar[dict[str, str]] = {}

    def connect(self, dsn: str, autocommit: bool) -> Any:
        import psycopg

        return psycopg.connect(dsn, autocommit=autocommit)

    def point(self, i: int) -> Any:
        return self.rc.execute(self.point_sql, (pk(i),)).fetchall()

    def list100(self, i: int) -> Any:
        return self.rc.execute(self.list_sql, (region(i),)).fetchall()

    def pipeline13(self, i: int) -> Any:
        with self.rc.pipeline():
            curs = [self.rc.execute(self.point_sql, (p,)) for p in pks(i)]
        return [c.fetchall() for c in curs]

    def write(self, i: int) -> None:
        self.wc.execute(self.insert_sql, note_values(self.key, i))
        self.wc.commit()

    def json13(self, i: int) -> Any:
        with self.rc.pipeline():
            curs = [
                self.rc.execute(self.json_sql, (region(i + k),)) for k in range(CONC)
            ]
        docs = [([d.name for d in c.description], c.fetchall()) for c in curs]
        return encode_documents(docs)


# ---- ORM


def build_models() -> SimpleNamespace:
    from sqlalchemy import BigInteger, Boolean, DateTime, Integer, Numeric, Text, func
    from sqlalchemy.dialects.postgresql import JSONB
    from sqlalchemy.orm import DeclarativeBase, mapped_column

    class Base(DeclarativeBase):
        pass

    class Account(Base):
        __tablename__ = "account"
        __table_args__: ClassVar[dict[str, str]] = {"schema": SCHEMA}
        id = mapped_column(BigInteger, primary_key=True, autoincrement=False)
        region = mapped_column(Integer, nullable=False)
        name = mapped_column(Text, nullable=False)
        email = mapped_column(Text, nullable=False)
        balance = mapped_column(Numeric(12, 2), nullable=False)
        active = mapped_column(Boolean, nullable=False)
        created_at = mapped_column(DateTime(timezone=True), nullable=False)
        profile = mapped_column(JSONB, nullable=False)
        bio = mapped_column(Text)

    class Note(Base):
        __tablename__ = "note"
        __table_args__: ClassVar[dict[str, str]] = {"schema": SCHEMA}
        id = mapped_column(BigInteger, primary_key=True)
        account_id = mapped_column(BigInteger, nullable=False)
        label = mapped_column(Text, nullable=False)
        amount = mapped_column(Numeric(12, 2), nullable=False)
        body = mapped_column(Text, nullable=False)
        created_at = mapped_column(DateTime(timezone=True), server_default=func.now())

    return SimpleNamespace(Account=Account, Note=Note)


def sa_url(dsn: str, scheme: str, query: list[tuple[str, str]] | None = None) -> str:
    parts = urllib.parse.urlsplit(dsn)
    items = urllib.parse.parse_qsl(parts.query) + (query or [])
    return urllib.parse.urlunsplit(
        parts._replace(scheme=scheme, query=urllib.parse.urlencode(items))
    )


def note_dict(label: str, i: int) -> dict[str, Any]:
    account_id, _, amount, body = note_values(label, i)
    return {"account_id": account_id, "label": label, "amount": amount, "body": body}


class SaAsyncArm(Arm):
    level = "orm"
    scheme = ""
    lazy = False
    session_class: str | None = None  # "pgflowrs.session:FastAsyncSession"

    async def setup(self, ctx: SimpleNamespace) -> None:
        from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

        if self.scheme.startswith("postgresql+pgflowrs"):
            importlib.import_module("pgflowrs.sqlalchemy_pgflowrs")
        query = [("lazy_begin", "1")] if self.lazy else None
        self.M = ctx.models
        self.engine = create_async_engine(
            sa_url(ctx.dsn, self.scheme, query), pool_size=CONC, max_overflow=0
        )
        options: dict[str, Any] = {"expire_on_commit": False}
        if self.session_class:
            module, _, name = self.session_class.partition(":")
            options["class_"] = getattr(importlib.import_module(module), name)
        self.maker = async_sessionmaker(self.engine, **options)

    async def close(self) -> None:
        if self.session_class:
            from pgflowrs.session import close_fast

            await close_fast(self.engine)
        await self.engine.dispose()

    async def _get(self, key: int) -> Any:
        async with self.maker() as session:
            return await session.get(self.M.Account, key)

    async def orm_get(self, i: int) -> Any:
        return await self._get(pk(i))

    async def orm_list(self, i: int) -> Any:
        from sqlalchemy import select

        A = self.M.Account
        async with self.maker() as session:
            result = await session.scalars(
                select(A).where(A.region == region(i)).order_by(A.id).limit(LIST_LIMIT)
            )
            return result.all()

    async def orm_fanout13(self, i: int) -> Any:
        return await asyncio.gather(*[self._get(p) for p in pks(i)])

    async def orm_insert(self, i: int) -> None:
        async with self.maker() as session:
            session.add(self.M.Note(**note_dict(self.key, i)))
            await session.commit()


class SaAsyncpg(SaAsyncArm):
    key = "sa-asyncpg"
    label = "SQLAlchemy async + asyncpg"
    scheme = "postgresql+asyncpg"
    blurb = "`create_async_engine(postgresql+asyncpg)`, one `AsyncSession` per operation: the reference"


class SaPgflowrs(SaAsyncArm):
    key = "sa-pgflowrs"
    label = "SQLAlchemy async + pgflowrs dialect"
    family = "pgflowrs"
    scheme = "postgresql+pgflowrs_async"
    blurb = "the same code over `postgresql+pgflowrs_async://`, dialect defaults"


class SaPgflowrsLazy(SaAsyncArm):
    key = "sa-pgflowrs-lazy"
    label = "SQLAlchemy async + pgflowrs dialect, lazy_begin"
    family = "pgflowrs"
    scheme = "postgresql+pgflowrs_async"
    lazy = True
    blurb = (
        "the same code over `postgresql+pgflowrs_async://...?lazy_begin=1` "
        "(a plain SELECT does not open a transaction block)"
    )


class FastSession(SaAsyncArm):
    key = "fast-session"
    label = "pgflowrs FastAsyncSession"
    family = "pgflowrs"
    scheme = "postgresql+pgflowrs_async"
    lazy = True
    session_class = "pgflowrs.session:FastAsyncSession"
    blurb = (
        "the same code with `async_sessionmaker(engine, class_=FastAsyncSession)` on a "
        "`lazy_begin=1` pgflowrs engine; writes go through SQLAlchemy unchanged"
    )


class OrmFacade(Arm):
    key = "orm-facade"
    label = "pgflowrs.orm.Orm"
    family = "pgflowrs"
    level = "orm"
    blurb = (
        "`Orm(engine).get / find / insert` on a `lazy_begin=1` pgflowrs engine: no session, "
        "no identity map; each call is one statement"
    )
    notes: ClassVar[dict[str, str]] = {}

    async def setup(self, ctx: SimpleNamespace) -> None:
        from pgflowrs.orm import Orm
        from sqlalchemy.ext.asyncio import create_async_engine

        importlib.import_module("pgflowrs.sqlalchemy_pgflowrs")
        self.M = ctx.models
        self.engine = create_async_engine(
            sa_url(ctx.dsn, "postgresql+pgflowrs_async", [("lazy_begin", "1")]),
            pool_size=CONC,
            max_overflow=0,
        )
        self.orm = Orm(self.engine)

    async def close(self) -> None:
        await self.orm.close()
        await self.engine.dispose()

    async def orm_get(self, i: int) -> Any:
        return await self.orm.get(self.M.Account, pk(i))

    async def orm_list(self, i: int) -> Any:
        return await self.orm.find(
            self.M.Account,
            where={"region": region(i)},
            order_by=["id"],
            limit=LIST_LIMIT,
        )

    async def orm_fanout13(self, i: int) -> Any:
        return await asyncio.gather(*[self.orm.get(self.M.Account, p) for p in pks(i)])

    async def orm_insert(self, i: int) -> None:
        await self.orm.insert(self.M.Note, note_dict(self.key, i))


class SaSyncArm(Arm):
    level = "orm"
    mode = "sync"
    scheme = ""

    async def setup(self, ctx: SimpleNamespace) -> None:
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker

        if self.scheme.startswith("postgresql+pgflowrs"):
            importlib.import_module("pgflowrs.sqlalchemy_pgflowrs")
        self.M = ctx.models
        self.engine = create_engine(
            sa_url(ctx.dsn, self.scheme), pool_size=2, max_overflow=0
        )
        self.maker = sessionmaker(self.engine, expire_on_commit=False)

    async def close(self) -> None:
        self.engine.dispose()

    def orm_get(self, i: int) -> Any:
        with self.maker() as session:
            return session.get(self.M.Account, pk(i))

    def orm_list(self, i: int) -> Any:
        from sqlalchemy import select

        A = self.M.Account
        with self.maker() as session:
            return (
                session.scalars(
                    select(A)
                    .where(A.region == region(i))
                    .order_by(A.id)
                    .limit(LIST_LIMIT)
                )
            ).all()

    def orm_insert(self, i: int) -> None:
        with self.maker() as session:
            session.add(self.M.Note(**note_dict(self.key, i)))
            session.commit()


class SaPsycopg2(SaSyncArm):
    key = "sa-psycopg2"
    label = "SQLAlchemy sync + psycopg2"
    scheme = "postgresql+psycopg2"
    blurb = "`create_engine(postgresql+psycopg2)`, one `Session` per operation: the reference"


class SaPgflowrsSync(SaSyncArm):
    key = "sa-pgflowrs-sync"
    label = "SQLAlchemy sync + pgflowrs dialect"
    family = "pgflowrs"
    scheme = "postgresql+pgflowrs"
    blurb = "the same code over `postgresql+pgflowrs://`"


# --------------------------------------------------------------------------- workloads


@dataclass
class Spec:
    key: str
    title: str
    desc: str
    async_only: bool = False
    write: bool = False
    min_ops: int = 20
    parent: str | None = None  # a variant of that workload, shown under it


RAW_SPECS = [
    Spec(
        "point",
        "Point read by primary key",
        f"One row of {len(ACCOUNT_COLUMNS)} columns (`bigint`, `integer`, `text`, `numeric`, `boolean`, "
        "`timestamptz`, `jsonb`) by primary key: `WHERE id = $1`.",
    ),
    Spec(
        "list100",
        "List of 100 rows",
        f"`WHERE region = $1 ORDER BY id LIMIT {LIST_LIMIT}`: {LIST_LIMIT} rows of the same columns, from an index on `(region, id)`.",
    ),
    Spec(
        "concurrent13",
        f"{CONC} concurrent reads",
        f"{CONC} point reads started together with `asyncio.gather`, each on its own connection taken from the pool (asyncio arms only).",
        async_only=True,
    ),
    Spec(
        "pipeline13",
        f"{CONC} statements as one pipeline",
        f"{CONC} point reads on one connection. pgflowrs `conn.pipeline([...])` and psycopg 3 pipeline mode send them together and "
        "wait once; the arms without a pipeline API run them one after the other (marked under each table).",
    ),
    Spec(
        "write",
        "Write transaction",
        "One `INSERT` of a row (`bigint`, `text`, `numeric`, `text`) in an explicit transaction, then commit.",
        write=True,
        min_ops=10,
    ),
    Spec(
        "held_point", "Point read by primary key, connection held", "", parent="point"
    ),
    Spec("held_list100", "List of 100 rows, connection held", "", parent="list100"),
    Spec(
        "held_write",
        "Write transaction, connection held",
        "",
        parent="write",
        write=True,
        min_ops=10,
    ),
    Spec(
        "json13",
        f"{CONC} reads returned as JSON bytes",
        f"{CONC} list reads of {JSON_ROWS} rows each ({CONC * JSON_ROWS} rows), answered as one JSON document in `bytes`. pgflowrs asyncio: "
        "`pipeline_json`, rendered by the engine. The other arms fetch the rows and encode them with the standard `json` module.",
    ),
]

ORM_SPECS = [
    Spec(
        "orm_get",
        "Load one entity by primary key",
        "`session.get(Account, id)` in a new session per operation; `orm.get(Account, id)` for the facade.",
    ),
    Spec(
        "orm_list",
        "List of 100 with a filter and an order",
        f"`select(Account).where(region == r).order_by(id).limit({LIST_LIMIT})` returning {LIST_LIMIT} entities; "
        "`orm.find(Account, where=..., order_by=..., limit=...)` for the facade.",
    ),
    Spec(
        "orm_fanout13",
        f"{CONC} independent selects, concurrent",
        f"One request that runs {CONC} independent loads by primary key with `asyncio.gather`, each on its own session "
        "(asyncio arms only).",
        async_only=True,
    ),
    Spec(
        "orm_insert",
        "Insert one row and commit",
        "`session.add(Note(...)); await session.commit()` in a new session; `orm.insert(Note, {...})` for the facade (one statement, autocommit).",
        write=True,
        min_ops=10,
    ),
]

RAW_ARMS: list[tuple[type[Arm], tuple[str, ...]]] = [
    (PgflowrsAsync, ()),
    (AsyncpgArm, ("asyncpg",)),
    (PsycopgAsyncArm, ("psycopg", "psycopg_pool")),
    (PgflowrsAsyncHeld, ()),
    (AsyncpgHeld, ("asyncpg",)),
    (PsycopgAsyncHeld, ("psycopg",)),
    (PgflowrsDbapi, ()),
    (PsycopgSyncArm, ("psycopg",)),
    (Psycopg2Arm, ("psycopg2",)),
]
ORM_ARMS: list[tuple[type[Arm], tuple[str, ...]]] = [
    (SaAsyncpg, ("sqlalchemy", "asyncpg", "greenlet")),
    (SaPgflowrs, ("sqlalchemy", "greenlet")),
    (SaPgflowrsLazy, ("sqlalchemy", "greenlet")),
    (FastSession, ("sqlalchemy", "greenlet", "pgflowrs.session")),
    (OrmFacade, ("sqlalchemy", "greenlet", "pgflowrs.orm")),
    (SaPsycopg2, ("sqlalchemy", "psycopg2")),
    (SaPgflowrsSync, ("sqlalchemy",)),
]


# --------------------------------------------------------------------------- verification


def canon(value: Any) -> Any:
    """One comparable shape for what an arm returned (rows, entities, records, JSON bytes)."""
    if isinstance(value, (bytes, bytearray)):
        return json.loads(value)
    if isinstance(value, (list, tuple)):
        return [canon(v) for v in value]
    mapper = getattr(type(value), "__mapper__", None)
    if mapper is not None:
        return [getattr(value, c.key) for c in mapper.column_attrs]
    values = getattr(value, "values", None)
    if callable(values) and not isinstance(value, dict):  # asyncpg.Record
        return [canon(v) for v in values()]
    return value


def first_difference(a: Any, b: Any, path: str = "") -> str:
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return f"{path or 'result'}: {len(a)} items vs {len(b)}"
        for n, (x, y) in enumerate(zip(a, b)):
            if x != y:
                return first_difference(x, y, f"{path}[{n}]")
        return ""
    if isinstance(a, dict) and isinstance(b, dict) and a.keys() == b.keys():
        for key in a:
            if a[key] != b[key]:
                return first_difference(a[key], b[key], f"{path}.{key}")
    return f"{path or 'result'}: {a!r} vs {b!r}"


async def invoke(arm: Arm, fn: Callable[[int], Any], i: int) -> Any:
    if arm.mode == "async":
        return await fn(i)
    return fn(i)


# --------------------------------------------------------------------------- measurement


def percentile95(sorted_values: list[float]) -> float:
    return sorted_values[
        min(len(sorted_values) - 1, math.ceil(0.95 * len(sorted_values)) - 1)
    ]


async def segment(
    arm: Arm, fn: Callable[[int], Any], n: int
) -> tuple[float, float, float]:
    """n operations; returns (median wall us, p95 wall us, client CPU us per operation)."""
    lat = [0.0] * n
    perf = time.perf_counter
    gc.collect()
    cpu0 = time.process_time()
    if arm.mode == "async":
        for k in range(n):
            t = perf()
            await fn(k)
            lat[k] = perf() - t
    else:
        for k in range(n):
            t = perf()
            fn(k)
            lat[k] = perf() - t
    cpu = time.process_time() - cpu0
    lat.sort()
    return statistics.median(lat) * 1e6, percentile95(lat) * 1e6, cpu / n * 1e6


async def warm_and_calibrate(
    arm: Arm,
    fn: Callable[[int], Any],
    spec: Spec,
    warm_s: float,
    seg_s: float,
    quick: bool,
) -> int:
    t0 = time.perf_counter()
    count = 0
    while count < 20 or time.perf_counter() - t0 < warm_s:
        await invoke(arm, fn, count)
        count += 1
    trial = 20
    t = time.perf_counter()
    for k in range(trial):
        await invoke(arm, fn, k)
    per_op = (time.perf_counter() - t) / trial
    cap = 400 if quick else 20_000
    return max(spec.min_ops, min(cap, int(seg_s / per_op)))


def relative_spread(values: list[float]) -> float:
    if len(values) < 2:
        return 0.0
    mean = statistics.fmean(values)
    return statistics.stdev(values) / mean * 100 if mean else 0.0


async def run_level(
    level: str,
    specs: list[Spec],
    arms: list[Arm],
    admin: Admin,
    rounds: int,
    seg_s: float,
    quick: bool,
    excluded: list[dict[str, str]],
) -> dict[str, Any]:
    def eligible(spec: Spec) -> list[Arm]:
        return [
            a
            for a in arms
            if hasattr(a, spec.key) and not (spec.async_only and a.mode == "sync")
        ]

    def exclude(spec: Spec, arm: Arm, reason: str) -> None:
        excluded.append(
            {"level": level, "workload": spec.key, "arm": arm.key, "reason": reason}
        )
        print(f"  excluded {arm.key} from {spec.key}: {reason}", file=sys.stderr)

    truncate = f"TRUNCATE {SCHEMA}.note"
    live: dict[str, list[Arm]] = {}
    for spec in specs:
        members = eligible(spec)
        passed: list[Arm] = []
        reference: Any = None
        reference_arm = None
        # an independent library is the oracle: the first arm that is not pgflowrs
        for arm in sorted(members, key=lambda a: a.family == "pgflowrs"):
            fn = getattr(arm, spec.key)
            try:
                out = await invoke(arm, fn, 0)
                if spec.write:
                    count = admin.scalar(
                        f"SELECT count(*) FROM {SCHEMA}.note WHERE label = %s",
                        (arm.key,),
                    )
                    admin.execute(truncate)
                    if count != 1:
                        raise AssertionError(f"expected 1 committed row, found {count}")
                    passed.append(arm)
                    continue
                got = canon(out)
                if reference is None:
                    reference, reference_arm = got, arm
                elif got != reference:
                    raise AssertionError(
                        f"result differs from {reference_arm.key}: {first_difference(got, reference)}"
                    )
                passed.append(arm)
            except Exception as exc:  # noqa: BLE001 - an arm that raises is excluded and the reason is printed on the page
                exclude(spec, arm, f"{type(exc).__name__}: {str(exc)[:200]}")
        live[spec.key] = [a for a in members if a in passed]

    sizes: dict[tuple[str, str], int] = {}
    for spec in specs:
        for arm in live[spec.key]:
            sizes[(spec.key, arm.key)] = await warm_and_calibrate(
                arm, getattr(arm, spec.key), spec, 0.03 if quick else 0.2, seg_s, quick
            )
            if spec.write:
                admin.execute(truncate)
        print(f"  warmed up {spec.key}", file=sys.stderr, flush=True)

    samples: dict[tuple[str, str], dict[str, list[float]]] = {
        (s.key, a.key): {"med": [], "p95": [], "cpu": []}
        for s in specs
        for a in live[s.key]
    }
    for r in range(rounds):
        for spec in specs:
            members = live[spec.key]
            if not members:
                continue
            shift = r % len(members)
            for arm in members[shift:] + members[:shift]:
                med, p95, cpu = await segment(
                    arm, getattr(arm, spec.key), sizes[(spec.key, arm.key)]
                )
                if spec.write:
                    admin.execute(truncate)
                cell = samples[(spec.key, arm.key)]
                cell["med"].append(med)
                cell["p95"].append(p95)
                cell["cpu"].append(cpu)
        print(f"  round {r + 1}/{rounds} done", file=sys.stderr, flush=True)

    results: dict[str, Any] = {}
    for spec in specs:
        cells = {}
        for arm in live[spec.key]:
            cell = samples[(spec.key, arm.key)]
            cells[arm.key] = {
                "med_us": statistics.median(cell["med"]),
                "p95_us": statistics.median(cell["p95"]),
                "cpu_us": statistics.median(cell["cpu"]),
                "spread_pct": relative_spread(cell["med"]),
                "cpu_spread_pct": relative_spread(cell["cpu"]),
                "ops_per_segment": sizes[(spec.key, arm.key)],
                "rounds": cell,
            }
        results[spec.key] = cells
    return results


# --------------------------------------------------------------------------- environment


def sh(*cmd: str) -> str:
    try:
        return subprocess.run(
            cmd, cwd=REPO, capture_output=True, text=True, timeout=20, check=False
        ).stdout.strip()
    except Exception:  # noqa: BLE001
        return ""


def cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return " ".join(line.split(":", 1)[1].split())
    except OSError:
        pass
    return platform.processor() or platform.machine()


def cpu_ranges(cpus: list[int]) -> str:
    out: list[str] = []
    cpus = sorted(cpus)
    start = prev = cpus[0]
    for c in cpus[1:] + [None]:  # type: ignore[list-item]
        if c is not None and c == prev + 1:
            prev = c
            continue
        out.append(str(start) if start == prev else f"{start}-{prev}")
        if c is not None:
            start = prev = c
    return ",".join(out)


def engine_library() -> dict[str, str]:
    try:
        importlib.import_module("pgflowrs._lib")
        native = sys.modules["pgflowrs._lib"]
        native._lib()
        path = native._LIB_PATH or ""
        digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()[:12]
        return {"path": path, "sha256": digest}
    except Exception:  # noqa: BLE001
        return {"path": "", "sha256": ""}


def collect_meta(
    args: argparse.Namespace, admin: Admin, ctx: SimpleNamespace, loop_name: str
) -> dict[str, Any]:
    parts = urllib.parse.urlsplit(args.dsn)
    affinity = (
        sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else []
    )
    dirty = sh(
        "git",
        "status",
        "--porcelain",
        "--untracked-files=no",
        "--",
        "pgflowrs/src",
        "pgflowrs/pyproject.toml",
        "engine/src",
        "engine/Cargo.toml",
        "engine/Cargo.lock",
    )
    settings = {
        name: admin.scalar("SELECT current_setting(%s)", (name,))
        for name in ("fsync", "synchronous_commit", "shared_buffers", "max_connections")
    }
    libs = {
        "pgflowrs": version_of("pgflowrs"),
        "asyncpg": version_of("asyncpg"),
        "psycopg": version_of("psycopg"),
        "psycopg_pool": version_of("psycopg_pool"),
        "psycopg2": (version_of("psycopg2") or "").split(" ")[0] or None,
        "sqlalchemy": version_of("sqlalchemy"),
        "uvloop": version_of("uvloop"),
        "meteorjson": version_of("meteorjson"),
    }
    libpq = None
    with contextlib.suppress(Exception):
        import psycopg

        number = psycopg.pq.version()
        libpq = f"{number // 10000}.{number % 10000} ({psycopg.pq.__impl__})"
    return {
        "format": FORMAT,
        "commit": sh("git", "rev-parse", "--short=12", "HEAD") or "unknown",
        "branch": sh("git", "rev-parse", "--abbrev-ref", "HEAD"),
        "dirty": bool(dirty),
        "date_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "cpu_model": cpu_model(),
        "logical_cpus": os.cpu_count(),
        "affinity": cpu_ranges(affinity) if affinity else "",
        "affinity_count": len(affinity),
        "python": f"{platform.python_implementation()} {platform.python_version()}",
        "gil": getattr(sys, "_is_gil_enabled", lambda: True)(),
        "os": f"{platform.system()} {platform.release()}",
        "postgres": admin.scalar("SHOW server_version"),
        "server_where": args.server_note
        or f"`{parts.hostname}:{parts.port or 5432}`"
        + (
            " (loopback)" if parts.hostname in ("127.0.0.1", "localhost", "::1") else ""
        ),
        "server_settings": settings,
        "libs": libs,
        "libpq": libpq,
        "engine_library": engine_library(),
        "loop": loop_name,
        "admin": admin.kind,
        "rounds": args.rounds,
        "segment_seconds": args.segment_seconds,
        "quick": args.quick,
        "accounts": N_ACCOUNTS,
        "conc": CONC,
    }


def check_connection_budget(admin: Admin, needed: int) -> None:
    free = admin.scalar(
        "SELECT current_setting('max_connections')::int"
        " - current_setting('superuser_reserved_connections')::int"
        " - (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend')"
    )
    if free < needed:
        raise SystemExit(
            f"the server has {free} free connection slots and this run opens up to {needed} "
            "(each asyncio arm keeps a pool of 13): raise max_connections, free some, or use --only"
        )


# --------------------------------------------------------------------------- main run


async def run(args: argparse.Namespace) -> dict[str, Any]:
    ensure_pgflowrs()
    reason = need("pgflowrs.asyncapi", "pgflowrs.dbapi")
    if reason:
        raise SystemExit(f"pgflowrs is required: {reason}")
    loop_name = "asyncio (default event loop)"
    if not args.no_uvloop and version_of("uvloop"):
        loop_name = f"uvloop {version_of('uvloop')}"
    admin = Admin(args.dsn)
    ctx = SimpleNamespace(dsn=args.dsn, models=None)
    meta = collect_meta(args, admin, ctx, loop_name)
    seg_s = 0.03 if args.quick else args.segment_seconds
    rounds = 2 if args.quick else args.rounds
    meta["rounds"], meta["segment_seconds"] = rounds, seg_s

    started = time.monotonic()
    skipped: list[dict[str, str]] = []
    excluded: list[dict[str, str]] = []
    results: dict[str, Any] = {}
    arm_info: dict[str, dict[str, Any]] = {}
    levels = [lv for lv in ("raw", "orm") if args.only in (None, lv)]

    print("seeding schema", SCHEMA, file=sys.stderr)
    for statement in SETUP_SQL:
        admin.execute(statement)
    try:
        for level in levels:
            specs = RAW_SPECS if level == "raw" else ORM_SPECS
            candidates = RAW_ARMS if level == "raw" else ORM_ARMS
            if level == "orm":
                if need("sqlalchemy"):
                    for cls, _ in candidates:
                        skipped.append(
                            {
                                "level": level,
                                "arm": cls.key,
                                "label": cls.label,
                                "reason": "SQLAlchemy is not installed",
                            }
                        )
                    continue
                ctx.models = build_models()
            arms: list[Arm] = []
            for cls, requires in candidates:
                missing = need(*requires)
                if missing:
                    skipped.append(
                        {
                            "level": level,
                            "arm": cls.key,
                            "label": cls.label,
                            "reason": missing,
                        }
                    )
                    print(f"skipping {cls.key}: {missing}", file=sys.stderr)
                    continue
                arm = cls()
                try:
                    await arm.setup(ctx)
                except Exception as exc:  # noqa: BLE001
                    skipped.append(
                        {
                            "level": level,
                            "arm": cls.key,
                            "label": cls.label,
                            "reason": f"setup failed: {type(exc).__name__}: {str(exc)[:200]}",
                        }
                    )
                    print(f"skipping {cls.key}: setup failed: {exc}", file=sys.stderr)
                    continue
                arms.append(arm)
            if not arms:
                continue
            needed = (
                sum(getattr(a, "conns", CONC + 1) for a in arms if a.mode == "async")
                + 4
            )
            needed += CONC if any(a.key == "fast-session" for a in arms) else 0
            check_connection_budget(admin, needed)
            print(f"level {level}: {', '.join(a.key for a in arms)}", file=sys.stderr)
            try:
                results[level] = await run_level(
                    level, specs, arms, admin, rounds, seg_s, args.quick, excluded
                )
            finally:
                for arm in arms:
                    try:
                        await arm.close()
                    except Exception as exc:  # noqa: BLE001
                        print(f"closing {arm.key}: {exc}", file=sys.stderr)
            for arm in arms:
                arm_info[f"{level}:{arm.key}"] = {
                    "key": arm.key,
                    "label": arm.label,
                    "family": arm.family,
                    "mode": arm.mode,
                    "level": level,
                    "blurb": arm.blurb,
                    "notes": arm.notes,
                }
    finally:
        if not args.keep_schema:
            admin.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        admin.close()
    meta["duration_s"] = round(time.monotonic() - started)
    return {
        "meta": meta,
        "arms": arm_info,
        "specs": {
            "raw": [s.__dict__ for s in RAW_SPECS],
            "orm": [s.__dict__ for s in ORM_SPECS],
        },
        "skipped": skipped,
        "excluded": excluded,
        "results": results,
    }


# --------------------------------------------------------------------------- rendering


def fmt(value: float) -> str:
    return f"{value:,.1f}" if value < 1000 else f"{value:,.0f}"


def bold(text: str, on: bool) -> str:
    return f"**{text}**" if on else text


def index_compare(
    other: dict[str, Any] | None,
) -> dict[tuple[str, str, str], dict[str, float]]:
    out: dict[tuple[str, str, str], dict[str, float]] = {}
    if not other:
        return out
    for level, workloads in other["results"].items():
        for workload, cells in workloads.items():
            for arm, cell in cells.items():
                out[(level, workload, arm)] = cell
    return out


def difference(a: float, b: float) -> float:
    low = min(a, b)
    return (max(a, b) / low - 1) if low > 0 else 0.0


GROUP_TITLE = {"async": "asyncio", "sync": "synchronous"}
HELD_TITLE = "Asyncio arms, connection held across operations"
LEVEL_TITLE = {"raw": "Level 1: raw SQL drivers", "orm": "Level 2: ORM"}


def render(
    data: dict[str, Any], compare: dict[str, Any] | None, source: str | None
) -> str:
    meta, arms, results = data["meta"], data["arms"], data["results"]
    cmp = index_compare(compare)
    flagged: list[str] = []
    lines: list[str] = []
    add = lines.append

    def arm_of(level: str, key: str) -> dict[str, Any]:
        return arms[f"{level}:{key}"]

    add("# Benchmarks")
    add("")
    add(
        "This page compares pgflowrs with the PostgreSQL libraries a Python service would otherwise use, "
        "at two levels: raw SQL drivers (asyncio and synchronous) and SQLAlchemy ORM access. Every table "
        "is one workload; every arm that ran is in it, including the rows where pgflowrs is not first. "
        "A workload is run by every arm on the same data, against the same server, on the same machine, "
        "with the arms interleaved round by round. The page is generated by `tools/bench_docs.py` and "
        "is never edited by hand: to change a number, run the script again."
    )
    add("")
    add("## Run")
    add("")
    libs = meta["libs"]
    lib_line = ", ".join(f"{n} {v}" for n, v in libs.items() if v) or "none"
    absent = [n for n, v in libs.items() if not v]
    engine = meta["engine_library"]
    settings = meta["server_settings"]
    stamp = [
        (
            "Commit",
            f"`{meta['commit']}`"
            + (
                " (uncommitted changes in the code under `pgflowrs/src` or `engine/src`)"
                if meta["dirty"]
                else " (no uncommitted changes in `pgflowrs/src` or `engine/src`)"
            ),
        ),
        (
            "Date",
            meta["date_utc"]
            + f"; the run took about {meta.get('duration_s', 0) // 60} min {meta.get('duration_s', 0) % 60} s",
        ),
        ("CPU", f"{meta['cpu_model']}, {meta['logical_cpus']} logical CPUs"),
        (
            "Pinning",
            f"process restricted to CPUs {meta['affinity']} ({meta['affinity_count']} of {meta['logical_cpus']})"
            if meta["affinity"] and meta["affinity_count"] < (meta["logical_cpus"] or 0)
            else "none (the process may use every CPU)",
        ),
        ("OS", meta["os"]),
        ("Python", meta["python"] + ("" if meta["gil"] else ", free-threaded")),
        ("Event loop (asyncio arms)", meta["loop"]),
        ("PostgreSQL", f"{meta['postgres']}, {meta['server_where']}"),
        ("PostgreSQL settings", ", ".join(f"`{k}={v}`" for k, v in settings.items())),
        (
            "Libraries",
            lib_line
            + (f"; psycopg's libpq {meta['libpq']}" if meta.get("libpq") else ""),
        ),
        (
            "pgflowrs engine library",
            f"`{Path(engine['path']).name}` sha256 `{engine['sha256']}`"
            if engine["path"]
            else "unknown",
        ),
        (
            "Data",
            f"{meta['accounts']:,} rows in `account` (9 columns), one `note` table for writes; schema `{SCHEMA}` created and dropped by the script",
        ),
        (
            "Measurement",
            f"{meta['rounds']} rounds, segments of about {meta['segment_seconds']} s per (workload, arm), arm order rotated each round",
        ),
    ]
    if meta.get("quick"):
        stamp.append(
            ("Mode", "**--quick: a smoke run, the numbers are not meaningful**")
        )
    if absent:
        stamp.append(
            ("Not installed", ", ".join(absent) + " (optional or unused in this run)")
        )
    add("| | |")
    add("|---|---|")
    for k, v in stamp:
        add(f"| {k} | {v} |")
    add("")
    if compare:
        add(
            f"Noise check: the script was run twice. The column `Δ run 2` compares each row's median and CPU with a second "
            f"complete run ({compare['meta']['date_utc']}, same machine and settings); rows where either differs by more than "
            f"{NOISE_FLAG:.0%} are marked ⚠."
        )
        add("")

    add("## How to read the tables")
    add("")
    add(
        '- **median µs**: median wall-clock latency of one operation (one run of the workload, so "13 concurrent reads" is one operation), '
        "taken over the operations of a segment; the table shows the median over rounds. **p95 µs** is the 95th percentile of the same operations, median over rounds.\n"
        "- **CPU µs/op**: CPU time of the client process (user + system, every thread, `time.process_time()`) per operation, median over rounds. "
        "The PostgreSQL server is not in it.\n"
        "- **× best**: the arm's number divided by the smallest number in the table. The best arm per column is in bold.\n"
        "- **spread %**: relative standard deviation of the per-round medians. A difference between two arms smaller than the spread of either is not a result."
    )
    add("")

    # ---- result tables
    pg_rows: list[dict[str, Any]] = []
    first_count = [0, 0]
    for level in ("raw", "orm"):
        if level not in results:
            continue
        add(f"## {LEVEL_TITLE[level]}")
        add("")
        add("Arms in this level:")
        add("")
        for a in arms.values():
            if a["level"] == level:
                add(f"- **{a['label']}**: {a['blurb']}.")
        add("")

        def table(
            spec: dict[str, Any], mode: str, title: str, label: str, level: str = level
        ) -> None:
            cells = results[level].get(spec["key"], {})
            group = [
                (k, c) for k, c in cells.items() if arm_of(level, k)["mode"] == mode
            ]
            if not group:
                return
            best_med = min(c["med_us"] for _, c in group)
            best_cpu = min(c["cpu_us"] for _, c in group)
            head = (
                "| Arm | median µs | × best | p95 µs | CPU µs/op | × best | spread % |"
            )
            rule = "|---|---:|---:|---:|---:|---:|---:|"
            if cmp:
                head += " Δ run 2 (median / CPU) |"
                rule += "---:|"
            add(f"**{title}**")
            add("")
            add(head)
            add(rule)
            for key, c in group:
                row = (
                    f"| {arm_of(level, key)['label']} "
                    f"| {bold(fmt(c['med_us']), c['med_us'] == best_med)} | {c['med_us'] / best_med:.2f} "
                    f"| {fmt(c['p95_us'])} "
                    f"| {bold(fmt(c['cpu_us']), c['cpu_us'] == best_cpu)} | {c['cpu_us'] / best_cpu:.2f} "
                    f"| {c['spread_pct']:.1f} |"
                )
                if cmp:
                    other = cmp.get((level, spec["key"], key))
                    if other is None:
                        row += " n/a |"
                    else:
                        dm = difference(c["med_us"], other["med_us"])
                        dc = difference(c["cpu_us"], other["cpu_us"])
                        flag = dm > NOISE_FLAG or dc > NOISE_FLAG
                        row += f" {'⚠ ' if flag else ''}{dm:.1%} / {dc:.1%} |"
                        if flag:
                            flagged.append(
                                f"{label} ({title.lower() if title == HELD_TITLE else GROUP_TITLE[mode]}), {arm_of(level, key)['label']}: "
                                f"median {dm:.1%}, CPU {dc:.1%}"
                            )
                add(row)
            add("")
            for key, c in group:
                note = arm_of(level, key)["notes"].get(spec["key"])
                if note:
                    add(f"- {arm_of(level, key)['label']}: {note}.")
            for item in data["excluded"]:
                if (
                    item["level"] == level
                    and item["workload"] == spec["key"]
                    and arm_of_mode(arms, level, item["arm"]) == mode
                ):
                    add(
                        f"- {arm_of(level, item['arm'])['label']}: excluded from this workload ({item['reason']})."
                    )
            add("")
            # collect rows for the "not first" section
            for metric, name, spread_key in (
                ("med_us", "median", "spread_pct"),
                ("cpu_us", "CPU", "cpu_spread_pct"),
            ):
                pg = [
                    (k, c) for k, c in group if arm_of(level, k)["family"] == "pgflowrs"
                ]
                other = [
                    (k, c) for k, c in group if arm_of(level, k)["family"] != "pgflowrs"
                ]
                if not pg or not other:
                    continue
                best_other_key, best_other = min(other, key=lambda kc: kc[1][metric])
                best_pg_value = min(c[metric] for _, c in pg)
                first_count[1] += 1
                if best_pg_value <= best_other[metric]:
                    first_count[0] += 1
                for key, c in pg:
                    if best_other[metric] < c[metric]:
                        gap = c[metric] / best_other[metric] - 1
                        noisy = max(c[spread_key], best_other[spread_key]) / 100
                        pg_rows.append(
                            {
                                "level": level,
                                "workload": label,
                                "mode": mode,
                                "metric": name,
                                "pg": arm_of(level, key)["label"],
                                "pg_value": c[metric],
                                "other": arm_of(level, best_other_key)["label"],
                                "other_value": best_other[metric],
                                "ratio": c[metric] / best_other[metric],
                                "within_spread": gap <= noisy,
                                "best_pg": c[metric] == best_pg_value,
                                "held": bool(spec.get("parent")),
                            }
                        )

        for spec in data["specs"][level]:
            if spec.get("parent"):
                continue
            add(f"### {spec['title']}")
            add("")
            add(spec["desc"])
            add("")
            for mode in ("async", "sync"):
                table(
                    spec, mode, f"{GROUP_TITLE[mode].capitalize()} arms", spec["title"]
                )
            for child in data["specs"][level]:
                if child.get("parent") == spec["key"]:
                    table(child, "async", HELD_TITLE, spec["title"])

    # ---- skipped arms
    if data["skipped"] or data["excluded"]:
        add("## Arms that did not run")
        add("")
        seen: set[tuple[str, str, str]] = set()
        for s in data["skipped"]:
            ident = (s["label"], s["level"], s["reason"])
            if ident not in seen:
                seen.add(ident)
                add(f"- {s['label']} ({s['level']}): not run, {s['reason']}.")
        for e in data["excluded"]:
            lab = arms.get(f"{e['level']}:{e['arm']}", {}).get("label", e["arm"])
            add(f"- {lab}, workload `{e['workload']}`: excluded, {e['reason']}.")
        add("")

    # ---- where pgflowrs is not first
    add("## Where pgflowrs is not first")
    add("")
    add(
        "Generated from the tables above. A pgflowrs arm is listed when the fastest arm that is not pgflowrs (same workload, same "
        "kind of driver: asyncio or synchronous) beats it in the median latency or in client CPU. *Ratio* is the pgflowrs arm "
        "divided by the faster arm; *within spread* means the gap is no larger than the larger spread of the two arms, so this run "
        "cannot tell them apart. *Best pgflowrs arm* marks the fastest pgflowrs arm of that table."
    )
    add("")
    if first_count[1]:
        add(
            f"In {first_count[0]} of {first_count[1]} (table, metric) pairs where pgflowrs competes with another library, "
            "the fastest arm is a pgflowrs arm."
        )
        add("")
    if pg_rows:
        add(
            "| Level | Workload | Arms | Metric | pgflowrs arm | µs | Faster arm | µs | Ratio | Within spread | Best pgflowrs arm |"
        )
        add("|---|---|---|---|---|---:|---|---:|---:|---|---|")
        for r in pg_rows:
            add(
                f"| {r['level']} | {r['workload']} | {GROUP_TITLE[r['mode']] + (', connection held' if r.get('held') else '')} | {r['metric']} | {r['pg']} | {fmt(r['pg_value'])} "
                f"| {r['other']} | {fmt(r['other_value'])} | {r['ratio']:.2f}× | {'yes' if r['within_spread'] else 'no'} "
                f"| {'yes' if r['best_pg'] else 'no'} |"
            )
    else:
        add("No row: in every table the fastest arm is a pgflowrs arm.")
    add("")

    if compare:
        add("## Run-to-run noise")
        add("")
        add(
            f"Rows whose median or CPU differs by more than {NOISE_FLAG:.0%} between this run and the second run "
            "(difference = larger divided by smaller, minus one):"
        )
        add("")
        faster = total = 0
        for (lv, wl, ar), c in cmp.items():
            mine = results.get(lv, {}).get(wl, {}).get(ar)
            if mine:
                total += 1
                faster += c["med_us"] < mine["med_us"]
        add(
            f"In {faster} of {total} rows the second run's median is lower than this run's (a difference in one direction points to the machine's state, not to the arms)."
        )
        add("")
        if flagged:
            add("\n".join(f"- {f}" for f in flagged))
        else:
            add(f"- none above {NOISE_FLAG:.0%}")
        add("")

    add("## What is measured and what is not")
    add("")
    add(
        "- The latency is wall time of one operation as the calling code sees it: from the call to the decoded rows, entities or JSON bytes.\n"
        "- CPU is the client process only. The server runs in another process (here a container), so its CPU, and the kernel's work for the container's network, are not counted. "
        "A library that moves work to the server (a different protocol, fewer statements) gains there without paying for it in this column.\n"
        "- The server is on the same machine, reached over the local Docker network. A real network adds the same round-trip time to every arm, so absolute differences stay and ratios shrink; "
        "the arms that save round trips (pipelines, no `BEGIN`/`ROLLBACK`) gain more on a real network than here.\n"
        "- The data set is small and stays in PostgreSQL's cache and in the statement caches of the clients: this measures the cost of the client library, not the cost of reading from disk.\n"
        "- One machine, one PostgreSQL configuration, one run. Numbers from another machine will differ; the ratios are the part to compare, and only where they are larger than the spread.\n"
        "- Writes run against a server whose `fsync` and `synchronous_commit` are shown in the run table; with `fsync=off` a commit costs far less than it does on a durable server.\n"
        "- In the pool-per-operation tables every asyncio arm takes a connection from its pool for each operation. asyncpg's pool resets the connection on every release "
        "(about 75 µs per operation in a separate probe). pgflowrs' pool does not reset or roll back on release: a lease that ends inside a transaction hands the open transaction to "
        "the next caller, and reads on an autocommit connection need nothing. The pool-per-operation tables therefore compare two different pool contracts as well as two drivers; "
        'the tables titled "connection held across operations" use one connection for every operation and isolate the driver.\n'
        "- Each arm uses its library the way its own documentation shows it, with default settings except where the arm's description says otherwise. "
        "Statements are prepared by each driver's own caching rule (asyncpg and pgflowrs prepare at the first use; psycopg 3 after five uses; psycopg2 sends text).\n"
        "- Every arm's answer to every workload is checked against an independent library's answer before timing (same rows, same Python values); an arm that differs is excluded and listed above.\n"
        "- The JSON workload compares an engine that renders JSON from the wire cells with libraries that return Python objects and encode them with the standard `json` module; "
        "the faster JSON libraries (`orjson` and others) are not used, and would narrow the gap.\n"
        "- pgflowrs uses the optional `meteorjson` package for some encoding paths when it is installed; "
        + (
            "it was not installed for this run."
            if not libs.get("meteorjson")
            else f"it was installed for this run ({libs['meteorjson']})."
        )
        + "\n- `FastAsyncSession` and `Orm` read through their own connection pool, so a process that uses them can hold more connections than the SQLAlchemy engine's pool size."
    )
    add("")

    add("## How to reproduce")
    add("")
    add("Any PostgreSQL 14 or later works. For a throwaway server:")
    add("")
    add("```sh")
    add(
        "docker run -d --name pgf-bench -e POSTGRES_PASSWORD=bench -p 5433:5432 postgres:17"
    )
    add("docker exec pgf-bench psql -U postgres -c 'CREATE DATABASE pgf_bench'")
    add("```")
    add("")
    add(
        "Build the engine, create an environment with the libraries, and run the script from the repository root:"
    )
    add("")
    add("```sh")
    add("(cd engine && cargo build --release)")
    add('export PGFLOWRS_LIB="$PWD/engine/target/release/libsqlahydrate.so"')
    add("uv venv .venv-bench && . .venv-bench/bin/activate")
    add(
        'uv pip install ./pgflowrs asyncpg "psycopg[binary,pool]" psycopg2-binary "sqlalchemy>=2.0,<2.1" greenlet uvloop'
    )
    add(
        "python tools/bench_docs.py --dsn postgresql://postgres:bench@127.0.0.1:5433/pgf_bench \\"
    )
    add("    --out docs/benchmarks.md --json results.json")
    add("```")
    add("")
    add(
        "`--quick` is a smoke run (a few seconds, numbers not meaningful), `--only raw` or `--only orm` runs one level, `--rounds N` sets the number of rounds. "
        "On a shared machine run it on a quiet one and pin it to a few CPUs (`taskset -c 20-23 python tools/bench_docs.py ...`); "
        "the page records the pinning it was run with. The script creates the schema `bench_docs`, seeds it, and drops it at the end; it touches nothing else. "
        "An arm whose library is not installed is skipped and listed on the page. "
        "To check the noise of your machine, run it twice with `--json a.json` and `--json b.json`, then "
        "`python tools/bench_docs.py --render a.json --compare b.json --out docs/benchmarks.md`."
    )
    add("")
    return "\n".join(lines)


def arm_of_mode(arms: dict[str, Any], level: str, key: str) -> str:
    return arms.get(f"{level}:{key}", {}).get("mode", "")


# --------------------------------------------------------------------------- compare report


def compare_report(data: dict[str, Any], other: dict[str, Any]) -> str:
    cmp = index_compare(other)
    out = [
        "level | workload | arm | median run1 us | median run2 us | median diff | CPU diff"
    ]
    for level, workloads in data["results"].items():
        for workload, cells in workloads.items():
            for arm, c in cells.items():
                o = cmp.get((level, workload, arm))
                if o is None:
                    continue
                out.append(
                    f"{level} | {workload} | {arm} | {c['med_us']:.1f} | {o['med_us']:.1f} | "
                    f"{difference(c['med_us'], o['med_us']):.1%} | {difference(c['cpu_us'], o['cpu_us']):.1%}"
                )
    return "\n".join(out)


# --------------------------------------------------------------------------- cli


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--dsn",
        help="postgresql://user:pass@host:port/dbname (the script creates and drops schema bench_docs)",
    )
    parser.add_argument("--out", help="write the Markdown page here (default: stdout)")
    parser.add_argument(
        "--json", metavar="PATH", help="also write the raw results as JSON"
    )
    parser.add_argument(
        "--rounds", type=int, default=15, help="interleaved rounds (default 15)"
    )
    parser.add_argument(
        "--segment-seconds",
        type=float,
        default=0.25,
        help="target length of one (workload, arm) segment",
    )
    parser.add_argument("--only", choices=("raw", "orm"), help="run one level only")
    parser.add_argument(
        "--quick", action="store_true", help="smoke run: 2 rounds of short segments"
    )
    parser.add_argument(
        "--no-uvloop", action="store_true", help="use the default asyncio loop"
    )
    parser.add_argument(
        "--keep-schema",
        action="store_true",
        help="do not drop schema bench_docs at the end",
    )
    parser.add_argument(
        "--server-note",
        help="where PostgreSQL runs, for the page (e.g. 'Docker container, loopback')",
    )
    parser.add_argument(
        "--render",
        metavar="JSON",
        help="write the page from a saved run; no database needed",
    )
    parser.add_argument(
        "--compare",
        metavar="JSON",
        help="a second run (--json output) to add run-to-run differences",
    )
    args = parser.parse_args()

    compare = json.loads(Path(args.compare).read_text()) if args.compare else None
    if args.render:
        data = json.loads(Path(args.render).read_text())
    else:
        if not args.dsn:
            parser.error("--dsn is required (or --render results.json)")
        if args.rounds < 2 and not args.quick:
            parser.error("--rounds must be at least 2")
        uv = None if args.no_uvloop else need("uvloop")
        if not args.no_uvloop and uv is None:
            import uvloop

            data = uvloop.run(run(args))
        else:
            data = asyncio.run(run(args))
        if args.json:
            Path(args.json).write_text(json.dumps(data, indent=1))
    page = render(data, compare, args.render)
    if compare:
        print(compare_report(data, compare), file=sys.stderr)
    if args.out:
        Path(args.out).write_text(page)
        print(f"wrote {args.out}", file=sys.stderr)
    else:
        print(page)


if __name__ == "__main__":
    main()
