"""Test fixtures: one PostgreSQL database, one connection per test module.

The DSN comes from PGFLOWRS_TEST_DSN, else the campaign's local database.
Tests that need a clean schema create and drop their own tables.

With ``PGFLOWRS_TEST_ISOLATE=1`` every test process works in a database of its
own (``<db>_w<pid>``, created on first use, dropped at exit) and starts each
pytest session on an empty ``public`` schema. Parallel mutation-testing workers
need it: the suites create fixed-named tables, and a mutant that dies mid-test
would otherwise leave tables behind that fail the next mutant for the wrong
reason.
"""

from __future__ import annotations

import atexit
import os
import pathlib
import sys
import urllib.parse

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "src"))

_BASE_DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")
_ISOLATE = os.environ.get("PGFLOWRS_TEST_ISOLATE", "") == "1"


def _with_database(dsn: str, database: str) -> str:
    parts = urllib.parse.urlsplit(dsn)
    return urllib.parse.urlunsplit(parts._replace(path="/" + database))


def _admin(dsn: str, sql: str) -> None:
    """Run one autocommit statement through psycopg2, which the code under
    test (and therefore a mutant) cannot break."""
    import psycopg2

    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        conn.cursor().execute(sql)
    finally:
        conn.close()


def _drop_stale_workers(base: str) -> None:
    """Drop ``<base>_w<pid>`` databases of processes that are gone: muta kills its
    workers, which then never run their atexit hook."""
    import psycopg2

    admin = _with_database(_BASE_DSN, "postgres")
    conn = psycopg2.connect(admin)
    conn.autocommit = True
    try:
        cur = conn.cursor()
        cur.execute("SELECT datname FROM pg_database WHERE datname LIKE %s", (base.replace("_", r"\_") + r"\_w%",))
        for (name,) in cur.fetchall():
            pid = name.rpartition("_w")[2]
            if not pid.isdigit():
                continue
            try:
                os.kill(int(pid), 0)
            except ProcessLookupError:
                cur.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            except PermissionError:
                pass
    finally:
        conn.close()


def _isolated_dsn() -> str:
    key = f"PGFLOWRS_TEST_ISOLATED_DSN_{os.getpid()}"
    dsn = os.environ.get(key)
    if dsn is None:
        base = urllib.parse.urlsplit(_BASE_DSN).path.lstrip("/") or "postgres"
        name = f"{base}_w{os.getpid()}"
        _drop_stale_workers(base)
        _admin(_with_database(_BASE_DSN, "postgres"), f'DROP DATABASE IF EXISTS "{name}"')
        _admin(_with_database(_BASE_DSN, "postgres"), f'CREATE DATABASE "{name}"')
        dsn = os.environ[key] = _with_database(_BASE_DSN, name)

        def drop() -> None:
            try:
                _admin(
                    _with_database(_BASE_DSN, "postgres"),
                    f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)',
                )
            except Exception:  # noqa: BLE001 - best effort at interpreter exit
                pass

        atexit.register(drop)
    return dsn


DSN = _isolated_dsn() if _ISOLATE else _BASE_DSN


@pytest.fixture(scope="session", autouse=True)
def _clean_schema():
    if _ISOLATE:
        _admin(DSN, "DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    yield


@pytest.fixture(scope="session")
def dsn() -> str:
    return DSN


@pytest.fixture()
def conn(dsn: str):
    """A fresh DBAPI connection; closed after the test."""
    from pgflowrs import dbapi

    c = dbapi.connect(dsn)
    try:
        yield c
    finally:
        c.close()
