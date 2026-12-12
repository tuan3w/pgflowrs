"""Regressions of bugs the QA suites found, which need a live server.

Each test fails on the code before its fix (see tests/README.md, "Bugs found").
Bugs that are checked against asyncpg live in ``test_differential``, those that
need a hostile network in ``test_chaos``, and the pure ones in ``test_properties``.
"""

from __future__ import annotations

import os
import urllib.parse

import pytest

import qa_support
from pgflowrs import asyncapi, dbapi

psycopg2 = pytest.importorskip("psycopg2")

ROLE = f"qa_role{os.getpid()}@x/y?z#%:w"  # roles are cluster-wide: one per process


@pytest.fixture()
def role(dsn: str):
    """A role whose name (and password) hold every character a URL treats as syntax."""
    admin = psycopg2.connect(dsn)
    admin.autocommit = True
    cur = admin.cursor()
    cur.execute(f'DROP ROLE IF EXISTS "{ROLE}"')
    cur.execute(f"CREATE ROLE \"{ROLE}\" LOGIN PASSWORD 'p@ss/w?#%:x'")
    try:
        yield ROLE, "p@ss/w?#%:x"
    finally:
        cur.execute(f'DROP ROLE IF EXISTS "{ROLE}"')
        admin.close()


def _host_port(dsn: str) -> dict[str, object]:
    parts = urllib.parse.urlsplit(dsn)
    return {
        "host": parts.hostname,
        "port": parts.port,
        "database": parts.path.lstrip("/"),
    }


def test_sync_connect_with_url_syntax_in_user_and_password(dsn: str, role) -> None:
    """user=/password= were spliced into the URL unescaped, so 'a@b/c' broke it."""
    user, password = role
    conn = dbapi.connect(user=user, password=password, **_host_port(dsn))
    try:
        cur = conn.cursor()
        cur.execute("SELECT current_user")
        assert cur.fetchone()[0] == user
    finally:
        conn.close()


def test_async_connect_with_url_syntax_in_user_and_password(dsn: str, role) -> None:
    user, password = role

    async def go() -> str:
        conn = await asyncapi.connect(user=user, password=password, **_host_port(dsn))
        try:
            cur = conn.cursor()
            await cur.execute("SELECT current_user")
            return (await cur.fetchone())[0]
        finally:
            await conn.close()

    assert qa_support.run(go()) == user


def test_password_without_user_keeps_the_user_of_the_url(dsn: str, role) -> None:
    """password= alone was appended to the URL's whole userinfo ('u:p:new')."""
    user, password = role
    quoted = urllib.parse.quote(user, safe="")
    parts = urllib.parse.urlsplit(dsn)
    target = f"postgresql://{quoted}:old@{parts.hostname}:{parts.port}{parts.path}"
    conn = dbapi.connect(target, password=password)
    try:
        cur = conn.cursor()
        cur.execute("SELECT current_user")
        assert cur.fetchone()[0] == user
    finally:
        conn.close()


@pytest.mark.parametrize("literal", ["a%", "50%", "%b%"])
def test_percent_in_a_quoted_literal_of_a_sqlalchemy_text(dsn: str, literal: str) -> None:
    """SQLAlchemy's text() doubles every % for a pyformat driver ('a%' -> 'a%%'); the
    driver unescapes it as psycopg2 does. It used to return 'a%%'."""
    sa = pytest.importorskip("sqlalchemy")
    from pgflowrs import sqlalchemy_pgflowrs  # noqa: F401  (registers the dialect)

    engine = sa.create_engine(dsn.replace("postgresql://", "postgresql+pgflowrs://", 1))
    try:
        with engine.connect() as conn:
            got = conn.execute(sa.text(f"SELECT '{literal}'")).scalar()
    finally:
        engine.dispose()
    assert got == literal
