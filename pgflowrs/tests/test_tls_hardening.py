"""Guards of the TLS support that must not be removable without a test failing.

Each section pins one behaviour of the hardening of 0.7.1:

1. the connection string is read ONCE, with tokio-postgres' reading (a ``?`` in a password, a ``#``
   in a database name, an encoded or upper-case key can hide ``sslmode`` from a reader that
   splits the string differently: the driver and the engine must see the same thing),
2. ``sslrootcert`` (verify-ca needs one; an empty, missing, unreadable or garbage file is an error
   before a socket is opened; ``system`` and verify-full use the system trust store),
3. the precedence of keyword arguments and the DSN, and the contradictions that are errors,
4. the facades (``Orm``, ``FastDB``, ``FastAsyncSession``, ``prepare``) that open their own
   connections refuse an engine whose connection they cannot see,
5. the next server of a list is tried after a TLS failure,
6. the engine never writes to the socket of an encrypted connection,
7. a connection has a time limit even without ``connect_timeout``,
8. the parameters the driver cannot honour are refused before a socket is opened,
9. the key password is never printed, logged or prompted for,
10. the CRL check covers the whole chain,
11. a negotiation answer followed by more bytes is an injection and fails,
12. the host forms ``verify-full`` checks (IPv6, trailing dot, case, IDN).

The TLS proxy and the PKI are those of ``test_tls.py`` (``tls_support``); a ``Listener`` that records
what reaches a socket proves that nothing was opened.
"""

from __future__ import annotations

import asyncio
import logging
import os
import pathlib
import socket
import ssl
import subprocess
import sys
import time
from urllib.parse import quote, urlencode, urlsplit

import pytest

sa = pytest.importorskip("sqlalchemy")
psycopg2 = pytest.importorskip("psycopg2")

import qa_support
import tls_support
from hypothesis import example, given, settings
from hypothesis import strategies as st
from psycopg2 import sql as pgsql
from sqlalchemy import Integer, create_engine, event, select, text
from sqlalchemy import exc as sa_exc
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

import pgflowrs
from pgflowrs import _tls, asyncapi, dbapi, sqlalchemy_pgflowrs
from pgflowrs.fast import FastDB
from pgflowrs.orm import Orm
from pgflowrs.prepared import prepare
from pgflowrs.session import FastAsyncSession, close_fast

pytestmark = pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="the TLS proxy of the tests needs StreamWriter.start_tls (3.11)",
)

SYNC_ONLY = "TLS is supported by the asyncio driver only"
IDENTITY = "SELECT current_user, current_database()"


# -- fixtures -------------------------------------------------------------------------------------


def unavailable(reason: str) -> None:
    """Skip, or fail where ``PGFLOWRS_TLS_REQUIRE=1`` (CI): the tests must not go quiet there."""
    if os.environ.get("PGFLOWRS_TLS_REQUIRE") == "1":
        pytest.fail(reason)
    pytest.skip(reason)


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    try:
        return tls_support.build_pki(tmp_path_factory.mktemp("pki"))
    except tls_support.OpensslMissing as error:
        unavailable(str(error))


@pytest.fixture(params=["asyncio", "uvloop"])
def arun(request):
    """``arun(coro)``: the coroutine on a new event loop of the kind, under a timeout."""
    kind = request.param
    if kind == "uvloop":
        pytest.importorskip("uvloop")

    def go(coro, timeout: float = 90.0):
        loop = qa_support.make_loop(kind)
        try:
            return loop.run_until_complete(asyncio.wait_for(coro, timeout))
        finally:
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()

    go.kind = kind
    return go


@pytest.fixture()
def proxy(pki, dsn):
    """``proxy(**options)``: a started ``TLSProxy`` in front of the test database."""
    started: list[tls_support.TLSProxy] = []

    def make(**options) -> tls_support.TLSProxy:
        server = tls_support.TLSProxy(
            pki, tls_support.upstream_of(dsn), **options
        ).start()
        started.append(server)
        return server

    yield make
    for server in started:
        server.stop()


@pytest.fixture()
def listener():
    server = tls_support.Listener()
    try:
        yield server
    finally:
        server.close()


class Base(DeclarativeBase):
    pass


class Item(Base):
    __tablename__ = "pgf071_sec_item"
    id = mapped_column(Integer, primary_key=True)


class Hard:
    """Roles and databases whose names and passwords hold every character a connection string
    gives a meaning to. The server asks for a password (``scram-sha-256``) for a connection
    that reaches it from outside, so a wrong password is rejected: the password a connection
    presents is the one the string was read as."""

    def __init__(self, dsn: str) -> None:
        tag = f"_{os.getpid()}"  # roles are cluster-wide: processes must not share them
        self.APP = (f"pgf071_app{tag}", "p?w")
        self.WILD = (f"pgf071_us?er#@:/{tag}", "p?w#@/%:&=+ x")
        self.UNI = (f"pgf071_ünï€ü{tag}", "pä§€ü?#@ ü")
        self.DATABASES = {
            "app": f"pgf_071_app{tag}",
            "hash": f"pgf_071_app{tag}#x",
            "wild": f"pgf_071_sp?c#@:/%&=+ x{tag}",
            "uni": f"pgf_071_ünï€ü{tag}",
        }
        parts = urlsplit(dsn)
        self.host = parts.hostname or "127.0.0.1"
        self.port = parts.port or 5432
        self._admin = {
            "host": self.host,
            "port": self.port,
            "user": parts.username,
            "password": parts.password,
        }
        self.dsn = dsn

    def admin(self, database: str | None = None):
        conn = psycopg2.connect(
            dbname=database or urlsplit(self.dsn).path.lstrip("/"), **self._admin
        )
        conn.autocommit = True
        return conn

    def create(self) -> None:
        self.drop()
        conn = self.admin()
        try:
            cur = conn.cursor()
            for user, password in (self.APP, self.WILD, self.UNI):
                cur.execute(
                    pgsql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                        pgsql.Identifier(user), pgsql.Literal(password)
                    )
                )
            for name in self.DATABASES.values():
                cur.execute(
                    pgsql.SQL("CREATE DATABASE {}").format(pgsql.Identifier(name))
                )
        finally:
            conn.close()
        for name in (self.DATABASES["app"], self.DATABASES["hash"]):
            conn = self.admin(name)
            try:
                cur = conn.cursor()
                cur.execute("CREATE TABLE pgf071_sec_item (id integer PRIMARY KEY)")
                cur.execute("GRANT SELECT ON pgf071_sec_item TO PUBLIC")
            finally:
                conn.close()

    def drop(self) -> None:
        conn = self.admin()
        try:
            cur = conn.cursor()
            for name in self.DATABASES.values():
                cur.execute(
                    pgsql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                        pgsql.Identifier(name)
                    )
                )
            for user, _ in (self.APP, self.WILD, self.UNI):
                cur.execute(
                    pgsql.SQL("DROP ROLE IF EXISTS {}").format(pgsql.Identifier(user))
                )
        finally:
            conn.close()


@pytest.fixture(scope="module")
def hard(dsn):
    roles = Hard(dsn)
    roles.create()
    try:
        yield roles
    finally:
        roles.drop()


# -- helpers --------------------------------------------------------------------------------------


def _async_url(url: str) -> str:
    return url.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def _sync_url(url: str) -> str:
    return url.replace("postgresql://", "postgresql+pgflowrs://", 1)


def _chain(error: BaseException | None):
    """``error`` and what it wraps (SQLAlchemy's ``orig``, ``raise ... from``, the context)."""
    seen: list[BaseException] = []
    while error is not None and not any(error is each for each in seen):
        seen.append(error)
        yield error
        error = getattr(error, "orig", None) or error.__cause__ or error.__context__


def _inner(error: BaseException, kind: type) -> BaseException | None:
    return next((each for each in _chain(error) if isinstance(each, kind)), None)


def _text_of(error: BaseException) -> str:
    return " | ".join(str(each) for each in _chain(error))


def _rendered(error: BaseException) -> str:
    """Everything an error says of itself: ``str``, ``repr`` and ``args`` of it and of every
    error of its ``__cause__`` / ``__context__`` chain. Never a formatted traceback: that prints
    the source lines of the code that raised, the test's own among them."""
    return "".join(f"{each!s}\n{each!r}\n{each.args!r}\n" for each in _chain(error))


async def identity(conn) -> tuple[str, str]:
    cur = conn.cursor()
    await cur.execute(IDENTITY)
    return tuple((await cur.fetchall())[0])


async def one(conn, sql: str = "SELECT 1", params=()):
    cur = conn.cursor()
    await cur.execute(sql, params)
    return (await cur.fetchall())[0][0]


def _encrypted(server: tls_support.TLSProxy) -> None:
    assert server.ssl_requests >= 1 and len(server.versions) == server.ssl_requests
    assert all(version in ("TLSv1.2", "TLSv1.3") for version in server.versions)
    assert b"user\x00" in server.plain_c2s  # the startup arrived inside the session


async def via_connect(url: str, **kwargs):
    conn = await asyncapi.connect(url, **kwargs)
    try:
        return await identity(conn)
    finally:
        await conn.close()


async def via_create_pool(url: str, **kwargs):
    pool = asyncapi.create_pool(url, max_size=1, **kwargs)
    try:
        async with pool.acquire() as conn:
            return await identity(conn)
    finally:
        await pool.close()


async def via_pool(url: str, **kwargs):
    pool = asyncapi.Pool(url, max_size=1, **kwargs)
    try:
        async with pool.acquire() as conn:
            return await identity(conn)
    finally:
        await pool.close()


async def via_engine(url, **kwargs):
    engine = create_async_engine(
        _async_url(url) if isinstance(url, str) else url, **kwargs
    )
    try:
        async with engine.connect() as conn:
            return tuple((await conn.execute(text(IDENTITY))).one())
    finally:
        await engine.dispose()


async def via_orm(url: str, **kwargs):
    engine = create_async_engine(_async_url(url), **kwargs)
    orm = Orm(engine)
    try:
        assert await orm.count(Item) == 0
        return
    finally:
        await orm.close()
        await engine.dispose()


ASYNC_ENTRIES = {
    "asyncio.connect": via_connect,
    "asyncio.create_pool": via_create_pool,
    "asyncio.Pool": via_pool,
    "sqlalchemy async url": via_engine,
    "Orm url": via_orm,
}


def _sa_sync(url: str) -> None:
    engine = create_engine(_sync_url(url))
    try:
        with engine.connect() as conn:
            assert conn.execute(text("SELECT 1")).scalar() == 1
    finally:
        engine.dispose()


SYNC_ENTRIES = {
    "dbapi.connect": lambda url: dbapi.connect(url).close(),
    "Batch": lambda url: pgflowrs.Batch(url).close(),
    "sqlalchemy sync url": _sa_sync,
}


# -- 1. the connection string is read once ------------------------------------------------------------

# Strings in which a reader that splits at the first ``?`` or ``#`` (urllib, most URL libraries) does
# not see ``sslmode``, whereas the engine (tokio-postgres' parser) does: the password of the first
# one ends at the first ``@``, not at the ``?``, the database of the second is ``app#x``, the key of
# the third is ``sslmode`` once decoded.
TRIGGERS = {
    "? in the password": "postgresql://app:p?w@{hp}/app?sslmode=require",
    "# in the database": "postgresql://u@{hp}/app#x?sslmode=require",
    "encoded key": "postgresql://u:p@{hp}/app?%73slmode=require",
    "? in the password, verify-full": "postgresql://app:p?w@{hp}/app?sslmode=verify-full",
    "# in the database, verify-full": "postgresql://u@{hp}/app#x?sslmode=verify-full",
    "encoded key, verify-full": "postgresql://u:p@{hp}/app?%73slmode=verify-full",
    "after another parameter": "postgresql://app:p?w@{hp}/app?application_name=a%3Fb&sslmode=require",
    "encoded value": "postgresql://u:p@{hp}/app?sslmode=%72equire",
}


@pytest.mark.parametrize("entry", SYNC_ENTRIES)
@pytest.mark.parametrize("trigger", TRIGGERS)
def test_a_tls_request_hidden_from_a_splitting_reader_is_refused_by_the_synchronous_driver(
    listener, entry, trigger
) -> None:
    url = TRIGGERS[trigger].format(hp=f"127.0.0.1:{listener.port}")
    with pytest.raises(Exception) as caught:
        SYNC_ENTRIES[entry](url)
    error = _inner(caught.value, dbapi.TLSNotSupportedError)
    assert error is not None, repr(caught.value)
    assert SYNC_ONLY in str(error)
    assert listener.connections() == 0, "a socket was opened for a TLS request"


UPPERCASE = [
    "postgresql://u:p@{hp}/app?SSLMODE=require",
    "postgresql://app:p?w@{hp}/app?SSLMODE=verify-full",
    "postgresql://u@{hp}/app#x?SSLMODE=require",
    "postgresql://u:p@{hp}/app?SslMode=require",
]


@pytest.mark.parametrize("url", UPPERCASE)
@pytest.mark.parametrize("entry", [*SYNC_ENTRIES, *ASYNC_ENTRIES])
def test_an_upper_case_or_unknown_ssl_key_is_refused_by_every_entry_point_before_a_socket(
    listener, arun, entry, url
) -> None:
    """libpq and the engine would ignore (or reject) ``SSLMODE``: a driver that did too would connect
    in clear where the string asks for TLS. A key that starts with ``ssl`` and is not one we know
    is an error."""
    url = url.format(hp=f"127.0.0.1:{listener.port}")
    with pytest.raises(Exception) as caught:
        if entry in SYNC_ENTRIES:
            SYNC_ENTRIES[entry](url)
        else:
            arun(ASYNC_ENTRIES[entry](url), timeout=30)
    error = _inner(caught.value, dbapi.OperationalError)
    assert error is not None and "unknown TLS parameter" in str(error), repr(
        caught.value
    )
    assert listener.connections() == 0


@pytest.mark.parametrize("key", ["SSLMODE", "SslRootCert", "ssl_mode", "sslrequire"])
def test_an_unknown_ssl_keyword_argument_is_refused_before_a_socket_is_opened(
    arun, listener, key
) -> None:
    base = _listener_url(listener)
    for call in (
        lambda: arun(via_connect(base, **{key: "require"}), timeout=30),
        lambda: asyncapi.create_pool(base, **{key: "require"}),
        lambda: dbapi.connect(base, **{key: "require"}),
    ):
        with pytest.raises(dbapi.OperationalError, match="unknown TLS parameter"):
            call()
    assert listener.connections() == 0


def _hidden_url(hard: Hard, port: int, pki, trigger: str) -> str:
    user, password = hard.APP
    db = hard.DATABASES["hash" if "#" in trigger else "app"]
    query = {
        "encoded key": "%73slmode=require",
        "encoded value": "sslmode=%72equire",
        "after another parameter": "application_name=a%3Fb&sslmode=require",
    }.get(
        trigger,
        "sslmode=verify-full" if "verify-full" in trigger else "sslmode=require",
    )
    if "verify-full" in trigger:
        query += f"&sslrootcert={pki.ca}"
    return f"postgresql://{user}:{password}@localhost:{port}/{db}?{query}"


ASYNC_TRIGGERS = [
    name for name in TRIGGERS if name not in ("encoded key, verify-full",)
]


@pytest.mark.parametrize("entry", ASYNC_ENTRIES)
@pytest.mark.parametrize("trigger", ASYNC_TRIGGERS)
def test_a_tls_request_hidden_from_a_splitting_reader_is_honoured_by_the_asyncio_driver(
    arun, proxy, pki, hard, entry, trigger
) -> None:
    """The same strings against the proxy: the connection IS encrypted, as the engine, which reads
    the same string, would have it."""
    server = proxy()
    url = _hidden_url(hard, server.port, pki, trigger)
    result = arun(ASYNC_ENTRIES[entry](url))
    if result is not None:
        assert result == (
            hard.APP[0],
            hard.DATABASES["hash" if "#" in trigger else "app"],
        )
    assert server.accepted >= 1
    _encrypted(server)


@pytest.mark.parametrize("entry", ASYNC_ENTRIES)
@pytest.mark.parametrize("trigger", ASYNC_TRIGGERS)
def test_a_server_that_cannot_do_tls_gets_no_startup_message_for_a_hidden_tls_request(
    arun, proxy, pki, hard, entry, trigger
) -> None:
    """Nothing in clear follows the ``SSLRequest`` the server answered ``N`` to: no user name, no
    password."""
    server = proxy(answer="N")
    url = _hidden_url(hard, server.port, pki, trigger)
    with pytest.raises(Exception) as caught:
        arun(ASYNC_ENTRIES[entry](url), timeout=30)
    error = _inner(caught.value, dbapi.TLSError)
    assert error is not None, repr(caught.value)
    assert "does not support SSL, but SSL was required" in str(error)
    assert server.ssl_requests >= 1 and server.versions == []
    assert bytes(server.plain_c2s) == b"", "something was sent in clear"


def test_a_hidden_tls_request_is_honoured_when_given_as_a_dsn_keyword_form(
    arun, proxy, pki, hard
) -> None:
    server = proxy()
    user, password = hard.APP
    dsn = (
        f"host=localhost port={server.port} user={user} password='{password}' "
        f"dbname={hard.DATABASES['app']} sslmode=require"
    )
    assert arun(via_connect(dsn)) == (user, hard.DATABASES["app"])
    _encrypted(server)


# the reading of the string, as properties ---------------------------------------------------------------

SYNTAX = "?#@:/%&=+ "
_CHARS = st.one_of(
    st.sampled_from(SYNTAX),
    st.characters(min_codepoint=0x21, max_codepoint=0x7E),
    st.characters(
        min_codepoint=0xA1, max_codepoint=0x2FFF, exclude_categories=("Cs", "Cc")
    ),
)
_TEXT = st.text(_CHARS, max_size=12)
_NAME = st.text(_CHARS, min_size=1, max_size=12)
_HOST = st.from_regex(r"[a-z][a-z0-9.-]{0,10}", fullmatch=True)
_PORT = st.none() | st.from_regex(r"[0-9]{1,5}", fullmatch=True)
_SLICE = {"max_examples": 40}


@st.composite
def _parts(draw):
    parts = dbapi._Parts()
    parts.user = draw(st.none() | _TEXT)
    parts.password = draw(st.none() | _TEXT) if parts.user is not None else None
    if draw(st.booleans()):
        parts.hosts = [(draw(_NAME), draw(_PORT))]
    else:
        parts.hosts = [
            (draw(_NAME), draw(st.from_regex(r"[0-9]{1,5}", fullmatch=True)))
            for _ in range(draw(st.integers(0, 3)))
        ]
    parts.dbname = draw(st.none() | _NAME)
    parts.params = draw(st.lists(st.tuples(_NAME, _TEXT), max_size=4))
    return parts


def _as_tuple(parts) -> tuple:
    return (parts.user, parts.password, parts.hosts, parts.dbname, parts.params)


@settings(**_SLICE)
@given(parts=_parts())
@example(parts=dbapi._parse_dsn("postgresql://u:p%3Fw@h:1/d%23x?sslmode=require"))
def test_the_dsn_the_driver_renders_is_read_back_as_the_parts_it_was_rendered_from(
    parts,
) -> None:
    rendered = dbapi._render_dsn(parts)
    assert _as_tuple(dbapi._parse_dsn(rendered)) == _as_tuple(parts)


class _Undecodable(Exception):
    """The reference's reading is an error (``percent_decode(...).decode_utf8()`` failed)."""


class _LenientPassword(Exception):
    """tokio-postgres takes a password's bytes as they are; the driver wants UTF-8."""


def _reference_decode(piece: str, *, password: bool = False) -> str:
    """``percent_encoding::percent_decode``: ``%XY`` with two hex digits is the byte, anything
    else is kept; no ``+`` handling. The result must be UTF-8 (a password's need not)."""
    out = bytearray()
    raw = piece.encode()
    i = 0
    while i < len(raw):
        triple = raw[i + 1 : i + 3]
        if raw[i : i + 1] == b"%" and len(triple) == 2 and _is_hex(triple):
            out.append(int(triple, 16))
            i += 3
        else:
            out.append(raw[i])
            i += 1
    try:
        return out.decode()
    except UnicodeDecodeError:
        raise (_LenientPassword if password else _Undecodable) from None


def _is_hex(triple: bytes) -> bool:
    return all(chr(byte) in "0123456789abcdefABCDEF" for byte in triple)


def _reference_parse(url: str) -> tuple:
    """tokio-postgres 0.7's ``UrlParser`` (``config.rs``), written down again from its source:
    credentials end at the first ``@`` (user, then ``:`` and the password), the host list at
    the first ``/`` or ``?``, the database at the next ``?``, the parameters are ``key=value``
    pairs split on ``&``, the key at the first ``=``."""
    rest = url.removeprefix("postgresql://")
    user = password = dbname = None
    hosts: list[tuple[str, str | None]] = []
    params: list[tuple[str, str]] = []
    if "@" in rest:
        credentials, _, rest = rest.partition("@")
        name, colon, secret = credentials.partition(":")
        user = _reference_decode(name)
        if colon:
            password = _reference_decode(secret, password=True)
    stop = min(
        (i for i in (rest.find("/"), rest.find("?")) if i >= 0), default=len(rest)
    )
    authority, rest = rest[:stop], rest[stop:]
    for chunk in authority.split(",") if authority else []:
        name, colon, port = chunk.partition(":")
        hosts.append(
            (_reference_decode(name), _reference_decode(port) if colon else None)
        )
    if rest.startswith("/"):
        path, _, query = rest[1:].partition("?")
        rest = "?" + query if "?" in rest[1:] else ""
        if path:
            dbname = _reference_decode(path)
    if rest.startswith("?"):
        rest = rest[1:]
        while rest:
            if "=" not in rest:
                raise _Undecodable("unterminated parameter")
            key, _, rest = rest.partition("=")
            value, _, rest = rest.partition("&")
            params.append((_reference_decode(key), _reference_decode(value)))
    return (user, password, hosts, dbname, params)


def _raw_url(user, password, host, port, dbname, query) -> str:
    """A URL concatenated from RAW (unencoded) components, as a careless caller writes it."""
    url = "postgresql://"
    if user is not None:
        url += user + (f":{password}" if password is not None else "") + "@"
    url += host + (f":{port}" if port is not None else "")
    if dbname is not None:
        url += "/" + dbname
    if query:
        url += "?" + "&".join(f"{key}={value}" for key, value in query)
    return url


def _checked_against_the_reference(url: str) -> tuple | None:
    """The driver's reading of ``url`` equals the reference's (or both refuse it)."""
    try:
        expected = _reference_parse(url)
    except _Undecodable:
        with pytest.raises(dbapi.OperationalError):
            dbapi._parse_dsn(url)
        return None
    except _LenientPassword:
        return None  # the driver is stricter: a password must be UTF-8
    assert _as_tuple(dbapi._parse_dsn(url)) == expected
    return expected


@settings(**_SLICE)
@given(
    user=st.none() | _TEXT,
    password=st.none() | _TEXT,
    host=_HOST,
    port=_PORT,
    dbname=st.none() | _TEXT,
    query=st.lists(st.tuples(_NAME, _TEXT), max_size=4),
)
@example(
    user="app",
    password="p?w",
    host="db",
    port=None,
    dbname="app",
    query=[("sslmode", "require")],
)
@example(
    user="u",
    password=None,
    host="h",
    port=None,
    dbname="app#x",
    query=[("sslmode", "require")],
)
@example(
    user="u",
    password="a@b?c",
    host="h",
    port="5",
    dbname="d",
    query=[("sslmode", "require")],
)
def test_a_url_of_raw_components_is_read_as_tokio_postgres_reads_it(
    user, password, host, port, dbname, query
) -> None:
    if user is None:
        password = None
    _checked_against_the_reference(_raw_url(user, password, host, port, dbname, query))


_KEYS = _NAME.filter(
    lambda key: (
        not key.lower().startswith("ssl")
        and key.lower()
        not in {
            "hostaddr",
            "channel_binding",
            "target_session_attrs",
            "load_balance_hosts",
        }
    )
)


def _clean(text_: str) -> str:
    return text_.replace("&", "")


def _requires_tls_in(url: str) -> None:
    parts, pairs = dbapi._prepare_request(url, None, None, None, None, None, {})
    assert ("sslmode", "require") in pairs, pairs
    assert "sslmode" not in dict(parts.params)  # none of it reaches the engine


@settings(**_SLICE)
@given(
    user=_NAME,
    password=st.none() | _TEXT,
    dbname=st.none() | _TEXT,
    query=st.lists(st.tuples(_KEYS, _TEXT), max_size=4),
    position=st.integers(0, 4),
)
@example(user="app", password="p?w", dbname="app", query=[], position=0)
@example(user="app", password="p?w", dbname="app#x", query=[("a", "b")], position=1)
def test_sslmode_require_at_any_position_of_the_query_is_always_a_tls_request_raw_components(
    user, password, dbname, query, position
) -> None:
    """A raw user name or password with ``?``, ``#``, ``:`` ... (never ``@``: it ends the
    credentials), a raw database without ``?`` or ``@``, raw values without ``&``."""
    user, password = (
        user.replace("@", ""),
        None if password is None else password.replace("@", ""),
    )
    dbname = None if dbname is None else dbname.replace("@", "").replace("?", "")
    query = [(_clean(key), _clean(value)) for key, value in query]
    query.insert(min(position, len(query)), ("sslmode", "require"))
    url = _raw_url(user or "u", password, "db.example", None, dbname, query)
    if _checked_against_the_reference(url) is None:
        return
    _requires_tls_in(url)


@settings(**_SLICE)
@given(
    user=_TEXT,
    password=st.none() | _TEXT,
    dbname=st.none() | _TEXT,
    query=st.lists(st.tuples(_KEYS, _TEXT), max_size=4),
    position=st.integers(0, 4),
)
def test_sslmode_require_at_any_position_of_the_query_is_always_a_tls_request_encoded_components(
    user, password, dbname, query, position
) -> None:
    """Whatever the values hold, once percent-encoded."""
    query = [*query]
    query.insert(min(position, len(query)), ("sslmode", "require"))
    enc = lambda value: quote(value, safe="")
    url = (
        "postgresql://"
        + enc(user)
        + (":" + enc(password) if password is not None else "")
    )
    url += "@db.example" + ("/" + enc(dbname) if dbname else "")
    url += "?" + "&".join(f"{enc(key)}={enc(value)}" for key, value in query)
    _requires_tls_in(url)
    parts, _ = dbapi._prepare_request(url, None, None, None, None, None, {})
    assert (parts.user, parts.password, parts.dbname) == (
        user,
        password,
        dbname or None,
    )


# engine-visible ----------------------------------------------------------------------------------------

IDENTITIES = ["APP", "WILD", "UNI"]
DATABASE_OF = {"APP": "app", "WILD": "wild", "UNI": "uni"}


def _intended(hard: Hard, which: str) -> tuple[str, str, str]:
    user, password = getattr(hard, which)
    return user, password, hard.DATABASES[DATABASE_OF[which]]


@pytest.mark.parametrize("which", IDENTITIES)
def test_the_engine_gets_the_user_password_and_database_the_driver_rendered(
    arun, hard, which
) -> None:
    """Components passed as keyword arguments are rendered into a string the engine reads back
    as those exact components: ``SELECT current_user, current_database()`` says so (and the
    password was the one parsed, or the server would have refused: the control below)."""
    user, password, database = _intended(hard, which)
    got = arun(
        via_connect(
            "",
            user=user,
            password=password,
            database=database,
            host=hard.host,
            port=hard.port,
        )
    )
    assert got == (user, database)
    rendered = dbapi._build_dsn("", user, password, hard.host, hard.port, database, {})
    assert arun(via_connect(rendered)) == (user, database)
    assert dbapi.connect(rendered).close() is None


@pytest.mark.parametrize("which", IDENTITIES)
def test_the_engine_reads_a_hand_written_percent_encoded_url_as_intended(
    arun, hard, which
) -> None:
    user, password, database = _intended(hard, which)
    url = (
        f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}"
        f"@{hard.host}:{hard.port}/{quote(database, safe='')}"
    )
    assert arun(via_connect(url)) == (user, database)
    assert arun(via_create_pool(url)) == (user, database)
    # SQLAlchemy does not percent-decode a URL's database: its URL carries it raw
    engine_url = URL.create(
        "postgresql+pgflowrs_async",
        username=user,
        password=password,
        host=hard.host,
        port=hard.port,
        database=database,
    )
    assert arun(via_engine(engine_url)) == (user, database)


@pytest.mark.parametrize("which", IDENTITIES)
def test_a_password_that_is_not_the_roles_is_rejected_whichever_way_it_is_given(
    arun, hard, which
) -> None:
    """The control of the two tests above: the server does check the password."""
    user, password, database = _intended(hard, which)
    for wrong in (password + "x", password[:-1], password.upper(), ""):
        with pytest.raises(dbapi.DatabaseError, match="password authentication failed"):
            arun(
                via_connect(
                    "",
                    user=user,
                    password=wrong,
                    database=database,
                    host=hard.host,
                    port=hard.port,
                )
            )
        encoded = (
            f"postgresql://{quote(user, safe='')}:{quote(wrong, safe='')}"
            f"@{hard.host}:{hard.port}/{quote(database, safe='')}"
        )
        with pytest.raises(dbapi.DatabaseError, match="password authentication failed"):
            arun(via_connect(encoded))


@pytest.mark.parametrize("which", IDENTITIES)
def test_the_same_components_over_tls_reach_the_engine_encrypted(
    arun, proxy, pki, hard, which
) -> None:
    user, password, database = _intended(hard, which)
    server = proxy()
    got = arun(
        via_connect(
            "",
            user=user,
            password=password,
            database=database,
            host="localhost",
            port=server.port,
            sslmode="verify-full",
            sslrootcert=pki.ca,
        )
    )
    assert got == (user, database)
    _encrypted(server)


# -- 2. sslrootcert -----------------------------------------------------------------------------------


def _listener_url(listener, **params) -> str:
    base = f"postgresql://u:p@127.0.0.1:{listener.port}/d"
    return f"{base}?{urlencode(params)}" if params else base


def _config(**params) -> _tls.TLSConfig | None:
    return _tls.TLSConfig.from_pairs(params.items())


def _refused_before_a_socket(arun, listener, entry, url, kind, fragment, **kwargs):
    with pytest.raises(Exception) as caught:
        arun(ASYNC_ENTRIES[entry](url, **kwargs), timeout=30)
    error = _inner(caught.value, kind)
    assert error is not None, repr(caught.value)
    assert fragment in str(error), str(error)
    assert listener.connections() == 0, "a socket was opened"
    return error


@pytest.mark.parametrize("entry", ASYNC_ENTRIES)
@pytest.mark.parametrize("spelling", [{"sslmode": "verify-ca"}, {"ssl": "verify-ca"}])
def test_verify_ca_without_a_root_certificate_is_refused_before_a_socket_is_opened(
    arun, listener, entry, spelling
) -> None:
    error = _refused_before_a_socket(
        arun,
        listener,
        entry,
        _listener_url(listener, **spelling),
        dbapi.TLSError,
        "sslrootcert",
    )
    assert "verify-ca" in str(error)


def test_verify_ca_without_a_root_certificate_is_refused_for_keyword_arguments_too(
    arun, listener
) -> None:
    with pytest.raises(dbapi.TLSError, match="sslrootcert"):
        arun(via_connect(_listener_url(listener), sslmode="verify-ca"), timeout=30)
    with pytest.raises(dbapi.TLSError, match="sslrootcert"):
        asyncapi.create_pool(_listener_url(listener), sslmode="verify-ca")
    assert listener.connections() == 0


@pytest.mark.parametrize("empty", ["", "%20", "%20%09"])
@pytest.mark.parametrize(
    "mode", [None, "require", "verify-ca", "verify-full", "prefer"]
)
@pytest.mark.parametrize(
    "entry", ["asyncio.connect", "asyncio.create_pool", "sqlalchemy async url"]
)
def test_an_empty_root_certificate_is_refused_before_a_socket_is_opened(
    arun, listener, entry, mode, empty
) -> None:
    if entry == "sqlalchemy async url" and not empty:
        pytest.skip("SQLAlchemy drops a blank URL parameter before the driver sees it")
    query = ([f"sslmode={mode}"] if mode else []) + [f"sslrootcert={empty}"]
    url = f"{_listener_url(listener)}?{'&'.join(query)}"
    _refused_before_a_socket(arun, listener, entry, url, dbapi.TLSError, "is empty")


@pytest.fixture()
def bad_root_certificates(tmp_path, pki):
    """Files that are not the CA certificate a ``sslrootcert`` must name."""
    empty = tmp_path / "empty.pem"
    empty.write_text("")
    garbage = tmp_path / "garbage.pem"
    garbage.write_text("this is not a certificate\n")
    unreadable = tmp_path / "unreadable.pem"
    unreadable.write_text(pathlib.Path(pki.ca).read_text())
    unreadable.chmod(0)
    files = {
        "missing": str(tmp_path / "missing.pem"),
        "empty": str(empty),
        "garbage": str(garbage),
        "a directory": str(tmp_path),
        "a key, not a certificate": pki.path("ca.key"),
        "unreadable": str(unreadable),
    }
    yield files
    unreadable.chmod(0o600)


@pytest.mark.parametrize(
    "which",
    [
        "missing",
        "empty",
        "garbage",
        "a directory",
        "a key, not a certificate",
        "unreadable",
    ],
)
@pytest.mark.parametrize("mode", ["verify-ca", "verify-full", "require"])
@pytest.mark.parametrize(
    "entry", ["asyncio.connect", "asyncio.create_pool", "sqlalchemy async url"]
)
def test_a_root_certificate_that_cannot_be_loaded_is_refused_before_a_socket_is_opened(
    arun, listener, bad_root_certificates, entry, mode, which
) -> None:
    if which == "unreadable" and os.geteuid() == 0:
        pytest.skip("root reads a file whatever its mode")
    url = _listener_url(
        listener, sslmode=mode, sslrootcert=bad_root_certificates[which]
    )
    error = _refused_before_a_socket(
        arun, listener, entry, url, dbapi.TLSError, "could not set up TLS"
    )
    assert isinstance(error, dbapi.OperationalError)


@pytest.mark.parametrize("mode", ["require", "verify-ca", None])
def test_the_system_root_certificate_means_verify_full(mode) -> None:
    params = {"sslrootcert": "system", **({"sslmode": mode} if mode else {})}
    config = _config(**params)
    assert config.mode == "verify-full" and config.rootcert is None
    assert config.verifies


@pytest.fixture()
def system_store(monkeypatch, pki):
    """``system_store(ca_file)``: OpenSSL's default trust store is that file (or, without one,
    whatever the machine has: the test CA is in none)."""

    def use(ca_file: str | None) -> None:
        monkeypatch.delenv("SSL_CERT_DIR", raising=False)
        if ca_file is None:
            monkeypatch.delenv("SSL_CERT_FILE", raising=False)
        else:
            monkeypatch.setenv("SSL_CERT_FILE", ca_file)

    return use


SYSTEM_STORE = {
    "sslrootcert=system with require": {"sslmode": "require", "sslrootcert": "system"},
    "sslrootcert=system with verify-ca": {
        "sslmode": "verify-ca",
        "sslrootcert": "system",
    },
    "sslrootcert=system alone": {"sslrootcert": "system"},
    "verify-full without a root certificate": {"sslmode": "verify-full"},
    "ssl=true without a root certificate": {"ssl": "true"},
}


@pytest.mark.parametrize("spelling", SYSTEM_STORE)
def test_the_system_trust_store_is_used_and_verifies_the_certificate_and_the_name(
    arun, proxy, pki, dsn, system_store, spelling
) -> None:
    params = SYSTEM_STORE[spelling]
    good = proxy()
    system_store(pki.ca)
    assert arun(session(url_of(dsn, good.port, **params))) == 1
    _encrypted(good)
    for certificate, failure in (
        ("rogue", "CERTIFICATE_VERIFY_FAILED"),
        ("wronghost", "Hostname mismatch"),
    ):
        server = proxy(certificate=certificate)
        with pytest.raises(dbapi.TLSError, match=failure):
            arun(session(url_of(dsn, server.port, **params)))
        assert b"user\x00" not in server.plain_c2s
    # a store that does not hold the test CA: the server's certificate is not trusted
    system_store(None)
    with pytest.raises(dbapi.TLSError, match="CERTIFICATE_VERIFY_FAILED"):
        arun(session(url_of(dsn, good.port, **params)))


async def session(url: str, **kwargs):
    conn = await asyncapi.connect(url, **kwargs)
    try:
        return await one(conn)
    finally:
        await conn.close()


def url_of(dsn: str, port: int, host: str = "localhost", **params) -> str:
    """The test DSN pointed at ``host:port`` with ``params`` as its query."""
    parts = urlsplit(dsn)
    userinfo = parts.netloc.rpartition("@")[0]
    base = f"postgresql://{userinfo + '@' if userinfo else ''}{host}:{port}{parts.path}"
    return f"{base}?{urlencode(params)}" if params else base


# -- 3. precedence and contradictions --------------------------------------------------------------------


def _context(pki, **options) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=pki.ca)
    for name, value in options.items():
        setattr(context, name, value)
    return context


def test_a_keyword_argument_that_is_none_never_overrides_the_dsn(
    arun, proxy, pki, dsn
) -> None:
    good, rogue = proxy(), proxy(certificate="rogue")
    verifying = {"sslmode": "verify-full", "sslrootcert": pki.ca}
    for nothing in (
        {"sslmode": None},
        {"ssl": None},
        {"sslrootcert": None},
        {
            "sslmode": None,
            "ssl": None,
            "sslrootcert": None,
            "sslcert": None,
            "sslcrl": None,
        },
    ):
        assert arun(session(url_of(dsn, good.port, **verifying), **nothing)) == 1
        with pytest.raises(dbapi.TLSError, match="CERTIFICATE_VERIFY_FAILED"):
            arun(session(url_of(dsn, rogue.port, **verifying), **nothing))
    assert b"user\x00" not in rogue.plain_c2s

    # the same for a pool, and for None among the connection's other components
    async def through_a_pool(url, **kwargs):
        pool = asyncapi.create_pool(url, max_size=1, **kwargs)
        try:
            async with pool.acquire() as conn:
                return await one(conn)
        finally:
            await pool.close()

    assert arun(through_a_pool(url_of(dsn, good.port, **verifying), sslmode=None)) == 1
    with pytest.raises(dbapi.TLSError, match="CERTIFICATE_VERIFY_FAILED"):
        arun(through_a_pool(url_of(dsn, rogue.port, **verifying), sslmode=None))
    _encrypted(good)


def test_a_none_keyword_argument_does_not_remove_a_tls_request_either(
    arun, proxy, pki, dsn
) -> None:
    server = proxy(answer="N")
    with pytest.raises(dbapi.TLSError, match="SSL was required"):
        arun(
            session(url_of(dsn, server.port, sslmode="require"), sslmode=None, ssl=None)
        )
    assert b"user\x00" not in server.plain_c2s


def _conflicts():
    def ctx(**options):
        return lambda pki: _context(pki, **options)

    return {
        "verify-full and ssl=False": (
            {"sslmode": "verify-full", "sslrootcert": "{ca}"}, {"ssl": lambda p: False}),
        "verify-full and ssl=prefer": (
            {"sslmode": "verify-full", "sslrootcert": "{ca}"}, {"ssl": lambda p: "prefer"}),
        "verify-full and a context that does not verify": (
            {"sslmode": "verify-full"},
            {"ssl": lambda p: _context(p, check_hostname=False, verify_mode=ssl.CERT_NONE)}),
        "verify-full and a context that does not check the name": (
            {"sslmode": "verify-full"}, {"ssl": lambda p: _context(p, check_hostname=False)}),
        "a root certificate and a context": (
            {"sslrootcert": "{ca}"}, {"ssl": lambda p: _context(p)}),
        "two sslmodes in the URL": ({"sslmode": "require&sslmode=verify-ca"}, {}),
        "a sslmode in the URL and another as keyword": (
            {"sslmode": "require"}, {"sslmode": lambda p: "verify-ca"}),
        "a root certificate in the URL and another as keyword": (
            {"sslrootcert": "{ca}"}, {"sslrootcert": lambda p: "/elsewhere.pem"}),
        "two ssl in the URL": ({"ssl": "require&ssl=prefer"}, {}),
        "ssl and sslmode": ({"ssl": "require"}, {"sslmode": lambda p: "verify-full"}),
        "a context and sslcert": ({}, {"ssl": lambda p: _context(p), "sslcert": lambda p: "/c.pem"}),
        "a context and sslkey": ({}, {"ssl": lambda p: _context(p), "sslkey": lambda p: "/c.key"}),
        "a context and sslcrl": ({}, {"ssl": lambda p: _context(p), "sslcrl": lambda p: "/c.crl"}),
        "a context and sslpassword": (
            {}, {"ssl": lambda p: _context(p), "sslpassword": lambda p: "pw"}),
        "a context and sslsni": ({}, {"ssl": lambda p: _context(p), "sslsni": lambda p: "0"}),
        "a context and sslmode=disable": (
            {}, {"ssl": lambda p: _context(p), "sslmode": lambda p: "disable"}),
        "a context and a sslmode=disable in the URL": (
            {"sslmode": "disable"}, {"ssl": lambda p: _context(p)}),
    }  # fmt: skip


CONFLICTS = _conflicts()


@pytest.mark.parametrize("case", CONFLICTS)
def test_contradicting_tls_parameters_are_refused_before_a_socket_is_opened(
    arun, listener, pki, case
) -> None:
    in_url, as_keywords = CONFLICTS[case]
    query = "&".join(f"{k}={v.format(ca=pki.ca)}" for k, v in in_url.items())
    url = _listener_url(listener) + (f"?{query}" if query else "")
    keywords = {key: make(pki) for key, make in as_keywords.items()}
    with pytest.raises(dbapi.OperationalError, match="conflicting"):
        arun(via_connect(url, **keywords), timeout=30)
    with pytest.raises(dbapi.OperationalError, match="conflicting"):
        asyncapi.create_pool(url, **keywords)
    if len(keywords) == 1 and "ssl" in keywords:  # a Pool takes ``ssl`` only
        with pytest.raises(dbapi.OperationalError, match="conflicting"):
            asyncapi.Pool(url, ssl=keywords["ssl"])
    assert listener.connections() == 0


def test_the_async_engine_refuses_connect_args_that_contradict_the_url_before_a_socket(
    arun, listener, pki
) -> None:
    url = _listener_url(listener, sslmode="verify-full", sslrootcert=pki.ca)

    # (``connect_args={"sslmode": "disable"}`` replaces the URL's ``sslmode`` inside SQLAlchemy,
    # before the driver sees two values: an override the caller wrote, as with any driver)
    async def go(connect_args):
        engine = create_async_engine(_async_url(url), connect_args=connect_args)
        try:
            async with engine.connect():
                pass
        finally:
            await engine.dispose()

    for connect_args in ({"ssl": False}, {"ssl": "prefer"}, {"ssl": _context(pki)}):
        with pytest.raises(Exception) as caught:
            arun(go(connect_args), timeout=30)
        error = _inner(caught.value, dbapi.OperationalError)
        assert error is not None and "conflicting" in str(error), repr(caught.value)
    assert listener.connections() == 0


CONSISTENT = {
    "verify-full and a context that verifies the name": (
        {"sslmode": "verify-full"}, {"ssl": lambda p: _context(p)}),
    "ssl=require and sslmode=require": ({"sslmode": "require"}, {"ssl": lambda p: "require"}),
    "sslmode=allow and ssl=prefer": ({"sslmode": "allow"}, {"ssl": lambda p: "prefer"}),
    "sslmode=verify-ca and a context that checks the chain only": (
        {"sslmode": "verify-ca"}, {"ssl": lambda p: _context(p, check_hostname=False)}),
    "the same sslmode twice": ({"sslmode": "require&sslmode=require"}, {}),
    "the same sslmode in two spellings": ({"sslmode": "require"}, {"sslmode": lambda p: "REQUIRE"}),
    "the same root certificate twice": (
        {"sslrootcert": "{ca}"}, {"sslrootcert": lambda p: p.ca}),
    "ssl=true and sslmode=verify-full": (
        {"sslmode": "verify-full", "sslrootcert": "{ca}"}, {"ssl": lambda p: True}),
    "a context and a sslmode=require that it is": (
        {"sslmode": "require"},
        {"ssl": lambda p: _context(p, check_hostname=False, verify_mode=ssl.CERT_NONE)}),
}  # fmt: skip


@pytest.mark.parametrize("case", CONSISTENT)
def test_consistent_tls_parameters_given_twice_connect_over_tls(
    arun, proxy, pki, dsn, case
) -> None:
    in_url, as_keywords = CONSISTENT[case]
    server = proxy()
    query = "&".join(f"{k}={v.format(ca=pki.ca)}" for k, v in in_url.items())
    url = url_of(dsn, server.port) + (f"?{query}" if query else "")
    keywords = {key: make(pki) for key, make in as_keywords.items()}
    assert arun(session(url, **keywords)) == 1
    _encrypted(server)


def test_sslmode_allow_and_ssl_prefer_given_together_are_served_in_clear_by_a_server_without_tls(
    arun, proxy, dsn
) -> None:
    server = proxy(answer="N")
    url = url_of(dsn, server.port, sslmode="allow")
    assert arun(session(url, ssl="prefer")) == 1
    assert server.ssl_requests == 1 and server.versions == []


# -- 4. the facades refuse an engine whose connection they cannot see ----------------------------------

ENGINE_KINDS = ["async_creator", "creator", "do_connect", "no connect_args"]


class _Engines:
    """Engines the facades cannot read the connect arguments of, whose own connections (when they
    have any) go through ``proxy`` over TLS while their URL says nothing about TLS."""

    def __init__(self, hard: Hard, monkeypatch, proxy=None) -> None:
        self.hard = hard
        self.monkeypatch = monkeypatch
        self.proxy = proxy
        self.calls: list[str] = []
        self.engines: list = []

    def url(self, host: str, port: int, **params) -> str:
        user, password = self.hard.APP
        base = f"postgresql+pgflowrs_async://{user}:{password}@{host}:{port}/{self.hard.DATABASES['app']}"
        return f"{base}?{urlencode(params)}" if params else base

    def make(self, kind: str, url: str):
        calls = self.calls
        if kind == "async_creator":

            async def creator():
                calls.append("async_creator")
                user, password = self.hard.APP
                return await asyncapi.connect(
                    "", user=user, password=password, host="localhost",
                    port=self.proxy.port, database=self.hard.DATABASES["app"], sslmode="require",
                )  # fmt: skip

            engine = create_async_engine(url, async_creator=creator)
        elif kind == "creator":

            def creator():
                calls.append("creator")
                raise AssertionError("the facade must not connect through the creator")

            engine = create_engine(url, creator=creator)
        elif kind == "do_connect":
            engine = create_async_engine(url)

            def redirect(dialect, conn_rec, cargs, cparams):
                calls.append("do_connect")
                cparams.update(
                    host="localhost", port=self.proxy.port, sslmode="require"
                )

            event.listen(engine.sync_engine, "do_connect", redirect)
        else:
            self.monkeypatch.setattr(
                sqlalchemy_pgflowrs, "_connect_args_of", lambda sync_engine: None
            )
            engine = create_async_engine(url)
        self.engines.append(engine)
        return engine

    async def dispose(self) -> None:
        for engine in self.engines:
            result = engine.dispose()
            if asyncio.iscoroutine(result):
                await result


FACADES = ["Orm", "FastDB.from_engine", "FastAsyncSession", "prepare"]


async def _use_facade(facade: str, engine) -> object:
    """Open the facade over ``engine`` and run one statement through it; whatever it answers."""
    if facade == "Orm":
        orm = Orm(engine)
        try:
            return await orm.count(Item)
        finally:
            await orm.close()
    if facade == "FastDB.from_engine":
        db = FastDB.from_engine(engine)
        try:
            return (await db.execute(select(text("1 AS one")))).scalar()
        finally:
            await db.close()
    if facade == "FastAsyncSession":
        try:
            async with FastAsyncSession(engine) as db_session:
                return (await db_session.execute(select(text("1 AS one")))).scalar()
        finally:
            await close_fast(engine)
    query = prepare(engine, select(text("1 AS one")))
    try:
        return await query.scalar()
    finally:
        await close_fast(engine)


# The ``do_connect`` cases fail on 0.7.1: ``pool_options`` looks for the listener on
# ``sync_engine.dispatch``, but ``do_connect`` is a dialect event (``sync_engine.dialect.dispatch``),
# so the facade does not see it and builds a plaintext pool from the URL.
@pytest.mark.parametrize("kind", ENGINE_KINDS)
@pytest.mark.parametrize("facade", ["Orm", "FastDB.from_engine", "prepare"])
def test_a_facade_refuses_an_engine_it_cannot_see_the_connection_of_before_a_connection_is_opened(
    arun, listener, hard, monkeypatch, kind, facade
) -> None:
    """The URL names no TLS parameter and the engine may connect somewhere else, encrypted: a pool
    of the facade's own built from the URL could be a plaintext one. The listener is that URL."""
    engines = _Engines(hard, monkeypatch)

    async def go():
        try:
            engine = engines.make(kind, engines.url("127.0.0.1", listener.port))
            return await _use_facade(facade, engine)
        finally:
            await engines.dispose()

    with pytest.raises(sa_exc.ArgumentError) as caught:
        arun(go(), timeout=30)
    if facade != "prepare":
        assert "cannot see how this engine connects" in str(caught.value)
    assert listener.connections() == 0
    assert engines.calls == []


@pytest.mark.parametrize("kind", ENGINE_KINDS)
def test_prepare_names_the_reason_when_it_refuses_an_engine_it_cannot_see_the_connection_of(
    arun, listener, hard, monkeypatch, kind
) -> None:
    engines = _Engines(hard, monkeypatch)

    async def go():
        try:
            engine = engines.make(kind, engines.url("127.0.0.1", listener.port))
            return await _use_facade("prepare", engine)
        finally:
            await engines.dispose()

    with pytest.raises(
        sa_exc.ArgumentError, match="cannot see how this engine connects"
    ):
        arun(go(), timeout=30)


@pytest.mark.parametrize("kind", ["async_creator", "do_connect"])
def test_a_fast_session_over_an_engine_it_cannot_see_the_connection_of_goes_through_the_engine(
    arun, proxy, listener, pki, hard, monkeypatch, kind
) -> None:
    """``FastAsyncSession`` must not build a pool from the URL either: it leaves the statement to
    SQLAlchemy, whose engine connects (over TLS, through the creator or the listener) where it
    was told to."""
    server = proxy()
    engines = _Engines(hard, monkeypatch, server)

    async def go():
        try:
            engine = engines.make(kind, engines.url("127.0.0.1", listener.port))
            async with FastAsyncSession(engine) as db_session:
                statement = select(text("1 AS one"))
                assert db_session._fast_db(statement, None, {}, None, {}) is None
                return (await db_session.execute(statement)).scalar()
        finally:
            for engine in engines.engines:
                await close_fast(engine)
            await engines.dispose()

    assert arun(go(), timeout=30) == 1
    assert listener.connections() == 0
    assert engines.calls and server.versions


@pytest.mark.parametrize("kind", ENGINE_KINDS)
@pytest.mark.parametrize("facade", FACADES)
def test_a_facade_takes_an_engine_it_cannot_read_when_the_url_has_tls_parameters(
    arun, proxy, pki, hard, monkeypatch, kind, facade
) -> None:
    """The URL's own TLS parameters are what the facade connects with: nothing is hidden from it."""
    if kind == "creator" and facade == "FastAsyncSession":
        pytest.skip(
            "an AsyncSession needs an AsyncEngine, which a creator= engine is not"
        )
    server = proxy()
    engines = _Engines(hard, monkeypatch, server)
    url = engines.url(
        "localhost", server.port, sslmode="verify-full", sslrootcert=pki.ca
    )

    async def go():
        try:
            return await _use_facade(facade, engines.make(kind, url))
        finally:
            await engines.dispose()

    result = arun(go(), timeout=30)
    assert result in (0, 1)
    assert server.versions and server.ssl_requests == server.accepted
    assert b"user\x00" in server.plain_c2s
    assert "creator" not in engines.calls  # the facade has its own connections


@pytest.mark.parametrize("how", ["url", "connect_args"])
@pytest.mark.parametrize("facade", FACADES)
def test_every_facade_connects_over_tls_through_the_proxy(
    arun, proxy, pki, hard, facade, how
) -> None:
    server = proxy()
    engines = _Engines(hard, None, server)
    if how == "url":
        url = engines.url(
            "localhost", server.port, sslmode="verify-full", sslrootcert=pki.ca
        )
        connect_args = {}
    else:
        url = engines.url("localhost", server.port)
        connect_args = {"ssl": _context(pki)}

    async def go():
        engine = create_async_engine(url, connect_args=connect_args)
        engines.engines.append(engine)
        try:
            if facade == "FastAsyncSession":
                async with FastAsyncSession(engine) as db_session:
                    statement = select(text("1 AS one"))
                    assert (
                        db_session._fast_db(statement, None, {}, None, {}) is not None
                    )
                    return (await db_session.execute(statement)).scalar()
            return await _use_facade(facade, engine)
        finally:
            await close_fast(engine)
            await engines.dispose()

    assert arun(go(), timeout=30) in (0, 1)
    assert server.versions and server.ssl_requests == server.accepted
    assert b"user\x00" in server.plain_c2s


# -- 5. the next server of a list after a TLS failure --------------------------------------------------------

FAILOVER = {
    "a certificate for another host": (
        {"certificate": "wronghost"}, "verify-full", "Hostname mismatch"),
    "a certificate of another authority": (
        {"certificate": "rogue"}, "verify-full", "CERTIFICATE_VERIFY_FAILED"),
    "an expired certificate": (
        {"certificate": "expired"}, "verify-ca", "certificate has expired"),
    "a connection reset in the handshake": ({"answer": "reset"}, "verify-full", None),
    "an N with require": ({"answer": "N"}, "require", "SSL was required"),
    "an N with verify-full": ({"answer": "N"}, "verify-full", "SSL was required"),
    "an E": ({"answer": "garbage"}, "require", "answered the SSL negotiation with an error"),
    "an S followed by plaintext": (
        {"answer": "S_plus_extra"}, "require", "unencrypted data"),
}  # fmt: skip


def _list_url(dsn: str, ports: tuple[int, ...], **params) -> str:
    parts = urlsplit(dsn)
    userinfo = parts.netloc.rpartition("@")[0]
    hosts = ",".join(f"localhost:{port}" for port in ports)
    return f"postgresql://{userinfo}@{hosts}{parts.path}?{urlencode(params)}"


@pytest.mark.parametrize("form", ["url", "keyword arguments", "keyword dsn", "pool"])
@pytest.mark.parametrize("case", FAILOVER)
def test_the_next_server_of_a_list_is_tried_after_a_tls_failure(
    arun, proxy, pki, dsn, case, form
) -> None:
    options, mode, failure = FAILOVER[case]
    first, second = proxy(**options), proxy()
    params = {"sslmode": mode, "sslrootcert": pki.ca}
    if form == "url":
        coro = session(_list_url(dsn, (first.port, second.port), **params))
    elif form == "keyword arguments":
        coro = session(
            url_of(dsn, 1, host="x").split("@")[0] + "@h" + urlsplit(dsn).path,
            host="localhost,localhost",
            port=f"{first.port},{second.port}",
            **params,
        )
    elif form == "keyword dsn":
        parts = urlsplit(dsn)
        coro = session(
            f"host=localhost,localhost port={first.port},{second.port} user={parts.username} "
            f"password={parts.password} dbname={parts.path.lstrip('/')} sslmode={mode} "
            f"sslrootcert={pki.ca}"
        )
    else:

        async def through_a_pool():
            pool = asyncapi.create_pool(
                _list_url(dsn, (first.port, second.port), **params), max_size=1
            )
            try:
                async with pool.acquire() as conn:
                    return await one(conn)
            finally:
                await pool.close()

        coro = through_a_pool()
    assert arun(coro) == 1
    _encrypted(second)
    assert first.accepted == 1 and first.versions == []
    assert bytes(first.plain_c2s) == b"", (
        "something was sent in clear to the failing server"
    )
    if failure is not None:
        # the same failure, when it is the only server, is the error the caller gets
        alone = _list_url(dsn, (first.port,), **params)
        with pytest.raises(dbapi.OperationalError, match=failure):
            arun(session(alone))


# -- 6. the engine never writes to the socket of an encrypted connection ------------------------------------


def test_the_engine_never_writes_to_the_socket_of_an_encrypted_connection(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()

    async def go() -> None:
        conn = await asyncapi.connect(url_of(dsn, server.port, sslmode="require"))
        try:
            state = conn._state
            assert state.encrypted is True and state._fd == -1
            assert state.transport.get_extra_info("ssl_object") is not None
            # every statement goes through the TLS transport, whatever its size
            assert await one(conn, "SELECT 41 + 1") == 42
            assert (
                len(await one(conn, "SELECT repeat('x', %s)", (3_000_000,)))
                == 3_000_000
            )
            blob = os.urandom(2_000_000)
            assert await one(conn, "SELECT %s::bytea", (blob,)) == blob
            results = await conn.pipeline([("SELECT %s::int", (i,)) for i in range(20)])
            assert [r.rows[0][0] for r in results] == list(range(20))
            # a flag that says "clear" on a connection whose transport is TLS changes nothing:
            # the transport is asked too
            state.encrypted = False
            state.enable_io()
            assert state._fd == -1
            assert await one(conn, "SELECT 43") == 43
        finally:
            await conn.close()

    arun(go())
    _encrypted(server)


def test_the_engine_may_write_to_the_socket_of_a_plain_connection_and_not_after_the_flag_says_tls(
    arun, proxy, dsn
) -> None:
    if asyncapi._NO_COMBINED_CALLS:
        pytest.skip(
            "the combined calls are off: no connection writes to its socket itself"
        )
    server = proxy()

    async def go() -> None:
        for url in (dsn, url_of(dsn, server.port, sslmode="disable")):
            conn = await asyncapi.connect(url)
            try:
                state = conn._state
                assert state.encrypted is False
                assert state._fd != -1, (
                    "the direct-send optimisation of a plain connection"
                )
                assert await one(conn) == 1
                # a connection that is flagged encrypted is never written to directly: the
                # flag decides, not the transport it happens to have
                state.encrypted = True
                state.enable_io()
                assert state._fd == -1
                assert await one(conn, "SELECT 2") == 2
                assert (
                    len(await one(conn, "SELECT repeat('y', %s)", (2_000_000,)))
                    == 2_000_000
                )
                state.encrypted = False
                state.enable_io()
                assert state._fd != -1
                assert await one(conn, "SELECT 3") == 3
            finally:
                await conn.close()

    arun(go())
    assert server.ssl_requests == 0 and server.versions == []


# -- 7. a connection has a time limit without connect_timeout ---------------------------------------------------


@pytest.mark.parametrize("answer", ["silent", "hang", "startup_hang"])
def test_the_default_limit_covers_the_negotiation_and_the_startup(
    arun, proxy, dsn, monkeypatch, answer
) -> None:
    """No ``connect_timeout``: a server that never answers the SSLRequest, never finishes the
    handshake, or completes it and never answers the startup, ends at the default limit."""
    monkeypatch.setattr(_tls, "DEFAULT_CONNECT_TIMEOUT", 1.0)
    monkeypatch.setattr(asyncapi, "DEFAULT_CONNECT_TIMEOUT", 1.0)
    server = proxy(answer=answer)
    start = time.monotonic()
    with pytest.raises(dbapi.DatabaseError, match="timeout expired"):
        arun(session(url_of(dsn, server.port, sslmode="require")), timeout=12)
    assert 0.5 < time.monotonic() - start < 6
    if answer == "startup_hang":
        assert len(server.versions) == 1 and b"user\x00" in server.plain_c2s


def test_connect_timeout_overrides_the_default_limit(
    arun, proxy, dsn, monkeypatch
) -> None:
    monkeypatch.setattr(asyncapi, "DEFAULT_CONNECT_TIMEOUT", 60.0)
    server = proxy(answer="startup_hang")
    start = time.monotonic()
    with pytest.raises(dbapi.DatabaseError, match="timeout expired"):
        arun(
            session(url_of(dsn, server.port, sslmode="require", connect_timeout=1)),
            timeout=30,
        )
    assert time.monotonic() - start < 8


# -- 8. what the driver cannot honour is refused before a socket is opened -----------------------------------------

UNSUPPORTED_PARAMS = {
    "channel_binding=require": ("channel_binding", "require"),
    "hostaddr": ("hostaddr", "127.0.0.1"),
    "hostaddr (a name)": ("hostaddr", "10.1.2.3"),
}


def _not_supported(call, key: str) -> None:
    with pytest.raises(Exception) as caught:
        call()
    error = _inner(caught.value, dbapi.NotSupportedError)
    assert error is not None, repr(caught.value)
    assert key in str(error), str(error)


@pytest.mark.parametrize("entry", [*SYNC_ENTRIES, *ASYNC_ENTRIES])
@pytest.mark.parametrize("param", UNSUPPORTED_PARAMS)
def test_a_parameter_the_driver_cannot_honour_is_refused_before_a_socket_is_opened(
    arun, listener, entry, param
) -> None:
    key, value = UNSUPPORTED_PARAMS[param]
    if entry == "Batch":
        pytest.skip("Batch goes through tokio-postgres, which honours channel_binding")
    url = _listener_url(listener, **{key: value})
    if entry in SYNC_ENTRIES:
        call = lambda: SYNC_ENTRIES[entry](url)
    else:
        call = lambda: arun(ASYNC_ENTRIES[entry](url), timeout=30)
    _not_supported(call, key)
    assert listener.connections() == 0, "a socket was opened"


@pytest.mark.parametrize("param", UNSUPPORTED_PARAMS)
def test_the_same_parameters_as_keyword_arguments_are_refused_too(
    arun, listener, param
) -> None:
    key, value = UNSUPPORTED_PARAMS[param]
    base = _listener_url(listener)
    _not_supported(lambda: arun(via_connect(base, **{key: value}), timeout=30), key)
    _not_supported(lambda: asyncapi.create_pool(base, **{key: value}), key)
    _not_supported(lambda: dbapi.connect(base, **{key: value}), key)
    assert listener.connections() == 0, "a socket was opened"


@pytest.mark.parametrize(
    "param",
    [
        ("channel_binding", "prefer"),
        ("channel_binding", "disable"),
        ("target_session_attrs", "any"),
        ("load_balance_hosts", "disable"),
    ],
    ids=lambda p: f"{p[0]}={p[1]}",
)
@pytest.mark.parametrize(
    "entry",
    [*SYNC_ENTRIES, "asyncio.connect", "asyncio.create_pool", "sqlalchemy async url"],
)
def test_a_parameter_the_driver_honours_connects(arun, dsn, entry, param) -> None:
    key, value = param
    url = f"{dsn.split('?')[0]}?{key}={value}"
    if entry in SYNC_ENTRIES:
        SYNC_ENTRIES[entry](url)
    else:
        assert arun(ASYNC_ENTRIES[entry](url))[1] == urlsplit(dsn).path.lstrip("/")


# -- 9. the key password is never prompted for, printed or logged -----------------------------------------------

KEY_PASSWORD = tls_support.KEY_PASSWORD
WRONG_PASSWORD = "pgf071-wrong-pw-QX77-plugh"


def _key_parameters(pki, password: str | None = KEY_PASSWORD, **more) -> dict:
    params = {
        "sslmode": "require",
        "sslcert": pki.path("client.pem"),
        "sslkey": pki.path("client-enc-long.key"),
        **more,
    }
    if password is not None:
        params["sslpassword"] = password
    return params


KEY_FAILURES = {
    "a wrong password": (lambda pki: _key_parameters(pki, WRONG_PASSWORD), WRONG_PASSWORD,
                         "could not set up TLS"),
    "no password": (lambda pki: _key_parameters(pki, None), None, "no sslpassword was given"),
    "a key without a certificate": (
        lambda pki: {"sslmode": "require", "sslkey": pki.path("client-enc-long.key"),
                     "sslpassword": KEY_PASSWORD},
        KEY_PASSWORD, "sslkey is set without sslcert"),
    "a certificate file that is missing": (
        lambda pki: _key_parameters(pki, KEY_PASSWORD, sslcert="/nonexistent/client.pem"),
        KEY_PASSWORD, "could not set up TLS"),
    "a key file that is missing": (
        lambda pki: _key_parameters(pki, KEY_PASSWORD, sslkey="/nonexistent/client.key"),
        KEY_PASSWORD, "could not set up TLS"),
}  # fmt: skip


@pytest.mark.parametrize("where", ["url", "keyword arguments"])
@pytest.mark.parametrize("case", KEY_FAILURES)
def test_a_key_that_cannot_be_used_is_named_without_its_password_anywhere(
    arun, listener, pki, caplog, case, where
) -> None:
    make, secret, fragment = KEY_FAILURES[case]
    params = make(pki)
    caplog.set_level(logging.DEBUG)
    with pytest.raises(dbapi.TLSError) as caught:
        if where == "url":
            arun(session(_listener_url(listener, **params)), timeout=30)
        else:
            arun(session(_listener_url(listener), **params), timeout=30)
    assert fragment in str(caught.value)
    shown = _rendered(caught.value) + caplog.text
    for each in (secret, KEY_PASSWORD, WRONG_PASSWORD):
        if each is not None:
            assert each not in shown, f"the password of the key was printed: {each}"
    assert listener.connections() == 0, (
        "a socket was opened for a key that cannot be used"
    )


def test_a_password_that_is_not_text_is_refused_without_showing_it(listener) -> None:
    for secret in (b"pgf071-bytes-pw-ZQ91", 12345678):
        with pytest.raises(dbapi.OperationalError) as caught:
            asyncapi.create_pool(
                _listener_url(listener), sslmode="require", sslpassword=secret
            )
        assert "sslpassword" in str(caught.value) and str(secret) not in _rendered(
            caught.value
        )
    assert listener.connections() == 0


def test_the_key_password_is_nowhere_when_the_connection_succeeds(
    arun, proxy, pki, dsn, caplog
) -> None:
    server = proxy(client_ca="ca.pem")
    caplog.set_level(logging.DEBUG)

    async def go():
        conn = await asyncapi.connect(url_of(dsn, server.port, **_key_parameters(pki)))
        try:
            await one(conn)
            return (
                repr(conn) + str(conn) + repr(conn._state) + repr(conn._state.transport)
            )
        finally:
            await conn.close()

    shown = arun(go()) + caplog.text
    assert server.client_subjects == ["pgflowrs-client"]
    assert KEY_PASSWORD not in shown


def test_the_reprs_hold_neither_the_files_nor_the_password(arun, pki, listener) -> None:
    params = _key_parameters(
        pki, sslmode="verify-full", sslrootcert=pki.ca, sslcrl=pki.path("chain-ok.crl")
    )
    config = _config(**params)
    pool = asyncapi.Pool(_listener_url(listener, **params), max_size=1)
    pool_from_keywords = asyncapi.create_pool(_listener_url(listener), **params)
    shown = "".join(map(repr, (config, pool, pool_from_keywords))) + str(config)
    shown += "".join(f"{value!r}" for value in (pool._tls, pool_from_keywords._tls))
    for secret in (
        KEY_PASSWORD,
        str(pki.directory),
        "client.pem",
        "client-enc-long.key",
        "chain-ok.crl",
        "ca.pem",
    ):
        assert secret not in shown, secret
    assert "verify-full" in repr(config)
    assert listener.connections() == 0


def test_an_encrypted_key_without_a_password_never_prompts(pki, listener) -> None:
    """OpenSSL asks for the password of an encrypted key on the terminal (or standard input) when
    it is not given one: here that would hang a service. The child process has a standard input
    that stays open and says nothing, and no terminal."""
    script = (
        "import asyncio, sys\n"
        "from pgflowrs import asyncapi\n"
        "async def main():\n"
        "    try:\n"
        "        await asyncapi.connect(sys.argv[1], sslmode='require', sslcert=sys.argv[2], "
        "sslkey=sys.argv[3])\n"
        "    except Exception as error:\n"
        "        print(type(error).__name__ + ': ' + str(error))\n"
        "asyncio.run(main())\n"
    )
    source = os.path.dirname(os.path.dirname(pgflowrs.__file__))
    env = {**os.environ, "PYTHONPATH": source}
    start = time.monotonic()
    child = subprocess.Popen(
        [
            sys.executable, "-c", script, _listener_url(listener),
            pki.path("client.pem"), pki.path("client-enc-long.key"),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=env,
        text=True,
        start_new_session=True,
    )  # fmt: skip
    try:
        out, _ = child.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        child.kill()
        out, _ = child.communicate()
        pytest.fail(f"the connection waited for the password of the key: {out!r}")
    assert time.monotonic() - start < 20
    assert (
        "TLSError: connect: the client key is encrypted and no sslpassword was given"
        in out
    )
    assert KEY_PASSWORD not in out
    assert listener.connections() == 0


# -- 10. a CRL is checked along the whole chain -----------------------------------------------------------------------

# With ``VERIFY_CRL_CHECK_CHAIN`` OpenSSL wants a CRL for the issuer of EVERY certificate of the
# chain, the root's own included: a CRL file with the intermediate's CRL alone (``inter.crl``)
# or with the root's CRL alone (``root-inter.crl``) fails with "unable to get certificate CRL",
# even though it lists nothing that is in the chain, or lists the intermediate. The files of the
# tests hold both (see ``tls_support.build_pki``). With only the leaf checked
# (``VERIFY_CRL_CHECK_LEAF``) ``chain-revoked.crl`` would let the revoked intermediate through.


def _chain_url(dsn, server, pki, mode="verify-full", **params) -> str:
    return url_of(dsn, server.port, sslmode=mode, sslrootcert=pki.ca, **params)


@pytest.mark.parametrize("mode", ["verify-ca", "verify-full"])
def test_a_chain_the_server_sends_verifies_against_the_root(
    arun, proxy, pki, dsn, mode
) -> None:
    server = proxy(certificate="inter-leaf-chain")
    assert arun(session(_chain_url(dsn, server, pki, mode))) == 1
    _encrypted(server)


def test_a_server_that_does_not_send_its_intermediate_fails_verification(
    arun, proxy, pki, dsn
) -> None:
    server = proxy(certificate="inter-leaf")
    with pytest.raises(dbapi.TLSError, match="unable to get local issuer certificate"):
        arun(session(_chain_url(dsn, server, pki)))
    assert b"user\x00" not in server.plain_c2s


@pytest.mark.parametrize("mode", ["verify-ca", "verify-full"])
def test_a_crl_that_lists_nothing_of_the_chain_lets_it_through(
    arun, proxy, pki, dsn, mode
) -> None:
    server = proxy(certificate="inter-leaf-chain")
    url = _chain_url(dsn, server, pki, mode, sslcrl=pki.path("chain-ok.crl"))
    assert arun(session(url)) == 1
    _encrypted(server)


@pytest.mark.parametrize("mode", ["verify-ca", "verify-full"])
def test_a_revoked_intermediate_fails_verification_through_the_crl_of_the_root(
    arun, proxy, pki, dsn, mode
) -> None:
    server = proxy(certificate="inter-leaf-chain")
    url = _chain_url(dsn, server, pki, mode, sslcrl=pki.path("chain-revoked.crl"))
    with pytest.raises(dbapi.TLSError, match="certificate revoked"):
        arun(session(url))
    assert b"user\x00" not in server.plain_c2s and server.versions == []


@pytest.mark.parametrize("crl", ["root-inter.crl", "inter.crl"])
def test_a_crl_file_that_lacks_the_crl_of_an_authority_of_the_chain_fails_closed(
    arun, proxy, pki, dsn, crl
) -> None:
    server = proxy(certificate="inter-leaf-chain")
    with pytest.raises(dbapi.TLSError, match="unable to get certificate CRL"):
        arun(session(_chain_url(dsn, server, pki, sslcrl=pki.path(crl))))
    assert b"user\x00" not in server.plain_c2s


NON_VERIFYING = [
    {"sslmode": "require"},
    {"sslmode": "prefer"},
    {"sslmode": "allow"},
    {"ssl": "require"},
    {},
]


@pytest.mark.parametrize(
    "entry", ["asyncio.connect", "asyncio.create_pool", "sqlalchemy async url"]
)
@pytest.mark.parametrize(
    "mode", NON_VERIFYING, ids=lambda m: str(m) if m else "no sslmode"
)
def test_a_crl_that_nothing_verifies_against_is_refused_before_a_socket_is_opened(
    arun, listener, pki, entry, mode
) -> None:
    url = _listener_url(listener, sslcrl=pki.path("ca.crl"), **mode)
    error = _refused_before_a_socket(
        arun, listener, entry, url, dbapi.TLSError, "sslcrl"
    )
    assert "does not verify" in str(error)


def test_a_crl_goes_with_a_root_certificate_in_every_mode_that_then_verifies(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()
    for mode in ("require", "prefer"):
        url = url_of(dsn, server.port, sslmode=mode, sslrootcert=pki.ca, sslcrl=pki.crl)
        assert arun(session(url)) == 1
    _encrypted_n(server, 2)


def _encrypted_n(server: tls_support.TLSProxy, count: int) -> None:
    assert server.ssl_requests == count and len(server.versions) == count


def test_an_empty_crl_file_name_is_refused(arun, listener) -> None:
    with pytest.raises(dbapi.TLSError, match="sslcrl is empty"):
        arun(session(_listener_url(listener) + "?sslmode=verify-full&sslcrl="))
    assert listener.connections() == 0


# -- 11. an answer followed by more bytes is an injection ------------------------------------------------------------


def _settled(server: tls_support.TLSProxy) -> None:
    """Wait until the proxy has finished with every connection (it reads to the end)."""
    deadline = time.monotonic() + 5
    while server.active and time.monotonic() < deadline:
        time.sleep(0.01)
    assert server.active == 0


@pytest.mark.parametrize("answer", ["S_plus_extra", "N_plus_extra"])
@pytest.mark.parametrize(
    "mode", ["require", "prefer", "allow", "verify-ca", "verify-full"]
)
def test_an_answer_followed_by_more_bytes_in_one_segment_is_refused_and_nothing_is_sent(
    arun, proxy, pki, dsn, answer, mode
) -> None:
    server = proxy(answer=answer)
    url = url_of(dsn, server.port, sslmode=mode, sslrootcert=pki.ca)
    with pytest.raises(
        dbapi.TLSError, match="unencrypted data after the SSL negotiation"
    ):
        arun(session(url))
    _settled(server)
    assert server.ssl_requests == 1 and server.accepted == 1
    assert bytes(server.plain_c2s) == b"", "a startup message (or a handshake) was sent"
    assert server.versions == []


@pytest.mark.parametrize("mode", ["require", "prefer", "allow"])
def test_an_e_answer_is_an_error_and_never_a_reason_to_go_on_in_clear(
    arun, proxy, dsn, mode
) -> None:
    server = proxy(answer="garbage")
    with pytest.raises(
        dbapi.TLSError, match="answered the SSL negotiation with an error"
    ):
        arun(session(url_of(dsn, server.port, sslmode=mode)))
    _settled(server)
    assert server.accepted == 1, "the driver tried again, in clear"
    assert bytes(server.plain_c2s) == b"" and server.versions == []


# -- 12. the host forms verify-full checks ----------------------------------------------------------------------------


def _handshake(pki, certificate: str, host: str, mode: str = "verify-full") -> None:
    """A TLS handshake in memory between the driver's client context and a server context with
    ``certificate``: raises what the connection would, and needs no socket."""
    client = _tls.TLSConfig(mode, rootcert=pki.ca)._build()
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(
        pki.path(f"{certificate}.pem"), pki.path(f"{certificate}.key")
    )
    c_in, c_out, s_in, s_out = (ssl.MemoryBIO() for _ in range(4))
    c = client.wrap_bio(c_in, c_out, server_hostname=host)
    s = server.wrap_bio(s_in, s_out, server_side=True)
    done = [False, False]
    for _ in range(20):
        for index, side in enumerate((c, s)):
            if not done[index]:
                try:
                    side.do_handshake()
                    done[index] = True
                except ssl.SSLWantReadError:
                    pass
        s_in.write(c_out.read())
        c_in.write(s_out.read())
        if all(done):
            return
    raise AssertionError("the handshake did not finish")


HOST_FORMS = [
    # (host as written, certificate, the error that verification gives, or None)
    ("localhost", "server", None),
    ("LOCALHOST", "server", None),  # case-insensitive
    ("Localhost", "dnsonly", None),
    ("localhost.", "server", "Hostname mismatch"),  # OpenSSL does not strip the dot
    ("localhost.", "dnsonly", "Hostname mismatch"),
    ("127.0.0.1", "server", None),
    ("127.0.0.1", "dnsonly", "IP address mismatch"),
    ("::1", "ipv6", None),
    ("::1", "server", "IP address mismatch"),
    ("0:0:0:0:0:0:0:1", "ipv6", None),  # the same address, written out
    ("bücher.example", "idn", None),  # a unicode name is checked as its punycode
    ("xn--bcher-kva.example", "idn", None),
    ("BÜCHER.EXAMPLE", "idn", None),
    ("bücher.example.", "idn", "Hostname mismatch"),
    ("bücher.example", "server", "Hostname mismatch"),
    ("buecher.example", "idn", "Hostname mismatch"),
]


@pytest.mark.parametrize(
    ("host", "certificate", "failure"), HOST_FORMS, ids=lambda v: str(v)
)
def test_verify_full_checks_the_host_as_written(
    pki, host, certificate, failure
) -> None:
    config = _tls.TLSConfig("verify-full", rootcert=pki.ca)
    assert (
        config.server_hostname(host) == host
    )  # as written, never the resolved address
    if failure is None:
        _handshake(pki, certificate, host)
        return
    with pytest.raises(ssl.SSLCertVerificationError, match=failure):
        _handshake(pki, certificate, host)


def test_verify_ca_does_not_look_at_the_host(pki) -> None:
    for host, certificate in (
        ("localhost.", "server"),
        ("::1", "server"),
        ("buecher.example", "idn"),
    ):
        _handshake(pki, certificate, host, mode="verify-ca")


@pytest.mark.parametrize("host", ["LOCALHOST", "Localhost"])
def test_an_upper_case_host_matches_over_a_connection(
    arun, proxy, pki, dsn, host
) -> None:
    server = proxy()
    url = url_of(dsn, server.port, host, sslmode="verify-full", sslrootcert=pki.ca)
    assert arun(session(url)) == 1
    _encrypted(server)


def test_a_trailing_dot_host_does_not_match_over_a_connection(
    arun, proxy, pki, dsn
) -> None:
    """``localhost.`` resolves to the same address, and OpenSSL (the Python it is called from
    included) compares the name it is given with the certificate's, dot and all: the check
    fails, never passes by accident. Observed with OpenSSL 3.x."""
    server = proxy()
    url = url_of(
        dsn, server.port, "localhost.", sslmode="verify-full", sslrootcert=pki.ca
    )
    with pytest.raises(dbapi.TLSError, match="Hostname mismatch"):
        arun(session(url))
    assert b"user\x00" not in server.plain_c2s


def _can_bind_ipv6_loopback() -> bool:
    try:
        with socket.socket(socket.AF_INET6) as probe:
            probe.bind(("::1", 0))
        return True
    except OSError:
        return False


@pytest.mark.parametrize("certificate", ["ipv6", "server"])
def test_verify_full_checks_an_ipv6_literal_host_over_a_connection(
    arun, proxy, pki, dsn, certificate
) -> None:
    if not _can_bind_ipv6_loopback():
        pytest.skip(
            "this machine cannot bind ::1 (the handshake is covered in memory above)"
        )
    server = proxy(host="::1", certificate=certificate)
    url = url_of(dsn, server.port, "[::1]", sslmode="verify-full", sslrootcert=pki.ca)
    if certificate == "ipv6":
        assert arun(session(url)) == 1
        _encrypted(server)
    else:
        with pytest.raises(dbapi.TLSError, match="IP address mismatch"):
            arun(session(url))


@pytest.mark.parametrize(
    "spelling", ["bücher.example", "xn--bcher-kva.example", "BÜCHER.example"]
)
@pytest.mark.parametrize("certificate", ["idn", "server"])
def test_verify_full_checks_an_idn_host_over_a_connection(
    arun, proxy, pki, dsn, certificate, spelling
) -> None:
    """The host is written in unicode or in punycode; the name cannot be resolved, so the test's
    loop maps it to the proxy's address."""
    if arun.kind == "uvloop":
        pytest.skip(
            "uvloop resolves names inside libuv: the name cannot be mapped from Python"
        )
    server = proxy(certificate=certificate)
    url = url_of(dsn, server.port, quote(spelling, safe=""), sslmode="verify-full",
                 sslrootcert=pki.ca)  # fmt: skip

    async def go():
        loop = asyncio.get_running_loop()
        original = loop.getaddrinfo

        async def getaddrinfo(host, port, **kwargs):
            if host in (spelling, spelling.lower(), "xn--bcher-kva.example"):
                host = "127.0.0.1"
            return await original(host, port, **kwargs)

        loop.getaddrinfo = getaddrinfo
        return await session(url)

    if certificate == "idn":
        assert arun(go()) == 1
        _encrypted(server)
    else:
        with pytest.raises(dbapi.TLSError, match="Hostname mismatch"):
            arun(go())
