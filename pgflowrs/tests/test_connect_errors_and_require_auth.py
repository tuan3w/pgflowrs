"""A failed connect carries what the server said, and ``require_auth``.

Part 1: the server's ErrorResponse at connect (a bad password ``28P01``, a missing database
``3D000``, no pg_hba entry ``28000``, too many connections ``53300``) reaches the caller as
``sqlstate`` / ``pgcode`` / ``severity`` / ``detail`` / ``hint`` of an ``OperationalError`` through
the synchronous driver, the asyncio driver and both SQLAlchemy dialects, and such an error is
no lost connection to the pool. Errors that are not the server's (refused, DNS, ``require_auth``)
have no SQLSTATE.

Part 2: libpq's ``require_auth``: the engine checks the method the server asks for before it
sends anything. A scripted backend on a localhost socket plays the servers a real one cannot be
made to be (cleartext, md5, no authentication, a hostile downgrade) and records every byte the
client writes: after a refusal there must be none, and in particular no password.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from urllib.parse import quote, urlsplit

import pytest
import qa_support
from scripted_server import (
    AUTH_CLEARTEXT,
    AUTH_MD5,
    AUTH_SCRAM,
    GREETING,
    ScriptedServer,
    error,
)

import pgflowrs
from pgflowrs import asyncapi, dbapi

PASSWORD = "hunter2-the-password"


def _async_connect(dsn: str, **kwargs):
    return qa_support.run(asyncapi.connect(dsn, **kwargs))


def _sync_connect(dsn: str, **kwargs):
    return dbapi.connect(dsn, **kwargs)


def _async_fail(dsn: str, **kwargs):
    with pytest.raises(dbapi.Error) as info:
        _async_connect(dsn, **kwargs)
    return info.value


def _sync_fail(dsn: str, **kwargs):
    with pytest.raises(dbapi.Error) as info:
        _sync_connect(dsn, **kwargs)
    return info.value


FAILING = [pytest.param(_sync_fail, id="sync"), pytest.param(_async_fail, id="async")]


def _connect_and_close(connect, dsn: str, **kwargs) -> None:
    """Connect (``connect`` is one of the two helpers above) and close at once."""
    if connect is _sync_connect:
        connect(dsn, **kwargs).close()
        return

    async def go() -> None:
        await (await asyncapi.connect(dsn, **kwargs)).close()

    qa_support.run(go())


# -- part 1: what the server said ---------------------------------------------------------------


@pytest.mark.parametrize("fail", FAILING)
@pytest.mark.parametrize(
    ("code", "message", "detail", "hint"),
    [
        ("28P01", 'password authentication failed for user "alice"', None, None),
        ("28000", 'no pg_hba.conf entry for host "127.0.0.1", user "alice"', "because", "edit pg_hba.conf"),
        ("3D000", 'database "db" does not exist', None, None),
        ("53300", "sorry, too many clients already", None, None),
        ("57P03", "the database system is starting up", None, None),
        ("0P000", 'role "alice" does not exist', None, None),
    ],
)
def test_the_servers_error_fields_reach_the_exception(fail, code, message, detail, hint) -> None:
    with ScriptedServer([error(code, message, detail=detail, hint=hint)]) as server:
        exc = fail(server.dsn)
    assert type(exc) is dbapi.OperationalError
    assert exc.sqlstate == exc.pgcode == code
    assert exc.severity == "FATAL"
    assert exc.message_primary == message
    assert exc.detail == detail
    assert exc.hint == hint
    assert str(exc).startswith(f"connect: db error: FATAL: {message}")
    assert exc.pgerror == str(exc)


@pytest.mark.parametrize("fail", FAILING)
def test_failures_that_are_not_the_servers_have_no_sqlstate(fail) -> None:
    refused = fail("postgresql://u:p@127.0.0.1:1/db")
    nowhere = fail("postgresql://u:p@pgflowrs-no-such-host.invalid/db")
    for exc in (refused, nowhere):
        assert isinstance(exc, dbapi.OperationalError)
        assert exc.sqlstate is None and exc.pgcode is None
        assert exc.severity is None and exc.detail is None and exc.hint is None
        assert str(exc).startswith("connect: ")
    # the server hangs up before it answers
    with ScriptedServer([]) as server:
        gone = fail(server.dsn)
    assert gone.sqlstate is None and "connection closed" in str(gone)


def _admin(dsn: str):
    import psycopg2

    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    return conn


@pytest.fixture()
def role(dsn: str):
    """A login role with a password (and room for one connection) on the test server, as
    ``(name, url template)``; dropped afterwards. Its name holds the word ``closed``: a refused
    login for it must not read as a lost connection."""
    name = f"pgf_closed_{uuid.uuid4().hex[:8]}"
    admin = _admin(dsn)
    cur = admin.cursor()
    cur.execute(f"CREATE ROLE {name} LOGIN PASSWORD 'right-pw' CONNECTION LIMIT 1")
    parts = urlsplit(dsn)
    host = f"{parts.hostname}:{parts.port}" if parts.port else parts.hostname
    base = f"postgresql://{name}:{{pw}}@{host}{parts.path}"
    try:
        _sync_connect(base.format(pw="right-pw")).close()
    except dbapi.Error:
        cur.execute(f"DROP ROLE IF EXISTS {name}")
        admin.close()
        pytest.skip("the test server does not authenticate TCP logins by password")
    try:
        yield name, base
    finally:
        cur.execute(f"DROP ROLE IF EXISTS {name}")
        admin.close()


@pytest.mark.parametrize("fail", FAILING)
def test_a_wrong_password_is_28p01_from_a_real_server(fail, role) -> None:
    name, base = role
    exc = fail(base.format(pw="wrong-pw"))
    assert type(exc) is dbapi.OperationalError
    assert exc.sqlstate == exc.pgcode == "28P01"
    assert exc.severity == "FATAL"
    assert exc.message_primary == f'password authentication failed for user "{name}"'
    assert f'password authentication failed for user "{name}"' in str(exc)


@pytest.mark.parametrize("fail", FAILING)
def test_a_missing_database_is_3d000_from_a_real_server(fail, dsn: str) -> None:
    missing = urlsplit(dsn)._replace(path="/pgf_no_such_database_zz").geturl()
    exc = fail(missing)
    assert type(exc) is dbapi.OperationalError
    assert exc.sqlstate == exc.pgcode == "3D000"
    assert exc.severity == "FATAL"
    assert exc.message_primary == 'database "pgf_no_such_database_zz" does not exist'


def test_too_many_connections_for_a_role_is_53300(role) -> None:
    _name, base = role
    good = base.format(pw="right-pw")
    first = _sync_connect(good)
    try:
        for fail in (_sync_fail, _async_fail):
            exc = fail(good)
            assert type(exc) is dbapi.OperationalError
            assert exc.sqlstate == exc.pgcode == "53300", str(exc)
            assert exc.severity == "FATAL"
    finally:
        first.close()


def test_a_statement_error_carries_the_same_fields(dsn: str) -> None:
    sql = (
        "DO $$ BEGIN RAISE EXCEPTION 'boom' "
        "USING DETAIL = 'the detail', HINT = 'the hint', ERRCODE = '22012'; END $$"
    )
    expected = ("ERROR", "boom", "the detail", "the hint")
    conn = dbapi.connect(dsn)
    try:
        with pytest.raises(dbapi.DataError) as info:
            conn.cursor().execute(sql)
    finally:
        conn.close()
    exc = info.value
    assert exc.sqlstate == "22012"
    assert (exc.severity, exc.message_primary, exc.detail, exc.hint) == expected

    async def go():
        aconn = await asyncapi.connect(dsn)
        try:
            with pytest.raises(dbapi.DataError) as info:
                await aconn.cursor().execute(sql)
        finally:
            await aconn.close()
        return info.value

    exc = qa_support.run(go())
    assert (exc.severity, exc.message_primary, exc.detail, exc.hint) == expected


# -- SQLAlchemy: a refused login is not a disconnect ---------------------------------------------


@pytest.mark.parametrize(
    ("sqlstate", "text", "expected"),
    [
        ("28P01", 'connect: db error: FATAL: password authentication failed for user "closed"', False),
        ("28000", "connect: db error: FATAL: no pg_hba.conf entry (connection closed by policy)", False),
        ("3D000", 'connect: db error: FATAL: database "closed" does not exist', False),
        ("53300", "connect: db error: FATAL: sorry, too many clients already", False),
        ("42P01", 'relation "closed" does not exist', False),
        ("57P01", "db error: FATAL: terminating connection due to administrator command", True),
        ("57P02", "db error: WARNING: crash of another server process", True),
        ("40001", "db error: FATAL: terminating connection due to conflict with recovery", True),
        ("08006", "db error: connection failure", True),
        (None, "connection closed", True),
        (None, "connect: authentication error: the server asked for password; nothing was sent", False),
    ],
)
def test_the_dialect_does_not_take_a_refused_login_for_a_disconnect(sqlstate, text, expected) -> None:
    from pgflowrs.sqlalchemy_pgflowrs import PGDialect_pgflowrs

    exc = dbapi.OperationalError(text)
    exc.sqlstate = exc.pgcode = sqlstate
    assert PGDialect_pgflowrs().is_disconnect(exc, None, None) is expected


def test_a_refused_login_leaves_the_pool_alone_through_sqlalchemy(role) -> None:
    from sqlalchemy import create_engine, text
    from sqlalchemy.exc import OperationalError

    _name, base = role
    engine = create_engine(base.format(pw="wrong-pw").replace("postgresql://", "postgresql+pgflowrs://", 1))
    pool = engine.pool
    try:
        with pytest.raises(OperationalError) as info, engine.connect():
            pass
        assert info.value.orig.sqlstate == "28P01"
        assert info.value.connection_invalidated is False
        assert engine.pool is pool, "a refused login must not recreate the pool"
    finally:
        engine.dispose()
    good = create_engine(base.format(pw="right-pw").replace("postgresql://", "postgresql+pgflowrs://", 1))
    try:
        with good.connect() as c:
            assert c.execute(text("select 1")).scalar() == 1
    finally:
        good.dispose()


def test_a_refused_login_through_the_async_dialect(role) -> None:
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.ext.asyncio import create_async_engine

    _name, base = role

    async def go():
        url = base.format(pw="wrong-pw").replace("postgresql://", "postgresql+pgflowrs_async://", 1)
        engine = create_async_engine(url)
        pool = engine.pool
        try:
            with pytest.raises(OperationalError) as info:
                async with engine.connect():
                    pass
            assert info.value.orig.sqlstate == "28P01"
            assert info.value.connection_invalidated is False
            assert engine.pool is pool
        finally:
            await engine.dispose()

    qa_support.run(go())


# -- part 2: require_auth ------------------------------------------------------------------------


def _spell(style: str, server: ScriptedServer, value: str) -> tuple[str, dict]:
    """The same ``require_auth`` asked for in each of the ways a caller can."""
    if style == "url":
        return f"{server.dsn}?require_auth={quote(value, safe='')}", {}
    if style == "keyword-dsn":
        dsn = f"host=127.0.0.1 port={server.port} dbname=db user=alice password={PASSWORD} require_auth='{value}'"
        return dsn, {}
    return server.dsn, {"require_auth": value}


STYLES = ["url", "keyword-dsn", "keyword-argument"]


@pytest.mark.parametrize("fail", FAILING)
@pytest.mark.parametrize("style", STYLES)
@pytest.mark.parametrize(
    ("request_bytes", "offered", "value"),
    [
        (AUTH_CLEARTEXT, "password (cleartext)", "scram-sha-256"),
        (AUTH_MD5, "md5", "scram-sha-256"),
        (GREETING, "did not ask for authentication (none)", "scram-sha-256"),
        (AUTH_CLEARTEXT, "password (cleartext)", "md5,scram-sha-256"),
        (AUTH_CLEARTEXT, "password (cleartext)", "!password"),
        (AUTH_MD5, "md5", "password,none"),
        (AUTH_SCRAM, "scram-sha-256", "none"),
        (AUTH_SCRAM, "scram-sha-256", "password,md5"),
    ],
)
def test_require_auth_refuses_before_a_credential_is_sent(fail, style, request_bytes, offered, value) -> None:
    with ScriptedServer([request_bytes, GREETING]) as server:
        dsn, kwargs = _spell(style, server, value)
        exc = fail(dsn, **kwargs)
        wire = server.finish()
    assert wire == b"", f"the client wrote {wire!r} after the refused request"
    assert type(exc) is dbapi.OperationalError
    assert exc.sqlstate is None and exc.pgcode is None
    text = str(exc)
    assert text.startswith("connect: authentication error: "), text
    assert offered in text, text
    assert f"require_auth={value}" in text, text
    assert PASSWORD not in text


@pytest.mark.parametrize("style", STYLES)
@pytest.mark.parametrize(
    ("steps", "value", "sent"),
    [
        ([AUTH_CLEARTEXT, GREETING], "password", PASSWORD.encode()),
        ([AUTH_CLEARTEXT, GREETING], "password,md5,scram-sha-256,none", PASSWORD.encode()),
        ([AUTH_CLEARTEXT, GREETING], "!md5,!none,!scram-sha-256", PASSWORD.encode()),
        ([AUTH_MD5, GREETING], "md5", b"md5"),
        ([AUTH_MD5, GREETING], "scram-sha-256,md5", b"md5"),
        ([GREETING], "none", None),
        ([GREETING], "none,password", None),
        ([GREETING], "!password,!md5", None),
        ([AUTH_CLEARTEXT, GREETING], "", PASSWORD.encode()),  # empty: nothing is required
    ],
)
@pytest.mark.parametrize("connect", [_sync_connect, _async_connect], ids=["sync", "async"])
def test_require_auth_lets_the_accepted_methods_in(connect, style, steps, value, sent) -> None:
    with ScriptedServer(steps) as server:
        dsn, kwargs = _spell(style, server, value)
        _connect_and_close(connect, dsn, **kwargs)
        wire = server.finish()
    if sent is None:  # a server that asks for nothing is sent nothing but, at most, the goodbye
        assert wire in (b"", b"X\x00\x00\x00\x04"), wire
    else:
        assert sent in wire and wire.startswith(b"p")


def test_without_require_auth_the_downgrade_is_answered() -> None:
    # What require_auth exists to prevent: a server that asks for the weakest method is sent the
    # password, whatever the account's real method is.
    with ScriptedServer([AUTH_CLEARTEXT, GREETING]) as server:
        _sync_connect(server.dsn).close()
        wire = server.finish()
    assert PASSWORD.encode() in wire


@pytest.mark.parametrize("fail", FAILING)
def test_a_scram_exchange_the_server_does_not_finish_is_refused(fail) -> None:
    # AuthenticationOk right after the client's first SCRAM message: the server never proved it
    # knows the password verifier. Refused with or without require_auth.
    for kwargs in ({}, {"require_auth": "scram-sha-256"}):
        with ScriptedServer([AUTH_SCRAM, GREETING]) as server:
            exc = fail(server.dsn, **kwargs)
            server.finish()
        assert exc.sqlstate is None
        assert "before finishing the scram-sha-256 exchange" in str(exc)


@pytest.mark.parametrize("fail", FAILING)
@pytest.mark.parametrize("value", ["kerberos", "scram", "password,!md5", "!password,md5", "password,password"])
def test_an_invalid_require_auth_is_refused_before_any_connection(fail, value) -> None:
    with ScriptedServer([GREETING]) as server:
        exc = fail(server.dsn, require_auth=value)
        assert server.startup == b"", "the engine connected although the option is invalid"
    assert type(exc) is dbapi.OperationalError and exc.sqlstate is None
    assert "require_auth" in str(exc)


def test_require_auth_is_not_a_server_setting() -> None:
    dsn = "postgresql://u:p@127.0.0.1:1/db"
    for fail in (_sync_fail, _async_fail):
        assert "not a server setting" in str(fail(dsn, server_settings={"require_auth": "md5"}))


def test_the_last_require_auth_of_a_dsn_wins_and_a_keyword_overrides() -> None:
    with ScriptedServer([AUTH_CLEARTEXT]) as server:
        exc = _sync_fail(f"{server.dsn}?require_auth=password&require_auth=md5")
        server.finish()
    assert "require_auth=md5" in str(exc)
    with ScriptedServer([AUTH_CLEARTEXT, GREETING]) as server:
        _sync_connect(f"{server.dsn}?require_auth=md5", require_auth="password").close()
        server.finish()


def test_batch_refuses_a_require_auth_it_cannot_check() -> None:
    with pytest.raises(dbapi.NotSupportedError, match="require_auth is not supported by pgflowrs.Batch"):
        pgflowrs.Batch("postgresql://u:p@127.0.0.1:1/db?require_auth=scram-sha-256")


def test_a_pool_applies_require_auth_to_every_connection() -> None:
    async def go() -> None:
        with ScriptedServer([AUTH_CLEARTEXT]) as server:
            pool = asyncapi.create_pool(server.dsn, require_auth="scram-sha-256", max_size=2)
            try:
                with pytest.raises(dbapi.OperationalError, match="require_auth=scram-sha-256"):
                    async with pool.acquire():
                        pass
            finally:
                await pool.close()
            assert await asyncio.to_thread(server.finish) == b""
        with ScriptedServer([AUTH_CLEARTEXT, GREETING]) as server:
            pool = asyncapi.create_pool(f"{server.dsn}?require_auth=password", max_size=1)
            try:
                async with pool.acquire():
                    pass
            finally:
                await pool.close()
            assert (await asyncio.to_thread(server.finish)).startswith(b"p")

    qa_support.run(go())


@pytest.mark.parametrize("where", ["query", "connect_args"])
def test_require_auth_through_sqlalchemy(where) -> None:
    from sqlalchemy import create_engine
    from sqlalchemy.exc import OperationalError

    with ScriptedServer([AUTH_CLEARTEXT]) as server:
        url = server.dsn.replace("postgresql://", "postgresql+pgflowrs://", 1)
        if where == "query":
            engine = create_engine(f"{url}?require_auth=scram-sha-256")
        else:
            engine = create_engine(url, connect_args={"require_auth": "scram-sha-256"})
        pool = engine.pool
        try:
            with pytest.raises(OperationalError) as info, engine.connect():
                pass
            assert engine.pool is pool, "a refused method must not recreate the pool"
        finally:
            engine.dispose()
        wire = server.finish()
    assert wire == b""
    assert info.value.orig.sqlstate is None
    assert "require_auth=scram-sha-256" in str(info.value.orig)
    assert info.value.connection_invalidated is False


def test_require_auth_through_the_async_dialect() -> None:
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.ext.asyncio import create_async_engine

    async def go() -> bytes:
        with ScriptedServer([AUTH_MD5]) as server:
            url = server.dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1)
            engine = create_async_engine(f"{url}?require_auth=scram-sha-256")
            try:
                with pytest.raises(OperationalError) as info:
                    async with engine.connect():
                        pass
            finally:
                await engine.dispose()
            assert "require_auth=scram-sha-256" in str(info.value.orig)
            return await asyncio.to_thread(server.finish)

    assert qa_support.run(go()) == b""


# -- require_auth against real servers -----------------------------------------------------------


def test_the_test_server_connects_with_every_method_allowed(dsn: str) -> None:
    conn = dbapi.connect(dsn, require_auth="password,md5,scram-sha-256,none")
    try:
        cur = conn.cursor()
        cur.execute("select 1")
        assert cur.fetchone()[0] == 1
    finally:
        conn.close()
    _connect_and_close(_async_connect, dsn, require_auth="password,md5,scram-sha-256,none")


def test_a_policy_that_allows_nothing_is_refused_by_the_client(dsn: str) -> None:
    exc = _sync_fail(dsn, require_auth="!password,!md5,!scram-sha-256,!none")
    assert exc.sqlstate is None and "require_auth=" in str(exc)
    assert "accepts only: nothing" in str(exc)


AUTH_PORT = os.environ.get("PGFLOWRS_TEST_AUTH_PORT")


@pytest.mark.skipif(not AUTH_PORT, reason="needs engine/tests/auth_server.sh start (PGFLOWRS_TEST_AUTH_PORT)")
@pytest.mark.parametrize(
    ("role_name", "password", "method"),
    [
        ("u_md5", "pw_md5", "md5"),
        ("u_clear", "pw_clear", "password"),
        ("u_scram", "pw_scram", "scram-sha-256"),
        ("u_trust", "", "none"),
    ],
)
def test_require_auth_against_each_method_of_a_real_server(role_name, password, method) -> None:
    login = f"{role_name}:{password}" if password else role_name
    base = f"postgresql://{login}@127.0.0.1:{AUTH_PORT}/postgres"
    for connect in (_sync_connect, _async_connect):
        _connect_and_close(connect, base, require_auth=method)
    for other in {"md5", "password", "scram-sha-256", "none"} - {method}:
        for fail in (_sync_fail, _async_fail):
            exc = fail(base, require_auth=other)
            assert exc.sqlstate is None and f"require_auth={other}" in str(exc), str(exc)
    if password:  # a wrong password is still the server's 28P01 under the right policy
        exc = _sync_fail(base.replace(f":{password}@", ":nope@"), require_auth=method)
        assert exc.sqlstate == "28P01"
