"""TLS on the asyncio driver (``pgflowrs.asyncapi``, the ORM, the async SQLAlchemy dialect).

Most tests put a TLS-terminating proxy (``tls_support.TLSProxy``) in front of the test PostgreSQL:
it answers the driver's ``SSLRequest``, completes a handshake with a certificate made by the
``openssl`` CLI, and pipes the decrypted bytes to the plain server, recording what it saw. Every
scenario runs on asyncio and on uvloop. ``test_postgres_with_ssl_on`` runs against a real
PostgreSQL started in Docker with ``ssl=on`` and ``hostssl`` only (skipped without Docker).
"""

from __future__ import annotations

import asyncio
import os
import socket
import ssl
import sys
import time
from urllib.parse import urlencode, urlsplit

import pytest

sa = pytest.importorskip("sqlalchemy")

import qa_support
import tls_support
from chaos import ChaosProxy
from sqlalchemy import Integer, LargeBinary, String, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

from pgflowrs import asyncapi, dbapi
from pgflowrs.orm import Orm

pytestmark = pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="the TLS proxy of the tests needs StreamWriter.start_tls (3.11)",
)

SECRET = "pgf071-secret-marker"


# -- fixtures -------------------------------------------------------------------------------------


def unavailable(reason: str) -> None:
    """Skip, or fail where ``PGFLOWRS_TLS_REQUIRE=1`` (CI): the tests must not go quiet there."""
    if os.environ.get("PGFLOWRS_TLS_REQUIRE") == "1":
        pytest.fail(reason)
    pytest.skip(reason)


@pytest.fixture(scope="session")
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


def url_of(dsn: str, port: int, host: str = "localhost", **params) -> str:
    """The test DSN pointed at ``host:port`` with ``params`` as its query."""
    parts = urlsplit(dsn)
    userinfo = parts.netloc.rpartition("@")[0]
    base = f"postgresql://{userinfo + '@' if userinfo else ''}{host}:{port}{parts.path}"
    return f"{base}?{urlencode(params)}" if params else base


def _context(pki, **options) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=pki.ca)
    for name, value in options.items():
        setattr(context, name, value)
    return context


async def one(conn, sql: str = "SELECT 1", params=()):
    cur = conn.cursor()
    await cur.execute(sql, params)
    return (await cur.fetchall())[0][0]


async def session(url: str, **kwargs):
    """Connect, run a statement, close; the statement's value."""
    conn = await asyncapi.connect(url, **kwargs)
    try:
        return await one(conn)
    finally:
        await conn.close()


def _encrypted(server: tls_support.TLSProxy) -> None:
    assert server.ssl_requests == 1 and len(server.versions) == 1
    assert server.versions[0] in ("TLSv1.2", "TLSv1.3")
    assert (
        b"user\x00" in server.plain_c2s
    )  # the startup message arrived inside the session


# -- the modes -------------------------------------------------------------------------------------

SUCCESS = {
    "prefer": lambda pki: {"sslmode": "prefer"},
    "allow": lambda pki: {"sslmode": "allow"},
    "require": lambda pki: {"sslmode": "require"},
    "require with a root certificate verifies": lambda pki: {
        "sslmode": "require",
        "sslrootcert": pki.ca,
    },
    "verify-ca": lambda pki: {"sslmode": "verify-ca", "sslrootcert": pki.ca},
    "verify-full": lambda pki: {"sslmode": "verify-full", "sslrootcert": pki.ca},
    "ssl=require": lambda pki: {"ssl": "require"},
    "ssl=verify-full": lambda pki: {"ssl": "verify-full", "sslrootcert": pki.ca},
    "ssl=true is verify-full": lambda pki: {"ssl": "true", "sslrootcert": pki.ca},
    "a root certificate alone": lambda pki: {"sslrootcert": pki.ca},
}


@pytest.mark.parametrize("mode", SUCCESS)
def test_every_mode_that_can_succeed_connects_over_tls(
    arun, proxy, pki, dsn, mode
) -> None:
    server = proxy()
    assert arun(session(url_of(dsn, server.port, **SUCCESS[mode](pki)))) == 1
    _encrypted(server)


@pytest.mark.parametrize("mode", SUCCESS)
def test_the_same_parameters_as_keyword_arguments(arun, proxy, pki, dsn, mode) -> None:
    server = proxy()
    assert arun(session(url_of(dsn, server.port), **SUCCESS[mode](pki))) == 1
    _encrypted(server)


def test_disable_and_no_parameter_never_ask_for_tls(arun, proxy, pki, dsn) -> None:
    server = proxy()
    assert arun(session(url_of(dsn, server.port, sslmode="disable"))) == 1
    assert arun(session(url_of(dsn, server.port))) == 1
    assert arun(session(url_of(dsn, server.port), ssl=False)) == 1
    assert server.ssl_requests == 0 and server.versions == [] and server.accepted == 3


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1"])
def test_verify_full_matches_a_dns_name_and_an_ip_address(
    arun, proxy, pki, dsn, host
) -> None:
    server = proxy()
    url = url_of(dsn, server.port, host, sslmode="verify-full", sslrootcert=pki.ca)
    assert arun(session(url)) == 1
    _encrypted(server)


def test_the_host_name_checked_is_the_one_written_not_the_resolved_address(
    arun, proxy, pki, dsn
) -> None:
    """The certificate is for the DNS name ``localhost`` only: connecting to ``localhost``
    verifies (it resolves to 127.0.0.1, which is in no SAN), connecting to the address does not."""
    server = proxy(certificate="dnsonly")
    params = {"sslmode": "verify-full", "sslrootcert": pki.ca}
    assert arun(session(url_of(dsn, server.port, "localhost", **params))) == 1
    with pytest.raises(dbapi.TLSError, match="mismatch"):
        arun(session(url_of(dsn, server.port, "127.0.0.1", **params)))


# -- what verification rejects ---------------------------------------------------------------------


def _case(label, certificate, params, host, failure):
    return pytest.param(certificate, params, host, failure, id=label)


CASES = [
    # (certificate the server shows, parameters, host, expected error fragment or None)
    _case(
        "good-verify-full",
        "server",
        lambda p: {"sslmode": "verify-full", "sslrootcert": p.ca},
        "localhost",
        None,
    ),
    _case(
        "rogue-require-is-not-verified",
        "rogue",
        lambda p: {"sslmode": "require"},
        "localhost",
        None,
    ),
    _case(
        "rogue-prefer-is-not-verified",
        "rogue",
        lambda p: {"sslmode": "prefer"},
        "localhost",
        None,
    ),
    _case(
        "rogue-verify-ca-with-its-own-root",
        "rogue",
        lambda p: {"sslmode": "verify-ca", "sslrootcert": p.rogue_ca},
        "localhost",
        None,
    ),
    _case(
        "rogue-verify-ca",
        "rogue",
        lambda p: {"sslmode": "verify-ca", "sslrootcert": p.ca},
        "localhost",
        "CERTIFICATE_VERIFY_FAILED",
    ),
    _case(
        "rogue-verify-full",
        "rogue",
        lambda p: {"sslmode": "verify-full", "sslrootcert": p.ca},
        "localhost",
        "CERTIFICATE_VERIFY_FAILED",
    ),
    _case(
        "rogue-require-with-a-root-is-verify-ca",
        "rogue",
        lambda p: {"sslmode": "require", "sslrootcert": p.ca},
        "localhost",
        "CERTIFICATE_VERIFY_FAILED",
    ),
    _case(
        "rogue-ssl-true",
        "rogue",
        lambda p: {"ssl": "true", "sslrootcert": p.ca},
        "localhost",
        "CERTIFICATE_VERIFY_FAILED",
    ),
    _case(
        "wronghost-require",
        "wronghost",
        lambda p: {"sslmode": "require"},
        "localhost",
        None,
    ),
    _case(
        "wronghost-verify-ca-does-not-check-the-name",
        "wronghost",
        lambda p: {"sslmode": "verify-ca", "sslrootcert": p.ca},
        "localhost",
        None,
    ),
    _case(
        "wronghost-verify-full-name",
        "wronghost",
        lambda p: {"sslmode": "verify-full", "sslrootcert": p.ca},
        "localhost",
        "Hostname mismatch",
    ),
    _case(
        "wronghost-verify-full-ip",
        "wronghost",
        lambda p: {"sslmode": "verify-full", "sslrootcert": p.ca},
        "127.0.0.1",
        "mismatch",
    ),
    _case(
        "expired-require-is-not-verified",
        "expired",
        lambda p: {"sslmode": "require"},
        "localhost",
        None,
    ),
    _case(
        "expired-verify-ca",
        "expired",
        lambda p: {"sslmode": "verify-ca", "sslrootcert": p.ca},
        "localhost",
        "certificate has expired",
    ),
    _case(
        "expired-verify-full",
        "expired",
        lambda p: {"sslmode": "verify-full", "sslrootcert": p.ca},
        "localhost",
        "certificate has expired",
    ),
    _case(
        "revoked-without-a-crl",
        "revoked",
        lambda p: {"sslmode": "verify-ca", "sslrootcert": p.ca},
        "localhost",
        None,
    ),
    _case(
        "revoked-with-the-crl",
        "revoked",
        lambda p: {"sslmode": "verify-ca", "sslrootcert": p.ca, "sslcrl": p.crl},
        "localhost",
        "certificate revoked",
    ),
    _case(
        "good-with-the-crl",
        "server",
        lambda p: {"sslmode": "verify-ca", "sslrootcert": p.ca, "sslcrl": p.crl},
        "localhost",
        None,
    ),
]


@pytest.mark.parametrize(("certificate", "params", "host", "failure"), CASES)
def test_verification_follows_the_mode(
    arun, proxy, pki, dsn, certificate, params, host, failure
) -> None:
    server = proxy(certificate=certificate)
    url = url_of(dsn, server.port, host, **params(pki))
    if failure is None:
        assert arun(session(url)) == 1
        return
    with pytest.raises(dbapi.TLSError) as caught:
        arun(session(url))
    assert "TLS handshake failed" in str(caught.value) and failure in str(caught.value)
    assert isinstance(caught.value, dbapi.OperationalError)
    assert (
        b"user\x00" not in server.plain_c2s
    )  # nothing was sent to a server that failed verification


# -- the server does not do TLS ---------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["require", "verify-ca", "verify-full"])
def test_a_server_answering_n_fails_the_modes_that_need_tls(
    arun, proxy, pki, dsn, mode
) -> None:
    server = proxy(answer="N")
    with pytest.raises(
        dbapi.TLSError, match="does not support SSL, but SSL was required"
    ):
        arun(session(url_of(dsn, server.port, sslmode=mode, sslrootcert=pki.ca)))
    assert (
        b"user\x00" not in server.plain_c2s
    )  # no startup message, no password, in clear


@pytest.mark.parametrize("mode", ["prefer", "allow"])
def test_a_server_answering_n_is_served_in_clear_by_prefer_and_allow(
    arun, proxy, pki, dsn, mode
) -> None:
    server = proxy(answer="N")
    assert arun(session(url_of(dsn, server.port, sslmode=mode))) == 1
    assert server.ssl_requests == 1 and server.versions == []


def test_an_ssl_context_never_falls_back_to_clear(arun, proxy, pki, dsn) -> None:
    server = proxy(answer="N")
    with pytest.raises(dbapi.TLSError, match="SSL was required"):
        arun(session(url_of(dsn, server.port), ssl=_context(pki)))
    assert b"user\x00" not in server.plain_c2s


def test_an_answer_that_is_neither_s_nor_n_fails(arun, proxy, pki, dsn) -> None:
    server = proxy(answer="garbage")
    for mode in ("require", "prefer"):
        with pytest.raises(dbapi.TLSError, match="answered the SSL negotiation with an error"):
            arun(session(url_of(dsn, server.port, sslmode=mode)))


def test_a_connection_reset_in_the_middle_of_the_handshake_is_an_error_not_a_hang(
    arun, proxy, pki, dsn
) -> None:
    server = proxy(answer="reset")
    for mode in ("require", "verify-full"):
        with pytest.raises(dbapi.Error):
            arun(
                session(url_of(dsn, server.port, sslmode=mode, sslrootcert=pki.ca)),
                timeout=30,
            )


@pytest.mark.parametrize("answer", ["silent", "hang"])
def test_connect_timeout_covers_the_tls_negotiation(
    arun, proxy, pki, dsn, answer
) -> None:
    """A server that never answers the SSLRequest, or never finishes the handshake, ends at
    ``connect_timeout``, not never."""
    server = proxy(answer=answer)
    start = time.monotonic()
    with pytest.raises(dbapi.DatabaseError, match="timeout expired"):
        arun(
            session(url_of(dsn, server.port, sslmode="require", connect_timeout=1)),
            timeout=30,
        )
    assert time.monotonic() - start < 10


def test_connection_options_work_over_tls(arun, proxy, pki, dsn) -> None:
    server = proxy()
    url = url_of(
        dsn, server.port, sslmode="require", connect_timeout=10, keepalives=1,
        keepalives_idle=30, keepalives_interval=10, application_name="pgf071",
    )  # fmt: skip

    async def go() -> None:
        conn = await asyncapi.connect(
            url, server_settings={"search_path": "public"}, lazy_begin=True
        )
        try:
            assert (
                await one(conn, "SELECT current_setting('application_name')")
                == "pgf071"
            )
            assert await one(conn, "SHOW search_path") == "public"
            sock = conn._state.transport.get_extra_info("socket")
            assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) == 1
        finally:
            await conn.close()

    arun(go())
    _encrypted(server)


def test_the_next_server_of_a_list_is_tried_when_the_first_fails_tls(
    arun, proxy, pki, dsn
) -> None:
    refusing = proxy(answer="N")
    good = proxy()
    userinfo = urlsplit(dsn).netloc.rpartition("@")[0]
    url = (
        f"postgresql://{userinfo}@localhost:{refusing.port},localhost:{good.port}"
        f"{urlsplit(dsn).path}?sslmode=require"
    )
    assert arun(session(url)) == 1
    assert refusing.ssl_requests == 1 and good.versions


# -- client certificates, versions, server name ------------------------------------------------------


def test_a_client_certificate_is_presented(arun, proxy, pki, dsn) -> None:
    server = proxy(client_ca="ca.pem")
    url = url_of(
        dsn,
        server.port,
        sslmode="verify-full",
        sslrootcert=pki.ca,
        sslcert=pki.path("client.pem"),
        sslkey=pki.path("client.key"),
    )
    assert arun(session(url)) == 1
    assert server.client_subjects == ["pgflowrs-client"]


def test_a_certificate_and_key_in_one_file_and_an_encrypted_key(
    arun, proxy, pki, dsn
) -> None:
    server = proxy(client_ca="ca.pem")
    both = pki.directory / "client-both.pem"
    both.write_text(
        (pki.directory / "client.pem").read_text()
        + (pki.directory / "client.key").read_text()
    )
    assert (
        arun(session(url_of(dsn, server.port, sslmode="require", sslcert=str(both))))
        == 1
    )
    url = url_of(
        dsn,
        server.port,
        sslmode="require",
        sslcert=pki.path("client.pem"),
        sslkey=pki.path("client-enc.key"),
        sslpassword="secret",
    )
    assert arun(session(url)) == 1
    assert server.client_subjects == ["pgflowrs-client"] * 2


def test_a_server_that_wants_a_client_certificate_rejects_a_client_without(
    arun, proxy, pki, dsn
) -> None:
    server = proxy(client_ca="ca.pem")
    with pytest.raises(dbapi.Error):
        arun(session(url_of(dsn, server.port, sslmode="require")), timeout=30)
    assert b"user\x00" not in server.plain_c2s


def test_a_wrong_key_password_and_an_orphan_key_are_named(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()
    wrong = url_of(
        dsn,
        server.port,
        sslcert=pki.path("client.pem"),
        sslkey=pki.path("client-enc.key"),
        sslpassword="nope",
    )
    with pytest.raises(dbapi.TLSError, match="could not set up TLS"):
        arun(session(wrong))
    with pytest.raises(dbapi.TLSError, match="sslkey is set without sslcert"):
        arun(
            session(
                url_of(
                    dsn, server.port, sslmode="require", sslkey=pki.path("client.key")
                )
            )
        )
    with pytest.raises(dbapi.TLSError, match="could not set up TLS"):
        arun(
            session(
                url_of(
                    dsn,
                    server.port,
                    sslmode="verify-ca",
                    sslrootcert=pki.path("missing.pem"),
                )
            )
        )
    assert server.accepted == 0 or server.versions == []


def test_tls_1_2_and_1_3_are_spoken_and_older_versions_are_refused(
    arun, proxy, pki, dsn
) -> None:
    server = proxy(max_version=ssl.TLSVersion.TLSv1_2)
    assert arun(session(url_of(dsn, server.port, sslmode="require"))) == 1
    assert server.versions == ["TLSv1.2"]
    try:
        old = proxy(
            min_version=ssl.TLSVersion.TLSv1, max_version=ssl.TLSVersion.TLSv1_1
        )
        control = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        control.check_hostname = False
        control.verify_mode = ssl.CERT_NONE
        control.minimum_version = ssl.TLSVersion.TLSv1
        control.set_ciphers("DEFAULT:@SECLEVEL=0")
        with socket.create_connection(("127.0.0.1", old.port)) as raw:
            raw.sendall(tls_support.SSL_REQUEST)
            assert raw.recv(1) == b"S"
            with control.wrap_socket(raw) as tls:
                assert tls.version() in ("TLSv1", "TLSv1.1")
    except (ssl.SSLError, OSError, ValueError, AssertionError):
        pytest.skip(
            "this OpenSSL cannot speak TLS 1.0/1.1: the refusal cannot be shown"
        )
    with pytest.raises(
        dbapi.Error
    ):  # the server resets the connection: the client offered 1.2+ only
        arun(session(url_of(dsn, old.port, sslmode="require")), timeout=30)
    for _ in range(50):
        if old.handshake_errors:
            break
        time.sleep(0.1)
    assert any("UNSUPPORTED_PROTOCOL" in error for error in old.handshake_errors)


def test_the_server_name_is_sent_unless_sslsni_is_off(arun, proxy, pki, dsn) -> None:
    server = proxy()
    arun(session(url_of(dsn, server.port, sslmode="require")))
    arun(session(url_of(dsn, server.port, sslmode="require", sslsni="0")))
    arun(session(url_of(dsn, server.port, "127.0.0.1", sslmode="require")))
    assert server.sni == ["localhost", None, None]  # an IP address is no server name


# -- the ssl.SSLContext object ------------------------------------------------------------------------


def test_an_ssl_context_is_used_as_given(arun, proxy, pki, dsn) -> None:
    server = proxy()
    assert arun(session(url_of(dsn, server.port), ssl=_context(pki))) == 1
    assert server.versions[-1] in ("TLSv1.2", "TLSv1.3")
    rogue = proxy(certificate="rogue")
    with pytest.raises(dbapi.TLSError, match="CERTIFICATE_VERIFY_FAILED"):
        arun(session(url_of(dsn, rogue.port), ssl=_context(pki)))
    lax = _context(pki, check_hostname=False, verify_mode=ssl.CERT_NONE)
    assert arun(session(url_of(dsn, rogue.port), ssl=lax)) == 1
    wrong_name = proxy(certificate="wronghost")
    with pytest.raises(dbapi.TLSError, match="mismatch"):
        arun(session(url_of(dsn, wrong_name.port), ssl=_context(pki)))
    assert (
        arun(
            session(
                url_of(dsn, wrong_name.port), ssl=_context(pki, check_hostname=False)
            )
        )
        == 1
    )


# -- everything that has a connection works over TLS ----------------------------------------------------


class Base(DeclarativeBase):
    pass


class Doc(Base):
    __tablename__ = "pgf071_doc"
    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String)
    body = mapped_column(JSONB)
    blob = mapped_column(LargeBinary)


@pytest.fixture()
def doc_table(dsn):
    async def ddl(sql: str) -> None:
        conn = await asyncapi.connect(dsn)
        try:
            await conn.cursor().execute(sql)
            await conn.commit()
        finally:
            await conn.close()

    asyncio.run(ddl("DROP TABLE IF EXISTS pgf071_doc"))
    asyncio.run(
        ddl(
            "CREATE TABLE pgf071_doc (id integer PRIMARY KEY, name text, body jsonb, blob bytea)"
        )
    )
    yield
    asyncio.run(ddl("DROP TABLE IF EXISTS pgf071_doc"))


def secure_url(dsn: str, server, pki, **params) -> str:
    return url_of(dsn, server.port, sslmode="verify-full", sslrootcert=pki.ca, **params)


def test_statements_prepared_statements_and_big_values_over_tls(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()

    async def go() -> None:
        conn = await asyncapi.connect(secure_url(dsn, server, pki))
        try:
            for i in range(60):  # the same statement again and again: prepared once
                assert await one(conn, "SELECT %s::int + %s::int", (i, 1)) == i + 1
            big = "x" * (5 * 1024 * 1024)
            assert await one(conn, "SELECT %s::text", (big,)) == big
            assert len(await one(conn, "SELECT repeat('é', 3000000)")) == 3000000
            blob = os.urandom(5 * 1024 * 1024)
            assert await one(conn, "SELECT %s::bytea", (blob,)) == blob
            results = await conn.pipeline(
                [(f"SELECT {i}::int, %s::text", (str(i),)) for i in range(40)]
            )
            assert [r.rows[0][0] for r in results] == list(range(40))
            assert [r.rows[0][1] for r in results] == [str(i) for i in range(40)]
            await conn.cursor().execute("CREATE TEMP TABLE pgf071_t (i int)")
            cur = conn.cursor()
            await cur.executemany(
                "INSERT INTO pgf071_t VALUES (%s)", [(i,) for i in range(2000)]
            )
            assert await one(conn, "SELECT count(*) FROM pgf071_t") == 2000
            await conn.rollback()
        finally:
            await conn.close()

    arun(go())
    _encrypted(server)


def test_server_side_cursors_and_notices_over_tls(arun, proxy, pki, dsn) -> None:
    server = proxy()

    async def go() -> None:
        conn = await asyncapi.connect(secure_url(dsn, server, pki))
        try:
            cur = conn.cursor("pgf071_cursor")
            await cur.execute("SELECT g FROM generate_series(1, 5000) g")
            total = 0
            while rows := await cur.fetchmany(700):
                total += len(rows)
            assert total == 5000
            await conn.rollback()
        finally:
            await conn.close()

    arun(go())


def test_a_pool_serves_many_tasks_over_tls(arun, proxy, pki, dsn) -> None:
    server = proxy()

    async def go() -> None:
        pool = asyncapi.create_pool(secure_url(dsn, server, pki), max_size=5)
        try:

            async def task(i: int) -> int:
                async with pool.acquire() as conn:
                    return await one(conn, "SELECT %s::int", (i,))

            assert await asyncio.gather(*[task(i) for i in range(200)]) == list(
                range(200)
            )
            assert await asyncio.gather(*[task(i) for i in range(64)]) == list(
                range(64)
            )
        finally:
            await pool.close()

    arun(go())
    assert 1 <= server.accepted <= 5 and len(server.versions) == server.accepted


def test_cancelling_a_statement_leaves_the_tls_connection_usable(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()

    async def go() -> None:
        conn = await asyncapi.connect(secure_url(dsn, server, pki))
        try:
            cur = conn.cursor()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(cur.execute("SELECT pg_sleep(2)"), 0.3)
            assert await one(conn, "SELECT 42") == 42
            for _ in range(5):
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        conn.cursor().execute("SELECT pg_sleep(0.5)"), 0.05
                    )
            assert await one(conn, "SELECT 43") == 43
        finally:
            await conn.close()

    arun(go())
    assert server.accepted == 1


def test_a_connection_dropped_by_the_server_mid_query_is_the_usual_error_and_the_pool_recovers(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()

    async def go() -> None:
        pool = asyncapi.create_pool(secure_url(dsn, server, pki), max_size=3)
        try:
            async with pool.acquire() as conn:
                assert await one(conn) == 1
            running = asyncio.ensure_future(_sleep_on(pool))
            await asyncio.sleep(0.4)
            server.kill_all()
            with pytest.raises(dbapi.Error):
                await asyncio.wait_for(running, 20)
            for _ in range(
                5
            ):  # the pool gave the dead connection up and opens new ones
                async with pool.acquire() as conn:
                    assert await one(conn, "SELECT 7") == 7
            assert await asyncio.gather(*[_value(pool, i) for i in range(30)]) == list(
                range(30)
            )
        finally:
            await pool.close()

    async def _sleep_on(pool) -> None:
        async with pool.acquire() as conn:
            await one(conn, "SELECT pg_sleep(10)")

    async def _value(pool, i: int) -> int:
        async with pool.acquire() as conn:
            return await one(conn, "SELECT %s::int", (i,))

    arun(go())
    assert server.accepted >= 2


def test_an_idle_connection_dropped_by_the_server_is_replaced(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()

    async def go() -> None:
        pool = asyncapi.create_pool(secure_url(dsn, server, pki), max_size=2)
        try:
            async with pool.acquire() as conn:
                assert await one(conn) == 1
            server.kill_all()
            await asyncio.sleep(0.3)
            async with pool.acquire() as conn:
                assert await one(conn, "SELECT 2") == 2
        finally:
            await pool.close()

    arun(go())
    assert server.accepted == 2


def test_the_orm_over_tls(arun, proxy, pki, dsn, doc_table) -> None:
    server = proxy()

    async def go() -> None:
        engine = create_async_engine(
            secure_url(dsn, server, pki).replace(
                "postgresql://", "postgresql+pgflowrs_async://", 1
            ),
            pool_size=4,
        )
        orm = Orm(engine)
        try:
            await orm.insert(
                Doc,
                {
                    "id": 1,
                    "name": "one",
                    "body": {"a": [1, 2, {"b": None}]},
                    "blob": b"\x00\x01",
                },
            )
            got = await orm.get(Doc, 1)
            assert (
                got.name == "one"
                and got.body == {"a": [1, 2, {"b": None}]}
                and got.blob == b"\x00\x01"
            )
            rows = [
                {"id": i, "name": f"n{i}", "body": {"i": i}, "blob": None}
                for i in range(2, 1002)
            ]
            assert await orm.insert_many(Doc, rows) == 1000
            assert await orm.count(Doc) == 1001
            assert [r.id for r in await orm.find(Doc, where={"name": "n5"})] == [5]
            import json

            listed = json.loads(await orm.find_json(Doc, order_by=["id"], limit=3))
            assert [d["id"] for d in listed] == [1, 2, 3] and listed[1]["body"] == {
                "i": 2
            }
            again = json.loads(await orm.find_json(Doc, order_by=["id"], limit=3))
            assert again == listed
            assert await asyncio.gather(
                *[orm.get(Doc, i % 1000 + 1) for i in range(64)]
            )
            big = "y" * (5 * 1024 * 1024)
            await orm.update(Doc, 1, {"name": big})
            assert (await orm.get(Doc, 1)).name == big
            async with orm.transaction() as tx:
                await tx.insert(Doc, {"id": 5000, "name": "tx"})
                assert (await tx.get(Doc, 5000)).name == "tx"
            assert (await orm.get(Doc, 5000)).name == "tx"
            with pytest.raises(Exception):  # noqa: B017
                async with orm.transaction() as tx:
                    await tx.insert(Doc, {"id": 5001, "name": "rolled back"})
                    raise RuntimeError("abort")
            assert await orm.get(Doc, 5001) is None
        finally:
            await orm.close()
            await engine.dispose()

    arun(go())
    assert server.accepted <= 4 and len(server.versions) == server.accepted


def test_the_orm_takes_the_tls_parameters_of_connect_args(
    arun, proxy, pki, dsn, doc_table
) -> None:
    server = proxy()

    async def go() -> None:
        engine = create_async_engine(
            url_of(dsn, server.port).replace(
                "postgresql://", "postgresql+pgflowrs_async://", 1
            ),
            connect_args={"ssl": _context(pki)},
        )
        orm = Orm(engine)
        try:
            await orm.insert(Doc, {"id": 1, "name": "x"})
            assert (await orm.get(Doc, 1)).name == "x"
        finally:
            await orm.close()
            await engine.dispose()

    arun(go())
    assert server.versions and server.ssl_requests == server.accepted


def test_the_async_sqlalchemy_dialect_over_tls(arun, proxy, pki, dsn) -> None:
    server = proxy()
    url = secure_url(dsn, server, pki).replace(
        "postgresql://", "postgresql+pgflowrs_async://", 1
    )

    async def go() -> None:
        for engine in (
            create_async_engine(url),
            create_async_engine(
                url_of(dsn, server.port).replace(
                    "postgresql://", "postgresql+pgflowrs_async://", 1
                ),
                connect_args={"ssl": _context(pki)},
            ),
            create_async_engine(
                url_of(dsn, server.port, sslmode="require").replace(
                    "postgresql://", "postgresql+pgflowrs_async://", 1
                )
            ),
        ):
            try:
                async with engine.connect() as conn:
                    assert (
                        await conn.execute(text("SELECT :a + 1"), {"a": 41})
                    ).scalar() == 42
                async with engine.begin() as conn:
                    await conn.execute(text("SELECT 1"))
            finally:
                await engine.dispose()

    arun(go())
    assert server.versions


def test_fastdb_over_tls(arun, proxy, pki, dsn) -> None:
    from sqlalchemy import select

    from pgflowrs.fast import FastDB

    server = proxy()

    async def go() -> None:
        engine = create_async_engine(
            secure_url(dsn, server, pki).replace(
                "postgresql://", "postgresql+pgflowrs_async://", 1
            )
        )
        db = FastDB.from_engine(engine)
        try:
            result = await db.execute(select(text("1 AS one")))
            assert result.scalar() == 1
        finally:
            await db.close()
            await engine.dispose()

    arun(go())
    assert server.versions


def test_a_pool_built_directly_takes_ssl_and_the_dsn_parameters(
    arun, proxy, pki, dsn
) -> None:
    server = proxy()

    async def go(pool) -> None:
        try:
            async with pool.acquire() as conn:
                assert await one(conn) == 1
        finally:
            await pool.close()

    arun(go(asyncapi.Pool(url_of(dsn, server.port), ssl=_context(pki))))
    arun(
        go(
            asyncapi.Pool(
                url_of(dsn, server.port, sslmode="verify-full", sslrootcert=pki.ca)
            )
        )
    )
    arun(go(asyncapi.Pool(url_of(dsn, server.port), ssl="require")))
    assert server.ssl_requests == 3 and len(server.versions) == 3
    with pytest.raises(dbapi.OperationalError, match="conflicting"):  # a DSN that disables, a keyword that requires
        asyncapi.Pool(url_of(dsn, server.port, sslmode="disable"), ssl="require")


def test_acquire_timeout_and_tls_together(arun, proxy, pki, dsn) -> None:
    server = proxy()

    async def go() -> None:
        pool = asyncapi.create_pool(
            secure_url(dsn, server, pki), max_size=1, acquire_timeout=0.2
        )
        try:
            async with pool.acquire() as conn:
                with pytest.raises(asyncapi.PoolTimeoutError):
                    await pool.acquire()
                assert await one(conn) == 1
            async with pool.acquire() as conn:
                assert await one(conn) == 1
        finally:
            await pool.close()

    arun(go())


# -- the bytes on the wire ----------------------------------------------------------------------------


def test_the_wire_carries_no_sql_text_or_password_over_tls_and_does_over_plain(
    arun, proxy, pki, dsn
) -> None:
    """client -> sniffer -> TLS proxy -> PostgreSQL: the sniffer sees the TLS records only; the
    proxy, after decrypting, sees the SQL. The control: a plain connection through a sniffer
    shows both."""
    server = proxy()
    password = urlsplit(dsn).password or ""
    sniffer = ChaosProxy("127.0.0.1", server.port, record=True).start()
    plain_sniffer = ChaosProxy(*tls_support.upstream_of(dsn), record=True).start()
    try:

        async def go(port: int, **params) -> None:
            conn = await asyncapi.connect(url_of(dsn, port, "127.0.0.1", **params))
            try:
                assert await one(conn, f"SELECT '{SECRET}'") == SECRET
                await conn.cursor().execute("SELECT %s::text", (SECRET + "-param",))
            finally:
                await conn.close()

        arun(go(sniffer.port, sslmode="verify-full", sslrootcert=pki.ca))
        arun(go(plain_sniffer.port, sslmode="disable"))
    finally:
        sniffer.stop()
        plain_sniffer.stop()
    on_wire = bytes(sniffer.captured["c2s"]) + bytes(sniffer.captured["s2c"])
    assert len(on_wire) > 1000 and tls_support.SSL_REQUEST in sniffer.captured["c2s"]
    assert (
        SECRET.encode() not in on_wire
        and b"SELECT" not in on_wire
        and b"user\x00" not in on_wire
    )
    if password:
        assert password.encode() not in on_wire
    assert SECRET.encode() in server.plain_c2s and b"SELECT" in server.plain_c2s
    clear = bytes(plain_sniffer.captured["c2s"]) + bytes(plain_sniffer.captured["s2c"])
    assert SECRET.encode() in clear and b"user\x00" in clear


# -- a real PostgreSQL with ssl=on ----------------------------------------------------------------------


@pytest.fixture(scope="module")
def postgres_tls(pki_module):
    if (
        os.environ.get("PGFLOWRS_TLS_DOCKER", "1") == "0"
        or not tls_support.docker_available()
    ):
        unavailable("Docker is not available")
    image = os.environ.get("PGFLOWRS_TLS_PG_IMAGE", "postgres:16")
    server = tls_support.PostgresTLS(pki_module, image)
    try:
        server.start()
    except RuntimeError as error:
        server.stop()
        unavailable(f"the PostgreSQL container could not be started: {error}")
    yield server
    server.stop()


@pytest.fixture(scope="module")
def pki_module(tmp_path_factory):
    try:
        return tls_support.build_pki(tmp_path_factory.mktemp("pki-docker"))
    except tls_support.OpensslMissing as error:
        unavailable(str(error))


@pytest.mark.parametrize("loop_kind", ["asyncio", "uvloop"])
def test_postgres_with_ssl_on(postgres_tls, pki_module, loop_kind) -> None:
    """A PostgreSQL that is ``ssl=on`` with ``hostssl`` only (a clear connection is rejected by the
    server) and ``scram-sha-256``: the session is encrypted (``pg_stat_ssl``), the modes verify
    against the CA, a clear connection fails, and the ORM and the pool work."""
    if loop_kind == "uvloop":
        pytest.importorskip("uvloop")
    pki = pki_module
    server = postgres_tls

    def run(coro):
        loop = qa_support.make_loop(loop_kind)
        try:
            return loop.run_until_complete(asyncio.wait_for(coro, 120))
        finally:
            loop.close()

    async def encrypted(conn):
        cur = conn.cursor()
        await cur.execute(
            "SELECT ssl, version, cipher, client_dn IS NOT NULL FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
        )
        return (await cur.fetchall())[0]

    async def go() -> None:
        for params in (
            {"sslmode": "require"},
            {"sslmode": "prefer"},
            {"sslmode": "verify-ca", "sslrootcert": pki.ca},
            {"sslmode": "verify-full", "sslrootcert": pki.ca},
            {"ssl": "verify-full", "sslrootcert": pki.ca},
        ):
            conn = await asyncapi.connect(server.url(**params))
            try:
                ssl_on, version, cipher, _ = await encrypted(conn)
                assert (
                    ssl_on is True and version in ("TLSv1.2", "TLSv1.3") and cipher
                ), params
                assert await one(conn, "SELECT current_user") == "postgres"
            finally:
                await conn.close()
        conn = await asyncapi.connect(server.url(), ssl=_context(pki))
        try:
            assert (await encrypted(conn))[0] is True
        finally:
            await conn.close()
        # the server wants TLS: a connection in clear is rejected by it ...
        with pytest.raises(dbapi.Error, match="pg_hba.conf"):
            await asyncapi.connect(server.url(sslmode="disable"))
        # ... and the CA the server's certificate is not signed by fails verification
        with pytest.raises(dbapi.TLSError, match="CERTIFICATE_VERIFY_FAILED"):
            await asyncapi.connect(
                server.url(sslmode="verify-full", sslrootcert=pki.rogue_ca)
            )
        pool = asyncapi.create_pool(
            server.url(sslmode="verify-full", sslrootcert=pki.ca), max_size=5
        )
        try:

            async def task(i: int) -> int:
                async with pool.acquire() as conn:
                    assert (await encrypted(conn))[0] is True
                    return await one(conn, "SELECT %s::int", (i,))

            assert await asyncio.gather(*[task(i) for i in range(100)]) == list(
                range(100)
            )
        finally:
            await pool.close()
        # a role that must present a client certificate (clientcert=verify-ca in pg_hba)
        certuser = server.url(sslmode="verify-full", sslrootcert=pki.ca).replace(
            "postgres:tlspass", "certuser:certpass"
        )
        with pytest.raises(dbapi.Error):
            await asyncapi.connect(certuser)
        conn = await asyncapi.connect(
            certuser,
            sslcert=pki.path("client.pem"),
            sslkey=pki.path("client-enc.key"),
            sslpassword="secret",
        )
        try:
            assert (await encrypted(conn))[3] is True and await one(
                conn, "SELECT current_user"
            ) == "certuser"
        finally:
            await conn.close()
        # the ORM, with the engine's URL carrying the TLS parameters
        orm_url = server.url(sslmode="verify-full", sslrootcert=pki.ca).replace(
            "postgresql://", "postgresql+pgflowrs_async://", 1
        )
        setup = await asyncapi.connect(server.url(sslmode="require"))
        try:
            await setup.cursor().execute("DROP TABLE IF EXISTS pgf071_doc")
            await setup.cursor().execute(
                "CREATE TABLE pgf071_doc (id integer PRIMARY KEY, name text, body jsonb, blob bytea)"
            )
            await setup.commit()
        finally:
            await setup.close()
        engine = create_async_engine(orm_url, pool_size=3)
        orm = Orm(engine)
        try:
            await orm.insert_many(
                Doc,
                [
                    {"id": i, "name": f"n{i}", "body": {"i": i}, "blob": None}
                    for i in range(500)
                ],
            )
            assert await orm.count(Doc) == 500 and (await orm.get(Doc, 7)).body == {
                "i": 7
            }
            assert (
                len(await asyncio.gather(*[orm.get(Doc, i) for i in range(64)])) == 64
            )
            async with orm.transaction() as tx:
                await tx.insert(Doc, {"id": 900, "name": "tx"})
            assert (await orm.get(Doc, 900)).name == "tx"
        finally:
            await orm.close()
            await engine.dispose()

    run(go())
