"""Second review of the TLS parameters: the synchronous driver's mode names, keyword DSNs,
compatibility with 0.7.0 for plain strings, a pinned self-signed root, a transport closed at once.

Zero-connection listeners prove that nothing is opened where a request is refused.
"""

from __future__ import annotations

import asyncio
import sys
import warnings
from urllib.parse import urlencode, urlsplit

import pytest

sa = pytest.importorskip("sqlalchemy")

import qa_support
import tls_support
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine

import pgflowrs
from pgflowrs import _tls, asyncapi, dbapi
from pgflowrs.orm import Orm
from pgflowrs.session import FastAsyncSession
from pgflowrs.sqlalchemy_pgflowrs import OpaqueEngineError

run = qa_support.run


@pytest.fixture()
def listener():
    server = tls_support.Listener()
    try:
        yield server
    finally:
        server.close()


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    try:
        return tls_support.build_pki(tmp_path_factory.mktemp("pki"))
    except tls_support.OpensslMissing as error:
        if __import__("os").environ.get("PGFLOWRS_TLS_REQUIRE") == "1":
            pytest.fail(str(error))
        pytest.skip(str(error))


def _unwrap(error: BaseException) -> BaseException:
    while getattr(error, "orig", None) is not None:
        error = error.orig
    return error


def _sync_url(base: str) -> str:
    return base.replace("postgresql://", "postgresql+pgflowrs://", 1)


def _query(base: str, **params) -> str:
    return f"{base}?{urlencode(params)}"


# -- N1: the synchronous driver knows the names of sslmode and ssl ------------------------------------

SYNC_ENTRIES = {
    "dbapi dsn": lambda base, key, value: dbapi.connect(
        _query(base, **{key: value})
    ).close(),
    "dbapi kwargs": lambda base, key, value: dbapi.connect(
        base, **{key: value}
    ).close(),
    "Batch": lambda base, key, value: pgflowrs.Batch(
        _query(base, **{key: value})
    ).close(),
    "dialect url": lambda base, key, value: create_engine(
        _sync_url(_query(base, **{key: value}))
    ).connect(),
    "dialect connect_args": lambda base, key, value: create_engine(
        _sync_url(base), connect_args={key: value}
    ).connect(),
}
BAD_SSLMODES = [
    "verify_full",
    "required",
    "verify-fulll",
    "tls",
    "true",
    "1",
    "Verify full",
]
BAD_SSL = ["maybe", "tru", "verify_full", "enable"]


@pytest.mark.parametrize("entry", SYNC_ENTRIES)
@pytest.mark.parametrize(
    ("key", "value"),
    [("sslmode", v) for v in BAD_SSLMODES] + [("ssl", v) for v in BAD_SSL],
)
def test_the_synchronous_driver_refuses_a_value_that_is_not_one_of_the_modes(
    listener, entry, key, value
) -> None:
    with pytest.raises(Exception) as caught:
        SYNC_ENTRIES[entry](listener.base_url, key, value)
    error = _unwrap(caught.value)
    assert isinstance(error, dbapi.OperationalError), repr(error)
    assert "invalid value" in str(error) and repr(key) in str(error)
    assert listener.connections() == 0


@pytest.mark.parametrize("entry", ["dbapi kwargs", "Batch", "dialect connect_args"])
def test_an_empty_sslmode_is_refused_too(listener, entry) -> None:
    with pytest.raises(Exception) as caught:
        if entry == "Batch":
            pgflowrs.Batch(listener.base_url + "?sslmode=").close()
        else:
            SYNC_ENTRIES[entry](listener.base_url, "sslmode", "")
    assert "invalid value" in str(_unwrap(caught.value))
    assert listener.connections() == 0


@pytest.mark.parametrize("entry", SYNC_ENTRIES)
@pytest.mark.parametrize(
    ("key", "value"),
    [("sslmode", v) for v in ("disable", "allow", "prefer")]
    + [("ssl", v) for v in ("false", "0", "no", "off", "disable")],
)
def test_the_plain_names_still_connect_on_the_synchronous_driver(
    dsn, entry, key, value
) -> None:
    conn_dsn = dsn.split("?")[0]
    SYNC_ENTRIES[entry](conn_dsn, key, value)


# -- N2: keyword/value strings --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text_dsn", "hosts", "params"),
    [
        ("port=5433 host=h user=u", [("h", "5433")], {}),
        ("host=h port=5433 user=u", [("h", "5433")], {}),
        ("port=1,2 host=a,b user=u", [("a", "1"), ("b", "2")], {}),
        ("host=a,b port=7 user=u", [("a", "7"), ("b", "7")], {}),
        ("host=a,b user=u", [("a", None), ("b", None)], {}),
        (
            "user=u password='a://b' application_name=http://x",
            [],
            {"application_name": "http://x"},
        ),
        (
            "user=u application_name='two words' host='h'",
            [("h", None)],
            {"application_name": "two words"},
        ),
        (
            "user=u application_name='it\\'s' x=a\\ b",
            [],
            {"application_name": "it's", "x": "a b"},
        ),
        ("host='[::1]' user=u port=9", [("::1", "9")], {}),
        ("user=u port=9", [], {"port": "9"}),
    ],
)
def test_a_keyword_string_is_read_whatever_the_order_and_the_values(
    text_dsn, hosts, params
) -> None:
    parts = dbapi._parse_dsn(text_dsn)
    assert parts.hosts == hosts and dict(parts.params) == params
    assert [h for h, _ in dbapi._parse_dsn(dbapi._render_dsn(parts)).hosts] == [
        h for h, _ in hosts
    ]


def test_a_url_is_only_a_string_that_starts_with_the_scheme() -> None:
    parts = dbapi._parse_dsn("user=u password='x://y' dbname=d")
    assert (parts.user, parts.password, parts.dbname) == ("u", "x://y", "d")
    with pytest.raises(dbapi.OperationalError, match="invalid connection string"):
        dbapi._parse_dsn("mysql://u@h/d")


def test_ports_more_than_hosts_are_refused() -> None:
    with pytest.raises(
        dbapi.OperationalError, match="could not match 3 port numbers to 2 hosts"
    ):
        dbapi._parse_dsn("host=a,b port=1,2,3 user=u")


def test_a_password_without_a_user_is_still_user_missing() -> None:
    with pytest.raises(dbapi.OperationalError, match="user missing"):
        dbapi._prepare_request("host=h password=p", None, None, None, None, None, {})
    with pytest.raises(dbapi.OperationalError, match="user missing"):
        dbapi._build_dsn("host=h password=p", None, None, None, None, None, {})


def test_a_user_keyword_argument_completes_a_keyword_string_with_a_password(
    dsn,
) -> None:
    parts, _ = dbapi._prepare_request(
        "host=h password=p", "u", None, None, None, None, {}
    )
    assert (parts.user, parts.password) == ("u", "p")
    p = urlsplit(dsn)
    text_dsn = f"host={p.hostname} port={p.port} password={p.password} dbname={p.path.lstrip('/')}"
    dbapi.connect(text_dsn, user=p.username).close()
    run(_connect_close_kwargs(text_dsn, user=p.username))


async def _connect_close_kwargs(text_dsn: str, **kwargs) -> None:
    conn = await asyncapi.connect(text_dsn, **kwargs)
    await conn.close()


def test_keyword_strings_connect_in_either_order(dsn) -> None:
    parts = urlsplit(dsn)
    base = f"user={parts.username} password={parts.password} dbname={parts.path.lstrip('/')}"
    for order in (
        f"host={parts.hostname} port={parts.port}",
        f"port={parts.port} host={parts.hostname}",
    ):
        text_dsn = f"{order} {base} application_name=http://x"
        conn = dbapi.connect(text_dsn)
        cur = conn.cursor()
        cur.execute("SHOW application_name")
        assert cur.fetchone()[0] == "http://x"
        conn.close()

        async def go(text_dsn: str = text_dsn) -> str:
            c = await asyncapi.connect(text_dsn)
            try:
                cur = c.cursor()
                await cur.execute("SHOW application_name")
                return (await cur.fetchall())[0][0]
            finally:
                await c.close()

        assert run(go()) == "http://x"


# -- N3: what 0.7.0 accepted keeps working --------------------------------------------------------------


@pytest.fixture()
def fresh_warnings(monkeypatch):
    monkeypatch.setattr(dbapi, "_WARNED", set())


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("target_session_attrs", "read-write"),
        ("load_balance_hosts", "random"),
    ],
)
def test_an_ignored_parameter_warns_once_and_connects(
    dsn, fresh_warnings, key, value
) -> None:
    url = _query(dsn.split("?")[0], **{key: value})
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        dbapi.connect(url).close()
        run(_connect_close(url))
        asyncapi.create_pool(url)
    ours = [w for w in caught if key in str(w.message) and w.category is UserWarning]
    assert len(ours) == 1 and "ignored" in str(ours[0].message)
    if key == "target_session_attrs":
        assert "read-only standby" in str(ours[0].message)
        assert "no failover between hosts by attribute" in str(ours[0].message)
    else:
        assert "tried in the order given" in str(ours[0].message)


@pytest.mark.parametrize("value", ["127.0.0.1", "10.1.2.3", " ::1 "])
def test_a_non_empty_hostaddr_is_refused_by_every_entry_point_before_a_socket(
    listener, value
) -> None:
    base = listener.base_url
    calls = [
        lambda: dbapi.connect(_query(base, hostaddr=value)),
        lambda: dbapi.connect(base, hostaddr=value),
        lambda: run(_connect_close(_query(base, hostaddr=value))),
        lambda: asyncapi.create_pool(base, hostaddr=value),
        lambda: asyncapi.Pool(_query(base, hostaddr=value)),
        lambda: create_engine(_sync_url(_query(base, hostaddr=value))).connect(),
        lambda: create_engine(
            _sync_url(base), connect_args={"hostaddr": value}
        ).connect(),
    ]
    for call in calls:
        with pytest.raises(Exception) as caught:
            call()
        error = _unwrap(caught.value)
        assert isinstance(error, dbapi.NotSupportedError), repr(error)
        assert "hostaddr is not supported" in str(
            error
        ) and "use pgflowrs.Batch" in str(error)
    assert listener.connections() == 0


def test_an_empty_hostaddr_is_ignored_silently(dsn, fresh_warnings) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        dbapi.connect(_query(dsn.split("?")[0], hostaddr="")).close()
        run(_connect_close(_query(dsn.split("?")[0], hostaddr="")))


def test_batch_keeps_hostaddr() -> None:
    assert dict(
        dbapi._parse_dsn(
            dbapi._checked_dsn("postgresql://u:p@h/d?hostaddr=127.0.0.1")
        ).params
    ) == {"hostaddr": "127.0.0.1"}


async def _connect_close(url: str) -> None:
    conn = await asyncapi.connect(url)
    await conn.close()


def test_channel_binding_require_is_refused_and_prefer_and_disable_are_silent(
    listener, dsn, fresh_warnings
) -> None:
    for call in (
        lambda: dbapi.connect(_query(listener.base_url, channel_binding="require")),
        lambda: run(
            _connect_close(_query(listener.base_url, channel_binding="require"))
        ),
        lambda: asyncapi.create_pool(listener.base_url, channel_binding="require"),
    ):
        with pytest.raises(dbapi.NotSupportedError, match="channel_binding=require"):
            call()
    assert listener.connections() == 0
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        for mode in ("prefer", "disable"):
            dbapi.connect(_query(dsn.split("?")[0], channel_binding=mode)).close()


def test_batch_keeps_passing_the_ignored_parameters_through(fresh_warnings) -> None:
    canonical = dbapi._checked_dsn(
        "postgresql://u:p@h/d?hostaddr=127.0.0.1&target_session_attrs=any&channel_binding=require&load_balance_hosts=random"
    )
    assert dict(dbapi._parse_dsn(canonical).params) == {
        "hostaddr": "127.0.0.1",
        "target_session_attrs": "any",
        "channel_binding": "require",
        "load_balance_hosts": "random",
    }
    assert dbapi._WARNED == set()


def test_connect_timeout_zero_means_no_limit_and_absent_means_the_default(
    arun_loop, proxy_factory, monkeypatch
) -> None:
    monkeypatch.setattr(asyncapi, "DEFAULT_CONNECT_TIMEOUT", 1.0)
    server = proxy_factory(answer="silent")
    base = f"postgresql://u:p@127.0.0.1:{server.port}/d"
    assert (
        asyncapi._connect_timeout_is_unlimited(_query(base, connect_timeout=0)) is True
    )
    assert (
        asyncapi._connect_timeout_is_unlimited(_query(base, connect_timeout=5)) is False
    )
    assert asyncapi._connect_timeout_is_unlimited(base) is False
    for zero in ("0", "00", "+0", "-1", "-0"):
        assert (
            asyncapi._connect_timeout_is_unlimited(_query(base, connect_timeout=zero))
            is True
        ), zero
    assert (
        asyncapi._connect_timeout_is_unlimited(base + "?connect_timeout=%200%20")
        is True
    )
    for limited in ("1", "+3", "10", "abc", "", "0.5", "1_0"):
        assert (
            asyncapi._connect_timeout_is_unlimited(
                _query(base, connect_timeout=limited)
            )
            is False
        ), limited
    with pytest.raises(dbapi.DatabaseError, match="timeout expired"):
        arun_loop(_connect_close(_query(base, sslmode="require")), timeout=20)
    with pytest.raises(
        asyncio.TimeoutError
    ):  # 3 s outer limit: no limit of the driver's own
        arun_loop(
            _connect_close(_query(base, sslmode="require", connect_timeout=0)),
            timeout=3,
        )


@pytest.fixture()
def arun_loop():
    def go(coro, timeout: float = 30.0):
        return qa_support.run(coro, timeout)

    return go


@pytest.fixture()
def proxy_factory(pki, dsn):
    started = []

    def make(**options):
        server = tls_support.TLSProxy(
            pki, tls_support.upstream_of(dsn), **options
        ).start()
        started.append(server)
        return server

    yield make
    for server in started:
        server.stop()


def test_a_facade_over_an_engine_it_cannot_see_says_how_to_proceed(dsn) -> None:
    def creator():
        raise AssertionError("never connected")

    engine = create_engine(_sync_url(dsn), creator=creator)

    async def go() -> None:
        with pytest.raises(OpaqueEngineError) as caught:
            Orm(engine)
        assert "Add ?sslmode=disable to the engine's URL" in str(caught.value)
        assert "sslmode=<mode>" in str(caught.value)

    run(go())


def test_a_fast_session_warns_once_when_it_degrades(dsn) -> None:
    async def go() -> list[str]:
        async def creator():
            return await asyncapi.connect(dsn)

        engine = create_async_engine(
            dsn.replace("postgresql://", "postgresql+pgflowrs_async://", 1),
            async_creator=creator,
        )
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                for _ in range(3):
                    async with FastAsyncSession(engine) as db_session:
                        assert (
                            await db_session.execute(text("SELECT 1"))
                        ).scalar() == 1
            return [
                str(w.message)
                for w in caught
                if "cannot see how this engine connects" in str(w.message)
            ]
        finally:
            await engine.dispose()

    messages = run(go())
    assert (
        len(messages) == 1
        and "FastAsyncSession runs every statement through SQLAlchemy" in messages[0]
    )


def test_a_password_that_is_not_utf8_survives_as_the_bytes_the_engine_reads() -> None:
    url = "postgresql://u:%FFx%00@h/d"
    parts = dbapi._parse_dsn(url)
    assert parts.password is not None and "\udcff" in parts.password
    assert dbapi._render_dsn(parts) == url
    assert dbapi._parse_dsn(dbapi._render_dsn(parts)).password == parts.password
    with pytest.raises(dbapi.OperationalError, match="not valid UTF-8"):
        dbapi._parse_dsn("postgresql://%FF@h/d")


# -- N4: a pinned self-signed leaf is a root --------------------------------------------------------------


@pytest.fixture(params=["asyncio", "uvloop"])
def arun(request):
    kind = request.param
    if kind == "uvloop":
        pytest.importorskip("uvloop")

    def go(coro, timeout: float = 60.0):
        loop = qa_support.make_loop(kind)
        try:
            return loop.run_until_complete(asyncio.wait_for(coro, timeout))
        finally:
            loop.close()

    return go


@pytest.mark.skipif(sys.version_info < (3, 11), reason="the TLS proxy needs 3.11")
@pytest.mark.parametrize("mode", ["verify-ca", "verify-full"])
def test_a_self_signed_leaf_without_ca_true_is_a_valid_root(
    arun, proxy_factory, pki, dsn, mode
) -> None:
    server = proxy_factory(certificate="pinned")
    userinfo = urlsplit(dsn).netloc.rpartition("@")[0]
    url = f"postgresql://{userinfo}@localhost:{server.port}{urlsplit(dsn).path}"
    arun(_connect_close(_query(url, sslmode=mode, sslrootcert=pki.path("pinned.pem"))))
    assert server.versions
    other = proxy_factory(certificate="server")
    with pytest.raises(
        dbapi.TLSError, match="CERTIFICATE_VERIFY_FAILED"
    ):  # the pin is not the CA
        arun(
            _connect_close(
                _query(
                    url.replace(str(server.port), str(other.port)),
                    sslmode=mode,
                    sslrootcert=pki.path("pinned.pem"),
                )
            )
        )


# -- N5: a transport closed once the handshake is done ----------------------------------------------------


@pytest.mark.skipif(sys.version_info < (3, 11), reason="the TLS proxy needs 3.11")
def test_a_tls_transport_that_is_closing_after_the_handshake_is_an_error(
    proxy_factory, pki
) -> None:
    server = proxy_factory()

    class ClosingLoop:
        def __init__(self, loop) -> None:
            self._loop = loop

        def __getattr__(self, name):
            return getattr(self._loop, name)

        async def start_tls(self, *args, **kwargs):
            transport = await self._loop.start_tls(*args, **kwargs)
            transport.close()
            return transport

    class State:
        encrypted = False
        made = 0

        def connection_made(self, transport) -> None:
            self.made += 1

    async def go() -> State:
        state = State()
        config = _tls.TLSConfig("require")
        await _tls.open_tls(
            ClosingLoop(asyncio.get_running_loop()),
            state,
            "127.0.0.1",
            server.port,
            config,
            10,
        )
        return state

    with pytest.raises(dbapi.TLSError, match="closed during the handshake"):
        qa_support.run(go())
