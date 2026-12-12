"""What is refused, and refused before a socket is opened.

TLS is supported by the asyncio driver (``test_tls.py``); the synchronous driver (``pgflowrs.dbapi``,
its SQLAlchemy dialect, ``pgflowrs.Batch``) has none. ``sslmode=require`` used to connect there
unencrypted: it is now refused on every synchronous entry point, in every way of asking for TLS. A
listening socket that records the connections it receives proves that nothing was opened.
``disable``, ``prefer`` and ``allow`` still connect (in clear: ``prefer`` never upgrades on the
synchronous driver). On the asyncio driver a TLS parameter that is not implemented, or an invalid
value, is refused the same way, and a parameter the engine rejects is named in the error.
"""

from __future__ import annotations

import socket
import ssl
import threading
from urllib.parse import urlencode, urlsplit

import pytest

sa = pytest.importorskip("sqlalchemy")

import qa_support
from sqlalchemy import Integer, create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import DeclarativeBase, mapped_column

import pgflowrs
from pgflowrs import asyncapi, dbapi
from pgflowrs.orm import Orm, OrmError

run = qa_support.run

SYNC_ONLY = "TLS is supported by the asyncio driver only; the synchronous driver does not support it yet"


class _Listener:
    """A TCP server that accepts and closes every connection, counting them."""

    def __init__(self) -> None:
        self._sock = socket.socket()
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self._sock.settimeout(0.01)
        self.port = self._sock.getsockname()[1]
        self.base = f"postgresql://u:p@127.0.0.1:{self.port}/d"
        self._count = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            self._count += 1
            conn.close()

    def connections(self) -> int:
        """How many connections reached the socket (stops the server: the count is final)."""
        self._stop.set()
        self._thread.join()
        self._sock.setblocking(False)
        while True:
            try:
                conn, _ = self._sock.accept()
            except (BlockingIOError, TimeoutError):
                break
            self._count += 1
            conn.close()
        return self._count

    def close(self) -> None:
        self._stop.set()
        self._thread.join()
        self._sock.close()


@pytest.fixture()
def listener():
    server = _Listener()
    try:
        yield server
    finally:
        server.close()


class Base(DeclarativeBase):
    pass


class Item(Base):
    __tablename__ = "pgf071_item"
    id = mapped_column(Integer, primary_key=True)


@pytest.fixture(scope="module")
def item_table(dsn):
    async def ddl(sql: str) -> None:
        conn = await asyncapi.connect(dsn)
        try:
            await conn.cursor().execute(sql)
            await conn.commit()
        finally:
            await conn.close()

    run(ddl("DROP TABLE IF EXISTS pgf071_item"))
    run(ddl("CREATE TABLE pgf071_item (id integer PRIMARY KEY)"))
    yield
    run(ddl("DROP TABLE IF EXISTS pgf071_item"))


# -- the entry points ----------------------------------------------------------------------------
#
# Each takes the DSN without parameters and the parameters: ``*_DSN`` writes them into the
# connection string / SQLAlchemy URL, ``*_KWARGS`` passes them as keyword arguments / ``connect_args``.


def _async_url(base: str) -> str:
    return base.replace("postgresql://", "postgresql+pgflowrs_async://", 1)


def _sync_url(base: str) -> str:
    return base.replace("postgresql://", "postgresql+pgflowrs://", 1)


def _query(base: str, params: dict) -> str:
    return f"{base}?{urlencode(params)}"


async def _use_pool(pool) -> None:
    try:
        async with pool.acquire() as conn:
            cur = conn.cursor()
            await cur.execute("SELECT 1")
            assert (await cur.fetchone())[0] == 1
    finally:
        await pool.close()


async def _use_connection(opening) -> None:
    conn = await opening
    try:
        cur = conn.cursor()
        await cur.execute("SELECT 1")
        assert (await cur.fetchone())[0] == 1
    finally:
        await conn.close()


def _sa_async(url: str, connect_args: dict | None = None) -> None:
    async def go() -> None:
        engine = create_async_engine(url, connect_args=connect_args or {})
        try:
            async with engine.connect() as conn:
                assert (await conn.execute(text("SELECT 1"))).scalar() == 1
        finally:
            await engine.dispose()

    run(go())


def _sa_sync(url: str, connect_args: dict | None = None) -> None:
    engine = create_engine(url, connect_args=connect_args or {})
    try:
        with engine.connect() as conn:
            assert conn.execute(text("SELECT 1")).scalar() == 1
    finally:
        engine.dispose()


def _orm(url: str, connect_args: dict | None = None) -> None:
    async def go() -> None:
        engine = create_async_engine(url, connect_args=connect_args or {})
        try:
            orm = Orm(engine)
            try:
                assert await orm.count(Item) == 0
            finally:
                await orm.close()
        finally:
            await engine.dispose()

    run(go())


def _dbapi(*args, **kwargs) -> None:
    dbapi.connect(*args, **kwargs).close()


def _batch(dsn: str) -> None:
    pgflowrs.Batch(dsn).close()


SYNC_DSN = {
    "dbapi.connect": lambda base, params: _dbapi(_query(base, params)),
    "Batch": lambda base, params: _batch(_query(base, params)),
    "sqlalchemy sync url": lambda base, params: _sa_sync(
        _query(_sync_url(base), params)
    ),
}
SYNC_KWARGS = {
    "dbapi.connect": lambda base, params: _dbapi(base, **params),
    "sqlalchemy sync connect_args": lambda base, params: _sa_sync(
        _sync_url(base), params
    ),
}
ASYNC_DSN = {
    "asyncio.connect": lambda base, params: run(
        _use_connection(asyncapi.connect(_query(base, params)))
    ),
    "asyncio.create_pool": lambda base, params: run(
        _use_pool(asyncapi.create_pool(_query(base, params)))
    ),
    "asyncio.Pool": lambda base, params: run(
        _use_pool(asyncapi.Pool(_query(base, params)))
    ),
    "sqlalchemy async url": lambda base, params: _sa_async(
        _query(_async_url(base), params)
    ),
    "Orm url": lambda base, params: _orm(_query(_async_url(base), params)),
}

# Everything that asks for TLS, as a string (so that it can sit in a DSN) ...
TLS_STRINGS = [
    ("sslmode", "require"),
    ("sslmode", "verify-ca"),
    ("sslmode", "verify-full"),
    ("ssl", "true"),
    ("ssl", "1"),
    ("ssl", "require"),
    ("sslrootcert", "/etc/ssl/ca.pem"),
    ("sslcert", "/etc/ssl/client.pem"),
    ("sslkey", "/etc/ssl/client.key"),
    ("sslnegotiation", "direct"),
]
# ... and the Python objects only keyword arguments can carry.
TLS_OBJECTS = [
    ("ssl", ssl.create_default_context()),
    ("ssl", True),
    ("sslmode", True),
]


def _ident(value: object) -> str:
    if isinstance(value, str):
        return value
    return (
        f"{type(value).__name__}-{value}"
        if isinstance(value, bool)
        else type(value).__name__
    )


def _tls_error(error: BaseException) -> BaseException | None:
    """The ``TLSNotSupportedError`` an exception is or wraps (SQLAlchemy wraps a DBAPI error)."""
    while error is not None and not isinstance(error, dbapi.TLSNotSupportedError):
        error = getattr(error, "orig", None)
    return error


def _refused(call, listener: _Listener, message: str) -> BaseException:
    with pytest.raises(Exception) as caught:
        call()
    error = _tls_error(caught.value)
    assert error is not None, repr(caught.value)
    assert str(error).startswith(message), str(error)
    assert listener.connections() == 0, "a socket was opened for a TLS request"
    return error


@pytest.mark.parametrize("entry", SYNC_DSN)
@pytest.mark.parametrize("param", TLS_STRINGS, ids=lambda p: f"{p[0]}={p[1]}")
def test_the_synchronous_driver_refuses_tls_in_the_dsn_before_a_socket_is_opened(
    listener, item_table, entry, param
) -> None:
    key, value = param
    error = _refused(
        lambda: SYNC_DSN[entry](listener.base, {key: value}), listener, SYNC_ONLY
    )
    assert key in str(error)


@pytest.mark.parametrize("entry", SYNC_KWARGS)
@pytest.mark.parametrize(
    "param", TLS_STRINGS + TLS_OBJECTS, ids=lambda p: f"{p[0]}={_ident(p[1])}"
)
def test_the_synchronous_driver_refuses_tls_in_keyword_arguments_before_a_socket_is_opened(
    listener, item_table, entry, param
) -> None:
    key, value = param
    error = _refused(
        lambda: SYNC_KWARGS[entry](listener.base, {key: value}), listener, SYNC_ONLY
    )
    assert key in str(error)


def test_the_refusal_is_a_dbapi_interface_error_that_sqlalchemy_surfaces(
    listener,
) -> None:
    with pytest.raises(dbapi.TLSNotSupportedError) as sync_exc:
        dbapi.connect(listener.base, sslmode="require")
    engine = create_engine(
        _sync_url(listener.base), connect_args={"sslmode": "require"}
    )
    with pytest.raises(sa.exc.InterfaceError) as sa_exc:
        engine.connect()
    assert isinstance(sync_exc.value, dbapi.InterfaceError) and isinstance(
        sync_exc.value, dbapi.Error
    )
    assert asyncapi.TLSNotSupportedError is dbapi.TLSNotSupportedError
    assert isinstance(sa_exc.value.orig, dbapi.TLSNotSupportedError)
    assert str(sync_exc.value) == str(sa_exc.value.orig)
    assert listener.connections() == 0


@pytest.mark.parametrize(
    "dsn_text",
    [
        "{base}?sslmode=require",
        "{base}?application_name=a&sslmode=verify-full&connect_timeout=3",
        "{base}?sslmode=%72equire",
        "{base}?x=1&%73sl=true",
        "{base}?sslmode= REQUIRE ",
        "host=127.0.0.1 port={port} user=u dbname=d sslmode=require",
        "host=127.0.0.1 port={port} user=u dbname=d sslmode = 'verify-ca'",
        "sslrootcert='/a b/ca.pem' host=127.0.0.1 port={port} user=u",
        "host=127.0.0.1 port={port} user=u password='p w' ssl=true",
    ],
)
def test_every_spelling_of_a_dsn_is_checked_by_the_synchronous_driver(
    listener, dsn_text
) -> None:
    text_dsn = dsn_text.format(base=listener.base, port=listener.port)
    with pytest.raises(dbapi.TLSNotSupportedError, match="asyncio driver only"):
        dbapi.connect(text_dsn)
    with pytest.raises(dbapi.TLSNotSupportedError, match="asyncio driver only"):
        pgflowrs.Batch(text_dsn)
    assert listener.connections() == 0


def test_a_secret_tls_parameter_is_never_echoed(listener) -> None:
    with pytest.raises(dbapi.TLSNotSupportedError) as caught:
        dbapi.connect(listener.base, sslpassword="hunter2")
    assert "sslpassword" in str(caught.value) and "hunter2" not in str(caught.value)
    assert listener.connections() == 0


# -- what is not TLS keeps connecting on the synchronous driver ------------------------------------

PLAIN = ["disable", "prefer", "allow"]


@pytest.mark.parametrize("mode", PLAIN)
def test_plain_modes_reach_the_socket_of_the_listener(listener, mode) -> None:
    """The control of the tests above: a request that is not refused does open a socket."""
    with pytest.raises(dbapi.Error):
        dbapi.connect(f"{listener.base}?sslmode={mode}")
    assert listener.connections() == 1


@pytest.mark.parametrize("mode", PLAIN)
@pytest.mark.parametrize("entry", SYNC_DSN)
def test_plain_sslmodes_connect_through_every_synchronous_entry_point(
    dsn, item_table, entry, mode
) -> None:
    SYNC_DSN[entry](dsn.split("?")[0], {"sslmode": mode})


@pytest.mark.parametrize("mode", PLAIN)
def test_plain_sslmodes_connect_through_a_batch_in_the_keyword_form(dsn, mode) -> None:
    parts = urlsplit(dsn)
    keyword_dsn = (
        f"host={parts.hostname} port={parts.port or 5432} user={parts.username} "
        f"password={parts.password or ''} dbname={parts.path.lstrip('/')} sslmode={mode}"
    )
    pgflowrs.Batch(keyword_dsn).close()


@pytest.mark.parametrize("mode", PLAIN)
def test_plain_sslmodes_connect_as_keyword_arguments(dsn, mode) -> None:
    _dbapi(dsn.split("?")[0], sslmode=mode)


def test_allow_and_the_tls_parameters_never_reach_the_engine_and_the_rest_of_the_dsn_survives() -> (
    None
):
    for text_dsn in (
        "postgresql://u:p%40ss@h:5/d?application_name=a%20b&sslmode=allow&connect_timeout=3",
        "host=h port=5 user=u password='p\\'ss w' dbname=d sslmode=allow connect_timeout=3",
    ):
        parts = dbapi._parse_dsn(dbapi._checked_dsn(text_dsn))
        assert dict(parts.params) == {
            "connect_timeout": "3",
            **({"application_name": "a b"} if "://" in text_dsn else {}),
        }
        assert parts.user == "u" and parts.dbname == "d" and parts.hosts == [("h", "5")]
        assert parts.password == ("p@ss" if "://" in text_dsn else "p'ss w")


@pytest.mark.parametrize(
    ("key", "value", "refused"),
    [
        ("sslmode", "disable", False),
        ("sslmode", "prefer", False),
        ("sslmode", "allow", False),
        ("sslmode", "require", True),
        ("sslmode", "verify-ca", True),
        ("sslmode", "verify-full", True),
        ("sslmode", "REQUIRE", True),
        ("sslmode", " require ", True),
        ("sslmode", True, True),
        ("sslmode", False, False),
        ("sslmode", None, False),
        ("ssl", "true", True),
        ("ssl", "True", True),
        ("ssl", "1", True),
        ("ssl", 1, True),
        ("ssl", "on", True),
        ("ssl", "require", True),
        ("ssl", ssl.create_default_context(), True),
        ("ssl", object(), True),
        ("ssl", False, False),
        ("ssl", None, False),
        ("ssl", "0", False),
        ("ssl", "false", False),
        ("ssl", 0, False),
        ("sslnegotiation", "direct", True),
        ("sslnegotiation", "postgres", False),
        ("requiressl", "1", True),
        ("requiressl", "0", False),
        ("sslrootcert", "x", True),
        ("sslcert", "", True),
        ("sslkey", "x", True),
        ("sslcrl", "x", True),
        ("sslpassword", "x", True),
        ("sslsni", "0", True),
        ("application_name", "ssl", False),
        ("host", "require", False),
    ],
)
def test_which_values_ask_for_tls_of_the_synchronous_driver(
    key, value, refused
) -> None:
    if refused:
        with pytest.raises(dbapi.TLSNotSupportedError, match="asyncio driver only"):
            dbapi._refuse_tls(key, value)
    else:
        dbapi._refuse_tls(key, value)


# -- the asyncio driver: what it does not implement, and invalid values -----------------------------


@pytest.mark.parametrize("entry", ASYNC_DSN)
@pytest.mark.parametrize(
    "param",
    [
        ("sslnegotiation", "direct"),
        ("sslcompression", "0"),
        ("sslcrldir", "/crls"),
        ("sslcertmode", "disable"),
        ("ssl_min_protocol_version", "TLSv1.2"),
        ("requiressl", "1"),
    ],
    ids=lambda p: f"{p[0]}={p[1]}",
)
def test_a_tls_parameter_the_asyncio_driver_does_not_implement_is_refused_before_a_socket_is_opened(
    listener, item_table, entry, param
) -> None:
    key, value = param
    error = _refused(
        lambda: ASYNC_DSN[entry](listener.base, {key: value}),
        listener,
        f"pgflowrs does not support the TLS parameter {key} yet",
    )
    assert isinstance(error, dbapi.InterfaceError)


@pytest.mark.parametrize(
    ("key", "value"), [("sslmode", "bogus"), ("sslmode", "true"), ("ssl", "maybe")]
)
def test_an_invalid_ssl_value_is_named_before_a_socket_is_opened(
    listener, key, value
) -> None:
    with pytest.raises(dbapi.OperationalError) as caught:
        run(_use_connection(asyncapi.connect(_query(listener.base, {key: value}))))
    assert "invalid connection string" in str(caught.value) and repr(key) in str(
        caught.value
    )
    assert listener.connections() == 0


def test_sslsni_off_cannot_be_combined_with_verify_full(listener) -> None:
    with pytest.raises(
        dbapi.TLSNotSupportedError, match="sslsni=0 with sslmode=verify-full"
    ):
        asyncapi.create_pool(listener.base, sslmode="verify-full", sslsni="0")
    assert listener.connections() == 0


# -- a parameter the engine rejects is named ------------------------------------------------------

REJECTED = [
    ("statement_cache_size", "0"),
    ("prepared_statement_cache_size", "0"),
    ("command_timeout", "5"),
    ("connect_timeout", "soon"),
]


def _rejection(call, key: str, kind: type) -> None:
    with pytest.raises(Exception) as caught:
        call()
    error = caught.value
    while not isinstance(error, kind) and getattr(error, "orig", None) is not None:
        error = error.orig
    assert isinstance(error, kind), repr(caught.value)
    assert "invalid connection string" in str(error) and repr(key) in str(error), str(
        error
    )


REJECTING_ENTRIES = {
    "asyncio.connect": (
        lambda base, q: run(_use_connection(asyncapi.connect(_query(base, q)))),
        dbapi.DatabaseError,
    ),
    "asyncio.create_pool": (
        lambda base, q: run(_use_pool(asyncapi.create_pool(_query(base, q)))),
        dbapi.DatabaseError,
    ),
    "dbapi.connect": (lambda base, q: _dbapi(_query(base, q)), dbapi.OperationalError),
    "Batch": (lambda base, q: _batch(_query(base, q)), pgflowrs.BatchError),
    "sqlalchemy sync": (
        lambda base, q: _sa_sync(_query(_sync_url(base), q)),
        dbapi.OperationalError,
    ),
    "sqlalchemy async": (
        lambda base, q: _sa_async(_query(_async_url(base), q)),
        dbapi.DatabaseError,
    ),
    "Orm": (lambda base, q: _orm(_query(_async_url(base), q)), OrmError),
}


@pytest.mark.parametrize("entry", REJECTING_ENTRIES)
@pytest.mark.parametrize("param", REJECTED, ids=lambda p: f"{p[0]}={p[1]}")
def test_an_unsupported_parameter_is_named_before_a_socket_is_opened(
    listener, item_table, entry, param
) -> None:
    key, value = param
    call, kind = REJECTING_ENTRIES[entry]
    _rejection(lambda: call(listener.base, {key: value}), key, kind)
    assert listener.connections() == 0


def test_ssl_false_means_disable_on_the_asyncio_driver(dsn) -> None:
    """``ssl`` is the asyncio driver's spelling of ``sslmode`` (asyncpg's)."""
    run(_use_connection(asyncapi.connect(_query(dsn.split("?")[0], {"ssl": "false"}))))


def test_the_tls_capability_flag_is_true_and_means_the_asyncio_driver() -> None:
    """What an application reads to know that ``sslmode=require`` is honoured: the asyncio driver."""
    assert pgflowrs.SUPPORTS_TLS is True and asyncapi.SUPPORTS_TLS is True
    with pytest.raises(dbapi.TLSNotSupportedError):
        dbapi.connect("postgresql://u@127.0.0.1:1/d", sslmode="require")


def test_the_package_version_is_the_one_of_the_project() -> None:
    import pathlib
    import re

    declared = re.search(
        r'^version = "([^"]+)"',
        (pathlib.Path(__file__).parent.parent / "pyproject.toml").read_text(),
        re.MULTILINE,
    )
    assert declared is not None and pgflowrs.__version__ == declared.group(1)
    assert asyncapi.__version__ == dbapi.__version__ == pgflowrs.__version__
