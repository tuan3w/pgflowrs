"""TLS for the asyncio driver.

The engine is sans-IO and speaks the protocol in clear; the event loop's transport owns the
socket. TLS therefore lives here, in Python, in front of the engine: for a TCP server the
driver opens the connection with a small protocol of its own, sends PostgreSQL's
``SSLRequest`` and reads the server's one-byte answer. ``S``: the transport is upgraded
with ``loop.start_tls`` and the engine's connection state becomes the protocol of the TLS
transport, so startup, authentication and every statement run inside the session.
``N``: ``prefer`` and ``allow`` go on in clear on the same socket, the other modes fail.
This is the negotiation ``libpq`` does, with its ``sslmode`` semantics:

- ``disable``: no TLS.
- ``allow``: as ``prefer`` (libpq tries a clear connection first; here TLS is tried first,
  which is never less secure).
- ``prefer``: TLS when the server accepts it; clear on ``N``. The certificate is verified
  against ``sslrootcert`` when one is given, else not at all.
- ``require``: TLS, no verification (encrypted, the server is not authenticated) unless an
  ``sslrootcert`` is given, which makes it ``verify-ca``.
- ``verify-ca``: TLS, the certificate chain is verified against ``sslrootcert``, which is
  REQUIRED (a missing, empty or unreadable file is an error); the host name is not checked.
- ``verify-full``: ``verify-ca`` and the certificate must match the host name of the
  connection (as written in the connection string, not the address it resolved to).
  Without ``sslrootcert`` the system trust store is used (``SSL_CERT_FILE`` /
  ``SSL_CERT_DIR`` change what OpenSSL loads there); ``sslrootcert=system`` is the same,
  and turns any mode into ``verify-full`` as in libpq 16.

Without ``sslmode`` and ``ssl`` the connection is in clear (libpq would use ``prefer``: a
difference, so that existing connection strings keep their exact behaviour); a TLS file
parameter (``sslrootcert``, ``sslcert``, ...) alone means ``require``. ``ssl`` (asyncpg's
spelling) takes the same words, ``true`` (``verify-full``, as asyncpg), ``false``
(``disable``) or an ``ssl.SSLContext``, which is used as given. Parameters that contradict
each other (the same key twice with two values, ``ssl`` and ``sslmode`` asking for
different modes, an ``SSLContext`` together with files or with another mode) are an error,
never a silent weakening. Only an explicit ``sslrootcert`` / ``sslcert`` / ``sslkey`` is
read (never ``~/.postgresql``). A Unix socket connection never uses TLS (libpq does the
same). TLS 1.2 is the oldest version spoken. The ``SSLContext`` of a configuration is built
once, on its first connection, and shared by every later connection of a pool (a
certificate file renewed on disk is read again by a new pool, not by a new connection).
"""

from __future__ import annotations

import asyncio
import os
import ssl
from collections.abc import Iterable
from typing import Any

from .dbapi import (
    TLS_PARAM_KEYS,
    OperationalError,
    TLSError,
    TLSNotSupportedError,
    _bad_param,
    _prepare_request,
    _render_dsn,
)

SSL_REQUEST = b"\x00\x00\x00\x08\x04\xd2\x16\x2f"

_MODES = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")
_TRUE = frozenset({"true", "1", "yes", "on", "t", "y"})
_FALSE = frozenset({"false", "0", "no", "off", "f", "n"})
# The TLS parameters of a connection string the driver does not implement: refused
# rather than ignored.
_UNSUPPORTED = frozenset(
    {
        "sslnegotiation",
        "sslcrldir",
        "sslcertmode",
        "sslcompression",
        "ssl_min_protocol_version",
        "ssl_max_protocol_version",
        "requiressl",
    }
)
TLS_KEYS = TLS_PARAM_KEYS
_FILES = ("sslrootcert", "sslcert", "sslkey", "sslcrl")
# How long a connection may take to be up (TCP, TLS negotiation, startup) when the
# connection string has no connect_timeout.
DEFAULT_CONNECT_TIMEOUT = 30.0


_bad = _bad_param


def _conflict(what: str) -> OperationalError:
    return OperationalError(f"connect: conflicting TLS parameters: {what}")


def _is_default(key: str, value: Any) -> bool:
    text = str(value).strip().lower()
    if key == "sslnegotiation":
        return text in ("", "postgres")
    if key == "requiressl":
        return text in _FALSE
    return False


def _file(values: dict[str, Any], key: str) -> str | None:
    value = values.get(key)
    if value is None:
        return None
    if not isinstance(value, (str, bytes, os.PathLike)):
        raise _bad(key, value)
    text = os.fsdecode(value)
    if not text.strip():
        raise TLSError(f"connect: {key} is empty")
    return text


def _mode_of(key: str, value: Any) -> str:
    """The mode ``sslmode=value`` / ``ssl=value`` (not an SSLContext) asks for."""
    if key == "ssl":
        if value is True:
            return "verify-full"
        if value is False:
            return "disable"
    text = str(value).strip().lower() if isinstance(value, (str, int)) else None
    if key == "ssl":
        if text in _TRUE:
            return "verify-full"
        if text in _FALSE:
            return "disable"
    if text in _MODES:
        return "prefer" if text == "allow" else text
    raise _bad(key, value if text is not None else type(value).__name__)


def _mode_of_context(context: ssl.SSLContext) -> str:
    if context.verify_mode == ssl.CERT_NONE:
        return "require"
    return "verify-full" if context.check_hostname else "verify-ca"


class TLSConfig:
    """What the TLS part of a connection's parameters asks for: the mode, the files,
    and the ``ssl.SSLContext`` built from them (on first use, off the event loop; or
    the caller's own)."""

    __slots__ = (
        "_context",
        "_pending",
        "cert",
        "crl",
        "key",
        "mode",
        "password",
        "rootcert",
        "sni",
        "user_context",
    )

    def __init__(
        self,
        mode: str,
        *,
        rootcert: str | None = None,
        cert: str | None = None,
        key: str | None = None,
        password: str | None = None,
        crl: str | None = None,
        sni: bool = True,
        context: ssl.SSLContext | None = None,
    ) -> None:
        self.mode = mode
        self.rootcert = rootcert
        self.cert = cert
        self.key = key
        self.password = password
        self.crl = crl
        self.sni = sni
        self.user_context = context
        self._context = context
        self._pending: asyncio.Future[ssl.SSLContext] | None = None

    def __repr__(self) -> str:
        return f"<TLSConfig mode={self.mode}>"  # never the files' names or the password

    @property
    def fallback(self) -> bool:
        """Whether a server that answers ``N`` is served in clear."""
        return self.mode in ("allow", "prefer") and self.user_context is None

    @property
    def verifies(self) -> bool:
        return self.mode in ("verify-ca", "verify-full") or self.rootcert is not None

    @classmethod
    def from_pairs(cls, pairs: Iterable[tuple[str, Any]]) -> TLSConfig | None:
        """The configuration for the TLS parameters ``pairs`` (a connection string's
        and ``connect`` keyword arguments', as ``(key, value)``), or ``None``: no
        TLS. Contradictions raise."""
        values: dict[str, Any] = {}
        for key, value in pairs:
            if key in values and key not in ("sslmode", "ssl"):
                if values[key] != value:
                    raise _conflict(f"{key} is given twice with different values")
            elif key in values and values[key] != value:
                if key == "ssl" and (
                    isinstance(value, ssl.SSLContext)
                    or isinstance(values[key], ssl.SSLContext)
                    or _mode_of(key, value) != _mode_of(key, values[key])
                ):
                    raise _conflict("ssl is given twice with different values")
                if key == "sslmode" and _mode_of(key, value) != _mode_of(
                    key, values[key]
                ):
                    raise _conflict("sslmode is given twice with different values")
            values[key] = value
        return cls._from_values(values)

    @classmethod
    def _from_values(cls, values: dict[str, Any]) -> TLSConfig | None:
        for key in _UNSUPPORTED:
            if key in values and not _is_default(key, values[key]):
                raise TLSNotSupportedError(
                    f"pgflowrs does not support the TLS parameter {key} yet"
                )
        asked = values.get("ssl")
        context = asked if isinstance(asked, ssl.SSLContext) else None
        by_ssl = (
            _mode_of("ssl", asked) if asked is not None and context is None else None
        )
        by_sslmode = (
            _mode_of("sslmode", values["sslmode"]) if "sslmode" in values else None
        )
        if by_ssl and by_sslmode and by_ssl != by_sslmode:
            raise _conflict(f"ssl asks for {by_ssl} but sslmode for {by_sslmode}")
        mode = by_ssl or by_sslmode
        if context is not None:
            given = [k for k in (*_FILES, "sslpassword", "sslsni") if k in values]
            if given:
                raise _conflict(
                    f"an SSLContext is given together with {', '.join(given)}"
                )
            if mode is not None and mode != _mode_of_context(context):
                raise _conflict(
                    f"the SSLContext verifies as {_mode_of_context(context)} but "
                    f"sslmode asks for {mode}"
                )
            return cls(_mode_of_context(context), context=context)
        rootcert, cert, key, crl = (_file(values, k) for k in _FILES)
        password = values.get("sslpassword")
        if password is not None and not isinstance(password, str):
            raise _bad("sslpassword", password)
        if mode is None:
            if rootcert is None and cert is None and key is None and crl is None:
                return None  # no TLS parameter: in clear, as before TLS was supported
            mode = "require"
        if mode == "disable":
            return None
        if rootcert == "system":
            mode, rootcert = "verify-full", None
        if mode == "verify-ca" and rootcert is None:
            raise TLSError(
                "connect: sslmode=verify-ca needs sslrootcert (the CA file the server's "
                "certificate must chain to); use sslmode=verify-full for the system "
                "trust store"
            )
        if (
            crl is not None
            and mode not in ("verify-ca", "verify-full")
            and rootcert is None
        ):
            raise TLSError(
                f"connect: sslcrl is given but sslmode={mode} does not verify the server's "
                "certificate"
            )
        sni = values.get("sslsni")
        sni_on = True if sni is None else str(sni).strip().lower() not in _FALSE
        if mode == "verify-full" and not sni_on:
            raise TLSNotSupportedError(
                "pgflowrs does not support sslsni=0 with sslmode=verify-full: the host "
                "name check needs the server name"
            )
        return cls(
            mode,
            rootcert=rootcert,
            cert=cert,
            key=key,
            password=password,
            crl=crl,
            sni=sni_on,
        )

    def _build(self) -> ssl.SSLContext:
        """The ``SSLContext`` of the mode (blocking: reads the certificate files)."""
        try:
            if self.verifies:
                context = ssl.create_default_context(cafile=self.rootcert)
                if self.rootcert is not None and not context.cert_store_stats()["x509"]:
                    raise ssl.SSLError(f"{self.rootcert} holds no certificate")
                context.check_hostname = False
                context.verify_mode = ssl.CERT_REQUIRED
                context.check_hostname = self.mode == "verify-full"
                if self.crl:
                    context.load_verify_locations(cafile=self.crl)
                    context.verify_flags |= ssl.VERIFY_CRL_CHECK_CHAIN
            else:
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                context.check_hostname = False
                context.verify_mode = ssl.CERT_NONE
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            if self.key and not self.cert:
                raise TLSError("connect: sslkey is set without sslcert")
            if self.cert:
                context.load_cert_chain(self.cert, self.key, self._password())
        except TLSError:
            raise
        except (OSError, ssl.SSLError, ValueError) as error:
            # the text of an OpenSSL error never holds the password
            raise TLSError(f"connect: could not set up TLS: {error}") from None
        return context

    def _password(self) -> Any:
        password = self.password
        if password is not None:
            return password

        def refuse() -> str:  # never prompt on the terminal
            raise TLSError(
                "connect: the client key is encrypted and no sslpassword was given"
            )

        return refuse

    async def context(self) -> ssl.SSLContext:
        """The context, built off the event loop the first time (the files are read
        and the system trust store loaded there); one build serves every connection."""
        context = self._context
        if context is not None:
            return context
        loop = asyncio.get_running_loop()
        pending = self._pending
        if pending is None or pending.get_loop() is not loop:
            pending = self._pending = loop.run_in_executor(None, self._build)
        try:
            context = await asyncio.shield(pending)
        except BaseException:
            if pending.done():
                self._pending = None
            raise
        self._context = context
        return context

    def server_hostname(self, host: str) -> str | None:
        """The name the TLS session is for: the SNI and, with ``verify-full``, the
        name the certificate is checked against. The host as written in the
        connection string, never the address it resolved to."""
        return host if self.sni or self.mode == "verify-full" else None


def split(dsn: str) -> tuple[str, list[tuple[str, Any]]]:
    """``dsn`` as the engine's canonical connection string without any TLS
    parameter, and those parameters."""
    if not dsn:
        return "", []
    parts, pairs = _prepare_request(dsn, None, None, None, None, None, {})
    return _render_dsn(parts), pairs


def resolve(
    dsn: str,
    user: str | None,
    password: str | None,
    host: Any,
    port: Any,
    database: str | None,
    kwargs: dict[str, Any],
) -> tuple[str, TLSConfig | None]:
    """The connection string and the TLS configuration of a ``connect(dsn, **kwargs)``
    call. The DSN is read once, here, the way the engine reads it; the TLS parameters,
    wherever given, are taken out (the engine ignores or rejects them, and an
    ``ssl.SSLContext`` could not be written into a string) and the engine gets the
    canonical re-rendering of what remains."""
    if not (
        dsn
        or kwargs
        or user is not None
        or password is not None
        or host is not None
        or port is not None
        or database is not None
    ):
        return "", None
    parts, pairs = _prepare_request(dsn, user, password, host, port, database, kwargs)
    return _render_dsn(parts), TLSConfig.from_pairs(pairs)


class _SSLProbe(asyncio.Protocol):
    """The protocol of a fresh TCP connection while it asks the server for TLS: it
    holds the server's answer, and notes any byte that follows it."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.answer: asyncio.Future[bytes] = loop.create_future()
        self.extra = False

    def data_received(self, data: bytes) -> None:
        if self.answer.done():
            self.extra = True
        else:
            self.answer.set_result(data)

    def connection_lost(self, exc: Exception | None) -> None:
        if not self.answer.done():
            self.answer.set_exception(
                exc or ConnectionError("the server closed the connection")
            )
        self.answer.exception()


class _Handshake(asyncio.Protocol):
    """The protocol a TLS transport has while its handshake runs. The engine's
    connection state takes the transport over only once the handshake succeeded, so
    a failed attempt leaves it untouched for the next server of a list."""


async def open_tls(
    loop: asyncio.AbstractEventLoop,
    state: Any,
    host: str,
    port: int,
    tls: TLSConfig,
    handshake_timeout: float | None,
) -> None:
    """Connect ``state`` (the engine's protocol) to ``host:port`` through the
    negotiation described in the module docstring. Raises ``TLSError`` for what the
    server answers that the mode cannot accept, ``ssl.SSLError`` / ``OSError`` for
    the handshake and the connection."""
    context = await tls.context()
    probe = _SSLProbe(loop)
    transport, _ = await loop.create_connection(lambda: probe, host, port)
    try:
        transport.write(SSL_REQUEST)
        answer = await probe.answer
        if len(answer) != 1 or probe.extra:
            # more than the one byte: whatever it is, it did not come from a server
            # that negotiated TLS (an injected plaintext reply must not reach the
            # session)
            raise TLSError(
                "connect: received unencrypted data after the SSL negotiation"
            )
        if answer == b"S":
            # start_tls does not call the protocol's connection_made (the protocol is
            # taken to be connected already): the TLS transport is handed over here,
            # once the handshake has succeeded
            encrypted = await loop.start_tls(
                transport,
                _Handshake(),
                context,
                server_hostname=tls.server_hostname(host),
                ssl_handshake_timeout=handshake_timeout,
            )
            if encrypted is None or encrypted.is_closing():
                raise TLSError(
                    "connect: the TLS connection was closed during the handshake"
                )
            state.encrypted = True
            encrypted.set_protocol(state)
            state.connection_made(encrypted)
        elif answer == b"N":
            if not tls.fallback:
                raise TLSError(
                    "connect: the server does not support SSL, but SSL was required "
                    f"(sslmode={tls.mode if tls.user_context is None else 'ssl=<SSLContext>'})"
                )
            transport.set_protocol(state)
            state.connection_made(transport)
        elif answer == b"E":
            raise TLSError(
                "connect: the server answered the SSL negotiation with an error "
                "(b'E'): it does not understand SSLRequest, or this is not a "
                "PostgreSQL server"
            )
        else:
            raise TLSError(
                f"connect: received an invalid response to the SSL negotiation: {answer!r}"
            )
    except BaseException:
        transport.abort()
        raise


__all__ = ["DEFAULT_CONNECT_TIMEOUT", "TLSConfig", "open_tls", "resolve", "split"]
