"""Plumbing of the TLS tests: a throwaway PKI made with the ``openssl`` CLI, a TLS-terminating
proxy in front of a plain PostgreSQL, and a real ``ssl=on`` PostgreSQL in a Docker container.

``build_pki`` makes a CA, a server certificate for ``localhost`` / ``127.0.0.1``, one for another
host name, an expired one, a revoked one (with the CA's CRL), one signed by an unrelated CA, and a
client certificate (its key also password-protected).

``TLSProxy`` answers the client's ``SSLRequest`` the way a server would (``S`` and a TLS
handshake with the certificate asked for, ``N``, or a connection reset in the middle of the
handshake), then pipes the decrypted bytes to the plain server. It runs in a thread of its own,
with its own event loop, and records what it saw (the decrypted bytes, the TLS version, the
client certificate), so the tests can tell what the driver sent and over what.
"""

from __future__ import annotations

import asyncio
import dataclasses
import pathlib
import shutil
import socket
import ssl
import subprocess
import threading
import time
import uuid
from urllib.parse import urlsplit

SSL_REQUEST = b"\x00\x00\x00\x08\x04\xd2\x16\x2f"
# The password of ``client-enc-long.key``: a string no message or log of the driver may hold.
KEY_PASSWORD = "pgf071-key-pw-ZQ91-xyzzy"

_CONFIG = """
[ca]
default_ca = CA_default
[CA_default]
dir = {dir}
database = {dir}/index.txt
new_certs_dir = {dir}/newcerts
serial = {dir}/serial
crlnumber = {dir}/crlnumber
default_md = sha256
policy = policy_any
unique_subject = no
copy_extensions = copy
default_days = 30
default_crl_days = 30
[policy_any]
commonName = supplied
"""


class OpensslMissing(RuntimeError):
    pass


def _openssl(*args: str, cwd: pathlib.Path) -> None:
    exe = shutil.which("openssl")
    if exe is None:
        raise OpensslMissing("the openssl CLI is not installed")
    done = subprocess.run([exe, *args], cwd=cwd, capture_output=True, text=True)  # noqa: PLW1510
    if done.returncode:
        raise RuntimeError(f"openssl {' '.join(args)}: {done.stderr}")


@dataclasses.dataclass(frozen=True)
class PKI:
    directory: pathlib.Path

    def path(self, name: str) -> str:
        return str(self.directory / name)

    ca = property(lambda self: self.path("ca.pem"))
    rogue_ca = property(lambda self: self.path("rogue-ca.pem"))
    crl = property(lambda self: self.path("ca.crl"))


class _Authority:
    def __init__(
        self, directory: pathlib.Path, name: str, parent: _Authority | None = None
    ) -> None:
        self.dir = directory
        self.name = name
        self.work = directory / f"{name}-db"
        (self.work / "newcerts").mkdir(parents=True)
        (self.work / "index.txt").write_text("")
        (self.work / "serial").write_text("1000\n")
        (self.work / "crlnumber").write_text("1000\n")
        self.config = directory / f"{name}.cnf"
        self.config.write_text(_CONFIG.format(dir=self.work))
        if (
            parent is not None
        ):  # an intermediate: its certificate is the parent's to issue
            parent.issue(name, f"pgflowrs test {name}", None, authority=True)
            return
        _openssl(
            "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-nodes", "-keyout", f"{name}.key", "-out", f"{name}.pem", "-days", "30",
            "-subj", f"/CN=pgflowrs test {name}",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            cwd=directory,
        )  # fmt: skip

    def issue(
        self,
        name: str,
        cn: str,
        san: str | None,
        *dates: str,
        client: bool = False,
        authority: bool = False,
    ) -> None:
        extension = ["-addext", f"subjectAltName={san}"] if san else []
        if authority:
            extension += [
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            ]  # fmt: skip
        _openssl(
            "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", f"/CN={cn}", *extension,
            cwd=self.dir,
        )  # fmt: skip
        _openssl(
            "ca", "-batch", "-config", str(self.config), "-cert", f"{self.name}.pem",
            "-keyfile", f"{self.name}.key", "-in", f"{name}.csr", "-out", f"{name}.pem",
            "-notext", *dates,
            cwd=self.dir,
        )  # fmt: skip

    def revoke(self, name: str, crl: str | None = None) -> None:
        """Revoke ``name.pem`` and write the authority's CRL (``<authority>.crl`` unless ``crl``)."""
        _openssl(
            "ca", "-config", str(self.config), "-cert", f"{self.name}.pem",
            "-keyfile", f"{self.name}.key", "-revoke", f"{name}.pem",
            cwd=self.dir,
        )  # fmt: skip
        self.gencrl(crl)

    def gencrl(self, crl: str | None = None) -> None:
        _openssl(
            "ca", "-config", str(self.config), "-cert", f"{self.name}.pem",
            "-keyfile", f"{self.name}.key", "-gencrl", "-out", crl or f"{self.name}.crl",
            cwd=self.dir,
        )  # fmt: skip


def _concatenate(directory: pathlib.Path, target: str, *sources: str) -> None:
    (directory / target).write_text(
        "".join((directory / source).read_text() for source in sources)
    )


def build_pki(directory: pathlib.Path) -> PKI:
    """The certificates the tests need, as ``name.pem`` / ``name.key`` files in ``directory``.

    Besides the leaves signed by ``ca``: ``inter`` (an intermediate CA signed by ``ca``) and
    ``inter-leaf`` (signed by ``inter``), served as ``inter-leaf-chain`` (the leaf's certificate
    followed by the intermediate's: what a server sends). ``ipv6`` is for ``localhost`` /
    ``127.0.0.1`` / ``::1`` and ``idn`` for ``xn--bcher-kva.example`` (``bücher.example``).

    CRLs: ``ca.crl`` lists ``revoked``; ``inter.crl`` (the intermediate's) lists nothing;
    ``root-inter.crl`` is the ROOT's CRL listing the intermediate. A CRL check of a whole chain
    (``VERIFY_CRL_CHECK_CHAIN``) needs the CRL of the issuer of EVERY certificate of the chain,
    the root's own included, so ``chain-ok.crl`` (``ca.crl`` + ``inter.crl``: nothing in the
    chain is revoked) and ``chain-revoked.crl`` (``root-inter.crl`` + ``inter.crl``: the
    intermediate is) hold both."""
    directory.mkdir(parents=True, exist_ok=True)
    ca = _Authority(directory, "ca")
    ca.issue("server", "localhost", "DNS:localhost,IP:127.0.0.1")
    ca.issue("dnsonly", "localhost", "DNS:localhost")
    ca.issue("wronghost", "other.example", "DNS:other.example")
    ca.issue("expired", "localhost", "DNS:localhost,IP:127.0.0.1",
             "-startdate", "20200101000000Z", "-enddate", "20200102000000Z")  # fmt: skip
    ca.issue("revoked", "localhost", "DNS:localhost,IP:127.0.0.1")
    ca.issue("client", "pgflowrs-client", None, client=True)
    ca.issue("ipv6", "localhost", "DNS:localhost,IP:127.0.0.1,IP:::1")
    ca.issue("idn", "xn--bcher-kva.example", "DNS:xn--bcher-kva.example")
    ca.revoke("revoked")
    inter = _Authority(directory, "inter", parent=ca)
    inter.issue("inter-leaf", "localhost", "DNS:localhost,IP:127.0.0.1")
    inter.gencrl()
    _concatenate(directory, "inter-leaf-chain.pem", "inter-leaf.pem", "inter.pem")
    _concatenate(directory, "inter-leaf-chain.key", "inter-leaf.key")
    ca.revoke("inter", crl="root-inter.crl")
    _concatenate(directory, "chain-ok.crl", "ca.crl", "inter.crl")
    _concatenate(directory, "chain-revoked.crl", "root-inter.crl", "inter.crl")
    # a self-signed leaf WITHOUT CA:TRUE, pinned as the root (what a libpq root.crt may be)
    _openssl(
        "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", "pinned.key", "-out", "pinned.pem", "-days", "30", "-subj", "/CN=localhost",
        "-addext", "basicConstraints=critical,CA:FALSE",
        "-addext", "keyUsage=critical,digitalSignature",
        "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        cwd=directory,
    )  # fmt: skip
    rogue = _Authority(directory, "rogue-ca")
    rogue.issue("rogue", "localhost", "DNS:localhost,IP:127.0.0.1")
    _openssl(
        "pkey", "-in", "client.key", "-aes256", "-passout", "pass:secret", "-out", "client-enc.key",
        cwd=directory,
    )  # fmt: skip
    _openssl(
        "pkey", "-in", "client.key", "-aes256", "-passout", f"pass:{KEY_PASSWORD}", "-out", "client-enc-long.key",
        cwd=directory,
    )  # fmt: skip
    return PKI(directory)


class TLSProxy:
    """``client --TLS--> TLSProxy --plain--> PostgreSQL``.

    ``answer``: ``"S"`` (TLS, with ``certificate``'s certificate), ``"N"`` (the server does not
    do SSL: the proxy then serves a plain connection), ``"reset"`` (``S``, then the connection is
    reset in the middle of the handshake), ``"garbage"`` (``E``, an answer that is neither),
    ``"silent"`` (never answers), ``"hang"`` (``S``, never handshakes), ``"startup_hang"`` (a
    complete handshake, then nothing: the startup message is read and never answered),
    ``"S_plus_extra"`` / ``"N_plus_extra"`` (``S`` / ``N`` and four more bytes in ONE segment: an
    answer a man in the middle has put plaintext into). ``client_ca`` makes the proxy ask the
    client for a certificate signed by that CA. ``max_version`` / ``min_version`` limit the TLS
    versions the server speaks. ``host`` is the address it listens on.
    """

    def __init__(
        self,
        pki: PKI,
        upstream: tuple[str, int],
        *,
        certificate: str = "server",
        answer: str = "S",
        client_ca: str | None = None,
        require_client_cert: bool = True,
        min_version: ssl.TLSVersion | None = None,
        max_version: ssl.TLSVersion | None = None,
        host: str = "127.0.0.1",
    ) -> None:
        self.pki = pki
        self.upstream = upstream
        self.answer = answer
        self.certificate = certificate
        self.client_ca = client_ca
        self.require_client_cert = require_client_cert
        self.min_version = min_version
        self.max_version = max_version
        self.host = host
        self.port = 0
        self.accepted = 0
        self.ssl_requests = 0
        self.plain_c2s = bytearray()  # what the client sent, decrypted
        self.versions: list[str] = []
        self.client_subjects: list[str] = []
        self.handshake_errors: list[str] = []
        self.sni: list[str | None] = []
        self._conns: set[asyncio.StreamWriter] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._server: asyncio.AbstractServer | None = None

    # -- lifecycle ----------------------------------------------------------------------------

    def __enter__(self) -> TLSProxy:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def _context(self) -> ssl.SSLContext:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(
            self.pki.path(f"{self.certificate}.pem"),
            self.pki.path(f"{self.certificate}.key"),
        )
        if self.min_version is not None or self.max_version is not None:
            context.set_ciphers("DEFAULT:@SECLEVEL=0")
        if self.min_version is not None:
            context.minimum_version = self.min_version
        if self.max_version is not None:
            context.maximum_version = self.max_version
        if self.client_ca:
            context.load_verify_locations(self.pki.path(self.client_ca))
            context.verify_mode = (
                ssl.CERT_REQUIRED if self.require_client_cert else ssl.CERT_OPTIONAL
            )
        context.sni_callback = self._sni
        return context

    def _sni(self, ssl_object, name, context) -> None:
        self.sni.append(name)

    def start(self) -> TLSProxy:
        self._context_for_server = self._context()
        self._thread = threading.Thread(target=self._run, name="tls-proxy", daemon=True)
        self._thread.start()
        if not self._ready.wait(10):
            raise RuntimeError("the TLS proxy did not start")
        return self

    def _run(self) -> None:
        loop = self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def boot() -> None:
            self._server = await asyncio.start_server(self._handle, self.host, 0)
            self.port = self._server.sockets[0].getsockname()[1]

        loop.run_until_complete(boot())
        self._ready.set()
        loop.run_forever()
        self._server.close()
        for writer in list(self._conns):
            writer.transport.abort()
        pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        for task in pending:
            task.cancel()
        loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        loop.close()

    def stop(self) -> None:
        loop = self._loop
        if loop is None:
            return
        loop.call_soon_threadsafe(loop.stop)
        if self._thread is not None:
            self._thread.join(10)
        self._loop = None

    def kill_all(self) -> None:
        """Reset every live connection (the server went away)."""
        assert self._loop is not None
        self._loop.call_soon_threadsafe(self._abort_all)

    def _abort_all(self) -> None:
        for writer in list(self._conns):
            writer.transport.abort()

    @property
    def active(self) -> int:
        return len(self._conns)

    # -- one connection -----------------------------------------------------------------------

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.accepted += 1
        self._conns.add(writer)
        upstream: asyncio.StreamWriter | None = None
        try:
            first = await reader.readexactly(8)
            if first != SSL_REQUEST:
                # a client that did not ask for TLS: serve it in clear
                upstream_reader, upstream = await asyncio.open_connection(
                    *self.upstream
                )
                upstream.write(first)
                self.plain_c2s += first
                await self._pipe(reader, writer, upstream_reader, upstream)
                return
            self.ssl_requests += 1
            if self.answer == "N":
                writer.write(b"N")
                await writer.drain()
                upstream_reader, upstream = await asyncio.open_connection(
                    *self.upstream
                )
                await self._pipe(reader, writer, upstream_reader, upstream)
                return
            if self.answer == "silent":  # never answers the SSLRequest
                await asyncio.sleep(60)
                return
            if self.answer in ("S_plus_extra", "N_plus_extra"):
                writer.write(self.answer[:1].encode() + b"xxxx")  # one segment
                await writer.drain()
                # what the client sends next (nothing, from a client that refuses it) is
                # recorded as plain, whatever follows the answer
                try:
                    while data := await asyncio.wait_for(reader.read(65536), 5):
                        self.plain_c2s += data
                except asyncio.TimeoutError:
                    pass
                return
            if self.answer == "garbage":
                writer.write(b"E")
                await writer.drain()
                return
            writer.write(b"S")
            await writer.drain()
            if self.answer == "hang":  # says S, never handshakes
                await asyncio.sleep(60)
                return
            if self.answer == "reset":
                writer.transport.abort()
                return
            try:
                await writer.start_tls(
                    self._context_for_server, ssl_handshake_timeout=10
                )
            except (ssl.SSLError, OSError) as error:
                self.handshake_errors.append(f"{type(error).__name__}: {error}")
                writer.transport.abort()
                return
            ssl_object = writer.get_extra_info("ssl_object")
            self.versions.append(ssl_object.version())
            peer = ssl_object.getpeercert()
            if peer:
                self.client_subjects.append(
                    dict(item[0] for item in peer["subject"]).get("commonName", "")
                )
            if (
                self.answer == "startup_hang"
            ):  # a session that never answers the startup
                while data := await reader.read(65536):
                    self.plain_c2s += data
                return
            upstream_reader, upstream = await asyncio.open_connection(*self.upstream)
            await self._pipe(reader, writer, upstream_reader, upstream)
        except (asyncio.IncompleteReadError, ConnectionError, OSError, ssl.SSLError):
            pass
        finally:
            self._conns.discard(writer)
            writer.close()
            if upstream is not None:
                upstream.close()

    async def _pipe(
        self, client_reader, client_writer, server_reader, server_writer
    ) -> None:
        async def forward(src, dst, record: bool) -> None:
            try:
                while data := await src.read(65536):
                    if record:
                        self.plain_c2s += data
                    dst.write(data)
                    await dst.drain()
            except (ConnectionError, OSError, ssl.SSLError):
                pass
            finally:
                dst.close()

        await asyncio.gather(
            forward(client_reader, server_writer, True),
            forward(server_reader, client_writer, False),
        )


# -- a real PostgreSQL with ssl=on ------------------------------------------------------------


def docker_available() -> bool:
    if shutil.which("docker") is None:
        return False
    return subprocess.run(["docker", "info"], capture_output=True).returncode == 0  # noqa: PLW1510


_HBA = """\
local all all trust
hostssl all certuser all scram-sha-256 clientcert=verify-ca
hostssl all all all scram-sha-256
hostnossl all all all reject
"""


class PostgresTLS:
    """``postgres:<tag>`` with ``ssl=on``, the PKI's server certificate, ``scram-sha-256`` over
    ``hostssl`` only (a connection in clear is rejected by the server), and a role
    ``certuser`` (password ``certpass``) that must also present a client certificate signed by
    the CA. Removed on ``stop``."""

    def __init__(self, pki: PKI, image: str, *, password: str = "tlspass") -> None:
        self.pki = pki
        self.image = image
        self.password = password
        self.name = f"pgflowrs-tls-{uuid.uuid4().hex[:8]}"
        self.port = 0

    def start(self) -> PostgresTLS:
        stage = self.pki.directory / "pg"
        stage.mkdir(exist_ok=True)
        (stage / "pg_hba.conf").write_text(_HBA)
        for name in ("server.pem", "server.key", "ca.pem"):
            shutil.copy(self.pki.directory / name, stage / name)
        script = (
            "cp /certs/server.pem /certs/server.key /certs/ca.pem /certs/pg_hba.conf /var/lib/pg-tls/ && "
            "chown postgres /var/lib/pg-tls/* && chmod 600 /var/lib/pg-tls/server.key && "
            "exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/var/lib/pg-tls/server.pem "
            "-c ssl_key_file=/var/lib/pg-tls/server.key -c ssl_ca_file=/var/lib/pg-tls/ca.pem "
            "-c hba_file=/var/lib/pg-tls/pg_hba.conf -c ssl_min_protocol_version=TLSv1.2"
        )
        done = subprocess.run(  # noqa: PLW1510
            [
                "docker", "run", "-d", "--name", self.name, "-e", f"POSTGRES_PASSWORD={self.password}",
                "-v", f"{stage}:/certs:ro", "-p", "127.0.0.1::5432", "--entrypoint", "sh",
                self.image, "-c", f"mkdir -p /var/lib/pg-tls && {script}",
            ],
            capture_output=True,
            text=True,
        )  # fmt: skip
        if done.returncode:
            raise RuntimeError(f"docker run failed: {done.stderr}")
        mapped = subprocess.run(  # noqa: PLW1510
            ["docker", "port", self.name, "5432/tcp"], capture_output=True, text=True
        ).stdout
        self.port = int(mapped.splitlines()[0].rsplit(":", 1)[1])
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            ready = subprocess.run(  # noqa: PLW1510
                [
                    "docker",
                    "exec",
                    self.name,
                    "pg_isready",
                    "-h",
                    "/var/run/postgresql",
                    "-U",
                    "postgres",
                ],
                capture_output=True,
            )
            # the init phase runs a temporary server on the socket only: wait for the real one
            if ready.returncode == 0 and self._listening():
                role = subprocess.run(  # noqa: PLW1510
                    ["docker", "exec", self.name, "psql", "-U", "postgres", "-c",
                     "CREATE ROLE certuser LOGIN SUPERUSER PASSWORD 'certpass'"],
                    capture_output=True,
                )  # fmt: skip
                if role.returncode:
                    self.stop()
                    raise RuntimeError(f"could not create the role: {role.stderr!r}")
                return self
            time.sleep(0.5)
        logs = subprocess.run(  # noqa: PLW1510
            ["docker", "logs", self.name], capture_output=True, text=True
        )
        self.stop()
        raise RuntimeError(
            f"the PostgreSQL container did not become ready: {logs.stdout} {logs.stderr}"
        )

    def _listening(self) -> bool:
        try:
            with socket.create_connection(("127.0.0.1", self.port), timeout=1) as sock:
                sock.sendall(SSL_REQUEST)
                return sock.recv(1) == b"S"
        except OSError:
            return False

    def stop(self) -> None:
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)  # noqa: PLW1510

    def url(self, **query: str) -> str:
        tail = "&".join(f"{k}={v}" for k, v in query.items())
        return (
            f"postgresql://postgres:{self.password}@localhost:{self.port}/postgres"
            + (f"?{tail}" if tail else "")
        )


def upstream_of(dsn: str) -> tuple[str, int]:
    """The host and port of a DSN."""
    parts = urlsplit(dsn)
    return parts.hostname or "127.0.0.1", parts.port or 5432


class Listener:
    """A TCP server that accepts, reads what the client sends first and closes, counting the
    connections: what reaches a socket (nothing, or an ``SSLRequest``, or a startup message)."""

    def __init__(self) -> None:
        self._sock = socket.socket()
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self._sock.settimeout(0.01)
        self.port = self._sock.getsockname()[1]
        self.count = 0
        self.base_url = f"postgresql://u:p@127.0.0.1:{self.port}/d"
        self.received = bytearray()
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
            self.count += 1
            conn.settimeout(0.05)
            try:
                self.received += conn.recv(65536)
            except OSError:
                pass
            conn.close()

    def connections(self) -> int:
        """How many connections reached the socket (the server stops: the count is final)."""
        if self._sock.fileno() == -1:
            return self.count
        self._stop.set()
        self._thread.join()
        self._sock.setblocking(False)
        while True:
            try:
                conn, _ = self._sock.accept()
            except (BlockingIOError, TimeoutError):
                break
            self.count += 1
            conn.close()
        self._sock.close()
        return self.count

    def close(self) -> None:
        self._stop.set()
        self._thread.join()
        self._sock.close()
