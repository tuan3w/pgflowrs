"""A scripted PostgreSQL backend on a localhost socket, for tests of the connection phase that
a real server cannot be made to play: a server that answers a startup with an ErrorResponse of
a chosen SQLSTATE, or asks for a method the client did not expect (cleartext, md5, none).

``ScriptedServer(steps)`` accepts ONE connection, reads the startup packet, then sends
``steps[0]``; each further step is sent after the client has written one more message (a
password). It records every byte the client wrote after the startup packet in ``after`` (read
until the client closes), so a test can tell that nothing, in particular no password, was
sent. Everything runs in a thread of its own.
"""

from __future__ import annotations

import socket
import struct
import threading


def msg(tag: bytes, body: bytes = b"") -> bytes:
    return tag + struct.pack(">I", len(body) + 4) + body


def auth(code: int, extra: bytes = b"") -> bytes:
    return msg(b"R", struct.pack(">i", code) + extra)


AUTH_OK = auth(0)
AUTH_CLEARTEXT = auth(3)
AUTH_MD5 = auth(5, b"\x01\x02\x03\x04")
AUTH_SCRAM = auth(10, b"SCRAM-SHA-256\0\0")
READY = msg(b"Z", b"I")
# What a server that trusts the client sends after the authentication.
GREETING = (
    AUTH_OK
    + msg(b"S", b"server_version\x0017.0\0")
    + msg(b"S", b"client_encoding\0UTF8\0")
    + msg(b"K", struct.pack(">ii", 4242, 7))
    + READY
)
def error(
    code: str,
    message: str,
    *,
    severity: str = "FATAL",
    detail: str | None = None,
    hint: str | None = None,
) -> bytes:
    fields = b"S" + severity.encode() + b"\0V" + severity.encode() + b"\0C" + code.encode() + b"\0"
    fields += b"M" + message.encode() + b"\0"
    if detail is not None:
        fields += b"D" + detail.encode() + b"\0"
    if hint is not None:
        fields += b"H" + hint.encode() + b"\0"
    return msg(b"E", fields + b"\0")


def _read_exact(sock: socket.socket, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ConnectionError("closed")
        data += chunk
    return data


class ScriptedServer:
    def __init__(self, steps: list[bytes]) -> None:
        self.steps = steps
        self.after = b""
        self.startup = b""
        self._listener = socket.socket()
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(1)
        self._listener.settimeout(20)
        self.port: int = self._listener.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        try:
            sock, _ = self._listener.accept()
        except OSError:
            return
        with sock:
            sock.settimeout(20)
            try:
                (length,) = struct.unpack(">I", _read_exact(sock, 4))
                self.startup = _read_exact(sock, length - 4)
                if not self.steps:  # hang up without a word
                    return
                for index, step in enumerate(self.steps):
                    if index:  # wait for the client's answer to the previous step
                        head = _read_exact(sock, 5)
                        (size,) = struct.unpack(">I", head[1:])
                        self.after += head + _read_exact(sock, size - 4)
                    sock.sendall(step)
                while True:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    self.after += chunk
            except (OSError, ConnectionError):
                pass

    @property
    def dsn(self) -> str:
        return f"postgresql://alice:hunter2-the-password@127.0.0.1:{self.port}/db"

    def finish(self) -> bytes:
        """Wait for the client to hang up and return what it wrote after the startup packet."""
        self._thread.join(25)
        self._listener.close()
        return self.after

    def __enter__(self) -> ScriptedServer:
        return self

    def __exit__(self, *exc: object) -> None:
        self._listener.close()
