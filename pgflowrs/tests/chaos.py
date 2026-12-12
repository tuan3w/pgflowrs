"""A chaos TCP proxy for PostgreSQL connections.

``ChaosProxy`` sits between a driver and the server, in a thread of its own with
its own event loop (so a blocking sync driver and any asyncio loop can use it),
and can

* **fragment** both directions into random chunk sizes, down to one byte, with
  random short delays between the pieces (``chunks=``, ``delay_ms=``);
* **cut** a connection abruptly after N bytes of one direction: a clean FIN
  (``close``) or a TCP reset (``reset``), N counted from the start of the
  connection, so it lands in the handshake, in the middle of a message, or in
  the middle of a row stream;
* **hang** a connection after N bytes (``hang``) or the whole proxy (``pause``)
  without closing it, to exercise timeouts and cancellation;
* **kill** every live connection at once (``kill_all``).

Faults are armed per connection: ``arm(Fault(...))`` applies to the next
connection accepted (``times`` of them), so a test names the exact byte at
which the next session breaks.

Usage::

    with ChaosProxy(host, port, chunks="bytes") as proxy:
        dsn = f"postgresql://u:p@127.0.0.1:{proxy.port}/db"
        proxy.arm(Fault("s2c", after=120, kind="reset"))
"""

from __future__ import annotations

import asyncio
import dataclasses
import random
import socket
import struct
import threading
from collections import deque

CHUNK_PROFILES = {
    "whole": lambda rng: 1 << 30,
    "bytes": lambda rng: rng.choice((1, 1, 1, 2, 3)),
    "mixed": lambda rng: (
        1 if (r := rng.random()) < 0.25 else rng.randint(1, 64) if r < 0.75 else rng.randint(1, 4096)
    ),
    "frames": lambda rng: rng.randint(1, 16384),
}


@dataclasses.dataclass(frozen=True)
class Fault:
    """Break one direction of a connection after ``after`` forwarded bytes.

    ``direction`` is ``s2c`` (server to client) or ``c2s``; ``kind`` is
    ``close`` (FIN), ``reset`` (RST) or ``hang`` (stop forwarding, keep open).
    """

    direction: str
    after: int
    kind: str = "close"


class _Conn:
    __slots__ = ("client", "fault", "server", "tasks")

    def __init__(self, fault: Fault | None) -> None:
        self.fault = fault
        self.client: asyncio.StreamWriter | None = None
        self.server: asyncio.StreamWriter | None = None
        self.tasks: list[asyncio.Task] = []


def _linger_reset(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        except OSError:
            pass


class ChaosProxy:
    def __init__(
        self,
        host: str,
        port: int,
        *,
        chunks: str = "whole",
        delay_ms: float = 0.0,
        delay_p: float = 0.0,
        seed: int = 0,
        record: bool = False,
    ) -> None:
        self.target = (host, port)
        self.chunks = chunks
        self.delay_ms = delay_ms
        self.delay_p = delay_p
        self.rng = random.Random(seed)
        self.port = 0
        self.accepted = 0
        self.bytes_c2s = 0
        self.bytes_s2c = 0
        self.record = record
        self.captured = {"c2s": bytearray(), "s2c": bytearray()}
        self._armed: deque[Fault] = deque()
        self._lock = threading.Lock()
        self._conns: set[_Conn] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._gate: asyncio.Event | None = None
        self._server: asyncio.AbstractServer | None = None

    # -- lifecycle -------------------------------------------------------------------

    def __enter__(self) -> ChaosProxy:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def start(self) -> ChaosProxy:
        self._thread = threading.Thread(target=self._run, name="chaos-proxy", daemon=True)
        self._thread.start()
        if not self._ready.wait(10):
            raise RuntimeError("the chaos proxy did not start")
        return self

    def _run(self) -> None:
        loop = self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._gate = asyncio.Event()
        self._gate.set()

        async def boot() -> None:
            self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
            self.port = self._server.sockets[0].getsockname()[1]

        loop.run_until_complete(boot())
        self._ready.set()
        loop.run_forever()
        loop.run_until_complete(self._shutdown())
        loop.close()

    async def _shutdown(self) -> None:
        assert self._server is not None
        self._server.close()
        for conn in list(self._conns):
            self._abort(conn)
        tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def stop(self) -> None:
        loop = self._loop
        if loop is None:
            return
        loop.call_soon_threadsafe(loop.stop)
        if self._thread is not None:
            self._thread.join(10)
        self._loop = None

    # -- controls (any thread) -------------------------------------------------------------

    def arm(self, fault: Fault, times: int = 1) -> None:
        """Apply ``fault`` to each of the next ``times`` accepted connections."""
        with self._lock:
            self._armed.extend([fault] * times)

    def disarm(self) -> None:
        with self._lock:
            self._armed.clear()

    def pause(self) -> None:
        """Stop forwarding on every connection (they stay open) until ``resume``."""
        assert self._loop is not None and self._gate is not None
        self._loop.call_soon_threadsafe(self._gate.clear)

    def resume(self) -> None:
        assert self._loop is not None and self._gate is not None
        self._loop.call_soon_threadsafe(self._gate.set)

    def kill_all(self, reset: bool = True) -> None:
        """Abruptly end every live connection."""
        assert self._loop is not None
        self._loop.call_soon_threadsafe(self._kill_all, reset)

    def _kill_all(self, reset: bool) -> None:
        for conn in list(self._conns):
            self._abort(conn, reset)

    @property
    def active(self) -> int:
        """Live proxied connections."""
        return len(self._conns)

    # -- the pipes (proxy thread) ------------------------------------------------------------

    def _abort(self, conn: _Conn, reset: bool = True) -> None:
        for writer in (conn.client, conn.server):
            if writer is None:
                continue
            if reset:
                _linger_reset(writer)
                writer.transport.abort()
            else:
                writer.close()
        for task in conn.tasks:
            if task is not asyncio.current_task():
                task.cancel()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with self._lock:
            fault = self._armed.popleft() if self._armed else None
        self.accepted += 1
        conn = _Conn(fault)
        conn.client = writer
        self._conns.add(conn)
        try:
            try:
                s_reader, s_writer = await asyncio.open_connection(*self.target)
            except OSError:
                writer.close()
                return
            conn.server = s_writer
            for w in (writer, s_writer):
                sock = w.get_extra_info("socket")
                if sock is not None:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn.tasks = [
                asyncio.ensure_future(self._pipe(conn, reader, s_writer, "c2s")),
                asyncio.ensure_future(self._pipe(conn, s_reader, writer, "s2c")),
            ]
            await asyncio.wait(conn.tasks, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            pass
        finally:
            for task in conn.tasks:
                task.cancel()
            for w in (conn.client, conn.server):
                if w is not None:
                    w.close()
            self._conns.discard(conn)

    def _split(self, data: bytes):
        pick = CHUNK_PROFILES[self.chunks]
        i = 0
        n = len(data)
        while i < n:
            size = max(1, pick(self.rng))
            yield data[i : i + size]
            i += size

    async def _pipe(
        self,
        conn: _Conn,
        src: asyncio.StreamReader,
        dst: asyncio.StreamWriter,
        direction: str,
    ) -> None:
        fault = conn.fault if conn.fault is not None and conn.fault.direction == direction else None
        sent = 0
        assert self._gate is not None
        try:
            while True:
                data = await src.read(65536)
                if not data:
                    return
                await self._gate.wait()
                for piece in self._split(data):
                    if fault is not None and sent + len(piece) > fault.after:
                        head = piece[: fault.after - sent]
                        if head:
                            dst.write(head)
                            await dst.drain()
                        await self._apply(conn, fault)
                        return
                    dst.write(piece)
                    await dst.drain()
                    sent += len(piece)
                    if self.record:
                        self.captured[direction] += piece
                    if direction == "c2s":
                        self.bytes_c2s += len(piece)
                    else:
                        self.bytes_s2c += len(piece)
                    if self.delay_p and self.rng.random() < self.delay_p:
                        await asyncio.sleep(self.rng.uniform(0, self.delay_ms) / 1000)
                    await self._gate.wait()
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            return

    async def _apply(self, conn: _Conn, fault: Fault) -> None:
        if fault.kind == "hang":
            await asyncio.Event().wait()
        elif fault.kind == "reset":
            self._abort(conn, reset=True)
        else:
            self._abort(conn, reset=False)
