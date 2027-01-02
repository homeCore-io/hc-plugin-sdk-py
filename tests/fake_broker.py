"""A broker small enough to read: MQTT 3.1.1 on a free local port, for the
tests that need the real paho client rather than a mock of it.

It accepts every login, answers SUBSCRIBE and PINGREQ, keeps each CONNECT's
will and every PUBLISH in the order they arrived, and acknowledges QoS 1
publishes unless told not to (``acks = False``). ``hang_up()`` closes the
client's connection the way a network failure would, and clearing ``accept``
leaves a login unanswered until it is set again."""
from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass


@dataclass
class Will:
    topic: str
    payload: bytes
    qos: int
    retain: bool


@dataclass
class Published:
    topic: str
    payload: bytes
    qos: int
    retain: bool
    dup: bool
    #: Which connection it came on, counted from 1.
    connection: int


class FakeBroker:
    def __init__(self) -> None:
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.bind(("127.0.0.1", 0))
        self._server.listen(8)
        self.port: int = self._server.getsockname()[1]
        self._lock = threading.Lock()
        self._conn: socket.socket | None = None
        self._closed = False
        #: Whether QoS 1 publishes are acknowledged.
        self.acks = True
        #: Close the connection as soon as a publish on this topic arrives.
        self.hang_up_on: str | None = None
        #: Cleared, a CONNECT is read but not answered until it is set.
        self.accept = threading.Event()
        self.accept.set()
        #: Set, every new connection is closed at once: the broker is away.
        self.away = False
        self.connections = 0
        self.wills: list[Will | None] = []
        self.published: list[Published] = []
        threading.Thread(target=self._accept, daemon=True, name="fake-broker").start()

    # ── for the test ──────────────────────────────────────────────────────

    def hang_up(self) -> None:
        """End the current connection without a word."""
        with self._lock:
            conn, self._conn = self._conn, None
        if conn is not None:
            _close(conn)

    def send(self, topic: str, payload: bytes, retain: bool = False) -> None:
        """Hand the client a message, at QoS 0."""
        name = topic.encode()
        body = len(name).to_bytes(2, "big") + name + payload
        size, head = len(body), bytes([0x31 if retain else 0x30])
        while True:
            size, low = size >> 7, size & 0x7F
            head += bytes([low | (0x80 if size else 0)])
            if not size:
                break
        with self._lock:
            conn = self._conn
        assert conn is not None, "no client is connected"
        conn.sendall(head + body)

    def close(self) -> None:
        self._closed = True
        self.hang_up()
        self._server.close()

    def messages(self, connection: int | None = None) -> list[tuple[str, str]]:
        """(topic, payload) of what has arrived, in order."""
        with self._lock:
            return [
                (p.topic, p.payload.decode())
                for p in self.published
                if connection is None or p.connection == connection
            ]

    def wait_for(self, what, timeout: float = 5.0) -> None:
        """Wait until ``what()`` is true; fail the test when it never is."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if what():
                return
            time.sleep(0.01)
        raise AssertionError(
            f"timed out after {timeout}s; connections={self.connections}, "
            f"published={self.messages()}"
        )

    # ── the broker ────────────────────────────────────────────────────────

    def _accept(self) -> None:
        while not self._closed:
            try:
                conn, _ = self._server.accept()
            except OSError:
                return
            if self.away:
                _close(conn)
                continue
            threading.Thread(
                target=self._serve, args=(conn,), daemon=True, name="fake-broker-conn"
            ).start()

    def _accept_later(self, conn: socket.socket) -> None:
        self.accept.wait()
        try:
            conn.sendall(b"\x20\x02\x00\x00")
        except OSError:
            pass  # the client has gone; nothing to answer

    def _serve(self, conn: socket.socket) -> None:
        number = 0
        try:
            while True:
                packet = _read_packet(conn)
                if packet is None:
                    return
                kind, flags, body = packet
                if kind == 1:  # CONNECT
                    with self._lock:
                        self.connections += 1
                        number = self.connections
                        self.wills.append(_will_of(body))
                        self._conn = conn
                    if self.accept.is_set():
                        conn.sendall(b"\x20\x02\x00\x00")
                    else:
                        # Answered later, while this thread goes on reading
                        # what the client sends in the meantime.
                        threading.Thread(
                            target=self._accept_later, args=(conn,), daemon=True
                        ).start()
                elif kind == 3:  # PUBLISH
                    qos = (flags >> 1) & 3
                    n = int.from_bytes(body[:2], "big")
                    topic = body[2 : 2 + n].decode()
                    rest = body[2 + n :]
                    mid = b""
                    if qos:
                        mid, rest = rest[:2], rest[2:]
                    with self._lock:
                        self.published.append(
                            Published(topic, rest, qos, bool(flags & 1), bool(flags & 8), number)
                        )
                    if topic == self.hang_up_on:
                        return
                    if qos == 1 and self.acks:
                        conn.sendall(b"\x40\x02" + mid)
                elif kind == 8:  # SUBSCRIBE: grant QoS 1 to each filter
                    mid, rest, count = body[:2], body[2:], 0
                    while rest:
                        n = int.from_bytes(rest[:2], "big")
                        rest = rest[2 + n + 1 :]
                        count += 1
                    conn.sendall(bytes([0x90, 2 + count]) + mid + b"\x01" * count)
                elif kind == 12:  # PINGREQ
                    conn.sendall(b"\xd0\x00")
                elif kind == 14:  # DISCONNECT
                    return
        except OSError:
            return
        finally:
            _close(conn)


def _close(conn: socket.socket) -> None:
    try:
        conn.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    conn.close()


def _read_exact(conn: socket.socket, n: int) -> bytes | None:
    data = b""
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


def _read_packet(conn: socket.socket) -> tuple[int, int, bytes] | None:
    head = _read_exact(conn, 1)
    if head is None:
        return None
    length, shift = 0, 0
    while True:
        byte = _read_exact(conn, 1)
        if byte is None:
            return None
        length |= (byte[0] & 0x7F) << shift
        shift += 7
        if not byte[0] & 0x80:
            break
    body = _read_exact(conn, length) if length else b""
    if body is None:
        return None
    return head[0] >> 4, head[0] & 0x0F, body


def _will_of(body: bytes) -> Will | None:
    """The will a CONNECT carries, if it carries one."""
    n = int.from_bytes(body[:2], "big")
    flags = body[2 + n + 1]
    if not flags & 0x04:
        return None
    at = 2 + n + 4  # protocol name, level, flags, keep alive

    def field(at: int) -> tuple[bytes, int]:
        size = int.from_bytes(body[at : at + 2], "big")
        return body[at + 2 : at + 2 + size], at + 2 + size

    _client_id, at = field(at)
    topic, at = field(at)
    payload, at = field(at)
    return Will(topic.decode(), payload, (flags >> 3) & 3, bool(flags & 0x20))
