"""The broker connection's own health: who this process is, how often it has
connected, whether something keeps knocking it off, and whether its login is
refused.

Two MQTT clients with one id push each other off the broker every couple of
seconds, and each one, seen from inside, merely "reconnects". Each connection
that ends within :data:`REPLACED_WITHIN_S` of being accepted is counted as
*replaced*; more than :data:`REPLACED_NOTICE_AFTER` of those within
:data:`REPLACED_WINDOW_S` raises the ``connection_replaced`` error notice, and
:data:`QUIET_CLEAR_S` without one clears it. All of it goes out on the
heartbeat (``instance_id``, ``pid``, ``connects``, ``replaced``), so homeCore
can tell two copies of a plugin apart without a shell on the host.
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from collections import deque
from typing import Callable

from .notices import PluginNotice, PluginNotices

_instance: tuple[int, str] = (os.getpid(), uuid.uuid4().hex)


def instance_id() -> str:
    """This process's instance id: chosen once per process, not per reconnect,
    so two different values for one plugin id mean two processes are running
    it. A forked child (``multiprocessing``) gets one of its own."""
    global _instance
    pid = os.getpid()
    if _instance[0] != pid:
        _instance = (pid, uuid.uuid4().hex)
    return _instance[1]


#: :func:`instance_id` for this process. Kept current in a forked child, but
#: a copy imported with ``from ... import INSTANCE_ID`` before the fork is
#: not: prefer :func:`instance_id`.
INSTANCE_ID = instance_id()

#: A connection that ends this soon after its CONNACK was most likely knocked
#: off by another client using the same id.
REPLACED_WITHIN_S = 5.0
#: How far back replaced connections are counted for the notice.
REPLACED_WINDOW_S = 5 * 60.0
#: Retry pace while the broker refuses the login: the first wait, doubled on
#: each refusal up to the cap, and back to the start once a login succeeds.
REFUSED_BACKOFF_START_S = 2
REFUSED_BACKOFF_MAX_S = 60
#: More than this many replaced connections in the window raises the notice.
REPLACED_NOTICE_AFTER = 3
#: The notice clears after this long without another replaced connection.
QUIET_CLEAR_S = 5 * 60.0

REPLACED_CODE = "connection_replaced"
LOGIN_REFUSED_CODE = "login_refused"

_live_ids: set[str] = set()
_live_lock = threading.Lock()


class DuplicatePluginError(RuntimeError):
    """This process already runs a plugin with this id."""


def _key(plugin_id: str, host: str, port: int) -> str:
    return f"{plugin_id}@{host}:{port}"


def claim_id(plugin_id: str, host: str, port: int) -> None:
    """Claim *plugin_id* on the broker at *host*:*port* for this process, or
    raise :class:`DuplicatePluginError`.

    One process, one connection per id per broker: a second client with the
    same id pushes the first off the broker, and back, every few seconds.
    Keyed by broker as well as id (``id@host:port``), so tests that each run
    a broker of their own can reuse an id in parallel.
    """
    key = _key(plugin_id, host, port)
    with _live_lock:
        if key in _live_ids:
            raise DuplicatePluginError(
                f"{plugin_id} is already connected to the broker at {host}:{port} "
                "from this process; a second connection with the same id would "
                "knock the first off the broker over and over. Run one copy per id."
            )
        _live_ids.add(key)


def release_id(plugin_id: str, host: str, port: int) -> None:
    """Give *plugin_id* on *host*:*port* back once its connection has ended."""
    with _live_lock:
        _live_ids.discard(_key(plugin_id, host, port))


def _after_fork_in_child() -> None:
    """A forked child is a process of its own: a fresh instance id, and none
    of the parent's connections (they did not come across the fork)."""
    global _live_lock, INSTANCE_ID
    _live_lock = threading.Lock()
    _live_ids.clear()
    INSTANCE_ID = instance_id()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


class ConnectionHealth:
    """Counts connects and replaced connections, and raises and clears the
    connection notices on *notices*. Thread-safe; *clock* is for tests."""

    def __init__(
        self, notices: PluginNotices, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._notices = notices
        self._clock = clock
        self._lock = threading.Lock()
        self.connects = 0
        self.replaced = 0
        self._connected_at: float | None = None
        self._recent: deque[float] = deque()
        self._last_replaced: float | None = None
        # The connection_replaced notice is up: raised once while the
        # condition holds, not again on every replaced connection.
        self._notice_raised = False
        # Logins refused in a row; drives the slower retry.
        self._refused_streak = 0

    def connected(self) -> None:
        """A CONNACK accepted the connection."""
        with self._lock:
            self.connects += 1
            self._connected_at = self._clock()
            self._refused_streak = 0
        self._notices.clear(LOGIN_REFUSED_CODE)
        self.tick()

    def disconnected(self, initiated: bool = False) -> bool:
        """The connection ended. Returns True when it counts as replaced.

        *initiated* is a disconnect this plugin asked for (stopping): never a
        replaced connection, however soon after connecting it comes.
        """
        raise_notice = False
        with self._lock:
            now = self._clock()
            at, self._connected_at = self._connected_at, None
            replaced = (
                not initiated and at is not None and now - at <= REPLACED_WITHIN_S
            )
            if replaced:
                self.replaced += 1
                self._last_replaced = now
                self._recent.append(now)
            while self._recent and now - self._recent[0] > REPLACED_WINDOW_S:
                self._recent.popleft()
            recent = len(self._recent)
            if not self._notice_raised and recent > REPLACED_NOTICE_AFTER:
                self._notice_raised = True
                raise_notice = True
        if raise_notice:
            self._notices.raise_(
                PluginNotice.error(
                    REPLACED_CODE,
                    "Another connection keeps taking this plugin's place on the "
                    f"broker ({recent} times in the last 5 minutes), so commands "
                    "can reach the wrong copy and be lost.",
                    remedy="Look for a second copy of this plugin running with the "
                    "same id (homeCore's broker connections list shows both), and "
                    "stop the extra one.",
                )
            )
        else:
            self.tick()
        return replaced

    def login_refused(self, reason: str) -> int:
        """The broker refused the login. Raises ``login_refused`` (cleared by
        the next accepted connect) and returns the wait before the next try in
        seconds: 2, doubling on each refusal in a row, up to a minute."""
        with self._lock:
            self._refused_streak += 1
            streak = self._refused_streak
        self._notices.raise_(
            PluginNotice.error(
                LOGIN_REFUSED_CODE,
                f"homeCore's broker refused this plugin's login ({reason}). It "
                "keeps trying, more slowly.",
                remedy="Check the plugin's password in homeCore's plugin config, and "
                "that its id or address is not on the broker's deny list.",
            )
        )
        return refused_backoff(streak)

    @property
    def refused_streak(self) -> int:
        """Logins refused in a row since the last accepted connect."""
        with self._lock:
            return self._refused_streak

    def tick(self) -> None:
        """Clear the replaced notice after a quiet spell. Called on every
        heartbeat and connection change."""
        with self._lock:
            quiet = (
                self._last_replaced is None
                or self._clock() - self._last_replaced >= QUIET_CLEAR_S
            )
            clear = quiet and self._notice_raised
            if clear:
                self._notice_raised = False
        if clear:
            self._notices.clear(REPLACED_CODE)


def refused_backoff(streak: int) -> int:
    """The wait in seconds after the *streak*-th refused login in a row:
    2, 4, 8, 16, 32, then 60."""
    if streak < 1:
        streak = 1
    return min(REFUSED_BACKOFF_START_S << min(streak - 1, 6), REFUSED_BACKOFF_MAX_S)
