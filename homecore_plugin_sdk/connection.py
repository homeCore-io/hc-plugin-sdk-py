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

import threading
import time
import uuid
from collections import deque
from typing import Callable

from .notices import PluginNotice, PluginNotices

#: Chosen once per process start, not per reconnect: two different values for
#: one plugin id means two processes are running it.
INSTANCE_ID = uuid.uuid4().hex

#: A connection that ends this soon after its CONNACK was most likely knocked
#: off by another client using the same id.
REPLACED_WITHIN_S = 5.0
#: How far back replaced connections are counted for the notice.
REPLACED_WINDOW_S = 5 * 60.0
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


def claim_id(plugin_id: str) -> None:
    """Claim *plugin_id* for this process, or raise :class:`DuplicatePluginError`.

    One process, one connection per id: a second client with the same id
    pushes the first off the broker, and back, every few seconds.
    """
    with _live_lock:
        if plugin_id in _live_ids:
            raise DuplicatePluginError(
                f"{plugin_id} is already connected from this process; a second "
                "connection with the same id would knock the first off the "
                "broker over and over. Run one copy per id."
            )
        _live_ids.add(plugin_id)


def release_id(plugin_id: str) -> None:
    """Give *plugin_id* back once its connection has ended."""
    with _live_lock:
        _live_ids.discard(plugin_id)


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

    def connected(self) -> None:
        """A CONNACK accepted the connection."""
        with self._lock:
            self.connects += 1
            self._connected_at = self._clock()
        self._notices.clear(LOGIN_REFUSED_CODE)
        self.tick()

    def disconnected(self) -> bool:
        """The connection ended. Returns True when it counts as replaced."""
        raise_notice = False
        with self._lock:
            now = self._clock()
            at, self._connected_at = self._connected_at, None
            replaced = at is not None and now - at <= REPLACED_WITHIN_S
            if replaced:
                self.replaced += 1
                self._last_replaced = now
                self._recent.append(now)
            while self._recent and now - self._recent[0] > REPLACED_WINDOW_S:
                self._recent.popleft()
            raise_notice = len(self._recent) > REPLACED_NOTICE_AFTER
            recent = len(self._recent)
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

    def login_refused(self, reason: str) -> None:
        """The broker refused the login. Raised until a connect succeeds."""
        self._notices.raise_(
            PluginNotice.error(
                LOGIN_REFUSED_CODE,
                f"homeCore's broker refused this plugin's login ({reason}). It "
                "keeps trying, more slowly.",
                remedy="Check the plugin's password in homeCore's plugin config, and "
                "that its id or address is not on the broker's deny list.",
            )
        )

    def tick(self) -> None:
        """Clear the replaced notice after a quiet spell. Called on every
        heartbeat and connection change."""
        with self._lock:
            quiet = (
                self._last_replaced is None
                or self._clock() - self._last_replaced >= QUIET_CLEAR_S
            )
        if quiet and REPLACED_CODE in self._notices:
            self._notices.clear(REPLACED_CODE)
