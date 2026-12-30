"""Messages a failed connection took with it, sent again on the next one.

paho keeps every QoS 1 publish until the broker acknowledges it, and sends
what is left again once the next connection is accepted, so a device's state,
a command's result or an alert is not lost with the connection. Left to
itself it does that in a way a plugin cannot live with:

- **after** whatever the plugin publishes as it connects, so a report from
  before the failure arrived after the fresh one and replaced it;
- **every** message of a retained topic, though the broker keeps only the
  last;
- **for ever**: a message the broker hangs up on was sent again on every
  connection, and nothing bounded what piled up while the broker was away.

:class:`Unsent` takes the messages back from paho (``drop_out_messages``)
when the broker has accepted a connection, before anything else is
published on it, and publishes them again under the Rust SDK's rules
(``core/sdk/rust/src/unsent.rs``):

- **Order is kept**: oldest first, and before anything newer.
- **A topic whose latest message is all that counts keeps only that one**:
  a retained topic, and the heartbeat, which is the plugin's whole standing
  each time.
- **Nothing is retried for ever.** A message that was on the wire for
  :data:`MAX_SENDS` connections that then failed is dropped as the likely
  cause, and no more than :data:`MAX_HELD` are held: beyond that the oldest
  the broker does not keep go first, then the oldest. Each is logged.

Messages paho never held are not covered: QoS 0 (the forwarded log lines),
which paho drops while there is no connection.

**While a connection is being made** paho would put a publish on the wire as
soon as it has a socket, before the broker has accepted the login and so
before the held messages have gone. From the socket opening until the held
messages are sent, :class:`Unsent` keeps new QoS 1 publishes back itself
(:meth:`Unsent.opening`, :meth:`Unsent.wait`), and sends them straight after
the held ones; if that connection fails first they go to paho, which holds
them for the next.

``drop_out_messages`` came with paho-mqtt 2.2.0, which is why this package
requires it.
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from typing import Any, Callable

logger = logging.getLogger(__name__)

#: How many failed connections a message may be on the wire for before it is
#: given up: one the broker hangs up on would otherwise cost every connection
#: from then on.
MAX_SENDS = 3

#: The most messages held for the next connection.
MAX_HELD = 1024


@dataclass
class Held:
    """A publish waiting for the next connection."""

    topic: str
    payload: bytes
    qos: int
    retain: bool
    #: Connections this was on the wire for, unacknowledged, when they failed.
    sent: int = 0


def keep(
    messages: list[Held], latest_only: Callable[[Held], bool]
) -> tuple[list[Held], int, int]:
    """What of *messages* (oldest first) is sent again: the kept ones in
    order, how many were replaced by a newer message on the same topic, and
    how many were dropped to stay within :data:`MAX_HELD`."""
    seen: set[str] = set()
    newest_first: list[Held] = []
    for held in reversed(messages):
        if latest_only(held):
            if held.topic in seen:
                continue
            seen.add(held.topic)
        newest_first.append(held)
    kept = newest_first[::-1]
    replaced = len(messages) - len(kept)

    over = len(kept) - MAX_HELD
    dropped = max(over, 0)
    if over > 0:
        # The oldest the broker does not keep first, then the oldest.
        trimmed: list[Held] = []
        for held in kept:
            if over > 0 and not held.retain:
                over -= 1
                continue
            trimmed.append(held)
        kept = trimmed[over:]
    return kept, replaced, dropped


class Unsent:
    """Sends what a failed connection left behind, once per connection."""

    def __init__(self, plugin_id_of: Callable[[], str], latest_only_topics: Callable[[], set[str]]) -> None:
        self._plugin_id_of = plugin_id_of
        self._latest_only_topics = latest_only_topics
        self._lock = threading.Lock()
        # paho message id → failed connections it was on the wire for, for
        # the messages sent again. Forgotten when the broker acknowledges.
        self._sent: dict[int, int] = {}
        # Publishes made since the held ones were last gone through, while
        # there was no connection.
        self._since = 0
        self._said_no_takeback = False
        # Publishes made since a socket to the broker opened, kept back until
        # the held ones have gone on that connection. None when there is
        # nothing to wait for.
        self._waiting: list[Held] | None = None

    def opening(self) -> None:
        """A socket to the broker opened. Until the broker accepts the login
        (:meth:`connected`) or the connection fails (:meth:`release`),
        publishes are kept back by :meth:`wait`."""
        with self._lock:
            if self._waiting is None:
                self._waiting = []

    def wait(self, topic: str, payload: str | bytes, qos: int, retain: bool) -> bool:
        """Keep a publish back while a connection is being made, so it does
        not go out ahead of what the last connection left behind. True when
        it was kept (the caller does not hand it to paho); False when there
        is nothing to wait for."""
        dropped = 0
        with self._lock:
            if self._waiting is None:
                return False
            body = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
            self._waiting.append(Held(topic, body, qos, retain))
            if len(self._waiting) > 2 * MAX_HELD:
                latest_topics = self._latest_only_topics()
                self._waiting, _, dropped = keep(
                    self._waiting, lambda held: held.retain or held.topic in latest_topics
                )
        if dropped:
            logger.error(
                "Plugin %s dropped the %d oldest messages it was keeping back while its "
                "connection to the broker is being made: more than %d have piled up "
                "before the broker answered. Reports that are not kept by the broker "
                "went first; homeCore does not get them",
                self._plugin_id_of(),
                dropped,
                MAX_HELD,
            )
        return True

    def release(self, client: Any) -> None:
        """Hand what :meth:`wait` kept back to paho, oldest first: sent now
        when the connection is up, held by paho for the next when it failed.
        Call it with publishing by other threads held off."""
        with self._lock:
            waiting, self._waiting = self._waiting, None
        if not waiting:
            return
        logger.debug(
            "Plugin %s hands on the %d messages it kept back while its connection "
            "to the broker was being made",
            self._plugin_id_of(),
            len(waiting),
        )
        for held in waiting:
            client.publish(held.topic, held.payload, qos=held.qos, retain=held.retain)
            self.published(client)

    def acknowledged(self, mid: int) -> None:
        """The broker acknowledged message *mid*; it is no longer counted."""
        with self._lock:
            self._sent.pop(mid, None)

    def connected(self, client: Any) -> None:
        """The broker accepted a connection: send what the last one failed
        with, before anything is published on this one. Call it first in the
        connect callback, with publishing by other threads held off."""
        self._go_through(client, connected=True)
        # And then what was published while the connection was being made.
        self.release(client)

    def published(self, client: Any) -> None:
        """A publish was handed to paho. While there is no connection they
        pile up there; every :data:`MAX_HELD` of them, go through the pile so
        an outage of any length holds a bounded number (at most twice
        :data:`MAX_HELD`)."""
        connected = client.is_connected()
        with self._lock:
            if connected:
                self._since = 0
                return
            self._since += 1
            if self._since <= MAX_HELD:
                return
        self._go_through(client, connected=False)

    def _go_through(self, client: Any, *, connected: bool) -> None:
        plugin_id = self._plugin_id_of()
        take = getattr(client, "drop_out_messages", None)
        if take is None:
            if not self._said_no_takeback:
                self._said_no_takeback = True
                logger.warning(
                    "Plugin %s runs on a paho-mqtt without drop_out_messages (older "
                    "than 2.2.0, which this SDK requires): messages a failed connection "
                    "left unsent are sent again by paho itself, after what the plugin "
                    "publishes as it connects and without a limit. Install paho-mqtt "
                    "2.2.0 or newer to have them sent first, oldest first",
                    plugin_id,
                )
            return
        taken = list(take())
        with self._lock:
            counts, self._sent = self._sent, {}
            self._since = 0
        if not taken:
            return

        messages: list[Held] = []
        for m in taken:
            # paho marks a message as a duplicate when it was on the wire,
            # unacknowledged, as the connection failed.
            sent = counts.get(m.mid, 0) + (1 if m.dup else 0)
            if sent >= MAX_SENDS:
                logger.error(
                    "Plugin %s dropped its message on %s (%d bytes): %d connections in a "
                    "row failed with it sent and not acknowledged, so it is taken as what "
                    "the broker hangs up on. It is not sent again; check the broker's log "
                    "and its permissions for this plugin",
                    plugin_id,
                    m.topic,
                    len(m.payload),
                    sent,
                )
                continue
            messages.append(Held(m.topic, bytes(m.payload), m.qos, m.retain, sent))

        latest_topics = self._latest_only_topics()
        kept, replaced, dropped = keep(
            messages, lambda held: held.retain or held.topic in latest_topics
        )
        if dropped:
            logger.error(
                "Plugin %s dropped the %d oldest messages it was holding for its next "
                "connection: more than %d have piled up while it has no connection. "
                "Reports that are not kept by the broker went first; homeCore does not "
                "get them",
                plugin_id,
                dropped,
                MAX_HELD,
            )
        if connected:
            logger.warning(
                "Plugin %s's last connection failed with %d messages not sent or not "
                "acknowledged. It is connected again and sends %d of them now, oldest "
                "first, before anything newer (replaced by a newer message on the same "
                "topic: %d)",
                plugin_id,
                len(taken),
                len(kept),
                replaced,
            )
        else:
            logger.debug(
                "Plugin %s has no connection and holds %d messages for the next one "
                "(replaced by a newer message on the same topic: %d)",
                plugin_id,
                len(kept),
                replaced,
            )

        resent: dict[int, int] = {}
        for held in kept:
            info = client.publish(held.topic, held.payload, qos=held.qos, retain=held.retain)
            if held.sent:
                resent[info.mid] = held.sent
        with self._lock:
            self._sent.update(resent)
