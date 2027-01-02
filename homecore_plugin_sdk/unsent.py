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
(``core/sdk/rust/src/unsent.rs`` and ``outbox.rs``):

- **Order is kept**: oldest first, and before anything newer.
- **A topic whose latest message is all that counts keeps only that one**:
  a retained topic, and the heartbeat, which is the plugin's whole standing
  each time.
- **Partial states of a device add up** to one with the newest value of each
  attribute, and a whole state takes the place of the partials before it. So
  does the plugin's learned state. Of a device's registrations the newest
  counts, in the place of the first.
- **What is for the moment** (a command's result, an event, an answer) is not
  sent once it is older than :data:`MOMENT`: a button press from ten minutes
  ago would run its rule now.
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

import json
import logging
import threading
import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable

from . import limits

logger = logging.getLogger(__name__)

#: How many failed connections a message may be on the wire for before it is
#: given up: one the broker hangs up on would otherwise cost every connection
#: from then on.
MAX_SENDS = 3

#: The most messages held for the next connection.
MAX_HELD = 1024

#: How many seconds something that is for the moment is worth sending: as long
#: as homeCore waits, at most, for a command to be confirmed.
MOMENT = 30.0

_PARTIAL = "/state/partial"


@dataclass
class Held:
    """A publish waiting for the next connection."""

    topic: str
    payload: bytes
    qos: int
    retain: bool
    #: Connections this was on the wire for, unacknowledged, when they failed.
    sent: int = 0
    #: When it was made (``time.monotonic``).
    made: float = field(default_factory=time.monotonic)


def _plugin_topic(topic: str) -> str:
    """The end of one of the plugin's own topics (``register``), or ``""``."""
    if not topic.startswith("homecore/plugins/"):
        return ""
    return topic[len("homecore/plugins/"):].partition("/")[2]


def _adds_up(held: Held) -> bool:
    if held.retain:
        return False
    if held.topic.startswith("homecore/devices/") and held.topic.endswith(_PARTIAL):
        return True
    return _plugin_topic(held.topic) == "state/set"


def for_the_moment(held: Held) -> bool:
    """Whether *held* says what is happening now, and nothing later."""
    lasting = ("heartbeat", "register", "unregister", "state/set")
    return not held.retain and not _adds_up(held) and _plugin_topic(held.topic) not in lasting


def _object(payload: bytes) -> dict | None:
    try:
        value = json.loads(payload)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _removals(patch: dict) -> list[str]:
    hc = patch.get("_hc")
    names = hc.get("remove") if isinstance(hc, dict) else None
    return [n for n in names if isinstance(n, str)] if isinstance(names, list) else []


def _add_up(before: Held, after: Held) -> Held | None:
    """One patch that says what *before* and then *after* say, or ``None``
    when they are not both JSON objects or would be too large as one.

    Who was behind it is as the newest says; the ids of a command that an
    older one answered are not put on a newer change."""
    old, new = _object(before.payload), _object(after.payload)
    if old is None or new is None:
        return None
    gone = _removals(new)
    removed = _removals(old) + [n for n in gone if n not in _removals(old)]
    whole = {k: v for k, v in old.items() if k not in ("_hc", "correlation_id", *gone)}
    whole.update(new)
    removed = [n for n in removed if n not in whole]
    if removed:
        whole["_hc"] = {**(whole.get("_hc") or {}), "remove": removed}
    payload = json.dumps(whole).encode("utf-8")
    if not limits.fits(after.topic, payload):
        return None
    return replace(after, payload=payload, sent=max(before.sent, after.sent))


def add_up(messages: list[Held]) -> list[Held]:
    """*messages* (oldest first) with partial states and learned state added
    up, and one registration for each device."""
    out: dict[int, Held] = {}
    places: dict[str, int] = {}
    for at, held in enumerate(messages):
        if held.retain and held.topic.startswith("homecore/devices/") and held.topic.endswith("/state"):
            # The whole state: what the partials before it said is in it.
            out.pop(places.pop(held.topic + "/partial", -1), None)
        elif _adds_up(held):
            before = places.get(held.topic)
            whole = _add_up(out[before], held) if before is not None else None
            if whole is not None:
                del out[before]
                held = whole
            places[held.topic] = at
        elif (kind := _plugin_topic(held.topic)) in ("register", "unregister") and not held.retain:
            device = (_object(held.payload) or {}).get("device_id")
            if kind == "register" and f"register {device}" in places:
                # Before what the device says, as the first was.
                at = places[f"register {device}"]
            elif kind == "unregister":
                out.pop(places.pop(f"register {device}", -1), None)
                out.pop(places.get(f"unregister {device}", -1), None)
            if isinstance(device, str):
                places[f"{kind} {device}"] = at
        out[at] = held
    return [out[at] for at in sorted(out)]


def keep(
    messages: list[Held], latest_only: Callable[[Held], bool]
) -> tuple[list[Held], int, int]:
    """What of *messages* (oldest first) is sent again: the kept ones in
    order, how many were replaced by a newer message on the same topic, and
    how many were dropped to stay within :data:`MAX_HELD`."""
    made = len(messages)
    messages = add_up(messages)
    seen: set[str] = set()
    newest_first: list[Held] = []
    for held in reversed(messages):
        if latest_only(held):
            if held.topic in seen:
                continue
            seen.add(held.topic)
        newest_first.append(held)
    kept = newest_first[::-1]
    replaced = made - len(kept)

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
        # paho message id → when it was made, until it is acknowledged.
        self._made: dict[int, float] = {}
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
            info = client.publish(held.topic, held.payload, qos=held.qos, retain=held.retain)
            self.published(client, getattr(info, "mid", None), held.made)

    def acknowledged(self, mid: int) -> None:
        """The broker acknowledged message *mid*; it is no longer counted."""
        with self._lock:
            self._sent.pop(mid, None)
            self._made.pop(mid, None)

    def connected(self, client: Any) -> None:
        """The broker accepted a connection: send what the last one failed
        with, before anything is published on this one. Call it first in the
        connect callback, with publishing by other threads held off."""
        self._go_through(client, connected=True)
        # And then what was published while the connection was being made.
        self.release(client)

    def published(self, client: Any, mid: int | None = None, made: float | None = None) -> None:
        """A publish was handed to paho, which calls it *mid*. While there is no connection they
        pile up there; every :data:`MAX_HELD` of them, go through the pile so
        an outage of any length holds a bounded number (at most twice
        :data:`MAX_HELD`)."""
        connected = client.is_connected()
        with self._lock:
            if mid is not None:
                self._made[mid] = time.monotonic() if made is None else made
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
            times, self._made = self._made, {}
            self._since = 0
        if not taken:
            return

        messages: list[Held] = []
        now = time.monotonic()
        late = 0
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
            held = Held(
                m.topic, bytes(m.payload), m.qos, m.retain, sent, times.get(m.mid, now)
            )
            if now - held.made > MOMENT and for_the_moment(held):
                late += 1
                continue
            messages.append(held)
        if late:
            logger.debug(
                "Plugin %s does not send %d command results, events or answers it could "
                "not send before: they were for the moment, and are over %d s old",
                plugin_id,
                late,
                MOMENT,
            )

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
        made: dict[int, float] = {}
        for held in kept:
            info = client.publish(held.topic, held.payload, qos=held.qos, retain=held.retain)
            made[info.mid] = held.made
            if held.sent:
                resent[info.mid] = held.sent
        with self._lock:
            self._sent.update(resent)
            self._made.update(made)
