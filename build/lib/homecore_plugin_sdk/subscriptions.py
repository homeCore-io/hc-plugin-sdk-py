"""Whether the broker accepted each subscription, by topic.

A broker that checks topics (homeCore's recommended Mosquitto setup) can
refuse a SUBSCRIBE. The refusal comes back in the SUBACK, by message id only,
and a plugin whose subscription was refused simply never hears that topic:
its devices show up and update, and every command goes nowhere.

paho hands back the message id from ``subscribe()``, so every subscription the
SDK makes goes through :meth:`SubscriptionAnswers.subscribe`, which keeps
id → topic until the answer comes:

- a refused topic is logged once and kept in a set, and the error notice
  ``subscription_refused`` lists the set; a topic accepted later leaves it,
  and the notice clears once the set is empty;
- on each new connection every topic is asked for again, so the set starts
  over, but the notice stays until the new answers say otherwise;
- a subscription whose answer never came because the connection dropped is
  forgotten with that connection (paho throws away what it had not sent, and
  the SDK subscribes again on connect), so a later answer is never pinned on
  the wrong topic.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable

from .notices import PluginNotice, PluginNotices

logger = logging.getLogger(__name__)

SUBSCRIPTION_REFUSED_CODE = "subscription_refused"

#: The notice names this many refused topics, then says how many more.
_LISTED = 5
#: How long an answer that came before its id was recorded is kept for it.
#: The race it covers lasts microseconds; the limit stops an answer to a
#: subscription the SDK never recorded (one a plugin made on ``_client``
#: itself) from being pinned on a later one when paho's ids wrap around.
_EARLY_ANSWER_S = 10.0


def _is_refusal(code: Any) -> bool:
    """A SUBACK code that refuses: 0x80 in MQTT 3.1.1, any failure (0x80 and
    up) in v5. paho gives ``ReasonCode`` objects; a bare int is fine too."""
    return int(getattr(code, "value", code)) >= 0x80


def refused_notice(topics: set[str]) -> PluginNotice:
    """The ``subscription_refused`` notice for these topics."""
    ordered = sorted(topics)
    listed = ordered[:_LISTED]
    more = len(ordered) - len(listed)
    message = "The broker refused this plugin's subscription to " + ", ".join(listed)
    if more > 0:
        message += f" and {more} more"
    message += ": nothing on those topics reaches the plugin."
    return PluginNotice.error(
        SUBSCRIPTION_REFUSED_CODE,
        message,
        remedy="Check the broker's permissions for this plugin. With homeCore's "
        "Mosquitto setup a plugin may subscribe to its own "
        "homecore/plugins/<plugin id>/ topics and to device topics, and hears "
        "commands only for its own devices.",
    )


class SubscriptionAnswers:
    """Matches the broker's SUBACKs to topics, and raises and clears the
    ``subscription_refused`` notice on *notices*. Thread-safe; *clock* is for
    tests."""

    def __init__(
        self, notices: PluginNotices, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._notices = notices
        self._clock = clock
        self._lock = threading.Lock()
        # Subscriptions sent on this connection and not yet answered, by id.
        self._sent: dict[int, str] = {}
        # Answers whose id was not recorded yet: (refused, when).
        self._early: dict[int, tuple[bool, float]] = {}
        self._refused: set[str] = set()

    def subscribe(self, client: Any, topic: str, qos: int = 1) -> None:
        """Subscribe *client* to *topic*, keeping its id for the answer.

        The lock is not held across ``client.subscribe``: called from outside
        paho's thread, that can write to the socket and run paho callbacks,
        and one waiting on this lock would deadlock it. So the SUBACK can, in
        principle, come before the id is recorded; :meth:`answered` keeps it
        for :meth:`_record`.
        """
        result = client.subscribe(topic, qos=qos)
        try:
            rc, mid = result
        except (TypeError, ValueError):
            return
        # Not connected (paho returns no id) or not queued: nothing goes out,
        # and the topic is asked for again on the next connect.
        if rc != 0 or mid is None:
            return
        self._record(mid, topic)

    def _record(self, mid: int, topic: str) -> None:
        with self._lock:
            early = self._early.pop(mid, None)
            if early is None or self._clock() - early[1] > _EARLY_ANSWER_S:
                self._sent[mid] = topic
                return
        self._apply([(topic, early[0])])

    def answered(self, mid: int, reason_codes: list[Any]) -> None:
        """A SUBACK arrived (paho's ``on_subscribe``)."""
        # One topic per SUBSCRIBE, so one code; any refusal refuses it.
        refused = any(_is_refusal(c) for c in reason_codes)
        with self._lock:
            topic = self._sent.pop(mid, None)
            if topic is None:
                now = self._clock()
                self._early = {
                    m: a for m, a in self._early.items() if now - a[1] <= _EARLY_ANSWER_S
                }
                self._early[mid] = (refused, now)
                return
        self._apply([(topic, refused)])

    def _apply(self, answers: list[tuple[str, bool]]) -> None:
        newly_refused = []
        with self._lock:
            for topic, refused in answers:
                if refused:
                    if topic not in self._refused:
                        self._refused.add(topic)
                        newly_refused.append(topic)
                else:
                    self._refused.discard(topic)
            refused_now = set(self._refused)
        for topic in newly_refused:
            logger.error(
                "The broker refused this plugin's subscription to %s, so nothing on "
                "that topic reaches the plugin; the plugin page shows a notice. "
                "Check the broker's permissions for this plugin",
                topic,
            )
        # Outside the lock: the notices callback publishes a heartbeat.
        if refused_now:
            self._notices.raise_(refused_notice(refused_now))
        else:
            self._notices.clear(SUBSCRIPTION_REFUSED_CODE)

    def forget(self, topic: str) -> None:
        """The plugin unsubscribed from *topic*: a refusal of it no longer
        matters."""
        with self._lock:
            if topic not in self._refused:
                return
            self._refused.discard(topic)
            refused_now = set(self._refused)
        if refused_now:
            self._notices.raise_(refused_notice(refused_now))
        else:
            self._notices.clear(SUBSCRIPTION_REFUSED_CODE)

    def connection_lost(self) -> None:
        """The connection ended, or a new socket replaced it. Unanswered
        subscriptions will not be answered on it: paho drops what it had not
        sent when it reconnects, and the SDK subscribes again on connect."""
        with self._lock:
            self._sent.clear()
            self._early.clear()

    def connected(self) -> None:
        """A CONNACK accepted a new connection. Every topic is asked for
        again, so the refused set starts over; the notice stays until the
        answers say otherwise."""
        with self._lock:
            self._refused.clear()

    @property
    def refused(self) -> set[str]:
        """Topics the broker refused on this connection so far."""
        with self._lock:
            return set(self._refused)
