"""What a failed connection took with it goes out on the next one, in order
and bounded, and the broker is left a will.

The tests in the second half use the real paho client against the small
broker in fake_broker.py: what paho does on a reconnect is the thing under
test, and a mock of paho would only say what the mock does."""
import logging
import threading
import types

import pytest

import homecore_plugin_sdk
from homecore_plugin_sdk import PluginBase
from homecore_plugin_sdk import unsent as unsent_mod
from homecore_plugin_sdk.unsent import MAX_HELD, MAX_SENDS, Held, Unsent, keep
from tests.fake_broker import FakeBroker, Will

STATE = "homecore/devices/t/1/state"
EVENT = "homecore/events/note"


def _held(topic, payload, retain=False):
    return Held(topic, payload.encode(), 1, retain)


def _pairs(messages):
    return [(h.topic, h.payload.decode()) for h in messages]


def _retained(held):
    return held.retain


# ── the rules ──────────────────────────────────────────────────────────


def test_order_is_kept_and_a_retained_topic_keeps_its_latest_only():
    kept, replaced, dropped = keep(
        [
            _held("s/1", "old", retain=True),
            _held("e", "first"),
            _held("s/2", "only", retain=True),
            _held("s/1", "new", retain=True),
            _held("e", "second"),
        ],
        _retained,
    )
    assert _pairs(kept) == [("e", "first"), ("s/2", "only"), ("s/1", "new"), ("e", "second")]
    assert (replaced, dropped) == (1, 0)


def test_no_more_than_the_limit_is_held_and_what_the_broker_keeps_goes_last():
    messages = [_held(f"s/{n}", "state", retain=True) for n in range(10)]
    messages += [_held("e", str(n)) for n in range(MAX_HELD)]
    kept, replaced, dropped = keep(messages, _retained)
    assert len(kept) == MAX_HELD and (replaced, dropped) == (0, 10)
    # The ten oldest events went; every retained state stayed.
    assert _pairs(kept[:10]) == [(f"s/{n}", "state") for n in range(10)]
    assert _pairs(kept[10:12]) == [("e", "10"), ("e", "11")]

    # Nothing but retained topics: then the oldest of those go.
    only_retained = [_held(f"s/{n}", "state", retain=True) for n in range(MAX_HELD + 3)]
    kept, _, dropped = keep(only_retained, _retained)
    assert dropped == 3 and kept[0].topic == "s/3" and len(kept) == MAX_HELD


class StubClient:
    """paho as far as Unsent uses it: the messages it holds, in order."""

    def __init__(self):
        self.held = []
        self.up = False
        self._mid = 0

    def is_connected(self):
        return self.up

    def publish(self, topic, payload, qos=0, retain=False):
        self._mid += 1
        payload = payload.encode() if isinstance(payload, str) else payload
        self.held.append(
            types.SimpleNamespace(
                mid=self._mid, topic=topic, payload=payload, qos=qos, retain=retain, dup=False
            )
        )
        return types.SimpleNamespace(mid=self._mid, rc=0)

    def drop_out_messages(self):
        held, self.held = self.held, []
        return held

    def fail_connection(self):
        """What paho's reconnect does: everything unacknowledged was on the
        wire, and is marked to go again as a duplicate."""
        for m in self.held:
            m.dup = True


def test_a_message_every_connection_fails_with_is_given_up(caplog):
    unsent = Unsent(lambda: "plugin.t", set)
    client = StubClient()
    client.publish("poison", "x", qos=1)
    for attempt in range(1, MAX_SENDS + 1):
        client.fail_connection()
        client.publish("e", f"new{attempt}", qos=1)
        with caplog.at_level(logging.ERROR, logger=unsent_mod.__name__):
            unsent.connected(client)
        topics = [m.topic for m in client.held]
        if attempt < MAX_SENDS:
            assert topics[0] == "poison", "sent again, and first"
        else:
            assert "poison" not in topics
            assert "taken as what the broker hangs up on" in caplog.text
        # The newer message was acknowledged on this connection.
        client.held = [m for m in client.held if m.topic == "poison"]
        for mid in range(1, 100):
            if all(m.mid != mid for m in client.held):
                unsent.acknowledged(mid)


def test_an_acknowledged_message_does_not_count_against_a_later_one():
    unsent = Unsent(lambda: "plugin.t", set)
    client = StubClient()
    for _ in range(MAX_SENDS + 2):
        # Each of these is on the wire for one failed connection, then is
        # acknowledged on the next. paho reuses message ids; the count for
        # one must not be found by the next.
        client._mid = 0
        client.publish("e", "x", qos=1)
        client.fail_connection()
        unsent.connected(client)
        assert [m.topic for m in client.held] == ["e"]
        unsent.acknowledged(client.held[0].mid)
        client.held = []


def test_an_outage_of_any_length_holds_a_bounded_number(caplog):
    unsent = Unsent(lambda: "plugin.t", lambda: {"hb"})
    client = StubClient()  # never connected
    with caplog.at_level(logging.ERROR, logger=unsent_mod.__name__):
        for n in range(5 * MAX_HELD):
            client.publish("hb", str(n), qos=1)
            unsent.published(client)
            client.publish(STATE, str(n), qos=1, retain=True)
            unsent.published(client)
            client.publish("e", str(n), qos=1)
            unsent.published(client)
            assert len(client.held) <= 2 * MAX_HELD + 2
    assert "oldest messages it was holding" in caplog.text
    unsent.connected(client)
    pairs = [(m.topic, m.payload.decode()) for m in client.held]
    last = str(5 * MAX_HELD - 1)
    assert len(pairs) == MAX_HELD
    # The latest heartbeat and state only, and the newest events, in order.
    assert [p for p in pairs if p[0] == "hb"] == [("hb", last)]
    assert [p for p in pairs if p[0] == STATE] == [(STATE, last)]
    events = [int(p[1]) for p in pairs if p[0] == "e"]
    assert events == list(range(5 * MAX_HELD - len(events), 5 * MAX_HELD))


def test_a_paho_that_cannot_give_its_messages_back_is_said_once(caplog):
    unsent = Unsent(lambda: "plugin.t", set)
    old_paho = types.SimpleNamespace(is_connected=lambda: True)
    with caplog.at_level(logging.WARNING, logger=unsent_mod.__name__):
        unsent.connected(old_paho)
        unsent.connected(old_paho)
    assert caplog.text.count("without drop_out_messages") == 1


# ── with the real paho ─────────────────────────────────────────────────


class Plugin(PluginBase):
    PLUGIN_ID = "plugin.unsent_test"

    def __init__(self, port):
        super().__init__(broker_host="127.0.0.1", broker_port=port)
        self.connects_seen = 0

    def on_connect(self):
        self.connects_seen += 1
        # What a plugin does as it connects: its devices' state, fresh.
        self.publish_state("t.1", {"fresh": self.connects_seen})

    def on_command(self, device_id, payload):
        pass


@pytest.fixture
def running(monkeypatch):
    """A plugin connected to a fake broker, reconnecting at once."""
    monkeypatch.setattr(homecore_plugin_sdk, "_RECONNECT_DELAY", (0.05, 0.05))
    broker = FakeBroker()
    plugin = Plugin(broker.port)
    thread = threading.Thread(target=plugin.run, daemon=True, name="plugin-under-test")
    thread.start()
    try:
        broker.wait_for(lambda: (STATE, '{"fresh": 1}') in broker.messages())
        yield plugin, broker
    finally:
        plugin.stop()
        thread.join(timeout=5)
        broker.close()
    assert not thread.is_alive(), "run() did not end after stop()"


def test_the_plugin_leaves_a_will_that_says_offline(running):
    plugin, broker = running
    assert broker.wills == [
        Will("homecore/plugins/plugin.unsent_test/status", b"offline", qos=1, retain=True)
    ]


def test_what_a_failed_connection_took_is_sent_first_on_the_next(running):
    plugin, broker = running
    broker.acks = False
    plugin.publish_state("t.1", {"n": 1})
    plugin.publish_event("note", {"n": 1})
    plugin.publish_state("t.1", {"n": 2})
    broker.wait_for(lambda: len(broker.messages(1)) == 4)  # sent, not acknowledged
    broker.acks = True
    broker.hang_up()
    # Published while there is no connection: held by paho, never on the wire.
    broker.wait_for(lambda: not plugin._client.is_connected())
    plugin.publish_event("note", {"n": 2})

    broker.wait_for(lambda: (STATE, '{"fresh": 2}') in broker.messages(2))
    assert broker.messages(2) == [
        # The first state is gone: the broker keeps only the latest.
        (EVENT, '{"n": 1}'),
        (STATE, '{"n": 2}'),
        (EVENT, '{"n": 2}'),
        # And only then what the plugin said as it connected.
        (STATE, '{"fresh": 2}'),
    ]
    # Each once: paho does not send them a second time itself.
    plugin.publish_event("note", {"n": 3})
    broker.wait_for(lambda: (EVENT, '{"n": 3}') in broker.messages(2))
    assert len(broker.messages(2)) == 5


def test_a_message_the_broker_hangs_up_on_stops_being_sent(running):
    plugin, broker = running
    poison = "homecore/events/poison"
    broker.hang_up_on = poison
    plugin.publish_event("poison", {})

    def settled():
        return broker.connections == MAX_SENDS + 1 and (
            STATE,
            json_fresh(MAX_SENDS + 1),
        ) in broker.messages(MAX_SENDS + 1)

    broker.wait_for(settled, timeout=20)
    sent = [topic for topic, _ in broker.messages()].count(poison)
    assert sent == MAX_SENDS
    assert poison not in [topic for topic, _ in broker.messages(MAX_SENDS + 1)]


def json_fresh(n):
    return '{"fresh": %d}' % n
