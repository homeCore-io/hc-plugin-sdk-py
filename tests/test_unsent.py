"""What a failed connection took with it goes out on the next one, in order
and bounded, and the broker is left a will.

The tests in the second half use the real paho client against the small
broker in fake_broker.py: what paho does on a reconnect is the thing under
test, and a mock of paho would only say what the mock does."""
import json
import logging
import threading
import time
import types

import pytest

import homecore_plugin_sdk
from homecore_plugin_sdk import MessageTooLargeError, PluginBase
from homecore_plugin_sdk import unsent as unsent_mod
from homecore_plugin_sdk.unsent import MAX_HELD, MAX_SENDS, Held, Unsent, keep
from tests.fake_broker import FakeBroker, Will

STATE = "homecore/devices/t/1/state"
EVENT = "homecore/events/note"


def _held(topic, payload, retain=False):
    return Held(topic, payload.encode(), 1, retain)


def _pairs(messages):
    return [(h.topic, h.payload.decode()) for h in messages]


# ── the rules (the rest of them: test_settle.py) ───────────────────────


def test_steps_are_made_one_to_stay_below_the_limit_before_anything_is_dropped():
    partial = "homecore/devices/t/1/state/partial"
    messages = [_held(EVENT, "kept")]
    messages += [_held(partial, '{"n": %d}' % n) for n in range(3 * MAX_HELD)]
    kept, _, dropped = keep(messages)
    assert len(kept) <= MAX_HELD and dropped == 0
    assert kept[0].topic == EVENT
    assert json.loads(kept[-1].payload) == {"n": 3 * MAX_HELD - 1}


def test_no_more_than_the_limit_is_held_and_what_is_for_the_moment_goes_first():
    messages = [_held(f"s/{n}", "state", retain=True) for n in range(10)]
    messages += [_held("e", str(n)) for n in range(MAX_HELD)]
    kept, _, dropped = keep(messages)
    assert len(kept) == MAX_HELD and dropped == 10
    # The ten oldest events went; every retained state stayed.
    assert _pairs(kept[:10]) == [(f"s/{n}", "state") for n in range(10)]
    assert _pairs(kept[10:12]) == [("e", "10"), ("e", "11")]

    # Nothing but retained topics: then the oldest of those go.
    only_retained = [_held(f"s/{n}", "state", retain=True) for n in range(MAX_HELD + 3)]
    kept, _, dropped = keep(only_retained)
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
    unsent = Unsent(lambda: "plugin.t")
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


def test_what_was_for_the_moment_is_not_sent_much_later(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(unsent_mod.time, "monotonic", lambda: clock[0])
    client, unsent = StubClient(), Unsent(lambda: "plugin.t")

    def publish(topic, retain=False):
        info = client.publish(topic, b"{}", qos=1, retain=retain)
        unsent.published(client, info.mid)

    publish("homecore/events/device_button")
    publish(STATE, retain=True)
    publish("homecore/plugins/plugin.t/register")
    publish("homecore/devices/t/1/state/partial")
    clock[0] += 600
    publish("homecore/events/note")
    client.up = True
    unsent.connected(client)
    assert [m.topic.rsplit("/", 1)[1] for m in client.held] == ["register", "state", "note"]


def test_an_acknowledged_message_does_not_count_against_a_later_one():
    unsent = Unsent(lambda: "plugin.t")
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


def test_what_comes_back_is_as_old_as_when_it_was_said(monkeypatch):
    """A frozen link takes what is sent and says nothing for up to a minute."""
    clock = [100.0]
    monkeypatch.setattr(unsent_mod.time, "monotonic", lambda: clock[0])
    topic = "homecore/devices/t/1/state/partial"
    for noticed, told in ((3, [2, None]), (60, [None])):
        client, unsent = StubClient(), Unsent(lambda: "plugin.t")
        client.up = True
        for pushed in (2, None):
            info = client.publish(topic, json.dumps({"pushed": pushed}).encode(), qos=1)
            unsent.published(client, info.mid)
        clock[0] += noticed
        client.fail_connection()
        client.up = True
        unsent.connected(client)
        assert [json.loads(m.payload)["pushed"] for m in client.held] == told


def test_an_outage_of_any_length_holds_a_bounded_number(caplog):
    unsent = Unsent(lambda: "plugin.t")
    client = StubClient()  # never connected
    beat = "homecore/plugins/plugin.t/heartbeat"
    with caplog.at_level(logging.ERROR, logger=unsent_mod.__name__):
        for n in range(5 * MAX_HELD):
            for topic, retain in ((beat, False), (STATE, True), ("e", False)):
                client.publish(topic, '{"n": %d}' % n, qos=1, retain=retain)
                unsent.published(client)
            assert len(client.held) <= 2 * MAX_HELD + 2
    assert "oldest messages it was holding" in caplog.text
    unsent.connected(client)
    said = {}
    for m in client.held:
        said.setdefault(m.topic, []).append(json.loads(m.payload)["n"])
    last = 5 * MAX_HELD - 1
    assert sum(map(len, said.values())) <= MAX_HELD
    assert said[beat] == [last]
    # The newest states as they were said, and the newest events, in order.
    for topic in (STATE, "e"):
        assert said[topic] == sorted(said[topic]) and said[topic][-1] == last


def test_a_paho_that_cannot_give_its_messages_back_is_said_once(caplog):
    unsent = Unsent(lambda: "plugin.t")
    old_paho = types.SimpleNamespace(is_connected=lambda: True)
    with caplog.at_level(logging.WARNING, logger=unsent_mod.__name__):
        unsent.connected(old_paho)
        unsent.connected(old_paho)
    assert caplog.text.count("without drop_out_messages") == 1


def test_publishes_made_while_connecting_go_after_the_held_ones():
    unsent = Unsent(lambda: "plugin.t")
    client = StubClient()
    client.publish("e", "old", qos=1)
    client.fail_connection()
    assert not unsent.wait("e", "early", 1, False), "nothing to wait for yet"

    unsent.opening()  # a socket, not yet accepted
    assert unsent.wait("e", "new1", 1, False)
    assert unsent.wait(STATE, "new2", 1, True)
    assert _payloads(client) == ["old"], "kept back, not handed to paho"

    client.up = True
    unsent.connected(client)
    assert _payloads(client) == ["old", "new1", "new2"]
    assert not unsent.wait("e", "later", 1, False), "the connection is up"


def test_a_connection_that_fails_before_it_is_accepted_loses_nothing():
    unsent = Unsent(lambda: "plugin.t")
    client = StubClient()
    unsent.opening()
    assert unsent.wait("e", "one", 1, False)
    unsent.release(client)  # the socket closed with no answer
    assert _payloads(client) == ["one"], "paho holds it for the next connection"
    assert not unsent.wait("e", "two", 1, False)
    unsent.release(client)  # a second time: nothing, and no error
    assert _payloads(client) == ["one"]


def test_what_is_kept_back_while_connecting_is_bounded(caplog):
    unsent = Unsent(lambda: "plugin.t")
    client = StubClient()
    unsent.opening()
    with caplog.at_level(logging.ERROR, logger=unsent_mod.__name__):
        for n in range(5 * MAX_HELD):
            assert unsent.wait("e", str(n), 1, False)
            assert unsent.wait(STATE, str(n), 1, True)
            assert len(unsent._waiting) <= 2 * MAX_HELD
    assert "keeping back while its connection" in caplog.text
    client.up = True
    unsent.connected(client)
    pairs = [(m.topic, m.payload.decode()) for m in client.held]
    assert pairs[-2:] == [("e", str(5 * MAX_HELD - 1)), (STATE, str(5 * MAX_HELD - 1))]
    assert len(pairs) <= 2 * MAX_HELD


def _payloads(client):
    return [m.payload.decode() for m in client.held]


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
        # Each step of a device's state, in the order it was said.
        (STATE, '{"n": 1}'),
        (EVENT, '{"n": 1}'),
        (STATE, '{"n": 2}'),
        (EVENT, '{"n": 2}'),
        # And only then what the plugin said as it connected.
        (STATE, '{"fresh": 2}'),
    ]
    # Each once: paho does not send them a second time itself.
    plugin.publish_event("note", {"n": 3})
    broker.wait_for(lambda: (EVENT, '{"n": 3}') in broker.messages(2))
    assert len(broker.messages(2)) == 6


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


def test_a_publish_made_before_the_broker_accepts_goes_after_the_held_ones(running):
    """paho writes a publish to a socket the broker has not accepted yet;
    left to it, this one arrived ahead of what the last connection left."""
    plugin, broker = running
    broker.acks = False
    plugin.publish_event("note", {"n": 1})
    broker.wait_for(lambda: (EVENT, '{"n": 1}') in broker.messages(1))
    broker.acks = True
    broker.accept.clear()
    broker.hang_up()
    broker.wait_for(lambda: broker.connections == 2)  # CONNECT read, no answer yet
    plugin.publish_event("note", {"n": 2})
    time.sleep(0.2)
    assert broker.messages(2) == [], "nothing goes out before the login is accepted"
    broker.accept.set()

    broker.wait_for(lambda: (STATE, '{"fresh": 2}') in broker.messages(2))
    assert broker.messages(2) == [
        (EVENT, '{"n": 1}'),
        (EVENT, '{"n": 2}'),
        (STATE, '{"fresh": 2}'),
    ]


def test_a_login_never_answered_does_not_lose_what_was_published_meanwhile(running):
    plugin, broker = running
    broker.accept.clear()
    broker.hang_up()
    broker.wait_for(lambda: broker.connections == 2)
    plugin.publish_event("note", {"n": 1})
    broker.hang_up()  # the second connection ends unanswered
    broker.accept.set()
    broker.wait_for(lambda: (STATE, '{"fresh": 2}') in broker.messages())
    last = broker.connections
    assert broker.messages(last) == [(EVENT, '{"n": 1}'), (STATE, '{"fresh": 2}')]


def test_stopping_while_connecting_still_says_goodbye(running):
    plugin, broker = running
    broker.accept.clear()
    broker.hang_up()
    broker.wait_for(lambda: broker.connections == 2)
    plugin.stop()
    status = ("homecore/plugins/plugin.unsent_test/status", "offline")
    broker.wait_for(lambda: status in broker.messages(2))
    broker.accept.set()


# ── the plugin's own on_connect, and the heartbeat after a reconnect ───

HEARTBEAT = "homecore/plugins/plugin.unsent_test/heartbeat"


class Raising(Plugin):
    def on_connect(self):
        self.connects_seen += 1
        self.publish_state("t.1", {"fresh": self.connects_seen})
        raise MessageTooLargeError("a state too large to send")


def test_a_raising_on_connect_is_logged_and_the_plugin_goes_on(monkeypatch, caplog):
    monkeypatch.setattr(homecore_plugin_sdk, "_RECONNECT_DELAY", (0.05, 0.05))
    broker = FakeBroker()
    plugin = Raising(broker.port)
    thread = threading.Thread(target=plugin.run, daemon=True, name="plugin-under-test")
    with caplog.at_level(logging.ERROR, logger=homecore_plugin_sdk.__name__):
        thread.start()
        try:
            broker.wait_for(lambda: (STATE, '{"fresh": 1}') in broker.messages())
            # Still running, on the same connection, and still publishing.
            plugin.publish_event("note", {"n": 1})
            broker.wait_for(lambda: (EVENT, '{"n": 1}') in broker.messages(1))
            assert thread.is_alive() and broker.connections == 1
            # And the hook runs again on the next connection.
            broker.hang_up()
            broker.wait_for(lambda: (STATE, '{"fresh": 2}') in broker.messages(2))
            assert thread.is_alive()
        finally:
            plugin.stop()
            thread.join(timeout=5)
            broker.close()
    assert not thread.is_alive(), "run() did not end after stop()"
    assert "plugin.unsent_test's own on_connect hook raised" in caplog.text
    assert "a state too large to send" in caplog.text


class ManagedOnce(Plugin):
    """Turns management on at its first connection only."""

    def on_connect(self):
        if self.connects_seen == 0:
            self.enable_management(interval_secs=3600)
        super().on_connect()


class ManagedEveryTime(Plugin):
    def on_connect(self):
        self.enable_management(interval_secs=3600)
        super().on_connect()


@pytest.mark.parametrize("kind", [ManagedOnce, ManagedEveryTime])
def test_a_heartbeat_goes_out_straight_after_a_reconnect_and_only_one(monkeypatch, kind):
    monkeypatch.setattr(homecore_plugin_sdk, "_RECONNECT_DELAY", (0.05, 0.05))
    monkeypatch.setattr(homecore_plugin_sdk, "_RECONNECTED_BEAT_SECS", 3600)
    broker = FakeBroker()
    plugin = kind(broker.port)
    thread = threading.Thread(target=plugin.run, daemon=True, name="plugin-under-test")
    thread.start()

    def beats(connection):
        return [t for t, _ in broker.messages(connection)].count(HEARTBEAT)

    try:
        broker.wait_for(lambda: beats(1) == 1)
        broker.hang_up()
        broker.wait_for(lambda: beats(2) >= 1)
        # Something after it, so a second heartbeat would have arrived by now.
        plugin.publish_event("note", {"n": 1})
        broker.wait_for(lambda: (EVENT, '{"n": 1}') in broker.messages(2))
        assert beats(2) == 1
    finally:
        plugin.stop()
        thread.join(timeout=5)
        broker.close()
    assert not thread.is_alive(), "run() did not end after stop()"


def test_a_second_heartbeat_follows_a_reconnect_but_not_the_first_connect(monkeypatch):
    """The broker can say "offline" for the plugin after the one sent at once,
    and homeCore then held it stopped until the next regular heartbeat."""
    monkeypatch.setattr(homecore_plugin_sdk, "_RECONNECT_DELAY", (0.05, 0.05))
    monkeypatch.setattr(homecore_plugin_sdk, "_RECONNECTED_BEAT_SECS", 0.2, raising=False)
    broker = FakeBroker()
    plugin = ManagedOnce(broker.port)
    thread = threading.Thread(target=plugin.run, daemon=True)
    thread.start()

    def beats(connection):
        return [t for t, _ in broker.messages(connection)].count(HEARTBEAT)

    try:
        broker.wait_for(lambda: beats(1) == 1)
        time.sleep(0.5)
        assert beats(1) == 1
        broker.hang_up()
        broker.wait_for(lambda: beats(2) == 2)
        time.sleep(0.5)
        assert beats(2) == 2
    finally:
        plugin.stop()
        thread.join(timeout=5)
        broker.close()


# ── one thread writes ──────────────────────────────────────────────────


def test_only_the_loop_writes_to_the_connection(running):
    """Each publish used to write to the socket from its own thread: two at
    once could go out in the wrong order, or one inside another."""
    plugin, broker = running
    client = plugin._client
    writers, send = set(), client._sock_send

    def sock_send(data):
        writers.add(threading.current_thread().name)
        return send(data)

    client._sock_send = sock_send

    def publish(k):
        for n in range(50):
            plugin.publish_event(f"from_{k}", {"n": n})

    threads = [threading.Thread(target=publish, args=(k,)) for k in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    broker.wait_for(lambda: len(broker.messages()) == 201)
    assert writers == {"plugin-under-test"}
    for k in range(4):
        mine = [p for t, p in broker.messages() if t == f"homecore/events/from_{k}"]
        assert mine == [f'{{"n": {n}}}' for n in range(50)]


def test_a_publish_from_another_thread_does_not_wait_for_the_loop(running):
    """paho's loop looks for something to write once a second unless woken."""
    plugin, broker = running
    started = time.monotonic()
    for n in range(10):
        plugin.publish_event("note", {"n": n})
        broker.wait_for(lambda n=n: (EVENT, f'{{"n": {n}}}') in broker.messages())
    assert time.monotonic() - started < 3


def test_a_connection_lost_while_two_threads_publish_does_not_stop_the_plugin(running):
    """A publish that found the connection gone waited for the loop to finish
    its callback, and that callback, publishing, waited for it, for ever."""
    plugin, broker = running
    plugin.register_device("t.1", "T", {})
    client = plugin._client
    writing, in_callback = threading.Event(), threading.Event()
    write = client._packet_write

    def packet_write():
        if threading.current_thread().name == "plugin-under-test":
            return write()
        writing.set()
        in_callback.wait(5)
        time.sleep(0.1)
        return 7  # MQTT_ERR_CONN_LOST

    client._packet_write = packet_write

    def on_command(device_id, payload):
        in_callback.set()
        time.sleep(0.05)
        plugin.publish_event("answered", {})

    plugin.on_command = on_command
    threading.Thread(target=plugin.publish_event, args=("note", {}), daemon=True).start()
    writing.wait(0.5)
    broker.send("homecore/devices/t/1/cmd", b"{}")
    broker.wait_for(lambda: ("homecore/events/answered", "{}") in broker.messages())


def test_a_plugins_loop_goes_on_while_the_broker_is_away(running):
    """It publishes more than is ever held; nothing waits, and the newest of
    everything arrives when the broker is back."""
    plugin, broker = running
    broker.away = True
    broker.hang_up()
    broker.wait_for(lambda: not plugin._client.is_connected())
    started = time.monotonic()
    last = 3 * MAX_HELD - 1
    for n in range(last + 1):
        plugin.publish_state("t.3", {"tick": n})
        plugin.publish_state_partial("t.2", {"even" if n % 2 == 0 else "odd": n})
    assert time.monotonic() - started < 20
    broker.away = False
    broker.wait_for(lambda: (STATE, json_fresh(2)) in broker.messages(2))
    held = [(t, json.loads(p)) for t, p in broker.messages(2)]
    assert len(held) <= 2 * MAX_HELD + 1
    assert held[-1] == (STATE, {"fresh": 2})
    # The newest as it was said, and all before as what it comes to.
    ticks = [body["tick"] for topic, body in held if topic.endswith("/3/state")]
    assert ticks == list(range(ticks[0], last + 1))
    assert {k: v for topic, body in held if "/2/" in topic for k, v in body.items()} == {
        "odd": last, "even": last - 1,
    }


@pytest.mark.parametrize("frozen", [False, True])
def test_a_press_while_the_connection_is_out_is_told(running, frozen):
    """A button press is an attribute set and cleared at once. Made one, every
    press in a connection lost for half a second was lost."""
    plugin, broker = running
    if frozen:
        broker.acks = False
    else:
        broker.away = True
        broker.hang_up()
        broker.wait_for(lambda: not plugin._client.is_connected())
    steps = [{"pushed": 2}, {"pushed": None}, {"wet": True}, {"wet": False}]
    for step in steps:
        plugin.publish_state_partial("t.2", step)
    broker.away, broker.acks = False, True
    if frozen:
        broker.hang_up()
    broker.wait_for(lambda: (STATE, json_fresh(2)) in broker.messages(2))
    told = [json.loads(p) for t, p in broker.messages(2) if t.endswith("/2/state/partial")]
    assert told == steps


def test_log_lines_of_a_short_outage_go_out_after_it(running):
    """Just what somebody looks for after one: they went nowhere but the
    plugin's own output."""
    plugin, broker = running
    log = logging.getLogger("t.outage")
    handler = homecore_plugin_sdk.MqttLogHandler(plugin)
    log.addHandler(handler)
    log.setLevel(logging.INFO)
    try:
        broker.away = True
        broker.hang_up()
        broker.wait_for(lambda: not plugin._client.is_connected())
        for n in range(unsent_mod.MAX_LINES + 50):
            log.info("line %d", n)
        plugin.publish_state("t.2", {"n": 1})
        broker.away = False

        def lines():
            return [json.loads(p)["message"] for t, p in broker.messages(2) if t.endswith("/logs")]

        broker.wait_for(lambda: len(lines()) == unsent_mod.MAX_LINES)
        log.info("after")
        broker.wait_for(lambda: len(lines()) == unsent_mod.MAX_LINES + 1)
    finally:
        log.removeHandler(handler)
    assert lines() == [f"line {n}" for n in range(50, unsent_mod.MAX_LINES + 50)] + ["after"]
    topics = [t for t, _ in broker.messages(2)]
    first = topics.index("homecore/plugins/plugin.unsent_test/logs")
    assert topics.index("homecore/devices/t/2/state") < topics.index(STATE) < first


def test_old_log_lines_are_not_sent(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(unsent_mod.time, "monotonic", lambda: clock[0])
    held, sent = unsent_mod.HeldLines(), []
    assert held.add("logs", "old", connected=False)
    clock[0] += 20
    assert held.add("logs", "newer", connected=False)
    clock[0] += 20
    # Behind those that wait, not ahead.
    assert held.add("logs", "newest", connected=True)
    held.send(lambda topic, line: sent.append(line))
    assert sent == ["newer", "newest"]
    assert not held.add("logs", "now", connected=True)
