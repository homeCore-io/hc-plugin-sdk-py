"""What another thread changes while a reconnect says everything again is not
undone by it. paho is faked: the change is made at the moment the SDK is half
way through, which a real connection would not let a test choose."""
import sys
import threading
from unittest.mock import patch

from homecore_plugin_sdk import PluginAlert, PluginBase
from tests.test_plugin import _fake_paho

CMD = "homecore/devices/race/{}/cmd"


class Client:
    """Keeps what the SDK asks of paho, and runs ``meanwhile`` on a thread of
    its own at the first request on a topic."""

    def __init__(self):
        self.said = []
        self.at = None
        self.meanwhile = None
        self._thread = None

    def _did(self, what, topic, payload=None):
        self.said.append((what, topic, payload))
        if topic == self.at:
            self.at = None
            self._thread = threading.Thread(target=self.meanwhile)
            self._thread.start()
            # Long enough to finish, unless it has to wait for the SDK.
            self._thread.join(0.2)

    def is_connected(self):
        return True

    def drop_out_messages(self):
        return []

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return lambda *args, **kwargs: None

    def publish(self, topic, payload, qos=0, retain=False):
        self._did("publish", topic, payload)

    def subscribe(self, topic, qos=0):
        self._did("subscribe", topic)
        return 0, len(self.said)

    def unsubscribe(self, topic):
        self._did("unsubscribe", topic)


class Plugin(PluginBase):
    PLUGIN_ID = "plugin.race"

    def on_command(self, device_id, payload):
        pass


def _plugin(devices=("a", "b", "c")):
    p = Plugin()
    p._client = Client()
    for d in devices:
        p.register_device(f"race.{d}", d, {})
    return p


def _connect(p, at=None, meanwhile=None):
    """A connection of *p*'s, made and accepted, on which *meanwhile* runs at
    the first request on *at*. What was said on it but for the time zone."""
    client = Client()
    client.at, client.meanwhile = at, meanwhile
    with patch.dict(sys.modules, _fake_paho(client)):
        p.run()  # the loop of a faked client ends at once
    client.on_connect(client, None, None, 0, None)
    if client._thread is not None:
        client._thread.join(5)
    return [c for c in client.said if c[1] != "homecore/system/tz"]


def _last(said, topic):
    return [(what, payload) for what, t, payload in said if t == topic][-1]


def test_an_alert_cleared_while_alerts_are_said_again_stays_cleared():
    p = _plugin()
    low = PluginAlert("low_battery", "Low")
    for d in "abc":
        p.set_alerts(f"race.{d}", [low])
    said = _connect(p, "homecore/devices/race/a/alerts", lambda: p.set_alerts("race.c", []))
    assert _last(said, "homecore/devices/race/c/alerts") == ("publish", "[]")


def test_a_device_dropped_while_subscribing_again_stays_dropped():
    p = _plugin()
    said = _connect(p, CMD.format("a"), lambda: p.unregister_device("race.c"))
    assert _last(said, CMD.format("c"))[0] == "unsubscribe"


def test_a_followed_device_dropped_while_subscribing_again_stays_dropped():
    p = _plugin(())
    for d in "abc":
        p.subscribe_state(f"other.{d}")
    said = _connect(
        p, "homecore/devices/other/a/state", lambda: p.unsubscribe_state("other.c")
    )
    for kind in ("state", "state/partial"):
        assert _last(said, f"homecore/devices/other/c/{kind}")[0] == "unsubscribe"
    assert _last(said, "homecore/devices/other/b/state/partial")[0] == "subscribe"


def test_the_alerts_of_a_device_that_is_gone_go_with_it():
    """They were said again at every connect, of a device homeCore no longer
    had."""
    p = _plugin()
    p.set_alerts("race.a", [PluginAlert("low_battery", "Low")])
    p.unregister_device("race.a")
    assert _last(p._client.said, "homecore/devices/race/a/alerts") == ("publish", "")
    assert [c for c in _connect(p) if c[0] == "publish"] == []


def test_a_device_that_wants_no_commands_gets_none_until_it_asks():
    """The next connect asked for them again, and asking for them after that
    did nothing."""
    p = _plugin(("a",))
    p.unsubscribe_commands("race.a")
    assert _connect(p) == []
    p.subscribe_commands("race.a")
    assert p._client.said[-1] == ("subscribe", CMD.format("a"), None)
    assert _connect(p) == [("subscribe", CMD.format("a"), None)]
