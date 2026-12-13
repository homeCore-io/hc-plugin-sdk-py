"""The broker's answers to subscriptions, and TCP_NODELAY on the broker socket.

A refused subscription is logged and raised as the ``subscription_refused``
notice, pinned on the right topic, cleared when accepted, started over on a
reconnect, and never confused with a subscription the dropped connection
left unanswered. No broker: paho is faked the way test_plugin.py does it."""

import logging
import socket
import sys
from unittest.mock import MagicMock, patch

from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

from homecore_plugin_sdk import PluginBase, _set_nodelay, device_topic
from homecore_plugin_sdk.notices import PluginNotices
from homecore_plugin_sdk.subscriptions import (
    SUBSCRIPTION_REFUSED_CODE,
    SubscriptionAnswers,
)

from tests.test_plugin import _fake_paho

# paho's own SUBACK codes, as on_subscribe hands them over.
GRANTED = ReasonCode(PacketTypes.SUBACK, identifier=1)
REFUSED = ReasonCode(PacketTypes.SUBACK, identifier=0x80)


class Plugin(PluginBase):
    PLUGIN_ID = "plugin.sub_test"

    def __init__(self):
        super().__init__(broker_host="127.0.0.1", broker_port=1883)

    def on_command(self, device_id, payload):
        pass


def _client() -> MagicMock:
    """A paho client whose subscribe() hands out ids 1, 2, 3, … as paho does."""
    client = MagicMock()
    mids = iter(range(1, 1000))
    client.subscribe.side_effect = lambda topic, qos=0: (0, next(mids))
    return client


def _running(plugin: PluginBase) -> MagicMock:
    client = _client()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()  # loop_forever is a mock, so this returns at once
    return client


def _mids(client: MagicMock) -> dict[str, int]:
    """Topic → the id its latest subscribe got (ids go out in call order)."""
    return {c[0][0]: i + 1 for i, c in enumerate(client.subscribe.call_args_list)}


def _notice(plugin: PluginBase):
    found = [n for n in plugin.notices.snapshot() if n.code == SUBSCRIPTION_REFUSED_CODE]
    return found[0] if found else None


# ── the ledger on its own ─────────────────────────────────────────────


def test_each_answer_names_its_topic():
    notices = PluginNotices()
    answers = SubscriptionAnswers(notices)
    client = _client()
    answers.subscribe(client, "a/cmd")
    answers.subscribe(client, "b/cmd")
    answers.answered(2, [REFUSED])
    assert answers.refused == {"b/cmd"}
    answers.answered(1, [GRANTED])
    assert answers.refused == {"b/cmd"}
    notice = notices.snapshot()[0]
    assert notice.code == SUBSCRIPTION_REFUSED_CODE
    assert notice.level.value == "error"
    assert notice.message == (
        "The broker refused this plugin's subscription to b/cmd: nothing on "
        "those topics reaches the plugin."
    )
    assert "homecore/plugins/<plugin id>/" in notice.remedy


def test_the_notice_lists_five_topics_and_counts_the_rest():
    notices = PluginNotices()
    answers = SubscriptionAnswers(notices)
    client = _client()
    for i in range(7):
        answers.subscribe(client, f"t/{i}")
    for mid in range(1, 8):
        answers.answered(mid, [REFUSED])
    assert notices.snapshot()[0].message == (
        "The broker refused this plugin's subscription to t/0, t/1, t/2, t/3, "
        "t/4 and 2 more: nothing on those topics reaches the plugin."
    )


def test_a_refusal_is_logged_once_per_topic(caplog):
    answers = SubscriptionAnswers(PluginNotices())
    client = _client()
    answers.subscribe(client, "a/cmd")
    answers.subscribe(client, "a/cmd")
    with caplog.at_level(logging.ERROR):
        answers.answered(1, [REFUSED])
        answers.answered(2, [REFUSED])
    logged = [r for r in caplog.records if "refused this plugin's subscription" in r.message]
    assert len(logged) == 1
    assert "a/cmd" in logged[0].message
    assert "Check the broker's permissions for this plugin" in logged[0].message


def test_an_answer_before_its_id_is_recorded_still_counts():
    """paho can read the SUBACK on its own thread before subscribe() has
    returned the id to the SDK."""
    answers = SubscriptionAnswers(PluginNotices())
    client = MagicMock()

    def subscribe(topic, qos=0):
        answers.answered(9, [REFUSED])  # the SUBACK wins the race
        return (0, 9)

    client.subscribe.side_effect = subscribe
    answers.subscribe(client, "a/cmd")
    assert answers.refused == {"a/cmd"}


def test_a_subscribe_while_disconnected_records_nothing():
    answers = SubscriptionAnswers(PluginNotices())
    client = MagicMock()
    client.subscribe.return_value = (4, None)  # MQTT_ERR_NO_CONN
    answers.subscribe(client, "a/cmd")
    answers.answered(1, [REFUSED])
    assert answers.refused == set()


# ── through the plugin ────────────────────────────────────────────────


def test_a_refused_command_topic_raises_the_notice_and_acceptance_clears_it():
    plugin = Plugin()
    client = _running(plugin)
    client.on_connect(client, None, None, 0, None)
    plugin.subscribe_commands("light.01")
    plugin.subscribe_commands("light.02")
    mids = _mids(client)

    client.on_subscribe(client, None, mids["homecore/devices/light/02/cmd"], [REFUSED], None)
    client.on_subscribe(client, None, mids["homecore/devices/light/01/cmd"], [GRANTED], None)
    assert "homecore/devices/light/02/cmd" in _notice(plugin).message
    assert "light.01" not in _notice(plugin).message

    # The broker's permissions are fixed; the next connect asks again.
    client.on_connect(client, None, None, 0, None)
    mids = _mids(client)
    client.on_subscribe(client, None, mids["homecore/devices/light/02/cmd"], [GRANTED], None)
    assert _notice(plugin) is None


def test_a_reconnect_starts_over_but_keeps_the_notice_until_answers_come():
    plugin = Plugin()
    client = _running(plugin)
    client.on_connect(client, None, None, 0, None)
    plugin.subscribe_commands("x.a")
    plugin.subscribe_commands("x.b")
    mids = _mids(client)
    client.on_subscribe(client, None, mids["homecore/devices/x/a/cmd"], [REFUSED], None)
    client.on_subscribe(client, None, mids["homecore/devices/x/b/cmd"], [REFUSED], None)
    assert plugin._subscriptions.refused == {
        "homecore/devices/x/a/cmd",
        "homecore/devices/x/b/cmd",
    }

    client.on_disconnect(client, None, None, 7, None)
    client.on_socket_open(client, None, MagicMock())
    client.on_connect(client, None, None, 0, None)
    # Every topic is asked for again, so the set starts over…
    assert plugin._subscriptions.refused == set()
    # …but the notice stays until the broker answers.
    assert _notice(plugin) is not None

    mids = _mids(client)
    client.on_subscribe(client, None, mids["homecore/devices/x/a/cmd"], [GRANTED], None)
    # b still unanswered on this connection: nothing refused, so it clears.
    assert _notice(plugin) is None
    client.on_subscribe(client, None, mids["homecore/devices/x/b/cmd"], [REFUSED], None)
    assert _notice(plugin).message.startswith(
        "The broker refused this plugin's subscription to homecore/devices/x/b/cmd:"
    )


def test_an_answer_owed_by_a_dropped_connection_is_not_pinned_on_another_topic():
    plugin = Plugin()
    client = _running(plugin)
    client.on_connect(client, None, None, 0, None)
    plugin.subscribe_commands("x.a")
    stale = _mids(client)["homecore/devices/x/a/cmd"]

    # The connection drops before the broker answered.
    client.on_disconnect(client, None, None, 7, None)
    client.on_socket_open(client, None, MagicMock())
    client.on_connect(client, None, None, 0, None)

    # An answer carrying the old packet id names nothing now.
    client.on_subscribe(client, None, stale, [REFUSED], None)
    assert _notice(plugin) is None
    assert plugin._subscriptions.refused == set()

    # The new connection's own answer still finds its topic.
    client.on_subscribe(client, None, _mids(client)["homecore/devices/x/a/cmd"], [REFUSED], None)
    assert plugin._subscriptions.refused == {"homecore/devices/x/a/cmd"}


def test_management_and_state_subscriptions_are_checked_too():
    plugin = Plugin()
    client = _running(plugin)
    client.on_connect(client, None, None, 0, None)
    plugin.enable_management(interval_secs=3600)
    plugin.subscribe_state("sensor.x")
    mids = _mids(client)
    client.on_subscribe(
        client, None, mids["homecore/plugins/plugin.sub_test/manage/cmd"], [REFUSED], None
    )
    client.on_subscribe(client, None, mids["homecore/devices/sensor/x/state"], [REFUSED], None)
    assert plugin._subscriptions.refused == {
        "homecore/plugins/plugin.sub_test/manage/cmd",
        "homecore/devices/sensor/x/state",
    }
    # A topic the plugin no longer wants no longer counts against it.
    plugin.unsubscribe_state("sensor.x")
    assert plugin._subscriptions.refused == {"homecore/plugins/plugin.sub_test/manage/cmd"}
    plugin.stop()


# ── state subscriptions across connects ───────────────────────────────


def _state_subscribes(client: MagicMock, device_id: str) -> int:
    topic = device_topic(device_id, "state")
    return sum(1 for c in client.subscribe.call_args_list if c[0][0] == topic)


def test_a_state_subscription_survives_a_reconnect():
    """Made outside on_connect, it used to be lost at the first reconnect:
    the broker forgets subscriptions and nothing asked for it again."""
    plugin = Plugin()
    plugin.subscribe_state("sensor.early")  # before run(): no client yet
    client = _running(plugin)
    client.on_connect(client, None, None, 0, None)
    assert _state_subscribes(client, "sensor.early") == 1
    plugin.subscribe_state("sensor.late")  # while connected
    assert _state_subscribes(client, "sensor.late") == 1

    client.on_connect(client, None, None, 0, None)  # a reconnect
    assert _state_subscribes(client, "sensor.early") == 2
    assert _state_subscribes(client, "sensor.late") == 2

    plugin.unsubscribe_state("sensor.late")
    client.on_connect(client, None, None, 0, None)
    assert _state_subscribes(client, "sensor.early") == 3
    assert _state_subscribes(client, "sensor.late") == 2
    plugin.stop()


def test_subscribing_from_on_connect_asks_once_per_connect():
    """The README's pattern: the SDK's own resubscription and the plugin's
    call in on_connect must not both go out."""

    class Follower(Plugin):
        def on_connect(self):
            self.subscribe_state("sensor.hallway")

    plugin = Follower()
    client = _running(plugin)
    client.on_connect(client, None, None, 0, None)
    assert _state_subscribes(client, "sensor.hallway") == 1
    client.on_connect(client, None, None, 0, None)
    assert _state_subscribes(client, "sensor.hallway") == 2
    plugin.stop()


# ── TCP_NODELAY ───────────────────────────────────────────────────────


def test_every_new_broker_socket_gets_nodelay():
    plugin = Plugin()
    client = _running(plugin)
    for _ in range(2):  # the first connect, then a reconnect
        sock = MagicMock(spec=["setsockopt"])
        client.on_socket_open(client, None, sock)
        sock.setsockopt.assert_called_once_with(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def test_nodelay_on_a_real_tcp_socket():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        _set_nodelay(sock)
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY) != 0


def test_nodelay_reaches_through_the_websocket_wrapper():
    inner = MagicMock(spec=["setsockopt"])
    wrapper = MagicMock(spec=["_socket"])
    wrapper._socket = inner
    _set_nodelay(wrapper)
    inner.setsockopt.assert_called_once_with(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def test_a_unix_socket_is_left_alone():
    a, b = socket.socketpair(socket.AF_UNIX)
    with a, b:
        _set_nodelay(a)  # no Nagle there; must not raise
