"""Device ids with an instance and their topics.

The vectors are core's (``hc-types/src/device_id.rs``); the SDK must read and
build topics exactly as core does.
"""
import json
from unittest.mock import MagicMock

import pytest

from homecore_plugin_sdk import (
    PluginBase,
    device_id_for,
    device_topic,
    local_id,
    parse_device_topic,
)
from homecore_plugin_sdk.device_id import (
    DEVICE_TOPICS,
    LOCAL_ID_MAX,
    instance_of,
    split,
    valid_local_id,
)

# ── the rules, as core has them ────────────────────────────────────────


def test_a_plugin_id_names_its_instance():
    assert instance_of("plugin.hue") == "hue"
    assert instance_of("plugin.hue-2") == "hue-2"
    assert instance_of("core.glue") == "core"
    assert instance_of("core.mode") == "core"
    assert instance_of("hue") == "hue"


def test_ids_are_safe_everywhere_as_they_are():
    assert split("hue.001788_light_a") == ("hue", "001788_light_a")
    assert split("lutron.10") == ("lutron", "10")
    assert split("hue-2.x") == ("hue-2", "x")
    for bad in [
        "hue", "hue.", ".x", "Hue.x", "hue.X", "hue.a/b", "hue.a+b", "hue.a#", "hue.a b",
        "2hue.x", "hue._x",
    ]:
        assert split(bad) is None, bad
    assert valid_local_id("a" * LOCAL_ID_MAX)
    assert not valid_local_id("a" * (LOCAL_ID_MAX + 1))
    # Unicode digits and letters are not ASCII ones.
    assert not valid_local_id("é")
    assert not valid_local_id("١")


def test_a_device_topic_reads_back_in_either_shape():
    def t(s):
        return parse_device_topic(s)

    assert t("homecore/devices/hue/x/state") == ("hue.x", "state", True)
    assert t("homecore/devices/hue/x/state/partial") == ("hue.x", "state/partial", True)
    assert t("homecore/devices/hue/x/cmd/result") == ("hue.x", "cmd/result", True)
    assert t("homecore/devices/hue_x/cmd") == ("hue_x", "cmd", False)
    assert t("homecore/devices/hue_x/state/partial") == ("hue_x", "state/partial", False)
    assert t("homecore/devices/hue_x/cmd/result") == ("hue_x", "cmd/result", False)
    # A local id that is also a kind's name.
    assert t("homecore/devices/hue/state/state") == ("hue.state", "state", True)
    assert t("homecore/devices/hue/cmd/cmd/result") == ("hue.cmd", "cmd/result", True)
    for bad in [
        "homecore/devices/state",
        "homecore/devices//state",
        "homecore/devices/+/state",
        "homecore/devices/hue/+/cmd",
        "homecore/devices/#",
        "homecore/devices/Hue/x/state",
        "homecore/devices/hue/X/state",
        "homecore/devices/a/b/c/state",
        "homecore/devices/hue_x/whatever",
        "homecore/plugins/hue/state",
    ]:
        assert t(bad) is None, bad


def test_a_parsed_topic_has_named_fields():
    dt = parse_device_topic("homecore/devices/hue/x/cmd")
    assert (dt.device_id, dt.kind, dt.branch) == ("hue.x", "cmd", True)


# TRANSITION(plugin-identity): goes with the transition-copy filter, when core
# stops doubling commands.
def test_the_flat_copy_of_a_dotted_id_is_the_transition_copy():
    assert parse_device_topic("homecore/devices/hue.x/cmd").is_transition_copy()
    assert not parse_device_topic("homecore/devices/hue/x/cmd").is_transition_copy()
    # An id without an instance is flat and is the only copy there is.
    assert not parse_device_topic("homecore/devices/hue_x/cmd").is_transition_copy()


def test_a_device_topic_is_built_in_the_shape_its_id_has():
    assert device_topic("hue.x", "cmd") == "homecore/devices/hue/x/cmd"
    assert device_topic("hue_x", "cmd") == "homecore/devices/hue_x/cmd"
    for device_id in ["hue.x", "lutron.10", "hue_x"]:
        for kind in DEVICE_TOPICS:
            back = parse_device_topic(device_topic(device_id, kind))
            assert (back.device_id, back.kind) == (device_id, kind)


def test_a_local_id_is_built_safe_from_parts():
    assert local_id("Bridge 1", "light", "00:17:88") == "bridge_1_light_00_17_88"
    assert local_id("RINCON_000E58", "") == "rincon_000e58"
    assert local_id("  --a//b--  ") == "a_b"
    assert local_id("Ünï") == "n"
    assert local_id("", "  ") is None
    assert local_id() is None
    # Never cut short: too long is no id at all.
    assert local_id("a" * (LOCAL_ID_MAX + 1)) is None
    assert local_id("a" * LOCAL_ID_MAX) == "a" * LOCAL_ID_MAX
    assert device_id_for("plugin.hue", "abc") == "hue.abc"
    assert device_id_for("plugin.hue-2", "x") == "hue-2.x"
    assert device_id_for("plugin.hue", "A b") is None
    assert device_id_for("plugin.Hue", "a") is None


# ── the plugin ─────────────────────────────────────────────────────────


class Hue(PluginBase):
    PLUGIN_ID = "plugin.hue"

    def __init__(self):
        super().__init__(broker_host="127.0.0.1", broker_port=1883)
        self.commands = []

    def on_connect(self):
        pass

    def on_command(self, device_id, payload):
        self.commands.append((device_id, payload))


def _msg(topic, payload=b'{"on": true}'):
    msg = MagicMock()
    msg.topic = topic
    msg.payload = payload
    msg.retain = False
    return msg


def _registered(plugin, client):
    return [json.loads(c[0][1]) for c in client.publish.call_args_list if c[0][0].endswith("/register")]


def test_device_id_puts_the_instance_on_a_local_id():
    plugin = Hue()
    assert plugin.device_id("abc") == "hue.abc"
    with pytest.raises(ValueError):
        plugin.device_id("A b")
    with pytest.raises(ValueError):
        plugin.device_id("a" * (LOCAL_ID_MAX + 1))


def test_a_device_with_an_instance_lives_in_its_branch():
    plugin = Hue()
    client = MagicMock()
    plugin._client = client
    plugin.register_device_typed("hue.abc", "Lamp", "light")
    client.subscribe.assert_called_once_with("homecore/devices/hue/abc/cmd", qos=1)
    plugin.publish_state("hue.abc", {"on": True})
    plugin.publish_availability("hue.abc", True)
    topics = [c[0][0] for c in client.publish.call_args_list]
    assert "homecore/devices/hue/abc/state" in topics
    assert "homecore/devices/hue/abc/availability" in topics


def test_a_branch_command_reaches_the_handler_as_instance_dot_local():
    plugin = Hue()
    plugin.subscribe_commands("hue.abc")
    plugin._on_message_handler(_msg("homecore/devices/hue/abc/cmd"))
    assert plugin.commands == [("hue.abc", {"on": True})]


# TRANSITION(plugin-identity): goes with the transition-copy filter, when core
# stops doubling commands.
def test_the_transition_copy_of_a_command_is_not_acted_on():
    plugin = Hue()
    plugin.subscribe_commands("hue.abc")
    plugin._on_message_handler(_msg("homecore/devices/hue.abc/cmd"))
    assert plugin.commands == []
    # And the branch one, which core sends alongside it, is acted on once.
    plugin._on_message_handler(_msg("homecore/devices/hue/abc/cmd"))
    assert plugin.commands == [("hue.abc", {"on": True})]


# TRANSITION(plugin-identity): goes with the flat topics.
def test_a_flat_id_still_works():
    plugin = Hue()
    client = MagicMock()
    plugin._client = client
    plugin.register_device_typed("hue_abc", "Lamp", "light")
    client.subscribe.assert_called_once_with("homecore/devices/hue_abc/cmd", qos=1)
    plugin._on_message_handler(_msg("homecore/devices/hue_abc/cmd"))
    assert plugin.commands == [("hue_abc", {"on": True})]


def test_another_devices_state_is_read_from_its_branch():
    seen = []

    class Follower(Hue):
        def on_state(self, device_id, state, retain=False):
            seen.append((device_id, state))

    plugin = Follower()
    client = MagicMock()
    plugin._client = client
    plugin.subscribe_state("lutron.10")
    client.subscribe.assert_called_once_with("homecore/devices/lutron/10/state", qos=1)
    plugin._on_message_handler(_msg("homecore/devices/lutron/10/state", b'{"on": false}'))
    assert seen == [("lutron.10", {"on": False})]


# TRANSITION(plugin-identity): this test and the next go with previous_id,
# once every plugin is on the new ids.
@pytest.mark.parametrize(
    "register",
    [
        lambda p: p.register_device("hue.abc", "Lamp", {}, previous_id="hue_abc"),
        lambda p: p.register_device_typed("hue.abc", "Lamp", "light", previous_id="hue_abc"),
        lambda p: p.register_device_full("hue.abc", "Lamp", previous_id="hue_abc"),
    ],
)
def test_previous_id_is_sent_and_is_no_longer_one_of_the_plugins_devices(register):
    plugin = Hue()
    client = MagicMock()
    plugin._client = client
    plugin.register_device_typed("hue_abc", "Lamp", "light")
    register(plugin)
    payload = _registered(plugin, client)[-1]
    assert payload["device_id"] == "hue.abc"
    assert payload["previous_id"] == "hue_abc"
    # A reconcile with only the new id live must not unregister the old one:
    # core renames it.
    report = plugin.reconcile_devices({"hue.abc"})
    assert report.stale_unregistered == []
    assert "hue_abc" not in plugin._devices
    assert "hue.abc" in plugin._devices


def test_no_previous_id_means_none_in_the_payload():
    plugin = Hue()
    client = MagicMock()
    plugin._client = client
    plugin.register_device("hue.abc", "Lamp", {})
    plugin.register_device_typed("hue.def", "Lamp", "light")
    plugin.register_device_full("hue.ghi", "Lamp")
    for payload in _registered(plugin, client):
        assert "previous_id" not in payload
