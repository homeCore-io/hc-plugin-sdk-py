"""Tests for homecore_plugin_sdk.PluginBase.

All tests use unittest.mock to avoid a real MQTT broker.
"""
import json
import logging
import os
import sys
import threading
import time
import unittest

import pytest
from unittest.mock import MagicMock, call, patch

from homecore_plugin_sdk import (
    Action,
    Capabilities,
    NoticeLevel,
    PluginBase,
    PluginNotice,
    StreamContext,
    StreamTerminated,
    device_topic,
)


class ConcretePlugin(PluginBase):
    """Minimal concrete subclass for testing."""

    PLUGIN_ID = "plugin.test"

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.commands: list = []
        self.connect_called = False

    def on_connect(self):
        self.connect_called = True

    def on_command(self, device_id: str, payload: dict) -> None:
        self.commands.append((device_id, payload))


def _make_plugin(**kwargs) -> ConcretePlugin:
    return ConcretePlugin(broker_host="127.0.0.1", broker_port=1883, **kwargs)


def _attach_mock_client(plugin: ConcretePlugin) -> MagicMock:
    mock = MagicMock()
    plugin._client = mock
    return mock


def _make_msg(topic: str, payload: bytes) -> MagicMock:
    msg = MagicMock()
    msg.topic = topic
    msg.payload = payload
    msg.retain = False
    return msg


class TestPublishMethods(unittest.TestCase):
    def test_publish_state(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.publish_state("light.01", {"on": True, "brightness_pct": 80})
        mc.publish.assert_called_once_with(
            "homecore/devices/light/01/state",
            json.dumps({"on": True, "brightness_pct": 80}),
            qos=1,
            retain=True,
        )

    def test_publish_state_attaches_change_metadata(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.publish_state(
            "light.01",
            {"on": True},
            change={"kind": "external", "source": "wall_switch"},
        )
        mc.publish.assert_called_once_with(
            "homecore/devices/light/01/state",
            json.dumps(
                {
                    "on": True,
                    "_hc": {"change": {"kind": "external", "source": "wall_switch"}},
                }
            ),
            qos=1,
            retain=True,
        )

    def test_publish_state_partial(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.publish_state_partial("light.01", {"brightness_pct": 50})
        mc.publish.assert_called_once_with(
            "homecore/devices/light/01/state/partial",
            json.dumps({"brightness_pct": 50}),
            qos=1,
            retain=False,
        )

    def test_publish_state_for_command_preserves_command_metadata(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.publish_state_for_command(
            "light.01",
            {"on": True},
            {
                "on": True,
                "_hc": {
                    "command": {
                        "changed_at": "2026-04-01T12:00:00Z",
                        "kind": "homecore",
                        "source": "api",
                        "correlation_id": "corr-1",
                    }
                },
            },
        )
        mc.publish.assert_called_once_with(
            "homecore/devices/light/01/state",
            json.dumps(
                {
                    "on": True,
                    "_hc": {
                        "change": {
                            "changed_at": "2026-04-01T12:00:00Z",
                            "kind": "homecore",
                            "source": "api",
                            "correlation_id": "corr-1",
                        }
                    },
                }
            ),
            qos=1,
            retain=True,
        )

    def test_a_state_that_does_not_show_a_command_was_done_goes_without_its_id(self):
        """A lock told to lock that jammed, or reported its battery a moment
        later, confirmed the command: its id went out with any change credited
        to it."""
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        hc = {
            "command_id": "c-1",
            "command": {"source": "rule", "actor_name": "Night", "correlation_id": "run-1"},
        }
        for command, report, done in [
            ({"locked": True}, {"locked": True, "battery_pct": 80}, True),
            ({"locked": True}, {"battery_pct": 80}, False),
            ({"locked": True}, {"locked": False, "jammed": True}, False),
            ({"brightness_pct": 50}, {"brightness_pct": 49.8}, True),
            ({"brightness_pct": 50}, {"brightness_pct": None}, False),
            ({"mode": "Heat"}, {"mode": "heat"}, True),
            ({"mode": "heat"}, {"mode": "off"}, False),
            ({"on": True, "brightness_pct": 50}, {"on": True}, True),
            ({"action": "play"}, {"playback_state": "playing"}, True),
            ({}, {"on": True}, True),
        ]:
            with self.subTest(command=command, report=report):
                mc.publish.reset_mock()
                full = {**command, "_hc": hc}
                plugin.publish_state_partial_for_command("light.01", report, full)
                plugin.publish_state_for_command("light.01", report, full)
                partial, whole = (json.loads(c.args[1]) for c in mc.publish.call_args_list)
                self.assertEqual(partial["_hc"].get("command_id") == "c-1", done)
                for message in (partial, whole):
                    change = message["_hc"]["change"]
                    self.assertEqual(change.get("correlation_id") == "run-1", done)
                    self.assertEqual(change["actor_name"], "Night")

    def test_a_state_that_makes_an_offline_device_read_online_is_said_once(self):
        """homeCore takes a state as a sign of life: one published for a device
        just called offline had it read online, with nothing to say why."""
        plugin = _make_plugin()
        _attach_mock_client(plugin)
        log = "homecore_plugin_sdk"
        plugin.publish_availability("light.01", False)
        with self.assertLogs(log, level="DEBUG") as said:
            plugin.publish_state("light.02", {"on": True})
            plugin.publish_state_partial("light.01", {"on": True})
            plugin.publish_state("light.01", {"on": True})
            plugin.publish_availability("light.01", False)
            plugin.publish_availability("light.01", True)
            plugin.publish_state("light.01", {"on": True})
        about = [line for line in said.output if "last said is offline" in line]
        self.assertEqual(len(about), 1, said.output)

    def test_register_device(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        caps = {"on": {"type": "boolean"}}
        plugin.register_device("light.01", "Test Light", caps, area="living_room")

        mc.publish.assert_called_once()
        topic, payload_str = mc.publish.call_args[0][:2]
        payload = json.loads(payload_str)

        self.assertEqual(topic, "homecore/plugins/plugin.test/register")
        self.assertEqual(payload["device_id"], "light.01")
        self.assertEqual(payload["plugin_id"], "plugin.test")
        self.assertEqual(payload["name"], "Test Light")
        self.assertEqual(payload["area"], "living_room")
        self.assertEqual(payload["capabilities"], caps)

    def test_register_device_no_area(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.register_device("light.01", "Test Light", {})
        _, payload_str = mc.publish.call_args[0][:2]
        self.assertIsNone(json.loads(payload_str)["area"])

    def test_register_device_typed(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.register_device_typed("light.01", "Test Light", "light", area="living_room")

        mc.publish.assert_called_once()
        topic, payload_str = mc.publish.call_args[0][:2]
        payload = json.loads(payload_str)

        self.assertEqual(topic, "homecore/plugins/plugin.test/register")
        self.assertEqual(payload["device_id"], "light.01")
        self.assertEqual(payload["plugin_id"], "plugin.test")
        self.assertEqual(payload["name"], "Test Light")
        self.assertEqual(payload["device_type"], "light")
        self.assertEqual(payload["area"], "living_room")
        self.assertNotIn("capabilities", payload)

    def test_register_device_typed_no_area(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.register_device_typed("sensor.01", "Temp Sensor", "temperature_sensor")
        _, payload_str = mc.publish.call_args[0][:2]
        payload = json.loads(payload_str)
        self.assertIsNone(payload["area"])
        self.assertEqual(payload["device_type"], "temperature_sensor")

    def test_unregister_device(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.unregister_device("sensor.01")

        expected = [
            call(
                "homecore/devices/sensor/01/alerts",
                "",
                qos=1,
                retain=True,
            ),
            call(
                "homecore/devices/sensor/01/state",
                "",
                qos=1,
                retain=True,
            ),
            call(
                "homecore/devices/sensor/01/availability",
                "",
                qos=1,
                retain=True,
            ),
            call(
                "homecore/devices/sensor/01/schema",
                "",
                qos=1,
                retain=True,
            ),
            call(
                "homecore/plugins/plugin.test/unregister",
                json.dumps({"device_id": "sensor.01"}),
                qos=1,
                retain=False,
            ),
        ]
        self.assertEqual(mc.publish.call_args_list, expected)

    def test_publish_availability_online(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.publish_availability("light.01", True)
        mc.publish.assert_called_once_with(
            "homecore/devices/light/01/availability",
            "online",
            qos=1,
            retain=True,
        )

    def test_publish_availability_offline(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.publish_availability("light.01", False)
        mc.publish.assert_called_once_with(
            "homecore/devices/light/01/availability",
            "offline",
            qos=1,
            retain=True,
        )

    def test_publish_plugin_status(self):
        plugin = _make_plugin()
        mc = _attach_mock_client(plugin)
        plugin.publish_plugin_status("active")
        mc.publish.assert_called_once_with(
            "homecore/plugins/plugin.test/status",
            "active",
            qos=1,
            retain=True,
        )

    def test_publish_before_connect_logs_warning(self):
        plugin = _make_plugin()
        # _client is None — should warn, not raise
        with self.assertLogs("homecore_plugin_sdk", level="WARNING") as cm:
            plugin.publish_state("light.01", {"on": True})
        self.assertTrue(any("before run()" in line for line in cm.output))


class TestCommandRouting(unittest.TestCase):
    def test_on_command_routing(self):
        plugin = _make_plugin()
        plugin.subscribe_commands("light.01")
        msg = _make_msg("homecore/devices/light/01/cmd", json.dumps({"on": True}).encode())
        plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [("light.01", {"on": True})])

    def test_a_command_that_is_not_json_is_ignored_and_said(self):
        """As in the Rust SDK; it used to be handed on as ``{"raw": …}``, which
        no plugin knows what to do with."""
        plugin = _make_plugin()
        plugin.subscribe_commands("light.01")
        msg = _make_msg("homecore/devices/light/01/cmd", b"not-json")
        with self.assertLogs("homecore_plugin_sdk", level="WARNING") as cm:
            plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [])
        self.assertIn("is not JSON", cm.output[0])

    def test_a_retained_command_is_not_run(self):
        """The broker sends a command someone published retained again at every
        reconnect, and it was run each time."""
        plugin = _make_plugin()
        plugin.subscribe_commands("light.01")
        msg = _make_msg("homecore/devices/light/01/cmd", b'{"action": "toggle"}')
        msg.retain = True
        with self.assertLogs("homecore_plugin_sdk", level="WARNING") as cm:
            plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [])
        self.assertIn("should clear the topic", cm.output[0])
        msg.retain = False
        plugin._on_message_handler(msg)
        self.assertEqual(len(plugin.commands), 1)

    def _results(self, mock):
        return [
            json.loads(c[0][1])
            for c in mock.publish.call_args_list
            if c[0][0] == "homecore/devices/light/01/cmd/result"
        ]

    def test_a_command_that_arrives_while_stopping_is_refused_and_answered(self):
        """It was handed to the plugin and could undo what on_stop had just
        left safe."""
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        plugin.register_device_typed("light.01", "One", "light")
        command = json.dumps({"on": True, "_hc": {"command_id": "c-9"}}).encode()
        msg = _make_msg("homecore/devices/light/01/cmd", command)
        # While the plugin's own hook is at work, and after it.
        plugin.on_stop = lambda: plugin._on_message_handler(msg)
        plugin.stop()
        plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [])
        refused = {
            "ok": False,
            "code": "stopping",
            "message": "The plugin is stopping and did not take this command",
            "command_id": "c-9",
        }
        self.assertEqual(self._results(mock), [refused, refused])
        self.assertEqual(plugin.dropped_commands, 0)

    def test_a_command_whose_handler_raises_is_answered_as_failed(self):
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        plugin.register_device_typed("light.01", "One", "light")

        def boom(device_id, payload):
            payload.clear()
            raise RuntimeError("boom")

        plugin.on_command = boom
        command = json.dumps({"on": True, "_hc": {"command_id": "c-3"}}).encode()
        plugin._on_message_handler(_make_msg("homecore/devices/light/01/cmd", command))
        # One from a homeCore without command ids.
        plugin._on_message_handler(_make_msg("homecore/devices/light/01/cmd", b"{}"))
        failed = {
            "ok": False,
            "code": "internal",
            "message": "The plugin failed while handling this command",
        }
        self.assertEqual(self._results(mock), [{**failed, "command_id": "c-3"}, failed])
        self.assertEqual(plugin.dropped_commands, 2)

    def test_a_management_command_that_is_not_an_object_does_not_end_the_loop(self):
        plugin = _make_plugin()
        _attach_mock_client(plugin)
        plugin._management_enabled = True
        for payload in (b"[]", b"null", b"5", b"not-json", b"\xff"):
            with self.assertLogs("homecore_plugin_sdk", level="WARNING") as cm:
                plugin._on_message_handler(
                    _make_msg("homecore/plugins/plugin.test/manage/cmd", payload)
                )
            self.assertIn("is not a JSON object", cm.output[0])

    def test_a_state_that_is_not_json_is_said_and_a_cleared_one_is_not(self):
        plugin = _make_plugin()
        seen = []
        plugin.on_state = lambda device_id, state: seen.append(state)
        with self.assertLogs("homecore_plugin_sdk", level="WARNING") as cm:
            plugin._on_message_handler(_make_msg("homecore/devices/other/1/state", b""))
            plugin._on_message_handler(_make_msg("homecore/devices/other/1/state", b"{"))
        self.assertEqual(len(cm.output), 1)
        self.assertIn("homecore/devices/other/1/state", cm.output[0])
        self.assertEqual(seen, [])

    def test_command_for_another_plugins_device_is_ignored(self):
        """The isolation property, which the SDK used to violate.

        It subscribed to `homecore/devices/+/cmd`, so every plugin in the
        system saw every other plugin's commands and could act on them.
        """
        plugin = _make_plugin()
        plugin.register_device_typed("light.mine", "Mine", "light")
        msg = _make_msg("homecore/devices/light/theirs/cmd", b'{"on": true}')
        plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [])

    def test_registering_subscribes_to_that_device_only(self):
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        plugin.register_device_typed("light.01", "One", "light")
        mock.subscribe.assert_called_once_with("homecore/devices/light/01/cmd", qos=1)

    def test_unregister_stops_delivery(self):
        plugin = _make_plugin()
        _attach_mock_client(plugin)
        plugin.register_device_typed("light.01", "One", "light")
        plugin.unregister_device("light.01")
        msg = _make_msg("homecore/devices/light/01/cmd", b'{"on": true}')
        plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [])

    def test_non_cmd_topic_ignored(self):
        plugin = _make_plugin()
        msg = _make_msg("homecore/devices/light/01/state", json.dumps({"on": True}).encode())
        plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [])

    def test_wrong_prefix_ignored(self):
        plugin = _make_plugin()
        msg = _make_msg("other/devices/light.01/cmd", b"{}")
        plugin._on_message_handler(msg)
        self.assertEqual(plugin.commands, [])


class TestConfig(unittest.TestCase):
    def test_explicit_params(self):
        plugin = _make_plugin(password="secret")
        self.assertEqual(plugin.broker_host, "127.0.0.1")
        self.assertEqual(plugin.broker_port, 1883)
        self.assertEqual(plugin.password, "secret")

    def test_env_var_config(self):
        os.environ["HC_BROKER_HOST"] = "192.168.1.5"
        os.environ["HC_BROKER_PORT"] = "1884"
        os.environ["HC_PLUGIN_PASSWORD"] = "envpass"
        try:
            plugin = ConcretePlugin()
            self.assertEqual(plugin.broker_host, "192.168.1.5")
            self.assertEqual(plugin.broker_port, 1884)
            self.assertEqual(plugin.password, "envpass")
        finally:
            del os.environ["HC_BROKER_HOST"]
            del os.environ["HC_BROKER_PORT"]
            del os.environ["HC_PLUGIN_PASSWORD"]

    def test_explicit_params_override_env(self):
        os.environ["HC_BROKER_HOST"] = "10.0.0.1"
        try:
            plugin = ConcretePlugin(broker_host="192.168.0.1", broker_port=1883)
            self.assertEqual(plugin.broker_host, "192.168.0.1")
        finally:
            del os.environ["HC_BROKER_HOST"]


class TestRunLifecycle(unittest.TestCase):
    """Tests for run()-adjacent logic that don't require paho to be installed."""

    def test_run_raises_if_paho_not_installed(self):
        """run() raises a helpful ImportError when paho-mqtt is absent."""
        plugin = _make_plugin()
        # Ensure paho.mqtt.client is absent from sys.modules so the import fails.
        with patch.dict("sys.modules", {"paho": None, "paho.mqtt": None, "paho.mqtt.client": None}):
            with self.assertRaises(ImportError) as ctx:
                plugin.run()
        self.assertIn("paho-mqtt", str(ctx.exception))

    def test_password_stored_on_instance(self):
        plugin = _make_plugin(password="mysecret")
        self.assertEqual(plugin.password, "mysecret")

    def test_no_password_stored_as_empty_string(self):
        plugin = _make_plugin(password="")
        self.assertEqual(plugin.password, "")

    def test_client_is_none_before_run(self):
        plugin = _make_plugin()
        self.assertIsNone(plugin._client)


if __name__ == "__main__":
    unittest.main()


# ──────────────────────────────────────────────────────────────────────────
# Notices
# ──────────────────────────────────────────────────────────────────────────


class TestNotices(unittest.TestCase):
    def test_raise_and_clear(self):
        plugin = _make_plugin()
        plugin.notices.raise_(
            PluginNotice.error("bridge_unreachable", "The bridge stopped answering")
        )
        self.assertIn("bridge_unreachable", plugin.notices)
        plugin.notices.clear("bridge_unreachable")
        self.assertNotIn("bridge_unreachable", plugin.notices)

    def test_clearing_something_not_raised_is_a_no_op(self):
        plugin = _make_plugin()
        plugin.notices.clear("never_raised")  # must not raise

    def test_reraising_a_code_replaces_it(self):
        """Re-deriving conditions on a poll loop is the intended usage."""
        plugin = _make_plugin()
        plugin.notices.raise_(PluginNotice.warning("c", "first"))
        plugin.notices.raise_(PluginNotice.error("c", "second"))
        self.assertEqual(len(plugin.notices), 1)
        (only,) = plugin.notices.snapshot()
        self.assertEqual(only.message, "second")
        self.assertIs(only.level, NoticeLevel.ERROR)

    def test_wire_form_omits_remedy_when_absent(self):
        plugin = _make_plugin()
        plugin.notices.raise_(PluginNotice.info("a", "no remedy"))
        plugin.notices.raise_(PluginNotice.info("b", "has one", remedy="do this"))
        wire = {n["code"]: n for n in plugin.notices.to_wire()}
        self.assertNotIn("remedy", wire["a"])
        self.assertEqual(wire["b"]["remedy"], "do this")
        self.assertEqual(wire["a"]["level"], "info")

    def test_set_replaces_the_whole_set(self):
        plugin = _make_plugin()
        plugin.notices.raise_(PluginNotice.warning("stale", "left over"))
        plugin.notices.set([PluginNotice.info("fresh", "current")])
        self.assertEqual([n.code for n in plugin.notices.snapshot()], ["fresh"])

    def test_setting_its_notices_keeps_the_sdks_own(self):
        """The SDK raises subscription_refused only when the broker answers;
        a plugin replacing its own notices must not wipe it meanwhile."""
        plugin = _make_plugin()
        plugin.notices.raise_(PluginNotice.error("subscription_refused", "refused"))
        plugin.notices.raise_(PluginNotice.warning("stale", "left over"))
        plugin.notices.set([PluginNotice.info("fresh", "current")])
        codes = sorted(n.code for n in plugin.notices.snapshot())
        self.assertEqual(codes, ["fresh", "subscription_refused"])
        plugin.notices.clear_all()
        codes = [n.code for n in plugin.notices.snapshot()]
        self.assertEqual(codes, ["subscription_refused"])

    def test_heartbeat_carries_the_current_set(self):
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        plugin.register_device_typed("light.01", "One", "light")
        plugin.notices.raise_(
            PluginNotice.warning("no_devices", "none yet", remedy="add one")
        )
        plugin._publish_heartbeat()

        topic, payload = mock.publish.call_args[0][:2]
        self.assertEqual(topic, "homecore/plugins/plugin.test/heartbeat")
        hb = json.loads(payload)
        self.assertEqual(hb["device_count"], 1)
        self.assertEqual(len(hb["notices"]), 1)
        self.assertEqual(hb["notices"][0]["code"], "no_devices")
        self.assertEqual(hb["notices"][0]["remedy"], "add one")
        self.assertIn("protocol_version", hb)
        self.assertIn("sdk_version", hb)

    def test_cleared_notice_leaves_the_next_heartbeat(self):
        """Notices are state, not an event log — a cleared one just stops
        being sent, and core replaces rather than merges."""
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        plugin.notices.raise_(PluginNotice.error("gone", "transient"))
        plugin._publish_heartbeat()
        plugin.notices.clear("gone")
        plugin._publish_heartbeat()
        hb = json.loads(mock.publish.call_args[0][1])
        self.assertEqual(hb["notices"], [])


# ──────────────────────────────────────────────────────────────────────────
# Capability actions
# ──────────────────────────────────────────────────────────────────────────


class ActionPlugin(ConcretePlugin):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.seen: list = []

    def on_action(self, action, params, ctx=None):
        self.seen.append((action, params, ctx))
        if action == "immediate":
            return {"echo": params}
        if action == "boom":
            raise RuntimeError("handler exploded")
        if action == "sweep":
            ctx.progress(percent=50, message="halfway")
            ctx.item_add({"serial": "abc"})
            ctx.complete({"found": 1})
            return None
        if action == "silent":
            return None  # a streaming handler that forgets to terminate
        return None


def _manage_msg(action: str, request_id: str = "r1", **extra) -> MagicMock:
    body = {"action": action, "request_id": request_id, **extra}
    return _make_msg(
        "homecore/plugins/plugin.test/manage/cmd", json.dumps(body).encode()
    )


def _responses(mock) -> list:
    out = []
    for c in mock.publish.call_args_list:
        topic, payload = c[0][:2]
        if topic.endswith("/manage/response"):
            out.append(json.loads(payload))
    return out


def _stream_events(mock) -> list:
    out = []
    for c in mock.publish.call_args_list:
        topic, payload = c[0][:2]
        if "/commands/" in topic and payload:
            out.append(json.loads(payload))
    return out


class TestCapabilityActions(unittest.TestCase):
    def _plugin(self, actions):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(
            interval_secs=3600, capabilities=Capabilities(actions=actions)
        )
        return plugin, mock

    def test_manifest_is_published_retained(self):
        plugin, mock = self._plugin(
            [Action(id="immediate", label="Do it", description="desc")]
        )
        published = {
            c[0][0]: c for c in mock.publish.call_args_list
        }
        topic = "homecore/plugins/plugin.test/capabilities"
        self.assertIn(topic, published)
        kwargs = published[topic][1]
        self.assertTrue(kwargs["retain"])
        manifest = json.loads(published[topic][0][1])
        self.assertEqual(manifest["spec"], "1")
        self.assertEqual(manifest["plugin_id"], "plugin.test")
        self.assertEqual(manifest["actions"][0]["id"], "immediate")
        self.assertEqual(manifest["actions"][0]["requires_role"], "user")
        # Absent optionals are omitted, not sent as null — matching Rust.
        self.assertNotIn("params", manifest["actions"][0])

    def test_immediate_action_result_is_returned(self):
        plugin, mock = self._plugin([Action(id="immediate", label="Do it")])
        plugin._on_message_handler(_manage_msg("immediate", value=7))
        resp = _responses(mock)[-1]
        self.assertEqual(resp["status"], "ok")
        self.assertEqual(resp["echo"], {"value": 7})
        # Envelope keys are stripped from params.
        self.assertNotIn("action", resp["echo"])

    def test_unknown_action_is_an_error(self):
        plugin, mock = self._plugin([Action(id="immediate", label="Do it")])
        plugin._on_message_handler(_manage_msg("nope"))
        resp = _responses(mock)[-1]
        self.assertEqual(resp["status"], "error")
        self.assertIn("unknown action", resp["error"])

    def test_handler_exception_becomes_an_error_response(self):
        """A plugin bug must not take down the MQTT loop."""
        plugin, mock = self._plugin([Action(id="boom", label="Boom")])
        with self.assertLogs("homecore_plugin_sdk", level="ERROR"):
            plugin._on_message_handler(_manage_msg("boom"))
        resp = _responses(mock)[-1]
        self.assertEqual(resp["status"], "error")
        self.assertEqual(resp["request_id"], "r1")
        self.assertEqual(resp["error"], "action failed: handler exploded")

    def test_builtin_ping_still_works(self):
        plugin, mock = self._plugin([Action(id="immediate", label="Do it")])
        plugin._on_message_handler(_manage_msg("ping"))
        self.assertEqual(_responses(mock)[-1]["status"], "ok")


class TestStreamingActions(unittest.TestCase):
    def _run(self, action_id, **extra):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(
            interval_secs=3600,
            capabilities=Capabilities(
                actions=[
                    Action(id="sweep", label="Sweep", stream=True, item_key="serial"),
                    Action(id="silent", label="Silent", stream=True),
                ]
            ),
        )
        plugin._on_message_handler(_manage_msg(action_id, **extra))
        # The handler runs on its own thread; wait for that one only. The
        # heartbeat thread also belongs to this plugin and never exits.
        for t in threading.enumerate():
            if t.name.startswith("hc-action-"):
                t.join(timeout=5)
        return plugin, mock

    def test_accepted_response_carries_the_stream_topic(self):
        plugin, mock = self._run("sweep")
        resp = _responses(mock)[0]
        self.assertEqual(resp["status"], "accepted")
        self.assertEqual(
            resp["stream_topic"],
            "homecore/plugins/plugin.test/commands/r1/events",
        )

    def test_stages_are_emitted_in_order(self):
        plugin, mock = self._run("sweep")
        stages = [e["stage"] for e in _stream_events(mock)]
        self.assertEqual(stages, ["progress", "item", "complete"])

    def test_every_event_carries_request_id_and_timestamp(self):
        plugin, mock = self._run("sweep")
        for ev in _stream_events(mock):
            self.assertEqual(ev["request_id"], "r1")
            self.assertIn("ts", ev)

    def test_stream_topic_is_retained_cleared_at_the_end(self):
        """Otherwise a UI subscribing later replays a stale terminal as live."""
        plugin, mock = self._run("sweep")
        last = [
            c for c in mock.publish.call_args_list if "/commands/" in c[0][0]
        ][-1]
        self.assertEqual(last[0][1], "")
        self.assertTrue(last[1]["retain"])

    def test_handler_that_never_terminates_gets_a_synthetic_error(self):
        plugin, mock = self._run("silent")
        events = _stream_events(mock)
        self.assertEqual(events[-1]["stage"], "error")
        self.assertEqual(events[-1]["data"]["reason"], "plugin_dropped_stream")

    def test_emitting_after_terminal_raises(self):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        _attach_mock_client(plugin)
        ctx = StreamContext(plugin, "r9", "sweep")
        ctx.complete({})
        with self.assertRaises(StreamTerminated):
            ctx.progress(message="too late")

    def test_cancel_routes_to_the_live_stream(self):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(interval_secs=3600)
        ctx = StreamContext(plugin, "r5", "sweep")
        plugin._active_streams["r5"] = ctx
        plugin._on_message_handler(
            _manage_msg("cancel", request_id="r6", target_request_id="r5")
        )
        self.assertTrue(ctx.is_canceled())
        self.assertEqual(_responses(mock)[-1]["status"], "ok")

    def test_cancel_for_an_unknown_stream_is_an_error(self):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(interval_secs=3600)
        plugin._on_message_handler(
            _manage_msg("cancel", request_id="r6", target_request_id="nope")
        )
        self.assertEqual(_responses(mock)[-1]["status"], "error")

    def test_respond_delivers_to_await_respond(self):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        _attach_mock_client(plugin)
        plugin.enable_management(interval_secs=3600)
        ctx = StreamContext(plugin, "r7", "pair")
        plugin._active_streams["r7"] = ctx
        plugin._on_message_handler(
            _manage_msg(
                "respond", request_id="r8", target_request_id="r7", response={"pin": "1234"}
            )
        )
        self.assertEqual(ctx.await_respond(timeout=2), {"pin": "1234"})


class TestNoticePublishing(unittest.TestCase):
    """The change callback publishes a heartbeat, which reads the notice set
    back — so it must not hold the lock while calling out."""

    def _plugin(self):
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        plugin._management_enabled = True
        return plugin, mock

    def test_raising_a_notice_does_not_deadlock(self):
        plugin, _ = self._plugin()
        done = threading.Event()

        def go():
            plugin.notices.raise_(PluginNotice.error("x", "y"))
            done.set()

        threading.Thread(target=go, daemon=True).start()
        self.assertTrue(done.wait(5), "raise_ deadlocked against its own callback")

    def test_a_change_publishes_a_heartbeat_immediately(self):
        plugin, mock = self._plugin()
        plugin.notices.raise_(PluginNotice.warning("c", "m"))
        beats = [
            json.loads(c[0][1])
            for c in mock.publish.call_args_list
            if c[0][0].endswith("/heartbeat")
        ]
        self.assertEqual(len(beats), 1)
        self.assertEqual(beats[0]["notices"][0]["code"], "c")

    def test_re_deriving_the_same_set_does_not_republish(self):
        plugin, mock = self._plugin()
        notices = [PluginNotice.warning("c", "m")]
        plugin.notices.set(notices)
        before = mock.publish.call_count
        plugin.notices.set(list(notices))  # same content, new list
        self.assertEqual(mock.publish.call_count, before)

    def test_clearing_something_absent_does_not_republish(self):
        plugin, mock = self._plugin()
        before = mock.publish.call_count
        plugin.notices.clear("never_raised")
        self.assertEqual(mock.publish.call_count, before)


class TestRemoteConfig(unittest.TestCase):
    """The keys core actually uses. Getting these wrong meant the config editor
    showed the response envelope, and saving truncated the file."""

    def _plugin(self, tmp_path):
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        plugin._management_enabled = True
        plugin._config_path = tmp_path
        return plugin, mock

    def _responses(self, mock):
        return [
            json.loads(c[0][1])
            for c in mock.publish.call_args_list
            if c[0][0].endswith("/manage/response")
        ]

    def setUp(self):
        import tempfile
        self.tmp = tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False)
        self.tmp.write("[demo]\nvalue = 42\n")
        self.tmp.close()

    def tearDown(self):
        os.unlink(self.tmp.name)

    def test_get_config_answers_with_the_data_key(self):
        plugin, mock = self._plugin(self.tmp.name)
        plugin._on_message_handler(_manage_msg("get_config"))
        resp = self._responses(mock)[-1]
        self.assertEqual(resp["status"], "ok")
        self.assertEqual(resp["data"], "[demo]\nvalue = 42\n")

    def test_set_config_writes_the_string_form(self):
        plugin, mock = self._plugin(self.tmp.name)
        plugin._on_message_handler(_manage_msg("set_config", config="[demo]\nvalue = 99\n"))
        self.assertEqual(self._responses(mock)[-1]["status"], "ok")
        with open(self.tmp.name) as f:
            self.assertEqual(f.read(), "[demo]\nvalue = 99\n")

    def test_set_config_moves_the_file_into_place_under_the_lock(self):
        """The text was written straight over the file, with nothing to keep
        it apart from homeCore's own edit of the same file: a reader could
        see half of it, and one of two changes could be lost. It takes the
        lock both sides use (and lets it go), and the file is a new one moved
        into place."""
        from homecore_plugin_sdk import config_file
        before = os.stat(self.tmp.name).st_ino
        taken = []
        real = config_file.lock
        with patch.object(config_file, "lock", lambda p: taken.append(p) or real(p)):
            plugin, mock = self._plugin(self.tmp.name)
            plugin._on_message_handler(_manage_msg("set_config", config="[demo]\nvalue = 99\n"))
        self.assertEqual(self._responses(mock)[-1]["status"], "ok")
        self.assertEqual(taken, [self.tmp.name])
        self.assertNotEqual(os.stat(self.tmp.name).st_ino, before)
        self.assertFalse(os.path.exists(config_file.lock_path(self.tmp.name)))

    def test_set_config_unwraps_the_raw_form_core_sends(self):
        """Core forwards the request body when it has no top-level `config`
        key, so the raw editor arrives as {"raw": "<text>"}."""
        plugin, mock = self._plugin(self.tmp.name)
        plugin._on_message_handler(
            _manage_msg("set_config", config={"raw": "[demo]\nvalue = 7\n"})
        )
        self.assertEqual(self._responses(mock)[-1]["status"], "ok")
        with open(self.tmp.name) as f:
            self.assertEqual(f.read(), "[demo]\nvalue = 7\n")

    def test_structured_config_is_refused_without_truncating(self):
        """It used to read the wrong key, default to "", and wipe the file."""
        plugin, mock = self._plugin(self.tmp.name)
        plugin._on_message_handler(
            _manage_msg("set_config", config={"demo": {"value": 7}})
        )
        self.assertEqual(self._responses(mock)[-1]["status"], "error")
        with open(self.tmp.name) as f:
            self.assertEqual(f.read(), "[demo]\nvalue = 42\n")

    def test_on_set_config_override_takes_over(self):
        plugin, mock = self._plugin(self.tmp.name)
        seen = []
        plugin.on_set_config = lambda cfg: (seen.append(cfg), True)[1]
        plugin._on_message_handler(
            _manage_msg("set_config", config={"demo": {"value": 7}})
        )
        self.assertEqual(self._responses(mock)[-1]["status"], "ok")
        self.assertEqual(seen, [{"demo": {"value": 7}}])


class TestDevicePersistence(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, ".published-device-ids.json")

    def tearDown(self):
        import shutil
        shutil.rmtree(self.dir, ignore_errors=True)

    def _plugin(self):
        p = _make_plugin()
        _attach_mock_client(p)
        return p

    def test_snapshot_path_is_scoped_to_the_plugin(self):
        """Real deployments keep every plugin's config in one directory, and
        every plugin derives this path the same way — unscoped they share one
        file and retire each other's devices."""
        from homecore_plugin_sdk.persistence import scoped_snapshot_path
        hue = scoped_snapshot_path("/cfg/.published-device-ids.json", "plugin.hue")
        sonos = scoped_snapshot_path("/cfg/.published-device-ids.json", "plugin.sonos")
        self.assertNotEqual(hue, sonos)
        self.assertTrue(hue.endswith(".published-device-ids.plugin.hue.json"))

    def test_scoping_is_idempotent(self):
        from homecore_plugin_sdk.persistence import scoped_snapshot_path
        once = scoped_snapshot_path("/cfg/.published-device-ids.json", "plugin.hue")
        twice = scoped_snapshot_path(once, "plugin.hue")
        self.assertEqual(once, twice)

    def test_registered_devices_are_written_to_disk(self):
        p = self._plugin()
        p.enable_device_persistence(self.path)
        p.register_device_typed("light.01", "One", "light")
        p.register_device_typed("light.02", "Two", "light")

        scoped = self.path.replace(".json", ".plugin.test.json")
        with open(scoped) as f:
            self.assertEqual(json.load(f), ["light.01", "light.02"])

    def test_a_new_process_remembers_the_previous_run(self):
        first = self._plugin()
        first.enable_device_persistence(self.path)
        first.register_device_typed("light.01", "One", "light")

        second = self._plugin()
        second.enable_device_persistence(self.path)
        self.assertIn("light.01", second._devices)

    def test_reconcile_unregisters_what_vanished(self):
        p = self._plugin()
        p.enable_device_persistence(self.path)
        p.register_device_typed("light.01", "One", "light")
        p.register_device_typed("light.02", "Two", "light")

        report = p.reconcile_devices({"light.01"})
        self.assertEqual(report.stale_unregistered, ["light.02"])
        self.assertEqual(report.unknown_in_live, [])
        self.assertNotIn("light.02", p._devices)
        self.assertIn("light.01", p._devices)

    def test_reconcile_retires_a_device_from_an_earlier_run(self):
        """The whole point of persisting: a device dropped while the plugin was
        down is invisible to a fresh process without the snapshot."""
        first = self._plugin()
        first.enable_device_persistence(self.path)
        first.register_device_typed("light.gone", "Gone", "light")

        second = self._plugin()
        second.enable_device_persistence(self.path)
        report = second.reconcile_devices(set())
        self.assertEqual(report.stale_unregistered, ["light.gone"])

    def test_reconcile_says_which_devices_it_could_not_remove_and_keeps_them(self):
        """Before run() nothing can be sent. The devices were reported as
        removed and left the list, so nothing tried again."""
        p = _make_plugin()
        p._devices.add("light.gone")
        report = p.reconcile_devices(set())
        self.assertEqual((report.stale_unregistered, report.failed), ([], ["light.gone"]))
        _attach_mock_client(p)
        report = p.reconcile_devices(set())
        self.assertEqual((report.stale_unregistered, report.failed), (["light.gone"], []))

    def test_reconcile_reports_ids_it_never_registered(self):
        p = self._plugin()
        p.enable_device_persistence(self.path)
        report = p.reconcile_devices({"light.surprise"})
        self.assertEqual(report.unknown_in_live, ["light.surprise"])
        self.assertEqual(report.stale_unregistered, [])

    def test_a_corrupt_snapshot_is_survivable(self):
        # Losing the snapshot costs reconcile, not the plugin.
        scoped = self.path.replace(".json", ".plugin.test.json")
        with open(scoped, "w") as f:
            f.write("{not json")
        p = self._plugin()
        with self.assertLogs("homecore_plugin_sdk", level="WARNING"):
            p.enable_device_persistence(self.path)
        p.register_device_typed("light.01", "One", "light")
        self.assertIn("light.01", p._devices)

    def test_persistence_is_optional(self):
        p = self._plugin()
        p.register_device_typed("light.01", "One", "light")
        self.assertIn("light.01", p._devices)
        self.assertFalse(os.path.exists(self.path))


# ── from_config: how a plugin actually starts ───────────────────────────────
# Every homeCore plugin receives its config path as argv[1]. These pin that
# contract, because getting it wrong surfaces as a broker auth failure a long
# way from the cause.


class _Configured(PluginBase):
    PLUGIN_ID = "plugin.unset"

    def on_command(self, device_id, payload):
        pass


def _write_config(tmp_path, body):
    p = tmp_path / "config.toml"
    p.write_text(body)
    return str(p)


def test_from_config_reads_the_homecore_table(tmp_path):
    path = _write_config(
        tmp_path,
        """
[homecore]
broker_host = "10.0.0.5"
broker_port = 18883
plugin_id   = "plugin.configured"
password    = "secret"
""",
    )
    p = _Configured.from_config(path)
    assert p.broker_host == "10.0.0.5"
    assert p.broker_port == 18883
    assert p.password == "secret"
    assert p.PLUGIN_ID == "plugin.configured"


def test_the_id_is_set_on_the_instance_not_the_class(tmp_path):
    """One process must not rename the class for everything importing it."""
    path = _write_config(tmp_path, '[homecore]\nplugin_id = "plugin.renamed"\n')
    _Configured.from_config(path)
    assert _Configured.PLUGIN_ID == "plugin.unset"


def test_explicit_arguments_beat_the_file(tmp_path):
    path = _write_config(tmp_path, '[homecore]\nbroker_host = "from.file"\n')
    p = _Configured.from_config(path, broker_host="from.caller")
    assert p.broker_host == "from.caller"


def test_management_defaults_to_the_config_it_was_built_from(tmp_path):
    """Otherwise get_config/set_config silently serve nothing."""
    path = _write_config(tmp_path, '[homecore]\nplugin_id = "plugin.x"\n')
    p = _Configured.from_config(path)
    p.enable_management()
    assert p._config_path == path


def test_plugin_settings_beside_the_homecore_table_are_readable(tmp_path):
    path = _write_config(
        tmp_path,
        '[homecore]\nplugin_id = "plugin.x"\n\n[mine]\napi_key = "k"\npoll = 30\n',
    )
    p = _Configured.from_config(path)
    assert p.read_own_config()["mine"] == {"api_key": "k", "poll": 30}


def test_a_missing_file_says_what_was_expected(tmp_path):
    with pytest.raises(SystemExit) as exc:
        _Configured.from_config(str(tmp_path / "nope.toml"))
    assert "not found" in str(exc.value)


def test_no_argument_and_no_argv_names_the_contract(monkeypatch):
    """The message has to say argv[1], because that is the thing to fix."""
    monkeypatch.setattr(sys, "argv", ["plugin"])
    with pytest.raises(SystemExit) as exc:
        _Configured.from_config()
    assert "argv[1]" in str(exc.value)


def test_a_config_with_no_homecore_table_still_builds(tmp_path):
    """Defaults and env vars remain the fallback; this must not explode."""
    path = _write_config(tmp_path, "[mine]\nx = 1\n")
    p = _Configured.from_config(path)
    assert p.broker_host  # whatever the default is, it is set


# ── device hardware identity ────────────────────────────────────────────────
# The same facts an HA integration puts in DeviceInfo, so a port carries them
# across rather than dropping them.


class _Hardware(PluginBase):
    PLUGIN_ID = "plugin.hw"

    def on_command(self, device_id, payload):
        pass


def _registration(plugin):
    """The payload published to the register topic."""
    plugin._client = MagicMock()
    return plugin


def test_hardware_fields_ride_along_with_registration():
    p = _registration(_Hardware())
    p.register_device(
        "hw.dev1",
        "Lamp",
        {"on": {"type": "boolean"}},
        manufacturer="Acme",
        model="A1",
        sw_version="1.4.2",
    )
    sent = json.loads(p._client.publish.call_args[0][1])
    assert sent["manufacturer"] == "Acme"
    assert sent["model"] == "A1"
    assert sent["sw_version"] == "1.4.2"


def test_omitted_hardware_is_absent_not_null():
    """Absent leaves what core already knows alone; null would blank it."""
    p = _registration(_Hardware())
    p.register_device("hw.dev1", "Lamp", {"on": {"type": "boolean"}})
    sent = json.loads(p._client.publish.call_args[0][1])
    assert "manufacturer" not in sent
    assert "model" not in sent
    assert "sw_version" not in sent


# ── alerts ──────────────────────────────────────────────────────────────────
#
# What a plugin says needs attention about its devices. The wire shape is
# core's `hc_types::alert::PluginAlert` / `PluginAlertKind`; these pin it.

from datetime import datetime, timezone  # noqa: E402
import types  # noqa: E402

from homecore_plugin_sdk import (  # noqa: E402
    AlertAction,
    AlertActionTarget,
    AlertSeverity,
    PluginAlert,
    PluginAlertKind,
)


def _published(mock: MagicMock) -> list[tuple[str, str, bool]]:
    return [(c[0][0], c[0][1], c[1]["retain"]) for c in mock.publish.call_args_list]


def test_a_bare_alert_carries_only_topic_and_reason():
    assert PluginAlert("firmware_update", "Firmware 17.0.0 is out").to_dict() == {
        "topic": "firmware_update",
        "reason": "Firmware 17.0.0 is out",
    }


def test_a_full_alert_matches_the_rust_wire_form():
    alert = PluginAlert(
        "firmware_update",
        "Firmware 17.0.0 is out",
        key="17.0.0",
        message="Kitchen strip: firmware 17.0.0 is out",
        severity=AlertSeverity.INFO,
        action=AlertAction(
            "Update…",
            "install_firmware",
            params={"version": "17.0.0"},
            confirm=True,
        ),
        since=datetime(2026, 10, 19, 12, 0, 0, tzinfo=timezone.utc),
    )
    assert alert.to_dict() == {
        "topic": "firmware_update",
        "key": "17.0.0",
        "reason": "Firmware 17.0.0 is out",
        "message": "Kitchen strip: firmware 17.0.0 is out",
        "severity": "info",
        # target is omitted when it is the default, `device`.
        "action": {
            "label": "Update…",
            "id": "install_firmware",
            "params": {"version": "17.0.0"},
            "confirm": True,
        },
        "since": "2026-10-19T12:00:00Z",
    }


def test_an_action_omits_target_params_and_confirm_by_default():
    assert AlertAction("Re-pair", "pair").to_dict() == {"label": "Re-pair", "id": "pair"}


def test_a_plugin_target_is_spelled_out():
    action = AlertAction("Sign in", "login", target=AlertActionTarget.PLUGIN)
    assert action.to_dict() == {"label": "Sign in", "id": "login", "target": "plugin"}


def test_a_naive_since_is_taken_as_utc():
    alert = PluginAlert("t", "r", since=datetime(2026, 1, 2, 3, 4, 5))
    assert alert.to_dict()["since"] == "2026-01-02T03:04:05Z"


def test_an_alert_kind_always_carries_severity_and_default_on():
    assert PluginAlertKind("bridge_button", "Bridge needs its button pressed").to_dict() == {
        "topic": "bridge_button",
        "label": "Bridge needs its button pressed",
        "severity": "warning",
        "default_on": True,
    }
    news = PluginAlertKind(
        "firmware_update",
        "Firmware update available",
        description="A newer firmware is published.",
        severity=AlertSeverity.INFO,
        default_on=False,
    )
    assert news.to_dict() == {
        "topic": "firmware_update",
        "label": "Firmware update available",
        "description": "A newer firmware is published.",
        "severity": "info",
        "default_on": False,
    }


def test_alert_kinds_ride_on_the_manifest():
    plugin = _make_plugin()
    mock = _attach_mock_client(plugin)
    plugin.enable_management(
        interval_secs=3600,
        capabilities=Capabilities(
            alert_kinds=[PluginAlertKind("firmware_update", "Firmware update available")]
        ),
    )
    (manifest,) = [
        json.loads(p)
        for t, p, retain in _published(mock)
        if t == "homecore/plugins/plugin.test/capabilities" and retain
    ]
    assert manifest["actions"] == []
    assert manifest["alert_kinds"] == [
        {
            "topic": "firmware_update",
            "label": "Firmware update available",
            "severity": "warning",
            "default_on": True,
        }
    ]


def test_a_manifest_without_alert_kinds_does_not_mention_them():
    assert "alert_kinds" not in Capabilities().to_dict()


def test_set_alerts_publishes_the_whole_list_retained():
    plugin = _make_plugin()
    mock = _attach_mock_client(plugin)
    plugin.set_alerts("wled.1", [PluginAlert("firmware_update", "out", key="17.0.0")])
    mock.publish.assert_called_once_with(
        "homecore/devices/wled/1/alerts",
        json.dumps([{"topic": "firmware_update", "key": "17.0.0", "reason": "out"}]),
        qos=1,
        retain=True,
    )


def test_set_plugin_alerts_publishes_to_the_plugin_topic():
    plugin = _make_plugin()
    mock = _attach_mock_client(plugin)
    plugin.set_plugin_alerts([PluginAlert("login_expired", "The login expired")])
    topic, payload, retain = _published(mock)[0]
    assert topic == "homecore/plugins/plugin.test/alerts"
    assert json.loads(payload) == [{"topic": "login_expired", "reason": "The login expired"}]
    assert retain


def test_an_empty_list_clears_and_is_published_and_forgotten():
    plugin = _make_plugin()
    mock = _attach_mock_client(plugin)
    plugin.set_alerts("wled.1", [PluginAlert("firmware_update", "out")])
    plugin.set_alerts("wled.1", [])
    # The empty list goes out — it is what clears the retained message.
    assert _published(mock)[-1] == ("homecore/devices/wled/1/alerts", "[]", True)
    assert plugin._alerts == {}


def test_the_last_list_per_topic_is_held():
    plugin = _make_plugin()
    _attach_mock_client(plugin)
    plugin.set_alerts("x.a", [PluginAlert("k", "first")])
    plugin.set_alerts("x.a", [PluginAlert("k", "second")])
    plugin.set_alerts("x.b", [PluginAlert("k", "other")])
    plugin.set_plugin_alerts([PluginAlert("p", "mine")])
    assert {t: json.loads(p)[0]["reason"] for t, p in plugin._alerts.items()} == {
        "homecore/devices/x/a/alerts": "second",
        "homecore/devices/x/b/alerts": "other",
        "homecore/plugins/plugin.test/alerts": "mine",
    }


def _fake_paho(client: MagicMock) -> dict:
    """Just enough of paho for run() to build its client and return."""
    mod = types.ModuleType("paho.mqtt.client")
    mod.CallbackAPIVersion = types.SimpleNamespace(VERSION2=2)
    mod.MQTTv311 = 4
    mod.Client = lambda *a, **k: client
    mqtt_pkg = types.ModuleType("paho.mqtt")
    mqtt_pkg.client = mod
    paho_pkg = types.ModuleType("paho")
    paho_pkg.mqtt = mqtt_pkg
    return {"paho": paho_pkg, "paho.mqtt": mqtt_pkg, "paho.mqtt.client": mod}


def test_held_alerts_are_said_again_on_every_reconnect():
    """A restarted core's broker has forgotten its retained messages; an alert
    set an hour ago must not vanish because core did."""
    plugin = _make_plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()  # loop_forever is a mock, so this returns at once

    # Set before the connect callback has fired: whatever became of that
    # publish, the list is held, so the connect says it again.
    plugin.set_alerts("wled.1", [PluginAlert("firmware_update", "out")])
    plugin.set_alerts("x.gone", [PluginAlert("x", "y")])
    plugin.set_alerts("x.gone", [])
    client.publish.reset_mock()

    for _ in range(2):  # first connect, then a reconnect
        client.on_connect(client, None, None, 0, None)
    alert_publishes = [p for p in _published(client) if p[0].endswith("/alerts")]
    assert alert_publishes == [
        ("homecore/devices/wled/1/alerts", json.dumps([{"topic": "firmware_update", "reason": "out"}]), True)
    ] * 2


# ----------------------------------------------------------------------
# The plugin's own screens
# ----------------------------------------------------------------------

from homecore_plugin_sdk import ui as hc_ui  # noqa: E402

#: The build of the shared fixture below. Every homeCore SDK pins this same
#: value — it is what plugin_sdk_rs::ui::load gives for these two files — so
#: one UI folder has one address whichever SDK serves it.
FIXTURE_BUILD = "6695a38681c3d6e7"
FIXTURE_MANIFEST = '{"host_api":1,"slots":[{"slot":"plugin.page","element":"hc-x-page"}]}'


def _ui_folder(tmp_path) -> str:
    (tmp_path / "manifest.json").write_bytes(FIXTURE_MANIFEST.encode())
    (tmp_path / "index.js").write_bytes(b"export {}")
    return str(tmp_path)


def test_the_build_is_the_one_every_sdk_computes(tmp_path):
    assert hc_ui.load(_ui_folder(tmp_path), "1.2.3").build == FIXTURE_BUILD


def test_a_ui_folder_is_declared_with_a_build_that_changes_with_its_files(tmp_path):
    d = _ui_folder(tmp_path)
    a = hc_ui.load(d, "1.2.3")
    assert (a.version, a.entry, a.host_api) == ("1.2.3", "index.js", 1)
    assert len(a.build) == 16
    (tmp_path / "index.js").write_bytes(b"export const x = 1")
    assert hc_ui.load(d, "1.2.3").build != a.build
    # A file in a subfolder counts too.
    (tmp_path / "assets").mkdir()
    (tmp_path / "assets" / "a.css").write_bytes(b"")
    assert hc_ui.load(d, "1.2.3").build != hc_ui.build_of(str(tmp_path / "assets"))


def test_a_folder_without_its_entry_or_a_manifest_offers_nothing(tmp_path):
    with pytest.raises(hc_ui.UiError):
        hc_ui.load(str(tmp_path), "1")
    (tmp_path / "manifest.json").write_text('{"host_api":1,"slots":[]}')
    with pytest.raises(hc_ui.UiError):
        hc_ui.load(str(tmp_path), "1")
    (tmp_path / "index.js").write_text("export {}")
    with pytest.raises(hc_ui.UiError, match="nowhere"):
        hc_ui.load(str(tmp_path), "1")


def test_every_slot_is_passed_on_as_declared_unknown_ones_and_fields_included(tmp_path):
    """Which slots exist is homeCore's to say: an SDK that dropped the ones it
    doesn't know would keep a plugin from ever offering a newer one."""
    later = {"slot": "future.slot", "element": "hc-x-later"}
    card = {
        "slot": "dashboard.card",
        "element": "hc-x-card",
        "label": "Quick presets",
        "description": "One tap to a preset",
        "forms": ["compact", "large"],
        "settings": "hc-x-card-settings",
        "someday": {"nested": True},
    }
    panel = {"slot": "device.panel", "element": "hc-x-panel", "device_types": ["light"]}
    odd = {"slot": "plugin.page", "element": "NoHyphen"}
    (tmp_path / "manifest.json").write_text(
        json.dumps({"host_api": 1, "slots": [later, card, panel, odd]})
    )
    (tmp_path / "index.js").write_text("export {}")
    got = hc_ui.load(str(tmp_path), "1.0.0").to_dict()["slots"]
    assert got == [later, card, panel, odd]


def test_an_unusable_version_or_entry_offers_nothing(tmp_path):
    d = _ui_folder(tmp_path)
    with pytest.raises(hc_ui.UiError, match="version or entry"):
        hc_ui.load(d, " ")
    (tmp_path / "manifest.json").write_text(
        '{"host_api":1,"entry":"./index.js","slots":[{"slot":"plugin.page","element":"hc-x-page"}]}'
    )
    assert hc_ui.load(d, "1").entry == "./index.js"
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "manifest.json").write_text(
        '{"host_api":1,"entry":"../index.js","slots":[{"slot":"plugin.page","element":"hc-x-page"}]}'
    )
    with pytest.raises(hc_ui.UiError, match="version or entry"):
        hc_ui.load(str(tmp_path / "sub"), "1")


def test_the_manifest_ui_is_the_rust_wire_form():
    ui = hc_ui.PluginUi(
        1, "1.0.0", "abc", "index.js",
        [hc_ui.UiSlot("plugin.page", "hc-x-page"), hc_ui.UiSlot("device.panel", "hc-x-p", ["light"])],
    )
    assert ui.to_dict() == {
        "host_api": 1,
        "version": "1.0.0",
        "build": "abc",
        "entry": "index.js",
        "slots": [
            {"slot": "plugin.page", "element": "hc-x-page"},
            {"slot": "device.panel", "element": "hc-x-p", "device_types": ["light"]},
        ],
    }


def test_relative_paths_stay_inside_the_folder():
    for ok in ("index.js", "a/b.js", "./x.js"):
        assert hc_ui.relative_path(ok), ok
    for bad in ("", "/etc/passwd", "../x", "a/../../x", "a//b", "a\\b", "a/"):
        assert not hc_ui.relative_path(bad), bad


def test_files_go_in_pieces_and_never_from_outside_the_folder(tmp_path):
    (tmp_path / "index.js").write_bytes(b"abcdefghij")
    d = str(tmp_path)
    assert hc_ui.piece(d, "index.js", 0, 4) == (b"abcd", False)
    assert hc_ui.piece(d, "index.js", 8, 4) == (b"ij", True)
    assert hc_ui.piece(d, "index.js", 6, 4) == (b"ghij", True)
    assert hc_ui.piece(d, "index.js", 50, 4) == (b"", True)
    for bad in ("../etc/passwd", "missing.js", "/etc/passwd"):
        with pytest.raises(hc_ui.UiError, match="^no such file$"):
            hc_ui.piece(d, bad, 0, 4)


def test_find_dir_prefers_the_env_then_the_package_then_the_source_tree(tmp_path, monkeypatch):
    monkeypatch.delenv("HC_PLUGIN_UI_DIR", raising=False)
    monkeypatch.setattr(sys, "argv", [str(tmp_path / "elsewhere" / "run.py")])
    project = tmp_path / "proj"
    pkg = project / "my_plugin"
    pkg.mkdir(parents=True)
    (project / "pyproject.toml").write_text("")
    module = str(pkg / "__init__.py")
    assert hc_ui.find_dir(module) is None
    # A folder without a manifest doesn't count.
    (project / "ui" / "dist").mkdir(parents=True)
    assert hc_ui.find_dir(module) is None
    (project / "ui" / "dist" / "manifest.json").write_text("{}")
    assert hc_ui.find_dir(module) == str(project / "ui" / "dist")
    (pkg / "ui").mkdir()
    (pkg / "ui" / "manifest.json").write_text("{}")
    assert hc_ui.find_dir(module) == str(pkg / "ui")
    assert hc_ui.find_dir(str(pkg)) == str(pkg / "ui")
    monkeypatch.setenv("HC_PLUGIN_UI_DIR", "/somewhere")
    assert hc_ui.find_dir(module) == "/somewhere"


def test_with_ui_dir_puts_ui_on_the_manifest_even_with_no_actions(tmp_path):
    plugin = _make_plugin()
    mock = _attach_mock_client(plugin)
    assert plugin.with_ui_dir(_ui_folder(tmp_path), "2.0.0") is plugin
    plugin._publish_capabilities()
    caps = [p for p in _published(mock) if p[0].endswith("/capabilities")]
    assert len(caps) == 1 and caps[0][2] is True
    m = json.loads(caps[0][1])
    assert m["plugin_id"] == "plugin.test" and m["actions"] == []
    assert m["ui"] == {
        "host_api": 1,
        "version": "2.0.0",
        "build": FIXTURE_BUILD,
        "entry": "index.js",
        "slots": [{"slot": "plugin.page", "element": "hc-x-page"}],
    }


def test_with_ui_dir_on_a_missing_folder_offers_no_ui(tmp_path, caplog):
    plugin = _make_plugin()
    mock = _attach_mock_client(plugin)
    with caplog.at_level("WARNING"):
        plugin.with_ui_dir(str(tmp_path / "nope"), "1.0.0")
    assert "No plugin UI offered" in caplog.text
    plugin._publish_capabilities()
    assert not [p for p in _published(mock) if p[0].endswith("/capabilities")]
    plugin._handle_manage_cmd(_manage_msg("ui_file", file="index.js"))
    assert _responses(mock) == [
        {"request_id": "r1", "status": "error", "error": "no such file: this plugin serves no UI"}
    ]


def test_ui_file_serves_pieces_in_base64(tmp_path):
    import base64

    plugin = _make_plugin()
    mock = _attach_mock_client(plugin)
    d = _ui_folder(tmp_path)
    (tmp_path / "big.js").write_bytes(bytes(range(256)) * 1024)  # 256 KiB
    plugin.with_ui_dir(d, "1.0.0")

    plugin._handle_manage_cmd(_manage_msg("ui_file", "a", file="index.js"))
    plugin._handle_manage_cmd(_manage_msg("ui_file", "b", file="index.js", offset=8, max=1))
    plugin._handle_manage_cmd(_manage_msg("ui_file", "c", file="big.js"))
    plugin._handle_manage_cmd(_manage_msg("ui_file", "d", file="big.js", max=10**9))
    plugin._handle_manage_cmd(_manage_msg("ui_file", "e", file="big.js", max=0))
    plugin._handle_manage_cmd(_manage_msg("ui_file", "f", file="../manifest.json"))
    plugin._handle_manage_cmd(_manage_msg("ui_file", "g", file="nope.js"))
    r = {x["request_id"]: x for x in _responses(mock)}

    assert r["a"] == {
        "request_id": "a", "status": "ok",
        "data": base64.b64encode(b"export {}").decode(), "done": True,
    }
    assert base64.b64decode(r["b"]["data"]) == b"}" and r["b"]["done"] is True
    # max defaults to 128 KiB, and is clamped to [1, 160 KiB].
    assert len(base64.b64decode(r["c"]["data"])) == 131072 and r["c"]["done"] is False
    assert len(base64.b64decode(r["d"]["data"])) == 163840 and r["d"]["done"] is False
    assert len(base64.b64decode(r["e"]["data"])) == 1
    assert r["f"] == {"request_id": "f", "status": "error", "error": "no such file"}
    assert r["g"] == {"request_id": "g", "status": "error", "error": "no such file"}


def test_stop_marks_every_device_offline_then_disconnects():
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    plugin.register_device("light.b", "B", {})
    plugin.register_device("light.a", "A", {})
    client.reset_mock()
    stopped = []
    plugin.on_stop = lambda: stopped.append(True)

    plugin.stop()

    published = [(c.args[0], c.args[1]) for c in client.publish.call_args_list]
    assert published == [
        ("homecore/devices/light/a/availability", "offline"),
        ("homecore/devices/light/b/availability", "offline"),
        (f"homecore/plugins/{plugin.PLUGIN_ID}/status", "offline"),
    ]
    assert stopped == [True], "the plugin's own hook runs first"
    client.disconnect.assert_called_once()

    # A second SIGTERM, or stop() after Ctrl-C, says nothing again.
    plugin.stop()
    client.disconnect.assert_called_once()


def test_a_failing_on_stop_still_marks_devices_offline():
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    plugin.register_device("light.a", "A", {})
    client.reset_mock()

    def boom():
        raise RuntimeError("hook failed")

    plugin.on_stop = boom
    plugin.stop()
    topics = [c.args[0] for c in client.publish.call_args_list]
    assert "homecore/devices/light/a/availability" in topics
    client.disconnect.assert_called_once()


# ──────────────────────────────────────────────────────────────────────────
# Who called, and the REST access core grants
# ──────────────────────────────────────────────────────────────────────────

CALLER = {
    "uid": "0b6f4c1e-0000-4000-8000-000000000001",
    "username": "sam",
    "role": "household_member",
    "scopes": ["devices:read"],
    "kind": "user",
}


class CallerPlugin(ConcretePlugin):
    """Overrides on_action with the new ``caller`` keyword."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.calls: list = []

    def on_action(self, action, params, ctx=None, caller=None):
        self.calls.append((action, params, ctx, caller))
        if action == "who":
            return {"caller": caller}
        if action == "chat":
            ctx.complete({"caller": ctx.caller, "params": params})
        return None


class TestCaller(unittest.TestCase):
    def _plugin(self, cls):
        plugin = cls(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(
            interval_secs=3600,
            capabilities=Capabilities(
                actions=[
                    Action(id="who", label="Who"),
                    Action(id="immediate", label="Immediate"),
                    Action(id="chat", label="Chat", stream=True),
                ]
            ),
        )
        return plugin, mock

    def test_caller_is_passed_to_a_handler_that_accepts_it(self):
        plugin, mock = self._plugin(CallerPlugin)
        plugin._on_message_handler(_manage_msg("who", caller=CALLER, text="hi"))
        resp = _responses(mock)[-1]
        self.assertEqual(resp["caller"], CALLER)
        # It is never a param.
        self.assertEqual(plugin.calls[-1][1], {"text": "hi"})

    def test_old_style_handler_still_works_and_never_sees_caller(self):
        plugin, mock = self._plugin(ActionPlugin)
        plugin._on_message_handler(_manage_msg("immediate", caller=CALLER, value=1))
        resp = _responses(mock)[-1]
        self.assertEqual(resp["status"], "ok")
        self.assertEqual(resp["echo"], {"value": 1})

    def test_missing_caller_is_none(self):
        plugin, mock = self._plugin(CallerPlugin)
        plugin._on_message_handler(_manage_msg("who"))
        self.assertIsNone(_responses(mock)[-1]["caller"])

    def test_a_non_object_caller_is_ignored(self):
        plugin, mock = self._plugin(CallerPlugin)
        plugin._on_message_handler(_manage_msg("who", caller="admin"))
        self.assertIsNone(_responses(mock)[-1]["caller"])

    def test_streaming_handler_reads_ctx_caller(self):
        plugin, mock = self._plugin(CallerPlugin)
        plugin._on_message_handler(_manage_msg("chat", caller=CALLER, text="hi"))
        for t in threading.enumerate():
            if t.name.startswith("hc-action-"):
                t.join(timeout=5)
        done = [e for e in _stream_events(mock) if e["stage"] == "complete"][-1]
        self.assertEqual(done["data"]["caller"], CALLER)
        self.assertEqual(done["data"]["params"], {"text": "hi"})

    def test_kwargs_override_counts_as_accepting_caller(self):
        class Kw(ConcretePlugin):
            def on_action(self, action, params, ctx=None, **kw):
                return {"caller": kw.get("caller")}

        plugin, mock = self._plugin(Kw)
        plugin._on_message_handler(_manage_msg("who", caller=CALLER))
        self.assertEqual(_responses(mock)[-1]["caller"], CALLER)


class AccessPlugin(ConcretePlugin):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.granted: list = []

    def on_api_access(self, url, key, scopes):
        self.granted.append((url, key, scopes))


class TestApiAccess(unittest.TestCase):
    def _plugin(self, cls=AccessPlugin, scopes=None):
        plugin = cls(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(
            interval_secs=3600,
            capabilities=Capabilities(api_scopes=scopes or []),
        )
        return plugin, mock

    def _manifest(self, mock):
        for c in mock.publish.call_args_list:
            if c[0][0].endswith("/capabilities"):
                return json.loads(c[0][1])
        raise AssertionError("no manifest")

    def test_api_scopes_ride_on_the_manifest_only_when_set(self):
        _, mock = self._plugin(scopes=["devices:read", "devices:command"])
        self.assertEqual(
            self._manifest(mock)["api_scopes"], ["devices:read", "devices:command"]
        )
        _, mock = self._plugin()
        self.assertNotIn("api_scopes", self._manifest(mock))

    def test_api_access_is_kept_and_the_hook_called(self):
        plugin, mock = self._plugin()
        self.assertIsNone(plugin.api_access)
        plugin._on_message_handler(
            _manage_msg(
                "api_access",
                url="http://127.0.0.1:8080/api/v1/",
                key="hc_sk_abc",
                scopes=["devices:read"],
            )
        )
        self.assertEqual(_responses(mock)[-1]["status"], "ok")
        self.assertEqual(plugin.api_access.url, "http://127.0.0.1:8080/api/v1")
        self.assertEqual(plugin.api_access.key, "hc_sk_abc")
        self.assertEqual(plugin.api_access.scopes, ["devices:read"])
        self.assertEqual(
            plugin.granted, [("http://127.0.0.1:8080/api/v1", "hc_sk_abc", ["devices:read"])]
        )
        self.assertIs(plugin.wait_for_api_access(0), plugin.api_access)

    def test_the_key_never_shows_in_repr(self):
        plugin, _ = self._plugin()
        plugin._on_message_handler(
            _manage_msg("api_access", url="http://h/api/v1", key="hc_sk_secret", scopes=[])
        )
        self.assertNotIn("hc_sk_secret", repr(plugin.api_access))

    def test_a_reminted_key_replaces_the_old_one(self):
        plugin, _ = self._plugin()
        for key in ("hc_sk_1", "hc_sk_2"):
            plugin._on_message_handler(
                _manage_msg("api_access", url="http://h/api/v1", key=key, scopes=[])
            )
        self.assertEqual(plugin.api_access.key, "hc_sk_2")
        self.assertEqual(len(plugin.granted), 2)

    def test_nested_params_are_accepted(self):
        plugin, _ = self._plugin()
        plugin._on_message_handler(
            _manage_msg(
                "api_access", params={"url": "http://h/api/v1", "key": "k", "scopes": ["a"]}
            )
        )
        self.assertEqual(plugin.api_access.scopes, ["a"])

    def test_missing_key_is_an_error_and_keeps_nothing(self):
        plugin, mock = self._plugin()
        plugin._on_message_handler(_manage_msg("api_access", url="http://h/api/v1"))
        self.assertEqual(_responses(mock)[-1]["status"], "error")
        self.assertIsNone(plugin.api_access)
        self.assertIsNone(plugin.wait_for_api_access(0.01))

    def test_wait_returns_once_access_arrives_from_another_thread(self):
        plugin, _ = self._plugin()

        def later():
            plugin._on_message_handler(
                _manage_msg("api_access", url="http://h/api/v1", key="k", scopes=[])
            )

        t = threading.Timer(0.05, later)
        t.start()
        got = plugin.wait_for_api_access(5)
        t.join()
        self.assertIsNotNone(got)
        self.assertEqual(got.key, "k")

    def test_a_hook_that_raises_does_not_break_the_reply(self):
        class Bad(ConcretePlugin):
            def on_api_access(self, url, key, scopes):
                raise RuntimeError("boom")

        plugin, mock = self._plugin(cls=Bad)
        with self.assertLogs("homecore_plugin_sdk", level="ERROR"):
            plugin._on_message_handler(
                _manage_msg("api_access", url="http://h/api/v1", key="k", scopes=[])
            )
        self.assertEqual(_responses(mock)[-1]["status"], "ok")
        self.assertIsNotNone(plugin.api_access)


class TestStreamData(unittest.TestCase):
    def test_progress_and_awaiting_user_carry_data(self):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        ctx = StreamContext(plugin, "r1", "chat")
        ctx.progress(data={"kind": "text", "delta": "Hi"})
        ctx.awaiting_user("Turn off 3 lights", {"type": "object"}, data={"kind": "confirm"})
        ctx.progress(message="plain")
        events = _stream_events(mock)
        self.assertEqual(events[0]["data"], {"kind": "text", "delta": "Hi"})
        self.assertEqual(events[1]["data"], {"kind": "confirm"})
        self.assertEqual(events[1]["response_schema"], {"type": "object"})
        self.assertNotIn("data", events[2])


class TestStreamTimestamps(unittest.TestCase):
    def test_every_event_has_a_later_ts_than_the_last(self):
        """A reader may drop an event whose ts repeats; back to back events
        must never share one."""
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        ctx = StreamContext(plugin, "r1", "chat")
        for i in range(200):
            ctx.progress(data={"kind": "text", "delta": str(i)})
        ctx.complete({})
        stamps = [e["ts"] for e in _stream_events(mock)]
        self.assertEqual(len(stamps), len(set(stamps)))
        self.assertEqual(stamps, sorted(stamps))


# ──────────────────────────────────────────────────────────────────────────
# Heartbeat across reconnects
# ──────────────────────────────────────────────────────────────────────────


class TestHeartbeatAcrossReconnects(unittest.TestCase):
    def _heartbeat_threads(self, plugin):
        name = f"{plugin.PLUGIN_ID}-heartbeat"
        return [t for t in threading.enumerate() if t.name == name and t.is_alive()]

    def _beats(self, mock):
        return [c for c in mock.publish.call_args_list if c[0][0].endswith("/heartbeat")]

    def test_enable_management_on_every_connect_keeps_one_thread(self):
        plugin = _make_plugin()
        mock = _attach_mock_client(plugin)
        # Other tests' plugins share the id and may still be beating.
        before = set(self._heartbeat_threads(plugin))
        try:
            for _ in range(3):  # the first connect and two reconnects
                plugin.enable_management(interval_secs=3600)
            started = set(self._heartbeat_threads(plugin)) - before
            self.assertEqual(len(started), 1)
            # Each call still beats at once, so core hears from it on reconnect.
            deadline = time.time() + 2
            while len(self._beats(mock)) < 3 and time.time() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(self._beats(mock)), 3)
        finally:
            plugin.stop()

    def test_stop_ends_the_heartbeat_thread(self):
        plugin = _make_plugin()
        _attach_mock_client(plugin)
        plugin.enable_management(interval_secs=3600)
        thread = plugin._heartbeat_thread
        plugin.stop()
        thread.join(timeout=2)
        self.assertFalse(thread.is_alive())


# ──────────────────────────────────────────────────────────────────────────
# A management handler that raises still gets a reply
# ──────────────────────────────────────────────────────────────────────────


class TestManagementHandlerRaises(unittest.TestCase):
    """Without a reply core waits out its own timeout; and the exception must
    not reach paho, whose loop re-raises callback exceptions and ends."""

    def _plugin(self, actions=()):
        plugin = ActionPlugin(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(
            interval_secs=3600, capabilities=Capabilities(actions=list(actions))
        )
        return plugin, mock

    def _raises_then_answers(self, plugin, mock, action, error, **extra):
        """*action* raises; its reply is *error*, then a ping is answered."""
        with self.assertLogs("homecore_plugin_sdk", level="ERROR") as logs:
            plugin._on_message_handler(_manage_msg(action, request_id="bad", **extra))
        # Logged with its traceback, not just a line.
        self.assertTrue(any(r.exc_info for r in logs.records), logs.output)
        resp = _responses(mock)[-1]
        self.assertEqual(
            resp,
            {
                "request_id": "bad",
                "status": "error",
                "error": error,
            },
        )
        plugin._on_message_handler(_manage_msg("ping", request_id="next"))
        self.assertEqual(
            _responses(mock)[-1], {"request_id": "next", "status": "ok"}
        )

    def test_an_action_that_raises(self):
        plugin, mock = self._plugin([Action(id="boom", label="Boom")])
        self._raises_then_answers(
            plugin, mock, "boom", "action failed: handler exploded"
        )
        plugin._on_message_handler(_manage_msg("immediate", request_id="i", v=1))
        self.assertEqual(_responses(mock)[-1]["echo"], {"v": 1})

    def test_an_action_taking_caller_that_raises(self):
        class P(ConcretePlugin):
            def on_action(self, action, params, ctx=None, caller=None):
                raise ValueError("nope")

        plugin = P(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(interval_secs=3600)
        self._raises_then_answers(plugin, mock, "anything", "action failed: nope")

    def test_on_set_config_that_raises(self):
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".toml") as f:
            plugin, mock = self._plugin()
            plugin._config_path = f.name

            def bad(_cfg):
                raise RuntimeError("cannot write that")

            plugin.on_set_config = bad
            self._raises_then_answers(
                plugin,
                mock,
                "set_config",
                "the plugin failed while handling set_config: cannot write that",
                config={"demo": {"value": 1}},
            )

    def test_the_message_in_a_reply_is_cut_short(self):
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".toml") as f:
            plugin, mock = self._plugin()
            plugin._config_path = f.name

            def bad(_cfg):
                raise RuntimeError("x" * 5000)

            plugin.on_set_config = bad
            with self.assertLogs("homecore_plugin_sdk", level="ERROR"):
                plugin._on_message_handler(
                    _manage_msg("set_config", config={"demo": {}})
                )
        error = _responses(mock)[-1]["error"]
        prefix = "the plugin failed while handling set_config: "
        self.assertTrue(error.startswith(prefix + "xxx"), error[:80])
        self.assertEqual(len(error), len(prefix) + 500)

    def test_on_api_access_that_raises_is_still_ok(self):
        """Unlike the others: the grant was kept, and an error reply makes core
        delete the key (deliver_grant), as Rust's dispatch_api_access avoids."""
        plugin, mock = self._plugin()

        def bad(url, key, scopes):
            raise RuntimeError("client build failed")

        plugin.on_api_access = bad
        with self.assertLogs("homecore_plugin_sdk", level="ERROR") as logs:
            plugin._on_message_handler(
                _manage_msg("api_access", request_id="a", url="http://c/api/v1", key="k")
            )
        self.assertTrue(any(r.exc_info for r in logs.records), logs.output)
        self.assertEqual(_responses(mock)[-1], {"request_id": "a", "status": "ok"})
        self.assertEqual(plugin.api_access.url, "http://c/api/v1")

    def test_a_streaming_action_that_raises_ends_its_stream(self):
        class P(ConcretePlugin):
            def on_action(self, action, params, ctx=None):
                raise RuntimeError("stream blew up")

        plugin = P(broker_host="127.0.0.1", broker_port=1883)
        mock = _attach_mock_client(plugin)
        plugin.enable_management(
            interval_secs=3600,
            capabilities=Capabilities(
                actions=[Action(id="scan", label="Scan", stream=True)]
            ),
        )
        with self.assertLogs("homecore_plugin_sdk", level="ERROR") as logs:
            plugin._on_message_handler(_manage_msg("scan", request_id="s9"))
            for t in threading.enumerate():
                if t.name.startswith("hc-action-"):
                    t.join(timeout=5)
        self.assertTrue(any(r.exc_info for r in logs.records), logs.output)
        self.assertEqual(_responses(mock)[0]["status"], "accepted")
        events = _stream_events(mock)
        self.assertEqual(events[-1]["stage"], "error")
        self.assertIn("stream blew up", events[-1]["message"])
        self.assertEqual(plugin._active_streams, {})
        plugin._on_message_handler(_manage_msg("ping", request_id="next"))
        self.assertEqual(_responses(mock)[-1]["status"], "ok")

    def test_a_stream_whose_final_publish_fails_still_leaves_the_registry(self):
        plugin, mock = self._plugin(
            [Action(id="silent", label="Silent", stream=True)]
        )
        real = plugin._publish

        def flaky(topic, payload, qos=0, retain=False):
            if "/commands/" in topic:
                raise OSError("broker gone")
            real(topic, payload, qos=qos, retain=retain)

        plugin._publish = flaky
        with self.assertLogs("homecore_plugin_sdk", level="ERROR"):
            plugin._on_message_handler(_manage_msg("silent", request_id="s1"))
            for t in threading.enumerate():
                if t.name.startswith("hc-action-"):
                    t.join(timeout=5)
        self.assertEqual(plugin._active_streams, {})


# ──────────────────────────────────────────────────────────────────────────
# on_state and the MQTT retain flag
# ──────────────────────────────────────────────────────────────────────────


def _state_msg(device_id: str, state: dict, retain: bool) -> MagicMock:
    msg = _make_msg(device_topic(device_id, "state"), json.dumps(state).encode())
    msg.retain = retain
    return msg


class TestOnStateRetain(unittest.TestCase):
    def test_an_old_style_on_state_is_called_as_before(self):
        seen = []

        class Old(ConcretePlugin):
            def on_state(self, device_id, state):
                seen.append((device_id, state))

        plugin = Old(broker_host="127.0.0.1", broker_port=1883)
        plugin._on_message_handler(_state_msg("sensor.a", {"t": 20}, retain=True))
        plugin._on_message_handler(_state_msg("sensor.a", {"t": 21}, retain=False))
        self.assertEqual(seen, [("sensor.a", {"t": 20}), ("sensor.a", {"t": 21})])

    def test_on_state_with_retain_hears_the_flag(self):
        seen = []

        class New(ConcretePlugin):
            def on_state(self, device_id, state, retain=False):
                seen.append((device_id, state, retain))

        plugin = New(broker_host="127.0.0.1", broker_port=1883)
        plugin._on_message_handler(_state_msg("sensor.a", {"t": 20}, retain=True))
        plugin._on_message_handler(_state_msg("sensor.a", {"t": 21}, retain=False))
        self.assertEqual(
            seen,
            [("sensor.a", {"t": 20}, True), ("sensor.a", {"t": 21}, False)],
        )

    def test_on_state_with_kwargs_hears_the_flag(self):
        seen = []

        class New(ConcretePlugin):
            def on_state(self, device_id, state, **kw):
                seen.append(kw)

        plugin = New(broker_host="127.0.0.1", broker_port=1883)
        plugin._on_message_handler(_state_msg("sensor.a", {"t": 20}, retain=True))
        self.assertEqual(seen, [{"retain": True}])

    def test_an_on_state_that_raises_does_not_escape(self):
        class Bad(ConcretePlugin):
            def on_state(self, device_id, state):
                raise RuntimeError("bad sensor")

        plugin = Bad(broker_host="127.0.0.1", broker_port=1883)
        with self.assertLogs("homecore_plugin_sdk", level="ERROR"):
            plugin._on_message_handler(_state_msg("sensor.a", {"t": 1}, retain=False))


class TestOnStatePartial(unittest.TestCase):
    def test_subscribing_asks_for_whole_and_partial_states(self):
        plugin = ConcretePlugin(broker_host="127.0.0.1", broker_port=1883)
        asked = []
        plugin._subscribe = asked.append
        plugin.subscribe_state("sensor.a")
        self.assertEqual(asked, ["homecore/devices/sensor/a/state", "homecore/devices/sensor/a/state/partial"])

    def test_a_partial_goes_to_on_state_partial_not_on_state(self):
        whole, parts = [], []

        class Follower(ConcretePlugin):
            def on_state(self, device_id, state):
                whole.append(state)

            def on_state_partial(self, device_id, patch):
                parts.append((device_id, patch))

        plugin = Follower(broker_host="127.0.0.1", broker_port=1883)
        msg = _make_msg(device_topic("sensor.a", "state/partial"), json.dumps({"t": 22}).encode())
        msg.retain = False
        plugin._on_message_handler(msg)
        self.assertEqual(whole, [])
        self.assertEqual(parts, [("sensor.a", {"t": 22})])

    def test_a_plugin_without_on_state_partial_ignores_partials(self):
        plugin = ConcretePlugin(broker_host="127.0.0.1", broker_port=1883)
        msg = _make_msg(device_topic("sensor.a", "state/partial"), b'{"t": 1}')
        msg.retain = False
        plugin._on_message_handler(msg)  # no error


class TestTimeZone(unittest.TestCase):
    def setUp(self):
        self._tz = os.environ.get("TZ")

    def tearDown(self):
        if self._tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = self._tz
        time.tzset()

    def test_the_house_time_zone_is_applied_and_told_once(self):
        told = []

        class Clocked(ConcretePlugin):
            def on_time_zone(self, name):
                told.append(name)

        plugin = Clocked(broker_host="127.0.0.1", broker_port=1883)
        self.assertIsNone(plugin.time_zone)
        for _ in range(2):
            plugin._on_message_handler(_make_msg("homecore/system/tz", b"America/Chicago"))
        self.assertEqual(plugin.time_zone, "America/Chicago")
        self.assertEqual(told, ["America/Chicago"])
        self.assertEqual(os.environ["TZ"], "America/Chicago")
        self.assertEqual(time.strftime("%Z", time.localtime(1_750_000_000)), "CDT")

    def test_a_zone_this_machine_does_not_know_is_still_told(self):
        told = []

        class Clocked(ConcretePlugin):
            def on_time_zone(self, name):
                told.append(name)

        os.environ["TZ"] = "UTC"
        plugin = Clocked(broker_host="127.0.0.1", broker_port=1883)
        with self.assertLogs("homecore_plugin_sdk", level="WARNING"):
            plugin._on_message_handler(_make_msg("homecore/system/tz", b"Mars/Olympus_Mons"))
        self.assertEqual(told, ["Mars/Olympus_Mons"])
        self.assertEqual(os.environ["TZ"], "UTC")


def test_removal_patch_names_the_keys_homecore_removes():
    from homecore_plugin_sdk import removal_patch

    assert removal_patch("temp_c", "temp_f") == {"_hc": {"remove": ["temp_c", "temp_f"]}}
    assert removal_patch() == {"_hc": {"remove": []}}


# ──────────────────────────────────────────────────────────────────────────
# Several threads at once
# ──────────────────────────────────────────────────────────────────────────


def test_devices_registered_by_several_threads_are_all_in_the_list(tmp_path, caplog):
    """They wrote one temporary file together, and the one with the older list
    could move its file last: after a restart a device that had gone was not
    removed from homeCore."""
    path = tmp_path / "ids.json"
    for _ in range(5):
        path.unlink(missing_ok=True)
        plugin = _make_plugin()
        plugin._devices.enable_persistence(str(path))

        def register(k):
            for n in range(25):
                plugin._devices.add(f"t.d{k}_{n}")

        threads = [threading.Thread(target=register, args=(k,)) for k in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert len(json.loads(path.read_text())) == 200
    assert "Could not save" not in caplog.text


def test_a_list_of_devices_that_is_not_text_is_said_not_raised(tmp_path, caplog):
    path = tmp_path / "ids.json"
    path.write_bytes(b"\xff\xfe")
    _make_plugin()._devices.enable_persistence(str(path))
    assert "Could not read the plugin's list" in caplog.text


def test_nothing_is_reported_on_a_stream_after_its_end():
    """A progress from another thread, past its look at whether the stream had
    ended, was sent after the topic was cleared and stayed there for good."""
    plugin = _make_plugin()
    plugin._client = MagicMock()
    ctx = StreamContext(plugin, "r1", "scan")
    looked, ended = threading.Event(), threading.Event()
    next_ts = ctx._next_ts

    def slow_ts():
        if threading.current_thread().name == "reporter":
            looked.set()
            ended.wait(0.3)
        return next_ts()

    ctx._next_ts = slow_ts
    reporter = threading.Thread(target=ctx.progress, kwargs={"percent": 1}, name="reporter")
    reporter.start()
    looked.wait(5)
    ctx.complete()
    ctx._finalize(None)
    ended.set()
    reporter.join()
    assert plugin._client.publish.call_args_list[-1][0] == (ctx.topic, "")


# ──────────────────────────────────────────────────────────────────────────
# Log levels
# ──────────────────────────────────────────────────────────────────────────


@pytest.fixture
def root_logger():
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield root
    root.handlers[:] = handlers
    root.setLevel(level)


def test_log_forwarding_turned_on_at_every_connect_forwards_each_line_once(root_logger):
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    for _ in range(3):
        plugin.enable_log_forwarding("warning")
    logging.getLogger("x").warning("once")
    assert len([c for c in client.publish.call_args_list if c[0][0].endswith("/logs")]) == 1


def test_off_forwards_nothing(root_logger):
    """"Off" is a choice in the settings; it was read as "info"."""
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    plugin.enable_log_forwarding("off")
    logging.getLogger("x").critical("not this")
    assert client.publish.call_args_list == []


def test_set_log_level_takes_every_level_homecore_offers(root_logger):
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    plugin._management_enabled = True
    for level, number in [("trace", 5), ("debug", 10), ("info", 20), ("warn", 30), ("error", 40)]:
        plugin._on_message_handler(_manage_msg("set_log_level", level=level))
        assert json.loads(client.publish.call_args[0][1])["status"] == "ok", level
        assert root_logger.level == number
    plugin._on_message_handler(_manage_msg("set_log_level", level="loud"))
    assert json.loads(client.publish.call_args[0][1])["status"] == "error"


def test_a_handler_that_holds_up_the_loop_is_said_once_without_values(monkeypatch, caplog):
    monkeypatch.setattr("homecore_plugin_sdk._SLOW_HANDLER_SECS", 0.05, raising=False)
    plugin = _make_plugin()
    plugin.subscribe_commands("door.1")
    plugin.on_command = lambda device_id, command: time.sleep(float(command.get("wait", 0)))
    plugin.on_state = lambda device_id, state: time.sleep(0.1)
    door = "homecore/devices/door/1/cmd"
    plugin._on_message_handler(_make_msg(door, b'{"code": "4711"}'))
    assert caplog.text == ""
    slow = b'{"code": "4711", "wait": 0.1, "_hc": {}}'
    plugin._on_message_handler(_make_msg(door, slow))
    plugin._on_message_handler(_make_msg(door, slow))
    plugin._on_message_handler(_make_msg("homecore/devices/other/1/state", b"{}"))
    said = [r.getMessage() for r in caplog.records]
    assert len(said) == 2
    assert "a command to device door.1 (code, wait)" in said[0]
    assert "4711" not in said[0]
    assert "homecore/devices/other/1/state" in said[1]


def test_a_plugin_that_takes_the_sdks_own_names_is_told_which(monkeypatch, caplog):
    class Clashing(ConcretePlugin):
        def __init__(self):
            super().__init__()
            self._follow_lock = threading.Lock()  # the SDK's is reentrant
            self._rooms = {}  # its own, and nobody else's

        def _publish_alerts(self, *args):
            pass

    monkeypatch.setattr("homecore_plugin_sdk.PluginBase._run", lambda self, mqtt: None)
    Clashing().run()
    [said] = [r.getMessage() for r in caplog.records if "names of its own" in r.getMessage()]
    assert "_follow_lock, _publish_alerts." in said and "_rooms" not in said


def test_what_the_sdk_changes_itself_is_no_clash(monkeypatch, caplog, tmp_path):
    plugin = _make_plugin()
    plugin.set_diagnostics({"hub": "up"})
    plugin.subscribe_state("hue.1")
    plugin.enable_device_persistence(str(tmp_path / "devices.json"))
    monkeypatch.setattr("homecore_plugin_sdk.PluginBase._run", lambda self, mqtt: None)
    plugin.run()
    assert "names of its own" not in caplog.text
