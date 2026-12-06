"""Connection health: the duplicate-id guard, the heartbeat's identity fields,
replaced connections and their notice, a refused login, dropped commands, and
cmd/result. No broker: paho is faked the way test_plugin.py does it."""

import json
import os
import sys
import threading
from unittest.mock import MagicMock, patch

import pytest

from homecore_plugin_sdk import INSTANCE_ID, DuplicatePluginError, PluginBase, connection
from homecore_plugin_sdk.connection import ConnectionHealth
from homecore_plugin_sdk.notices import PluginNotices

from tests.test_plugin import _fake_paho


class Plugin(PluginBase):
    PLUGIN_ID = "plugin.conn_test"

    def __init__(self, fail=False):
        super().__init__(broker_host="127.0.0.1", broker_port=1883)
        self.fail = fail
        self.commands = []

    def on_command(self, device_id, payload):
        if self.fail:
            raise RuntimeError("boom")
        self.commands.append((device_id, payload))


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def _heartbeat(client: MagicMock) -> dict:
    beats = [c for c in client.publish.call_args_list if c[0][0].endswith("/heartbeat")]
    return json.loads(beats[-1][0][1])


# ── one connection per id ──────────────────────────────────────────────


def test_a_second_run_with_the_same_id_is_refused_while_the_first_runs():
    first, second = Plugin(), Plugin()
    started, release = threading.Event(), threading.Event()
    client = MagicMock()
    client.loop_forever.side_effect = lambda: (started.set(), release.wait(5))
    with patch.dict(sys.modules, _fake_paho(client)):
        t = threading.Thread(target=first.run)
        t.start()
        assert started.wait(5)
        try:
            with pytest.raises(DuplicatePluginError, match="already connected"):
                second.run()
            # The same object twice is refused too.
            with pytest.raises(DuplicatePluginError):
                first.run()
        finally:
            release.set()
            t.join(5)
        # Once the first has ended, the id is free again.
        client.loop_forever.side_effect = None
        second.run()


def test_claim_and_release():
    connection.claim_id("plugin.claim_test")
    with pytest.raises(DuplicatePluginError):
        connection.claim_id("plugin.claim_test")
    connection.release_id("plugin.claim_test")
    connection.claim_id("plugin.claim_test")
    connection.release_id("plugin.claim_test")


# ── heartbeat fields ───────────────────────────────────────────────────


def test_the_heartbeat_says_who_this_is():
    plugin = Plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    for _ in range(2):
        client.on_connect(client, None, None, 0, None)
    plugin.dropped_command()
    plugin.set_diagnostic("last_poll", "2026-12-05T10:00:00Z")
    plugin.set_diagnostic("stream_up", True)
    plugin.set_diagnostic("stream_up", None)  # removed
    plugin.enable_management(interval_secs=3600)
    hb = _heartbeat(client)
    assert hb["instance_id"] == INSTANCE_ID and len(INSTANCE_ID) == 32
    assert hb["pid"] == os.getpid()
    assert hb["connects"] == 2
    assert hb["replaced"] == 0
    assert hb["dropped_commands"] == 1
    assert hb["diagnostics"] == {"last_poll": "2026-12-05T10:00:00Z"}
    plugin.stop()


def test_set_diagnostics_replaces_the_whole_object():
    plugin = Plugin()
    plugin.set_diagnostic("a", 1)
    plugin.set_diagnostics({"b": {"c": 2}})
    assert plugin.diagnostics == {"b": {"c": 2}}


# ── replaced connections ───────────────────────────────────────────────


def test_a_quick_disconnect_counts_as_replaced_a_slow_one_does_not():
    clock = Clock()
    health = ConnectionHealth(PluginNotices(), clock)
    health.connected()
    clock.t += 4.9
    assert health.disconnected() is True
    health.connected()
    clock.t += 60
    assert health.disconnected() is False
    # A failed attempt (no CONNACK) is not a replaced connection either.
    assert health.disconnected() is False
    assert (health.connects, health.replaced) == (2, 1)


def test_more_than_three_in_five_minutes_raises_the_notice_and_quiet_clears_it():
    clock = Clock()
    notices = PluginNotices()
    health = ConnectionHealth(notices, clock)
    for i in range(4):
        health.connected()
        clock.t += 2
        health.disconnected()
        assert (connection.REPLACED_CODE in notices) == (i == 3)
    notice = notices.snapshot()[0]
    assert notice.level.value == "error"
    assert "taking this plugin's place" in notice.message
    health.connected()
    clock.t += 299
    health.tick()
    assert connection.REPLACED_CODE in notices
    clock.t += 2
    health.tick()
    assert connection.REPLACED_CODE not in notices


def test_replaced_connections_spread_out_do_not_raise_it():
    clock = Clock()
    notices = PluginNotices()
    health = ConnectionHealth(notices, clock)
    for _ in range(6):
        health.connected()
        clock.t += 1
        health.disconnected()
        clock.t += 100  # 101 s apart: never more than 3 within 5 minutes
    assert health.replaced == 6
    assert connection.REPLACED_CODE not in notices


def test_paho_callbacks_drive_the_counts():
    plugin = Plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    for _ in range(4):
        client.on_connect(client, None, None, 0, None)
        client.on_disconnect(client, None, None, 7, None)
    assert (plugin.connects, plugin.replaced) == (4, 4)
    assert connection.REPLACED_CODE in plugin.notices


# ── refused login ──────────────────────────────────────────────────────


def test_a_refused_login_raises_a_notice_slows_retries_and_a_connect_clears_it():
    plugin = Plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    client.on_connect(client, None, None, 5, None)
    assert connection.LOGIN_REFUSED_CODE in plugin.notices
    client.reconnect_delay_set.assert_called_with(30, 300)
    assert plugin.connects == 0
    client.on_connect(client, None, None, 0, None)
    assert connection.LOGIN_REFUSED_CODE not in plugin.notices
    client.reconnect_delay_set.assert_called_with(1, 120)


# ── dropped commands ───────────────────────────────────────────────────


def _cmd(device_id):
    msg = MagicMock()
    msg.topic = f"homecore/devices/{device_id}/cmd"
    msg.payload = b'{"on": true}'
    return msg


def test_a_failing_on_command_is_counted_and_does_not_escape():
    plugin = Plugin(fail=True)
    plugin._client = MagicMock()
    plugin.register_device_typed("light.01", "One", "light")
    plugin._on_message_handler(_cmd("light.01"))
    plugin._on_message_handler(_cmd("light.01"))
    assert plugin.dropped_commands == 2
    assert plugin.dropped_command() == 3


# ── cmd/result ─────────────────────────────────────────────────────────


def test_publish_command_result():
    plugin = Plugin()
    client = MagicMock()
    plugin._client = client
    plugin.publish_command_result("light.01", True)
    plugin.publish_command_result("light.01", False, code="unreachable", message="The bridge did not answer.")
    calls = client.publish.call_args_list
    assert calls[0][0][0] == "homecore/devices/light.01/cmd/result"
    assert json.loads(calls[0][0][1]) == {"ok": True}
    assert calls[0][1] == {"qos": 1, "retain": False}
    assert json.loads(calls[1][0][1]) == {
        "ok": False,
        "code": "unreachable",
        "message": "The bridge did not answer.",
    }
