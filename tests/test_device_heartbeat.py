"""A heartbeat soon after the set of registered devices changes, so homeCore's
count of the plugin's devices does not wait for the next regular beat."""

import json
import time
from unittest.mock import MagicMock

import pytest

import homecore_plugin_sdk as sdk
from homecore_plugin_sdk import PluginBase

QUIET = 0.1
MAX_WAIT = 0.4


class Plugin(PluginBase):
    PLUGIN_ID = "plugin.devbeat"

    def on_command(self, device_id, payload):
        pass


@pytest.fixture
def plugin(monkeypatch):
    """Management on, connected to a mock client, and no heartbeat thread:
    every heartbeat seen is an extra one. The two waits are shortened."""
    monkeypatch.setattr(sdk, "_DEVICE_CHANGE_QUIET_SECS", QUIET)
    monkeypatch.setattr(sdk, "_DEVICE_CHANGE_MAX_WAIT_SECS", MAX_WAIT)
    p = Plugin(broker_host="127.0.0.1", broker_port=1883)
    p._client = MagicMock()
    p._client.is_connected.return_value = True
    p._management_enabled = True
    yield p
    p._cancel_device_beat()


def _beats(p) -> list[dict]:
    return [
        json.loads(c[0][1])
        for c in p._client.publish.call_args_list
        if c[0][0].endswith("/heartbeat")
    ]


def _wait_for_beats(p, count: int, within: float = 3.0) -> list[dict]:
    deadline = time.monotonic() + within
    while len(_beats(p)) < count and time.monotonic() < deadline:
        time.sleep(0.01)
    return _beats(p)


def _register(p, device_id: str) -> None:
    p.register_device(device_id, "Lamp", {})


def test_a_burst_of_registrations_sends_one_heartbeat_with_the_new_count(plugin):
    for i in range(60):
        _register(plugin, f"devbeat.d{i}")
    assert _beats(plugin) == [], "not before the quiet time is over"
    beats = _wait_for_beats(plugin, 1)
    assert len(beats) == 1
    assert beats[0]["device_count"] == 60
    time.sleep(MAX_WAIT + 2 * QUIET)
    assert len(_beats(plugin)) == 1, "one extra beat for the whole burst"


def test_changes_that_keep_coming_are_reported_by_the_longest_wait(plugin):
    started = time.monotonic()
    i = 0
    # A change more often than the quiet time never leaves a quiet moment.
    while not _beats(plugin) and time.monotonic() - started < 3:
        _register(plugin, f"devbeat.k{i}")
        i += 1
        time.sleep(QUIET / 4)
    took = time.monotonic() - started
    assert _beats(plugin), "the longest wait ends the burst"
    assert MAX_WAIT * 0.9 <= took < MAX_WAIT + 1.0, took


def test_registering_a_known_device_again_sends_nothing_extra(plugin):
    _register(plugin, "devbeat.a")
    assert len(_wait_for_beats(plugin, 1)) == 1
    _register(plugin, "devbeat.a")
    assert plugin._device_beat_timer is None, "the set did not change"
    time.sleep(MAX_WAIT + 2 * QUIET)
    assert len(_beats(plugin)) == 1


def test_removing_a_device_sends_one_heartbeat_with_the_new_count(plugin):
    _register(plugin, "devbeat.a")
    _register(plugin, "devbeat.b")
    assert _wait_for_beats(plugin, 1)[-1]["device_count"] == 2
    plugin.unregister_device("devbeat.a")
    beats = _wait_for_beats(plugin, 2)
    assert len(beats) == 2
    assert beats[-1]["device_count"] == 1
    # Removing one that is not there is no change.
    plugin.unregister_device("devbeat.a")
    assert plugin._device_beat_timer is None


def test_nothing_is_sent_after_stop(plugin):
    _register(plugin, "devbeat.a")
    timer = plugin._device_beat_timer
    assert timer is not None
    plugin.stop()
    assert plugin._device_beat_timer is None
    timer.join(2)
    assert not timer.is_alive(), "the timer must not outlive stop()"
    topics = [c[0][0] for c in plugin._client.publish.call_args_list]
    assert topics[-1] == "homecore/plugins/plugin.devbeat/status"
    # A change made once stopped owes nothing either.
    _register(plugin, "devbeat.b")
    assert plugin._device_beat_timer is None
    time.sleep(MAX_WAIT + 2 * QUIET)
    assert _beats(plugin) == []


def test_nothing_is_owed_before_management_is_on(plugin):
    plugin._management_enabled = False
    _register(plugin, "devbeat.a")
    assert plugin._device_beat_timer is None


def test_a_change_with_no_connection_is_left_to_the_reconnect_heartbeat(plugin):
    plugin._client.is_connected.return_value = False
    _register(plugin, "devbeat.a")
    timer = plugin._device_beat_timer
    assert timer is not None
    timer.join(3)
    time.sleep(QUIET)
    assert _beats(plugin) == []
    assert plugin._device_beat_timer is None


def test_the_timer_is_a_daemon_thread(plugin):
    _register(plugin, "devbeat.a")
    assert plugin._device_beat_timer.daemon
