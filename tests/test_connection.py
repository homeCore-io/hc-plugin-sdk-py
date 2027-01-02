"""Connection health: the duplicate-id guard, the heartbeat's identity fields,
replaced connections and their notice, a refused login, dropped commands, and
cmd/result. No broker: paho is faked the way test_plugin.py does it."""

import json
import os
import sys
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

import homecore_plugin_sdk
from homecore_plugin_sdk import INSTANCE_ID, DuplicatePluginError, PluginBase, connection, device_topic, instance_id
from homecore_plugin_sdk.connection import ConnectionHealth
from homecore_plugin_sdk.notices import PluginNotices

from tests.test_plugin import _fake_paho


class Plugin(PluginBase):
    PLUGIN_ID = "plugin.conn_test"

    def __init__(self, fail=False, port=1883):
        super().__init__(broker_host="127.0.0.1", broker_port=port)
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
    connection.claim_id("plugin.claim_test", "127.0.0.1", 41883)
    with pytest.raises(DuplicatePluginError, match="127.0.0.1:41883"):
        connection.claim_id("plugin.claim_test", "127.0.0.1", 41883)
    connection.release_id("plugin.claim_test", "127.0.0.1", 41883)
    connection.claim_id("plugin.claim_test", "127.0.0.1", 41883)
    connection.release_id("plugin.claim_test", "127.0.0.1", 41883)


def test_the_claim_is_per_broker():
    """Like the Rust SDK: keyed id@host:port, so tests that each run their own
    broker can reuse an id in parallel."""
    connection.claim_id("plugin.claim_test", "127.0.0.1", 41883)
    try:
        connection.claim_id("plugin.claim_test", "127.0.0.1", 41884)
        connection.claim_id("plugin.claim_test", "localhost", 41883)
        connection.claim_id("plugin.claim_test_2", "127.0.0.1", 41883)
    finally:
        for host, port, pid in [
            ("127.0.0.1", 41883, "plugin.claim_test"),
            ("127.0.0.1", 41884, "plugin.claim_test"),
            ("localhost", 41883, "plugin.claim_test"),
            ("127.0.0.1", 41883, "plugin.claim_test_2"),
        ]:
            connection.release_id(pid, host, port)


def test_the_same_id_on_two_brokers_runs_in_parallel():
    first, second = Plugin(port=41883), Plugin(port=41884)
    started, release = threading.Event(), threading.Event()
    client = MagicMock()
    client.loop_forever.side_effect = lambda: (started.set(), release.wait(5))
    with patch.dict(sys.modules, _fake_paho(client)):
        t = threading.Thread(target=first.run)
        t.start()
        assert started.wait(5)
        try:
            client.loop_forever.side_effect = None
            second.run()  # no DuplicatePluginError
        finally:
            release.set()
            t.join(5)


def test_a_stopped_plugin_cannot_run_again():
    plugin = Plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
        plugin.stop()
        with pytest.raises(RuntimeError, match="create a new instance"):
            plugin.run()
        # The id was not claimed by the refused run: a new instance runs.
        Plugin().run()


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
    assert hb["instance_id"] == instance_id() == INSTANCE_ID and len(INSTANCE_ID) == 32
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


def test_empty_diagnostics_are_left_out_of_the_heartbeat():
    """As the Rust SDK does: no diagnostics, no field."""
    plugin = Plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    client.on_connect(client, None, None, 0, None)
    plugin.enable_management(interval_secs=3600)
    assert "diagnostics" not in _heartbeat(client)
    plugin.set_diagnostic("a", 1)
    plugin.set_diagnostic("a", None)
    plugin._publish_heartbeat()
    assert "diagnostics" not in _heartbeat(client)
    plugin.stop()


def test_the_instance_id_follows_the_process(monkeypatch):
    """Computed per pid, so a forked child does not report its parent's."""
    monkeypatch.setattr(connection, "_instance", connection._instance)
    first = instance_id()
    assert instance_id() == first
    with patch.object(connection.os, "getpid", return_value=os.getpid() + 100000):
        other = instance_id()
    assert other != first and len(other) == 32


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_forked_child_gets_its_own_instance_id_and_no_claims():
    connection.claim_id("plugin.fork_test", "127.0.0.1", 41883)
    try:
        r, w = os.pipe()
        pid = os.fork()
        if pid == 0:  # child
            try:
                os.close(r)
                ok = True
                try:
                    connection.claim_id("plugin.fork_test", "127.0.0.1", 41883)
                except Exception:
                    ok = False
                out = json.dumps(
                    [
                        instance_id(),
                        connection.INSTANCE_ID,
                        homecore_plugin_sdk.INSTANCE_ID,
                        ok,
                    ]
                )
                os.write(w, out.encode())
            finally:
                os._exit(0)
        os.close(w)
        data = b""
        while chunk := os.read(r, 4096):
            data += chunk
        os.close(r)
        os.waitpid(pid, 0)
        child_id, child_mod, child_pkg, claimed = json.loads(data)
        assert child_id != instance_id()
        assert child_mod == child_id and child_pkg == child_id
        assert claimed, "the parent's claim must not carry into the child"
        assert instance_id() == INSTANCE_ID
    finally:
        connection.release_id("plugin.fork_test", "127.0.0.1", 41883)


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


def test_the_replaced_notice_is_raised_once_while_it_holds():
    """Not re-raised with a new count on every replaced connection, which
    would push an extra heartbeat each time."""
    clock = Clock()
    notices = PluginNotices()
    raised = []
    real = notices.raise_
    notices.raise_ = lambda n: (raised.append(n.code), real(n))
    health = ConnectionHealth(notices, clock)
    for _ in range(8):
        health.connected()
        clock.t += 1
        health.disconnected()
    assert raised.count(connection.REPLACED_CODE) == 1
    assert connection.REPLACED_CODE in notices
    # Cleared after a quiet spell, then it can go up again.
    clock.t += connection.QUIET_CLEAR_S + 1
    health.tick()
    assert connection.REPLACED_CODE not in notices
    for _ in range(4):
        health.connected()
        clock.t += 1
        health.disconnected()
    assert raised.count(connection.REPLACED_CODE) == 2


def test_a_disconnect_we_asked_for_is_not_replaced():
    clock = Clock()
    health = ConnectionHealth(PluginNotices(), clock)
    health.connected()
    clock.t += 1
    assert health.disconnected(initiated=True) is False
    assert health.replaced == 0


def test_stopping_soon_after_connecting_is_not_counted_as_replaced():
    plugin = Plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    client.on_connect(client, None, None, 0, None)
    plugin.stop()
    client.on_disconnect(client, None, None, 0, None)
    assert plugin.replaced == 0


# ── refused login ──────────────────────────────────────────────────────


def test_a_refused_login_raises_a_notice_slows_retries_and_a_connect_clears_it():
    plugin = Plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    client.on_connect(client, None, None, 5, None)
    assert connection.LOGIN_REFUSED_CODE in plugin.notices
    client.reconnect_delay_set.assert_called_once_with(2, 60)
    # Further refusals leave paho doubling from where it is (setting the
    # delay again would put it back at 2 s).
    for _ in range(5):
        client.on_connect(client, None, None, 5, None)
    client.reconnect_delay_set.assert_called_once_with(2, 60)
    assert plugin.connects == 0
    client.on_connect(client, None, None, 0, None)
    assert connection.LOGIN_REFUSED_CODE not in plugin.notices
    client.reconnect_delay_set.assert_called_with(1, 120)
    # A new run of refusals starts again at 2 s.
    client.reconnect_delay_set.reset_mock()
    client.on_connect(client, None, None, 5, None)
    client.reconnect_delay_set.assert_called_once_with(2, 60)


def test_refused_logins_back_off_like_the_rust_sdk():
    """2 s doubling to a minute, reset by an accepted connect."""
    health = ConnectionHealth(PluginNotices(), Clock())
    waits = [health.login_refused("x") for _ in range(8)]
    assert waits == [2, 4, 8, 16, 32, 60, 60, 60]
    health.connected()
    assert health.login_refused("x") == 2


# ── dropped commands ───────────────────────────────────────────────────


def _cmd(device_id):
    msg = MagicMock()
    msg.topic = device_topic(device_id, "cmd")
    msg.payload = b'{"on": true}'
    msg.retain = False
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
    assert calls[0][0][0] == "homecore/devices/light/01/cmd/result"
    assert json.loads(calls[0][0][1]) == {"ok": True}
    assert calls[0][1] == {"qos": 1, "retain": False}
    assert json.loads(calls[1][0][1]) == {
        "ok": False,
        "code": "unreachable",
        "message": "The bridge did not answer.",
    }


def test_a_command_result_names_its_command():
    from homecore_plugin_sdk import command_id

    plugin = Plugin()
    client = MagicMock()
    plugin._client = client
    cmd = {"on": True, "_hc": {"command_id": "c-1"}}
    assert command_id(cmd) == "c-1"
    assert command_id({"on": True}) is None
    plugin.publish_command_result("light.01", True, command=cmd)
    plugin.publish_command_result("light.01", False, code="busy", command_id="c-2")
    plugin.publish_command_result("light.01", True, command={"on": True})
    sent = [json.loads(c[0][1]) for c in client.publish.call_args_list]
    assert sent[0] == {"ok": True, "command_id": "c-1"}
    assert sent[1] == {"ok": False, "code": "busy", "command_id": "c-2"}
    assert sent[2] == {"ok": True}


def test_state_for_a_command_carries_its_id():
    plugin = Plugin()
    client = MagicMock()
    plugin._client = client
    cmd = {"on": True, "_hc": {"command_id": "c-1"}}
    plugin.publish_state_partial_for_command("light.01", {"on": True}, cmd)
    sent = json.loads(client.publish.call_args_list[0][0][1])
    assert sent["on"] is True
    assert sent["_hc"]["command_id"] == "c-1"


def test_a_command_is_given_without_homecores_own_keys() -> None:
    from homecore_plugin_sdk import COMMAND_METADATA_KEYS, command_fields

    cmd = {"on": True, "brightness_pct": 40, "_hc": {"command_id": "c-1"}, "correlation_id": "r-1"}
    assert command_fields(cmd) == {"on": True, "brightness_pct": 40}
    assert "_hc" in cmd
    assert command_fields(None) == {}
    assert command_fields([1]) == {}
    assert COMMAND_METADATA_KEYS == ("_hc", "correlation_id")


def test_diagnostics_json_has_no_form_for_do_not_end_the_heartbeats(caplog):
    """The heartbeat thread ended on the first one: the plugin ran on, and
    homeCore counted it as stopped."""
    plugin = Plugin()
    plugin._client = MagicMock()
    plugin.set_diagnostic("since", object())
    plugin.enable_management(interval_secs=0.02)
    beats = lambda: [  # noqa: E731
        c for c in plugin._client.publish.call_args_list if c[0][0].endswith("/heartbeat")
    ]
    deadline = time.monotonic() + 5
    while len(beats()) < 3 and time.monotonic() < deadline:
        time.sleep(0.01)
    sent, alive = len(beats()), plugin._heartbeat_thread.is_alive()
    plugin.stop()
    assert sent >= 3 and alive
    assert "diagnostics" not in _heartbeat(plugin._client)
    assert "could not be written as JSON" in caplog.text
