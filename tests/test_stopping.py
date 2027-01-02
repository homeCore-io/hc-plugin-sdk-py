"""Stopping: the goodbye always goes out, whatever the plugin was doing and
whatever its own hook does.

Most of these use the real paho client against the small broker in
fake_broker.py, and the signal ones a process of their own: what SIGTERM
interrupts, and what paho does with the last messages, is the thing under
test."""
import os
import signal
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path

import pytest

import homecore_plugin_sdk
from homecore_plugin_sdk import PluginBase
from tests.fake_broker import FakeBroker

ROOT = Path(__file__).resolve().parent.parent


class Plugin(PluginBase):
    PLUGIN_ID = "plugin.stoptest"

    def __init__(self, port, devices=1):
        super().__init__(broker_host="127.0.0.1", broker_port=port)
        self.devices = devices
        self.connects_seen = 0

    def on_connect(self):
        self.connects_seen += 1
        for n in range(self.devices):
            device_id = f"stoptest.{n:03}"
            self.register_device(device_id, "Lamp", {})
            self.publish_availability(device_id, True)

    def on_command(self, device_id, payload):
        pass


def _offline(broker):
    return [t for t, p in broker.messages() if t.endswith("/availability") and p == "offline"]


def _run(plugin):
    thread = threading.Thread(target=plugin.run, daemon=True)
    thread.start()
    return thread


@pytest.fixture
def broker():
    b = FakeBroker()
    yield b
    b.close()


def test_every_device_of_many_is_marked_offline(broker):
    """paho sends 20 messages and holds the rest until they are acknowledged;
    the DISCONNECT went out without them."""
    plugin = Plugin(broker.port, devices=120)
    thread = _run(plugin)
    broker.wait_for(lambda: len(broker.messages()) == 240)
    plugin.stop()
    thread.join(5)
    assert not thread.is_alive()
    status = "homecore/plugins/plugin.stoptest/status"
    broker.wait_for(lambda: (status, "offline") in broker.messages())
    assert len(_offline(broker)) == 120


def test_a_plugin_that_stops_itself_from_a_command_says_all_of_its_goodbye(broker):
    """Called on the thread paho's loop runs on, which cannot wait."""
    plugin = Plugin(broker.port, devices=60)
    plugin.on_command = lambda device_id, payload: plugin.stop()
    thread = _run(plugin)
    broker.wait_for(lambda: len(broker.messages()) == 120)
    broker.send("homecore/devices/stoptest/000/cmd", b"{}")
    thread.join(5)
    assert not thread.is_alive()
    assert len(_offline(broker)) == 60


def test_a_broker_that_does_not_answer_does_not_hold_up_the_stop(broker, caplog):
    plugin = Plugin(broker.port)
    thread = _run(plugin)
    broker.wait_for(lambda: len(broker.messages()) == 2)
    broker.acks = False
    started = time.monotonic()
    plugin.stop()
    thread.join(5)
    assert not thread.is_alive()
    assert time.monotonic() - started < 3
    assert "without the broker having acknowledged" in caplog.text


def test_a_hook_that_hangs_does_not_take_the_goodbye_with_it(broker, monkeypatch, caplog):
    monkeypatch.setattr(homecore_plugin_sdk, "_ON_STOP_LIMIT_SECS", 0.1)
    plugin = Plugin(broker.port)
    release = threading.Event()
    plugin.on_stop = release.wait
    thread = _run(plugin)
    broker.wait_for(lambda: len(broker.messages()) == 2)
    try:
        started = time.monotonic()
        plugin.stop()
        assert time.monotonic() - started < 2
    finally:
        release.set()
    thread.join(5)
    assert not thread.is_alive()
    assert len(_offline(broker)) == 1
    assert "ran past its 0.1 s limit" in caplog.text


def test_a_hook_that_exits_does_not_take_the_goodbye_with_it(broker):
    plugin = Plugin(broker.port)
    plugin.on_stop = lambda: sys.exit(3)
    thread = _run(plugin)
    broker.wait_for(lambda: len(broker.messages()) == 2)
    plugin.stop()
    thread.join(5)
    assert len(_offline(broker)) == 1


def test_stopped_while_connecting_it_does_not_come_back(broker, monkeypatch):
    """Stopped in the middle of paho making a connection, which then
    succeeded, the plugin registered its devices again and ran on."""
    monkeypatch.setattr(homecore_plugin_sdk, "_RECONNECT_DELAY", (0.05, 0.05))
    plugin = Plugin(broker.port)
    thread = _run(plugin)
    broker.wait_for(lambda: len(broker.messages()) == 2)

    connecting, go_on = threading.Event(), threading.Event()
    client = plugin._client
    connect = client._create_socket_connection

    def slow_connect():
        connecting.set()
        go_on.wait(5)
        return connect()

    client._create_socket_connection = slow_connect
    broker.hang_up()
    assert connecting.wait(5)
    plugin.stop()
    go_on.set()
    thread.join(5)
    assert not thread.is_alive(), "it connected and ran on"
    assert plugin.connects_seen == 1
    # And with a connection after all, the goodbye goes out on it.
    broker.wait_for(lambda: len(_offline(broker)) == 1)


def test_a_command_to_a_stopping_plugin_changes_nothing(broker):
    """Nothing but the goodbye follows once the plugin is stopping."""
    plugin = Plugin(broker.port)
    plugin.on_stop = lambda: time.sleep(0.2)
    thread = _run(plugin)
    broker.wait_for(lambda: len(broker.messages()) == 2)
    stopping = threading.Thread(target=plugin.stop)
    stopping.start()
    broker.wait_for(lambda: plugin._stopping)
    broker.send("homecore/devices/stoptest/000/cmd", b'{"_hc": {"command_id": "c1"}}')
    result = "homecore/devices/stoptest/000/cmd/result"
    broker.wait_for(lambda: any(t == result for t, _ in broker.messages()))
    stopping.join(5)
    thread.join(5)
    assert [p for t, p in broker.messages() if t == result] == [
        '{"ok": false, "code": "stopping", "message": "The plugin is stopping and did '
        'not take this command", "command_id": "c1"}'
    ]


@pytest.mark.skipif(os.name != "posix", reason="SIGTERM is how Unix stops a plugin")
def test_sigterm_while_a_lock_is_held_still_says_goodbye(broker):
    """The signal handler runs on the main thread in the middle of whatever it
    was doing. Stopping from inside it waited for ever for a lock that thread
    held, here the one of the notices a heartbeat reads."""
    code = textwrap.dedent(
        f"""
        import os, signal, time
        from homecore_plugin_sdk import PluginBase

        class P(PluginBase):
            PLUGIN_ID = "plugin.stoptest"
            def on_connect(self):
                self.register_device("stoptest.a", "A", {{}})
                self.enable_management(interval_secs=3600)
                with self.notices._lock:
                    os.kill(os.getpid(), signal.SIGTERM)
                    time.sleep(0.2)
            def on_command(self, device_id, payload):
                pass

        P(broker_host="127.0.0.1", broker_port={broker.port}).run()
        """
    )
    proc = subprocess.Popen([sys.executable, "-c", code], cwd=ROOT)
    try:
        assert proc.wait(15) == 0
    finally:
        proc.kill()
    assert _offline(broker) == ["homecore/devices/stoptest/a/availability"]
