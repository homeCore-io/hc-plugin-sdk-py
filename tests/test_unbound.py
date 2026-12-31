"""The connection to the broker is made without binding the socket first: a
contained plugin may not bind a port it did not ask for, port 0 included."""

import socket
import threading
import types
from unittest.mock import MagicMock

import paho.mqtt.client as mqtt
import pytest

from homecore_plugin_sdk import unbound
from tests.fake_broker import FakeBroker


@pytest.fixture(autouse=True)
def _fresh_warning():
    unbound._said = False
    yield
    unbound._said = False


@pytest.fixture
def broker(monkeypatch):
    """A broker, and from then on every bind refused, the way containment
    does. `broker.binds` is what was tried."""
    b = FakeBroker()
    b.binds = []

    def refused(self, address):
        b.binds.append(address)
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(socket.socket, "bind", refused)
    yield b
    b.close()


def _client():
    return unbound.client_class(mqtt)(mqtt.CallbackAPIVersion.VERSION2, client_id="plugin.unbound")


def test_it_connects_and_runs_its_loop_where_binding_is_refused(broker):
    client = _client()
    said = []
    client.on_connect = lambda *_: said.append("connected")
    client.connect("127.0.0.1", broker.port, keepalive=60)
    # loop_forever() is a run of loop() calls: the first makes the pair the
    # loop wakes itself with, which paho would make by listening on a port.
    loop = threading.Thread(target=client.loop_forever, daemon=True)
    loop.start()
    try:
        broker.wait_for(lambda: said == ["connected"])
        # A publish from another thread wakes the loop through that pair.
        client.publish("homecore/test", "x", qos=1).wait_for_publish(5)
        broker.wait_for(lambda: any(p.topic == "homecore/test" for p in broker.published))
    finally:
        client.disconnect()
        loop.join(5)
    assert broker.binds == []


def test_plain_paho_binds_first_which_is_what_this_avoids(broker):
    plain = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="plugin.plain")
    with pytest.raises(PermissionError):
        plain.connect("127.0.0.1", broker.port, keepalive=60)
    assert broker.binds == [("", 0)]


def test_a_source_address_someone_asked_for_is_still_bound(broker):
    client = _client()
    with pytest.raises(PermissionError):
        client.connect("127.0.0.1", broker.port, keepalive=60, bind_address="127.0.0.1")
    assert broker.binds == [("127.0.0.1", 0)]


def test_a_paho_without_the_method_is_used_as_it_is_and_said(caplog):
    class Other:
        pass

    with caplog.at_level("WARNING", logger="homecore_plugin_sdk"):
        assert unbound.client_class(types.SimpleNamespace(Client=Other)) is Other
    assert "binds a socket to port 0 first" in caplog.text


def test_a_paho_with_other_field_names_connects_its_own_way_and_says_so_once(caplog):
    made = []

    class Renamed:
        def _create_socket_connection(self):
            made.append("paho's way")
            return "socket"

    client = unbound.client_class(types.SimpleNamespace(Client=Renamed))()
    with caplog.at_level("WARNING", logger="homecore_plugin_sdk"):
        assert client._create_socket_connection() == "socket"
        assert client._create_socket_connection() == "socket"
    assert made == ["paho's way", "paho's way"]
    assert caplog.text.count("binds a socket to port 0 first") == 1


def test_a_stand_in_for_paho_is_left_alone():
    fake = MagicMock()
    assert unbound.client_class(fake) is fake.Client
