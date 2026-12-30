"""A message larger than homeCore's broker accepts is refused, not sent: the
broker would hang up on it, and paho would send it again on every connection
after. Each way out of the SDK is checked, and the ones a plugin does not
call itself send something smaller instead of failing."""
import json
import logging
import sys
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

from homecore_plugin_sdk import (
    MAX_PUBLISH_BYTES,
    Action,
    Capabilities,
    MessageTooLargeError,
    MqttLogHandler,
    PluginAlert,
    PluginNotice,
)
from homecore_plugin_sdk import limits
from tests.test_plugin import (
    ActionPlugin,
    _attach_mock_client,
    _fake_paho,
    _make_msg,
    _make_plugin,
    _manage_msg,
    _responses,
    _stream_events,
)

BIG = "x" * MAX_PUBLISH_BYTES


def _sizes(client: MagicMock) -> list[int]:
    return [limits.wire_size(c[0][0], c[0][1]) for c in client.publish.call_args_list]


def _on(client: MagicMock, suffix: str) -> list[str]:
    return [c[0][1] for c in client.publish.call_args_list if c[0][0].endswith(suffix)]


def test_the_size_is_the_packet_in_bytes_not_characters():
    topic = "t"
    room = MAX_PUBLISH_BYTES - len(topic) - 9
    assert limits.fits(topic, "x" * room)
    assert not limits.fits(topic, "x" * (room + 1))
    # Two bytes each on the wire.
    assert not limits.fits(topic, "é" * (room // 2 + 1))
    assert limits.fits(topic, b"x" * room)


def test_every_publish_a_plugin_makes_is_refused_when_too_large(caplog):
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    plugin._devices.add("t.1")
    calls = [
        lambda: plugin.publish_state("t.1", {"blob": BIG}),
        lambda: plugin.publish_state_partial("t.1", {"blob": BIG}),
        lambda: plugin.register_device("t.2", "Two", {"blob": BIG}),
        lambda: plugin.register_device_schema("t.1", {"blob": BIG}),
        lambda: plugin.publish_event("note", {"blob": BIG}),
        lambda: plugin.publish_plugin_status(BIG),
        lambda: plugin.publish_command_result("t.1", {"command_id": "c"}, False, BIG),
        lambda: plugin.set_alerts("t.1", [PluginAlert("x", BIG)]),
        lambda: plugin.set_plugin_alerts([PluginAlert("x", BIG)]),
    ]
    for call in calls:
        with caplog.at_level(logging.ERROR), pytest.raises(MessageTooLargeError):
            call()
    client.publish.assert_not_called()
    assert caplog.text.count("Not sending a message of") == len(calls)
    # It is a ValueError, as the SDK's other refusals are.
    assert issubclass(MessageTooLargeError, ValueError)


def test_alerts_too_large_to_send_are_not_held_for_the_next_connect():
    plugin = _make_plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    plugin.set_alerts("t.1", [PluginAlert("x", "fits")])
    with pytest.raises(MessageTooLargeError):
        plugin.set_alerts("t.1", [PluginAlert("x", BIG)])
    client.publish.reset_mock()
    client.on_connect(client, None, None, 0, None)
    # The list that was accepted is still the one said again.
    assert _on(client, "/alerts") == [json.dumps([{"topic": "x", "reason": "fits"}])]


def test_a_heartbeat_too_large_goes_out_without_its_notices(caplog):
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    with caplog.at_level(logging.INFO):
        plugin.notices.raise_(PluginNotice.error("big", BIG))
        plugin._publish_heartbeat()
        plugin._publish_heartbeat()
        beats = [json.loads(p) for p in _on(client, "/heartbeat")]
        assert [b["notices"] for b in beats] == [[], []]
        assert beats[0]["sdk_version"], "the rest of the heartbeat is there"
        assert caplog.text.count("Not sending a heartbeat of") == 1, "said once, not per beat"

        plugin.notices.clear("big")
        plugin.notices.raise_(PluginNotice.error("small", "fits"))
        plugin._publish_heartbeat()
    assert json.loads(_on(client, "/heartbeat")[-1])["notices"][0]["code"] == "small"
    assert caplog.text.count("fit in a message again") == 1
    assert max(_sizes(client)) <= MAX_PUBLISH_BYTES


def test_a_heartbeat_too_large_without_notices_is_skipped_not_raised(caplog):
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    plugin._management_enabled = True
    plugin.set_diagnostic("blob", BIG)
    with caplog.at_level(logging.ERROR):
        plugin._publish_heartbeat()
        # A notice changing sends a heartbeat from the caller's own thread.
        plugin.notices.raise_(PluginNotice.error("x", "y"))
    client.publish.assert_not_called()
    assert "too large even without its notices" in caplog.text


def test_capabilities_too_large_do_not_stop_the_connect(caplog):
    plugin = _make_plugin()
    client = MagicMock()
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    plugin._heartbeat_stop.set()
    with caplog.at_level(logging.ERROR):
        plugin.enable_management(
            interval_secs=3600,
            capabilities=Capabilities(actions=[Action(id="a", label=BIG)]),
        )
        client.publish.reset_mock()
        client.on_connect(client, None, None, 0, None)
    assert _on(client, "/capabilities") == []
    assert plugin.connect_called, "the plugin's own on_connect still ran"
    assert "capabilities (its actions, settings and screens) are too large" in caplog.text


class BigAnswers(ActionPlugin):
    def on_action(self, action, params, ctx=None):
        if action == "big":
            return {"blob": BIG}
        if action == "big_event":
            ctx.progress(message="before")
            ctx.complete({"blob": BIG})
            return None
        if action == "big_error":
            raise RuntimeError(BIG)
        return super().on_action(action, params, ctx)


def _big_plugin():
    plugin = BigAnswers(broker_host="127.0.0.1", broker_port=1883)
    client = _attach_mock_client(plugin)
    plugin._heartbeat_stop.set()
    plugin.enable_management(
        interval_secs=3600,
        capabilities=Capabilities(
            actions=[
                Action(id="big", label="Big"),
                Action(id="big_event", label="Big event", stream=True),
                Action(id="big_error", label="Big error", stream=True),
            ]
        ),
    )
    client.publish.reset_mock()
    return plugin, client


def _run_stream(plugin, action):
    plugin._on_message_handler(_manage_msg(action))
    for t in threading.enumerate():
        if t.name.startswith("hc-action-"):
            t.join(timeout=5)


def test_a_management_answer_too_large_becomes_an_error_answer(caplog):
    plugin, client = _big_plugin()
    with caplog.at_level(logging.ERROR):
        plugin._on_message_handler(_manage_msg("big", request_id="r-7"))
    (answer,) = _responses(client)
    assert answer["request_id"] == "r-7" and answer["status"] == "error"
    assert "more than homeCore's broker accepts" in answer["error"]
    assert max(_sizes(client)) <= MAX_PUBLISH_BYTES
    assert "answer to the management request r-7" in caplog.text


def test_a_config_file_too_large_to_read_back_is_an_error_answer(tmp_path):
    plugin, client = _big_plugin()
    config = tmp_path / "config.toml"
    config.write_text("# " + BIG)
    plugin._config_path = str(config)
    plugin._on_message_handler(_manage_msg("get_config"))
    (answer,) = _responses(client)
    assert answer["status"] == "error"


def test_a_stream_event_too_large_is_refused_and_the_stream_still_ends():
    plugin, client = _big_plugin()
    _run_stream(plugin, "big_event")
    events = _stream_events(client)
    # The oversize `complete` was never the stream's end: the error that says
    # why follows, and the retained topic is cleared.
    assert [e["stage"] for e in events] == ["progress", "error"]
    assert "more than homeCore's broker accepts" in events[-1]["message"]
    assert _on(client, "/events")[-1] == ""
    assert max(_sizes(client)) <= MAX_PUBLISH_BYTES


def test_a_stream_ctx_raises_to_its_handler_and_can_go_on():
    from homecore_plugin_sdk import StreamContext

    plugin, client = _big_plugin()
    ctx = StreamContext(plugin, "r1", "big_event")
    with pytest.raises(MessageTooLargeError):
        ctx.complete({"blob": BIG})
    ctx.complete({"blob": "small"})
    assert [e["stage"] for e in _stream_events(client)] == ["complete"]


def test_a_stream_error_too_long_is_cut_so_the_stream_ends():
    plugin, client = _big_plugin()
    _run_stream(plugin, "big_error")
    events = _stream_events(client)
    assert [e["stage"] for e in events] == ["error"]
    assert "(cut: the whole message was" in events[0]["message"]
    assert max(_sizes(client)) <= MAX_PUBLISH_BYTES


def test_a_forwarded_log_line_too_large_is_cut_not_sent_whole():
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    handler = MqttLogHandler(plugin)
    record = logging.LogRecord("plugin.x", logging.INFO, __file__, 1, "body: %s", ("é" * MAX_PUBLISH_BYTES,), None)
    handler.emit(record)
    (payload,) = _on(client, "/logs")
    line = json.loads(payload)
    assert line["message"].startswith("body: ééé")
    assert "(cut: this log line was" in line["message"]
    assert max(_sizes(client)) <= MAX_PUBLISH_BYTES


def test_forwarding_debug_lines_does_not_forward_its_own_publish_line():
    """The SDK logs each publish at debug. For a forwarded log line that
    line was itself forwarded, which logged another, without end."""
    plugin = _make_plugin()
    client = _attach_mock_client(plugin)
    handler = MqttLogHandler(plugin)
    handler.setLevel(logging.DEBUG)
    sdk_logger = logging.getLogger("homecore_plugin_sdk")
    before = sdk_logger.level
    sdk_logger.addHandler(handler)
    sdk_logger.setLevel(logging.DEBUG)
    try:
        logging.getLogger("homecore_plugin_sdk.test").info("one line")
    finally:
        sdk_logger.removeHandler(handler)
        sdk_logger.setLevel(before)
    assert len(_on(client, "/logs")) == 1


def test_the_will_is_set_before_connecting():
    plugin = _make_plugin()
    client = MagicMock()
    order = []
    client.will_set.side_effect = lambda *a, **k: order.append("will")
    client.connect.side_effect = lambda *a, **k: order.append("connect")
    with patch.dict(sys.modules, _fake_paho(client)):
        plugin.run()
    client.will_set.assert_called_once_with(
        "homecore/plugins/plugin.test/status", "offline", qos=1, retain=True
    )
    assert order == ["will", "connect"]
