"""What is held for the broker, made ready to be sent: the same cases as the
Rust SDK's ``outbox/settle/tests.rs``."""

import json

import pytest

from homecore_plugin_sdk.limits import MAX_PUBLISH_BYTES
from homecore_plugin_sdk.settle import ALARMS, Held, settle

NOW = 100_000.0
OWN = "homecore/plugins/plugin.x/"


def partial(ago, device, body):
    return Held(f"homecore/devices/x/{device}/state/partial", _bytes(body), 1, False, 0, NOW - ago)


def whole(ago, device, body):
    return Held(f"homecore/devices/x/{device}/state", _bytes(body), 1, True, 0, NOW - ago)


def own(ago, kind, body, retain=False):
    return Held(OWN + kind, _bytes(body), 1, retain, 0, NOW - ago)


def _bytes(body):
    return body if isinstance(body, bytes) else json.dumps(body).encode()


def sent(*messages, past=0):
    """What is sent of *messages*, as the end of each topic and its JSON."""
    kept, _ = settle(list(messages), NOW, past)
    return [
        (
            h.topic.removeprefix("homecore/devices/x/").removeprefix(OWN),
            json.loads(h.payload) if h.payload else "",
        )
        for h in kept
    ]


def states(device, *bodies):
    return [(f"{device}/state/partial", body) for body in bodies]


def test_what_is_less_than_30_s_old_is_sent_as_it_was_said():
    steps = [
        {"pushed": 2}, {"pushed": None}, {"motion": True}, {"motion": False},
        {"pushed": 2}, {"pushed": None},
    ]
    assert sent(*(partial(29, "a", s) for s in steps)) == states("a", *steps)
    wholes = [{"open": True}, {"open": False}, {"open": True}]
    assert [body for _, body in sent(*(whole(29, "a", s) for s in wholes))] == wholes


@pytest.mark.parametrize("pressed, cleared", [(40, 40), (31, 29)])
def test_an_old_press_is_not_told_and_what_follows_is(pressed, cleared):
    out = sent(
        partial(pressed, "a", {"pushed": 2, "last_button": 2}),
        partial(cleared, "a", {"pushed": None}),
        partial(5, "a", {"pushed": 3}),
        partial(5, "a", {"pushed": None}),
    )
    assert all(body.get("pushed") != 2 for _, body in out), out
    assert out[-2][1] == {"pushed": 3}
    assert any(body.get("last_button") == 2 for _, body in out)


def test_a_cleared_attribute_stays_in_an_old_whole_state_cleared():
    out = sent(whole(40, "a", {"pushed": 2, "level": 5}), partial(20, "a", {"pushed": None}))
    assert out[0][1] == {"pushed": None, "level": 5}


def test_a_change_since_is_still_a_change():
    steps = [{"motion": False, "level": 1}, {"motion": True}]
    assert sent(partial(40, "a", steps[0]), partial(20, "a", steps[1])) == states("a", *steps)


def test_old_states_are_made_one():
    assert sent(
        partial(90, "a", {"on": True, "level": 3}),
        partial(80, "b", {"old": 1}),
        partial(70, "a", {"level": 4, "color": None}),
        whole(60, "b", {"whole": True, "n": 1}),
        partial(50, "b", {"n": 2, "since": 2}),
    ) == [
        ("a/state/partial", {"on": True, "level": 4, "color": None}),
        ("b/state", {"whole": True, "n": 2, "since": 2}),
    ]


@pytest.mark.parametrize("alarm", ALARMS)
@pytest.mark.parametrize("make", [partial, whole])
def test_a_leak_is_told_however_long_ago_and_so_is_its_end(alarm, make):
    steps = [
        {alarm: False, "battery": 90}, {alarm: False, "battery": 89},
        {alarm: True, "battery": 88}, {alarm: True},
        {alarm: False}, {alarm: False, "battery": 87},
    ]
    out = sent(*(make(300, "a", s) for s in steps))
    told = [body[alarm] for _, body in out if alarm in body]
    changes = [on for n, on in enumerate(told) if n == 0 or told[n - 1] is not on]
    assert changes == [False, True, False], out
    assert out[-1][1]["battery"] == 87
    assert len(told) <= 4, "the rest is made one"


def test_an_old_momentary_attribute_is_told_as_known():
    press = {"last_press": "On pressed", "level": 1, "_hc": {"momentary": ["last_press"]}}
    assert sent(partial(5, "a", press)) == states("a", press)
    assert sent(partial(40, "a", press), partial(35, "a", {"level": 2})) == states(
        "a", {"last_press": "On pressed", "level": 2, "_hc": {"known": ["last_press"]}}
    )


def test_an_old_button_press_is_told_as_known_and_a_switchs_position_as_it_is():
    """What a button did is not cleared either. A whole state keeps it, called
    known."""
    assert sent(
        partial(40, "a", {"button_2": "press", "pushed": 2, "last_button": 2}),
        partial(40, "a", {"pushed": None}),
        partial(39, "a", {"button_2": "release", "released": 2}),
        partial(39, "a", {"released": None}),
        partial(5, "a", {"button_2": "press"}),
    ) == states(
        "a",
        {
            "last_button": 2, "pushed": None, "button_2": "release", "released": None,
            "_hc": {"known": ["button_2"]},
        },
        {"button_2": "press"},
    )
    state = {"button_2": "hold", "button_3": 1, "button_up": "x", "battery_pct": 80}
    told = {**state, "_hc": {"known": ["button_2"]}}
    assert sent(whole(40, "a", state)) == [("a/state", told)]
    assert sent(whole(5, "a", state)) == [("a/state", state)]


def test_what_old_partials_remove_adds_up_and_old_ids_are_not_put_on_newer_changes():
    command = {"on": True, "correlation_id": "r", "_hc": {"command_id": "c", "remove": ["x", "y", "z"]}}
    after = {"y": 1, "_hc": {"change": {"kind": "physical"}, "remove": ["on", "w"]}}
    assert sent(partial(40, "a", command), partial(40, "a", after)) == states(
        "a", {"y": 1, "_hc": {"change": {"kind": "physical"}, "remove": ["x", "z", "on", "w"]}}
    )
    # Within homeCore's wait, a confirmation is left alone: its id is what
    # confirms the command.
    steps = [command, {"on": True, "level": 5}]
    assert sent(*(partial(29, "a", s) for s in steps)) == states("a", *steps)


def test_old_states_that_do_not_add_up_are_all_sent():
    big = "x" * (MAX_PUBLISH_BYTES * 2 // 3)
    assert len(sent(partial(40, "a", {"k": big}), partial(40, "a", {"l": big}))) == 2
    assert sent(partial(40, "a", [1]), partial(40, "a", {"n": 2})) == states("a", [1], {"n": 2})


@pytest.mark.parametrize("ago, kept", [(5, 3), (300, 2)])
def test_an_actions_last_event_is_told_however_old_and_its_topic_cleared(ago, kept):
    events = "commands/r/events"
    out = sent(
        own(ago, events, {"stage": "progress"}, True),
        own(ago, events, {"stage": "complete"}, True),
        own(ago, events, b"", True),
    )
    assert out[-2:] == [(events, {"stage": "complete"}), (events, "")]
    assert len(out) == kept


def test_the_newest_of_other_kept_topics_at_any_age():
    def available(device, word):
        return Held(f"homecore/devices/x/{device}/availability", _bytes(word), 1, True, 0, NOW - 5)

    gone = {"device_id": "x.a"}
    old, new = ({**gone, "name": name} for name in ("Old", "New"))
    assert sent(
        own(5, "register", old), available("a", "offline"), own(5, "heartbeat", 1),
        own(5, "state/set", {"key": "k", "old": 1}), own(5, "register", new),
        available("a", "online"), own(5, "heartbeat", 2), own(5, "state/set", {"old": None}),
    ) == [
        ("register", new), ("a/availability", "online"), ("heartbeat", 2),
        ("state/set", {"key": "k", "old": None}),
    ]
    assert sent(own(5, "register", old), own(5, "unregister", gone), own(5, "register", new)) == [
        ("unregister", gone), ("register", new),
    ]


def test_an_old_event_or_command_result_is_not_sent():
    def messages(ago):
        made = NOW - ago
        return [
            Held("homecore/events/device_button", b"{}", 1, False, 0, made),
            Held("homecore/devices/x/a/cmd/result", b"{}", 1, False, 0, made),
            whole(ago, "a", {}),
        ]

    assert len(sent(*messages(29))) == 3
    assert len(sent(*messages(31))) == 1


def test_the_oldest_steps_are_made_one_to_make_room():
    out = sent(*(partial(5, "a", {"n": n}) for n in range(10)), past=8)
    assert out == states("a", {"n": 7}, {"n": 8}, {"n": 9})
