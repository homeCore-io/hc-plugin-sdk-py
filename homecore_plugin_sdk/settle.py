"""What is held for the broker, made ready to be sent.

For :data:`MOMENT` everything a device says is kept as it was said, step by
step: a button press is an attribute set and cleared at once, and made one the
press is gone. What is older only counts for what it comes to, and is made one:

- **A device's states** become one with the newest value of each attribute.
  But a step in which a leak, smoke or carbon monoxide begins or ends stays
  one, however old.
- **Kept topics** (availability, schema, alerts) hold their newest message,
  and this at any age, as do a device's registration, the heartbeat and the
  plugin's learned state (whose deltas add up).
- **What a running action said** holds its newest event, and the clearing of
  its topic after that.
- **Events, command results and answers** are dropped.

The same as the Rust SDK's ``outbox/settle.rs``.
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field, replace
from typing import Any

from . import limits

#: How many seconds something is news: as long as homeCore waits, at most, for
#: a command to be confirmed. Later, a button press would run its rule now.
MOMENT = 30.0

#: Told however long ago it was, and so is its end.
ALARMS = ("water_detected", "smoke", "co_detected")

#: homeCore's own keys in a state; not attributes.
_OWN_KEYS = ("_hc", "correlation_id")

_BUTTON = re.compile(r"button_[0-9]+")

WHOLE, PARTIAL, ACTION, NEWEST = "whole", "partial", "action", "newest"
LEARNED, REGISTER, UNREGISTER, FOR_THE_MOMENT = "learned", "register", "unregister", "moment"


@dataclass
class Held:
    """A publish waiting for the next connection."""

    topic: str
    payload: bytes
    qos: int
    retain: bool
    #: Connections this was on the wire for, unacknowledged, when they failed.
    sent: int = 0
    #: When it was made (``time.monotonic``).
    made: float = field(default_factory=time.monotonic)


def kind_of(held: Held) -> str:
    topic = held.topic
    if topic.startswith("homecore/devices/"):
        if topic.endswith("/state"):
            return WHOLE
        if topic.endswith("/state/partial"):
            return PARTIAL
    own = ""
    if topic.startswith("homecore/plugins/"):
        own = topic[len("homecore/plugins/"):].partition("/")[2]
    if own.startswith("commands/") and own.endswith("/events"):
        return ACTION
    if held.retain or own == "heartbeat":
        return NEWEST
    return {"register": REGISTER, "unregister": UNREGISTER, "state/set": LEARNED}.get(
        own, FOR_THE_MOMENT
    )


def _object(payload: bytes) -> dict | None:
    try:
        value = json.loads(payload)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _names(body: dict, which: str) -> list[str]:
    """The names listed in a state's envelope (``{"_hc": {"remove": [...]}}``)."""
    hc = body.get("_hc")
    names = hc.get(which) if isinstance(hc, dict) else None
    return [n for n in names if isinstance(n, str)] if isinstance(names, list) else []


def _with_names(body: dict, which: str, names: list[str]) -> dict:
    hc = body.get("_hc")
    hc = {k: v for k, v in hc.items() if k != which} if isinstance(hc, dict) else {}
    if names:
        hc[which] = list(dict.fromkeys(names))
    out = {k: v for k, v in body.items() if k != "_hc"}
    if hc:
        out["_hc"] = hc
    return out


def _is_press(name: str, value: Any) -> bool:
    """Whether an attribute says what a button did: ``button_2: "press"``. One
    that is a number is a switch's position (Matter's latching ones), and stays
    one."""
    return bool(_BUTTON.fullmatch(name)) and isinstance(value, str)


_GONE = object()


class _Step:
    """One message of a device's state, read."""

    def __init__(self, held: Held, body: dict, old: bool) -> None:
        self.whole = kind_of(held) == WHOLE
        self.device = held.topic.removesuffix("/partial")
        self.old = old
        #: An alarm begins or ends with it.
        self.alarm = False
        self.body = body
        #: ``body`` is no longer what the message says.
        self.changed = False
        momentary = _names(body, "momentary") if old else []
        if old:
            momentary += [k for k, v in body.items() if _is_press(k, v)]
        if momentary:
            # What the plugin called momentary (a remote's ``last_press``), and
            # where a remote's button is (``button_2``), is told as what is
            # known now, which starts no rule.
            known = _names(body, "known") + momentary
            self.body = _with_names(_with_names(body, "momentary", []), "known", known)
            self.changed = True

    def says(self) -> dict[str, Any]:
        out = {k: v for k, v in self.body.items() if k not in _OWN_KEYS}
        out.update((name, _GONE) for name in _names(self.body, "remove"))
        return out

    def forget(self, later: dict[str, tuple[Any, bool]]) -> None:
        """Forget what is said again by something later, which tells it better.
        *later*: what each attribute is then, and whether by a step that is
        itself sent as it was said."""
        for key in [k for k in self.body if k not in _OWN_KEYS and k in later]:
            value, news = later[key]
            over = value is _GONE or value is None or value is False
            if self.alarm and key in ALARMS:
                continue
            if news and not over:
                # Said as it was, or what comes next would be no change.
                continue
            self.changed = True
            if self.whole and value is not _GONE:
                self.body = {**self.body, key: value}
            else:
                self.body = {k: v for k, v in self.body.items() if k != key}
        removed = _names(self.body, "remove")
        left = [n for n in removed if n not in later or later[n][1]]
        if len(left) < len(removed):
            self.body = _with_names(self.body, "remove", left)
            self.changed = True

    def says_nothing(self) -> bool:
        return self.changed and not self.whole and not self.says()


def _put(held: Held, body: dict) -> Held | None:
    """*held* saying *body*, or ``None`` when the broker would not take it."""
    payload = json.dumps(body).encode("utf-8")
    return replace(held, payload=payload) if limits.fits(held.topic, payload) else None


def _add_up(before: dict, after: dict, whole: bool) -> dict:
    """What *before* and then the partial *after* come to. Who was behind it is
    as the newest says."""
    gone = _names(after, "remove")
    total = {k: v for k, v in before.items() if k not in _OWN_KEYS and k not in gone}
    total.update(after)
    removed = [n for n in _names(before, "remove") + gone if not whole and n not in total]
    known = [n for n in _names(before, "known") if n not in after] + _names(after, "known")
    total = _with_names(total, "remove", removed)
    return _with_names(total, "known", [n for n in known if n in total])


def _steps(messages: list[Held], now: float, past: int) -> list[_Step | None]:
    steps: list[_Step | None] = []
    for held in messages:
        if kind_of(held) not in (WHOLE, PARTIAL):
            steps.append(None)
            continue
        body = _object(held.payload)
        old = now - held.made > MOMENT or past > 0
        past -= 1
        steps.append(None if body is None else _Step(held, body, old))

    # The first word on an alarm counts as a change too: what homeCore knew
    # before is not known here.
    alarms: dict[tuple[str, str], bool] = {}
    for step in filter(None, steps):
        for name in ALARMS:
            on = step.body.get(name)
            if isinstance(on, bool):
                if alarms.get((step.device, name)) is not on:
                    step.alarm = step.old
                alarms[(step.device, name)] = on

    later: dict[str, dict[str, tuple[Any, bool]]] = {}
    for step in filter(None, reversed(steps)):
        after = later.setdefault(step.device, {})
        says = step.says()
        if step.old:
            step.forget(after)
        after.update((key, (value, not step.old)) for key, value in says.items())
    return steps


def settle(messages: list[Held], now: float, past: int = 0) -> tuple[list[Held], int]:
    """What is sent of *messages* (oldest first), and how many are not as they
    were for a moment now past. The *past* oldest steps of devices are taken as
    older than they are, to make room."""
    out: list[Held | None] = []
    places: dict[str, int] = {}
    # Old steps made one so far, by device and kind: where, and what they say.
    made_one: dict[tuple[str, bool], tuple[int, dict]] = {}
    late = 0

    def drop(place: str) -> None:
        at = places.pop(place, None)
        if at is not None:
            out[at] = None

    def take_old_step(held: Held, step: _Step) -> None:
        if step.says_nothing():
            return
        if step.whole or step.alarm:
            for whole in (False, True):
                before = made_one.pop((step.device, whole), None)
                if before and step.whole:
                    # A whole state says all that the ones before it came to.
                    out[before[0]] = None
        if step.changed:
            held = _put(held, step.body) or held
        if step.alarm:
            # A step of its own: nothing later is added to it.
            out.append(held)
            return
        whole, body = step.whole, step.body
        if not whole:
            onto = (step.device, (step.device, False) not in made_one)
            before = made_one.get(onto)
            base = out[before[0]] if before else None
            if before and base:
                total = _add_up(before[1], body, onto[1])
                sent = max(base.sent, held.sent)
                one = _put(replace(base, sent=sent, made=held.made), total)
                if one:
                    out[before[0]] = None
                    held, body, whole = one, total, onto[1]
        made_one[(step.device, whole)] = (len(out), body)
        out.append(held)

    for held, step in zip(messages, _steps(messages, now, past)):
        kind = kind_of(held)
        old = now - held.made > MOMENT
        if step is not None and step.old:
            take_old_step(held, step)
            continue
        if kind == FOR_THE_MOMENT and old:
            late += 1
            continue
        if kind == NEWEST or (kind == ACTION and old and held.payload):
            # An action's topic is cleared after its last event, which still
            # has to be heard.
            drop(held.topic)
            places[held.topic] = len(out)
        elif kind == LEARNED:
            at = places.get(held.topic)
            before = _object(out[at].payload) if at is not None else None
            after = _object(held.payload)
            both = before is not None and after is not None
            total = _put(held, {**before, **after}) if both else None
            if total:
                held = replace(total, sent=max(out[at].sent, held.sent))
                drop(held.topic)
            places[held.topic] = len(out)
        elif kind in (REGISTER, UNREGISTER):
            device = (_object(held.payload) or {}).get("device_id")
            place = f"{REGISTER} {device}"
            if kind == REGISTER and place in places:
                # Before what the device says, as the first was.
                first = out[places[place]]
                out[places[place]] = replace(held, made=first.made)
                continue
            if kind == UNREGISTER:
                drop(place)
                place = f"{UNREGISTER} {device}"
                drop(place)
            if isinstance(device, str):
                places[place] = len(out)
        out.append(held)
    return [held for held in out if held is not None], late
