"""Device ids, the plugin instance that provides each, and their topics.

A device is ``<instance>.<local id>``: the instance is the plugin that
provides it, as core named it at install (``hue``, ``hue-2``, ``core``); the
local id is the plugin's own, unique within the instance. Its topics are
``homecore/devices/<instance>/<local id>/…``, so the broker can tell from the
topic alone which plugin a device belongs to.

An id without a valid instance (``hue_abc``, from before instances) keeps the
flat topics, ``homecore/devices/<device id>/…``, so existing plugins are
unaffected.

The same rules as core's ``hc-types`` ``device_id.rs``; keep them in step.
"""

from __future__ import annotations

from typing import NamedTuple

__all__ = [
    "DEVICE_TOPICS",
    "INSTANCE_MAX",
    "LOCAL_ID_MAX",
    "DeviceTopic",
    "device_id_for",
    "device_topic",
    "instance_of",
    "local_id",
    "parse_device_topic",
    "split",
    "valid_instance",
    "valid_local_id",
]

#: The longest instance name.
INSTANCE_MAX = 32
#: The longest local id.
LOCAL_ID_MAX = 64

_LOWER = frozenset("abcdefghijklmnopqrstuvwxyz")
_DIGIT = frozenset("0123456789")
_INSTANCE_CHARS = _LOWER | _DIGIT | {"-"}
_LOCAL_CHARS = _LOWER | _DIGIT | {"_", "-"}

#: What a device topic is for, after the device: everything a plugin writes
#: and the command core sends. The two-level kinds come first, so
#: :func:`parse_device_topic` matches them before their one-level prefixes.
DEVICE_TOPICS: tuple[str, ...] = (
    "state/partial",
    "cmd/result",
    "state",
    "availability",
    "schema",
    "alerts",
    "cmd",
)


def instance_of(plugin_id: str) -> str:
    """The instance a plugin id names: ``plugin.hue`` → ``hue``, ``core.glue``
    and ``core.mode`` → ``core``; anything else as it is."""
    if plugin_id.startswith("plugin."):
        return plugin_id[len("plugin.") :]
    if plugin_id == "core" or plugin_id.startswith("core."):
        return "core"
    return plugin_id


def valid_instance(name: str) -> bool:
    """An instance name: ``a-z 0-9 -``, starting with a letter, at most
    :data:`INSTANCE_MAX`."""
    return (
        0 < len(name) <= INSTANCE_MAX
        and name[0] in _LOWER
        and all(c in _INSTANCE_CHARS for c in name)
    )


def valid_local_id(local: str) -> bool:
    """A local id: ``a-z 0-9 _ -``, starting with a letter or digit, at most
    :data:`LOCAL_ID_MAX`. Safe as one topic level, in a URL path, a file name
    and a shell word as it is."""
    return (
        0 < len(local) <= LOCAL_ID_MAX
        and (local[0] in _LOWER or local[0] in _DIGIT)
        and all(c in _LOCAL_CHARS for c in local)
    )


def split(device_id: str) -> tuple[str, str] | None:
    """A device id split at its first ``.``: ``(instance, local id)``, when
    both parts are valid; otherwise ``None``."""
    instance, dot, local = device_id.partition(".")
    if not dot:
        return None
    if valid_instance(instance) and valid_local_id(local):
        return instance, local
    return None


def device_topic(device_id: str, kind: str) -> str:
    """The topic for *kind* (one of :data:`DEVICE_TOPICS`) of a device.

    A device id with an instance (``hue.x``) is in its instance's branch
    (``homecore/devices/hue/x/cmd``); an id from before instances is flat
    (``homecore/devices/hue_x/cmd``).
    """
    parts = split(device_id)
    if parts is not None:
        instance, local = parts
        return f"homecore/devices/{instance}/{local}/{kind}"
    # TRANSITION(plugin-identity): flat topic for an id without an instance;
    # remove with the flat topics.
    return f"homecore/devices/{device_id}/{kind}"


class DeviceTopic(NamedTuple):
    """A device topic read back: the device and what the topic is for."""

    #: ``hue.x`` from a branch topic; the id as written from a flat one.
    device_id: str
    #: One of :data:`DEVICE_TOPICS`.
    kind: str
    #: Whether it came in the instance's branch.
    branch: bool

    def is_transition_copy(self) -> bool:
        """The flat copy of a command core also sends to a device with an
        instance. Anything acting on a command acts on the branch one only."""
        # TRANSITION(plugin-identity): goes when core stops doubling commands
        # (sending a dotted id's command on the flat topic too).
        return not self.branch and split(self.device_id) is not None


def parse_device_topic(topic: str) -> DeviceTopic | None:
    """Read a device topic of either shape: ``(device_id, kind, branch)``.

    ``None`` for anything else, including filters (``+``, ``#``) and a branch
    whose instance or local id is not valid. The shapes can't be confused:
    what follows the device is one of :data:`DEVICE_TOPICS`, whose two-level
    ones (``state/partial``, ``cmd/result``) are matched first, and no
    one-level kind is ``partial`` or ``result``.
    """
    prefix = "homecore/devices/"
    if not topic.startswith(prefix):
        return None
    rest = topic[len(prefix) :]
    if "+" in rest or "#" in rest:
        return None
    for kind in DEVICE_TOPICS:
        if rest.endswith("/" + kind):
            middle = rest[: -len(kind) - 1]
            break
    else:
        return None
    instance, slash, local = middle.partition("/")
    if not slash:
        # TRANSITION(plugin-identity): flat shape; remove with the flat
        # topics (and `branch`).
        return DeviceTopic(middle, kind, False) if middle else None
    if valid_instance(instance) and valid_local_id(local):
        return DeviceTopic(f"{instance}.{local}", kind, True)
    return None


def local_id(*parts: str) -> str | None:
    """A local id built from parts (hub, kind, upstream id…), each made safe.

    Each part is lower-cased, anything outside ``a-z 0-9 _ -`` turned into
    ``_``, runs of ``_`` collapsed and the ends trimmed of ``_`` and ``-``;
    empty parts are skipped and the rest joined with ``_``. ``None`` when
    nothing is left or the result is longer than :data:`LOCAL_ID_MAX`: an id
    is never silently cut, which could make two devices one.

    Build it from the device's permanent upstream identity (serial, MAC,
    hub-assigned number), never a display name; add the hub when one plugin
    can serve more than one::

        local_id("Bridge 1", "light", "00:17:88")  # "bridge_1_light_00_17_88"
    """
    out: list[str] = []
    for part in parts:
        clean: list[str] = []
        for ch in part:
            for c in ch.lower():
                if not (c in _LOWER or c in _DIGIT or c == "-"):
                    c = "_"
                if not (c == "_" and clean and clean[-1] == "_"):
                    clean.append(c)
        piece = "".join(clean).strip("_-")
        if piece:
            out.append(piece)
    result = "_".join(out)
    return result if valid_local_id(result) else None


def device_id_for(plugin_id: str, local: str) -> str | None:
    """The device id for a local id of this plugin's: ``plugin.hue`` and
    ``abc`` → ``hue.abc``. ``None`` when the local id (or the instance the
    plugin id names) isn't valid."""
    instance = instance_of(plugin_id)
    if valid_instance(instance) and valid_local_id(local):
        return f"{instance}.{local}"
    return None
