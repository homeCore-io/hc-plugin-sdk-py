"""Device ids, the plugin instance that provides each, and their topics.

A device is ``<instance>.<local id>``: the instance is the plugin that
provides it, as core named it at install (``hue``, ``hue-2``, ``core``); the
local id is the plugin's own, unique within the instance. Its topics are
``homecore/devices/<instance>/<local id>/…``, so the broker can tell from the
topic alone which plugin a device belongs to. An id that is not
``<instance>.<local id>`` has no topics.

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
    and ``core.mode`` → ``core``; anything else as it is. A plugin is never
    ``core``: ``plugin.core`` names no instance (it stays as it is, which is
    none), as core has it."""
    if plugin_id.startswith("plugin."):
        rest = plugin_id[len("plugin.") :]
        return plugin_id if rest == "core" else rest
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
    """The topic for *kind* (one of :data:`DEVICE_TOPICS`) of a device, in its
    instance's branch: ``hue.x`` → ``homecore/devices/hue/x/cmd``.

    :raises ValueError: for an id that is not ``<instance>.<local id>``
        (:func:`split`): such a device has no topics.
    """
    parts = split(device_id)
    if parts is None:
        raise ValueError(_not_a_device_id(device_id))
    instance, local = parts
    return f"homecore/devices/{instance}/{local}/{kind}"


def _not_a_device_id(device_id: str) -> str:
    """What to tell a plugin author about an id that is not
    ``<instance>.<local id>``."""
    return (
        f"not a device id: {device_id!r} — a device id is <instance>.<local id> "
        "(e.g. hue.abc); build it with PluginBase.device_id(local_id(...))"
    )


class DeviceTopic(NamedTuple):
    """A device topic read back: the device and what the topic is for."""

    #: The device: ``hue.x`` from ``homecore/devices/hue/x/…``.
    device_id: str
    #: One of :data:`DEVICE_TOPICS`.
    kind: str


def parse_device_topic(topic: str) -> DeviceTopic | None:
    """Read a device topic, ``homecore/devices/<instance>/<local id>/<kind>``,
    as ``(device_id, kind)``.

    ``None`` for anything else, including filters (``+``, ``#``) and an
    instance or local id that is not valid. What follows the device is one of
    :data:`DEVICE_TOPICS`; the two-level ones (``state/partial``,
    ``cmd/result``) are matched first, and no one-level kind is ``partial`` or
    ``result``, so a local id that is also a kind's name
    (``homecore/devices/hue/state/state``) still reads right.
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
    if slash and valid_instance(instance) and valid_local_id(local):
        return DeviceTopic(f"{instance}.{local}", kind)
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
