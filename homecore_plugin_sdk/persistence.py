"""Device persistence — remembering what this plugin registered last time.

When a device disappears from a plugin's authoritative source — a Hue bulb
deleted from the bridge, a Z-Wave node excluded, an entry removed from config —
its homeCore record has to go too. Otherwise it lingers forever, still shown in
the UI and still accepting commands nothing will execute.

Working out what disappeared means knowing what existed *before*, and a plugin
that has just restarted knows nothing. So the SDK mirrors every
register/unregister to a small JSON file, loads it at startup, and gives you
:meth:`~homecore_plugin_sdk.PluginBase.reconcile_devices` to diff the live set
against it.

.. code-block:: python

    def on_connect(self):
        # Once, before registering anything.
        self.enable_device_persistence(config_dir / ".published-device-ids.json")

    def after_a_successful_sync(self, live_ids):
        report = self.reconcile_devices(live_ids)
        # report.stale_unregistered — gone from the bridge, now gone from homeCore
        # report.unknown_in_live    — ids you passed but never registered

**Only reconcile after a sync you trust.** Calling it on a partial fetch will
unregister live devices behind a temporarily unreachable upstream — which looks
exactly like the bug it exists to prevent, but worse, because the devices were
fine. Track an "everything succeeded" flag across your per-source loop and pass
the live set only when it holds.

Plugins whose upstream reports irregularly — battery sensors that go quiet for
hours — should enable persistence but skip auto-reconcile. The false-positive
risk is worse than a zombie device, and an operator can clear those with
``DELETE /api/v1/plugins/{id}/devices``.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from typing import Callable
from dataclasses import dataclass, field

from .device_id import split

logger = logging.getLogger(__name__)


@dataclass
class ReconcileReport:
    """Outcome of a reconcile."""

    #: Registered before this reconcile but absent from the live set, so
    #: unregistered.
    stale_unregistered: list[str] = field(default_factory=list)
    #: In the live set but never registered. Usually empty; non-empty means the
    #: caller passed ids it never registered with the SDK. Reported for
    #: diagnosis, no action taken.
    unknown_in_live: list[str] = field(default_factory=list)
    #: Should have been unregistered and could not be. They stay in the
    #: plugin's list, so the next reconcile tries them again. Each is logged.
    failed: list[str] = field(default_factory=list)


def scoped_snapshot_path(path: str, plugin_id: str) -> str:
    """Insert ``plugin_id`` into a snapshot filename.

    ``.published-device-ids.json`` → ``.published-device-ids.plugin.hue.json``

    Real deployments keep every plugin's config in one directory, and every
    plugin derives this path the same way — so without scoping they share one
    file and unregister each other's devices.

    Idempotent: a path already carrying this plugin's id comes back unchanged,
    so repeated calls cannot keep extending the name.

    Plugin ids contain dots (``plugin.hue``) and so does the base filename, so
    this works on the whole filename rather than splitting on the extension.
    """
    head, name = os.path.split(path)
    if name.endswith(".json"):
        base = name[: -len(".json")]
        scoped = name if base.endswith(plugin_id) else f"{base}.{plugin_id}.json"
    else:
        scoped = name if name.endswith(plugin_id) else f"{name}.{plugin_id}"
    return os.path.join(head, scoped)


class DeviceTracker:
    """The set of devices this plugin has registered, optionally on disk."""

    def __init__(self, on_change: Callable[[], None] | None = None) -> None:
        self._lock = threading.Lock()
        self._ids: set[str] = set()
        self._path: str | None = None
        # One save at a time, from reading the set to moving the file.
        self._save_lock = threading.Lock()
        # Called, outside the lock, after a device joined or left the set.
        self._on_change = on_change

    def enable_persistence(self, path: str) -> None:
        """Load any previous snapshot, then mirror every change to *path*.

        A failure to load is logged loudly and never raised. It is not fatal —
        the plugin still works — but it does silently cost the ability to retire
        devices from earlier runs, so it must not pass unnoticed.
        """
        bad: list[str] = []
        try:
            with open(path, "r") as f:
                ids = json.load(f)
            if isinstance(ids, list):
                ids = [str(i) for i in ids]
                # An entry that is not `<instance>.<local id>` names no device
                # core can have: it has no topics to clear and core refuses it.
                # Said once, and the file rewritten without them.
                bad = [i for i in ids if split(i) is None]
                if bad:
                    logger.warning(
                        "The plugin's list of published devices %s holds %d entries that "
                        "are not device ids (<instance>.<local id>, as homeCore before 0.3 "
                        "wrote them); dropping them and writing the file again without: %s",
                        path,
                        len(bad),
                        ", ".join(sorted(bad)),
                    )
                with self._lock:
                    before = len(self._ids)
                    self._ids.update(i for i in ids if split(i) is not None)
                    grew = len(self._ids) != before
                if grew and self._on_change is not None:
                    self._on_change()
                logger.debug("loaded %d ids from device snapshot %s", len(ids), path)
            else:
                logger.warning(
                    "The plugin's list of published devices %s is not a JSON list, so "
                    "devices registered in earlier runs that are gone now are not removed "
                    "from homeCore. Remove such devices in homeCore by hand; the file is "
                    "written again as devices register",
                    path,
                )
        except FileNotFoundError:
            logger.debug("no device snapshot at %s yet — first run", path)
        except (OSError, ValueError) as exc:
            logger.warning(
                "Could not read the plugin's list of published devices %s (%s), so "
                "devices registered in earlier runs that are gone now are not removed "
                "from homeCore. Remove such devices in homeCore by hand",
                path,
                exc,
            )
        self._path = path
        if bad:
            self._save()

    def add(self, device_id: str) -> None:
        with self._lock:
            changed = device_id not in self._ids
            self._ids.add(device_id)
        if changed:
            self._save()
            if self._on_change is not None:
                self._on_change()

    def discard(self, device_id: str) -> None:
        with self._lock:
            changed = device_id in self._ids
            self._ids.discard(device_id)
        if changed:
            self._save()
            if self._on_change is not None:
                self._on_change()

    def snapshot(self) -> set[str]:
        with self._lock:
            return set(self._ids)

    def __contains__(self, device_id: object) -> bool:
        with self._lock:
            return device_id in self._ids

    def __len__(self) -> int:
        with self._lock:
            return len(self._ids)

    def _save(self) -> None:
        if self._path is None:
            return
        try:
            parent = os.path.dirname(self._path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            # Two threads registering at once wrote one temp file together, or
            # the one with the older list moved its file last.
            with self._save_lock:
                ordered = sorted(self.snapshot())
                # Write via a temp file in the same directory and rename, so a
                # crash mid-write cannot leave a truncated snapshot that reads
                # as "this plugin registered nothing" and retires every device
                # on next reconcile.
                tmp = f"{self._path}.tmp"
                with open(tmp, "w") as f:
                    json.dump(ordered, f, indent=2)
                os.replace(tmp, self._path)
        except OSError as exc:
            logger.warning(
                "Could not save the plugin's list of published devices to %s: %s. After a "
                "restart, devices that went away meanwhile may not be removed from homeCore",
                self._path,
                exc,
            )
