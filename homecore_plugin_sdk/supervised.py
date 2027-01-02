"""A plugin homeCore started goes when homeCore does.

Core sets ``HOMECORE_SUPERVISED`` to its own process id on every plugin it
starts. Core stopped the usual way stops its plugins first. Core killed or
crashed leaves them running, and the next core starts a second copy of each
under the same broker id; the two knock each other off the broker every few
seconds for as long as both run. So a plugin whose parent was core, and is no
longer, stops.

A plugin started any other way (by hand, by systemd, in its own container) has
no such variable and is left alone. One started by core through another
process, a launcher script that doesn't ``exec``, has a parent that isn't core,
and is left alone too, rather than stopped by mistake.

Who started it is noted as the SDK is imported. Looked at only when the
plugin first connects, which can be minutes later (finding a hub, signing in),
a core that had died meanwhile could not be told from a launcher, and the
plugin stayed beside the next core's copy.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
from collections.abc import Callable

SUPERVISED_ENV = "HOMECORE_SUPERVISED"
EVERY_S = 2.0

logger = logging.getLogger(__name__)
#: How long the plugins get to stop once core has gone, as on SIGTERM.
STOP_WITHIN_S = 1.8

_started = False
_stops: list[Callable[[], None]] = []
_lock = threading.Lock()
_started_by = os.getppid() if hasattr(os, "getppid") else 0


def _after_fork_in_child() -> None:
    """A forked child was started by the plugin, not by core."""
    global _started_by
    _started_by = os.getppid()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


def decide(var: str | None, parent: int) -> int | None:
    """Core's id when core is the parent and so worth watching, else None."""
    try:
        core = int((var or "").strip())
    except ValueError:
        return None
    return core if core == parent else None


def watch(plugin_id: str, stop: Callable[[], None] | None = None) -> None:
    """Start watching, once per process, if core is the parent. Once it has
    gone, each *stop* given is called, as on SIGTERM: what a plugin leaves safe
    then need not go through core."""
    global _started
    if os.name != "posix":
        return
    with _lock:
        if stop is not None:
            _stops.append(stop)
        if _started:
            return
        _started = True
    var = os.environ.get(SUPERVISED_ENV)
    parent = os.getppid()
    gone = decide(var, _started_by)
    if gone is not None and parent != gone:
        _stop_with_core(plugin_id, gone)
    core = decide(var, parent)
    if core is None:
        if var is not None:
            logger.info(
                "Plugin %s was started by homeCore through another process (its parent "
                "is not homeCore), so it does not stop by itself when homeCore stops",
                plugin_id,
            )
        return

    def loop() -> None:
        while True:
            time.sleep(EVERY_S)
            if os.getppid() != core:
                _stop_all()
                _stop_with_core(plugin_id, core)

    threading.Thread(target=loop, name="homecore-watch", daemon=True).start()


def _stop_all() -> None:
    """Every plugin's own stop, for no longer than it may take."""
    with _lock:
        threads = [threading.Thread(target=stop, daemon=True) for stop in _stops]
    deadline = time.monotonic() + STOP_WITHIN_S
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(max(0.0, deadline - time.monotonic()))


def _stop_with_core(plugin_id: str, core: int) -> None:
    """Exit, as core, which started this plugin, has gone."""
    msg = (
        f"homeCore (pid {core}), which started plugin {plugin_id}, has stopped; the "
        "plugin stops too, so the copy the next homeCore starts runs alone"
    )
    # Its output went to core, which is gone: writing may fail, and mustn't keep
    # the plugin from stopping.
    try:
        logger.warning(msg)
        print(msg, file=sys.stderr, flush=True)
    except Exception:
        pass
    os._exit(0)
