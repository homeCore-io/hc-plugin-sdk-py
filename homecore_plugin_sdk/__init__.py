"""homecore_plugin_sdk — Python SDK for homeCore device plugins.

Provides :class:`PluginBase`, a base class that handles broker connection,
device registration, and state publishing.  Subclass it to implement a plugin:

.. code-block:: python

    from homecore_plugin_sdk import PluginBase

    class MyLightPlugin(PluginBase):
        PLUGIN_ID = "plugin.mylight"

        def on_connect(self):
            caps = {"on": {"type": "boolean"}, "brightness_pct": {"type": "number", "minimum": 0, "maximum": 100}}
            light = self.device_id("01")  # "mylight.01"
            self.register_device(light, "My Light", caps)
            self.publish_availability(light, True)
            self.publish_plugin_status("active")

        def on_command(self, device_id: str, payload: dict) -> None:
            print(f"Command for {device_id}: {payload}")
            self.publish_state(device_id, {"on": payload.get("on", False)})

    if __name__ == "__main__":
        MyLightPlugin().run()

Configuration
-------------
Constructor parameters override environment variables, which override defaults:

+---------------------+----------------------+------------+
| Parameter           | Env var              | Default    |
+=====================+======================+============+
| ``broker_host``     | ``HC_BROKER_HOST``   | 127.0.0.1  |
+---------------------+----------------------+------------+
| ``broker_port``     | ``HC_BROKER_PORT``   | 1883       |
+---------------------+----------------------+------------+
| ``password``        | ``HC_PLUGIN_PASSWORD``| (empty)   |
+---------------------+----------------------+------------+
"""

from __future__ import annotations

import base64
import inspect
import json
import logging
import os
import signal
import socket
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .alerts import (
    AlertAction,
    AlertActionTarget,
    AlertSeverity,
    PluginAlert,
    PluginAlertKind,
)
from .capabilities import Action, Capabilities, Concurrency, ItemOp, RequiresRole
from . import config_file as config_file
from . import connection as connection
from .connection import INSTANCE_ID, ConnectionHealth, DuplicatePluginError, instance_id
from .device_id import (
    INSTANCE_MAX,
    DeviceTopic,
    _not_a_device_id,
    device_id_for,
    device_topic,
    instance_of,
    local_id,
    parse_device_topic,
    split,
    valid_instance,
)
from .notices import NoticeLevel, PluginNotice, PluginNotices
from .persistence import DeviceTracker, ReconcileReport, scoped_snapshot_path
from . import ui as ui
from . import supervised as supervised
from . import unbound as unbound
from .ui import PluginUi, UiError, UiSlot
from .streaming import StreamContext, StreamTerminated
from .subscriptions import SubscriptionAnswers
from . import limits as limits
from .limits import MAX_PUBLISH_BYTES, MessageTooLargeError
from .unsent import HeldLines, Unsent

__all__ = [
    "PluginBase",
    "MqttLogHandler",
    "removal_patch",
    "command_id",
    "command_fields",
    "asked_by_command",
    "COMMAND_METADATA_KEYS",
    # Notices
    "PluginNotice",
    "PluginNotices",
    "NoticeLevel",
    # Alerts
    "PluginAlert",
    "PluginAlertKind",
    "AlertAction",
    "AlertActionTarget",
    "AlertSeverity",
    # The plugin's own screens
    "PluginUi",
    "UiSlot",
    "UiError",
    "ui",
    # Capability actions
    "Capabilities",
    "Action",
    "Concurrency",
    "ItemOp",
    "RequiresRole",
    # Streaming actions
    "StreamContext",
    "StreamTerminated",
    # REST access core grants the plugin
    "ApiAccess",
    # Device persistence
    "ReconcileReport",
    # The lock and write for the plugin's own config file
    "config_file",
    # Connection health
    "DuplicatePluginError",
    # Message size
    "MAX_PUBLISH_BYTES",
    "MessageTooLargeError",
    "INSTANCE_ID",
    "instance_id",
    # Device ids and their topics
    "local_id",
    "device_id_for",
    "device_topic",
    "parse_device_topic",
    "DeviceTopic",
]

#: Where core keeps the house's time zone (retained, an IANA name).
TIME_ZONE_TOPIC = "homecore/system/tz"

#: This SDK's version, reported in every heartbeat. Informational — it tells an
#: operator which SDK to rebuild against; it is not what core checks
#: compatibility on.
SDK_VERSION = "0.5.21"

# After the set of registered devices changes, a heartbeat goes out this long
# after the last change of a burst, so homeCore's count of the plugin's
# devices does not wait for the next regular beat; and no later than the
# second number after the first change, however long the changes keep coming.
# The same two numbers in the Rust, Node.js and .NET SDKs.
_DEVICE_CHANGE_QUIET_SECS = 2.0
_DEVICE_CHANGE_MAX_WAIT_SECS = 5.0

# After a reconnect a heartbeat goes out at once and again this long after: a
# broker that still held the old connection says "offline" for the plugin (its
# Last Will) while it takes the new one, which can be after the first. As the
# Rust SDK does.
_RECONNECTED_BEAT_SECS = 1.0

#: The wire protocol this SDK speaks, which is core's `hc-types` version. Core
#: compares it against its own to decide whether the two agree on the shape of
#: a device, an event, and a command.
PROTOCOL_VERSION = "0.1.5"

logger = logging.getLogger(__name__)

#: paho's reconnect delays (min, max seconds): its defaults, and the pace
#: while the broker refuses the login: 2 s doubling to a minute, as the Rust
#: SDK does. paho doubles from min itself and starts again at min after an
#: accepted CONNACK or a reconnect_delay_set.
_RECONNECT_DELAY = (1, 120)
_REFUSED_RECONNECT_DELAY = (
    connection.REFUSED_BACKOFF_START_S,
    connection.REFUSED_BACKOFF_MAX_S,
)

#: The most of an exception's message a management error reply carries.
_MAX_ERROR_DETAIL = 500

#: A handler that holds up the MQTT loop for longer than this is said.
_SLOW_HANDLER_SECS = 1.0

#: How long a plugin's own on_stop may take, as in the other SDKs: homeCore
#: kills a plugin 2 seconds after asking it to stop, and the goodbye still has
#: to go out.
_ON_STOP_LIMIT_SECS = 1.0

#: And how long the stop waits for the broker to acknowledge the goodbye
#: before it disconnects, as in the Node.js SDK.
_GOODBYE_LIMIT_SECS = 0.7

#: How much of a forwarded log line's message is kept when the whole line is
#: too large to send.
_CUT_LOG_MESSAGE_CHARS = 4000

#: paho's answer to a publish it did not take (MQTT_ERR_QUEUE_SIZE).
_PAHO_QUEUE_FULL = 15


def removal_patch(*names: str) -> dict:
    """A partial that takes attribute names out of the device's stored state:
    ``{"_hc": {"remove": [...]}}``, for :meth:`PluginBase.publish_state_partial`.

    For names a plugin no longer publishes (moved to the shared vocabulary):
    homeCore keeps a ``None`` in a partial as a null, so sending the old name
    as ``None`` would leave it there.
    """
    return {"_hc": {"remove": list(names)}}


def command_id(command: Any) -> str | None:
    """A command's own id, ``_hc.command_id``, as homeCore stamped it.

    ``None`` for a command from a homeCore older than command ids. Read it
    before handing the command to a queue, and pass it (or the command) to
    :meth:`PluginBase.publish_command_result`, so homeCore settles exactly
    this command.
    """
    if not isinstance(command, dict):
        return None
    hc = command.get("_hc")
    if not isinstance(hc, dict):
        return None
    value = hc.get("command_id")
    return value if isinstance(value, str) else None


#: The keys homeCore adds to every command for its own bookkeeping: ``_hc``
#: (who sent it, and the command's id) and ``correlation_id``. They are not
#: device attributes.
COMMAND_METADATA_KEYS: tuple[str, ...] = ("_hc", "correlation_id")


def command_fields(command: Any) -> dict[str, Any]:
    """What a command asks of the device: the payload without homeCore's own
    keys (:data:`COMMAND_METADATA_KEYS`).

    Use this, not the raw payload, when looking for keys the device cannot
    take or when passing a command on to a device; otherwise the plugin
    complains about every command. Read :func:`command_id` from the raw
    payload first. A new dict; empty for anything that is not a dict.
    """
    if not isinstance(command, dict):
        return {}
    return {k: v for k, v in command.items() if k not in COMMAND_METADATA_KEYS}


def _command_name(device_id: str, payload: bytes) -> str:
    """A command as the log names it: its device, and its action or the
    attributes it sets. Not their values, which can be a lock's code."""
    fields = command_fields(json.loads(payload))
    action = fields.get("action")
    asks = f"action {action}" if isinstance(action, str) else ", ".join(fields)
    return f"a command to device {device_id} ({asks})"


# For methods whose ``command_id`` parameter hides the function.
_command_id_of = command_id


def asked_by_command(change: dict) -> dict:
    """*change* (from :meth:`PluginBase.change_from_command`) saying who asked,
    without the command's ids: for a change that follows from a command but
    does not show that it was done, such as a lock that jams on being told to
    lock. Give it as ``change=`` to :meth:`PluginBase.publish_state_partial`.
    homeCore then says who was behind the change, and goes on waiting for the
    command."""
    return {k: v for k, v in change.items() if k != "correlation_id"}


def _shows_it_was_done(command: Any, report: Any) -> bool:
    """Whether *report* can be taken as showing that *command* was done.

    Not when it says otherwise of something the command set (``locked: False``
    after a command to lock), nor when it says nothing of any of it (a lock's
    battery level). Judged as homeCore judges a report without an id: switches
    and words must be equal, and a number only has to be there. An action names
    no attribute its report could be held against, so there the plugin is
    believed. The same rules as the Rust SDK's (``publisher.rs``).
    """
    asked = command_fields(command)
    if not asked or "action" in asked or not isinstance(report, dict):
        return True

    def said(want: Any, got: Any) -> bool:
        if isinstance(want, bool):
            return got is want
        if isinstance(want, str):
            return isinstance(got, str) and got.lower() == want.lower()
        return want is None or got is not None

    both = [(want, report[name]) for name, want in asked.items() if name in report]
    return bool(both) and all(said(want, got) for want, got in both)


def _with_command_id(patch: Any, command: Any) -> Any:
    """*patch* carrying *command*'s id in ``_hc``, so homeCore ties the state
    to that command."""
    cid = command_id(command)
    if cid is None or not isinstance(patch, dict):
        return patch
    out = dict(patch)
    hc = out.get("_hc")
    out["_hc"] = {**(hc if isinstance(hc, dict) else {}), "command_id": cid}
    return out


def _refresh_instance_id_after_fork() -> None:
    """Keep this module's INSTANCE_ID the forked child's own (connection
    refreshes its copy in a hook registered before this one)."""
    global INSTANCE_ID
    INSTANCE_ID = connection.INSTANCE_ID


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_refresh_instance_id_after_fork)


def _log_level(name: str) -> int | None:
    """A level by its name, in any case: Python's own, and the two more that
    homeCore's settings offer, ``trace`` (everything) and ``off`` (nothing)."""
    named = {"TRACE": 5, "OFF": logging.CRITICAL + 1, **logging.getLevelNamesMapping()}
    return named.get(name.upper())


def _u64(v: Any, default: int) -> int:
    """*v* when it is a whole number that is not negative, else *default* —
    what serde_json's ``as_u64`` gives the Rust SDK."""
    if isinstance(v, int) and not isinstance(v, bool) and 0 <= v < 2**64:
        return v
    return default


def _require_device_id(device_id: str) -> None:
    """Refuse an id that is not ``<instance>.<local id>``: core would refuse
    its registration, and it has no topics to publish or subscribe on."""
    if split(device_id) is None:
        raise ValueError(_not_a_device_id(device_id))


@dataclass(frozen=True)
class ApiAccess:
    """REST access homeCore granted this plugin with the ``api_access``
    management action: where its API is, the key to use, and what the key
    may do.

    The key is minted fresh on every plugin start and kept only in memory;
    it never appears in ``repr`` so it cannot leak into a log line.
    """

    #: homeCore's REST base this plugin can reach, e.g.
    #: ``http://127.0.0.1:8080/api/v1``.
    url: str
    #: Bearer key (``hc_sk_...``).
    key: str = field(repr=False)
    #: Scopes the key carries. Can be fewer than the manifest asked for.
    scopes: list[str] = field(default_factory=list)


class PluginBase(ABC):
    """Base class for homeCore plugins written in Python.

    Subclasses must set :attr:`PLUGIN_ID` and implement :meth:`on_command`.
    Call :meth:`run` to connect and enter the event loop.
    """

    #: Unique plugin identifier — override in subclass.
    PLUGIN_ID: str = "plugin.unnamed"

    def __init__(
        self,
        broker_host: str | None = None,
        broker_port: int | None = None,
        password: str | None = None,
        protocol: int | None = None,
    ) -> None:
        self.broker_host = broker_host or os.getenv("HC_BROKER_HOST", "127.0.0.1")
        self.broker_port = broker_port or int(os.getenv("HC_BROKER_PORT", "1883"))
        self.password = password or os.getenv("HC_PLUGIN_PASSWORD", "")
        #: MQTT protocol level. ``None`` means 3.1.1, which is what homeCore's
        #: broker serves on its main port. Only set this if you are pointing at
        #: the separate v5 port.
        self.protocol = protocol
        self._client: Any = None  # paho.mqtt.client.Client
        self._started_at: float = time.time()
        self._management_enabled: bool = False
        # The one heartbeat thread, however often enable_management is called.
        self._heartbeat_thread: threading.Thread | None = None
        self._heartbeat_interval: float = 60
        self._heartbeat_stop = threading.Event()
        self._config_path: str | None = None
        self._version: str | None = None
        #: Set by :meth:`from_config`, so :meth:`enable_management` can default
        #: to the same file rather than making every plugin pass it twice.
        self._bootstrap_config_path: str | None = None

        #: Conditions this plugin is currently reporting about itself. Raised
        #: and cleared by your code, republished in full on every heartbeat.
        self.notices = PluginNotices(on_change=self._on_notices_changed)

        # Devices this plugin has registered. Drives the heartbeat's
        # device_count, decides which command topics we subscribe to, and — once
        # persistence is enabled — survives a restart so reconcile_devices can
        # tell what has since disappeared.
        self._devices = DeviceTracker(on_change=self._on_devices_changed)
        # stop() has begun; and it has said everything there is to say. The
        # second is set, and read on a new connection, with _publish_lock held.
        self._stopping = False
        # Devices last said to be offline; see _say_if_brought_online.
        self._said_offline: set[str] = set()
        self._said_goodbye = False
        self._stop_lock = threading.Lock()
        # The thread paho's loop runs on, which cannot wait for the broker.
        self._loop_thread: threading.Thread | None = None
        # The heartbeat owed for a burst of device changes: its timer, when
        # the burst began and when the beat is due (time.monotonic()).
        self._device_beat_lock = threading.RLock()
        self._device_beat_timer: threading.Timer | None = None
        self._device_beat_first: float | None = None
        self._device_beat_due: float = 0.0
        # The second heartbeat after a reconnect, until it has gone.
        self._reconnected_beat_timer: threading.Timer | None = None
        # Held while a heartbeat is made and handed over, so that once
        # stop() has begun the only one that follows is the stopping one.
        # Reentrant: making one can clear a notice, which sends another.
        self._beat_lock = threading.RLock()

        # The alerts last published, by topic, so a reconnect can say them
        # again: core's broker forgets retained messages when it restarts, and
        # an alert set an hour ago must not vanish because core did.
        self._alerts: dict[str, str] = {}
        # Held from changing or reading the list until what it says is with
        # paho, so that the last message on a topic is always what is held.
        self._alerts_lock = threading.RLock()

        self._capabilities: Capabilities | None = None
        # The plugin's own screens, when it carries them: what the manifest
        # declares, and the folder the files are served from.
        self._ui: PluginUi | None = None
        self._ui_dir: str | None = None
        self._active_streams: dict[str, StreamContext] = {}
        self._streams_lock = threading.Lock()
        # REST access from core, once it has sent it (see on_api_access).
        self._api_access: ApiAccess | None = None
        self._api_access_ready = threading.Event()
        # The handler enable_log_forwarding attached.
        self._log_handler: MqttLogHandler | None = None
        # The house's time zone, from core (homecore/system/tz), once heard.
        self._time_zone: str | None = None

        # Connects, replaced connections and a refused login, for the
        # heartbeat and the connection notices.
        self._connection = ConnectionHealth(self.notices)
        # What the broker answered to each subscription, and the
        # subscription_refused notice.
        self._subscriptions = SubscriptionAnswers(self.notices)
        # Devices whose state this plugin follows (`subscribe_state`), asked
        # for again on every connect, and those already asked for on this
        # connection so a plugin calling `subscribe_state` from `on_connect`
        # doesn't ask twice.
        self._state_devices: set[str] = set()
        self._state_asked: set[str] = set()
        # Devices of its own it wants no commands for (`unsubscribe_commands`).
        self._no_commands: set[str] = set()
        # Held from changing any of these, or the list of devices, until the
        # subscription that follows is with paho: a topic dropped while a
        # reconnect asks for everything again must not be asked for after all.
        self._follow_lock = threading.RLock()
        self._dropped_commands = 0
        self._dropped_lock = threading.Lock()
        # The kinds of handler whose holding up the MQTT loop has been said.
        self._slow_said: set[str] = set()
        # Which hooks take which optional keyword, see _takes.
        self._hooks_taking: dict[str, tuple[Any, bool]] = {}
        # Free-form, plugin-specific facts for whoever is troubleshooting,
        # sent on every heartbeat. See set_diagnostic.
        self._diagnostics: dict[str, Any] = {}
        self._diagnostics_lock = threading.Lock()
        # Held while a message is handed to paho, so that on a new connection
        # what the last one failed with goes out before anything newer.
        self._publish_lock = threading.RLock()
        self._unsent = Unsent(lambda: self.PLUGIN_ID)
        self._held_lines = HeldLines()
        # Whether the last heartbeat was too large to carry its notices.
        self._heartbeat_too_large = False
        # Whether a heartbeat has been made since the broker last accepted a
        # connection; the connect callback makes one when the plugin's own
        # on_connect did not.
        self._beat_since_connect = False
        # The locks and lists the SDK keeps for itself, which it never
        # replaces: run() looks whether the plugin has (_taken_names).
        self._sdk_keeps = {
            name: value
            for name, value in vars(self).items()
            if name.startswith("_")
            and name != "_diagnostics"  # set_diagnostics replaces it
            and not isinstance(value, (type(None), bool, int, float, str))
        }

    def _taken_names(self) -> list[str]:
        """The SDK's own names a plugin's class uses for something of its own.

        A plugin that set ``self._follow_lock`` to a plain lock replaced the
        SDK's reentrant one, and a reconnect could wait for itself for ever.
        """
        mine = {n for n, v in self._sdk_keeps.items() if getattr(self, n, None) is not v}
        for cls in type(self).__mro__:
            if cls is PluginBase:
                break
            mine |= {
                n for n in vars(cls)
                if n.startswith("_") and not n.startswith("__") and n in vars(PluginBase)
                and n != "_abc_impl"  # Python's own, on every subclass
            }
        return sorted(mine)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @classmethod
    def from_config(cls, path: str | None = None, **kwargs: Any) -> "PluginBase":
        """Build a plugin from the config file homeCore hands it.

        **This is how a plugin starts in a real install.** Every homeCore
        plugin, in every language, receives its config path as ``sys.argv[1]``
        — core owns that file, seeds it with a minted broker credential, and
        the operator edits it in the UI. A plugin runtime passes it the same
        way, as the last argument of its adapter's launch template.

        Without this, every plugin author writes the same twenty lines of
        tomllib and gets to invent their own bug in it::

            if __name__ == "__main__":
                MyPlugin.from_config().run()

        The ``[homecore]`` table is what core writes:

        .. code-block:: toml

            [homecore]
            broker_host = "127.0.0.1"
            broker_port = 1883
            plugin_id   = "plugin.mylight"
            password    = "…"

        Anything else in the file is yours; read it with
        :meth:`read_own_config` rather than parsing the file twice.

        :param path: Config file. Defaults to ``sys.argv[1]``.
        :param kwargs: Passed to the constructor, and they win — an explicit
            argument is someone deliberately overriding the file.
        :raises SystemExit: with a message naming the contract, when no path
            was given and ``argv`` has none. A plugin that cannot find its
            config cannot connect, and the failure it would otherwise produce
            is a broker auth error nowhere near the cause.
        """
        import sys
        import tomllib

        if path is None:
            if len(sys.argv) < 2:
                raise SystemExit(
                    f"{cls.__name__}: no config file. homeCore passes it as argv[1] — "
                    f"run this as `python -m your.module <config.toml>`."
                )
            path = sys.argv[1]

        try:
            with open(path, "rb") as f:
                doc = tomllib.load(f)
        except FileNotFoundError:
            raise SystemExit(f"{cls.__name__}: config file not found: {path}") from None
        except tomllib.TOMLDecodeError as exc:
            raise SystemExit(f"{cls.__name__}: {path} is not valid TOML: {exc}") from None

        hc = doc.get("homecore", {})
        settings: dict[str, Any] = {}
        for key in ("broker_host", "broker_port", "password"):
            if hc.get(key) is not None:
                settings[key] = hc[key]
        settings.update(kwargs)

        plugin = cls(**settings)
        # Instance attribute, deliberately: core is the authority on a plugin's
        # id, and one process should not be able to rename the class for
        # everything else that imports it.
        if hc.get("plugin_id"):
            plugin.PLUGIN_ID = hc["plugin_id"]
        plugin._bootstrap_config_path = path
        return plugin

    def read_own_config(self) -> dict:
        """The whole config file this plugin was started with, parsed.

        For plugin-specific settings that live beside ``[homecore]``. Returns
        an empty dict when the plugin was not built by :meth:`from_config`.
        """
        import tomllib

        if not self._bootstrap_config_path:
            return {}
        with open(self._bootstrap_config_path, "rb") as f:
            return tomllib.load(f)

    def device_id(self, local: str) -> str:
        """The device id for one of this plugin's devices: its instance and
        the local id (``abc`` → ``hue.abc`` for ``plugin.hue``).

        Build the local id with :func:`~homecore_plugin_sdk.local_id` from the
        device's permanent upstream identity. A device with such an id has its
        topics in this plugin's branch (``homecore/devices/hue/abc/…``); the
        SDK builds every topic from the id, so nothing else changes.

        :raises ValueError: for a local id outside ``a-z 0-9 _ -``, not
            starting with a letter or digit, or longer than 64; or a plugin id
            that names no valid instance. The message says which.
        """
        if not valid_instance(instance_of(self.PLUGIN_ID)):
            raise ValueError(
                f"plugin id {self.PLUGIN_ID!r} names no valid instance, so its "
                "devices can have no ids (plugin.<a-z 0-9 ->, at most "
                f"{INSTANCE_MAX}, not plugin.core)"
            )
        out = device_id_for(self.PLUGIN_ID, local)
        if out is None:
            raise ValueError(
                f"not a valid local device id: {local!r} (a-z 0-9 _ -, at most 64)"
            )
        return out

    def publish_state(
        self,
        device_id: str,
        state: dict,
        *,
        change: dict | None = None,
    ) -> None:
        """Publish a full device state update (retained, QoS 1).

        :param device_id: The canonical homeCore device identifier.
        :param state: Dict of attribute names → values.
        :param change: Optional ``_hc.change`` provenance payload.
        """
        topic = device_topic(device_id, "state")
        self._say_if_brought_online(device_id)
        self._publish(
            topic,
            json.dumps(self._with_state_change_metadata(state, change)),
            qos=1,
            retain=True,
        )

    def publish_state_partial(
        self,
        device_id: str,
        patch: dict,
        *,
        change: dict | None = None,
    ) -> None:
        """Publish a partial state update (QoS 1, not retained): only the keys
        given. A ``None`` is kept as a null (a value the device can't read
        now); to take keys out, send :func:`removal_patch`.

        Use this for high-frequency sensors that send diffs rather than full state blobs.

        :param device_id: The canonical homeCore device identifier.
        :param patch: Dict of attributes to set in the current state.
        :param change: Optional ``_hc.change`` provenance payload.
        """
        topic = device_topic(device_id, "state/partial")
        self._say_if_brought_online(device_id)
        self._publish(
            topic,
            json.dumps(self._with_state_change_metadata(patch, change)),
            qos=1,
            retain=False,
        )

    def publish_state_for_command(
        self,
        device_id: str,
        state: dict,
        command_payload: dict,
        *,
        fallback_source: str | None = None,
    ) -> None:
        """Publish a full state update caused by a homeCore command.

        homeCore takes it as proof that the command was done, unless the state
        says otherwise: see :meth:`publish_state_partial_for_command`."""
        change, _ = self._change_reported(
            device_id, command_payload, state, fallback_source
        )
        self.publish_state(device_id, state, change=change)

    def publish_state_partial_for_command(
        self,
        device_id: str,
        patch: dict,
        command_payload: dict,
        *,
        fallback_source: str | None = None,
    ) -> None:
        """Publish a partial state update caused by a homeCore command:
        **this is what came of it**.

        It carries the command's id, which homeCore takes as proof that the
        command was done. So don't credit a command with everything the device
        reports in the seconds after it: a lock told to lock that reported
        ``jammed``, or only its battery, counted as locked. The id is left out
        when the patch contradicts an attribute the command sets, or has none
        of them; who asked is said all the same. For an action
        (``{"action": ...}``) that can't be told, and the plugin is believed:
        use :func:`asked_by_command` when the change doesn't show the action
        was done. A command done that shows in other attributes than it named
        needs its result: :meth:`publish_command_result`."""
        change, done = self._change_reported(
            device_id, command_payload, patch, fallback_source
        )
        self.publish_state_partial(
            device_id,
            _with_command_id(patch, command_payload) if done else patch,
            change=change,
        )

    def _change_reported(
        self, device_id: str, command: dict, report: dict, fallback_source: str | None
    ) -> tuple[dict, bool]:
        """Who asked for *command*, for a *report* that follows from it, and
        whether the report can show that it was done: the command's ids are in
        the change only then."""
        change = self.change_from_command(command, fallback_source=fallback_source)
        if _shows_it_was_done(command, report):
            return change, True
        logger.debug(
            "The state plugin %s publishes for a command to %s does not show that it was "
            "done, so it goes out without the command's id. homeCore waits for a state "
            "that does, or for the command's result",
            self.PLUGIN_ID,
            device_id,
        )
        return asked_by_command(change), False

    def register_device(
        self,
        device_id: str,
        name: str,
        capabilities: dict,
        area: str | None = None,
        *,
        manufacturer: str | None = None,
        model: str | None = None,
        sw_version: str | None = None,
        parent_device_id: str | None = None,
    ) -> None:
        """Publish a device registration message.

        :param device_id: Stable unique identifier for the device —
            ``self.device_id(local)`` for ``<instance>.<local>``. Its topics
            follow it (see :func:`~homecore_plugin_sdk.device_topic`).
        :param name: Human-readable label.
        :param capabilities: JSON Schema object describing device attributes.
        :param area: Optional room/zone assignment.
        :param manufacturer: Who made it, as its own system reports it.
        :param model: What it is.
        :param sw_version: Firmware, as the device reports it — not any
            homeCore version.
        :param parent_device_id: What this device sits behind — a bulb's
            bridge, a node's controller, one outlet of a strip. Advisory:
            nothing routes through it, and it must be a device this plugin
            also registers. Home Assistant calls this ``via_device``.
        :raises ValueError: for a *device_id* that is not
            ``<instance>.<local id>``; nothing is sent.

        The last three are the same facts a Home Assistant integration puts in
        ``DeviceInfo``, so a port carries them straight across. homeCore acts on
        none of them; they are there for the operator looking at a device that
        has stopped working and needing to know which one it is and what it is
        running.

        Keyword-only and omitted when None: a plugin learns these at different
        times — a bridge names the manufacturer at discovery and the firmware
        only after the first poll — and an absent field leaves whatever core
        already knows alone rather than blanking it.
        """
        _require_device_id(device_id)
        topic = f"homecore/plugins/{self.PLUGIN_ID}/register"
        hardware = {
            key: value
            for key, value in (
                ("manufacturer", manufacturer),
                ("model", model),
                ("sw_version", sw_version),
                ("parent_device_id", parent_device_id),
            )
            if value
        }
        payload = json.dumps(
            {
                "device_id": device_id,
                "plugin_id": self.PLUGIN_ID,
                "name": name,
                "area": area,
                "capabilities": capabilities,
                **hardware,
            }
        )
        self._publish(topic, payload, qos=1)
        self._track_device(device_id)

    def register_device_typed(
        self,
        device_id: str,
        name: str,
        device_type: str,
        area: str | None = None,
    ) -> None:
        """Register a device by type name.

        Instead of supplying a full capability schema, provide a ``device_type``
        string that homeCore resolves against its built-in device-type catalog.
        This is the recommended path for well-known device categories.

        Example device types: ``"light"``, ``"switch"``, ``"motion_sensor"``,
        ``"contact_sensor"``, ``"temperature_sensor"``, ``"power_monitor"``,
        ``"cover"``, ``"lock"``, ``"climate"``, ``"virtual_switch"``, …

        :param device_id: Stable unique identifier for the device —
            ``self.device_id(local)`` for ``<instance>.<local>``. Its topics
            follow it (see :func:`~homecore_plugin_sdk.device_topic`).
        :param name: Human-readable label.
        :param device_type: Type name from the device-type catalog.
        :param area: Optional room/zone assignment.
        :raises ValueError: as for :meth:`register_device`.
        """
        _require_device_id(device_id)
        topic = f"homecore/plugins/{self.PLUGIN_ID}/register"
        msg: dict[str, Any] = {
            "device_id": device_id,
            "plugin_id": self.PLUGIN_ID,
            "name": name,
            "area": area,
            "device_type": device_type,
        }
        self._publish(topic, json.dumps(msg), qos=1)
        self._track_device(device_id)

    def unregister_device(self, device_id: str) -> None:
        """Retire a device from homeCore.

        Clears retained alerts/state/availability/schema topics and then
        publishes a plugin-scoped unregister message so homeCore deletes the
        stored device.
        """
        alerts_topic = device_topic(device_id, "alerts")
        with self._alerts_lock:
            # Or they would be said again at every connect, of a device that
            # is gone.
            self._alerts.pop(alerts_topic, None)
            self._publish(alerts_topic, "", qos=1, retain=True)
        for kind in ("state", "availability", "schema"):
            self._publish(device_topic(device_id, kind), "", qos=1, retain=True)
        topic = f"homecore/plugins/{self.PLUGIN_ID}/unregister"
        payload = json.dumps({"device_id": device_id})
        self._publish(topic, payload, qos=1)
        if self._client is None:
            # Said by _publish. Nothing has gone out, so the device stays in
            # the list for the next try.
            return
        self._said_offline.discard(device_id)
        with self._follow_lock:
            self._devices.discard(device_id)
            self._no_commands.discard(device_id)
            self._unsubscribe(device_topic(device_id, "cmd"))

    def publish_availability(self, device_id: str, available: bool) -> None:
        """Publish an availability heartbeat (retained, QoS 1).

        homeCore takes any state published for a device as a sign of life, and
        shows the device online from then on. So a device that is to read
        offline with new values gets its state first and its offline after it.

        :param device_id: The target device.
        :param available: ``True`` for ``"online"``, ``False`` for ``"offline"``.
        """
        topic = device_topic(device_id, "availability")
        if available:
            self._said_offline.discard(device_id)
        else:
            self._said_offline.add(device_id)
        self._publish(topic, "online" if available else "offline", qos=1, retain=True)

    def set_alerts(self, device_id: str, alerts: list[PluginAlert]) -> None:
        """Say which of the plugin's alerts are true of a device now — the
        whole list; an empty one clears them.

        Each names a kind declared in :attr:`Capabilities.alert_kinds`;
        homeCore decides whether it is shown and where it is sent. Retained,
        and said again on every reconnect, so set it when something changes,
        not on a timer.
        """
        self._publish_alerts(device_topic(device_id, "alerts"), alerts)

    def set_plugin_alerts(self, alerts: list[PluginAlert]) -> None:
        """The same as :meth:`set_alerts` for the plugin's alerts about itself
        — a login that expired, a bridge that needs its button pressed."""
        self._publish_alerts(f"homecore/plugins/{self.PLUGIN_ID}/alerts", alerts)

    def _publish_alerts(self, topic: str, alerts: list[PluginAlert]) -> None:
        payload = json.dumps([a.to_dict() for a in alerts])
        # Before the list is held: one too large to send must not be tried
        # again on every connect.
        limits.check_fits(topic, payload)
        with self._alerts_lock:
            if alerts:
                self._alerts[topic] = payload
            else:
                self._alerts.pop(topic, None)
            self._publish(topic, payload, qos=1, retain=True)

    def _republish_alerts(self) -> None:
        """Say the held alerts again: a restarted core's broker has forgotten
        them. Each is looked at as its turn comes: one cleared since is left
        alone."""
        with self._alerts_lock:
            topics = list(self._alerts)
        for topic in topics:
            with self._alerts_lock:
                payload = self._alerts.get(topic)
                if payload is None:
                    continue
                try:
                    self._publish(topic, payload, qos=1, retain=True)
                except MessageTooLargeError:
                    # Said by _publish, with the topic and the sizes. Cannot
                    # happen for a list set_alerts accepted; the connect goes on.
                    continue

    def publish_plugin_status(self, status: str) -> None:
        """Publish plugin status to ``homecore/plugins/{plugin_id}/status`` (retained).

        :param status: One of ``"active"``, ``"degraded"``, ``"offline"``.
        """
        topic = f"homecore/plugins/{self.PLUGIN_ID}/status"
        self._publish(topic, status, qos=1, retain=True)

    def publish_command_result(
        self,
        device_id: str,
        ok: bool,
        code: str | None = None,
        message: str | None = None,
        *,
        command: dict | None = None,
        command_id: str | None = None,
    ) -> None:
        """Say how a command to *device_id* went, once you have acted on it.

        Publishes ``{"ok", "code"?, "message"?, "command_id"?}`` to
        the device's ``cmd/result`` topic (QoS 1, not retained).
        Pass the *command* answered (or its *command_id*, read with
        :func:`command_id` before queuing it): homeCore then settles exactly
        that command, and ignores an answer for one it no longer waits on.
        Without either, homeCore settles the oldest command to the device it
        still waits on, which a late answer can get wrong.
        ``ok=False`` marks the command failed, with *message* shown to the
        operator; ``ok=True`` confirms it even when the device's state did not
        change. Optional — a state update after the command also confirms it.

        :param code: Short machine-readable reason, e.g. ``"unreachable"``.
        :param message: Plain-language explanation for the operator.
        :param command: The command payload answered.
        :param command_id: The answered command's id, if *command* is gone.
        """
        result: dict[str, Any] = {"ok": bool(ok)}
        if code is not None:
            result["code"] = code
        if message is not None:
            result["message"] = message
        cid = command_id if command_id is not None else _command_id_of(command)
        if cid is not None:
            result["command_id"] = cid
        self._publish(
            device_topic(device_id, "cmd/result"),
            json.dumps(result),
            qos=1,
            retain=False,
        )

    def dropped_command(self) -> int:
        """Count a command this plugin received but could not queue or handle.

        Call it wherever a command is thrown away — a full queue, a device
        that isn't ready — so the heartbeat's ``dropped_commands`` tells the
        operator commands are being lost. The SDK calls it itself when
        :meth:`on_command` raises. Returns the new total.
        """
        with self._dropped_lock:
            self._dropped_commands += 1
            return self._dropped_commands

    @property
    def dropped_commands(self) -> int:
        """Commands dropped since the process started."""
        with self._dropped_lock:
            return self._dropped_commands

    @property
    def connects(self) -> int:
        """Accepted broker connections since the process started (1 = never
        reconnected)."""
        return self._connection.connects

    @property
    def replaced(self) -> int:
        """Connections that ended within 5 s of being accepted — most likely
        knocked off by another client using this plugin's id."""
        return self._connection.replaced

    def set_diagnostic(self, key: str, value: Any) -> None:
        """Set one entry of the heartbeat's ``diagnostics`` (``None`` removes it).

        Free-form, plugin-specific facts that help someone troubleshoot from a
        distance: when the plugin last heard from its hub, whether its event
        stream is up. homeCore passes them through unchanged and shows them on
        the plugin's page. Values must be JSON-serialisable. They go out with
        the next heartbeat.
        """
        with self._diagnostics_lock:
            if value is None:
                self._diagnostics.pop(key, None)
            else:
                self._diagnostics[key] = value

    def set_diagnostics(self, diagnostics: dict[str, Any]) -> None:
        """Replace the whole ``diagnostics`` object."""
        with self._diagnostics_lock:
            self._diagnostics = dict(diagnostics)

    @property
    def diagnostics(self) -> dict[str, Any]:
        """A copy of what the next heartbeat will carry as ``diagnostics``."""
        with self._diagnostics_lock:
            return dict(self._diagnostics)

    def register_device_full(
        self,
        device_id: str,
        name: str,
        device_type: str | None = None,
        area: str | None = None,
        capabilities: dict | None = None,
    ) -> None:
        """Register a device with all optional fields.

        Combines the functionality of :meth:`register_device` and
        :meth:`register_device_typed` into one call with every field optional.

        :param device_id: Stable unique identifier for the device —
            ``self.device_id(local)`` for ``<instance>.<local>``. Its topics
            follow it (see :func:`~homecore_plugin_sdk.device_topic`).
        :param name: Human-readable label.
        :param device_type: Optional type name from the device-type catalog.
        :param area: Optional room/zone assignment.
        :param capabilities: Optional JSON Schema object describing device attributes.
        :raises ValueError: as for :meth:`register_device`.
        """
        _require_device_id(device_id)
        topic = f"homecore/plugins/{self.PLUGIN_ID}/register"
        msg: dict[str, Any] = {
            "device_id": device_id,
            "plugin_id": self.PLUGIN_ID,
            "name": name,
        }
        if device_type is not None:
            msg["device_type"] = device_type
        if area is not None:
            msg["area"] = area
        if capabilities is not None:
            msg["capabilities"] = capabilities
        self._publish(topic, json.dumps(msg), qos=1)
        self._track_device(device_id)

    def register_device_schema(self, device_id: str, schema: dict) -> None:
        """Publish a device capability schema (retained, QoS 1).

        :param device_id: The target device.
        :param schema: Dict describing the device's capability schema.
        """
        topic = device_topic(device_id, "schema")
        self._publish(topic, json.dumps(schema), qos=1, retain=True)

    def subscribe_commands(self, device_id: str) -> None:
        """Receive commands for one device.

        Every ``register_device*`` call does this for you, so you rarely need
        it. Reach for it only when homeCore knows about a device this plugin
        did not register.

        :raises ValueError: for a *device_id* that is not
            ``<instance>.<local id>``.
        """
        _require_device_id(device_id)
        self._track_device(device_id)

    def unsubscribe_commands(self, device_id: str) -> None:
        """Stop receiving commands for one device, until
        :meth:`subscribe_commands` or a ``register_device*`` call for it."""
        topic = device_topic(device_id, "cmd")
        with self._follow_lock:
            if device_id in self._devices:
                self._no_commands.add(device_id)
            self._unsubscribe(topic)

    def enable_device_persistence(self, path: str) -> None:
        """Remember across restarts which devices this plugin registered.

        Call once at startup, before registering anything. The plugin id is
        inserted into the filename, so plugins sharing a config directory cannot
        share a snapshot and retire each other's devices.

        Without this, :meth:`reconcile_devices` can only see devices registered
        in the *current* process, so anything dropped while the plugin was down
        lingers in homeCore forever.

        :param path: Typically ``<config_dir>/.published-device-ids.json``.
        """
        self._devices.enable_persistence(scoped_snapshot_path(path, self.PLUGIN_ID))

    def _say_if_brought_online(self, device_id: str) -> None:
        """A state is published for a device this plugin last called offline.
        Once for each time it went offline."""
        if device_id not in self._said_offline:
            return
        self._said_offline.discard(device_id)
        logger.debug(
            "Plugin %s publishes a state for %s, which it last said is offline: homeCore "
            "shows it online from here on, though the broker still keeps its offline. "
            "Publish its availability after the state, whichever it is",
            self.PLUGIN_ID,
            device_id,
        )

    def reconcile_devices(self, live: set[str]) -> ReconcileReport:
        """Unregister every device this plugin knows about that is not in *live*.

        The "set what is live this cycle, let the SDK clean up the rest"
        workflow. Combined with :meth:`enable_device_persistence` it also
        retires devices registered in earlier runs.

        **Only call this after a sync you trust.** On a partial fetch it will
        unregister live devices behind a temporarily unreachable upstream. Track
        an "everything succeeded" flag across your per-source loop and pass the
        live set only when it holds.

        Ids in *live* that were never registered are reported in
        ``unknown_in_live`` and otherwise ignored — register them first if you
        meant to keep them. What could not be removed is in ``failed``, and is
        tried again by the next call.
        """
        known = self._devices.snapshot()
        stale = sorted(known - live)
        unknown = sorted(live - known)

        unregistered: list[str] = []
        failed: list[str] = []
        for device_id in stale:
            try:
                self.unregister_device(device_id)
                if device_id in self._devices:
                    raise RuntimeError("the plugin has not connected yet")
                unregistered.append(device_id)
                logger.info(
                    "Plugin %s removed device %s from homeCore: it was registered before "
                    "but its system no longer reports it",
                    self.PLUGIN_ID,
                    device_id,
                )
            except Exception as exc:  # noqa: BLE001 - one failure must not stop the rest
                failed.append(device_id)
                logger.warning(
                    "Plugin %s could not remove device %s from homeCore, though its system "
                    "no longer reports it: %s. It stays in the plugin's list and is tried "
                    "again at the next check",
                    self.PLUGIN_ID,
                    device_id,
                    exc,
                )

        if unknown:
            logger.debug(
                "reconcile_devices saw %d live ids not registered with the SDK; "
                "register them first if they should be kept",
                len(unknown),
            )
        return ReconcileReport(
            stale_unregistered=unregistered, unknown_in_live=unknown, failed=failed
        )

    def subscribe_state(self, device_id: str) -> None:
        """Receive *state* updates for a device this plugin does not own.

        For cross-device consumers — a thermostat that reads sensors belonging
        to other plugins. Whole states arrive on :meth:`on_state`, and the
        partial updates most plugins send between them on
        :meth:`on_state_partial`.

        The broker ACL has to allow it: such a plugin needs
        ``allow_sub = ["homecore/devices/+/+/state"]``, which is broader than
        a typical plugin's.

        :raises ValueError: for a *device_id* that is not
            ``<instance>.<local id>``.

        Kept until :meth:`unsubscribe_state`: the SDK asks for it again on
        every connect, so it can be called once, at any time, even before
        :meth:`run`.
        """
        _require_device_id(device_id)
        with self._follow_lock:
            self._state_devices.add(device_id)
            self._ask_for_state(device_id)

    def unsubscribe_state(self, device_id: str) -> None:
        topics = [device_topic(device_id, "state"), device_topic(device_id, "state/partial")]
        with self._follow_lock:
            self._state_devices.discard(device_id)
            self._state_asked.discard(device_id)
            for topic in topics:
                self._unsubscribe(topic)

    def _ask_for_state(self, device_id: str) -> None:
        """Subscribe to a followed device's state, once per connection. Holds
        ``_follow_lock``."""
        if device_id in self._state_asked:
            return
        self._state_asked.add(device_id)
        self._subscribe(device_topic(device_id, "state"))
        self._subscribe(device_topic(device_id, "state/partial"))

    def publish_event(self, event_type: str, payload: dict) -> None:
        """Publish a structured event (QoS 1, not retained).

        :param event_type: The event type key (used as topic suffix).
        :param payload: Event payload dict, serialized as JSON.
        """
        topic = f"homecore/events/{event_type}"
        self._publish(topic, json.dumps(payload), qos=1, retain=False)

    def enable_management(
        self,
        interval_secs: int = 60,
        version: str | None = None,
        config_path: str | None = None,
        capabilities: Capabilities | None = None,
    ) -> None:
        """Let homeCore supervise this plugin.

        Turns on the heartbeat, the remote management commands (ping, read and
        write config, change log level), and — if you pass *capabilities* — the
        action manifest that becomes buttons in the UI.

        Without this a plugin still runs, but homeCore cannot see it properly:
        no heartbeat means it shows as offline, and none of its actions or
        notices reach the operator.

        Call it from :meth:`on_connect`.

        :param interval_secs: Seconds between heartbeats. 60 is the norm; core
            marks a plugin offline after 90 seconds of silence.
        :param version: Your plugin's version, shown in the UI.
        :param config_path: Config file to serve for get_config/set_config. In
            a normal install this is ``sys.argv[1]`` — homeCore owns the file
            and hands you the path.
        :param capabilities: Your action manifest. See :class:`Capabilities`.
        """
        self._management_enabled = True
        self._version = version
        # Built by from_config? Then the file it read is the file core owns,
        # and making every plugin name it a second time is one more chance to
        # name a different one.
        self._config_path = config_path or self._bootstrap_config_path
        if capabilities is not None:
            capabilities.plugin_id = self.PLUGIN_ID
            self._capabilities = capabilities

        self._subscribe(f"homecore/plugins/{self.PLUGIN_ID}/manage/cmd")
        self._publish_capabilities()

        # on_connect runs again after every reconnect, and this is called from
        # there: keep the one heartbeat thread and beat now, rather than
        # starting another thread per reconnect.
        self._heartbeat_interval = interval_secs
        thread = self._heartbeat_thread
        if thread is not None and thread.is_alive():
            self._publish_heartbeat()
            return
        # The new thread beats at once.
        self._beat_since_connect = True
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, daemon=True, name=f"{self.PLUGIN_ID}-heartbeat"
        )
        self._heartbeat_thread.start()

    def _heartbeat_loop(self) -> None:
        """Beat now, then every ``_heartbeat_interval`` seconds until stop()."""
        while not self._heartbeat_stop.is_set():
            self._beat()
            self._heartbeat_stop.wait(self._heartbeat_interval)

    def _beat(self) -> None:
        """Send a heartbeat where a failure has nobody to be raised to. Raised
        on the heartbeat thread it ended the thread: a plugin that ran on, and
        that homeCore counted as stopped."""
        try:
            self._publish_heartbeat()
        except Exception:  # noqa: BLE001 - see above
            logger.exception(
                "Plugin %s could not send a heartbeat. The next is tried in at most %s s; "
                "homeCore counts the plugin stopped if they keep failing",
                self.PLUGIN_ID,
                self._heartbeat_interval,
            )

    def _beat_again_soon(self) -> None:
        """Send the second heartbeat of a reconnect, see
        ``_RECONNECTED_BEAT_SECS``."""

        def due() -> None:
            # Gone again: the next connection sends its own.
            if self._client.is_connected():
                self._beat()

        timer = threading.Timer(_RECONNECTED_BEAT_SECS, due)
        timer.daemon = True
        timer.name = f"{self.PLUGIN_ID}-reconnected-heartbeat"
        previous, self._reconnected_beat_timer = self._reconnected_beat_timer, timer
        if previous is not None:
            previous.cancel()
        timer.start()

    def with_ui_dir(self, directory: str, version: str) -> "PluginBase":
        """Carry and serve the plugin's own screens: the built UI folder
        *directory* (its ``manifest.json`` says where each component goes).

        They are declared on the manifest under *version* — the plugin's — with
        a hash of the files as their ``build``, and served from *directory*
        when homeCore asks; homeCore passes them through to the app and keeps
        none.

        A folder that isn't there, or offers nothing, is said in the log and
        skipped — the app then shows its generic screens. Call it before
        :meth:`enable_management`; returns the plugin, so it chains::

            d = ui.find_dir(__file__)
            if d:
                self.with_ui_dir(d, __version__)
        """
        try:
            loaded = ui.load(directory, version)
        except UiError as exc:
            logger.warning(
                "No plugin UI offered by plugin %s: its UI folder %s could not be used "
                "(%s). The app shows its generic screens for this plugin",
                self.PLUGIN_ID,
                directory,
                exc,
            )
            return self
        logger.info(
            "Plugin %s offers its own screens to the app from %s (build %s)",
            self.PLUGIN_ID,
            directory,
            loaded.build,
        )
        self._ui = loaded
        self._ui_dir = directory
        if self._management_enabled:
            self._publish_capabilities()
        return self

    def _on_notices_changed(self) -> None:
        """Push a heartbeat as soon as the notice set changes.

        Notices ride on the heartbeat, so without this a condition raised just
        after startup would not reach the UI until the next beat — up to
        `interval_secs` of the operator looking at a plugin that seems fine.
        """
        if self._management_enabled and self._client is not None:
            self._beat()

    def _on_devices_changed(self) -> None:
        """A device joined or left the set: owe homeCore a heartbeat soon.

        The device count rides on the heartbeat, so without this homeCore
        works from the old count until the next regular beat, up to
        `interval_secs` later. One beat per burst: 2 s after the last change,
        5 s after the first at the latest.
        """
        # Not before management is on (enable_management beats at once, with
        # the count as it is then), and not once the plugin is stopping.
        if not self._management_enabled or self._client is None or self._stopping:
            return
        now = time.monotonic()
        with self._device_beat_lock:
            if self._device_beat_first is None:
                self._device_beat_first = now
            self._device_beat_due = min(
                now + _DEVICE_CHANGE_QUIET_SECS,
                self._device_beat_first + _DEVICE_CHANGE_MAX_WAIT_SECS,
            )
            # One timer per burst; when it fires early it waits again.
            if self._device_beat_timer is None:
                self._arm_device_beat(self._device_beat_due - now)

    def _arm_device_beat(self, delay: float) -> None:
        """Start the timer for the owed heartbeat. Holds ``_device_beat_lock``."""
        timer = threading.Timer(max(delay, 0.0), self._device_beat_due_now)
        # Never the thread that keeps a stopped plugin's process alive.
        timer.daemon = True
        timer.name = f"{self.PLUGIN_ID}-device-heartbeat"
        self._device_beat_timer = timer
        timer.start()

    def _device_beat_due_now(self) -> None:
        """The timer fired: send the owed heartbeat, or wait on if more
        changes came since it was set."""
        with self._device_beat_lock:
            self._device_beat_timer = None
            if self._stopping or self._device_beat_first is None:
                return
            remaining = self._device_beat_due - time.monotonic()
            if remaining > 0:
                self._arm_device_beat(remaining)
                return
            self._device_beat_first = None
            client = self._client
            if client is None or not client.is_connected():
                # The connect callback sends a heartbeat on the next
                # connection, with the count as it is then.
                logger.debug(
                    "Plugin %s's device set changed while it had no connection to "
                    "homeCore's broker; the heartbeat sent on the next connection "
                    "carries the new count",
                    self.PLUGIN_ID,
                )
                return
            # Sent inside the lock, so stop() either waits for it or stops it:
            # never a heartbeat after the plugin said it is offline.
            try:
                self._publish_heartbeat()
            except Exception:  # noqa: BLE001 - a timer thread has nobody to raise to
                logger.exception(
                    "Plugin %s could not send the heartbeat that follows a change to "
                    "its devices; homeCore keeps the old device count until the next "
                    "regular heartbeat, in at most %s s",
                    self.PLUGIN_ID,
                    self._heartbeat_interval,
                )

    def _cancel_device_beat(self) -> None:
        """Drop the owed heartbeats, if any. Called when the plugin stops."""
        with self._device_beat_lock:
            timer = self._device_beat_timer
            self._device_beat_timer = None
            self._device_beat_first = None
            if timer is not None:
                timer.cancel()
        if self._reconnected_beat_timer is not None:
            self._reconnected_beat_timer.cancel()

    def _publish_stopping_heartbeat(self) -> None:
        """The last heartbeat, saying this copy is stopping, sent before it
        marks its devices and itself offline. homeCore forgets the copy at
        once and, with another copy of the plugin still running, leaves the
        plugin and its devices as they are.
        Never raises and never waits: the stop goes on without it."""
        if not self._management_enabled:
            return  # no heartbeats from this plugin, so none to end them
        client = self._client
        if client is None or not client.is_connected():
            logger.info(
                "Plugin %s did not send its last heartbeat, the one that says it is "
                "stopping: it has no connection to homeCore's broker. It stops anyway",
                self.PLUGIN_ID,
            )
            return
        try:
            self._publish_heartbeat(stopping=True)
        except Exception:  # noqa: BLE001 - stopping must not fail on this
            logger.exception(
                "Plugin %s could not send its last heartbeat, the one that says it is "
                "stopping. It stops anyway; homeCore takes the offline that follows as "
                "the whole plugin stopping",
                self.PLUGIN_ID,
            )

    def _publish_heartbeat(self, stopping: bool = False) -> None:
        with self._beat_lock:
            # Once stop() has begun, only the stopping heartbeat goes out: one
            # after the plugin's goodbye would say it is running again.
            if self._stopping and not stopping:
                return
            self._make_heartbeat(stopping)

    def _make_heartbeat(self, stopping: bool) -> None:
        self._beat_since_connect = True
        # Let a quiet spell clear connection_replaced before it is reported.
        self._connection.tick()
        device_count = len(self._devices)
        hb = {
            "timestamp": self._iso_now(),
            "version": self._version,
            "sdk_version": SDK_VERSION,
            "protocol_version": PROTOCOL_VERSION,
            "uptime_secs": round(time.time() - self._started_at),
            "device_count": device_count,
            # The full current set every beat. Core replaces rather than
            # merges, so a cleared condition disappears on its own and there is
            # nothing to expire.
            "notices": self.notices.to_wire(),
            # Who this is, so two copies of one plugin can be told apart.
            "instance_id": instance_id(),
            "pid": os.getpid(),
            "connects": self._connection.connects,
            "replaced": self._connection.replaced,
            "dropped_commands": self.dropped_commands,
        }
        # Left out when there is nothing to say, as the Rust SDK does.
        diagnostics = self.diagnostics
        if diagnostics:
            hb["diagnostics"] = diagnostics
        # Only in the last heartbeat of a plugin that is stopping.
        if stopping:
            hb["stopping"] = True
        topic = f"homecore/plugins/{self.PLUGIN_ID}/heartbeat"
        try:
            payload = json.dumps(hb)
        except (TypeError, ValueError, RuntimeError) as exc:
            # Only the diagnostics can be anything: a value JSON has no form
            # for, or one the plugin was changing.
            logger.error(
                "Plugin %s's diagnostics could not be written as JSON (%s), so this "
                "heartbeat goes without them. Set only strings, numbers, booleans, lists "
                "and dicts with set_diagnostic, and do not change one that has been set",
                self.PLUGIN_ID,
                exc,
            )
            hb.pop("diagnostics", None)
            payload = json.dumps(hb)
        if not self._heartbeat_fits(topic, payload):
            # Without its notices, so homeCore still hears the plugin is
            # alive: no heartbeat at all reads as a dead plugin.
            hb["notices"] = []
            payload = json.dumps(hb)
        try:
            self._publish(topic, payload, qos=1, retain=False)
        except MessageTooLargeError:
            # Said by _publish. Only the diagnostics can make a heartbeat
            # without notices this large; this runs on the heartbeat thread
            # and from notices.raise_, neither of which may fail on it.
            logger.error(
                "Plugin %s's heartbeat is too large even without its notices, so it was "
                "not sent; homeCore counts the plugin stopped if they keep failing. Its "
                "diagnostics (set_diagnostic) are what make it this large; set less",
                self.PLUGIN_ID,
            )

    def _heartbeat_fits(self, topic: str, payload: str) -> bool:
        """Whether a heartbeat fits in a message. It carries every notice the
        plugin has raised, so enough long ones make it too large. Said once
        when it stops fitting and once when it fits again, not at every
        beat."""
        size = limits.wire_size(topic, payload)
        fits = size <= MAX_PUBLISH_BYTES
        if not fits and not self._heartbeat_too_large:
            logger.error(
                "Not sending a heartbeat of %d bytes on %s: homeCore's broker accepts at "
                "most %d, and a larger one would cost the connection. The plugin's notices "
                "are what make it this large; heartbeats go out without them, so homeCore "
                "shows none of this plugin's notices, until they fit again",
                size,
                topic,
                MAX_PUBLISH_BYTES,
            )
        elif fits and self._heartbeat_too_large:
            logger.info(
                "Heartbeats on %s fit in a message again (%d bytes) and carry the "
                "plugin's notices as before",
                topic,
                size,
            )
        self._heartbeat_too_large = not fits
        return fits

    def _publish_capabilities(self) -> None:
        """Publish the action manifest, retained.

        Retained because homeCore may start, or restart, after this plugin —
        without it a late-joining core would never learn the plugin has actions
        until the plugin happened to reconnect.
        """
        # A plugin with screens but no actions still needs the manifest: the
        # `ui` rides on it.
        if self._capabilities is None and self._ui is None:
            return
        caps = self._capabilities if self._capabilities is not None else Capabilities()
        caps.plugin_id = self.PLUGIN_ID
        manifest = caps.to_dict()
        if self._ui is not None:
            manifest["ui"] = self._ui.to_dict()
        topic = f"homecore/plugins/{self.PLUGIN_ID}/capabilities"
        try:
            self._publish(topic, json.dumps(manifest), qos=1, retain=True)
        except MessageTooLargeError:
            # Sending it would cost the connection, on every connect. This
            # runs as the plugin connects, which must go on without it.
            logger.error(
                "Plugin %s's capabilities (its actions, settings and screens) are too "
                "large to send on %s, so homeCore keeps the ones it had, if any, and "
                "shows none of the changes. Declare less in the manifest; it is tried "
                "again on the next connect",
                self.PLUGIN_ID,
                topic,
            )

    @property
    def api_access(self) -> ApiAccess | None:
        """The REST access homeCore granted, or ``None`` until it arrives.

        Only a plugin whose manifest declares
        :attr:`Capabilities.api_scopes` is sent one.
        """
        return self._api_access

    def wait_for_api_access(self, timeout: float | None = None) -> ApiAccess | None:
        """Block until homeCore has sent REST access, or *timeout* seconds
        pass. Returns the access, or ``None`` on timeout.

        Don't call it from :meth:`on_connect`: the access arrives on the same
        MQTT loop thread, which would then be blocked waiting for itself.
        """
        self._api_access_ready.wait(timeout)
        return self._api_access

    def enable_log_forwarding(self, min_level: str = "INFO") -> None:
        """Attach an MQTT log handler to the root logger. Called again (from
        :meth:`on_connect`, say), it only sets the level.

        Log records at or above *min_level* are published to
        ``homecore/plugins/{plugin_id}/logs`` as JSON (QoS 0, not retained).

        :param min_level: Minimum log level name (e.g. ``"DEBUG"``, ``"INFO"``), or
            ``"OFF"`` to forward nothing. An unknown name is ``"INFO"``.
        """
        if self._log_handler is None:
            self._log_handler = MqttLogHandler(self)
        level = _log_level(min_level)
        self._log_handler.setLevel(logging.INFO if level is None else level)
        logging.getLogger().addHandler(self._log_handler)

    # ------------------------------------------------------------------
    # Subclass hooks
    # ------------------------------------------------------------------

    @abstractmethod
    def on_command(self, device_id: str, payload: dict) -> None:
        """Called when a command message arrives for one of this plugin's devices.

        :param device_id: The target device.
        :param payload: Decoded JSON command payload.
        """

    def on_connect(self) -> None:
        """Called once the broker connection is up.

        Register your devices here rather than in ``__init__``, so a reconnect
        re-registers them. Call :meth:`enable_management` here too.
        """

    def on_stop(self) -> None:
        """Called once when the plugin is stopping, before it says goodbye.

        Leave what you control safe here (turn off a heater you were running,
        close a session). It gets 1 second, since homeCore kills a plugin 2
        seconds after asking it to stop, and runs on a thread of its own.
        Your devices are marked offline after it returns.
        """

    def stop(self) -> None:
        """Stop: every registered device offline, the plugin offline, then
        disconnect, which ends :meth:`run`.

        Called on SIGTERM (how homeCore and a plugin runtime stop a plugin) and
        on Ctrl-C, so a stopped plugin's devices read offline at once rather
        than showing their last state as if nothing had happened. Safe to call
        more than once, and from any thread. Commands that arrive from here on
        are not handed to the plugin but answered as failed, code
        ``stopping``.
        """
        with self._stop_lock:
            if self._stopping:
                return
            self._stopping = True
        self._heartbeat_stop.set()
        # Before anything is marked offline: waits for an extra heartbeat
        # being sent right now, and stops one that is still owed.
        self._cancel_device_beat()
        # First of all that is said: homeCore then takes the goodbyes below
        # as this copy's, not the plugin's, when another copy still runs.
        self._publish_stopping_heartbeat()
        self._run_on_stop()
        for device_id in sorted(self._devices.snapshot()):
            self.publish_availability(device_id, False)
        self.publish_plugin_status("offline")
        logger.info(
            "Plugin %s stopping as asked: its %d devices and the plugin itself are "
            "marked offline in homeCore before it disconnects",
            self.PLUGIN_ID,
            len(self._devices),
        )
        client = self._client
        if client is None:
            return
        # Stopped while a connection was being made: the goodbyes above were
        # kept back for it, and go to paho now.
        with self._publish_lock:
            self._unsent.release(client)
            self._said_goodbye = True
        if threading.current_thread() is self._loop_thread:
            # The loop has to go on for the answers to arrive.
            self._end_soon(client)
        else:
            self._end(client)

    def _end(self, client: Any) -> None:
        """Disconnect once the broker has the goodbye, or has had
        ``_GOODBYE_LIMIT_SECS`` to take it. paho has only 20 messages on the
        way at a time and a DISCONNECT does not wait for the rest, so sent at
        once it left every device from about the twentieth on reading
        online."""
        deadline = time.monotonic() + _GOODBYE_LIMIT_SECS
        while client.is_connected() and unbound.unacknowledged(client):
            if time.monotonic() >= deadline:
                logger.warning(
                    "Plugin %s disconnects without the broker having acknowledged its last "
                    "messages within %g s: some of its devices may keep reading online "
                    "until homeCore hears the plugin is offline",
                    self.PLUGIN_ID,
                    _GOODBYE_LIMIT_SECS,
                )
                break
            time.sleep(0.005)
        client.disconnect()

    def _end_soon(self, client: Any) -> None:
        """:meth:`_end` for the loop's own thread."""
        threading.Thread(
            target=self._end, args=(client,), daemon=True, name=f"{self.PLUGIN_ID}-stop"
        ).start()

    def _run_on_stop(self) -> None:
        """The plugin's :meth:`on_stop`, for no longer than it may take: one
        that hangs must not take the goodbye with it."""

        def run() -> None:
            try:
                self.on_stop()
            except BaseException:  # noqa: BLE001 - stopping must not fail on a hook
                logger.exception(
                    "Plugin %s's own on_stop hook raised while the plugin was stopping; "
                    "it stops anyway, marking its devices offline",
                    self.PLUGIN_ID,
                )

        hook = threading.Thread(target=run, daemon=True, name=f"{self.PLUGIN_ID}-on-stop")
        hook.start()
        hook.join(_ON_STOP_LIMIT_SECS)
        if hook.is_alive():
            logger.warning(
                "Plugin %s's own on_stop hook ran past its %g s limit; marking its devices "
                "offline and stopping without waiting for it, as homeCore kills a plugin "
                "2 s after asking it to stop",
                self.PLUGIN_ID,
                _ON_STOP_LIMIT_SECS,
            )

    def _stop_from_signal(self, _sig: Any, _frame: Any) -> None:
        """SIGTERM. The handler runs on the main thread between any two steps
        of what it was doing, a lock held included, and the stop needs those
        locks: run here, it could wait for itself for ever. So it has a
        thread of its own, and the main thread goes on."""
        threading.Thread(
            target=self.stop, daemon=True, name=f"{self.PLUGIN_ID}-stop"
        ).start()

    def on_action(
        self,
        action: str,
        params: dict,
        ctx: StreamContext | None = None,
    ) -> dict | None:
        """Handle a capability action you declared in the manifest.

        Return a dict for an immediate action. For a streaming action, *ctx* is
        a :class:`~homecore_plugin_sdk.streaming.StreamContext` — report
        through it and return ``None``.

        **Who called.** homeCore says who made each request:
        ``{"uid", "username", "role", "scopes", "kind"}``. A streaming action
        reads it as ``ctx.caller``. For an immediate action, add a ``caller``
        keyword to your override (``def on_action(self, action, params,
        ctx=None, caller=None)``) and the SDK passes it; overrides without one
        are called as before.

        Returning ``None`` from an *immediate* action tells the SDK you do not
        recognise the id, and it answers with ``unknown action``.

        Streaming handlers run on their own thread, so blocking here is fine
        and will not stall the MQTT loop.
        """
        return None

    @property
    def time_zone(self) -> str | None:
        """The house's time zone (an IANA name such as ``America/New_York``),
        as homeCore says it; None until heard, or from a homeCore too old to
        say it."""
        return self._time_zone

    def on_time_zone(self, name: str) -> None:
        """homeCore said the house's time zone, at connect or after an admin
        changed it. The process already uses it (``TZ``, so log lines and
        ``time.localtime`` are in the house's zone); override to pass it on,
        to a device that keeps its own clock, say."""

    def _apply_time_zone(self, payload: bytes) -> None:
        name = payload.decode("utf-8", errors="replace").strip()
        if not name or name == self._time_zone:
            return
        try:
            from zoneinfo import ZoneInfo

            ZoneInfo(name)
        except Exception:  # noqa: BLE001 - not a zone this machine knows
            logger.warning(
                "Plugin %s did not switch to the house time zone %r from homeCore: this "
                "machine's time zone data does not know it, so the process keeps its own "
                "zone (log times and time.localtime stay in it)",
                self.PLUGIN_ID,
                name,
            )
        else:
            os.environ["TZ"] = name
            if hasattr(time, "tzset"):
                time.tzset()
        self._time_zone = name
        logger.info(
            "Plugin %s: homeCore says the house time zone is %s; passing it to the "
            "plugin's on_time_zone",
            self.PLUGIN_ID,
            name,
        )
        try:
            self.on_time_zone(name)
        except Exception:  # noqa: BLE001 - a plugin bug must not kill the loop
            logger.exception(
                "Plugin %s's own on_time_zone hook raised for the time zone %s; the SDK "
                "carries on, and the hook is called again when the zone changes",
                self.PLUGIN_ID,
                name,
            )

    def on_api_access(self, url: str, key: str, scopes: list[str]) -> None:
        """homeCore has sent this plugin REST access: its API base *url*, a
        bearer *key*, and the *scopes* the key carries.

        Arrives after every start (the key is reminted each time, and the old
        one revoked), so replace whatever client you built from the last one.
        Runs on the MQTT loop thread: keep it quick. The default does nothing;
        :attr:`api_access` holds the same values either way.
        """

    def on_set_config(self, config) -> bool:
        """Accept a structured ``set_config`` payload.

        homeCore sends config as raw text when the operator edits TOML directly,
        and as an object when your plugin declared a config schema and the UI
        rendered a form. The SDK writes the text form verbatim; it cannot turn
        an object into TOML for you, so override this if you declare a schema.

        :returns: ``True`` if you handled and persisted it.
        """
        return False

    def on_state(self, device_id: str, state: dict) -> None:
        """A device you subscribed to with :meth:`subscribe_state` changed.

        Only for cross-device consumers. Devices this plugin owns arrive
        through :meth:`on_command` instead.

        **Retained or live.** Add a ``retain`` keyword to your override
        (``def on_state(self, device_id, state, retain=False)``) and the SDK
        passes the MQTT retain flag: ``True`` when the broker delivered the
        state it had stored because this plugin (re)subscribed — at start or
        after a reconnect — and ``False`` for a report the device has just
        made. A retained state can be hours old, so a consumer that judges how
        fresh a reading is should not take its arrival as a new report.
        Overrides without one are called as before.
        """

    def on_state_partial(self, device_id: str, patch: dict) -> None:
        """Part of the state of a device you subscribed to with
        :meth:`subscribe_state` changed: only the keys given.

        Apply it to the last whole state :meth:`on_state` gave. A key whose
        value is ``None`` is still there, with no value; keys listed in
        ``patch["_hc"]["remove"]`` are gone (see :func:`removal_patch`), and
        ``_hc`` is never an attribute. Partials are not retained: on
        (re)subscribing only the whole state comes back, so a consumer that
        needs the current value at once reads it from homeCore's API.
        """

    def extract_command_change(self, command_payload: dict) -> dict | None:
        """Extract ``_hc.command`` metadata from a decoded homeCore command payload."""
        if not isinstance(command_payload, dict):
            return None
        hc = command_payload.get("_hc")
        if not isinstance(hc, dict):
            return None
        change = hc.get("command")
        if not isinstance(change, dict):
            return None
        return dict(change)

    def change_from_command(
        self,
        command_payload: dict,
        *,
        fallback_source: str | None = None,
    ) -> dict:
        """Resolve a command payload into a concrete homeCore-originated change."""
        return self.extract_command_change(command_payload) or {
            "changed_at": self._iso_now(),
            "kind": "homecore",
            "source": fallback_source or self.PLUGIN_ID,
        }

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def run(self) -> None:
        """Connect to the broker and block until interrupted.

        Raises :class:`DuplicatePluginError` when this process is already
        connected to the same broker with the same plugin id (this plugin
        included): two clients with one id knock each other off the broker
        every few seconds.

        A plugin runs once: after :meth:`stop` this raises ``RuntimeError``;
        create a new instance to run again.
        """
        if self._stopping:
            raise RuntimeError(
                f"Plugin {self.PLUGIN_ID} has been stopped and cannot run again; "
                "create a new instance to run it again."
            )
        taken = self._taken_names()
        if taken:
            logger.error(
                "Plugin %s uses names of its own that are the SDK's: %s. What the SDK keeps "
                "there is replaced, so it can fail in ways that are hard to trace, or stop "
                "answering. Rename them in the plugin",
                self.PLUGIN_ID, ", ".join(taken),
            )
        supervised.watch(self.PLUGIN_ID, self.stop)
        try:
            import paho.mqtt.client as mqtt
        except ImportError as exc:
            raise ImportError("paho-mqtt is required: pip install paho-mqtt") from exc

        host, port = self.broker_host, self.broker_port
        connection.claim_id(self.PLUGIN_ID, host, port)
        try:
            self._run(mqtt)
        finally:
            connection.release_id(self.PLUGIN_ID, host, port)

    def _run(self, mqtt: Any) -> None:
        """The body of :meth:`run`, once the id is claimed."""
        # VERSION2 explicitly. paho 2.x still defaults to VERSION1 for
        # backwards compatibility, and its callbacks take different arguments —
        # on_connect gets 4 rather than 5. Without this the connect callback
        # never fires (so nothing is ever registered) and the first disconnect
        # raises TypeError out of the network loop.
        #
        # MQTT 3.1.1, because homeCore's embedded broker serves v3 on its main
        # port and v5 on a separate `v5_port`. Connecting as v5 to the ordinary
        # port is a protocol mismatch: the broker closes the socket and paho
        # reconnects forever, reporting "Unspecified error". Pass
        # protocol=MQTTv5 and the v5 port together if you want v5.
        # Without paho's bind to port 0 before connecting, which a contained
        # plugin is refused (see unbound.py).
        client = unbound.client_class(mqtt)(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=self.PLUGIN_ID,
            protocol=self.protocol or mqtt.MQTTv311,
        )
        self._client = client

        if self.password:
            client.username_pw_set(self.PLUGIN_ID, self.password)
        # What the broker says for this plugin when its connection ends
        # without a goodbye: the same retained "offline" on its status topic
        # that stop() publishes. Without it, a plugin that was killed, crashed
        # or lost its network read as running, its devices online, until its
        # heartbeats were missed. The next heartbeat after it reconnects says
        # it is back.
        client.will_set(
            f"homecore/plugins/{self.PLUGIN_ID}/status", "offline", qos=1, retain=True
        )

        def _on_connect(c, userdata, flags, reason_code, properties):
            if reason_code == 0:
                # First, before anything is published on this connection:
                # what the last one failed with, oldest first.
                with self._publish_lock:
                    self._unsent.connected(c)
                    if self._stopping:
                        # Asked to stop while this connection was being made.
                        # What the goodbye said so far has just gone out; the
                        # rest follows from stop(), which then disconnects.
                        # If it already has, paho connected all the same and
                        # would run on.
                        if self._said_goodbye:
                            self._end_soon(c)
                        return
                logger.info(
                    "Plugin %s connected to homeCore's broker at %s:%s; subscribing to "
                    "its topics again and republishing its alerts and capabilities",
                    self.PLUGIN_ID,
                    self.broker_host,
                    self.broker_port,
                )
                self._connection.connected()
                self._subscriptions.connected()
                c.reconnect_delay_set(*_RECONNECT_DELAY)
                self._subscribe_again()
                # The house's time zone, retained by core, as the Rust SDK
                # does: applied to this process and told to on_time_zone.
                self._subscribe(TIME_ZONE_TOPIC)
                self._republish_alerts()
                if self._management_enabled:
                    self._subscribe(f"homecore/plugins/{self.PLUGIN_ID}/manage/cmd")
                    self._publish_capabilities()
                self._beat_since_connect = False
                try:
                    self.on_connect()
                except Exception:  # noqa: BLE001 - a hook must not end the plugin
                    # Raised further, it would leave paho's loop and end
                    # run(): one failed publish (a state too large to send,
                    # say) would stop the whole plugin.
                    logger.exception(
                        "Plugin %s's own on_connect hook raised on its connection to "
                        "homeCore's broker at %s:%s. The connection is kept and the "
                        "plugin goes on, but what the hook had not yet done (devices "
                        "registered, states published) is missing until it runs again "
                        "on the next connection; fix the hook",
                        self.PLUGIN_ID,
                        self.broker_host,
                        self.broker_port,
                    )
                # A heartbeat now, whether or not on_connect called
                # enable_management again: after a failed connection the
                # broker said this plugin was offline (its Last Will), and
                # homeCore should not wait out the interval to hear it is back.
                if self._management_enabled:
                    if not self._beat_since_connect:
                        self._beat()
                    if self._connection.connects > 1:
                        self._beat_again_soon()
                # After all the rest: what was logged while it was away.
                self._held_lines.send(
                    lambda topic, line: self._publish(topic, line, qos=0, quiet=True)
                )
            else:
                wait = self._connection.login_refused(str(reason_code))
                logger.error(
                    "homeCore's broker at %s:%s refused the login of plugin %s (%s). "
                    "Check the plugin's broker password in homeCore; trying again in %ss, "
                    "more slowly each time",
                    self.broker_host,
                    self.broker_port,
                    self.PLUGIN_ID,
                    reason_code,
                    wait,
                )
                # Keep trying, but not at full speed against a broker that
                # will keep saying no: 2 s doubling to a minute. Set once per
                # run of refusals; setting it again would put paho back at
                # the start instead of letting it double.
                if self._connection.refused_streak == 1:
                    c.reconnect_delay_set(*_REFUSED_RECONNECT_DELAY)

        def _on_message(c, userdata, msg):
            self._on_message_handler(msg)

        def _on_subscribe(c, userdata, mid, reason_codes, properties):
            self._subscriptions.answered(mid, reason_codes)

        def _on_publish(c, userdata, mid, reason_code, properties):
            self._unsent.acknowledged(mid)

        def _on_socket_open(c, userdata, sock):
            # A new socket, so a new connection: answers still owed on the
            # last one will not come.
            self._subscriptions.connection_lost()
            _set_nodelay(sock)
            # paho writes a publish to any socket it has, accepted by the
            # broker or not. Keep new ones back until what the last
            # connection left behind has gone on this one.
            with self._publish_lock:
                self._unsent.opening()

        def _on_disconnect(c, userdata, flags, reason_code, properties):
            self._subscriptions.connection_lost()
            # A connection that failed before the broker accepted it: what
            # was kept back for it goes to paho, which holds it for the next.
            with self._publish_lock:
                self._unsent.release(c)
            # A disconnect stop() asked for is not another client taking our
            # place, however soon after connecting it comes.
            if self._connection.disconnected(initiated=self._stopping):
                logger.warning(
                    "Plugin %s was disconnected from the broker within %ss of connecting "
                    "(%s); another client may be using the client id %s, such as a second "
                    "copy of this plugin. Reconnecting",
                    self.PLUGIN_ID,
                    connection.REPLACED_WITHIN_S,
                    reason_code,
                    self.PLUGIN_ID,
                )
            elif reason_code != 0:
                logger.warning(
                    "Plugin %s was disconnected from homeCore's broker at %s:%s (%s); "
                    "reconnecting",
                    self.PLUGIN_ID,
                    self.broker_host,
                    self.broker_port,
                    reason_code,
                )

        client.on_connect = _on_connect
        client.on_message = _on_message
        client.on_disconnect = _on_disconnect
        client.on_subscribe = _on_subscribe
        client.on_publish = _on_publish
        client.on_socket_open = _on_socket_open
        unbound.write_from_the_loop(client)

        # SIGTERM is how homeCore and a plugin runtime stop a plugin. Python's
        # default ends the process on the spot, leaving every device "online"
        # with its last state. Signal handlers can only be set from the main
        # thread; a plugin run from another thread calls stop() itself.
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, self._stop_from_signal)

        # A dead connection is noticed within twice this. Longer than the 30 s
        # something is news for, and a link that came back on the same connection
        # would deliver a press from a minute ago.
        client.connect(self.broker_host, self.broker_port, keepalive=15)
        logger.info(
            "Plugin %s starting its event loop: connecting to homeCore's broker at %s:%s "
            "and handling its messages",
            self.PLUGIN_ID,
            self.broker_host,
            self.broker_port,
        )
        self._loop_thread = threading.current_thread()
        try:
            client.loop_forever()
        except KeyboardInterrupt:
            # On a thread of its own, as for SIGTERM, while the loop goes on
            # and lets the goodbye and the DISCONNECT out.
            self._stop_from_signal(None, None)
            client.loop_forever()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _on_message_handler(self, msg: Any) -> None:
        """Route an incoming MQTT message.  Extracted for unit-testability."""
        if msg.topic == TIME_ZONE_TOPIC:
            self._apply_time_zone(msg.payload)
            return
        # A device's topics: `homecore/devices/{instance}/{local}/…`.
        dt = parse_device_topic(msg.topic)
        if dt is not None:
            device_id = dt.device_id
            if dt.kind == "cmd":
                # Belt and braces alongside the per-device subscription: a
                # broker that hands us a topic we did not ask for must not
                # turn into this plugin acting on another plugin's device.
                if device_id not in self._devices:
                    logger.debug("ignoring command for unowned device %s", device_id)
                    return
                self._handle_command(device_id, msg)
                return

            # State of a device owned by someone else, for cross-device
            # consumers (subscribe_state).
            if dt.kind == "state":
                state = self._state_of(msg, device_id, "on_state")
                if isinstance(state, dict):
                    try:
                        retain = {}
                        if self._on_state_takes_retain():
                            retain = {"retain": bool(msg.retain)}
                        what = lambda: f"a message on {msg.topic}"  # noqa: E731
                        self._in_loop("states", what, self.on_state, device_id, state, **retain)
                    except Exception:  # noqa: BLE001 - one bad state must not end the loop
                        logger.exception(
                            "Plugin %s's on_state raised for a state update of device %s; "
                            "that update is skipped and the plugin carries on",
                            self.PLUGIN_ID,
                            device_id,
                        )
                return
            if dt.kind == "state/partial":
                patch = self._state_of(msg, device_id, "on_state_partial")
                if isinstance(patch, dict):
                    try:
                        what = lambda: f"a message on {msg.topic}"  # noqa: E731
                        self._in_loop("states", what, self.on_state_partial, device_id, patch)
                    except Exception:  # noqa: BLE001 - one bad state must not end the loop
                        logger.exception(
                            "Plugin %s's on_state_partial raised for a partial state update "
                            "of device %s; that update is skipped and the plugin carries on",
                            self.PLUGIN_ID,
                            device_id,
                        )
                return
            return
        if msg.topic.startswith("homecore/devices/"):
            # Nothing this plugin subscribes to has another shape; a broker
            # that hands one over anyway is worth knowing about.
            logger.warning(
                "Plugin %s is ignoring a message on %s: it is under homecore/devices/ but "
                "is not a device topic (homecore/devices/<instance>/<local id>/<kind>), "
                "such as the flat topics of homeCore before 0.3. Whoever sends it should "
                "use the device's own topic",
                self.PLUGIN_ID,
                msg.topic,
            )
            return

        parts = msg.topic.split("/")

        # Management commands: homecore/plugins/{plugin_id}/manage/cmd
        if (
            self._management_enabled
            and len(parts) == 5
            and parts[0] == "homecore"
            and parts[1] == "plugins"
            and parts[2] == self.PLUGIN_ID
            and parts[3] == "manage"
            and parts[4] == "cmd"
        ):
            self._handle_manage_cmd(msg)

    def _subscribe_again(self) -> None:
        """Ask for the plugin's own devices' commands and the state it follows:
        on a reconnect the broker has forgotten both. on_connect may register
        the same devices again, which is idempotent; this covers a plugin that
        registers lazily. Each is looked at as its turn comes, so what another
        thread drops meanwhile stays dropped."""
        for device_id in sorted(self._devices.snapshot()):
            with self._follow_lock:
                if device_id in self._devices and device_id not in self._no_commands:
                    self._subscribe(device_topic(device_id, "cmd"))
        with self._follow_lock:
            self._state_asked.clear()
            following = sorted(self._state_devices)
        for device_id in following:
            with self._follow_lock:
                if device_id in self._state_devices:
                    self._ask_for_state(device_id)

    def _handle_command(self, device_id: str, msg: Any) -> None:
        """Hand a command for one of this plugin's devices to
        :meth:`on_command`, or say why not. The same rules and words as the
        Rust SDK's (``incoming.rs``, ``session.rs``)."""
        # A command is for now: homeCore never keeps one. But a rule's MQTT
        # step, or any other client, can publish one retained, and it was then
        # run again at every reconnect and every start of the plugin. The
        # broker marks only that replay as retained, never a command as it is
        # sent, so nothing live is dropped.
        if msg.retain:
            logger.warning(
                "Not running the command on %s: it is a retained message, kept by the "
                "broker and sent again because this plugin subscribed, not a command sent "
                "now. Whoever published it retained should clear the topic (an empty "
                "retained message) and send commands unretained",
                msg.topic,
            )
            return
        try:
            command = json.loads(msg.payload)
        except ValueError as exc:
            logger.warning(
                "Ignoring a command on %s: the payload is not JSON (%s). The device was "
                "not told anything; whoever sent it must send a JSON object",
                msg.topic,
                exc,
            )
            return
        if self._stopping:
            # What on_stop left safe stays so, and whoever sent the command
            # hears that it was not taken.
            logger.warning(
                "Plugin %s did not take a command for device %s: it is stopping. homeCore "
                "is told the command failed; send it again once the plugin is running",
                self.PLUGIN_ID,
                device_id,
            )
            self._refuse_command(
                device_id,
                command,
                "stopping",
                "The plugin is stopping and did not take this command",
            )
            return
        # Read first: the handler is free to take the payload apart.
        cid = command_id(command)
        try:
            what = lambda: _command_name(device_id, msg.payload)  # noqa: E731
            self._in_loop("commands", what, self.on_command, device_id, command)
        except Exception:  # noqa: BLE001 - one bad command must not end the loop
            total = self.dropped_command()
            logger.exception(
                "Plugin %s's on_command raised for a command to device %s, so the "
                "command was dropped (%d dropped so far) and homeCore is told it failed; "
                "the plugin carries on with the next one",
                self.PLUGIN_ID,
                device_id,
                total,
            )
            self._refuse_command(
                device_id,
                {"_hc": {"command_id": cid}},
                "internal",
                "The plugin failed while handling this command",
            )

    def _in_loop(
        self, kind: str, what: Callable[[], str], handler: Callable, *args: Any, **kwargs: Any
    ) -> Any:
        """Call one of the plugin's own handlers, which the MQTT loop waits
        for. One that takes too long is said, once for each *kind*; *what*
        names the message, and is asked only then."""
        started = time.monotonic()
        try:
            return handler(*args, **kwargs)
        finally:
            took = time.monotonic() - started
            if took > _SLOW_HANDLER_SECS and kind not in self._slow_said:
                self._slow_said.add(kind)
                logger.warning(
                    "Plugin %s's handler for %s took %.1f s over %s. It runs in the "
                    "plugin's MQTT loop, so nothing else was heard or sent meanwhile: every "
                    "later command waited, and after about 90 s the broker drops the "
                    "connection. The plugin should hand such work to a thread of its own. "
                    "Said once for each handler until the plugin restarts",
                    self.PLUGIN_ID,
                    kind,
                    took,
                    what(),
                )

    def _refuse_command(self, device_id: str, command: Any, code: str, message: str) -> None:
        """Answer a command the plugin did not carry out. Runs in the MQTT
        loop, which a failure to answer must not end."""
        try:
            self.publish_command_result(device_id, False, code, message, command=command)
        except Exception:  # noqa: BLE001 - see above
            logger.exception(
                "Plugin %s could not tell homeCore that a command to device %s failed "
                "(%s); homeCore finds out when its wait for an answer runs out",
                self.PLUGIN_ID,
                device_id,
                code,
            )

    def _state_of(self, msg: Any, device_id: str, hook: str) -> Any:
        """The state in a message on another device's state topic; None when
        there is none to hand on."""
        if not msg.payload:
            logger.debug("state cleared on %s: the device is gone", msg.topic)
            return None
        try:
            return json.loads(msg.payload)
        except ValueError as exc:
            logger.warning(
                "Plugin %s ignored a state message for device %s on %s: the payload is "
                "not JSON (%s). The plugin's %s is not told of it",
                self.PLUGIN_ID,
                device_id,
                msg.topic,
                exc,
                hook,
            )
            return None

    def _forward_line(self, topic: str, payload: str) -> None:
        """Send a log line, or keep it until there is a connection."""
        connected = self._client is not None and self._client.is_connected()
        if not self._held_lines.add(topic, payload, connected):
            self._publish(topic, payload, qos=0, retain=False, quiet=True)

    def _publish(
        self,
        topic: str,
        payload: str,
        qos: int = 0,
        retain: bool = False,
        *,
        quiet: bool = False,
    ) -> None:
        """Hand one message to the MQTT client. Raises
        :class:`MessageTooLargeError` for one the broker would not accept.
        *quiet* is for the forwarded log lines: logging about one from here
        would forward that line too, without end."""
        if self._client is None:
            logger.warning(
                "Plugin %s did not publish on %s: it is not connected yet (publish called "
                "before run()). Publish from on_connect or later",
                self.PLUGIN_ID,
                topic,
            )
            return
        # Refused (logged, and raised to the caller) when it is larger than
        # homeCore's broker accepts.
        limits.check_fits(topic, payload)
        if not quiet:
            logger.debug("publish topic=%s retain=%s", topic, retain)
        with self._publish_lock:
            # Kept back while a connection is being made, and sent after
            # what the last one left behind.
            if qos > 0 and self._unsent.wait(topic, payload, qos, retain):
                return
            info = self._client.publish(topic, payload, qos=qos, retain=retain)
            if qos > 0:
                self._unsent.published(self._client, getattr(info, "mid", None))
        if not quiet and getattr(info, "rc", 0) == _PAHO_QUEUE_FULL:
            logger.error(
                "Plugin %s's message on %s was not taken by the MQTT client: its queue of "
                "messages waiting for the broker is full. The message is lost; the plugin "
                "is publishing faster than the broker answers, or has no connection",
                self.PLUGIN_ID,
                topic,
            )

    def _with_state_change_metadata(self, payload: dict, change: dict | None) -> dict:
        if not change or not isinstance(payload, dict):
            return payload
        next_payload = dict(payload)
        hc = next_payload.get("_hc")
        next_hc = dict(hc) if isinstance(hc, dict) else {}
        next_hc["change"] = dict(change)
        next_payload["_hc"] = next_hc
        return next_payload

    def _handle_manage_cmd(self, msg: Any) -> None:
        """Process a management command message."""
        try:
            payload = json.loads(msg.payload)
            if not isinstance(payload, dict):
                raise ValueError("it is not an object")
        except ValueError as exc:
            # Raised further, it would leave paho's loop and end the plugin.
            logger.warning(
                "Plugin %s did not answer a management command on %s: the payload is not "
                "a JSON object (%s). Whoever sent it gets no answer, so its request times out",
                self.PLUGIN_ID,
                msg.topic,
                exc,
            )
            return
        action = payload.get("action")
        request_id = payload.get("request_id")
        try:
            self._route_manage_cmd(action, request_id, payload)
        except Exception as exc:  # noqa: BLE001 - a plugin bug must not kill the loop
            # A handler that raises and has no reply of its own (on_set_config)
            # still answers, or core waits out its timeout for a reply that
            # never comes. Raising is how a Python handler reports a failure,
            # so the reply carries the message.
            logger.exception(
                "Plugin %s's handler for the management action %r (request %s) raised; "
                "homeCore is answered with the error and the plugin carries on",
                self.PLUGIN_ID,
                action,
                request_id,
            )
            detail = str(exc)
            if len(detail) > _MAX_ERROR_DETAIL:
                detail = detail[: _MAX_ERROR_DETAIL - 1] + "…"
            self._respond(
                request_id,
                error=f"the plugin failed while handling {action}: {detail}",
            )

    def _route_manage_cmd(self, action: Any, request_id: Any, payload: dict) -> None:
        """Answer one management command; :meth:`_handle_manage_cmd` catches."""
        resp_topic = f"homecore/plugins/{self.PLUGIN_ID}/manage/response"
        if action == "ping":
            self._publish(
                resp_topic,
                json.dumps({"request_id": request_id, "status": "ok"}),
                qos=1,
            )
        elif action == "ui_file":
            self._handle_ui_file(payload, request_id)
        elif action == "get_config":
            if not self._config_path:
                self._respond(request_id, error="no config path configured")
            else:
                try:
                    with open(self._config_path, "r") as f:
                        content = f.read()
                    # The key is `data`. Core reads resp["data"] and falls back
                    # to the whole envelope when it is absent, so getting this
                    # wrong shows the operator {request_id, status, ...} where
                    # the config should be.
                    self._respond(request_id, extra={"data": content})
                except OSError as exc:
                    self._respond(request_id, error=str(exc))

        elif action == "set_config":
            self._handle_set_config(payload, request_id)
        elif action == "api_access":
            self._handle_api_access(payload, request_id)
        elif action == "cancel":
            target = payload.get("target_request_id")
            with self._streams_lock:
                ctx = self._active_streams.get(target)
            if ctx is None:
                self._respond(
                    request_id, error="no active stream for target_request_id"
                )
            else:
                ctx._cancel()
                self._respond(request_id)

        elif action == "respond":
            target = payload.get("target_request_id")
            with self._streams_lock:
                ctx = self._active_streams.get(target)
            if ctx is None:
                self._respond(
                    request_id,
                    error="no active awaiting_user stream for target_request_id",
                )
            else:
                ctx._deliver_response(payload.get("response") or {})
                self._respond(request_id)

        elif action == "set_log_level":
            level_name = payload.get("level", "INFO").upper()
            level = _log_level(level_name)
            if level is not None:
                logging.getLogger().setLevel(level)
                self._publish(
                    resp_topic,
                    json.dumps({"request_id": request_id, "status": "ok"}),
                    qos=1,
                )
            else:
                self._publish(
                    resp_topic,
                    json.dumps({"request_id": request_id, "status": "error", "error": f"unknown level: {level_name}"}),
                    qos=1,
                )

        else:
            self._dispatch_action(action, request_id, payload)

    def _handle_ui_file(self, payload: dict, request_id: str) -> None:
        """A piece of one of the UI's files, for homeCore to pass on."""
        if self._ui_dir is None:
            self._respond(request_id, error="no such file: this plugin serves no UI")
            return
        file = payload.get("file")
        file = file if isinstance(file, str) else ""
        offset = _u64(payload.get("offset"), 0)
        max_bytes = min(max(_u64(payload.get("max"), 128 * 1024), 1), 160 * 1024)
        try:
            data, done = ui.piece(self._ui_dir, file, offset, max_bytes)
        except UiError as exc:
            self._respond(request_id, error=str(exc))
            return
        self._respond(
            request_id,
            extra={"data": base64.b64encode(data).decode("ascii"), "done": done},
        )

    def _handle_api_access(self, payload: dict, request_id: str) -> None:
        """Keep the REST access core sent and tell the plugin.

        Core sends the fields at the top level of the management payload; a
        nested ``params`` object is accepted too.
        """
        body = payload.get("params") if isinstance(payload.get("params"), dict) else payload
        url = body.get("url")
        key = body.get("key")
        scopes = body.get("scopes")
        if not isinstance(url, str) or not url or not isinstance(key, str) or not key:
            self._respond(request_id, error="api_access needs a url and a key")
            return
        scopes = [str(s) for s in scopes] if isinstance(scopes, list) else []
        self._api_access = ApiAccess(url=url.rstrip("/"), key=key, scopes=scopes)
        self._api_access_ready.set()
        logger.info(
            "homeCore gave plugin %s access to its REST API at %s, with scopes: %s",
            self.PLUGIN_ID,
            self._api_access.url,
            ", ".join(scopes) if scopes else "none",
        )
        try:
            self.on_api_access(self._api_access.url, key, scopes)
        except Exception:  # noqa: BLE001 - a plugin bug must not kill the loop
            logger.exception(
                "Plugin %s's own on_api_access hook raised. The SDK still keeps the access "
                "(plugin.api_access) and answers homeCore",
                self.PLUGIN_ID,
            )
        self._respond(request_id)

    def _handle_set_config(self, payload: dict, request_id: str) -> None:
        """Write a ``set_config`` payload.

        The field is ``config``, not ``content`` — reading the wrong key used to
        mean an absent value defaulting to ``""``, which **truncated the
        plugin's config file** on every save.

        Core sends a string when the operator edited raw TOML and an object when
        the plugin declared a config schema and the UI rendered a form. It also
        forwards the request body verbatim when that body has no top-level
        ``config`` key, so the raw editor arrives as ``{"raw": "<text>"}``.
        Strings are written as-is; anything else is :meth:`on_set_config`'s to
        handle, because turning an object into TOML is not something this SDK
        can do for you.
        """
        if not self._config_path:
            self._respond(request_id, error="no config path configured")
            return

        config = payload.get("config")
        if isinstance(config, dict) and isinstance(config.get("raw"), str):
            config = config["raw"]

        if not isinstance(config, str):
            if self.on_set_config(config):
                self._respond(request_id)
            else:
                self._respond(
                    request_id,
                    error="structured config received; override on_set_config(config) "
                    "to accept it, or edit the raw form instead",
                )
            return

        # With the lock homeCore takes for its own edits of this file, and
        # moved into place whole: written straight over the file, this could
        # land between homeCore's read and its write and be undone, and a
        # reader could see half of it.
        try:
            with config_file.lock(self._config_path):
                config_file.write(self._config_path, config)
            self._respond(request_id)
        except OSError as exc:
            self._respond(request_id, error=str(exc))

    # ------------------------------------------------------------------
    # Capability actions
    # ------------------------------------------------------------------

    def _declared_action(self, action_id: str) -> Action | None:
        if self._capabilities is None:
            return None
        for a in self._capabilities.actions:
            if a.id == action_id:
                return a
        return None

    def _dispatch_action(self, action: str, request_id: str, payload: dict) -> None:
        """Route a management command that is not a built-in to :meth:`on_action`."""
        declared = self._declared_action(action)
        # Params are everything that is not protocol envelope. `caller` is
        # who core verified made the request; it is never a param.
        params = {
            k: v
            for k, v in payload.items()
            if k not in ("action", "request_id", "target_request_id", "caller")
        }
        caller = payload.get("caller") if isinstance(payload.get("caller"), dict) else None

        if declared is not None and declared.stream:
            self._start_stream(declared, request_id, params, caller)
            return

        try:
            who = {"caller": caller} if self._on_action_takes_caller() else {}
            what = lambda: f"the action {action}"  # noqa: E731
            result = self._in_loop("actions", what, self.on_action, action, params, None, **who)
        except Exception as exc:  # noqa: BLE001 - a plugin bug must not kill the loop
            logger.exception(
                "Plugin %s's on_action raised for the action %r (request %s); homeCore "
                "is answered with the error",
                self.PLUGIN_ID,
                action,
                request_id,
            )
            self._respond(request_id, error=f"action failed: {exc}")
            return

        if result is None:
            self._respond(request_id, error=f"unknown action: {action}")
        else:
            self._respond(request_id, extra=result)

    def _takes(self, hook: Any, name: str) -> bool:
        """Whether *hook* accepts *name* as a keyword. Looked up once per
        function: it is asked for every state a plugin follows."""
        function = getattr(hook, "__func__", hook)
        known = self._hooks_taking.get(name)
        if known is not None and known[0] is function:
            return known[1]
        try:
            params = inspect.signature(hook).parameters.values()
        except (TypeError, ValueError):
            return False
        takes = any(
            p.name == name or p.kind is inspect.Parameter.VAR_KEYWORD for p in params
        )
        self._hooks_taking[name] = (function, takes)
        return takes

    def _on_action_takes_caller(self) -> bool:
        """Whether this plugin's :meth:`on_action` accepts ``caller=``.

        Older plugins override it with ``(action, params, ctx=None)``; they
        keep working, they just do not hear who called.
        """
        return self._takes(self.on_action, "caller")

    def _on_state_takes_retain(self) -> bool:
        """Whether this plugin's :meth:`on_state` accepts ``retain=``.

        Older plugins override it with ``(device_id, state)``; they keep
        working, they just do not hear whether a state was retained.
        """
        return self._takes(self.on_state, "retain")

    def _start_stream(
        self,
        declared: Action,
        request_id: str,
        params: dict,
        caller: dict | None = None,
    ) -> None:
        """Run a streaming action on its own thread and answer ``accepted``."""
        if not request_id:
            self._respond("", error="streaming action requires request_id")
            return

        if declared.concurrency is Concurrency.SINGLE:
            with self._streams_lock:
                busy = next(
                    (
                        rid
                        for rid, c in self._active_streams.items()
                        if c.action_id == declared.id
                    ),
                    None,
                )
            if busy is not None:
                self._respond(
                    request_id, status="busy", extra={"active_request_id": busy}
                )
                return

        ctx = StreamContext(self, request_id, declared.id, caller=caller)
        with self._streams_lock:
            self._active_streams[request_id] = ctx

        def _run() -> None:
            error: BaseException | None = None
            try:
                self.on_action(declared.id, params, ctx)
            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    "Plugin %s's streaming action %r (request %s) raised; its stream is "
                    "ended with the error",
                    self.PLUGIN_ID,
                    declared.id,
                    request_id,
                )
                error = exc
            finally:
                # Guarantees exactly one terminal stage even if the handler
                # returned without emitting one, then clears the retained topic.
                # The entry goes even if that publish fails.
                try:
                    ctx._finalize(error)
                except Exception:  # noqa: BLE001
                    logger.exception(
                        "Plugin %s could not send the final event of the stream for action "
                        "%r (request %s); whoever is watching may see no end to it",
                        self.PLUGIN_ID,
                        declared.id,
                        request_id,
                    )
                finally:
                    with self._streams_lock:
                        self._active_streams.pop(request_id, None)

        # Distinct prefix so a caller (or a test) can find live action threads
        # without also matching the heartbeat thread, which never exits.
        threading.Thread(
            target=_run, daemon=True, name=f"hc-action-{declared.id}-{request_id}"
        ).start()

        # Answer immediately; the work continues on the thread above.
        self._respond(
            request_id, status="accepted", extra={"stream_topic": ctx.topic}
        )

    def _respond(
        self,
        request_id: str,
        *,
        status: str = "ok",
        error: str | None = None,
        extra: dict | None = None,
    ) -> None:
        body: dict[str, Any] = {"request_id": request_id}
        if error is not None:
            body["status"] = "error"
            body["error"] = error
        else:
            body["status"] = status
            if extra:
                body.update(extra)
        topic = f"homecore/plugins/{self.PLUGIN_ID}/manage/response"
        payload = json.dumps(body)
        if not limits.fits(topic, payload):
            # Whoever asked gets an error instead of waiting out a timeout
            # for an answer that cannot be sent.
            size = limits.wire_size(topic, payload)
            logger.error(
                "Plugin %s's answer to the management request %s is %d bytes, more than "
                "homeCore's broker accepts (%d), so it was not sent; whoever asked gets "
                "an error instead. The plugin must answer with less",
                self.PLUGIN_ID,
                request_id,
                size,
                MAX_PUBLISH_BYTES,
            )
            payload = json.dumps(
                {
                    "request_id": request_id,
                    "status": "error",
                    "error": f"the plugin's answer is {size} bytes, more than homeCore's "
                    f"broker accepts ({MAX_PUBLISH_BYTES}); it was not sent",
                }
            )
        try:
            self._publish(topic, payload, qos=1)
        except MessageTooLargeError:
            # Said by _publish: the error answer itself does not fit (a
            # request id of that size). Nothing is sent; this runs inside
            # the MQTT loop, which must go on.
            pass

    def _track_device(self, device_id: str) -> None:
        """Record a device as ours and subscribe to its command topic.

        Registration and subscription are one step here on purpose. In the Rust
        SDK they are separate calls, and forgetting the second is the classic
        first-plugin bug: the device appears in homeCore, its state updates,
        and every command silently goes nowhere.
        """
        with self._follow_lock:
            ask = device_id not in self._devices or device_id in self._no_commands
            self._devices.add(device_id)
            self._no_commands.discard(device_id)
            if ask:
                self._subscribe(device_topic(device_id, "cmd"))

    def _subscribe(self, topic: str) -> None:
        """Subscribe (QoS 1), keeping the topic so a refusal by the broker
        is logged and raised as the ``subscription_refused`` notice rather
        than going unnoticed."""
        if self._client is not None:
            self._subscriptions.subscribe(self._client, topic, qos=1)

    def _unsubscribe(self, topic: str) -> None:
        if self._client is not None:
            self._client.unsubscribe(topic)
        self._subscriptions.forget(topic)

    def _iso_now(self) -> str:
        from datetime import datetime, timezone

        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _set_nodelay(sock: Any) -> None:
    """Turn off Nagle's algorithm on the broker connection.

    Without it, messages sent faster than about 20 a second wait in batches
    for up to 40 ms: Nagle holds each small write until the last one is
    acknowledged, and the broker delays its ACK. paho opens a new socket on
    every reconnect, so this runs for each.
    """
    # paho's websocket wrapper keeps the TCP socket in `_socket`.
    sock = getattr(sock, "_socket", sock)
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except (OSError, AttributeError) as exc:
        # A Unix socket has no Nagle to turn off.
        logger.debug("TCP_NODELAY not set on the broker socket: %s", exc)


class MqttLogHandler(logging.Handler):
    """A :class:`logging.Handler` that publishes log records to MQTT.

    Each record is serialized as a JSON ``LogLine`` and published to
    ``homecore/plugins/{plugin_id}/logs`` with QoS 0, not retained.
    """

    def __init__(self, plugin: PluginBase) -> None:
        super().__init__()
        self._plugin = plugin

    def emit(self, record: logging.LogRecord) -> None:
        try:
            from datetime import datetime, timezone

            log_line = {
                "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "level": record.levelname,
                "target": record.name,
                "message": self.format(record) if self.formatter else record.getMessage(),
                "fields": None,
            }
            topic = f"homecore/plugins/{self._plugin.PLUGIN_ID}/logs"
            payload = json.dumps(log_line)
            if not limits.fits(topic, payload):
                # A line too large for homeCore's broker (a plugin logging a
                # whole response body) is cut: the start of its message and a
                # note of how large it was. Nothing is logged about it from
                # here, because this runs inside the logger; the note in the
                # line is the record.
                size = limits.wire_size(topic, payload)
                log_line["message"] = (
                    f"{log_line['message'][:_CUT_LOG_MESSAGE_CHARS]}… (cut: this log line "
                    f"was {size} bytes, more than the {MAX_PUBLISH_BYTES} homeCore's "
                    "broker accepts; the plugin's own log has all of it)"
                )
                payload = json.dumps(log_line)
            self._plugin._forward_line(topic, payload)
        except Exception:
            self.handleError(record)
