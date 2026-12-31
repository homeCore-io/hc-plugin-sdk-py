"""An MQTT client that reaches the broker without binding a TCP port.

A contained plugin may not bind a TCP port it did not ask for, port 0
included: Linux refuses it with ``PermissionError``. paho binds twice on the
way to a connection, and neither bind is needed:

* It always passes a source address to ``socket.create_connection``, and its
  default, ``("", 0)``, makes Python call ``bind(("", 0))`` before
  ``connect``. The system picks a port on connect anyway.
* Its network loop wakes itself through a pair of TCP sockets it makes by
  listening on ``127.0.0.1`` port 0 for a moment. ``socket.socketpair()``
  gives the same pair with no port at all.

paho has no setting for either, so this replaces the private method that
makes the connection (only when nothing asked for a source address or a
proxy) and makes the pair before ``loop()`` would. ``loop_forever()``, which
the SDK runs, goes through ``loop()``; ``loop_start()`` makes its own pair
paho's way and is not used here. Everything is guarded: a paho that no
longer has these names connects the way paho itself does, and says so in the
log once.
"""

from __future__ import annotations

import logging
import socket
from typing import Any

logger = logging.getLogger("homecore_plugin_sdk")

_METHOD = "_create_socket_connection"
_said = False


def _say_once(why: str) -> None:
    global _said
    if _said:
        return
    _said = True
    logger.warning(
        "This paho-mqtt connects in a way the SDK does not know (%s), so the connection to "
        "homeCore's broker is made paho's own way, which binds a socket to port 0 first. "
        "That works unless homeCore keeps this plugin to its own folder (containment), where "
        "the bind is refused and the plugin cannot connect: update homecore-plugin-sdk",
        why,
    )


def client_class(mqtt: Any) -> Any:
    """``mqtt.Client``, or a subclass of it that connects without the bind."""
    base = getattr(mqtt, "Client", None)
    if not isinstance(base, type):
        return base  # a stand-in in a test: nothing to change
    if not callable(getattr(base, _METHOD, None)):
        _say_once(f"it has no {_METHOD}")
        return base

    class UnboundClient(base):  # type: ignore[misc, valid-type]
        def _create_socket_connection(self) -> socket.socket:
            try:
                plain = (
                    self._bind_address == ""
                    and self._bind_port == 0
                    and not self._get_proxy()
                )
                addr = (self._host, self._port)
                timeout = self._connect_timeout
            except AttributeError as exc:
                _say_once(str(exc))
                return super()._create_socket_connection()
            if not plain:
                # Someone asked for a source address or a proxy: paho's way.
                return super()._create_socket_connection()
            return socket.create_connection(addr, timeout=timeout)

        def loop(self, timeout: float = 1.0) -> Any:
            try:
                if self._sockpairR is None or self._sockpairW is None:
                    self._reset_sockets(sockpair_only=True)
                    mine, theirs = socket.socketpair()
                    mine.setblocking(False)
                    theirs.setblocking(False)
                    self._sockpairR, self._sockpairW = mine, theirs
            except (AttributeError, TypeError) as exc:
                _say_once(str(exc))
            except OSError as exc:
                # No socket pair to be had here: paho makes its own.
                _say_once(f"socket.socketpair() failed: {exc}")
            return super().loop(timeout)

    return UnboundClient
