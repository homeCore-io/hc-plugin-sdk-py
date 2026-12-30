"""How large a message may be.

homeCore's broker hangs up on a client that sends a packet larger than its
limit, within milliseconds. paho keeps a QoS 1 message it has no answer for
and sends it again on the next connection, so one oversize message cost every
connection from then on: connect, send, hang-up, for as long as the plugin
ran. Seen from outside it looked like another client taking the plugin's id.

So a message that does not fit is refused on this side, before paho has it:
:func:`check_fits` logs it and raises :class:`MessageTooLargeError`.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

#: The largest MQTT packet this SDK sends, the same as the Rust SDK's. It is
#: what homeCore's broker accepts (its ``max_payload_size``).
MAX_PUBLISH_BYTES = 256 * 1024


class MessageTooLargeError(ValueError):
    """A message was not sent: it is larger than homeCore's broker accepts
    (:data:`MAX_PUBLISH_BYTES`). Send less on that topic."""


def wire_size(topic: str, payload: str | bytes | bytearray) -> int:
    """The size of a publish as a packet: the payload, the topic, and the
    fixed header (at most 5), topic length (2) and packet id (2)."""
    if isinstance(payload, str):
        body = len(payload) if payload.isascii() else len(payload.encode("utf-8"))
    else:
        body = len(payload)
    return body + len(topic.encode("utf-8")) + 9


def fits(topic: str, payload: str | bytes | bytearray) -> bool:
    """Whether a publish of *payload* on *topic* is one the broker accepts."""
    return wire_size(topic, payload) <= MAX_PUBLISH_BYTES


def check_fits(topic: str, payload: str | bytes | bytearray) -> None:
    """Refuse a publish larger than :data:`MAX_PUBLISH_BYTES`: say so, naming
    the topic and the sizes, and raise :class:`MessageTooLargeError`."""
    size = wire_size(topic, payload)
    if size <= MAX_PUBLISH_BYTES:
        return
    logger.error(
        "Not sending a message of %d bytes on %s: homeCore's broker accepts at most %d, "
        "and a larger one would cost the connection. It is refused here and the caller "
        "gets an error; the message must be made smaller",
        size,
        topic,
        MAX_PUBLISH_BYTES,
    )
    raise MessageTooLargeError(
        f"{topic}: {size} bytes is more than homeCore's broker accepts ({MAX_PUBLISH_BYTES})"
    )
