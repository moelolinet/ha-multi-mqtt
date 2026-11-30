"""Compatibility helpers for static type checkers.

``MessageData`` carries the raw payload of one incoming MQTT message.  The
platform modules decode it through ``payload_text``/``payload_bytes`` below
rather than ad-hoc casts: the payload is ``bytes`` for the platforms that ask
the client for the raw encoding and ``str`` for the text platforms, or
``None`` when the broker sent an empty payload.  The producers of
``MessageData`` guarantee this at runtime; the helpers only make the
discrimination visible to mypy and pyright.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .client import MessageData


def payload_text(msg: MessageData) -> str | None:
    """Return the payload of *msg* as text, or ``None`` when it is absent."""
    payload = msg.payload
    if payload is None or isinstance(payload, str):
        return payload
    return payload.decode("utf-8", "replace")


def payload_bytes(msg: MessageData) -> bytes | None:
    """Return the payload of *msg* as raw bytes, encoding text when needed."""
    payload = msg.payload
    if payload is None or isinstance(payload, bytes):
        return payload
    return payload.encode("utf-8")
