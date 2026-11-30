"""The ``multi_mqtt.dump`` service: capture messages of one hub to a file.

The official integration shells out to a py-MQTT3 based helper.  To keep this
integration free of extra dependencies the capture is implemented on top of the
hub subscription API: messages are collected in a bounded list and written as
JSON lines once the capture window has passed.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
from datetime import timedelta
from pathlib import Path
from typing import Any

from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.util import dt as dt_util

from .client import MessageData
from .const import ATTR_QOS, ATTR_RETAIN, ATTR_TOPIC
from .hub import MultiMqttHub

_LOGGER = logging.getLogger(__name__)

#: Maximum number of messages one dump records; the remainder is counted and
#: reported so a flood on a wildcard topic cannot eat all memory.
MAX_DUMP_MESSAGES = 10000

#: Longest capture window, so a forgotten service call cannot keep a
#: subscription alive forever.
MAX_DUMP_DURATION = timedelta(minutes=10)
MAX_DUMP_DURATION_SECONDS = int(MAX_DUMP_DURATION.total_seconds()) - 1


class DumpError(HomeAssistantError):
    """Raised when a message dump cannot be captured or written."""


class MessageDump:
    """Collect the messages of one ``dump`` call."""

    def __init__(
        self,
        hub: MultiMqttHub,
        topic: str,
        max_messages: int = 100,
        filename: str | None = None,
    ) -> None:
        """Initialize the capture."""
        self.hub = hub
        self.topic = topic
        self.max_messages = min(max_messages, MAX_DUMP_MESSAGES)
        self.filename = filename
        self.messages: list[dict[str, Any]] = []
        self.dropped = 0
        self._unsub: Any = None

    @property
    def captured(self) -> int:
        """Return how many messages were recorded so far."""
        return len(self.messages)

    async def async_start(self) -> None:
        """Subscribe to the topic filter on the hub."""
        self._unsub = await self.hub.async_subscribe(
            self.topic, self._on_message, qos=0
        )

    @callback
    def _on_message(
        self, topic: str, payload: bytes | None, qos: int, retain: bool
    ) -> None:
        """Adapt the hub listener signature to :meth:`_record`."""
        self._record(MessageData(topic, payload, qos, retain))

    @callback
    def _record(self, msg: MessageData) -> None:
        """Record one arriving message."""
        if len(self.messages) >= self.max_messages:
            self.dropped += 1
            return
        self.messages.append(
            {
                ATTR_TOPIC: msg.topic,
                "payload": _decode(msg),
                ATTR_QOS: msg.qos,
                ATTR_RETAIN: msg.retain,
                "timestamp": dt_util.utcnow().isoformat(),
            }
        )

    async def async_stop(self) -> None:
        """Unsubscribe; safe to call more than once."""
        if self._unsub is None:
            return
        unsubscribe, self._unsub = self._unsub, None
        with contextlib.suppress(Exception):
            result = unsubscribe()
            if inspect.isawaitable(result):
                await result

    def write(self, path: Path) -> Path:
        """Write the capture as JSON lines and return the path written to."""
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("w", encoding="utf-8") as handle:
                for record in self.messages:
                    handle.write(json.dumps(record, ensure_ascii=False) + chr(10))
        except OSError as err:
            raise DumpError(f"Cannot write the dump file: {err}") from err
        return path


def _decode(msg: MessageData) -> str | None:
    """Return the payload as text, describing binary payloads instead."""
    if msg.payload is None:
        return None
    try:
        return msg.payload.decode("utf-8")
    except UnicodeDecodeError:
        return f"<{len(msg.payload)} bytes of binary data>"


def dump_path(hass: HomeAssistant, filename: str | None, topic: str) -> Path:
    """Return the file a dump is written to, inside the HA config directory."""
    if filename:
        path = Path(hass.config.path(filename))
        if path.suffix not in (".jsonl", ".logl", ".txt"):
            path = path.with_suffix(path.suffix + ".jsonl")
        return path
    safe = "".join(
        character if character.isalnum() or character in "-_" else "_"
        for character in topic
    )
    stamp = dt_util.utcnow().strftime("%Y%m%dT%H%M%S")
    return Path(hass.config.path(f"multi_mqtt_dump_{safe}_{stamp}.jsonl"))


async def async_dump(
    hass: HomeAssistant,
    hub: MultiMqttHub,
    topic: str,
    duration_seconds: int,
    max_messages: int,
    filename: str | None = None,
) -> Path:
    """Capture *topic* on *hub* and return the file holding the messages."""
    if not 1 <= max_messages <= MAX_DUMP_MESSAGES:
        raise DumpError(f"max_messages must be between 1 and {MAX_DUMP_MESSAGES}")
    if not 1 <= duration_seconds <= MAX_DUMP_DURATION_SECONDS:
        raise DumpError(
            f"duration must be between 1 and {MAX_DUMP_DURATION_SECONDS} seconds"
        )
    dump = MessageDump(hub, topic, max_messages, filename)
    await dump.async_start()
    try:
        await asyncio.sleep(duration_seconds)
    finally:
        await dump.async_stop()
    try:
        path = await hass.async_add_executor_job(
            dump.write, dump_path(hass, filename, topic)
        )
    except OSError as err:  # pragma: no cover - defensive
        raise DumpError(f"Cannot write the dump file: {err}") from err
    _LOGGER.log(
        logging.INFO if dump.captured else logging.WARNING,
        "Captured %s message(s) of %s on hub %s into %s (%s dropped)",
        dump.captured,
        topic,
        hub.name,
        path.name,
        dump.dropped,
    )
    return path
