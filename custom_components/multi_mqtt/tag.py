"""Tag scanner support for the Multi MQTT integration.

A ``tag:`` block of a hub (or a ``<prefix>/tag/<object_id>/config`` discovery
payload) subscribes to *topic* on the hub and scans every matching payload as
a tag.  This mirrors the behaviour of the official MQTT tag platform: scanning
raises the ``tag_scanned`` event through
:func:`homeassistant.components.tag.async_scan_tag`; the payload (optionally
filtered by ``payload_value`` and extracted with ``value_template``) becomes
the tag id, and the scan is attributed to the device of the payload when the
discovery message carries a ``device`` section.

Tag scanners are not entities, so this module registers them on the hub
instead of on an entity platform.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Coroutine, Mapping
from typing import Any, Final, cast

import voluptuous as vol
from homeassistant.components import tag
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import dispatcher as ha_dispatcher
from homeassistant.helpers.typing import ConfigType

from .config_schema import (
    DEVICE_INFO_SCHEMA,
    cv,
    valid_subscribe_topic_strict,
)
from .const import (
    CONF_DEVICE,
    CONF_QOS,
    CONF_TOPIC,
    CONF_VALUE_TEMPLATE,
    SIGNAL_DISCOVERY_REMOVE,
    SIGNAL_DISCOVERY_UPDATE,
)
from .discovery import existing_discovery_payloads
from .entity import MqttValueTemplate, device_info_from_specifications
from .hub import MultiMqttHub

_LOGGER = logging.getLogger(__name__)

CONF_PAYLOAD_VALUE = "payload_value"
CONF_DEVICE_ID = "device_id"

#: Key the discovery engine copies the ``topic`` of a *component* of a device
#: payload to, because that payload carries its discovery topic under ``topic``.
CONF_COMPONENT_TOPIC: Final = "_cmp_topic"

#: Schema of one ``tag:`` YAML block / discovery payload.
TAG_SCHEMA = vol.Schema(
    {
        vol.Optional(CONF_TOPIC): valid_subscribe_topic_strict,
        vol.Optional(CONF_COMPONENT_TOPIC): valid_subscribe_topic_strict,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_PAYLOAD_VALUE): cv.string,
        vol.Optional(CONF_DEVICE_ID): cv.string,
        vol.Optional(CONF_QOS, default=0): vol.All(
            vol.Coerce(int), vol.Range(min=0, max=2)
        ),
        vol.Optional(CONF_DEVICE): DEVICE_INFO_SCHEMA,
    },
    extra=vol.ALLOW_EXTRA,
)


def _topic_part_hash_of(config: Mapping[str, Any]) -> str | None:
    """Return the hash of the discovery topic one payload came in on.

    The discovery engine records it in the payload of every component it books
    (``_payload_part_hash``); a payload that predates that, or a payload whose
    platform of the topic is known but whose own topic is remembered only as the
    place the payload arrived, is recomputed from those.
    """

    async def _unused() -> None:  # pragma: no cover - documents the closure rule
        return None

    recorded = config.get("_payload_part_hash")
    if isinstance(recorded, str) and recorded:
        return recorded
    return None


def scanner_topic(config: Mapping[str, Any]) -> str | None:
    """Return the topic the tag of one configuration arrives on.

    A YAML block and a classic payload name it ``topic``; a component of a device
    payload has that key taken by the discovery topic of the whole payload, so
    the engine copies its value to ``_cmp_topic``.
    """
    for key in (CONF_COMPONENT_TOPIC, CONF_TOPIC):
        value = config.get(key)
        if isinstance(value, str) and value:
            return value
    return None


class MultiMqttTagScanner:
    """Turn MQTT messages on one hub into scanned tags."""

    def __init__(
        self, hass: HomeAssistant, hub: MultiMqttHub, config: ConfigType
    ) -> None:
        """Initialise the scanner."""
        validated = TAG_SCHEMA(dict(config))
        self.hass = hass
        self.hub = hub
        tag_topic = scanner_topic(config) or scanner_topic(validated)
        if tag_topic is None:
            msg = "tag scanner configuration without a topic"
            raise vol.Invalid(msg)
        validated[CONF_TOPIC] = tag_topic
        # ``TAG_SCHEMA`` renames the topic of the payload when the payload spelled
        # it the way a component of a device payload spells it, so the key the
        # value ended up under is not known here.  Everything else the payload
        # carries is kept as it is, because it is what the discovery engine
        # retracts the component by: the device (which attributes a scanned tag to
        # it), the identity of the component, and the hashes the payload books it
        # under -- next to the hash of its own identity, a component of an
        # aggregate payload carries the hash of the payload it travelled in.
        self.config: dict[str, Any] = {
            **dict(config),
            **{
                key: value
                for key, value in validated.items()
                if key != CONF_COMPONENT_TOPIC
            },
        }
        self.config[CONF_TOPIC] = tag_topic
        # The registry of the hub is keyed by this topic, which is what the
        # device trigger platform and the scanned event look a scanner up by.
        self.topic: str = tag_topic
        self.payload_value: str | None = validated.get(CONF_PAYLOAD_VALUE)
        self.qos: int = int(validated.get(CONF_QOS, 0))
        self._device_id: str | None = validated.get(CONF_DEVICE_ID)
        self._device_spec: dict[str, Any] | None = validated.get(CONF_DEVICE) or (
            config.get(CONF_DEVICE)
            if isinstance(config.get(CONF_DEVICE), dict)
            else None
        )
        value_template = validated.get(CONF_VALUE_TEMPLATE)
        self._value_template = MqttValueTemplate(value_template)
        self._unsub: CALLBACK_TYPE | None = None
        self._pending_unsubscribes: list[asyncio.Task[None]] = []

    async def async_subscribe(self) -> None:
        """Start listening on the hub."""
        if self._unsub is not None:
            return
        self._unsub = await self.hub.async_subscribe(
            self.topic, self._async_message_received, qos=self.qos
        )

    def async_unsubscribe(self) -> None:
        """Stop listening on the hub.

        The unsubscribe of the hub is a coroutine, so it is scheduled on the
        loop instead of being called as a plain function, which would leave the
        coroutine unawaited and the subscription alive.
        """
        if self._unsub is not None:
            unsubscribe, self._unsub = self._unsub, None
            if inspect.isawaitable(unsubscribe):
                self._pending_unsubscribes.append(
                    self.hass.async_create_task(
                        cast("Coroutine[Any, Any, None]", unsubscribe)
                    )
                )

    async def async_apply_config(self, config: ConfigType) -> None:
        """Replace the configuration in place (discovery update).

        The subscription of the previous configuration is awaited closed before
        the new one is opened: an unsubscribe scheduled as a task would still be
        pending when the caller inspects the hub, and a payload that moved to
        another topic would leave the subscription of the old topic alive.
        """
        old_topic = self.topic
        self.async_unsubscribe()
        await self._async_wait_pending_unsubscribe()
        self.__init__(self.hass, self.hub, config)  # re-validate
        if old_topic != self.topic:
            hub_scanners = self.hub.tag_scanners
            if isinstance(hub_scanners, dict):
                hub_scanners.pop(old_topic, None)
        await self.async_subscribe()
        self.hub.async_add_tag_scanner(self.topic, self)

    async def _async_wait_pending_unsubscribe(self) -> None:
        """Wait until every unsubscribe this scanner scheduled has finished.

        The hub closes a subscription through a coroutine, and it removes the
        merged broker subscription the moment its last listener goes.  Waiting for
        those tasks is what keeps the scanner from opening the subscription of the
        new topic and having the old one -- which is the same topic when the
        payload did not move -- taken down again by a pending unsubscribe.
        """
        if self._pending_unsubscribes:
            pending, self._pending_unsubscribes = self._pending_unsubscribes, []
            await asyncio.gather(*pending)
        await self.hass.async_block_till_done()

    @callback
    def _async_message_received(
        self, topic: str, payload: bytes | None, qos: int, retain: bool
    ) -> None:
        """Handle one message on the configured topic."""
        if payload is None:
            return
        text = payload.decode("utf-8", "replace")
        if self.payload_value is not None and text != self.payload_value:
            return
        rendered = self._value_template.async_render_with_possible_json_value(
            text, None
        )
        if rendered is None or rendered == "":
            return
        self.hass.async_create_task(self._async_scan(str(rendered)))

    async def _async_scan(self, tag_id: str) -> None:
        """Raise the ``tag_scanned`` event for *tag_id*."""
        device_id = self._async_resolve_device_id()
        try:
            await tag.async_scan_tag(self.hass, tag_id, device_id)
        except HomeAssistantError as err:
            _LOGGER.warning("Could not scan tag %s: %s", tag_id, err)

    def _async_resolve_device_id(self) -> str | None:
        """Return the device id this scanner belongs to (when configured)."""
        if self._device_id is not None:
            return self._device_id
        if self._device_spec is None:
            return None
        # The device block of a payload is written the same way for every
        # platform; the shared helper normalises it (a scalar identifier, the
        # pairing of the connection entries, the domain of the via device) and
        # with it the lookup keys of the registry.
        device_info = device_info_from_specifications(self._device_spec)
        if device_info is None:
            return None
        device = dr.async_get(self.hass).async_get_device(
            identifiers=device_info.get("identifiers"),
            connections=device_info.get("connections"),
        )
        if device is None:
            return None
        return device.id


async def async_setup_hub(hass: HomeAssistant, hub: MultiMqttHub) -> None:
    """Create the YAML tag scanners of *hub* and follow discovery."""
    from . import yaml as mm_yaml

    for config in mm_yaml.yaml_tag_configs(hub):
        await _async_add_scanner(hass, hub, config)

    # Tag scanners are not entities, so a discovery payload that arrived before
    # this module started listening has to be replayed by the module itself;
    # the payloads of the device components are enriched with the device of the
    # enclosing payload, which is what attributes a scanned tag to a device.
    for config in existing_discovery_payloads(hub, "tag").values():
        await _async_add_scanner(hass, hub, dict(config))

    # Discovery has to hold payloads back until this module listens for them:
    # otherwise a payload that arrives while the platforms of the hub are still
    # loading would be dispatched to nobody and lost until the broker resends it.
    # The engine may not exist at all (discovery disabled for this hub, or the
    # options that switch it on applied after this point), in which case there is
    # nothing to hold back.
    if hub.discovery is not None:
        hub.discovery.async_mark_platforms_ready()

    hub.async_add_cleanup(
        ha_dispatcher.async_dispatcher_connect(
            hass,
            SIGNAL_DISCOVERY_UPDATE.format(hub_id=hub.hub_id),
            _async_handle_discovery_bound(hass, hub),
        )
    )
    hub.async_add_cleanup(
        ha_dispatcher.async_dispatcher_connect(
            hass,
            SIGNAL_DISCOVERY_REMOVE.format(hub_id=hub.hub_id),
            _async_handle_remove_bound(hass, hub),
        )
    )


@callback
def _async_handle_discovery_bound(
    hass: HomeAssistant, hub: MultiMqttHub
) -> CALLBACK_TYPE:
    """Return a loop bound dispatcher callback for tag discovery payloads.

    ``async_dispatcher_connect`` runs a plain function on the thread that sends
    the signal, which for the paho network thread would mean calling
    ``hass.async_create_task`` from a foreign thread; binding the callback to
    the event loop fixes that.
    """

    @callback
    def _handle(platform: str, config: dict[str, Any]) -> None:
        _async_handle_discovery(hass, hub, platform, config)

    return _handle


def _scanner_id(config: Mapping[str, Any]) -> str | None:
    """Return the id one tag payload identifies itself with.

    A classic payload carries a ``unique_id``; the discovery engine copies that
    key from the position id of a component that has none, so a component of a
    device payload is found again by either spelling.
    """
    for key in ("unique_id", "_cmp_id"):
        value = config.get(key)
        if isinstance(value, str) and value:
            return value
    return None


@callback
def _async_handle_remove_bound(hass: HomeAssistant, hub: MultiMqttHub) -> CALLBACK_TYPE:
    """Return a loop bound dispatcher callback for retracted tag payloads."""

    @callback
    def _handle(platform: str, discovery_hash: str) -> None:
        if platform != "tag":
            return
        for topic, scanner in list(hub.tag_scanners.items()):
            if not isinstance(scanner, MultiMqttTagScanner):
                continue
            # A component of a device payload is booked under the hash of its own
            # identity and, next to it, under the hash the payload gives it when it
            # travels alone; a classic payload has only the first.  The scanner
            # remembers the spelling of the payload that created it, and the hash
            # of the topic is what an empty payload or a shrinking payload sends, so
            # a retraction that names the topic retracts the scanner too.
            scanner_hashes = {
                scanner.config.get("discovery_hash"),
                *(scanner.config.get("extra_discovery_hashes") or ()),
                _topic_part_hash_of(scanner.config),
            }
            if discovery_hash not in scanner_hashes:
                continue
            # The scanner is no longer part of the hub the moment its payload is
            # retracted: the lookup of a device trigger and the unsubscribe of the
            # hub must not find a scanner whose discovery is gone, even while its
            # (asynchronous) unsubscribe is still on its way.
            hub_scanners = hub.tag_scanners
            if isinstance(hub_scanners, dict) and hub_scanners.get(topic) is scanner:
                hub_scanners.pop(topic, None)
            scanner.async_unsubscribe()

    return _handle


@callback
def _async_handle_discovery(
    hass: HomeAssistant, hub: MultiMqttHub, platform: str, config: dict[str, Any]
) -> None:
    """Create or update the tag scanner described by one discovery payload."""
    if platform != "tag":
        return

    async def _async_add() -> None:
        try:
            await _async_add_scanner(hass, hub, config)
        except vol.Invalid:
            _LOGGER.warning("Invalid tag discovery payload: %s", config)

    hass.async_create_task(_async_add())


async def _async_add_scanner(
    hass: HomeAssistant, hub: MultiMqttHub, config: ConfigType
) -> None:
    """Create (or replace) the scanner for one ``tag:`` block."""
    if scanner_topic(config) is None:
        _LOGGER.warning(
            "Ignoring multi_mqtt tag configuration without a topic: %s", config
        )
        return
    try:
        scanner = MultiMqttTagScanner(hass, hub, config)
    except vol.Invalid as err:
        _LOGGER.warning(
            "Invalid multi_mqtt tag configuration %s: %s",
            config,
            vol.humanize_error(dict(config), err),
        )
        return
    # A payload that already has a scanner is applied to that scanner, even
    # when it moved to another topic: keeping one scanner per payload is what
    # stops a device payload (whose components carry the payload hash of the
    # enclosing topic) from adding a second scanner every time the payload is
    # republished.  A payload that only names itself by a unique id, on the
    # other hand, is the same scanner on two different topics only when the
    # discovery hash says so, because two authors may reuse one unique id.
    component_id = _scanner_id(config)
    payload_hash = config.get("discovery_hash")
    for existing in list(hub.tag_scanners.values()):
        if component_id is None:
            break
        if payload_hash is None:
            # a YAML block has no hash; the payload it came from is its identity
            pass
        elif existing.config.get("discovery_hash") not in (None, payload_hash):
            continue
        if (
            isinstance(existing, MultiMqttTagScanner)
            and _scanner_id(existing.config) == component_id
        ):
            # ``async_apply_config`` re-subscribes the scanner and moves it to
            # the topic of the new payload, so the update never leaves the
            # subscription of the previous configuration behind.
            await existing.async_apply_config(dict(config))
            return

    # subscribe right away: a discovered scanner listens on its topic the moment
    # its payload arrives, like the entity of any other platform does
    await scanner.async_subscribe()
    hub.async_add_tag_scanner(scanner.topic, scanner)


@callback
def async_unload_hub(hass: HomeAssistant, hub: MultiMqttHub) -> None:
    """Unsubscribe every tag scanner of *hub*."""
    for scanner in list(hub.tag_scanners.values()):
        if isinstance(scanner, MultiMqttTagScanner):
            scanner.async_unsubscribe()


__all__ = [
    "TAG_SCHEMA",
    "MultiMqttTagScanner",
    "async_setup_hub",
    "async_unload_hub",
]
