"""Support for MQTT locks in the Multi MQTT integration."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.lock import DOMAIN as LOCK_DOMAIN
from homeassistant.components.lock import LockEntity, LockEntityFeature, LockState
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_CODE,
    CONF_DEVICE_CLASS,
    CONF_NAME,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import (
    QOS_SCHEMA,
    TEMPLATE_VALIDATOR,
    boolean,
    register_platform_schema,
    string,
)
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_ENCODING,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
    DEFAULT_QOS,
    DEFAULT_RETAIN,
)
from .entity import (
    CONF_OPTIMISTIC,
    DEFAULT_OPTIMISTIC,
    MULTI_MQTT_ATTRIBUTES_BLOCKED,
    MqttCommandTemplate,
    MqttValueTemplate,
    MqttValueTemplateError,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    check_state_too_long,
    make_discovery_schema,
    parse_json_dict,
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_subscribe_topic,
    write_state_request,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = LOCK_DOMAIN
PARALLEL_UPDATES = 0

#: Keys describing the state and command payloads of a lock.
CONF_STATE_LOCKED: Final = "state_locked"
CONF_STATE_LOCKING: Final = "state_locking"
CONF_STATE_UNLOCKED: Final = "state_unlocked"
CONF_STATE_UNLOCKING: Final = "state_unlocking"
CONF_STATE_JAMMED: Final = "state_jammed"
CONF_PAYLOAD_LOCK: Final = "payload_lock"
CONF_PAYLOAD_UNLOCK: Final = "payload_unlock"
CONF_PAYLOAD_OPEN: Final = "payload_open"

#: The JSON keys of a combined lock state payload.
JSON_STATE_KEY: Final = "state"
JSON_ACTION_KEY: Final = "action"
JSON_CODE_KEY: Final = "code"

DEFAULT_NAME: Final = "MQTT Lock"
DEFAULT_PAYLOAD_LOCK: Final = "LOCK"
DEFAULT_PAYLOAD_UNLOCK: Final = "UNLOCK"
DEFAULT_PAYLOAD_OPEN: Final = "OPEN"
DEFAULT_STATE_LOCKED: Final = LockState.LOCKED.value
DEFAULT_STATE_LOCKING: Final = LockState.LOCKING.value
DEFAULT_STATE_UNLOCKED: Final = LockState.UNLOCKED.value
DEFAULT_STATE_UNLOCKING: Final = LockState.UNLOCKING.value
DEFAULT_STATE_JAMMED: Final = LockState.JAMMED.value

#: Attributes the ``json_attributes_topic`` of a lock may not override.
LOCK_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        "changed_by",
        "code_format",
        "code_format_matches",
        "device_class",
        "supported_features",
    }
)

#: The lock device classes accepted by the official platform.
_DEVICE_CLASS_SCHEMA: Final = vol.Any(
    vol.All(vol.Lower, vol.In({"deadbolt", "door", "garage", "gate", "lock"})), None
)


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_COMMAND_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_DEVICE_CLASS): _DEVICE_CLASS_SCHEMA,
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): boolean,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_STATE_UNLOCKED): string,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_STATE_LOCKED): string,
        vol.Optional(CONF_PAYLOAD_LOCK, default=DEFAULT_PAYLOAD_LOCK): vol.Any(
            string, None
        ),
        vol.Optional(CONF_PAYLOAD_UNLOCK, default=DEFAULT_PAYLOAD_UNLOCK): vol.Any(
            string, None
        ),
        vol.Optional(CONF_PAYLOAD_OPEN, default=DEFAULT_PAYLOAD_OPEN): vol.Any(
            string, None
        ),
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): QOS_SCHEMA,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): boolean,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_STATE_LOCKED, default=DEFAULT_STATE_LOCKED): string,
        vol.Optional(CONF_STATE_LOCKING, default=DEFAULT_STATE_LOCKING): string,
        vol.Optional(CONF_STATE_UNLOCKED, default=DEFAULT_STATE_UNLOCKED): string,
        vol.Optional(CONF_STATE_UNLOCKING, default=DEFAULT_STATE_UNLOCKING): string,
        vol.Optional(CONF_STATE_JAMMED, default=DEFAULT_STATE_JAMMED): string,
        vol.Optional(CONF_ENCODING): string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttLock(MultiMqttPlatformEntity, RestoreEntity, LockEntity):
    """Representation of a lock that is controlled through MQTT."""

    _platform_domain = LOCK_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = LOCK_DOMAIN + ".{}"
    _attributes_extra_blocked = LOCK_ATTRIBUTES_BLOCKED | MULTI_MQTT_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the lock."""
        self._command_template: MqttCommandTemplate | None = None
        self._value_template: MqttValueTemplate | None = None
        self._optimistic: bool = True
        self._payloads: dict[str, str] = {}
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the lock from *config*."""
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        # A lock without a state topic never reports its state back, so every
        # state this integration shows for it is an assumption.
        self._optimistic = bool(
            config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC)
        ) or not config.get(CONF_STATE_TOPIC)
        self._payloads = {
            CONF_PAYLOAD_LOCK: str(config.get(CONF_PAYLOAD_LOCK, DEFAULT_PAYLOAD_LOCK)),
            CONF_PAYLOAD_UNLOCK: str(
                config.get(CONF_PAYLOAD_UNLOCK, DEFAULT_PAYLOAD_UNLOCK)
            ),
            CONF_PAYLOAD_OPEN: str(config.get(CONF_PAYLOAD_OPEN, DEFAULT_PAYLOAD_OPEN)),
            CONF_STATE_LOCKED: str(config.get(CONF_STATE_LOCKED, DEFAULT_STATE_LOCKED)),
            CONF_STATE_LOCKING: str(
                config.get(CONF_STATE_LOCKING, DEFAULT_STATE_LOCKING)
            ),
            CONF_STATE_UNLOCKED: str(
                config.get(CONF_STATE_UNLOCKED, DEFAULT_STATE_UNLOCKED)
            ),
            CONF_STATE_UNLOCKING: str(
                config.get(CONF_STATE_UNLOCKING, DEFAULT_STATE_UNLOCKING)
            ),
            CONF_STATE_JAMMED: str(config.get(CONF_STATE_JAMMED, DEFAULT_STATE_JAMMED)),
            CONF_PAYLOAD_ON: str(config.get(CONF_PAYLOAD_ON, DEFAULT_STATE_LOCKED)),
            CONF_PAYLOAD_OFF: str(config.get(CONF_PAYLOAD_OFF, DEFAULT_STATE_UNLOCKED)),
        }
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_supported_features = self._supported_features()

    def _supported_features(self, state: str | None = None) -> LockEntityFeature:
        """Return the features the configured payloads allow."""
        features = LockEntityFeature(0)
        if self._payloads[CONF_PAYLOAD_OPEN] and state != LockState.LOCKED:
            # The door latch can only be released when the lock is not locked.
            features |= LockEntityFeature.OPEN
        return features

    def _map_state(self, payload: str) -> str | None:
        """Return the lock state *payload* announces, if it announces one."""
        payloads = self._payloads
        if payload in (
            payloads[CONF_STATE_LOCKED],
            payloads[CONF_PAYLOAD_ON],
            payloads[CONF_PAYLOAD_LOCK],
        ):
            return LockState.LOCKED
        if payload in (
            payloads[CONF_STATE_UNLOCKED],
            payloads[CONF_PAYLOAD_OFF],
            payloads[CONF_PAYLOAD_UNLOCK],
        ):
            return LockState.UNLOCKED
        if payload == payloads[CONF_STATE_JAMMED]:
            return LockState.JAMMED
        if payload == payloads[CONF_STATE_LOCKING]:
            return LockState.LOCKING
        if payload == payloads[CONF_STATE_UNLOCKING]:
            return LockState.UNLOCKING
        if payload == payloads[CONF_PAYLOAD_OPEN]:
            return LockState.OPEN
        return None

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the lock from one incoming state message."""
        try:
            rendered = render_value_or_none(self._value_template, msg.payload, None)
        except MqttValueTemplateError as err:
            _LOGGER.warning("%s", err)
            return
        if rendered is None:
            return
        payload = (
            json.dumps(rendered, ensure_ascii=False)
            if isinstance(rendered, Mapping)
            else str(rendered)
        )
        if not payload:
            _LOGGER.debug("Ignoring empty state message from %s", msg.topic)
            return
        if check_state_too_long(_LOGGER, payload, self.entity_id, msg):
            return
        state = self._state_from_payload(payload)
        if state is None:
            _LOGGER.warning(
                "Lock %s received an unexpected state payload: %s",
                self.entity_id,
                payload,
            )
            return
        self._update_state(state)

    def _state_from_payload(self, payload: str) -> str | None:
        """Return the state described by a plain or JSON object state payload."""
        state = self._map_state(payload)
        if state is not None:
            return state
        parsed = parse_json_dict(payload)
        if parsed is None:
            return None
        for key in (JSON_STATE_KEY, JSON_ACTION_KEY):
            value = parsed.get(key)
            if value is None:
                continue
            mapped = self._map_state(str(value))
            if mapped is not None:
                return mapped
        if set(parsed) <= {JSON_CODE_KEY}:
            # A payload that only carries the code used for the last command
            # says nothing about the state of the lock.
            _LOGGER.debug("Ignoring lock state payload without a state: %s", payload)
        return None

    @callback
    def _update_state(self, state: str | None) -> None:
        """Store *state* in the attributes of this entity and write them."""
        self._attr_is_locking = state == LockState.LOCKING
        self._attr_is_unlocking = state == LockState.UNLOCKING
        self._attr_is_jammed = state == LockState.JAMMED
        is_locked: bool | None = None if state is None else state == LockState.LOCKED
        self._attr_is_locked = is_locked
        self._attr_supported_features = self._supported_features(state)
        write_state_request(self)

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state topic subscription."""
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._state_message_received,
            {
                "_attr_is_locked",
                "_attr_is_locking",
                "_attr_is_unlocking",
                "_attr_is_jammed",
                "_attr_supported_features",
            },
        )

    async def async_added_to_hass(self) -> None:
        """Restore the previous state when the lock works in optimistic mode."""
        await super().async_added_to_hass()
        if not self._optimistic:
            return
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        state = self._map_state(last_state.state)
        if state is not None:
            self._update_state(state)

    async def _async_send_command(self, payload_key: str, **kwargs: Any) -> None:
        """Publish one lock, unlock or open command."""
        command_topic = self._config.get(CONF_COMMAND_TOPIC)
        if command_topic is None:
            error = f"Lock {self.entity_id} has no {CONF_COMMAND_TOPIC} configured"
            raise HomeAssistantError(error)
        variables: dict[str, Any] = {ATTR_CODE: kwargs.get(ATTR_CODE) or ""}
        payload = render_command_or_none(
            self._command_template, self._payloads[payload_key], variables
        )
        await self.async_publish(
            str(command_topic),
            payload,
            int(self._config.get(CONF_QOS, DEFAULT_QOS)),
            bool(self._config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            self._config.get(CONF_ENCODING),
        )

    async def async_lock(self, **kwargs: Any) -> None:
        """Lock the lock."""
        await self._async_send_command(CONF_PAYLOAD_LOCK, **kwargs)
        if self._optimistic:
            self._update_state(LockState.LOCKED)

    async def async_unlock(self, **kwargs: Any) -> None:
        """Unlock the lock."""
        await self._async_send_command(CONF_PAYLOAD_UNLOCK, **kwargs)
        if self._optimistic:
            self._update_state(LockState.UNLOCKED)

    async def async_open(self, **kwargs: Any) -> None:
        """Open the door latch."""
        await self._async_send_command(CONF_PAYLOAD_OPEN, **kwargs)
        if self._optimistic:
            self._update_state(LockState.OPEN)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT lock platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttLock, MqttLock
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT lock from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttLock
    )
