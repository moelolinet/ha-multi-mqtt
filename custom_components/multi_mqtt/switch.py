"""Support for MQTT switches in the Multi MQTT integration."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.switch import (
    DEVICE_CLASSES_SCHEMA as SWITCH_DEVICE_CLASSES_SCHEMA,
)
from homeassistant.components.switch import DOMAIN as SWITCH_DOMAIN
from homeassistant.components.switch import SwitchEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_DEVICE_CLASS,
    CONF_ICON,
    CONF_NAME,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import (
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    DEFAULT_PAYLOAD_OFF,
    DEFAULT_PAYLOAD_ON,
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
    payload_to_optional_bool,
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_subscribe_topic,
    write_state_request,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = SWITCH_DOMAIN
PARALLEL_UPDATES = 0

#: The JSON key of a combined switch state payload.
JSON_STATE_KEY: Final = "state"

DEFAULT_NAME: Final = "MQTT Switch"

#: The payloads announcing that a switch is on / off (defaults: payload_on/off).
CONF_STATE_ON: Final = "state_on"
CONF_STATE_OFF: Final = "state_off"

#: Attributes the ``json_attributes_topic`` of a switch may not override.
SWITCH_ATTRIBUTES_BLOCKED: Final = frozenset(
    {"device_class", "icon", "supported_features"}
)


def _state_payload(config: Mapping[str, Any], key: str, fallback_key: str) -> str:
    """Return the state payload for *key*, falling back to the command payload.

    Like the official integration, ``state_on``/``state_off`` default to
    ``payload_on``/``payload_off``; the defaults are resolved here instead of
    through the schema because the schema defaults are not applied reliably
    while the shared schema is still under construction.
    """
    value = config.get(key)
    if value is None:
        value = config.get(fallback_key, DEFAULT_PAYLOAD_ON)
    return str(value)


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_COMMAND_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_DEVICE_CLASS): vol.Any(SWITCH_DEVICE_CLASSES_SCHEMA, None),
        vol.Optional(CONF_ICON): vol.Any(string, None),
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): boolean,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): string,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): string,
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): QOS_SCHEMA,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): boolean,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_STATE_OFF): string,
        vol.Optional(CONF_STATE_ON): string,
        vol.Optional(CONF_VALUE_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_ENCODING): string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttSwitch(MultiMqttPlatformEntity, RestoreEntity, SwitchEntity):
    """Representation of a switch that is controlled through MQTT."""

    _platform_domain = SWITCH_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = SWITCH_DOMAIN + ".{}"
    _attributes_extra_blocked = (
        SWITCH_ATTRIBUTES_BLOCKED | MULTI_MQTT_ATTRIBUTES_BLOCKED
    )

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the switch."""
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
        """(Re)initialise the switch from *config*."""
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        # A switch without a state topic never reports its state back, so every
        # state this integration shows for it is an assumption.
        self._optimistic = bool(
            config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC)
        ) or not config.get(CONF_STATE_TOPIC)
        self._payloads = {
            CONF_PAYLOAD_ON: str(config.get(CONF_PAYLOAD_ON, DEFAULT_PAYLOAD_ON)),
            CONF_PAYLOAD_OFF: str(config.get(CONF_PAYLOAD_OFF, DEFAULT_PAYLOAD_OFF)),
            CONF_STATE_ON: _state_payload(config, CONF_STATE_ON, CONF_PAYLOAD_ON),
            CONF_STATE_OFF: _state_payload(config, CONF_STATE_OFF, CONF_PAYLOAD_OFF),
        }
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_icon = config.get(CONF_ICON)

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the switch from one incoming state message."""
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
                "Switch %s received an unexpected state payload: %s",
                self.entity_id,
                payload,
            )
            return
        self._update_state(state)

    def _state_from_payload(self, payload: str) -> bool | None:
        """Return the on/off state described by a plain or JSON payload."""
        payloads = self._payloads
        state = payload_to_optional_bool(
            payload,
            payloads[CONF_STATE_ON],
            payloads[CONF_STATE_OFF],
        )
        if state is not None:
            return state
        parsed = parse_json_dict(payload)
        if parsed is None:
            return None
        value = parsed.get(JSON_STATE_KEY)
        if value is None:
            return None
        return payload_to_optional_bool(
            str(value),
            payloads[CONF_STATE_ON],
            payloads[CONF_STATE_OFF],
        )

    @callback
    def _update_state(self, state: bool) -> None:
        """Store the on/off *state* and write it."""
        self._attr_is_on = state
        write_state_request(self)

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state topic subscription."""
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._state_message_received,
            {"_attr_is_on"},
        )

    async def async_added_to_hass(self) -> None:
        """Restore the previous state when the switch is optimistic."""
        await super().async_added_to_hass()
        if not self._optimistic:
            return
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        if last_state.state == "on":
            self._attr_is_on = True
        elif last_state.state == "off":
            self._attr_is_on = False

    async def _async_turn(self, turn_on: bool) -> None:
        """Publish the payload that turns the switch on or off."""
        command_topic = self._config.get(CONF_COMMAND_TOPIC)
        if command_topic is None:
            error = f"Switch {self.entity_id} has no {CONF_COMMAND_TOPIC} configured"
            raise HomeAssistantError(error)
        key = CONF_PAYLOAD_ON if turn_on else CONF_PAYLOAD_OFF
        payload = render_command_or_none(self._command_template, self._payloads[key])
        await self.async_publish(
            str(command_topic),
            payload,
            int(self._config.get(CONF_QOS, DEFAULT_QOS)),
            bool(self._config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            self._config.get(CONF_ENCODING),
        )
        if self._optimistic:
            self._update_state(turn_on)

    async def async_turn_on(self, **kwargs: Any) -> None:
        """Turn the switch on."""
        await self._async_turn(True)

    async def async_turn_off(self, **kwargs: Any) -> None:
        """Turn the switch off."""
        await self._async_turn(False)

    async def async_toggle(self, **kwargs: Any) -> None:
        """Toggle the switch."""
        await self._async_turn(not self.is_on)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT switch platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttSwitch, MqttSwitch
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT switch from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttSwitch
    )
