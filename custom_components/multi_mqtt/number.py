"""Support for MQTT numbers in the Multi MQTT integration."""

from __future__ import annotations

import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components import number
from homeassistant.components.number import (
    DEFAULT_MAX_VALUE,
    DEFAULT_MIN_VALUE,
    DEFAULT_STEP,
    NumberDeviceClass,
    NumberMode,
    RestoreNumber,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_DEVICE_CLASS,
    CONF_MODE,
    CONF_NAME,
    CONF_OPTIMISTIC,
    CONF_UNIT_OF_MEASUREMENT,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.dispatcher import (
    async_dispatcher_connect,
    async_dispatcher_send,
)
from homeassistant.helpers.entity_platform import AddEntitiesCallback, EntityPlatform
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import QOS_SCHEMA, register_platform_schema
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_ENCODING,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
    SIGNAL_DISCOVERY_UPDATE,
)
from .entity import (
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    discovery_service_existing_entities,
    get_hub,
    make_discovery_schema,
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = number.DOMAIN
PARALLEL_UPDATES = 0

CONF_MIN: Final = "min"
CONF_MAX: Final = "max"
CONF_STEP: Final = "step"
CONF_PAYLOAD_RESET: Final = "payload_reset"

DEFAULT_NAME: Final = "MQTT Number"
DEFAULT_PAYLOAD_RESET: Final = "None"

MQTT_NUMBER_ATTRIBUTES_BLOCKED: Final = frozenset(
    {number.ATTR_MAX, number.ATTR_MIN, number.ATTR_STEP}
)


def validate_number_config(config: ConfigType) -> ConfigType:
    """Validate the number range of *config*, like the official platform does."""
    if config[CONF_MIN] >= config[CONF_MAX]:
        raise vol.Invalid(f"'{CONF_MAX}' must be > '{CONF_MIN}'")
    return config


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_OPTIMISTIC, default=False): cv.boolean,
        vol.Optional(CONF_RETAIN, default=False): cv.boolean,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_MIN, default=DEFAULT_MIN_VALUE): vol.Coerce(float),
        vol.Optional(CONF_MAX, default=DEFAULT_MAX_VALUE): vol.Coerce(float),
        vol.Optional(CONF_STEP, default=DEFAULT_STEP): vol.All(
            vol.Coerce(float), vol.Range(min=1e-3)
        ),
        vol.Optional(CONF_MODE, default=NumberMode.AUTO): vol.Coerce(NumberMode),
        vol.Optional(CONF_PAYLOAD_RESET, default=DEFAULT_PAYLOAD_RESET): cv.string,
        vol.Optional(CONF_DEVICE_CLASS): vol.Any(
            vol.All(vol.Lower, vol.Coerce(NumberDeviceClass)), None
        ),
        vol.Optional(CONF_UNIT_OF_MEASUREMENT): vol.Any(cv.string, None),
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_QOS, default=0): QOS_SCHEMA,
        vol.Optional(CONF_ENCODING, default="utf-8"): cv.string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_number_config
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttNumber(MultiMqttPlatformEntity, RestoreNumber, number.NumberEntity):
    """Representation of an MQTT number that is updated through one hub."""

    _platform_domain = DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = number.ENTITY_ID_FORMAT
    _attributes_extra_blocked = MQTT_NUMBER_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the number."""
        self._command_template: MqttCommandTemplate | None = None
        self._value_template: MqttValueTemplate | None = None
        self._payload_reset: str = DEFAULT_PAYLOAD_RESET
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema validating the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the number from *config*."""
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._payload_reset = str(config.get(CONF_PAYLOAD_RESET, DEFAULT_PAYLOAD_RESET))
        self._attr_assumed_state = bool(config.get(CONF_OPTIMISTIC, False))
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_mode = config.get(CONF_MODE, NumberMode.AUTO)
        self._attr_native_max_value = float(config.get(CONF_MAX, DEFAULT_MAX_VALUE))
        self._attr_native_min_value = float(config.get(CONF_MIN, DEFAULT_MIN_VALUE))
        self._attr_native_step = float(config.get(CONF_STEP, DEFAULT_STEP))
        self._attr_native_unit_of_measurement = config.get(CONF_UNIT_OF_MEASUREMENT)

    @callback
    def _message_received(self, msg: MessageData) -> None:
        """Update the value from one incoming state message."""
        rendered = render_value_or_none(self._value_template, msg.payload)
        payload = "" if rendered is None else str(rendered)
        if not payload.strip():
            _LOGGER.debug("Ignoring empty state update from '%s'", msg.topic)
            return
        num_value: int | float | None
        try:
            if payload == self._payload_reset:
                num_value = None
            elif payload.isnumeric():
                num_value = int(payload)
            else:
                num_value = float(payload)
        except ValueError:
            _LOGGER.warning("Payload '%s' is not a Number", msg.payload)
            return
        if num_value is not None and (
            num_value < self.native_min_value or num_value > self.native_max_value
        ):
            _LOGGER.error(
                "Invalid value for %s: %s (range %s - %s)",
                self.entity_id,
                num_value,
                self.native_min_value,
                self.native_max_value,
            )
            return
        self._attr_native_value = num_value

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state topic subscription."""
        if not self.add_subscription(
            CONF_STATE_TOPIC, self._message_received, {"_attr_native_value"}
        ):
            # Without a state topic the value is never reported back.
            self._attr_assumed_state = True

    async def async_added_to_hass(self) -> None:
        """Restore the last value when the number works in optimistic mode."""
        await super().async_added_to_hass()
        if self._attr_assumed_state and (
            last_number_data := await self.async_get_last_number_data()
        ):
            self._attr_native_value = last_number_data.native_value

    async def async_set_native_value(self, value: float) -> None:
        """Publish the new value to the command topic."""
        current_number: int | float = value
        if value.is_integer():
            current_number = int(value)
        payload = render_command_or_none(self._command_template, current_number)
        if self._attr_assumed_state:
            self._attr_native_value = current_number
            self.async_write_ha_state()
        await self.async_publish_with_config(self._config[CONF_COMMAND_TOPIC], payload)


@callback
def _async_ignore_payload(msg_platform: str, config: DiscoveryInfoType) -> None:
    """Swallow one re-published discovery payload.

    ``async_setup_platform_entry`` already registered the handler that creates
    the entities; this placeholder keeps the re-publish below from running a
    second handler for the same payload.
    """


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT number platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttNumber, MqttNumber
    )
    hub = get_hub(hass, entry)
    signal = SIGNAL_DISCOVERY_UPDATE.format(hub_id=hub.hub_id)
    entry.async_on_unload(async_dispatcher_connect(hass, signal, _async_ignore_payload))
    for config in discovery_service_existing_entities(hub, DOMAIN).values():
        async_dispatcher_send(hass, signal, DOMAIN, dict(config))


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one entity of this platform from a block of the hub options.

    The YAML and the UI both reach the platform through the hook of
    :mod:`.yaml`, which always names the platform it is setting up.  This
    platform spells its validation in :func:`async_setup_yaml` instead, so the
    hook is a thin turn: the name of the platform is already carried by the
    ``platform`` component of the block and can be dropped.
    """
    del platform_name
    await async_setup_yaml(hass, entry, config, platform)


async def async_setup_yaml(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: EntityPlatform,
    discovery_hash: str | None = None,
) -> None:
    """Set up one MQTT number from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, DOMAIN, MqttNumber, discovery_hash
    )
