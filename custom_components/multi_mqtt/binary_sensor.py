"""Support for MQTT binary sensors in the Multi MQTT integration."""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.binary_sensor import (
    DOMAIN as BINARY_SENSOR_DOMAIN,
)
from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_DEVICE_CLASS,
    CONF_FORCE_UPDATE,
    CONF_NAME,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import register_platform_schema
from .const import CONF_QOS, CONF_STATE_TOPIC
from .entity import (
    CONF_EXPIRE_AFTER,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    check_state_too_long,
    cv,
    make_discovery_schema,
    valid_qos_schema,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = BINARY_SENSOR_DOMAIN
PLATFORM_SCHEMA_KEY: Final = "key"

DEFAULT_NAME: Final = "MQTT Binary Sensor"
#: The state payloads of a binary sensor are ``payload_on``/``payload_off``;
#: the availability of the entity is decided by the shared availability block
#: (``payload_available``/``payload_not_available``) with its own defaults.
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
BINARY_SENSOR_ATTRIBUTES_BLOCKED: Final = frozenset({"device_class", "force_update"})

PLATFORM_SCHEMA_MODERN = vol.Schema(
    {
        vol.Required(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_QOS, default=0): valid_qos_schema,
        vol.Optional(CONF_DEVICE_CLASS): vol.Any(
            vol.All(vol.Coerce(str), vol.Coerce(BinarySensorDeviceClass)), None
        ),
        vol.Optional(CONF_FORCE_UPDATE, default=False): cv.boolean,
        vol.Optional(CONF_EXPIRE_AFTER): cv.time_period,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): cv.string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): cv.string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttBinarySensor(MultiMqttPlatformEntity, BinarySensorEntity, RestoreEntity):
    """Representation of a binary sensor that is updated by MQTT."""

    _platform_domain = BINARY_SENSOR_DOMAIN
    _default_name = DEFAULT_NAME
    _attributes_extra_blocked = BINARY_SENSOR_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the binary sensor."""
        self._value_template: MqttValueTemplate | None = None
        self._payload_on: str = DEFAULT_PAYLOAD_ON
        self._payload_off: str = DEFAULT_PAYLOAD_OFF
        self._expire_after: dt.timedelta | None = None
        self._expiry: dt.datetime | None = None
        self._unsub_expire: Callable[[], None] | None = None
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the sensor from *config*."""
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_force_update = bool(config.get(CONF_FORCE_UPDATE, False))
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._payload_on = str(config.get(CONF_PAYLOAD_ON, DEFAULT_PAYLOAD_ON))
        self._payload_off = str(config.get(CONF_PAYLOAD_OFF, DEFAULT_PAYLOAD_OFF))
        expire_after = config.get(CONF_EXPIRE_AFTER)
        self._expire_after = (
            expire_after if isinstance(expire_after, dt.timedelta) else None
        )

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the state from one incoming state message."""
        rendered = self._value_template.async_render_with_possible_json_value(
            msg.payload, None
        )
        if rendered is None:
            return
        value = str(rendered)
        if check_state_too_long(_LOGGER, value, self.entity_id, msg):
            return
        if value == self._payload_on:
            self._attr_is_on = True
        elif value == self._payload_off:
            self._attr_is_on = False
        else:
            self._attr_is_on = None
        self._async_track_expiry()

    def _async_track_expiry(self) -> None:
        """(Re)arm the expiry timer when ``expire_after`` is configured."""
        if self._unsub_expire is not None:
            self._unsub_expire()
            self._unsub_expire = None
        if self._expire_after is None:
            self._expiry = None
            return
        self._expiry = dt.datetime.now(dt.UTC) + self._expire_after
        self._unsub_expire = async_call_later(
            self.hass, self._expire_after, self._async_expire
        )

    @callback
    def _async_expire(self, _now: Any = None) -> None:
        """Report the sensor as unknown when the last payload expired."""
        self._unsub_expire = None
        self._expiry = None
        self._attr_is_on = None
        self.async_write_ha_state()

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state topic subscription."""
        self.add_subscription(
            CONF_STATE_TOPIC, self._state_message_received, {"is_on", "available"}
        )

    async def async_added_to_hass(self) -> None:
        """Restore the previous state and subscribe to the topics."""
        await super().async_added_to_hass()
        if (last_state := await self.async_get_last_state()) is not None:
            self._attr_is_on = last_state.state == "on"
            if last_state.state in ("unknown", "unavailable"):
                self._attr_is_on = None
        if self._expire_after is not None and self._expiry is not None:
            lead = self._expiry - dt.datetime.now(dt.UTC)
            if lead.total_seconds() <= 0:
                self._async_expire()
            else:
                self._unsub_expire = async_call_later(
                    self.hass, lead, self._async_expire
                )

    async def async_will_remove_from_hass(self) -> None:
        """Cancel the expiry timer."""
        await super().async_will_remove_from_hass()
        if self._unsub_expire is not None:
            self._unsub_expire()
            self._unsub_expire = None


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT binary sensor platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttBinarySensor, MqttBinarySensor
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT binary sensor from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttBinarySensor
    )
