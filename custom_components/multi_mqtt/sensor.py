"""Support for MQTT sensors in the Multi MQTT integration."""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable
from decimal import Decimal
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.sensor import (
    ATTR_LAST_RESET,
    CONF_STATE_CLASS,
    NON_NUMERIC_DEVICE_CLASSES,
    RestoreSensor,
    SensorDeviceClass,
    SensorEntity,
    SensorStateClass,
)
from homeassistant.components.sensor import (
    DOMAIN as SENSOR_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_DEVICE_CLASS,
    CONF_FORCE_UPDATE,
    CONF_NAME,
    CONF_UNIT_OF_MEASUREMENT,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import Event, EventStateChangedData, HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import register_platform_schema
from .const import CONF_STATE_TOPIC
from .entity import (
    CONF_EXPIRE_AFTER,
    MULTI_MQTT_ATTRIBUTES_BLOCKED,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    check_state_too_long,
    cv,
    make_discovery_schema,
    parse_datetime_payload,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = SENSOR_DOMAIN
DEFAULT_NAME: Final = "MQTT Sensor"
LAST_RESET_VALUE_TEMPLATE: Final = "last_reset_value_template"
OPTIONS_KEY: Final = "options"

#: `json_attributes_topic` may not override these attributes of a sensor.
SENSOR_ATTRIBUTES_BLOCKED: Final = frozenset(
    {ATTR_LAST_RESET, CONF_STATE_CLASS, OPTIONS_KEY}
)

_DEVICE_CLASS_SCHEMA = vol.Any(
    vol.All(vol.Coerce(str), vol.Coerce(SensorDeviceClass)), None
)
_STATE_CLASS_SCHEMA = vol.Any(
    vol.All(vol.Coerce(str), vol.Coerce(SensorStateClass)), None
)


def validate_sensor_config(config: ConfigType) -> ConfigType:
    """Validate the sensor specific options of *config*.

    Mirrors the checks of the official integration: an `options` list requires
    the enum device class, non numeric device classes may not carry a state class
    or a unit of measurement, and `last_reset_value_template` requires a total
    state class.
    """
    device_class = config.get(CONF_DEVICE_CLASS)
    state_class = config.get(CONF_STATE_CLASS)
    unit = config.get(CONF_UNIT_OF_MEASUREMENT)
    if config.get(OPTIONS_KEY) is not None and device_class != SensorDeviceClass.ENUM:
        msg = "options list is only useable with sensor device class enum"
        raise vol.Invalid(msg)
    if device_class in NON_NUMERIC_DEVICE_CLASSES and (
        state_class is not None or unit is not None
    ):
        msg = (
            "Using a device_class which is non-numeric requires state_class and "
            f"unit_of_measurement not to be set (device_class: {device_class}, "
            f"state_class: {state_class}, unit_of_measurement: {unit})"
        )
        raise vol.Invalid(msg)
    if LAST_RESET_VALUE_TEMPLATE in config and state_class not in (
        SensorStateClass.TOTAL,
        SensorStateClass.TOTAL_INCREASING,
    ):
        msg = "last_reset_value_template requires state_class Total"
        raise vol.Invalid(msg)
    return config


PLATFORM_SCHEMA_MODERN = vol.Schema(
    {
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_UNIT_OF_MEASUREMENT): vol.Any(cv.string, None),
        vol.Optional(CONF_DEVICE_CLASS): _DEVICE_CLASS_SCHEMA,
        vol.Optional(CONF_STATE_CLASS): _STATE_CLASS_SCHEMA,
        vol.Optional(CONF_FORCE_UPDATE, default=False): cv.boolean,
        vol.Optional(CONF_EXPIRE_AFTER): cv.time_period,
        vol.Optional(LAST_RESET_VALUE_TEMPLATE): cv.template,
        vol.Optional(OPTIONS_KEY): vol.All(cv.ensure_list, [cv.string]),
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_sensor_config
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttSensor(MultiMqttPlatformEntity, RestoreSensor, SensorEntity):
    """Representation of a sensor that is updated by MQTT."""

    _platform_domain = SENSOR_DOMAIN
    _default_name = DEFAULT_NAME
    _attributes_extra_blocked = (
        SENSOR_ATTRIBUTES_BLOCKED | MULTI_MQTT_ATTRIBUTES_BLOCKED
    )

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the sensor."""
        self._value_template: MqttValueTemplate | None = None
        self._last_reset_template: MqttValueTemplate | None = None
        self._expire_after: dt.timedelta | None = None
        self._expiry: dt.datetime | None = None
        self._unsub_expire: Callable[[], None] | None = None
        self._attr_native_value: Any = None
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the sensor from *config*."""
        self._attr_force_update = bool(config.get(CONF_FORCE_UPDATE, False))
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_state_class = config.get(CONF_STATE_CLASS)
        self._attr_native_unit_of_measurement = config.get(CONF_UNIT_OF_MEASUREMENT)
        self._attr_options = config.get(OPTIONS_KEY)
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._last_reset_template = MqttValueTemplate(
            config.get(LAST_RESET_VALUE_TEMPLATE), entity=self
        )
        expire_after = config.get(CONF_EXPIRE_AFTER)
        self._expire_after = (
            expire_after if isinstance(expire_after, dt.timedelta) else None
        )

    # ------------------------------------------------------------------
    @property
    def native_value(self) -> Any:
        """Return the state of the sensor, honouring `expire_after`."""
        if (
            self._expire_after is not None
            and self._expiry is not None
            and self._expiry < dt.datetime.now(dt.UTC)
        ):
            return None
        return self._attr_native_value

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the sensor state from one incoming message."""
        rendered = self._value_template.async_render_with_possible_json_value(
            msg.payload, None
        )
        if rendered is None:
            return
        value = str(rendered)
        if check_state_too_long(_LOGGER, value, self.entity_id, msg):
            return
        if self.device_class == SensorDeviceClass.TIMESTAMP:
            parsed = parse_datetime_payload(value)
            if parsed is None:
                _LOGGER.warning(
                    "Data is not a valid timestamp at %s, topic=%s: %s",
                    self.entity_id,
                    msg.topic,
                    value,
                )
                return
            value = parsed.isoformat()
        elif self.device_class == SensorDeviceClass.DATE:
            parsed = parse_datetime_payload(value)
            if parsed is None:
                _LOGGER.warning(
                    "Data is not a valid date at %s, topic=%s: %s",
                    self.entity_id,
                    msg.topic,
                    value,
                )
                return
            value = parsed.date().isoformat()
        elif (
            self.device_class is not None
            and self.device_class != SensorDeviceClass.ENUM
        ) or self.state_class is not None:
            value = _to_numeric_or_text(value, self)
        self._attr_native_value = value
        if self._config.get(LAST_RESET_VALUE_TEMPLATE) is not None:
            self._attr_last_reset = _parse_last_reset(
                self._last_reset_template, msg, self
            )

    @callback
    def _last_reset_message_received(self, msg: MessageData) -> None:
        """Update the last reset timestamp from its own topic-less template."""
        self._attr_last_reset = _parse_last_reset(self._last_reset_template, msg, self)

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state subscription."""
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._state_message_received,
            {"native_value", "last_reset", "available"},
        )

    async def async_added_to_hass(self) -> None:
        """Restore the previous state and subscribe to the topics."""
        await super().async_added_to_hass()
        if (last_sensor_data := await self.async_get_last_sensor_data()) is not None:
            self._attr_native_value = last_sensor_data.native_value
            self._attr_native_unit_of_measurement = (
                last_sensor_data.native_unit_of_measurement
            )
        self._async_schedule_expiry()

    def _async_schedule_expiry(self, now: Any = None) -> None:
        """Arm the expiry timer for the currently stored value."""
        if self._unsub_expire is not None:
            self._unsub_expire()
            self._unsub_expire = None
        if self._expire_after is None:
            return
        if self._expiry is None:
            self._expiry = dt.datetime.now(dt.UTC) + self._expire_after
        lead = (self._expiry - dt.datetime.now(dt.UTC)).total_seconds()
        if lead <= 0:
            self._async_expire()
            return
        self._unsub_expire = async_call_later(self.hass, lead, self._async_expire)

    @callback
    def _async_expire(self, _now: Any = None) -> None:
        """Drop the value of the sensor when it expired."""
        self._unsub_expire = None
        self._attr_native_value = None
        self.async_write_ha_state()

    async def async_will_remove_from_hass(self) -> None:
        """Cancel the expiry timer."""
        await super().async_will_remove_from_hass()
        if self._unsub_expire is not None:
            self._unsub_expire()
            self._unsub_expire = None

    async def async_added_to_hass_state_written(self) -> None:
        """Re-arm the expiry timer whenever a state message arrived."""
        self._async_schedule_expiry()

    @callback
    def _handle_state_written(self, event: Event[EventStateChangedData]) -> None:
        """Re-arm the expiry timer when the state of this entity was written."""
        if event.data["new_state"] is None or event.data["new_state"].state == "":
            return
        self._expiry = dt.datetime.now(dt.UTC) + (self._expire_after or dt.timedelta(0))
        self._async_schedule_expiry()


def _to_numeric_or_text(value: str, entity: MqttSensor) -> Any:
    """Return *value* as a number when the sensor expects one."""
    if entity.device_class in NON_NUMERIC_DEVICE_CLASSES:
        return value
    if entity.state_class is None and entity.device_class is None:
        return value
    text = value.strip()
    try:
        if ((text and text[0] in "+-") or text.isnumeric()) and text.lstrip(
            "+-"
        ).isdigit():
            return int(text)
        return Decimal(text)
    except (ArithmeticError, ValueError):
        _LOGGER.debug(
            "Sensor %s received a non numeric state: %s", entity.entity_id, value
        )
        return value


def _parse_last_reset(
    template: MqttValueTemplate | None, msg: MessageData, entity: MqttSensor
) -> dt.datetime | None:
    """Return the last reset timestamp described by the state payload."""
    if template is None:
        return None
    rendered = template.async_render_with_possible_json_value(msg.payload, None)
    if rendered is None:
        return None
    parsed = parse_datetime_payload(str(rendered))
    if parsed is None:
        _LOGGER.warning(
            "Data is not a valid date at %s, topic=%s: %s",
            entity.entity_id,
            msg.topic,
            rendered,
        )
        return None
    return parsed


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT sensor platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttSensor, MqttSensor
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT sensor from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttSensor
    )
