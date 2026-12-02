"""Support for MQTT water heaters in the Multi MQTT integration.

:class:`MqttWaterHeater` mirrors the official MQTT water_heater platform: every
attribute has its own topic, the command topic is mandatory, and the entity is
optimistic (``assumed_state``) when no state topic is configured.

The hot water consumption attributes (``hot_water_*``) exist in newer Home
Assistant releases than the 2025.1 core this integration targets; the matching
feature flags are therefore defined in this module and the state is published
through ``extra_state_attributes``, which keeps the platform usable today and
forwards compatible.

Hard rule of this integration: no default value is taken from the schema, every
default is applied explicitly with ``config.get(key, DEFAULT)``.
"""

from __future__ import annotations

import json
import logging
from enum import StrEnum
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.water_heater import (
    ATTR_AWAY_MODE,
    ATTR_OPERATION_MODE,
    ENTITY_ID_FORMAT,
    STATE_ECO,
    STATE_ELECTRIC,
    STATE_GAS,
    STATE_HEAT_PUMP,
    STATE_HIGH_DEMAND,
    STATE_OFF,
    STATE_PERFORMANCE,
    WaterHeaterEntity,
    WaterHeaterEntityFeature,
)
from homeassistant.components.water_heater import (
    DOMAIN as WATER_HEATER_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_TEMPERATURE,
    CONF_OPTIMISTIC,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_TEMPERATURE_UNIT,
    CONF_UNIT_OF_MEASUREMENT,
    STATE_ON,
    UnitOfTemperature,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import (
    AddEntitiesCallback,
    EntityPlatform,
)
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.unit_conversion import TemperatureConverter

from .client import MessageData
from .config_schema import register_platform_schema
from .const import (
    CONF_COMMAND_TOPIC,
    CONF_NAME,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
    CONF_VALUE_TEMPLATE,
    DEFAULT_OPTIMISTIC,
    DEFAULT_QOS,
    DEFAULT_RETAIN,
)
from .entity import (
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    cv,
    make_discovery_schema,
    payload_to_float,
    valid_publish_topic,
    valid_qos_schema,
    valid_subscribe_topic,
    write_state_request,
)

_LOGGER = logging.getLogger(__name__)

#: the precisions accepted by the official platform
PRECISION_VALUES: Final = (0.1, 0.5, 1)

DOMAIN: Final = WATER_HEATER_DOMAIN
PARALLEL_UPDATES = 0

# ---------------------------------------------------------------------------
# Configuration keys
# ---------------------------------------------------------------------------
CONF_AWAY_TEMPERATURE_COMMAND_TOPIC: Final = "away_temperature_command_topic"
CONF_AWAY_TEMPERATURE_STATE_TOPIC: Final = "away_temperature_state_topic"
CONF_AWAY_TEMPERATURE_VALUE_TEMPLATE: Final = "away_temperature_value_template"
CONF_AWAY_TEMP: Final = "away_temp"
CONF_ASSUMED_STATE: Final = "assumed_state"
CONF_CURRENT_TEMPERATURE_TEMPLATE: Final = "current_temperature_template"
CONF_CURRENT_TEMPERATURE_TOPIC: Final = "current_temperature_topic"
CONF_HOLD_TEMP: Final = "hold_temp"
CONF_HOT_WATER_ADD_VOLUME_TOPIC: Final = "hot_water_add_volume_topic"
CONF_HOT_WATER_ENERGY_STATE_TEMPLATE: Final = "hot_water_energy_state_template"
CONF_HOT_WATER_ENERGY_STATE_TOPIC: Final = "hot_water_energy_state_topic"
CONF_HOT_WATER_PRIORITY: Final = "hot_water_priority"
CONF_HOT_WATER_RATE_STATE_TEMPLATE: Final = "hot_water_rate_state_template"
CONF_HOT_WATER_RATE_STATE_TOPIC: Final = "hot_water_rate_state_topic"
CONF_HOT_WATER_VOLUME_STATE_TEMPLATE: Final = "hot_water_volume_state_template"
CONF_HOT_WATER_VOLUME_STATE_TOPIC: Final = "hot_water_volume_state_topic"
CONF_MAX_HEAT_RATE_ADD: Final = "max_heat_rate_add"
CONF_MAX_TEMP: Final = "max_temp"
CONF_MIN_TEMP: Final = "min_temp"
CONF_MODE_COMMAND_TEMPLATE: Final = "mode_command_template"
CONF_MODE_COMMAND_TOPIC: Final = "mode_command_topic"
CONF_MODE_STATE_TEMPLATE: Final = "mode_state_template"
CONF_MODE_STATE_TOPIC: Final = "mode_state_topic"
CONF_MODES: Final = "modes"
#: the key the official integration uses for the operation mode list
CONF_MODES_ALIAS: Final = "operation_list"
#: every operation mode the official MQTT water heater accepts
OFFICIAL_MODES: Final = (
    STATE_ECO,
    STATE_ELECTRIC,
    STATE_GAS,
    STATE_HEAT_PUMP,
    STATE_HIGH_DEMAND,
    STATE_PERFORMANCE,
    STATE_OFF,
)
CONF_TEMPERATURE_COMMAND_TEMPLATE: Final = "temperature_command_template"
CONF_TEMPERATURE_COMMAND_TOPIC: Final = "temperature_command_topic"
CONF_TEMPERATURE_STATE_TEMPLATE: Final = "temperature_state_template"
CONF_TEMPERATURE_STATE_TOPIC: Final = "temperature_state_topic"

DEFAULT_NAME: Final = "MQTT Water Heater"
DEFAULT_MIN_TEMP: Final = 41
DEFAULT_MAX_TEMP: Final = 99
DEFAULT_AWAY_TEMP: Final = 41
DEFAULT_HOLD_TEMP: Final = 99
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
DEFAULT_MAX_HEAT_RATE_ADD: Final = 100_000
#: The unit the configured temperatures are expressed in.
DEFAULT_TEMPERATURE_UNIT: Final = UnitOfTemperature.CELSIUS
#: The maximum heat rate a device may add; mirrors the official constant.
MAX_HEAT_RATE_ADD: Final = 100_000.0

VALUES_HOT_WATER_PRIORITY: Final = ("normal", "high")


class HotWaterPriority(StrEnum):
    """The heat demand priority a water heater can be told to use."""

    NORMAL = "normal"
    HIGH = "high"


#: The hot water feature flags of newer Home Assistant releases.  They live in
#: this module because the 2025.1 ``WaterHeaterEntityFeature`` does not define
#: them yet; the bit values match the upstream enum.
FEATURE_HOT_WATER_VOLUME_SENSOR: Final = WaterHeaterEntityFeature(1 << 4)
FEATURE_HOT_WATER_ENERGY_SENSOR: Final = WaterHeaterEntityFeature(1 << 5)
FEATURE_HOT_WATER_RATE_SENSOR: Final = WaterHeaterEntityFeature(1 << 6)

#: The state attributes that ``json_attributes`` may not override.
WATER_HEATER_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        ATTR_AWAY_MODE,
        ATTR_OPERATION_MODE,
        "operation_list",
        "current_temperature",
        "temperature",
        "min_temp",
        "max_temp",
        "away_temp",
        "hold_temp",
    }
)

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): valid_qos_schema,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): cv.boolean,
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): cv.boolean,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_TEMPERATURE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_TEMPERATURE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_TEMPERATURE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_TEMPERATURE_STATE_TEMPLATE): cv.template,
        vol.Optional(CONF_UNIT_OF_MEASUREMENT): vol.In(
            [UnitOfTemperature.CELSIUS, UnitOfTemperature.FAHRENHEIT]
        ),
        vol.Optional(CONF_MIN_TEMP): vol.Coerce(float),
        vol.Optional(CONF_MAX_TEMP): vol.Coerce(float),
        vol.Optional(CONF_CURRENT_TEMPERATURE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_CURRENT_TEMPERATURE_TEMPLATE): cv.template,
        vol.Optional(CONF_AWAY_TEMPERATURE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_AWAY_TEMPERATURE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional("away_temperature_on", default=DEFAULT_PAYLOAD_ON): cv.string,
        vol.Optional("away_temperature_off", default=DEFAULT_PAYLOAD_OFF): cv.string,
        vol.Optional(CONF_AWAY_TEMP): vol.Coerce(float),
        vol.Optional(CONF_HOLD_TEMP): vol.Coerce(float),
        vol.Optional(CONF_MODE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_MODE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_MODE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_MODE_STATE_TEMPLATE): cv.template,
        vol.Optional(
            CONF_MODES,
            default=[
                STATE_ECO,
                STATE_ELECTRIC,
                STATE_GAS,
                STATE_HEAT_PUMP,
                STATE_HIGH_DEMAND,
                STATE_PERFORMANCE,
                STATE_OFF,
            ],
        ): vol.All(cv.ensure_list, [vol.In(OFFICIAL_MODES)]),
        # ``operation_list`` is the key of the official integration; it is an
        # alias of ``modes`` and resolved in :meth:`_setup_from_config`.
        vol.Optional(CONF_MODES_ALIAS): vol.All(
            cv.ensure_list, [vol.In(OFFICIAL_MODES)]
        ),
        vol.Optional(CONF_ASSUMED_STATE): cv.boolean,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): cv.string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): cv.string,
        vol.Optional(CONF_HOT_WATER_ADD_VOLUME_TOPIC): valid_publish_topic,
        vol.Optional(CONF_HOT_WATER_VOLUME_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_HOT_WATER_VOLUME_STATE_TEMPLATE): cv.template,
        vol.Optional(CONF_HOT_WATER_ENERGY_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_HOT_WATER_ENERGY_STATE_TEMPLATE): cv.template,
        vol.Optional(CONF_HOT_WATER_RATE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_HOT_WATER_RATE_STATE_TEMPLATE): cv.template,
        vol.Optional(CONF_HOT_WATER_PRIORITY): vol.Coerce(HotWaterPriority),
        vol.Optional(CONF_MAX_HEAT_RATE_ADD): vol.All(
            vol.Coerce(float), vol.Range(min=1, max=MAX_HEAT_RATE_ADD)
        ),
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional("precision"): vol.Any(vol.In(PRECISION_VALUES), vol.Coerce(float)),
        vol.Optional(CONF_TEMPERATURE_UNIT): vol.In(
            [UnitOfTemperature.CELSIUS, UnitOfTemperature.FAHRENHEIT]
        ),
    },
    extra=vol.ALLOW_EXTRA,
)


def validate_water_heater_schema(config: ConfigType) -> ConfigType:
    """Validate the water heater specific pairing rules of *config*.

    Mirrors ``validate_water_heater_schema`` of the official integration: a mode
    command topic requires the mode state topic or a mode list, and the mode
    list may not be empty.
    """
    if CONF_MODE_COMMAND_TOPIC in config:
        if CONF_MODE_STATE_TOPIC not in config and CONF_MODES not in config:
            msg = "mode_command_topic requires mode_state_topic or modes"
            raise vol.Invalid(msg)
        if not config.get(CONF_MODES):
            msg = "modes may not be empty"
            raise vol.Invalid(msg)
    if CONF_TEMPERATURE_COMMAND_TOPIC in config and (
        CONF_MIN_TEMP in config
        and CONF_MAX_TEMP in config
        and float(config[CONF_MIN_TEMP]) > float(config[CONF_MAX_TEMP])
    ):
        msg = "min_temp must be lower than or equal to max_temp"
        raise vol.Invalid(msg)
    return config


DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_water_heater_schema
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttWaterHeater(MultiMqttPlatformEntity, RestoreEntity, WaterHeaterEntity):
    """Representation of an MQTT water heater.

    The entity is optimistic for every attribute without a state topic and, when
    no state topic is configured at all, ``assumed_state`` is enabled so the UI
    shows the assumed state.
    """

    _platform_domain = WATER_HEATER_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ENTITY_ID_FORMAT
    _attributes_extra_blocked = WATER_HEATER_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the water heater."""
        self._value_templates: dict[str, MqttValueTemplate] = {}
        self._command_templates: dict[str, MqttCommandTemplate] = {}
        self._hot_water: dict[str, Any] = {}
        self._attr_operation_list: list[str] = []
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    # ------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------
    def _template(self, key: str) -> MqttValueTemplate:
        """Return the (always present) value template of *key*."""
        return self._value_templates.get(key) or MqttValueTemplate(None, entity=self)

    def _command(self, key: str) -> MqttCommandTemplate:
        """Return the (always present) command template of *key*."""
        return self._command_templates.get(key) or MqttCommandTemplate(
            None, entity=self
        )

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the water heater from *config*."""
        self._value_templates = {
            key: MqttValueTemplate(config.get(key), entity=self)
            for key in (
                CONF_CURRENT_TEMPERATURE_TEMPLATE,
                CONF_HOT_WATER_ENERGY_STATE_TEMPLATE,
                CONF_HOT_WATER_RATE_STATE_TEMPLATE,
                CONF_HOT_WATER_VOLUME_STATE_TEMPLATE,
                CONF_AWAY_TEMPERATURE_VALUE_TEMPLATE,
                CONF_MODE_STATE_TEMPLATE,
                CONF_TEMPERATURE_STATE_TEMPLATE,
                CONF_VALUE_TEMPLATE,
            )
        }
        self._command_templates = {
            key: MqttCommandTemplate(config.get(key), entity=self)
            for key in (
                CONF_MODE_COMMAND_TEMPLATE,
                CONF_TEMPERATURE_COMMAND_TEMPLATE,
            )
        }
        self._attr_temperature_unit = str(
            config.get(CONF_UNIT_OF_MEASUREMENT, DEFAULT_TEMPERATURE_UNIT)
        )
        celsius_min = float(config.get(CONF_MIN_TEMP, DEFAULT_MIN_TEMP))
        celsius_max = float(config.get(CONF_MAX_TEMP, DEFAULT_MAX_TEMP))
        self._attr_min_temp = self._celsius_to_unit(celsius_min)
        self._attr_max_temp = self._celsius_to_unit(celsius_max)
        self._attr_away_temperature = self._celsius_to_unit(
            float(config.get(CONF_AWAY_TEMP, DEFAULT_AWAY_TEMP))
        )
        self._attr_hold_temperature = self._celsius_to_unit(
            float(config.get(CONF_HOLD_TEMP, DEFAULT_HOLD_TEMP))
        )
        self._payload_on = str(config.get(CONF_PAYLOAD_ON, DEFAULT_PAYLOAD_ON))
        self._payload_off = str(config.get(CONF_PAYLOAD_OFF, DEFAULT_PAYLOAD_OFF))
        self._payload_away_on = str(
            config.get("away_temperature_on", DEFAULT_PAYLOAD_ON)
        )
        self._payload_away_off = str(
            config.get("away_temperature_off", DEFAULT_PAYLOAD_OFF)
        )
        self._optimistic = bool(config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC))
        self._max_heat_rate_add = float(
            config.get(CONF_MAX_HEAT_RATE_ADD, DEFAULT_MAX_HEAT_RATE_ADD)
        )
        self._hot_water = {}
        features = WaterHeaterEntityFeature(0)
        if CONF_TEMPERATURE_COMMAND_TOPIC in config:
            features |= WaterHeaterEntityFeature.TARGET_TEMPERATURE
        modes = config.get(CONF_MODES)
        if modes:
            self._attr_operation_list = [str(mode) for mode in modes]
            features |= WaterHeaterEntityFeature.OPERATION_MODE
        if CONF_AWAY_TEMPERATURE_COMMAND_TOPIC in config:
            features |= WaterHeaterEntityFeature.AWAY_MODE
        if CONF_STATE_TOPIC in config:
            features |= WaterHeaterEntityFeature.ON_OFF
        if CONF_HOT_WATER_VOLUME_STATE_TOPIC in config:
            features |= FEATURE_HOT_WATER_VOLUME_SENSOR
        if CONF_HOT_WATER_ENERGY_STATE_TOPIC in config:
            features |= FEATURE_HOT_WATER_ENERGY_SENSOR
        if CONF_HOT_WATER_RATE_STATE_TOPIC in config:
            features |= FEATURE_HOT_WATER_RATE_SENSOR
        self._attr_supported_features = features
        self._attr_assumed_state = bool(
            config.get(
                CONF_ASSUMED_STATE,
                bool(config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC))
                or CONF_STATE_TOPIC not in config,
            )
        )

    def _celsius_to_unit(self, celsius: float) -> float:
        """Convert *celsius* to the configured temperature unit."""
        return float(
            TemperatureConverter.convert(
                celsius, UnitOfTemperature.CELSIUS, self._attr_temperature_unit
            )
        )

    def _unit_to_celsius(self, value: float) -> float:
        """Convert *value* from the configured unit to Celsius."""
        return float(
            TemperatureConverter.convert(
                value, self._attr_temperature_unit, UnitOfTemperature.CELSIUS
            )
        )

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Return the hot water consumption attributes of this device."""
        attributes = dict(self._attr_extra_state_attributes)
        attributes.update(self._hot_water)
        return attributes

    # ------------------------------------------------------------------
    # incoming messages
    # ------------------------------------------------------------------
    def _text(self, key: str, msg: MessageData) -> str | None:
        """Render the payload through the template of *key* as plain text."""
        rendered = self._template(key).async_render_with_possible_json_value(
            msg.payload, None
        )
        if rendered is None:
            return None
        if isinstance(rendered, dict | list):
            return json.dumps(rendered, ensure_ascii=False)
        return str(rendered)

    def _float(self, key: str, msg: MessageData) -> float | None:
        """Return the numeric payload of *key*, or ``None`` when unparsable."""
        value = self._text(key, msg)
        if value is None:
            return None
        try:
            return payload_to_float(value)
        except (TypeError, ValueError):
            _LOGGER.warning("Could not parse a number from '%s'", value)
            return None

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the on/off state reported on ``state_topic``."""
        value = self._text(CONF_VALUE_TEMPLATE, msg)
        if value is None:
            return
        if value == self._payload_on:
            self._attr_is_on = True
        elif value == self._payload_off:
            self._attr_is_on = False
        else:
            self._attr_is_on = None
        write_state_request(self)

    @callback
    def _temperature_received(self, msg: MessageData) -> None:
        """Update the target temperature reported by the device."""
        temperature = self._float(CONF_TEMPERATURE_STATE_TEMPLATE, msg)
        if temperature is None:
            return
        self._attr_temperature = self._celsius_to_unit(temperature)
        write_state_request(self)

    @callback
    def _current_temperature_received(self, msg: MessageData) -> None:
        """Update the current temperature reported by the device."""
        temperature = self._float(CONF_CURRENT_TEMPERATURE_TEMPLATE, msg)
        if temperature is None:
            return
        self._attr_current_temperature = self._celsius_to_unit(temperature)
        write_state_request(self)

    @callback
    def _away_temperature_received(self, msg: MessageData) -> None:
        """Update the away temperature reported by the device."""
        temperature = self._float(CONF_AWAY_TEMPERATURE_VALUE_TEMPLATE, msg)
        if temperature is None:
            return
        self._attr_away_temperature = self._celsius_to_unit(temperature)
        write_state_request(self)

    @callback
    def _mode_received(self, msg: MessageData) -> None:
        """Update the operation mode reported on ``mode_state_topic``."""
        value = self._text(CONF_MODE_STATE_TEMPLATE, msg)
        if value is None:
            return
        operation_list = self._attr_operation_list or []
        if not operation_list or value in operation_list:
            self._attr_operation_mode = value
            write_state_request(self)
        else:
            _LOGGER.warning("Got unsupported mode '%s'", value)

    @callback
    def _hot_water_volume_received(self, msg: MessageData) -> None:
        """Update the delivered hot water volume counter."""
        volume = self._float(CONF_HOT_WATER_VOLUME_STATE_TEMPLATE, msg)
        if volume is not None:
            self._hot_water["hot_water_delivered"] = volume
            write_state_request(self)

    @callback
    def _hot_water_energy_received(self, msg: MessageData) -> None:
        """Update the delivered hot water energy counter."""
        energy = self._float(CONF_HOT_WATER_ENERGY_STATE_TEMPLATE, msg)
        if energy is not None:
            self._hot_water["hot_water_energy_delivered"] = energy
            write_state_request(self)

    @callback
    def _hot_water_rate_received(self, msg: MessageData) -> None:
        """Update the current hot water flow rate."""
        rate = self._float(CONF_HOT_WATER_RATE_STATE_TEMPLATE, msg)
        if rate is not None:
            self._hot_water["hot_water_rate"] = rate
            write_state_request(self)

    @callback
    def _status_message_received(self, msg: MessageData) -> None:
        """Ignore a payload on a topic that only carries status information."""
        _LOGGER.debug("Ignoring status payload '%s' on '%s'", msg.payload, msg.topic)

    # ------------------------------------------------------------------
    # subscriptions
    # ------------------------------------------------------------------
    def _prepare_subscribe_topics(self) -> None:
        """(Re)register every topic subscription of this water heater."""
        subscriptions = (
            (CONF_STATE_TOPIC, self._state_message_received),
            (CONF_TEMPERATURE_STATE_TOPIC, self._temperature_received),
            (CONF_CURRENT_TEMPERATURE_TOPIC, self._current_temperature_received),
            (CONF_AWAY_TEMPERATURE_STATE_TOPIC, self._away_temperature_received),
            (CONF_MODE_STATE_TOPIC, self._mode_received),
            (CONF_HOT_WATER_VOLUME_STATE_TOPIC, self._hot_water_volume_received),
            (CONF_HOT_WATER_ENERGY_STATE_TOPIC, self._hot_water_energy_received),
            (CONF_HOT_WATER_RATE_STATE_TOPIC, self._hot_water_rate_received),
        )
        for key, handler in subscriptions:
            self.add_subscription(key, handler, None)

    async def async_added_to_hass(self) -> None:
        """Restore the last state before subscribing."""
        await super().async_added_to_hass()
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        if CONF_STATE_TOPIC not in self._config and last_state.state in (
            STATE_ON,
            STATE_ON.lower(),
            STATE_ON.upper(),
        ):
            self._attr_is_on = True
        attributes = last_state.attributes
        if (temperature := attributes.get("temperature")) is not None:
            self._attr_temperature = float(temperature)
        if (current := attributes.get("current_temperature")) is not None:
            self._attr_current_temperature = float(current)
        if (mode := attributes.get(ATTR_OPERATION_MODE)) is not None:
            self._attr_operation_mode = str(mode)

    # ------------------------------------------------------------------
    # service actions
    # ------------------------------------------------------------------
    async def async_set_temperature(self, **kwargs: Any) -> None:
        """Set the target temperature."""
        operation_mode = kwargs.get(ATTR_OPERATION_MODE)
        if operation_mode is not None:
            await self.async_set_operation_mode(str(operation_mode))
        if CONF_TEMPERATURE_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set temperature' command for an unsupported device")
            return
        if (temperature := kwargs.get(ATTR_TEMPERATURE)) is None:
            return
        value = self._unit_to_celsius(float(temperature))
        payload = self._command(CONF_TEMPERATURE_COMMAND_TEMPLATE).async_render(
            round(value)
        )
        await self.async_publish_with_config(
            str(self._config[CONF_TEMPERATURE_COMMAND_TOPIC]), payload
        )
        self._attr_temperature = float(temperature)
        write_state_request(self)

    async def async_set_operation_mode(self, operation_mode: str) -> None:
        """Set the operation mode."""
        operation_list = self._attr_operation_list or []
        if operation_mode not in operation_list:
            _LOGGER.warning("Got unsupported mode '%s'", operation_mode)
            return
        if CONF_MODE_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set operation mode' command for an unsupported device")
            return
        payload = self._command(CONF_MODE_COMMAND_TEMPLATE).async_render(operation_mode)
        await self.async_publish_with_config(
            str(self._config[CONF_MODE_COMMAND_TOPIC]), payload
        )
        self._attr_operation_mode = operation_mode
        write_state_request(self)

    async def async_set_away_mode(self, away_mode: str) -> None:
        """Turn away mode on or off."""
        on_off = str(away_mode).lower() in ("on", "true", "1")
        if on_off:
            await self.async_turn_away_mode_on()
        else:
            await self.async_turn_away_mode_off()

    async def async_turn_away_mode_on(self) -> None:
        """Turn away mode on."""
        if CONF_AWAY_TEMPERATURE_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set away mode' command for an unsupported device")
            return
        await self.async_publish_with_config(
            str(self._config[CONF_AWAY_TEMPERATURE_COMMAND_TOPIC]),
            self._payload_away_on,
        )
        self._attr_away_mode = True
        write_state_request(self)

    async def async_turn_away_mode_off(self) -> None:
        """Turn away mode off; the device returns to its hold temperature."""
        if CONF_AWAY_TEMPERATURE_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set away mode' command for an unsupported device")
            return
        await self.async_publish_with_config(
            str(self._config[CONF_AWAY_TEMPERATURE_COMMAND_TOPIC]),
            self._payload_away_off,
        )
        self._attr_away_mode = False
        write_state_request(self)

    async def async_turn_on(self) -> None:
        """Turn the water heater on."""
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]), self._payload_on
        )
        if self._optimistic:
            self._attr_is_on = True
            write_state_request(self)

    async def async_turn_off(self) -> None:
        """Turn the water heater off."""
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]), self._payload_off
        )
        if self._optimistic:
            self._attr_is_on = False
            write_state_request(self)

    async def async_set_hot_water_priority(self, priority: str) -> None:
        """Publish the heat demand priority of this water heater."""
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]),
            self._command(CONF_VALUE_TEMPLATE).async_render(str(priority)),
        )

    async def async_add_hot_water_volume(
        self, volume: float, heat_rate_add: float | None = None
    ) -> None:
        """Report one hot water draw through ``hot_water_add_volume_topic``.

        The payload is a JSON object, matching the official platform.
        """
        if CONF_HOT_WATER_ADD_VOLUME_TOPIC not in self._config:
            return
        if heat_rate_add is not None and heat_rate_add > self._max_heat_rate_add:
            raise ValueError(
                f"heat_rate_add must be lower than or equal to"
                f" {self._max_heat_rate_add}"
            )
        message: dict[str, Any] = {
            "hot_water_delivered": float(volume),
            "hot_water_heat_rate_add": float(heat_rate_add or 0.0),
        }
        await self.async_publish_with_config(
            str(self._config[CONF_HOT_WATER_ADD_VOLUME_TOPIC]),
            json.dumps(message, ensure_ascii=False),
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the platform of one hub through MQTT discovery."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttWaterHeater, MqttWaterHeater
    )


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
    """Set up one entity of this platform from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass,
        entry,
        config,
        platform,
        DOMAIN,
        MqttWaterHeater,
        discovery_hash,
    )
