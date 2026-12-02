"""Support for MQTT climate devices in the Multi MQTT integration.

One :class:`MqttClimate` entity mirrors the behaviour of the official MQTT
climate platform: every state attribute has its own topic and (optional) value
template, every setable attribute has its own command topic and (optional)
command template, and the command topic is mandatory.

Hard rule of this integration: no default value is taken from the schema, every
default is applied explicitly with ``config.get(key, DEFAULT)``, because the
schema default injection is still being refactored.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.climate import (
    ATTR_FAN_MODE,
    ATTR_HVAC_MODE,
    ATTR_PRESET_MODE,
    ATTR_SWING_MODE,
    ATTR_TARGET_TEMP_HIGH,
    ATTR_TARGET_TEMP_LOW,
    ENTITY_ID_FORMAT,
    FAN_AUTO,
    FAN_DIFFUSE,
    FAN_FOCUS,
    FAN_HIGH,
    FAN_LOW,
    FAN_MEDIUM,
    FAN_MIDDLE,
    FAN_OFF,
    FAN_ON,
    PRESET_ACTIVITY,
    PRESET_AWAY,
    PRESET_BOOST,
    PRESET_COMFORT,
    PRESET_ECO,
    PRESET_HOME,
    PRESET_NONE,
    PRESET_SLEEP,
    SWING_BOTH,
    SWING_HORIZONTAL,
    SWING_OFF,
    SWING_ON,
    SWING_VERTICAL,
    ClimateEntity,
    ClimateEntityFeature,
    HVACAction,
    HVACMode,
)
from homeassistant.components.climate import (
    DOMAIN as CLIMATE_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_TEMPERATURE,
    CONF_OPTIMISTIC,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_TEMPERATURE_UNIT,
    PRECISION_HALVES,
    PRECISION_TENTHS,
    PRECISION_WHOLE,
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

#: ``homeassistant.const`` does not define ``CONF_PRECISION`` in HA Core 2025.1.
CONF_PRECISION: Final = "precision"

DOMAIN: Final = CLIMATE_DOMAIN
PARALLEL_UPDATES = 0

# ---------------------------------------------------------------------------
# Configuration keys
# ---------------------------------------------------------------------------
CONF_AUX_TEMPERATURE_STATE_TOPIC: Final = "aux_temperature_state_topic"
CONF_CURRENT_TEMPERATURE_TEMPLATE: Final = "current_temperature_template"
CONF_CURRENT_TEMPERATURE_TOPIC: Final = "current_temperature_topic"
CONF_FAN_MODE_COMMAND_TEMPLATE: Final = "fan_mode_command_template"
CONF_FAN_MODE_COMMAND_TOPIC: Final = "fan_mode_command_topic"
CONF_FAN_MODE_STATE_TOPIC: Final = "fan_mode_state_topic"
CONF_FAN_MODE_VALUE_TEMPLATE: Final = "fan_mode_value_template"
CONF_FAN_MODES: Final = "fan_modes"
CONF_HUMIDITY_COMMAND_TEMPLATE: Final = "humidity_command_template"
CONF_HUMIDITY_COMMAND_TOPIC: Final = "humidity_command_topic"
CONF_HUMIDITY_STATE_TOPIC: Final = "humidity_state_topic"
CONF_HUMIDITY_VALUE_TEMPLATE: Final = "humidity_value_template"
CONF_HVAC_MODE_VALUE_TEMPLATE: Final = "hvac_mode_value_template"
CONF_HVAC_MODES: Final = "hvac_modes"
CONF_MAX_HUMIDITY: Final = "max_humidity"
CONF_MAX_TEMP: Final = "max_temp"
CONF_MIN_HUMIDITY: Final = "min_humidity"
CONF_MIN_TEMP: Final = "min_temp"
CONF_MODE_STATE_TOPIC: Final = "mode_state_topic"
CONF_MODE_TOPIC: Final = "mode_topic"
CONF_POWER_COMMAND_TEMPLATE: Final = "power_command_template"
CONF_POWER_COMMAND_TOPIC: Final = "power_command_topic"
CONF_PRESET_MODE_COMMAND_TEMPLATE: Final = "preset_mode_command_template"
CONF_PRESET_MODE_COMMAND_TOPIC: Final = "preset_mode_command_topic"
CONF_PRESET_MODE_STATE_TOPIC: Final = "preset_mode_state_topic"
CONF_PRESET_MODE_VALUE_TEMPLATE: Final = "preset_mode_value_template"
CONF_PRESET_MODES: Final = "preset_modes"
CONF_STATUS_TOPIC: Final = "status_topic"
CONF_SWING_MODE_COMMAND_TEMPLATE: Final = "swing_mode_command_template"
CONF_SWING_MODE_COMMAND_TOPIC: Final = "swing_mode_command_topic"
CONF_SWING_MODE_STATE_TOPIC: Final = "swing_mode_state_topic"
CONF_SWING_MODE_VALUE_TEMPLATE: Final = "swing_mode_value_template"
CONF_SWING_MODES: Final = "swing_modes"
CONF_TARGET_TEMP_HIGH_MAX: Final = "target_temp_high_max"
CONF_TARGET_TEMP_HIGH_MIN: Final = "target_temp_high_min"
CONF_TARGET_TEMP_HIGH_TOPIC: Final = "target_temp_high_topic"
CONF_TARGET_TEMP_HIGH_VALUE_TEMPLATE: Final = "target_temp_high_value_template"
CONF_TARGET_TEMP_LOW_MAX: Final = "target_temp_low_max"
CONF_TARGET_TEMP_LOW_MIN: Final = "target_temp_low_min"
CONF_TARGET_TEMP_LOW_TOPIC: Final = "target_temp_low_topic"
CONF_TARGET_TEMP_LOW_VALUE_TEMPLATE: Final = "target_temp_low_value_template"
CONF_TARGET_TEMP_STEP: Final = "target_temp_step"
CONF_ACTION_TOPIC: Final = "action_topic"
CONF_ACTION_TEMPLATE: Final = "action_template"
CONF_TEMPERATURE_COMMAND_TEMPLATE: Final = "temperature_command_template"
CONF_TEMPERATURE_COMMAND_TOPIC: Final = "temperature_command_topic"
CONF_TEMPERATURE_HIGH_COMMAND_TOPIC: Final = "temperature_high_command_topic"
CONF_TEMPERATURE_HIGH_COMMAND_TEMPLATE: Final = "temperature_high_command_template"
CONF_TEMPERATURE_LOW_COMMAND_TOPIC: Final = "temperature_low_command_topic"
CONF_TEMPERATURE_LOW_COMMAND_TEMPLATE: Final = "temperature_low_command_template"

DEFAULT_NAME: Final = "MQTT Climate"
DEFAULT_MAX_TEMP: Final = 35
DEFAULT_MIN_TEMP: Final = 7
DEFAULT_MAX_HUMIDITY: Final = 99
DEFAULT_MIN_HUMIDITY: Final = 30
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
#: Payload that resets a reported mode (an incoming `None` state).
PAYLOAD_NONE: Final = "None"

#: All HVAC modes that may be listed in ``hvac_modes``.
AVAILABLE_HVAC_MODES: Final = {mode.value for mode in HVACMode} | {"on", "off"}
#: All fan modes accepted by ``fan_modes`` (official constant list).
AVAILABLE_FAN_MODES: Final = [
    FAN_ON,
    FAN_OFF,
    FAN_AUTO,
    FAN_LOW,
    FAN_MEDIUM,
    FAN_HIGH,
    FAN_MIDDLE,
    FAN_FOCUS,
    FAN_DIFFUSE,
]
#: All preset modes accepted by ``preset_modes`` (official constant list).
AVAILABLE_PRESET_MODES: Final = [
    PRESET_NONE,
    PRESET_ECO,
    PRESET_AWAY,
    PRESET_BOOST,
    PRESET_COMFORT,
    PRESET_HOME,
    PRESET_SLEEP,
    PRESET_ACTIVITY,
]
#: All swing modes accepted by ``swing_modes`` (official constant list).
AVAILABLE_SWING_MODES: Final = [
    SWING_OFF,
    SWING_ON,
    SWING_VERTICAL,
    SWING_HORIZONTAL,
    SWING_BOTH,
]
#: The precision values accepted by ``precision``/``target_temp_step``.
PRECISION_VALUES: Final = [PRECISION_WHOLE, PRECISION_HALVES, PRECISION_TENTHS]

CLIMATE_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        ATTR_FAN_MODE,
        ATTR_PRESET_MODE,
        ATTR_SWING_MODE,
        "hvac_action",
        "hvac_modes",
        "current_temperature",
        "current_humidity",
        "target_temp_high",
        "target_temp_low",
        "target_temp_step",
        "fan_modes",
        "preset_modes",
        "swing_modes",
    }
)


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
def _common_entries() -> dict[Any, Any]:
    """Return the schema entries shared by every climate configuration."""
    return {
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): valid_qos_schema,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): cv.boolean,
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): cv.boolean,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
    }


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        **_common_entries(),
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_STATUS_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_MODE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional("hvac_mode_value_template"): cv.template,
        vol.Optional(CONF_MIN_TEMP): vol.Coerce(float),
        vol.Optional(CONF_MAX_TEMP): vol.Coerce(float),
        vol.Optional(CONF_MIN_HUMIDITY, default=DEFAULT_MIN_HUMIDITY): vol.Coerce(
            float
        ),
        vol.Optional(CONF_MAX_HUMIDITY, default=DEFAULT_MAX_HUMIDITY): vol.Coerce(
            float
        ),
        vol.Optional(CONF_TARGET_TEMP_STEP): vol.Coerce(float),
        vol.Optional(CONF_PRECISION): vol.Any(
            cv.positive_int, vol.In(PRECISION_VALUES)
        ),
        vol.Optional(CONF_TEMPERATURE_UNIT): vol.In(
            [UnitOfTemperature.CELSIUS, UnitOfTemperature.FAHRENHEIT]
        ),
        vol.Optional(CONF_HVAC_MODES): vol.All(
            cv.ensure_list, [vol.In(AVAILABLE_HVAC_MODES)], vol.Length(min=1)
        ),
        vol.Optional(CONF_FAN_MODES): vol.All(
            cv.ensure_list, [vol.In(AVAILABLE_FAN_MODES)], vol.Length(min=1)
        ),
        vol.Optional(CONF_PRESET_MODES): vol.All(
            cv.ensure_list, [vol.In(AVAILABLE_PRESET_MODES)], vol.Length(min=1)
        ),
        vol.Optional(CONF_SWING_MODES): vol.All(
            cv.ensure_list, [vol.In(AVAILABLE_SWING_MODES)], vol.Length(min=1)
        ),
        vol.Optional(CONF_CURRENT_TEMPERATURE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_CURRENT_TEMPERATURE_TEMPLATE): cv.template,
        vol.Optional(CONF_TARGET_TEMP_HIGH_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_TARGET_TEMP_HIGH_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_TARGET_TEMP_HIGH_MIN): vol.Coerce(float),
        vol.Optional(CONF_TARGET_TEMP_HIGH_MAX): vol.Coerce(float),
        vol.Optional(CONF_TARGET_TEMP_LOW_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_TARGET_TEMP_LOW_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_TARGET_TEMP_LOW_MIN): vol.Coerce(float),
        vol.Optional(CONF_TARGET_TEMP_LOW_MAX): vol.Coerce(float),
        vol.Optional(CONF_TEMPERATURE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_TEMPERATURE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_TEMPERATURE_HIGH_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_TEMPERATURE_HIGH_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_TEMPERATURE_LOW_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_TEMPERATURE_LOW_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_HUMIDITY_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_HUMIDITY_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_HUMIDITY_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_HUMIDITY_COMMAND_TEMPLATE): cv.template,
        vol.Optional("mode_state_topic"): valid_subscribe_topic,
        vol.Optional(CONF_FAN_MODE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_FAN_MODE_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_FAN_MODE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_FAN_MODE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_PRESET_MODE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_PRESET_MODE_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_PRESET_MODE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_PRESET_MODE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_SWING_MODE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_SWING_MODE_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_SWING_MODE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_SWING_MODE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_ACTION_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_ACTION_TEMPLATE): cv.template,
        vol.Optional(CONF_AUX_TEMPERATURE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_POWER_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_POWER_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): cv.string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): cv.string,
    },
    extra=vol.ALLOW_EXTRA,
)


def validate_climate_schema(config: ConfigType) -> ConfigType:
    """Validate the official climate pairing rules against *config*.

    Mirrors ``validate_climate_schema`` of the official integration: every
    ``<x>_state_topic`` requires a way of knowing which modes exist, a
    ``<x>_command_topic`` requires ``<x>_state_topic`` or the mode list, and the
    preset modes may not be empty when a preset topic is configured.
    """
    modes = config.get(CONF_HVAC_MODES)
    if modes is None and CONF_STATE_TOPIC not in config:
        msg = "At least one of hvac_modes or state_topic is required"
        raise vol.Invalid(msg)
    for group, modes_key, value_key, template_key, command_key in (
        (
            "fan mode",
            CONF_FAN_MODES,
            CONF_FAN_MODE_STATE_TOPIC,
            CONF_FAN_MODE_VALUE_TEMPLATE,
            CONF_FAN_MODE_COMMAND_TOPIC,
        ),
        (
            "preset mode",
            CONF_PRESET_MODES,
            CONF_PRESET_MODE_STATE_TOPIC,
            CONF_PRESET_MODE_VALUE_TEMPLATE,
            CONF_PRESET_MODE_COMMAND_TOPIC,
        ),
        (
            "swing mode",
            CONF_SWING_MODES,
            CONF_SWING_MODE_STATE_TOPIC,
            CONF_SWING_MODE_VALUE_TEMPLATE,
            CONF_SWING_MODE_COMMAND_TOPIC,
        ),
    ):
        for key in (modes_key, value_key, template_key, command_key):
            if key in config and not config[modes_key] and key != command_key:
                msg = f"{modes_key} is required when {key} is set"
                raise vol.Invalid(msg)
        if (
            command_key in config
            and value_key not in config
            and modes_key not in config
        ):
            msg = (
                f"{group} requires {value_key} or {modes_key} when {command_key} is set"
            )
            raise vol.Invalid(msg)
        if modes_key in config and not config[modes_key]:
            msg = f"{modes_key} may not be empty"
            raise vol.Invalid(msg)
    if (
        CONF_TARGET_TEMP_HIGH_TOPIC in config or CONF_TARGET_TEMP_LOW_TOPIC in config
    ) and not config.get(CONF_HVAC_MODES):
        msg = (
            "hvac_modes is required for a climate device with a target temperature"
            " range"
        )
        raise vol.Invalid(msg)
    if (
        CONF_TARGET_TEMP_HIGH_TOPIC in config
        and CONF_TARGET_TEMP_LOW_TOPIC not in config
    ):
        msg = "target_temp_low_topic is required when target_temp_high_topic is set"
        raise vol.Invalid(msg)
    if (
        CONF_TARGET_TEMP_LOW_TOPIC in config
        and CONF_TARGET_TEMP_HIGH_TOPIC not in config
    ):
        msg = "target_temp_high_topic is required when target_temp_low_topic is set"
        raise vol.Invalid(msg)
    if (
        CONF_TARGET_TEMP_HIGH_TOPIC in config or CONF_TARGET_TEMP_LOW_TOPIC in config
    ) and CONF_TEMPERATURE_COMMAND_TOPIC in config:
        msg = (
            "temperature_command_topic cannot be used for heat/cool and heat/cool"
            " only climate configurations, use temperature_high_command_topic /"
            " temperature_low_command_topic instead"
        )
        raise vol.Invalid(msg)
    if config.get(CONF_PRECISION) in (0, 1, 2):
        config[CONF_PRECISION] = {
            0: PRECISION_WHOLE,
            1: PRECISION_HALVES,
            2: PRECISION_TENTHS,
        }[int(config[CONF_PRECISION])]
    return config


DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_climate_schema
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttClimate(MultiMqttPlatformEntity, RestoreEntity, ClimateEntity):
    """Representation of an MQTT climate device.

    Every state attribute has its own topic and value template, every setable
    attribute a command topic and command template.  The entity is optimistic
    for every attribute without a state topic, like the official integration.
    """

    _platform_domain = CLIMATE_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ENTITY_ID_FORMAT
    _attributes_extra_blocked = CLIMATE_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the climate device."""
        self._value_templates: dict[str, MqttValueTemplate] = {}
        self._command_templates: dict[str, MqttCommandTemplate] = {}
        self._optimistic_attributes: set[str] = set()
        self._attr_hvac_modes: list[HVACMode] = [HVACMode.OFF]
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
        """(Re)initialise the climate device from *config*."""
        self._value_templates = {
            key: MqttValueTemplate(config.get(key), entity=self)
            for key in (
                CONF_ACTION_TEMPLATE,
                CONF_CURRENT_TEMPERATURE_TEMPLATE,
                CONF_FAN_MODE_VALUE_TEMPLATE,
                CONF_HUMIDITY_VALUE_TEMPLATE,
                CONF_HVAC_MODE_VALUE_TEMPLATE,
                CONF_PRESET_MODE_VALUE_TEMPLATE,
                CONF_SWING_MODE_VALUE_TEMPLATE,
                CONF_TARGET_TEMP_HIGH_VALUE_TEMPLATE,
                CONF_TARGET_TEMP_LOW_VALUE_TEMPLATE,
                CONF_VALUE_TEMPLATE,
            )
        }
        self._command_templates = {
            key: MqttCommandTemplate(config.get(key), entity=self)
            for key in (
                CONF_FAN_MODE_COMMAND_TEMPLATE,
                CONF_HUMIDITY_COMMAND_TEMPLATE,
                CONF_POWER_COMMAND_TEMPLATE,
                CONF_PRESET_MODE_COMMAND_TEMPLATE,
                CONF_SWING_MODE_COMMAND_TEMPLATE,
                CONF_TEMPERATURE_COMMAND_TEMPLATE,
                CONF_TEMPERATURE_HIGH_COMMAND_TEMPLATE,
                CONF_TEMPERATURE_LOW_COMMAND_TEMPLATE,
            )
        }
        unit = config.get(
            CONF_TEMPERATURE_UNIT, self.hass.config.units.temperature_unit
        )
        self._attr_temperature_unit = str(unit)
        celsius_min = float(config.get(CONF_MIN_TEMP, DEFAULT_MIN_TEMP))
        celsius_max = float(config.get(CONF_MAX_TEMP, DEFAULT_MAX_TEMP))
        self._attr_min_temp = self._celsius_to_unit(celsius_min)
        self._attr_max_temp = self._celsius_to_unit(celsius_max)
        self._attr_target_temperature_high_min = self._celsius_to_unit(
            float(config.get(CONF_TARGET_TEMP_HIGH_MIN, celsius_min))
        )
        self._attr_target_temperature_high_max = self._celsius_to_unit(
            float(config.get(CONF_TARGET_TEMP_HIGH_MAX, celsius_max))
        )
        self._attr_target_temperature_low_min = self._celsius_to_unit(
            float(config.get(CONF_TARGET_TEMP_LOW_MIN, celsius_min))
        )
        self._attr_target_temperature_low_max = self._celsius_to_unit(
            float(config.get(CONF_TARGET_TEMP_LOW_MAX, celsius_max))
        )
        self._attr_min_humidity = float(
            config.get(CONF_MIN_HUMIDITY, DEFAULT_MIN_HUMIDITY)
        )
        self._attr_max_humidity = float(
            config.get(CONF_MAX_HUMIDITY, DEFAULT_MAX_HUMIDITY)
        )
        step = config.get(CONF_TARGET_TEMP_STEP)
        precision = config.get(CONF_PRECISION)
        self._attr_target_temperature_step = (
            float(step) if step is not None else _precision_step(precision)
        )
        self._payload_on = str(config.get(CONF_PAYLOAD_ON, DEFAULT_PAYLOAD_ON))
        self._payload_off = str(config.get(CONF_PAYLOAD_OFF, DEFAULT_PAYLOAD_OFF))
        self._optimistic = bool(config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC))
        self._attr_supported_features = ClimateEntityFeature(0)
        self._setup_hvac_modes(config)
        self._setup_fan_modes(config)
        self._setup_preset_modes(config)
        self._setup_swing_modes(config)
        self._setup_temperature_features(config)
        self._setup_humidity_features(config)
        self._setup_aux_features(config)
        self._setup_power_feature(config)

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

    def _setup_hvac_modes(self, config: ConfigType) -> None:
        """Record the modes the device supports."""
        modes = config.get(CONF_HVAC_MODES)
        if modes:
            self._attr_hvac_modes = [
                HVACMode(str(HVACMode.OFF if mode == "off" else mode)) for mode in modes
            ]
        self._optimistic_attributes.add("hvac_mode")
        if CONF_STATE_TOPIC in config or CONF_MODE_TOPIC in config:
            self._optimistic_attributes.discard("hvac_mode")

    def _setup_fan_modes(self, config: ConfigType) -> None:
        """Enable the fan mode feature when fan modes can be set."""
        fan_modes = config.get(CONF_FAN_MODES)
        if not fan_modes and CONF_FAN_MODE_STATE_TOPIC not in config:
            return
        self._attr_fan_modes = list(fan_modes or [])
        self._attr_supported_features |= ClimateEntityFeature.FAN_MODE
        if CONF_FAN_MODE_STATE_TOPIC not in config:
            self._optimistic_attributes.add("fan_mode")

    def _setup_preset_modes(self, config: ConfigType) -> None:
        """Enable the preset mode feature when preset modes can be set."""
        preset_modes = config.get(CONF_PRESET_MODES)
        if not preset_modes and CONF_PRESET_MODE_STATE_TOPIC not in config:
            return
        modes = [str(mode) for mode in preset_modes or []]
        if PRESET_NONE not in modes:
            # The official integration always allows turning a preset off.
            modes.insert(0, str(PRESET_NONE))
        self._attr_preset_modes = modes
        self._attr_supported_features |= ClimateEntityFeature.PRESET_MODE
        if CONF_PRESET_MODE_STATE_TOPIC not in config:
            self._optimistic_attributes.add("preset_mode")

    def _setup_swing_modes(self, config: ConfigType) -> None:
        """Enable the swing mode feature when swing modes can be set."""
        swing_modes = config.get(CONF_SWING_MODES)
        if not swing_modes and CONF_SWING_MODE_STATE_TOPIC not in config:
            return
        self._attr_swing_modes = list(swing_modes or [])
        self._attr_supported_features |= ClimateEntityFeature.SWING_MODE
        if CONF_SWING_MODE_STATE_TOPIC not in config:
            self._optimistic_attributes.add("swing_mode")

    def _setup_temperature_features(self, config: ConfigType) -> None:
        """Enable the target temperature features described by *config*."""
        has_range_topics = any(
            key in config
            for key in (
                CONF_TARGET_TEMP_HIGH_TOPIC,
                CONF_TARGET_TEMP_LOW_TOPIC,
                CONF_TARGET_TEMP_HIGH_VALUE_TEMPLATE,
                CONF_TARGET_TEMP_LOW_VALUE_TEMPLATE,
            )
        )
        if (
            CONF_TEMPERATURE_COMMAND_TOPIC in config
            or CONF_TEMPERATURE_HIGH_COMMAND_TOPIC in config
            or CONF_TEMPERATURE_LOW_COMMAND_TOPIC in config
            or has_range_topics
        ):
            if has_range_topics:
                self._attr_supported_features |= (
                    ClimateEntityFeature.TARGET_TEMPERATURE_RANGE
                )
            else:
                self._attr_supported_features |= ClimateEntityFeature.TARGET_TEMPERATURE
        if CONF_CURRENT_TEMPERATURE_TOPIC in config:
            self._optimistic_attributes.discard("current_temperature")
        else:
            self._optimistic_attributes.add("current_temperature")

    def _setup_humidity_features(self, config: ConfigType) -> None:
        """Enable the target humidity feature and track its optimism."""
        if CONF_HUMIDITY_COMMAND_TOPIC in config:
            self._attr_supported_features |= ClimateEntityFeature.TARGET_HUMIDITY
        if CONF_HUMIDITY_STATE_TOPIC in config:
            self._optimistic_attributes.discard("current_humidity")
        else:
            self._optimistic_attributes.add("current_humidity")

    def _setup_aux_features(self, config: ConfigType) -> None:
        """Enable auxiliary heating when its state topic is configured."""
        if CONF_AUX_TEMPERATURE_STATE_TOPIC not in config:
            return
        self._attr_supported_features |= ClimateEntityFeature.AUX_HEAT

    def _setup_power_feature(self, config: ConfigType) -> None:
        """Enable the on/off feature when a power command topic is configured."""
        if CONF_POWER_COMMAND_TOPIC in config:
            self._attr_supported_features |= (
                ClimateEntityFeature.TURN_ON | ClimateEntityFeature.TURN_OFF
            )

    def _is_optimistic(self, attribute: str) -> bool:
        """Return True when *attribute* is set optimistically."""
        return self._optimistic or attribute in self._optimistic_attributes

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

    def _value(self, key: str, msg: MessageData) -> Any:
        """Return the rendered payload of *key* without stringifying it."""
        return self._template(key).async_render_with_possible_json_value(
            msg.payload, None
        )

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
        """Update the HVAC mode reported on ``state_topic``/``mode_topic``."""
        value = self._text(CONF_VALUE_TEMPLATE, msg)
        if value is None or (mode := self._hvac_mode(value)) is None:
            return
        if mode not in self._attr_hvac_modes:
            _LOGGER.warning("Got unsupported hvac mode %s", value)
            return
        self._attr_hvac_mode = mode
        write_state_request(self)

    def _hvac_mode(self, value: str) -> HVACMode | None:
        """Return the HVAC mode named by *value*, if it is a known mode."""
        try:
            return HVACMode(value)
        except ValueError:
            return None

    @callback
    def _fan_mode_received(self, msg: MessageData) -> None:
        """Update the fan mode reported on ``fan_mode_state_topic``."""
        value = self._text(CONF_FAN_MODE_VALUE_TEMPLATE, msg)
        if value is None or value == PAYLOAD_NONE:
            self._attr_fan_mode = None
            return
        fan_modes = self._attr_fan_modes or []
        if value in fan_modes:
            self._attr_fan_mode = value
        else:
            _LOGGER.warning("Got unsupported fan mode '%s'", value)

    @callback
    def _preset_mode_received(self, msg: MessageData) -> None:
        """Update the preset mode reported on ``preset_mode_state_topic``."""
        value = self._text(CONF_PRESET_MODE_VALUE_TEMPLATE, msg)
        if value is None or value == PAYLOAD_NONE:
            self._attr_preset_mode = None
            return
        preset_modes = self._attr_preset_modes or []
        if value in preset_modes:
            self._attr_preset_mode = value
        else:
            _LOGGER.warning("Got unsupported preset mode '%s'", value)

    @callback
    def _swing_mode_received(self, msg: MessageData) -> None:
        """Update the swing mode reported on ``swing_mode_state_topic``."""
        value = self._text(CONF_SWING_MODE_VALUE_TEMPLATE, msg)
        if value is None or value == PAYLOAD_NONE:
            self._attr_swing_mode = None
            return
        swing_modes = self._attr_swing_modes or []
        if value in swing_modes:
            self._attr_swing_mode = value
        else:
            _LOGGER.warning("Got unsupported swing mode '%s'", value)

    @callback
    def _current_temperature_received(self, msg: MessageData) -> None:
        """Update the current temperature of the device."""
        temperature = self._float(CONF_CURRENT_TEMPERATURE_TEMPLATE, msg)
        if temperature is None:
            return
        self._attr_current_temperature = self._celsius_to_unit(temperature)

    @callback
    def _target_temperature_high_received(self, msg: MessageData) -> None:
        """Update the upper target temperature bound."""
        temperature = self._float(CONF_TARGET_TEMP_HIGH_VALUE_TEMPLATE, msg)
        if temperature is None:
            return
        self._attr_target_temperature_high = self._celsius_to_unit(temperature)

    @callback
    def _target_temperature_low_received(self, msg: MessageData) -> None:
        """Update the lower target temperature bound."""
        temperature = self._float(CONF_TARGET_TEMP_LOW_VALUE_TEMPLATE, msg)
        if temperature is None:
            return
        self._attr_target_temperature_low = self._celsius_to_unit(temperature)

    @callback
    def _current_humidity_received(self, msg: MessageData) -> None:
        """Update the current humidity reported by the device."""
        humidity = self._float(CONF_HUMIDITY_VALUE_TEMPLATE, msg)
        if humidity is not None:
            self._attr_current_humidity = humidity

    @callback
    def _action_received(self, msg: MessageData) -> None:
        """Update the action the device is currently performing."""
        value = self._text(CONF_ACTION_TEMPLATE, msg)
        if value is None:
            return
        try:
            self._attr_hvac_action = HVACAction(value)
        except ValueError:
            _LOGGER.warning("Got unsupported hvac action '%s'", value)

    @callback
    def _aux_received(self, msg: MessageData) -> None:
        """Update the auxiliary heating state."""
        self._attr_aux_heat = msg.payload == self._payload_on

    @callback
    def _status_message_received(self, msg: MessageData) -> None:
        """Log the status topic payloads of this climate device."""
        _LOGGER.debug(
            "Status message '%s' received for climate %s", msg.payload, self.entity_id
        )

    # ------------------------------------------------------------------
    # subscriptions
    # ------------------------------------------------------------------
    def _prepare_subscribe_topics(self) -> None:
        """(Re)register every topic subscription of this climate device."""
        state_key = (
            CONF_MODE_TOPIC if CONF_MODE_TOPIC in self._config else CONF_STATE_TOPIC
        )
        if (
            not self.add_subscription(state_key, self._state_message_received, None)
            and CONF_STATE_TOPIC in self._config
        ):
            self.add_subscription(CONF_STATE_TOPIC, self._state_message_received, None)
        subscriptions = (
            (CONF_FAN_MODE_STATE_TOPIC, self._fan_mode_received),
            (CONF_PRESET_MODE_STATE_TOPIC, self._preset_mode_received),
            (CONF_SWING_MODE_STATE_TOPIC, self._swing_mode_received),
            (CONF_CURRENT_TEMPERATURE_TOPIC, self._current_temperature_received),
            (CONF_TARGET_TEMP_HIGH_TOPIC, self._target_temperature_high_received),
            (CONF_TARGET_TEMP_LOW_TOPIC, self._target_temperature_low_received),
            (CONF_HUMIDITY_STATE_TOPIC, self._current_humidity_received),
            (CONF_ACTION_TOPIC, self._action_received),
            (CONF_AUX_TEMPERATURE_STATE_TOPIC, self._aux_received),
            (CONF_STATUS_TOPIC, self._status_message_received),
        )
        for key, handler in subscriptions:
            self.add_subscription(key, handler, None)
        if CONF_MODE_TOPIC in self._config and CONF_STATE_TOPIC in self._config:
            # ``mode_topic`` replaces ``state_topic``; keep the old subscription
            # from a previous configuration alive only when both were used.
            self.add_subscription(CONF_STATE_TOPIC, self._state_message_received, None)

    async def async_added_to_hass(self) -> None:
        """Restore the last state before subscribing."""
        await super().async_added_to_hass()
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        if (mode := last_state.attributes.get("hvac_mode")) is not None:
            resolved = self._hvac_mode(str(mode))
            if resolved is not None and resolved in self._attr_hvac_modes:
                self._attr_hvac_mode = resolved
        for attribute, key in (
            ("fan_mode", "fan_mode"),
            ("preset_mode", "preset_mode"),
            ("swing_mode", "swing_mode"),
        ):
            if (value := last_state.attributes.get(key)) is not None:
                setattr(self, f"_attr_{attribute}", str(value))
        if (humidity := last_state.attributes.get("current_humidity")) is not None:
            self._attr_current_humidity = float(humidity)

    # ------------------------------------------------------------------
    # publishing helpers
    # ------------------------------------------------------------------
    async def _async_publish(
        self, topic_key: str, fallback_key: str, payload: Any
    ) -> None:
        """Publish *payload* to *topic_key*, falling back to the command topic."""
        topic = self._config.get(topic_key) or self._config.get(fallback_key)
        if topic is None:
            return
        await self.async_publish_with_config(str(topic), payload)

    async def _async_publish_temperature(
        self,
        topic_key: str,
        template_key: str,
        attr: str,
        temperature: float,
    ) -> bool:
        """Publish one temperature and update the attribute optimistically."""
        topic = self._config.get(topic_key) or self._config.get(
            CONF_TEMPERATURE_COMMAND_TOPIC
        )
        if topic is None:
            return False
        celsius = self._unit_to_celsius(temperature)
        rounded = _round_temperature(
            celsius, self._attr_target_temperature_step, UnitOfTemperature.CELSIUS
        )
        payload = self._command(template_key).async_render(rounded)
        await self.async_publish_with_config(str(topic), payload)
        setattr(self, attr, temperature)
        return True

    def _check_valid_mode(self, hvac_mode: HVACMode | None) -> bool:
        """Return True when *hvac_mode* may be switched to."""
        if hvac_mode is None:
            return True
        if hvac_mode in self._attr_hvac_modes:
            return True
        _LOGGER.warning(
            "HVAC mode %s is not supported by %s", hvac_mode.value, self.entity_id
        )
        return False

    async def _async_set_hvac_mode(self, hvac_mode: HVACMode) -> None:
        """Publish the new HVAC mode."""
        if not self._check_valid_mode(hvac_mode):
            return
        payload = self._command(CONF_VALUE_TEMPLATE).async_render(hvac_mode.value)
        topic = self._config.get(CONF_MODE_TOPIC) or self._config.get(CONF_STATE_TOPIC)
        if topic is not None:
            # Some devices report the mode on a separate topic; the official
            # integration always publishes to ``state_topic``/``mode_topic``.
            await self.async_publish_with_config(str(topic), payload)
        if self._is_optimistic("hvac_mode"):
            self._attr_hvac_mode = hvac_mode
            write_state_request(self)

    # ------------------------------------------------------------------
    # service actions
    # ------------------------------------------------------------------
    async def async_set_hvac_mode(self, hvac_mode: HVACMode) -> None:
        """Set the HVAC operation mode."""
        await self._async_set_hvac_mode(hvac_mode)

    async def async_turn_on(self) -> None:
        """Turn the device on with the power switch or the first sensible mode."""
        if CONF_POWER_COMMAND_TOPIC in self._config:
            payload = self._command(CONF_POWER_COMMAND_TEMPLATE).async_render(
                self._payload_on
            )
            await self.async_publish_with_config(
                str(self._config[CONF_POWER_COMMAND_TOPIC]), payload
            )
            return
        if not (target := self._on_target_mode()):
            _LOGGER.error(
                "%s does not support turning on; add power_command_topic or an"
                " appropriate hvac mode",
                self.entity_id,
            )
            return
        await self._async_set_hvac_mode(target)

    async def async_turn_off(self) -> None:
        """Turn the device off."""
        if CONF_POWER_COMMAND_TOPIC in self._config:
            payload = self._command(CONF_POWER_COMMAND_TEMPLATE).async_render(
                self._payload_off
            )
            await self.async_publish_with_config(
                str(self._config[CONF_POWER_COMMAND_TOPIC]), payload
            )
            return
        if HVACMode.OFF in self._attr_hvac_modes:
            await self._async_set_hvac_mode(HVACMode.OFF)
            return
        _LOGGER.error(
            "%s does not support turning off; add power_command_topic or the"
            " 'off' HVAC mode",
            self.entity_id,
        )

    def _on_target_mode(self) -> HVACMode | None:
        """Return the mode :meth:`async_turn_on` switches to, if any."""
        for mode in (HVACMode.HEAT_COOL, HVACMode.AUTO, HVACMode.COOL, HVACMode.HEAT):
            if mode in self._attr_hvac_modes:
                return mode
        return next(
            (mode for mode in self._attr_hvac_modes if mode != HVACMode.OFF), None
        )

    async def async_set_temperature(self, **kwargs: Any) -> None:
        """Set the target temperature, single value or high/low range."""
        hvac_mode_changed = False
        if (raw := kwargs.get(ATTR_HVAC_MODE)) is not None:
            hvac_mode = HVACMode(str(raw))
            if self._check_valid_mode(hvac_mode) and hvac_mode != self._attr_hvac_mode:
                await self.async_set_hvac_mode(hvac_mode)
                hvac_mode_changed = True
        updated = False
        if (
            ClimateEntityFeature.TARGET_TEMPERATURE_RANGE
            in self._attr_supported_features
        ):
            high = kwargs.get(ATTR_TARGET_TEMP_HIGH)
            low = kwargs.get(ATTR_TARGET_TEMP_LOW)
            if high is not None:
                updated |= await self._async_publish_temperature(
                    CONF_TEMPERATURE_HIGH_COMMAND_TOPIC,
                    CONF_TEMPERATURE_HIGH_COMMAND_TEMPLATE,
                    "_attr_target_temperature_high",
                    float(high),
                )
            if low is not None:
                updated |= await self._async_publish_temperature(
                    CONF_TEMPERATURE_LOW_COMMAND_TOPIC,
                    CONF_TEMPERATURE_LOW_COMMAND_TEMPLATE,
                    "_attr_target_temperature_low",
                    float(low),
                )
        if (temperature := kwargs.get(ATTR_TEMPERATURE)) is not None:
            updated |= await self._async_publish_temperature(
                CONF_TEMPERATURE_COMMAND_TOPIC,
                CONF_TEMPERATURE_COMMAND_TEMPLATE,
                "_attr_target_temperature",
                float(temperature),
            )
        if updated or hvac_mode_changed:
            write_state_request(self)

    async def async_set_humidity(self, humidity: int) -> None:
        """Set the target humidity."""
        if CONF_HUMIDITY_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set humidity' command for an unsupported device")
            return
        if not self.min_humidity <= humidity <= self.max_humidity:
            raise ValueError(
                f"Humidity must be between {self.min_humidity} and {self.max_humidity}%"
            )
        payload = self._command(CONF_HUMIDITY_COMMAND_TEMPLATE).async_render(humidity)
        await self.async_publish_with_config(
            str(self._config[CONF_HUMIDITY_COMMAND_TOPIC]), payload
        )
        self._attr_humidity = humidity
        write_state_request(self)

    async def async_set_fan_mode(self, fan_mode: str) -> None:
        """Set the fan mode."""
        fan_modes = self._attr_fan_modes or []
        if fan_mode not in fan_modes:
            _LOGGER.warning("Got unsupported fan mode '%s'", fan_mode)
            return
        if CONF_FAN_MODE_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set fan mode' command for an unsupported device")
            return
        payload = self._command(CONF_FAN_MODE_COMMAND_TEMPLATE).async_render(fan_mode)
        await self.async_publish_with_config(
            str(self._config[CONF_FAN_MODE_COMMAND_TOPIC]), payload
        )
        if self._is_optimistic("fan_mode"):
            self._attr_fan_mode = fan_mode
            write_state_request(self)

    async def async_set_preset_mode(self, preset_mode: str) -> None:
        """Set the preset mode."""
        preset_modes = self._attr_preset_modes or []
        if preset_mode not in preset_modes:
            _LOGGER.warning("Got unsupported preset mode '%s'", preset_mode)
            return
        if CONF_PRESET_MODE_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set preset mode' command for an unsupported device")
            return
        payload = self._command(CONF_PRESET_MODE_COMMAND_TEMPLATE).async_render(
            preset_mode
        )
        await self.async_publish_with_config(
            str(self._config[CONF_PRESET_MODE_COMMAND_TOPIC]), payload
        )
        if self._is_optimistic("preset_mode"):
            self._attr_preset_mode = preset_mode
            write_state_request(self)

    async def async_set_swing_mode(self, swing_mode: str) -> None:
        """Set the swing mode."""
        swing_modes = self._attr_swing_modes or []
        if swing_mode not in swing_modes:
            _LOGGER.warning("Got unsupported swing mode '%s'", swing_mode)
            return
        if CONF_SWING_MODE_COMMAND_TOPIC not in self._config:
            _LOGGER.error("Got 'set swing mode' command for an unsupported device")
            return
        payload = self._command(CONF_SWING_MODE_COMMAND_TEMPLATE).async_render(
            swing_mode
        )
        await self.async_publish_with_config(
            str(self._config[CONF_SWING_MODE_COMMAND_TOPIC]), payload
        )
        if self._is_optimistic("swing_mode"):
            self._attr_swing_mode = swing_mode
            write_state_request(self)

    async def async_set_aux_heat(self, on: bool) -> None:
        """Turn auxiliary heating on or off optimistically."""
        if ClimateEntityFeature.AUX_HEAT not in self._attr_supported_features:
            _LOGGER.error("Got 'set aux heat' command for an unsupported device")
            return
        payload = self._payload_on if on else self._payload_off
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]), payload
        )
        self._attr_aux = on
        write_state_request(self)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _precision_step(precision: Any) -> float | None:
    """Return the temperature step implied by a ``precision`` setting."""
    if precision is None:
        return None
    if isinstance(precision, str):
        return {
            PRECISION_WHOLE: 1.0,
            PRECISION_HALVES: 0.5,
            PRECISION_TENTHS: 0.1,
        }.get(precision)
    return {0: 1.0, 1: 0.5, 2: 0.1}.get(int(precision))


def _round_temperature(temperature: float, step: float | None, unit: str) -> float:
    """Round *temperature* to the configured step, like the official platform."""
    if step is None:
        return (
            round(temperature, 1)
            if unit == UnitOfTemperature.CELSIUS
            else round(temperature, 0)
        )
    if step == 0.1:
        return round(temperature, 1)
    if step == 0.5:
        return round(temperature * 2) / 2
    if step == 1.0:
        return float(round(temperature))
    return round(temperature, 1)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the platform of one hub through MQTT discovery."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttClimate, MqttClimate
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
        MqttClimate,
        discovery_hash,
    )
