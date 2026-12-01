"""Support for MQTT lights in the Multi MQTT integration.

The official MQTT integration ships three light implementations, selected with the
``schema`` key: ``classic`` (the default, one topic per attribute), ``json`` (a
single JSON payload on ``command_topic``) and ``template`` (the whole payload is
rendered by ``command_template``).  All three are implemented by the single
:class:`MqttLight` entity below; the matching schema constant is used to validate
the configuration and the entity behaviour branches on ``config[CONF_SCHEMA]``.

Hard rule of this integration: no default value is taken from the schema, every
default is applied explicitly with ``config.get(key, DEFAULT)``.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.light import (
    ATTR_BRIGHTNESS,
    ATTR_COLOR_MODE,
    ATTR_COLOR_TEMP,
    ATTR_COLOR_TEMP_KELVIN,
    ATTR_EFFECT,
    ATTR_EFFECT_LIST,
    ATTR_FLASH,
    ATTR_HS_COLOR,
    ATTR_MAX_COLOR_TEMP_KELVIN,
    ATTR_MIN_COLOR_TEMP_KELVIN,
    ATTR_RGB_COLOR,
    ATTR_SUPPORTED_COLOR_MODES,
    ATTR_TRANSITION,
    ATTR_WHITE,
    ATTR_XY_COLOR,
    DEFAULT_MAX_KELVIN,
    DEFAULT_MIN_KELVIN,
    ENTITY_ID_FORMAT,
    FLASH_LONG,
    FLASH_SHORT,
    ColorMode,
    LightEntity,
    LightEntityFeature,
    brightness_supported,
    valid_supported_color_modes,
)
from homeassistant.components.light import (
    DOMAIN as LIGHT_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_BRIGHTNESS,
    CONF_COLOR_TEMP,
    CONF_EFFECT,
    CONF_HS,
    CONF_OPTIMISTIC,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_RGB,
    CONF_XY,
    STATE_OFF,
    STATE_ON,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util import color as color_util
from homeassistant.util.json import json_loads

from .client import MessageData
from .config_schema import register_platform_schema
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_NAME,
    CONF_QOS,
    CONF_RETAIN,
    CONF_SCHEMA,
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
    check_state_too_long,
    cv,
    make_discovery_schema,
    payload_to_float,
    valid_publish_topic,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = LIGHT_DOMAIN
PARALLEL_UPDATES = 0

# ---------------------------------------------------------------------------
# Configuration keys used by the three light schemas
# ---------------------------------------------------------------------------
CONF_BRIGHTNESS_COMMAND_TEMPLATE: Final = "brightness_command_template"
CONF_BRIGHTNESS_COMMAND_TOPIC: Final = "brightness_command_topic"
CONF_BRIGHTNESS_SCALE: Final = "brightness_scale"
CONF_BRIGHTNESS_STATE_TOPIC: Final = "brightness_state_topic"
CONF_BRIGHTNESS_TEMPLATE: Final = "brightness_template"
CONF_BRIGHTNESS_VALUE_TEMPLATE: Final = "brightness_value_template"
CONF_BLUE_TEMPLATE: Final = "blue_template"
CONF_COLOR_MODE: Final = "color_mode"
CONF_COLOR_MODE_STATE_TOPIC: Final = "color_mode_state_topic"
CONF_COLOR_MODE_VALUE_TEMPLATE: Final = "color_mode_value_template"
CONF_COLOR_TEMP_COMMAND_TEMPLATE: Final = "color_temp_command_template"
CONF_COLOR_TEMP_COMMAND_TOPIC: Final = "color_temp_command_topic"
CONF_COLOR_TEMP_STATE_TOPIC: Final = "color_temp_state_topic"
CONF_COLOR_TEMP_TEMPLATE: Final = "color_temp_template"
CONF_COLOR_TEMP_VALUE_TEMPLATE: Final = "color_temp_value_template"
CONF_COMMAND_OFF_TEMPLATE: Final = "command_off_template"
CONF_COMMAND_ON_TEMPLATE: Final = "command_on_template"
CONF_EFFECT_COMMAND_TEMPLATE: Final = "effect_command_template"
CONF_EFFECT_COMMAND_TOPIC: Final = "effect_command_topic"
CONF_EFFECT_LIST: Final = "effect_list"
CONF_EFFECT_LIST_TOPIC: Final = "effect_list_topic"
CONF_EFFECT_STATE_TOPIC: Final = "effect_state_topic"
CONF_EFFECT_TEMPLATE: Final = "effect_template"
CONF_EFFECT_VALUE_TEMPLATE: Final = "effect_value_template"
CONF_FLASH_TIME_LONG: Final = "flash_time_long"
CONF_FLASH_TIME_SHORT: Final = "flash_time_short"
CONF_GREEN_TEMPLATE: Final = "green_template"
CONF_HS_COMMAND_TEMPLATE: Final = "hs_command_template"
CONF_HS_COMMAND_TOPIC: Final = "hs_command_topic"
CONF_HS_STATE_TOPIC: Final = "hs_state_topic"
CONF_HS_VALUE_TEMPLATE: Final = "hs_value_template"
CONF_MAX_MIREDS: Final = "max_mireds"
CONF_MIN_MIREDS: Final = "min_mireds"
CONF_ON_COMMAND_TYPE: Final = "on_command_type"
CONF_RED_TEMPLATE: Final = "red_template"
CONF_RGB_COMMAND_TEMPLATE: Final = "rgb_command_template"
CONF_RGB_COMMAND_TOPIC: Final = "rgb_command_topic"
CONF_RGB_STATE_TOPIC: Final = "rgb_state_topic"
CONF_RGB_VALUE_TEMPLATE: Final = "rgb_value_template"
CONF_STATE_VALUE_TEMPLATE: Final = "state_value_template"
CONF_SUPPORTED_COLOR_MODES: Final = "supported_color_modes"
CONF_WHITE_SCALE: Final = "white_scale"
CONF_WHITE_VALUE_TEMPLATE: Final = "white_value_template"
CONF_WHITE_VALUE_COMMAND_TEMPLATE: Final = "white_value_command_template"
CONF_WHITE_VALUE_COMMAND_TOPIC: Final = "white_value_command_topic"
CONF_WHITE_VALUE_TOPIC: Final = "white_value_topic"
CONF_XY_COMMAND_TEMPLATE: Final = "xy_command_template"
CONF_XY_COMMAND_TOPIC: Final = "xy_command_topic"
CONF_XY_STATE_TOPIC: Final = "xy_state_topic"
CONF_XY_VALUE_TEMPLATE: Final = "xy_value_template"

#: The values accepted by the ``schema`` key.
SCHEMA_CLASSIC: Final = "classic"
SCHEMA_JSON: Final = "json"
SCHEMA_TEMPLATE: Final = "template"

# ---------------------------------------------------------------------------
# Defaults; applied explicitly, never taken from the schema
# ---------------------------------------------------------------------------
DEFAULT_NAME: Final = "MQTT Light"
DEFAULT_BRIGHTNESS_SCALE: Final = 255
DEFAULT_WHITE_SCALE: Final = 255
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
DEFAULT_ON_COMMAND_TYPE: Final = "last"
DEFAULT_FLASH_TIME_SHORT: Final = 2
DEFAULT_FLASH_TIME_LONG: Final = 10
#: Payload that resets an attribute (an incoming ``None`` state).
PAYLOAD_NONE: Final = "None"

VALUES_ON_COMMAND_TYPE: Final = ("first", "last", "brightness")

#: Command topic suffixes of the classic schema, derived from ``command_topic``.
CLASSIC_COMMAND_SUFFIXES: Final = {
    CONF_BRIGHTNESS_COMMAND_TOPIC: "set_brightness",
    CONF_COLOR_TEMP_COMMAND_TOPIC: "set_color_temp",
    CONF_EFFECT_COMMAND_TOPIC: "set_effect",
    CONF_HS_COMMAND_TOPIC: "set_hs",
    CONF_RGB_COMMAND_TOPIC: "set_rgb",
    CONF_WHITE_VALUE_COMMAND_TOPIC: "set_white",
    CONF_XY_COMMAND_TOPIC: "set_xy",
}

#: State topic suffixes of the classic schema, derived from ``state_topic``.
CLASSIC_STATE_SUFFIXES: Final = {
    CONF_BRIGHTNESS_STATE_TOPIC: "brightness_state",
    CONF_COLOR_MODE_STATE_TOPIC: "color_mode_state",
    CONF_COLOR_TEMP_STATE_TOPIC: "color_temp_state",
    CONF_EFFECT_STATE_TOPIC: "effect_state",
    CONF_EFFECT_LIST_TOPIC: "effect_list",
    CONF_HS_STATE_TOPIC: "hs_state",
    CONF_RGB_STATE_TOPIC: "rgb_state",
    CONF_WHITE_VALUE_TOPIC: "white_value_state",
    CONF_XY_STATE_TOPIC: "xy_state",
}

MQTT_LIGHT_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        ATTR_BRIGHTNESS,
        ATTR_COLOR_MODE,
        ATTR_COLOR_TEMP,
        ATTR_COLOR_TEMP_KELVIN,
        ATTR_EFFECT,
        ATTR_EFFECT_LIST,
        ATTR_HS_COLOR,
        ATTR_MAX_COLOR_TEMP_KELVIN,
        ATTR_MIN_COLOR_TEMP_KELVIN,
        ATTR_RGB_COLOR,
        ATTR_SUPPORTED_COLOR_MODES,
        ATTR_XY_COLOR,
    }
)


# ---------------------------------------------------------------------------
# Schemas -- one block per light schema, all reachable through the ``schema`` key
# ---------------------------------------------------------------------------
def _common_entries() -> dict[Any, Any]:
    """Return the schema entries shared by all three light schemas."""
    return {
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): vol.All(
            vol.Coerce(int), vol.In((0, 1, 2))
        ),
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): cv.boolean,
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): cv.boolean,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_MAX_MIREDS): cv.positive_int,
        vol.Optional(CONF_MIN_MIREDS): cv.positive_int,
        vol.Optional(CONF_SCHEMA, default=SCHEMA_CLASSIC): vol.All(
            vol.Coerce(str), vol.Any(SCHEMA_CLASSIC, SCHEMA_JSON, SCHEMA_TEMPLATE)
        ),
    }


PLATFORM_SCHEMA_CLASSIC: Final = vol.Schema(
    {
        **_common_entries(),
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_STATE_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_BRIGHTNESS_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_BRIGHTNESS_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_BRIGHTNESS_SCALE, default=DEFAULT_BRIGHTNESS_SCALE): vol.All(
            vol.Coerce(int), vol.Range(min=1)
        ),
        vol.Optional(CONF_BRIGHTNESS_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_BRIGHTNESS_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_COLOR_MODE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_COLOR_MODE_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_COLOR_TEMP_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_COLOR_TEMP_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_COLOR_TEMP_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_COLOR_TEMP_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_EFFECT_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_EFFECT_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_EFFECT_LIST): vol.All(cv.ensure_list, [cv.string]),
        vol.Optional(CONF_EFFECT_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_EFFECT_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_EFFECT_LIST_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_HS_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_HS_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_HS_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_HS_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_ON_COMMAND_TYPE, default=DEFAULT_ON_COMMAND_TYPE): vol.In(
            VALUES_ON_COMMAND_TYPE
        ),
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): cv.string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): cv.string,
        vol.Optional(CONF_RGB_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_RGB_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_RGB_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_RGB_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_WHITE_SCALE, default=DEFAULT_WHITE_SCALE): vol.All(
            vol.Coerce(int), vol.Range(min=1)
        ),
        vol.Optional(CONF_WHITE_VALUE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_WHITE_VALUE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_WHITE_VALUE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_XY_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_XY_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_XY_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_XY_VALUE_TEMPLATE): cv.template,
    },
    extra=vol.ALLOW_EXTRA,
)

PLATFORM_SCHEMA_JSON: Final = vol.Schema(
    {
        **_common_entries(),
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_BRIGHTNESS, default=False): cv.boolean,
        vol.Optional(CONF_BRIGHTNESS_SCALE, default=DEFAULT_BRIGHTNESS_SCALE): vol.All(
            vol.Coerce(int), vol.Range(min=1)
        ),
        vol.Optional(CONF_COLOR_MODE): cv.boolean,
        vol.Optional(CONF_COLOR_TEMP, default=False): cv.boolean,
        vol.Optional(CONF_EFFECT, default=False): cv.boolean,
        vol.Optional(CONF_EFFECT_LIST): vol.All(cv.ensure_list, [cv.string]),
        vol.Optional(
            CONF_FLASH_TIME_SHORT, default=DEFAULT_FLASH_TIME_SHORT
        ): cv.positive_int,
        vol.Optional(
            CONF_FLASH_TIME_LONG, default=DEFAULT_FLASH_TIME_LONG
        ): cv.positive_int,
        vol.Optional(CONF_HS, default=False): cv.boolean,
        vol.Optional(CONF_RGB, default=False): cv.boolean,
        vol.Optional(CONF_SUPPORTED_COLOR_MODES): vol.All(
            cv.ensure_list, [vol.Coerce(ColorMode)], vol.Unique()
        ),
        vol.Optional(CONF_WHITE_SCALE, default=DEFAULT_WHITE_SCALE): vol.All(
            vol.Coerce(int), vol.Range(min=1)
        ),
        vol.Optional(CONF_XY, default=False): cv.boolean,
    },
    extra=vol.ALLOW_EXTRA,
)

PLATFORM_SCHEMA_TEMPLATE: Final = vol.Schema(
    {
        **_common_entries(),
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Required(CONF_COMMAND_ON_TEMPLATE): cv.template,
        vol.Required(CONF_COMMAND_OFF_TEMPLATE): cv.template,
        vol.Optional(CONF_BLUE_TEMPLATE): cv.template,
        vol.Optional(CONF_BRIGHTNESS_TEMPLATE): cv.template,
        vol.Optional(CONF_COLOR_TEMP_TEMPLATE): cv.template,
        vol.Optional(CONF_EFFECT_LIST): vol.All(cv.ensure_list, [cv.string]),
        vol.Optional(CONF_EFFECT_TEMPLATE): cv.template,
        vol.Optional(CONF_GREEN_TEMPLATE): cv.template,
        vol.Optional(CONF_RED_TEMPLATE): cv.template,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
    },
    extra=vol.ALLOW_EXTRA,
)

_LIGHT_SCHEMAS: Final = {
    SCHEMA_CLASSIC: PLATFORM_SCHEMA_CLASSIC,
    SCHEMA_JSON: PLATFORM_SCHEMA_JSON,
    SCHEMA_TEMPLATE: PLATFORM_SCHEMA_TEMPLATE,
}


def _validate_json_colors(config: ConfigType) -> ConfigType:
    """Mirror the color mode validation of the official JSON light schema."""
    deprecated = {CONF_COLOR_TEMP, CONF_HS, CONF_RGB, CONF_XY}
    supported = config.get(CONF_SUPPORTED_COLOR_MODES)
    if supported is not None:
        combined = sorted(key for key in deprecated if config.get(key))
        if combined:
            msg = "supported_color_modes must not be combined with any of " + ", ".join(
                combined
            )
            raise vol.Invalid(msg)
    if CONF_COLOR_MODE in config:
        _LOGGER.warning(
            "The `color_mode` flag of an MQTT JSON light is deprecated and has no"
            " effect, use `supported_color_modes` instead"
        )
    return config


def validate_mqtt_light(config: ConfigType) -> ConfigType:
    """Validate *config* with the schema selected by its ``schema`` key."""
    schema = str(config.get(CONF_SCHEMA, SCHEMA_CLASSIC)).lower()
    if schema == SCHEMA_JSON:
        return _validate_json_colors(PLATFORM_SCHEMA_JSON(dict(config)))
    if schema == SCHEMA_TEMPLATE:
        return PLATFORM_SCHEMA_TEMPLATE(dict(config))
    return PLATFORM_SCHEMA_CLASSIC(dict(config))


def _union_entries() -> dict[Any, Any]:
    """Return the merged schema entries of all three light schemas.

    The `schema` key selects the effective schema; :func:alidate_mqtt_light
    (passed to `make_discovery_schema`) applies the matching block, exactly
    like the official integration dispatches on the `schema` key.
    """
    entries: dict[Any, Any] = {}
    for block in _LIGHT_SCHEMAS.values():
        entries.update(dict(block.schema))
    return entries


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(_union_entries(), extra=vol.ALLOW_EXTRA)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_mqtt_light
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttLight(MultiMqttPlatformEntity, RestoreEntity, LightEntity):
    """Representation of a light that is updated by one MQTT hub.

    A single class serves all three schemas; :meth:`_setup_from_config` records
    which schema applies and every publish/receive path branches on it.
    """

    _platform_domain = LIGHT_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ENTITY_ID_FORMAT
    _attributes_extra_blocked = MQTT_LIGHT_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the light."""
        self._schema: str = SCHEMA_CLASSIC
        self._value_templates: dict[str, MqttValueTemplate] = {}
        self._command_templates: dict[str, MqttCommandTemplate] = {}
        self._topics: dict[str, str | None] = {}
        self._payload: dict[str, str] = {
            "on": DEFAULT_PAYLOAD_ON,
            "off": DEFAULT_PAYLOAD_OFF,
        }
        self._optimistic: bool = True
        self._optimistic_color_mode: bool = True
        self._optimistic_attributes: set[str] = set()
        self._flash_times: dict[str, int] = {}
        self._fixed_color_mode: ColorMode | str | None = None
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
        """(Re)initialise the light from *config*."""
        schema = str(config.get(CONF_SCHEMA, SCHEMA_CLASSIC)).lower()
        self._schema = schema if schema in _LIGHT_SCHEMAS else SCHEMA_CLASSIC
        self._value_templates = {
            key: MqttValueTemplate(config.get(key), entity=self)
            for key in (
                CONF_BRIGHTNESS_TEMPLATE,
                CONF_BRIGHTNESS_VALUE_TEMPLATE,
                CONF_BLUE_TEMPLATE,
                CONF_COLOR_MODE_VALUE_TEMPLATE,
                CONF_COLOR_TEMP_TEMPLATE,
                CONF_COLOR_TEMP_VALUE_TEMPLATE,
                CONF_EFFECT_LIST,
                CONF_EFFECT_TEMPLATE,
                CONF_EFFECT_VALUE_TEMPLATE,
                CONF_GREEN_TEMPLATE,
                CONF_HS_VALUE_TEMPLATE,
                CONF_RED_TEMPLATE,
                CONF_RGB_VALUE_TEMPLATE,
                CONF_STATE_VALUE_TEMPLATE,
                CONF_VALUE_TEMPLATE,
                CONF_XY_VALUE_TEMPLATE,
            )
        }
        self._command_templates = {
            key: MqttCommandTemplate(config.get(key), entity=self)
            for key in (
                CONF_BRIGHTNESS_COMMAND_TEMPLATE,
                CONF_COLOR_TEMP_COMMAND_TEMPLATE,
                CONF_COMMAND_OFF_TEMPLATE,
                CONF_COMMAND_ON_TEMPLATE,
                CONF_COMMAND_TEMPLATE,
                CONF_EFFECT_COMMAND_TEMPLATE,
                CONF_HS_COMMAND_TEMPLATE,
                CONF_RGB_COMMAND_TEMPLATE,
                CONF_WHITE_VALUE_COMMAND_TEMPLATE,
                CONF_XY_COMMAND_TEMPLATE,
            )
        }
        self._payload = {
            "on": str(config.get(CONF_PAYLOAD_ON, DEFAULT_PAYLOAD_ON)),
            "off": str(config.get(CONF_PAYLOAD_OFF, DEFAULT_PAYLOAD_OFF)),
        }
        self._attr_min_color_temp_kelvin = (
            color_util.color_temperature_mired_to_kelvin(max_mireds)
            if (max_mireds := config.get(CONF_MAX_MIREDS))
            else DEFAULT_MIN_KELVIN
        )
        self._attr_max_color_temp_kelvin = (
            color_util.color_temperature_mired_to_kelvin(min_mireds)
            if (min_mireds := config.get(CONF_MIN_MIREDS))
            else DEFAULT_MAX_KELVIN
        )
        self._attr_effect_list = config.get(CONF_EFFECT_LIST)
        if CONF_EFFECT_LIST_TOPIC in config:
            # The effect list is dynamic; the classic schema publishes it as a
            # comma separated or JSON list on `effect_list_topic`.
            self._attr_effect_list = []
        self._flash_times = {
            CONF_FLASH_TIME_SHORT: int(
                config.get(CONF_FLASH_TIME_SHORT, DEFAULT_FLASH_TIME_SHORT)
            ),
            CONF_FLASH_TIME_LONG: int(
                config.get(CONF_FLASH_TIME_LONG, DEFAULT_FLASH_TIME_LONG)
            ),
        }
        self._topics = {key: config.get(key) for key in self._config_topic_keys()}
        if self._schema == SCHEMA_JSON:
            self._setup_json_color_modes(config)
        elif self._schema == SCHEMA_TEMPLATE:
            self._setup_template_color_modes(config)
        else:
            self._setup_classic_color_modes(config)
        self._optimistic = bool(config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC))
        self._optimistic_color_mode = (
            self._optimistic or self._topics.get(CONF_COLOR_MODE_STATE_TOPIC) is None
        )
        self._attr_assumed_state = bool(self._optimistic)

    def _config_topic_keys(self) -> tuple[str, ...]:
        """Return the topic config keys read by :meth:`_setup_from_config`."""
        return (
            CONF_STATE_TOPIC,
            CONF_BRIGHTNESS_STATE_TOPIC,
            CONF_COLOR_MODE_STATE_TOPIC,
            CONF_COLOR_TEMP_STATE_TOPIC,
            CONF_EFFECT_STATE_TOPIC,
            CONF_EFFECT_LIST_TOPIC,
            CONF_HS_STATE_TOPIC,
            CONF_RGB_STATE_TOPIC,
            CONF_WHITE_VALUE_TOPIC,
            CONF_XY_STATE_TOPIC,
        )

    def _setup_classic_color_modes(self, config: ConfigType) -> None:
        """Derive the color modes of a classic light from its command topics."""
        supported: set[ColorMode] = set()
        # Each colour attribute has its own command topic, so the modes are
        # derived one by one, in the order the official classic light checks
        # them.  ``white_value_command_topic`` is the WHITE channel of a
        # colour light: it extends the RGB topic to RGBW/RGBWW and the XY
        # topic to xyY, which is why it is consumed by those branches.
        has_white = self._command_topic(CONF_WHITE_VALUE_COMMAND_TOPIC) is not None
        has_brightness_command = (
            self._command_topic(CONF_BRIGHTNESS_COMMAND_TOPIC) is not None
        )
        if self._command_topic(CONF_COLOR_TEMP_COMMAND_TOPIC) is not None:
            supported.add(ColorMode.COLOR_TEMP)
            self._attr_color_mode = ColorMode.COLOR_TEMP
        if self._command_topic(CONF_HS_COMMAND_TOPIC) is not None:
            supported.add(ColorMode.HS)
            self._attr_color_mode = ColorMode.HS
        if self._command_topic(CONF_RGB_COMMAND_TOPIC) is not None:
            if has_white and has_brightness_command:
                supported.add(ColorMode.RGBWW)
                self._attr_color_mode = ColorMode.RGBWW
            elif has_white:
                supported.add(ColorMode.RGBW)
                self._attr_color_mode = ColorMode.RGBW
            else:
                supported.add(ColorMode.RGB)
                self._attr_color_mode = ColorMode.RGB
        if self._command_topic(CONF_XY_COMMAND_TOPIC) is not None:
            if has_white:
                supported.add(ColorMode.xyY)
                self._attr_color_mode = ColorMode.xyY
            else:
                supported.add(ColorMode.XY)
                self._attr_color_mode = ColorMode.XY
        if has_white and not (supported - {ColorMode.COLOR_TEMP, ColorMode.HS}):
            # A white channel of a light without an RGB or XY topic is the
            # dedicated white channel of the WHITE colour mode.
            supported.add(ColorMode.WHITE)
            self._attr_color_mode = ColorMode.WHITE
        if not supported:
            if self._command_topic(CONF_BRIGHTNESS_COMMAND_TOPIC) is not None:
                supported = {ColorMode.BRIGHTNESS}
            else:
                supported = {ColorMode.ONOFF}
        if len(supported) > 1:
            # A classic light with several colour topics has no single
            # effective mode until the device reports one.
            self._attr_color_mode = ColorMode.UNKNOWN
        self._attr_supported_color_modes = valid_supported_color_modes(supported)
        self._fixed_color_mode = next(iter(supported)) if len(supported) == 1 else None
        features = LightEntityFeature(0)
        if self._command_topic(CONF_EFFECT_COMMAND_TOPIC) is not None:
            features |= LightEntityFeature.EFFECT
        self._attr_supported_features = features
        self._optimistic_attributes = {
            attribute
            for attribute, topic in (
                ("brightness", CONF_BRIGHTNESS_STATE_TOPIC),
                ("color_temp_kelvin", CONF_COLOR_TEMP_STATE_TOPIC),
                ("effect", CONF_EFFECT_STATE_TOPIC),
                ("hs_color", CONF_HS_STATE_TOPIC),
                ("rgb_color", CONF_RGB_STATE_TOPIC),
                ("white_value", CONF_WHITE_VALUE_TOPIC),
                ("xy_color", CONF_XY_STATE_TOPIC),
            )
            if self._state_topic(topic) is None
        }

    def _setup_json_color_modes(self, config: ConfigType) -> None:
        """Derive the color modes of a JSON light from its configuration."""
        supported = {
            ColorMode(str(mode))
            for mode in config.get(CONF_SUPPORTED_COLOR_MODES) or []
        }
        if not supported:
            # The boolean flags were deprecated in favour of
            # ``supported_color_modes`` but keep working.
            if config.get(CONF_COLOR_TEMP, False):
                supported.add(ColorMode.COLOR_TEMP)
            if config.get(CONF_HS, False):
                supported.add(ColorMode.HS)
            if config.get(CONF_RGB, False):
                supported.add(ColorMode.RGB)
            if config.get(CONF_XY, False):
                supported.add(ColorMode.XY)
            if config.get(CONF_BRIGHTNESS, False):
                supported.add(ColorMode.BRIGHTNESS)
            if not supported:
                supported.add(ColorMode.ONOFF)
        supported = valid_supported_color_modes(supported)
        self._attr_supported_color_modes = supported
        if len(supported) == 1:
            self._attr_color_mode = next(iter(supported))
            self._fixed_color_mode = self._attr_color_mode
        else:
            self._attr_color_mode = ColorMode.UNKNOWN
            self._fixed_color_mode = None
        features = LightEntityFeature.FLASH | LightEntityFeature.TRANSITION
        if config.get(CONF_EFFECT, False) or config.get(CONF_EFFECT_LIST) is not None:
            features |= LightEntityFeature.EFFECT
        self._attr_supported_features = features
        self._optimistic_attributes = set()
        if self._topics.get(CONF_EFFECT_LIST_TOPIC):
            self._optimistic_attributes.add("effect_list")

    def _setup_template_color_modes(self, config: ConfigType) -> None:
        """Derive the color modes of a template light from its templates."""
        supported: set[ColorMode] = set()
        if (
            config.get(CONF_RED_TEMPLATE) is not None
            and config.get(CONF_GREEN_TEMPLATE) is not None
            and config.get(CONF_BLUE_TEMPLATE) is not None
        ):
            supported.add(ColorMode.HS)
        if config.get(CONF_COLOR_TEMP_TEMPLATE) is not None:
            supported.add(ColorMode.COLOR_TEMP)
        if not supported:
            if config.get(CONF_BRIGHTNESS_TEMPLATE) is not None:
                supported.add(ColorMode.BRIGHTNESS)
            else:
                supported.add(ColorMode.ONOFF)
        self._attr_supported_color_modes = supported
        self._attr_color_mode = next(iter(supported))
        self._fixed_color_mode = self._attr_color_mode
        features = LightEntityFeature(0)
        if config.get(CONF_EFFECT_TEMPLATE) is not None:
            features |= LightEntityFeature.EFFECT
        elif config.get(CONF_EFFECT_LIST):
            msg = (
                "An MQTT template light with an effect list needs an"
                " effect_template to render the payload"
            )
            raise vol.Invalid(msg)
        self._attr_supported_features = features
        self._optimistic_attributes = set()

    def _state_topic(self, key: str) -> str | None:
        """Return the subscription topic of *key*, applying classic suffixes."""
        topic = self._topics.get(key) or self._config.get(key)
        if topic:
            return str(topic)
        if self._schema != SCHEMA_CLASSIC:
            return None
        state_topic = self._config.get(CONF_STATE_TOPIC)
        suffix = CLASSIC_STATE_SUFFIXES.get(key)
        if state_topic and suffix:
            return f"{state_topic}/{suffix}"
        return None

    def _command_topic(self, key: str) -> str | None:
        """Return the publish topic of *key*, applying classic suffixes."""
        topic = self._config.get(key)
        if topic:
            return str(topic)
        if self._schema != SCHEMA_CLASSIC:
            return None
        command_topic = self._config.get(CONF_COMMAND_TOPIC)
        if not command_topic:
            return None
        if key == CONF_COMMAND_TOPIC:
            return str(command_topic)
        suffix = CLASSIC_COMMAND_SUFFIXES.get(key)
        if suffix:
            return f"{command_topic}_{suffix}"
        return None

    def _is_optimistic(self, attribute: str) -> bool:
        """Return True when *attribute* is updated optimistically."""
        return self._optimistic or attribute in self._optimistic_attributes

    def _render(self, key: str, msg: MessageData) -> Any:
        """Render the payload of *msg* through the value template of *key*."""
        return self._template(key).async_render_with_possible_json_value(
            msg.payload, None
        )

    def _text(self, key: str, msg: MessageData) -> str | None:
        """Return the rendered payload of *key* as text, ignoring render errors."""
        rendered = self._render(key, msg)
        if rendered is None:
            return None
        if isinstance(rendered, (dict, list)):
            return json.dumps(rendered, ensure_ascii=False)
        return str(rendered)

    # ------------------------------------------------------------------
    # incoming state
    # ------------------------------------------------------------------
    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the light from one message on its state topic."""
        if self._schema == SCHEMA_JSON:
            self._json_state_received(msg)
            return
        if self._schema == SCHEMA_TEMPLATE:
            self._template_state_received(msg)
            return
        value = self._text(CONF_STATE_VALUE_TEMPLATE, msg)
        if value is None:
            return
        if check_state_too_long(_LOGGER, value, self.entity_id, msg):
            return
        if not value:
            _LOGGER.debug("Ignoring empty state message from '%s'", msg.topic)
            return
        if value == self._payload["on"]:
            self._attr_is_on = True
        elif value == self._payload["off"]:
            self._attr_is_on = False
        elif value == PAYLOAD_NONE:
            self._attr_is_on = None

    @callback
    def _attribute_message_received(self, msg: MessageData) -> None:
        """Dispatch one classic attribute message to its handler."""
        handlers = (
            (CONF_BRIGHTNESS_STATE_TOPIC, self._brightness_received),
            (CONF_COLOR_MODE_STATE_TOPIC, self._color_mode_received),
            (CONF_COLOR_TEMP_STATE_TOPIC, self._color_temp_received),
            (CONF_EFFECT_STATE_TOPIC, self._effect_received),
            (CONF_EFFECT_LIST_TOPIC, self._effect_list_received),
            (CONF_HS_STATE_TOPIC, self._hs_received),
            (CONF_RGB_STATE_TOPIC, self._rgb_received),
            (CONF_WHITE_VALUE_TOPIC, self._white_value_received),
            (CONF_XY_STATE_TOPIC, self._xy_received),
        )
        for key, handler in handlers:
            if self._state_topic(key) == msg.topic:
                handler(msg)
                return

    def _pair(self, value: str, parts: int, kind: str) -> list[float] | None:
        """Return *value* split into *parts* floats, or ``None`` when malformed."""
        chunks = value.split(",")
        if len(chunks) != parts:
            _LOGGER.warning("Invalid %s value received: %s", kind, value)
            return None
        try:
            return [float(chunk) for chunk in chunks]
        except (TypeError, ValueError):
            _LOGGER.warning("Invalid %s value received: %s", kind, value)
            return None

    @callback
    def _brightness_received(self, msg: MessageData) -> None:
        """Update the brightness reported on ``brightness_state_topic``."""
        value = self._text(CONF_BRIGHTNESS_VALUE_TEMPLATE, msg)
        if not value:
            _LOGGER.debug("Ignoring empty brightness message from '%s'", msg.topic)
            return
        try:
            device_value = payload_to_float(value)
        except (TypeError, ValueError):
            _LOGGER.warning("Could not parse brightness from %s", value)
            return
        if device_value == 0:
            _LOGGER.debug("Ignoring zero brightness from '%s'", msg.topic)
            return
        scale = int(self._config.get(CONF_BRIGHTNESS_SCALE, DEFAULT_BRIGHTNESS_SCALE))
        self._attr_brightness = min(round(device_value / scale * 255), 255)

    @callback
    def _color_mode_received(self, msg: MessageData) -> None:
        """Update the active color mode reported on ``color_mode_state_topic``."""
        value = self._text(CONF_COLOR_MODE_VALUE_TEMPLATE, msg)
        if not value:
            _LOGGER.debug("Ignoring empty color mode message from '%s'", msg.topic)
            return
        try:
            self._attr_color_mode = ColorMode(value)
        except ValueError:
            _LOGGER.warning("Unsupported color mode %s received", value)

    @callback
    def _color_temp_received(self, msg: MessageData) -> None:
        """Update the color temperature reported on ``color_temp_state_topic``."""
        value = self._text(CONF_COLOR_TEMP_VALUE_TEMPLATE, msg)
        if not value:
            _LOGGER.debug("Ignoring empty color temp message from '%s'", msg.topic)
            return
        try:
            mireds = int(payload_to_float(value))
        except (TypeError, ValueError):
            _LOGGER.warning("Could not parse color temp from %s", value)
            return
        self._attr_color_temp_kelvin = color_util.color_temperature_mired_to_kelvin(
            mireds
        )
        if self._optimistic_color_mode:
            self._attr_color_mode = ColorMode.COLOR_TEMP

    @callback
    def _effect_received(self, msg: MessageData) -> None:
        """Update the effect reported on ``effect_state_topic``."""
        value = self._text(CONF_EFFECT_VALUE_TEMPLATE, msg)
        if not value:
            _LOGGER.debug("Ignoring empty effect message from '%s'", msg.topic)
            return
        self._attr_effect = value

    @callback
    def _effect_list_received(self, msg: MessageData) -> None:
        """Update the effect list reported on ``effect_list_topic``."""
        rendered = self._render(CONF_EFFECT_VALUE_TEMPLATE, msg)
        if isinstance(rendered, (dict, list)):
            effects = [str(effect) for effect in rendered]
        elif rendered is None:
            return
        else:
            effects = [effect.strip() for effect in str(rendered).split(",")]
        self._attr_effect_list = [effect for effect in effects if effect]

    @callback
    def _hs_received(self, msg: MessageData) -> None:
        """Update the HS color reported on ``hs_state_topic``."""
        value = self._text(CONF_HS_VALUE_TEMPLATE, msg)
        if not value:
            _LOGGER.debug("Ignoring empty hs message from '%s'", msg.topic)
            return
        parts = self._pair(value, 2, "HS")
        if parts is None:
            return
        self._attr_hs_color = (parts[0], parts[1])
        if self._optimistic_color_mode:
            self._attr_color_mode = ColorMode.HS

    @callback
    def _rgb_received(self, msg: MessageData) -> None:
        """Update the RGB color reported on ``rgb_state_topic``."""
        value = self._text(CONF_RGB_VALUE_TEMPLATE, msg)
        if not value:
            _LOGGER.debug("Ignoring empty rgb message from '%s'", msg.topic)
            return
        parts = self._pair(value, 3, "RGB")
        if parts is None:
            return
        rgb = (int(parts[0]), int(parts[1]), int(parts[2]))
        if self._state_topic(CONF_BRIGHTNESS_STATE_TOPIC) is None:
            brightness = max(rgb)
            if brightness == 0:
                _LOGGER.debug(
                    "Ignoring rgb message with zero rgb brightness from '%s'", msg.topic
                )
                return
            self._attr_brightness = brightness
            rgb = tuple(min(round(channel / brightness * 255), 255) for channel in rgb)  # type: ignore[assignment]
        self._attr_rgb_color = rgb  # type: ignore[assignment]
        if self._optimistic_color_mode:
            self._attr_color_mode = ColorMode.RGB

    @callback
    def _white_value_received(self, msg: MessageData) -> None:
        """Update the white value reported on ``white_value_topic``."""
        rendered = self._render(CONF_WHITE_VALUE_TEMPLATE, msg)
        value = None if rendered is None else str(rendered)
        if not value:
            _LOGGER.debug("Ignoring empty white value message from '%s'", msg.topic)
            return
        try:
            device_value = payload_to_float(value)
        except (TypeError, ValueError):
            _LOGGER.warning("Could not parse white value from %s", value)
            return
        scale = int(self._config.get(CONF_BRIGHTNESS_SCALE, DEFAULT_BRIGHTNESS_SCALE))
        self._attr_brightness = min(round(device_value / scale * 255), 255)
        if self._optimistic_color_mode:
            self._attr_color_mode = ColorMode.WHITE

    @callback
    def _xy_received(self, msg: MessageData) -> None:
        """Update the XY color reported on ``xy_state_topic``."""
        value = self._text(CONF_XY_VALUE_TEMPLATE, msg)
        if not value:
            _LOGGER.debug("Ignoring empty xy message from '%s'", msg.topic)
            return
        parts = self._pair(value, 2, "XY")
        if parts is None:
            return
        self._attr_xy_color = (parts[0], parts[1])
        if self._optimistic_color_mode:
            self._attr_color_mode = ColorMode.XY

    def _json_state_received(self, msg: MessageData) -> None:
        """Update a JSON light from one message on `state_topic`."""
        value = self._text(CONF_VALUE_TEMPLATE, msg)
        if value is None:
            return
        if not value:
            _LOGGER.debug("Ignoring empty state message from '%s'", msg.topic)
            return
        if value == PAYLOAD_NONE:
            self._attr_is_on = None
            return
        try:
            state: Any = json_loads(value)
        except ValueError:
            _LOGGER.warning("Could not parse state payload on '%s'", msg.topic)
            return
        if not isinstance(state, dict):
            _LOGGER.warning("The state payload of an MQTT JSON light is not an object")
            return
        reported = state.get("state")
        if isinstance(reported, str):
            if reported.upper() == self._payload["on"].upper():
                self._attr_is_on = True
            elif reported.upper() == self._payload["off"].upper():
                self._attr_is_on = False
            else:
                _LOGGER.warning("Unsupported state '%s' received", reported)
        self._attr_supported_color_modes = valid_supported_color_modes(
            {
                ColorMode(str(mode))
                for mode in state.get("supported_color_modes") or []
                if str(mode) in {member.value for member in ColorMode}
            }
        )
        self._update_json_features(state)
        self._json_color_received(state)

    def _update_json_features(self, state: dict[str, Any]) -> None:
        """Update the optional features a JSON light reports in its state."""
        features = LightEntityFeature.FLASH | LightEntityFeature.TRANSITION
        if state.get("supported_features") is not None:
            try:
                reported = int(payload_to_float(state["supported_features"]))
            except (TypeError, ValueError):
                _LOGGER.warning(
                    "Invalid supported_features value received: %s",
                    state["supported_features"],
                )
            else:
                features |= LightEntityFeature(reported & 0x1C)
        if state.get("effect_list"):
            effects = state["effect_list"]
            if isinstance(effects, (list, tuple)):
                self._attr_effect_list = [str(effect) for effect in effects]
                features |= LightEntityFeature.EFFECT
        elif "effect" in state:
            features |= LightEntityFeature.EFFECT
        self._attr_supported_features = features

    def _json_color_received(self, state: dict[str, Any]) -> None:
        """Update the colour attributes reported by a JSON state payload."""
        if (color_mode := state.get("color_mode")) is not None:
            try:
                self._attr_color_mode = ColorMode(str(color_mode))
            except ValueError:
                _LOGGER.warning("Unsupported color mode %s received", str(color_mode))
        if (brightness := state.get("brightness")) is not None:
            try:
                self._attr_brightness = color_util.value_to_brightness(
                    (
                        1,
                        int(
                            self._config.get(
                                CONF_BRIGHTNESS_SCALE, DEFAULT_BRIGHTNESS_SCALE
                            )
                        ),
                    ),
                    payload_to_float(brightness),
                )
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid brightness value received")
        if (color_temp := state.get("color_temp")) is not None:
            try:
                mireds = int(payload_to_float(color_temp))
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid color_temp value received")
            else:
                if (
                    self.min_color_temp_kelvin
                    <= color_util.color_temperature_mired_to_kelvin(mireds)
                    <= self.max_color_temp_kelvin
                ):
                    self._attr_color_temp_kelvin = (
                        color_util.color_temperature_mired_to_kelvin(mireds)
                    )
                    self._attr_hs_color = None
                else:
                    _LOGGER.warning("Out of range color_temp value received")
        color = state.get("color")
        if isinstance(color, dict):
            self._json_color_value_received(color)
        effect_list = self._attr_effect_list
        if (effect := state.get("effect")) is not None and (
            not effect_list or str(effect) in effect_list
        ):
            self._attr_effect = str(effect)

    def _json_color_value_received(self, color: dict[str, Any]) -> None:
        """Update the `color` object of a JSON state payload."""
        if (xy := color.get("xy")) is not None and len(xy) == 2:
            try:
                self._attr_xy_color = (float(xy[0]), float(xy[1]))
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid xy color received")
            else:
                self._attr_hs_color = color_util.color_xy_to_hs(*self._attr_xy_color)
                self._attr_color_temp_kelvin = None
                if self._optimistic_color_mode:
                    self._attr_color_mode = ColorMode.XY
            return
        if (hue := color.get("h")) is not None and (sat := color.get("s")) is not None:
            try:
                self._attr_hs_color = (float(hue), float(sat))
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid hs color received")
            else:
                self._attr_color_temp_kelvin = None
                if self._optimistic_color_mode:
                    self._attr_color_mode = ColorMode.HS
            return
        rgb = color.get("rgb")
        if rgb is not None and len(rgb) == 3:
            try:
                rgb_color = (int(float(rgb[0])), int(float(rgb[1])), int(float(rgb[2])))
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid rgb color received")
                return
            self._attr_rgb_color = rgb_color
            self._attr_hs_color = color_util.color_RGB_to_hs(*rgb_color)
            self._attr_color_temp_kelvin = None
            if self._optimistic_color_mode:
                self._attr_color_mode = ColorMode.RGB

    @callback
    def _template_state_received(self, msg: MessageData) -> None:
        """Update a template light from one message on ``state_topic``."""
        value = self._text(CONF_VALUE_TEMPLATE, msg)
        if value is None:
            return
        if check_state_too_long(_LOGGER, value, self.entity_id, msg):
            return
        if not value:
            _LOGGER.debug("Ignoring empty state message from '%s'", msg.topic)
            return
        if value == self._payload["on"]:
            self._attr_is_on = True
        elif value == self._payload["off"]:
            self._attr_is_on = False
        elif value == PAYLOAD_NONE:
            self._attr_is_on = None
            return
        else:
            self._template_color_received(value)

    def _template_color_received(self, value: str) -> None:
        """Parse the colour/effect part of a template light state payload."""
        try:
            state: Any = json_loads(value)
        except ValueError:
            return
        if not isinstance(state, dict):
            return
        red, green, blue = state.get("red"), state.get("green"), state.get("blue")
        if red is not None and green is not None and blue is not None:
            try:
                rgb = (int(float(red)), int(float(green)), int(float(blue)))
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid color value received")
                return
            self._attr_hs_color = color_util.color_RGB_to_hs(*rgb)
            if self._optimistic_color_mode:
                self._attr_color_mode = ColorMode.HS
        if (color_temp := state.get("color_temp")) is not None:
            try:
                mireds = int(payload_to_float(color_temp))
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid color_temp value received")
                return
            self._attr_color_temp_kelvin = color_util.color_temperature_mired_to_kelvin(
                mireds
            )
            if self._optimistic_color_mode:
                self._attr_color_mode = ColorMode.COLOR_TEMP
        if (brightness := state.get("brightness")) is not None:
            try:
                self._attr_brightness = color_util.value_to_brightness(
                    (1, 255), payload_to_float(brightness)
                )
            except (TypeError, ValueError):
                _LOGGER.warning("Invalid brightness value received")
        if (effect := state.get("effect")) is not None:
            effect_list = self._config.get(CONF_EFFECT_LIST)
            if effect_list and str(effect) in effect_list:
                self._attr_effect = str(effect)
            else:
                _LOGGER.warning("Unsupported effect value received")

    # ------------------------------------------------------------------
    # subscriptions
    # ------------------------------------------------------------------
    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state and attribute subscriptions of this light."""
        if self._schema == SCHEMA_CLASSIC:
            for key in self._config_topic_keys():
                if key == CONF_STATE_TOPIC:
                    self.add_subscription(
                        key,
                        self._state_message_received,
                        {"_attr_is_on", "available"},
                    )
                    continue
                if self._state_topic(key) is None:
                    continue
                # The classic schema derives the topic from ``state_topic`` when
                # the explicit key is absent, so register it under its own key.
                if key not in self._config:
                    self._config[key] = self._state_topic(key)
                self.add_subscription(
                    key,
                    self._attribute_message_received,
                    self._classic_tracked_attributes(key),
                )
            return
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._state_message_received,
            {
                "_attr_brightness",
                "_attr_color_mode",
                "_attr_color_temp_kelvin",
                "_attr_effect",
                "_attr_effect_list",
                "_attr_hs_color",
                "_attr_is_on",
                "_attr_xy_color",
                "available",
            },
        )

    def _classic_tracked_attributes(self, key: str) -> set[str]:
        """Return the entity attributes one classic topic may change."""
        return {
            CONF_BRIGHTNESS_STATE_TOPIC: {"_attr_brightness"},
            CONF_COLOR_MODE_STATE_TOPIC: {"_attr_color_mode"},
            CONF_COLOR_TEMP_STATE_TOPIC: {"_attr_color_temp_kelvin"},
            CONF_EFFECT_STATE_TOPIC: {"_attr_effect"},
            CONF_EFFECT_LIST_TOPIC: {"_attr_effect_list"},
            CONF_HS_STATE_TOPIC: {"_attr_hs_color"},
            CONF_RGB_STATE_TOPIC: {"_attr_rgb_color"},
            CONF_WHITE_VALUE_TOPIC: {"_attr_brightness"},
            CONF_XY_STATE_TOPIC: {"_attr_xy_color"},
        }.get(key, set()) | {"available"}

    async def async_added_to_hass(self) -> None:
        """Restore the last state of an optimistic light and subscribe."""
        await super().async_added_to_hass()
        if not self._optimistic:
            return
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        self._attr_is_on = last_state.state == STATE_ON
        if last_state.state == STATE_OFF:
            self._attr_is_on = False
        if (brightness := last_state.attributes.get(ATTR_BRIGHTNESS)) is not None:
            self._attr_brightness = int(brightness)
        if (hs_color := last_state.attributes.get(ATTR_HS_COLOR)) is not None:
            self._attr_hs_color = tuple(hs_color)  # type: ignore[assignment]
        if (kelvin := last_state.attributes.get(ATTR_COLOR_TEMP_KELVIN)) is not None:
            self._attr_color_temp_kelvin = int(kelvin)
        if (effect := last_state.attributes.get(ATTR_EFFECT)) is not None:
            self._attr_effect = str(effect)
        self._update_color_mode()

    # ------------------------------------------------------------------
    # publishing
    # ------------------------------------------------------------------
    def _update_color_mode(self) -> None:
        """Pick the color mode matching the currently set color attributes."""
        if self._fixed_color_mode is not None:
            self._attr_color_mode = self._fixed_color_mode
            return
        if self._attr_color_mode not in (None, ColorMode.UNKNOWN):
            # A mode reported by the device (or set by an earlier command) wins.
            return
        if self._attr_hs_color is not None and ColorMode.HS in (
            self.supported_color_modes or set()
        ):
            self._attr_color_mode = ColorMode.HS
        elif self._attr_xy_color is not None and ColorMode.XY in (
            self.supported_color_modes or set()
        ):
            self._attr_color_mode = ColorMode.XY
        elif self._attr_rgb_color is not None and ColorMode.RGB in (
            self.supported_color_modes or set()
        ):
            self._attr_color_mode = ColorMode.RGB
        elif self._attr_color_temp_kelvin is not None and ColorMode.COLOR_TEMP in (
            self.supported_color_modes or set()
        ):
            self._attr_color_mode = ColorMode.COLOR_TEMP

    async def _async_publish_attribute(self, key: str, payload: Any) -> bool:
        """Publish *payload* to the command topic of *key*.

        Returns ``False`` when the light has no such topic, so the caller knows
        the feature is not available.
        """
        topic = self._command_topic(key)
        if topic is None:
            return False
        rendered = self._command(key).async_render(payload)
        await self.async_publish_with_config(topic, rendered)
        return True

    async def _async_set_classic_brightness(self, brightness: int) -> None:
        """Publish *brightness* (0 - 255) using the classic schema."""
        scale = int(self._config.get(CONF_BRIGHTNESS_SCALE, DEFAULT_BRIGHTNESS_SCALE))
        device_brightness = min(round(brightness / 255 * scale), scale)
        # Make sure the brightness is never rounded down to 0.
        device_brightness = max(device_brightness, 1)
        if await self._async_publish_attribute(
            CONF_BRIGHTNESS_COMMAND_TOPIC, device_brightness
        ) and self._is_optimistic("brightness"):
            self._attr_brightness = brightness

    def _flash_payload(self, kwargs: dict[str, Any]) -> dict[str, int]:
        """Return the classic ``identify`` payload asking for a flash."""
        flash = str(kwargs.get(ATTR_FLASH, ""))
        duration = self._flash_times.get(
            flash, self._flash_times.get(CONF_FLASH_TIME_SHORT, 2)
        )
        return {"identify": duration * 1000}

    def _scale_rgbxx(
        self, color: tuple[int, ...], kwargs: dict[str, Any]
    ) -> tuple[int, ...]:
        """Scale *color* with the requested brightness when brightness applies."""
        if (
            ATTR_BRIGHTNESS not in kwargs
            or ATTR_COLOR_TEMP_KELVIN in kwargs
            or not brightness_supported(self.supported_color_modes)
        ):
            return color
        return scale_rgbx(color, int(kwargs[ATTR_BRIGHTNESS]))

    def _color_fields(
        self, kwargs: dict[str, Any]
    ) -> tuple[dict[str, Any], ColorMode | None]:
        """Return the JSON ``color`` field and the color mode it implies."""
        supported = self.supported_color_modes or set()
        if (hs := kwargs.get(ATTR_HS_COLOR)) is not None and ColorMode.HS in supported:
            scaled = self._scale_rgbxx(color_util.color_hs_to_RGB(hs[0], hs[1]), kwargs)
            return (
                {"r": scaled[0], "g": scaled[1], "b": scaled[2]},
                ColorMode.HS,
            )
        if (
            rgb := kwargs.get(ATTR_RGB_COLOR)
        ) is not None and ColorMode.RGB in supported:
            scaled = self._scale_rgbxx(rgb, kwargs)
            return (
                {"r": scaled[0], "g": scaled[1], "b": scaled[2]},
                ColorMode.RGB,
            )
        if (xy := kwargs.get(ATTR_XY_COLOR)) is not None and ColorMode.XY in supported:
            return {"x": xy[0], "y": xy[1]}, ColorMode.XY
        return {}, None

    async def _async_turn_on_json(self, **kwargs: Any) -> None:
        """Turn a JSON light on with a single JSON payload."""
        message: dict[str, Any] = {"state": "ON"}
        should_update = False
        color, color_mode = self._color_fields(kwargs)
        if color:
            message["color"] = color
            if self._optimistic:
                self._attr_color_mode = color_mode or ColorMode.UNKNOWN
                should_update = True
        if (kelvin := kwargs.get(ATTR_COLOR_TEMP_KELVIN)) is not None:
            message["color_temp"] = color_util.color_temperature_kelvin_to_mired(kelvin)
            if self._optimistic:
                self._attr_color_temp_kelvin = int(kelvin)
                self._attr_hs_color = None
                self._attr_color_mode = ColorMode.COLOR_TEMP
                should_update = True
        if (
            brightness := kwargs.get(ATTR_BRIGHTNESS)
        ) is not None and brightness_supported(self.supported_color_modes):
            scale = int(
                self._config.get(CONF_BRIGHTNESS_SCALE, DEFAULT_BRIGHTNESS_SCALE)
            )
            message["brightness"] = max(
                round(color_util.brightness_to_value((1, scale), int(brightness))), 1
            )
            if self._optimistic:
                self._attr_brightness = int(brightness)
                should_update = True
        if (effect := kwargs.get(ATTR_EFFECT)) is not None and (
            LightEntityFeature.EFFECT & self.supported_features
        ):
            message["effect"] = str(effect)
            if self._optimistic:
                self._attr_effect = str(effect)
                should_update = True
        if (white := kwargs.get(ATTR_WHITE)) is not None and ColorMode.WHITE in (
            self.supported_color_modes or set()
        ):
            scale = int(self._config.get(CONF_WHITE_SCALE, DEFAULT_WHITE_SCALE))
            message["white"] = max(
                round(payload_to_float(white) / DEFAULT_WHITE_SCALE * scale), 1
            )
            if self._optimistic:
                self._attr_color_mode = ColorMode.WHITE
                self._attr_brightness = int(white)
                should_update = True
        self._add_flash_and_transition(message, **kwargs)
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]),
            json.dumps(message, ensure_ascii=False),
        )
        if self._optimistic:
            self._attr_is_on = True
            should_update = True
        if should_update:
            self.async_write_ha_state()

    def _add_flash_and_transition(self, message: dict[str, Any], **kwargs: Any) -> None:
        """Add the ``flash`` and ``transition`` fields of a JSON light payload."""
        if (flash := kwargs.get(ATTR_FLASH)) is not None:
            if flash == FLASH_SHORT and self._flash_times.get(CONF_FLASH_TIME_SHORT):
                message["flash"] = self._flash_times[CONF_FLASH_TIME_SHORT]
            elif flash == FLASH_LONG and self._flash_times.get(CONF_FLASH_TIME_LONG):
                message["flash"] = self._flash_times[CONF_FLASH_TIME_LONG]
        if kwargs.get(ATTR_TRANSITION) is not None:
            message["transition"] = int(kwargs[ATTR_TRANSITION])

    async def _async_turn_on_classic(self, **kwargs: Any) -> None:
        """Turn a classic light on, publishing one topic per attribute."""
        should_update = False
        on_command_type = str(
            self._config.get(CONF_ON_COMMAND_TYPE, DEFAULT_ON_COMMAND_TYPE)
        )
        flash_payload = self._flash_payload(kwargs)
        if (
            ATTR_FLASH in kwargs
            and flash_payload
            and await self._async_publish_attribute(CONF_COMMAND_TOPIC, flash_payload)
        ):
            should_update = True
        if ATTR_TRANSITION in kwargs:
            transition = float(kwargs[ATTR_TRANSITION])
            if await self._async_publish_attribute(
                CONF_COMMAND_TOPIC, {"transition": int(transition * 1000)}
            ):
                should_update = True
        if (
            ATTR_COLOR_TEMP_KELVIN in kwargs
            and not await self._async_set_classic_color_temp(
                int(kwargs[ATTR_COLOR_TEMP_KELVIN])
            )
        ):
            should_update = True
        if ATTR_HS_COLOR in kwargs:
            should_update |= await self._async_set_classic_hs(
                (kwargs[ATTR_HS_COLOR][0], kwargs[ATTR_HS_COLOR][1])
            )
        if ATTR_RGB_COLOR in kwargs:
            should_update |= await self._async_set_classic_rgb(
                (
                    int(kwargs[ATTR_RGB_COLOR][0]),
                    int(kwargs[ATTR_RGB_COLOR][1]),
                    int(kwargs[ATTR_RGB_COLOR][2]),
                )
            )
        if ATTR_XY_COLOR in kwargs:
            should_update |= await self._async_set_classic_xy(
                (kwargs[ATTR_XY_COLOR][0], kwargs[ATTR_XY_COLOR][1])
            )
        effect = kwargs.get(ATTR_EFFECT)
        if effect is not None and LightEntityFeature.EFFECT & self.supported_features:
            effect = str(effect)
            effect_list = self._config.get(CONF_EFFECT_LIST)
            if (
                (effect_list is None or effect in effect_list)
                and (
                    await self._async_publish_attribute(
                        CONF_EFFECT_COMMAND_TOPIC, effect
                    )
                )
                and self._is_optimistic("effect")
            ):
                self._attr_effect = effect
                should_update = True
        if ATTR_BRIGHTNESS in kwargs:
            await self._async_set_classic_brightness(int(kwargs[ATTR_BRIGHTNESS]))
            should_update = True
        if ATTR_WHITE in kwargs and self._command_topic(CONF_WHITE_VALUE_COMMAND_TOPIC):
            scale = int(self._config.get(CONF_WHITE_SCALE, DEFAULT_WHITE_SCALE))
            white = max(round(payload_to_float(kwargs[ATTR_WHITE]) / 255 * scale), 1)
            if await self._async_publish_attribute(
                CONF_WHITE_VALUE_COMMAND_TOPIC, white
            ) and self._is_optimistic("brightness"):
                self._attr_white_value = int(kwargs[ATTR_WHITE])
                self._attr_color_mode = ColorMode.WHITE
                should_update = True
        if on_command_type == "last":
            await self.async_publish_with_config(
                str(self._command_topic(CONF_COMMAND_TOPIC)), self._payload["on"]
            )
            should_update = True
        if self._optimistic:
            self._attr_is_on = True
            should_update = True
        if should_update:
            self.async_write_ha_state()

    async def _async_set_classic_color_temp(self, kelvin: int) -> bool:
        """Publish a classic color temperature; False when unsupported."""
        mireds = color_util.color_temperature_kelvin_to_mired(kelvin)
        if not await self._async_publish_attribute(
            CONF_COLOR_TEMP_COMMAND_TOPIC, mireds
        ):
            return False
        if self._is_optimistic("color_temp_kelvin"):
            self._attr_color_temp_kelvin = kelvin
            if self._optimistic_color_mode:
                self._attr_color_mode = ColorMode.COLOR_TEMP
        return True

    async def _async_set_classic_hs(self, hs_color: tuple[float, float]) -> bool:
        """Publish a classic HS color; False when unsupported."""
        if not await self._async_publish_attribute(
            CONF_HS_COMMAND_TOPIC, f"{hs_color[0]:f},{hs_color[1]:f}"
        ):
            return False
        if self._is_optimistic("hs_color"):
            self._attr_hs_color = hs_color
            if self._optimistic_color_mode:
                self._attr_color_mode = ColorMode.HS
        return True

    async def _async_set_classic_rgb(self, rgb_color: tuple[int, int, int]) -> bool:
        """Publish a classic RGB color; False when unsupported."""
        if not await self._async_publish_attribute(
            CONF_RGB_COMMAND_TOPIC, f"{rgb_color[0]},{rgb_color[1]},{rgb_color[2]}"
        ):
            return False
        if self._is_optimistic("rgb_color"):
            self._attr_rgb_color = rgb_color
            if self._optimistic_color_mode:
                self._attr_color_mode = ColorMode.RGB
        return True

    async def _async_set_classic_xy(self, xy_color: tuple[float, float]) -> bool:
        """Publish a classic XY color; False when unsupported."""
        if not await self._async_publish_attribute(
            CONF_XY_COMMAND_TOPIC, f"{xy_color[0]:f},{xy_color[1]:f}"
        ):
            return False
        if self._is_optimistic("xy_color"):
            self._attr_xy_color = xy_color
            if self._optimistic_color_mode:
                self._attr_color_mode = ColorMode.XY
        return True

    async def _async_turn_on_template(self, **kwargs: Any) -> None:
        """Turn a template light on; the template renders the whole payload."""
        values: dict[str, Any] = {"state": True}
        if self._optimistic:
            self._attr_is_on = True
        if (brightness := kwargs.get(ATTR_BRIGHTNESS)) is not None:
            values["brightness"] = int(brightness)
            if self._optimistic:
                self._attr_brightness = int(brightness)
        if (kelvin := kwargs.get(ATTR_COLOR_TEMP_KELVIN)) is not None:
            values["color_temp"] = color_util.color_temperature_kelvin_to_mired(kelvin)
            if self._optimistic:
                self._attr_color_temp_kelvin = int(kelvin)
                self._attr_hs_color = None
                self._update_color_mode()
        if (hs_color := kwargs.get(ATTR_HS_COLOR)) is not None:
            # Scale the RGB values with the brightness unless a brightness
            # template makes the device do the scaling itself.
            if CONF_BRIGHTNESS_TEMPLATE in self._config:
                brightness_value: float = 255
            else:
                brightness_value = float(
                    kwargs.get(ATTR_BRIGHTNESS, self._attr_brightness or 255)
                )
            rgb = color_util.color_hsv_to_RGB(
                hs_color[0], hs_color[1], brightness_value / 255 * 100
            )
            values.update(
                {
                    "red": rgb[0],
                    "green": rgb[1],
                    "blue": rgb[2],
                    "hue": hs_color[0],
                    "sat": hs_color[1],
                }
            )
            if self._optimistic:
                self._attr_color_temp_kelvin = None
                self._attr_hs_color = (hs_color[0], hs_color[1])
                self._update_color_mode()
        if (effect := kwargs.get(ATTR_EFFECT)) is not None:
            values["effect"] = str(effect)
            if self._optimistic:
                self._attr_effect = str(effect)
        if (flash := kwargs.get(ATTR_FLASH)) is not None:
            values["flash"] = str(flash)
        if (transition := kwargs.get(ATTR_TRANSITION)) is not None:
            values["transition"] = transition
        payload = self._command(CONF_COMMAND_ON_TEMPLATE).async_render(None, values)
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]), payload
        )
        if self._optimistic:
            self.async_write_ha_state()

    async def async_turn_on(self, **kwargs: Any) -> None:
        """Turn the light on, publishing according to the configured schema."""
        if ATTR_COLOR_TEMP in kwargs and ATTR_COLOR_TEMP_KELVIN not in kwargs:
            kwargs[ATTR_COLOR_TEMP_KELVIN] = (
                color_util.color_temperature_mired_to_kelvin(
                    int(kwargs.pop(ATTR_COLOR_TEMP))
                )
            )
        if self._schema == SCHEMA_JSON:
            await self._async_turn_on_json(**kwargs)
            return
        if self._schema == SCHEMA_TEMPLATE:
            await self._async_turn_on_template(**kwargs)
            return
        await self._async_turn_on_classic(**kwargs)

    async def async_turn_off(self, **kwargs: Any) -> None:
        """Turn the light off."""
        if self._schema == SCHEMA_JSON:
            message: dict[str, Any] = {"state": "OFF"}
            self._add_flash_and_transition(message, **kwargs)
            payload: Any = json.dumps(message, ensure_ascii=False)
        elif self._schema == SCHEMA_TEMPLATE:
            values: dict[str, Any] = {"state": False}
            if (transition := kwargs.get(ATTR_TRANSITION)) is not None:
                values["transition"] = transition
            payload = self._command(CONF_COMMAND_OFF_TEMPLATE).async_render(
                None, values
            )
        else:
            payload = self._payload["off"]
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]), payload
        )
        if self._optimistic:
            self._attr_is_on = False
            self.async_write_ha_state()

    async def async_set_color_temp(self, **kwargs: Any) -> None:
        """Set the color temperature of the light."""
        if (kelvin := kwargs.get(ATTR_COLOR_TEMP_KELVIN)) is None:
            if (mireds := kwargs.get(ATTR_COLOR_TEMP)) is None:
                return
            kelvin = color_util.color_temperature_mired_to_kelvin(int(mireds))
        await self.async_turn_on(
            **{ATTR_COLOR_TEMP_KELVIN: int(kelvin), **self._carry(kwargs)}
        )

    async def async_set_brightness(self, **kwargs: Any) -> None:
        """Set the brightness of the light."""
        if (brightness := kwargs.get(ATTR_BRIGHTNESS)) is None:
            return
        await self.async_turn_on(
            **{ATTR_BRIGHTNESS: int(brightness), **self._carry(kwargs)}
        )

    async def async_set_hs_color(self, **kwargs: Any) -> None:
        """Set the HS color of the light."""
        if (hs_color := kwargs.get(ATTR_HS_COLOR)) is None:
            return
        await self.async_turn_on(
            **{ATTR_HS_COLOR: (hs_color[0], hs_color[1]), **self._carry(kwargs)}
        )

    async def async_set_rgb_color(self, **kwargs: Any) -> None:
        """Set the RGB color of the light."""
        if (rgb_color := kwargs.get(ATTR_RGB_COLOR)) is None:
            return
        await self.async_turn_on(
            **{
                ATTR_RGB_COLOR: (
                    int(rgb_color[0]),
                    int(rgb_color[1]),
                    int(rgb_color[2]),
                ),
                **self._carry(kwargs),
            }
        )

    async def async_set_xy_color(self, **kwargs: Any) -> None:
        """Set the XY color of the light."""
        if (xy_color := kwargs.get(ATTR_XY_COLOR)) is None:
            return
        await self.async_turn_on(
            **{ATTR_XY_COLOR: (xy_color[0], xy_color[1]), **self._carry(kwargs)}
        )

    async def async_set_white_value(self, **kwargs: Any) -> None:
        """Set the white value of the light."""
        if (white := kwargs.get(ATTR_WHITE)) is None:
            return
        await self.async_turn_on(**{ATTR_WHITE: int(white), **self._carry(kwargs)})

    async def async_set_effect(self, **kwargs: Any) -> None:
        """Set the effect of the light."""
        if (effect := kwargs.get(ATTR_EFFECT)) is None:
            return
        await self.async_turn_on(**{ATTR_EFFECT: str(effect), **self._carry(kwargs)})

    def _carry(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        """Return the transition/effect/flash arguments *kwargs* also carries."""
        return {
            key: kwargs[key]
            for key in (ATTR_TRANSITION, ATTR_EFFECT, ATTR_FLASH, ATTR_BRIGHTNESS)
            if key in kwargs
        }


def scale_rgbx(color: tuple[int, ...], brightness: int) -> tuple[int, ...]:
    """Scale *color* to *brightness*, normalising it to 100 % first."""
    normalized = color_util.scale_rgb(*color)
    scaled = color_util.color_rgb_brightnessed(
        *[round(channel * brightness / 255) for channel in normalized]
    )
    return tuple(scaled)  # type: ignore[return-value]


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT light platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttLight, MqttLight
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT light from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttLight
    )
