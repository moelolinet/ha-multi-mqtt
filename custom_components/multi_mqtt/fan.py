"""Support for Multi MQTT fans.

This platform reproduces ``homeassistant/components/mqtt/fan.py`` of Home
Assistant 2025.1: every configuration key, every validation rule and every
runtime behaviour of the official platform, on top of a
:class:`custom_components.multi_mqtt.hub.MultiMqttHub` rather than the core
MQTT integration (which this integration must never import).
"""

from __future__ import annotations

import logging
import math
from collections.abc import Iterable, Mapping
from contextlib import suppress
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.fan import (
    ATTR_DIRECTION,
    ATTR_OSCILLATING,
    ATTR_PERCENTAGE,
    ATTR_PERCENTAGE_STEP,
    ATTR_PRESET_MODE,
    ATTR_PRESET_MODES,
    ENTITY_ID_FORMAT,
    FanEntity,
    FanEntityFeature,
)
from homeassistant.components.fan import DOMAIN as FAN_DOMAIN
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_NAME,
    CONF_STATE,
    STATE_ON,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import (
    AddEntitiesCallback,
    EntityPlatform,
)
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.percentage import (
    ordered_list_item_to_percentage,
    percentage_to_ordered_list_item,
    percentage_to_ranged_value,
    ranged_value_to_percentage,
)
from homeassistant.util.scaling import int_states_in_range

from .client import MessageData
from .config_schema import (
    PAYLOAD_NONE,
    boolean,
    ensure_list,
    positive_int,
    string,
)
from .const import (
    CONF_COMMAND_TOPIC,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_STATE_TOPIC,
    DEFAULT_OPTIMISTIC,
)
from .entity import (
    CONF_OPTIMISTIC,
    MULTI_MQTT_ATTRIBUTES_BLOCKED,
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    cv,
    make_discovery_schema,
    parse_json_dict,
    valid_publish_topic,
    valid_subscribe_topic,
    write_state_request,
)
from .hub import MultiMqttHub

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = FAN_DOMAIN
PARALLEL_UPDATES = 0

CONF_COMMAND_TEMPLATE: Final = "command_template"
CONF_DIRECTION_COMMAND_TEMPLATE: Final = "direction_command_template"
CONF_DIRECTION_COMMAND_TOPIC: Final = "direction_command_topic"
CONF_DIRECTION_STATE_TOPIC: Final = "direction_state_topic"
CONF_DIRECTION_VALUE_TEMPLATE: Final = "direction_value_template"
CONF_OSCILLATION_COMMAND_TEMPLATE: Final = "oscillation_command_template"
CONF_OSCILLATION_COMMAND_TOPIC: Final = "oscillation_command_topic"
CONF_OSCILLATION_STATE_TOPIC: Final = "oscillation_state_topic"
CONF_OSCILLATION_VALUE_TEMPLATE: Final = "oscillation_value_template"
CONF_PAYLOAD_OSCILLATION_OFF: Final = "payload_oscillation_off"
CONF_PAYLOAD_OSCILLATION_ON: Final = "payload_oscillation_on"
CONF_PAYLOAD_RESET_PERCENTAGE: Final = "payload_reset_percentage"
CONF_PAYLOAD_RESET_PRESET_MODE: Final = "payload_reset_preset_mode"
CONF_PERCENTAGE_COMMAND_TEMPLATE: Final = "percentage_command_template"
CONF_PERCENTAGE_COMMAND_TOPIC: Final = "percentage_command_topic"
CONF_PERCENTAGE_STATE_TOPIC: Final = "percentage_state_topic"
CONF_PERCENTAGE_VALUE_TEMPLATE: Final = "percentage_value_template"
CONF_PRESET_MODE_COMMAND_TEMPLATE: Final = "preset_mode_command_template"
CONF_PRESET_MODE_COMMAND_TOPIC: Final = "preset_mode_command_topic"
CONF_PRESET_MODE_STATE_TOPIC: Final = "preset_mode_state_topic"
CONF_PRESET_MODE_VALUE_TEMPLATE: Final = "preset_mode_value_template"
CONF_PRESET_MODES_LIST: Final = "preset_modes"
CONF_SPEED_RANGE_MAX: Final = "speed_range_max"
CONF_SPEED_RANGE_MIN: Final = "speed_range_min"
#: The legacy (pre ``speed_range``) fan speed keys of the official platform.
CONF_SPEED_COMMAND_TEMPLATE: Final = "speed_command_template"
CONF_SPEED_COMMAND_TOPIC: Final = "speed_command_topic"
CONF_SPEED_LIST: Final = "speeds"
CONF_SPEED_STATE_TOPIC: Final = "speed_state_topic"
CONF_SPEED_VALUE_TEMPLATE: Final = "speed_value_template"

DEFAULT_NAME: Final = "MQTT Fan"
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
DEFAULT_PAYLOAD_RESET: Final = "None"
DEFAULT_SPEED_RANGE_MIN: Final = 1
DEFAULT_SPEED_RANGE_MAX: Final = 100
CONF_STATE_VALUE_TEMPLATE: Final = "state_value_template"

#: The default legacy speed list, and the percentage each entry maps to.
DEFAULT_SPEED_LIST: Final[list[str]] = ["low", "medium", "high"]

#: The JSON keys of a combined fan state payload.
JSON_OSCILLATING_KEY: Final = ATTR_OSCILLATING
JSON_PERCENTAGE_KEY: Final = ATTR_PERCENTAGE
JSON_CURRENT_DIRECTION_KEY: Final = "current_direction"
JSON_PRESET_MODE_KEY: Final = ATTR_PRESET_MODE
JSON_SPEED_KEY: Final = "speed"
JSON_STATE_KEY: Final = "state"

OSCILLATE_ON_PAYLOAD: Final = "oscillate_on"
OSCILLATE_OFF_PAYLOAD: Final = "oscillate_off"

#: The legacy speed a percentage is reported as when a ``speeds`` list is used.
SPEED_LOW: Final = "low"
SPEED_MEDIUM: Final = "medium"
SPEED_HIGH: Final = "high"

#: The legacy fan speed keys, i.e. the ``speeds`` list and its topics.
SPEED_KEYS: Final = (
    CONF_SPEED_STATE_TOPIC,
    CONF_SPEED_COMMAND_TOPIC,
    CONF_SPEED_VALUE_TEMPLATE,
    CONF_SPEED_COMMAND_TEMPLATE,
    CONF_SPEED_LIST,
)

#: Every topic key of a fan configuration, used to build the topic lookup table.
TOPIC_KEYS: Final = (
    CONF_STATE_TOPIC,
    CONF_COMMAND_TOPIC,
    CONF_SPEED_STATE_TOPIC,
    CONF_SPEED_COMMAND_TOPIC,
    CONF_DIRECTION_STATE_TOPIC,
    CONF_DIRECTION_COMMAND_TOPIC,
    CONF_PERCENTAGE_STATE_TOPIC,
    CONF_PERCENTAGE_COMMAND_TOPIC,
    CONF_PRESET_MODE_STATE_TOPIC,
    CONF_PRESET_MODE_COMMAND_TOPIC,
    CONF_OSCILLATION_STATE_TOPIC,
    CONF_OSCILLATION_COMMAND_TOPIC,
)

FAN_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        ATTR_DIRECTION,
        ATTR_OSCILLATING,
        ATTR_PERCENTAGE_STEP,
        ATTR_PERCENTAGE,
        ATTR_PRESET_MODE,
        ATTR_PRESET_MODES,
    }
)


def valid_speed_range_configuration(config: ConfigType) -> ConfigType:
    """Validate the speed range of *config*, raise when it makes no sense."""
    if config[CONF_SPEED_RANGE_MIN] == 0:
        msg = "speed_range_min must be > 0"
        raise vol.Invalid(msg)
    if config[CONF_SPEED_RANGE_MIN] >= config[CONF_SPEED_RANGE_MAX]:
        msg = "speed_range_max must be > speed_range_min"
        raise vol.Invalid(msg)
    return config


def valid_preset_mode_configuration(config: ConfigType) -> ConfigType:
    """Validate the preset mode keys of *config*.

    Mirrors the official ``vol.Inclusive`` pair (``preset_modes`` and
    ``preset_mode_command_topic`` may not be used alone) plus the rule that the
    reset payload may not name one of the preset modes.
    """
    modes = config.get(CONF_PRESET_MODES_LIST)
    command_topic = config.get(CONF_PRESET_MODE_COMMAND_TOPIC)
    if modes and command_topic is None:
        msg = "preset_modes requires preset_mode_command_topic"
        raise vol.Invalid(msg)
    if command_topic is not None and not modes:
        msg = "preset_mode_command_topic requires a non-empty preset_modes list"
        raise vol.Invalid(msg)
    if command_topic is None and config.get(CONF_PRESET_MODE_STATE_TOPIC) is not None:
        msg = "preset_mode_state_topic requires preset_modes and a command topic"
        raise vol.Invalid(msg)
    if modes and config[CONF_PAYLOAD_RESET_PRESET_MODE] in modes:
        msg = "preset_modes must not contain payload_reset_preset_mode"
        raise vol.Invalid(msg)
    return config


def valid_speed_list_configuration(config: ConfigType) -> ConfigType:
    """Validate the legacy ``speeds`` group: it is all or nothing.

    The official platform pairs ``speeds`` with ``speed_command_topic`` through a
    ``vol.Inclusive`` group.  The list has a default, so the pair is checked here
    instead of through an ``Inclusive`` marker, whose default would be injected
    for a configuration that uses the percentage keys only.
    """
    if CONF_SPEED_STATE_TOPIC in config and CONF_SPEED_COMMAND_TOPIC not in config:
        msg = "speed_state_topic requires speed_command_topic and speeds"
        raise vol.Invalid(msg)
    if CONF_SPEED_COMMAND_TOPIC in config and not config.get(CONF_SPEED_LIST):
        msg = "speed_command_topic requires a non-empty speeds list"
        raise vol.Invalid(msg)
    return config


def valid_percentage_configuration(config: ConfigType) -> ConfigType:
    """Validate that ``percentage_*`` and the legacy ``speed_*`` keys are mixed.

    The official platform has one speed abstraction; a configuration that uses
    both the legacy list and the percentage keys has no unambiguous meaning.
    """
    legacy = [
        key
        for key in (
            CONF_SPEED_STATE_TOPIC,
            CONF_SPEED_COMMAND_TOPIC,
            CONF_SPEED_VALUE_TEMPLATE,
            CONF_SPEED_COMMAND_TEMPLATE,
        )
        if config.get(key) is not None
    ]
    modern = [
        key
        for key in (CONF_PERCENTAGE_STATE_TOPIC, CONF_PERCENTAGE_COMMAND_TOPIC)
        if config.get(key) is not None
    ]
    if legacy and modern:
        msg = (
            f"{', '.join(sorted(legacy))} cannot be combined with"
            f" {', '.join(sorted(modern))}"
        )
        raise vol.Invalid(msg)
    return config


def _ordered_speeds(value: Any) -> list[str]:
    """Return *value* as a de-duplicated list of non-empty speed names."""
    if isinstance(value, str):
        candidates = [value]
    elif isinstance(value, Iterable) and not isinstance(value, (Mapping, bytes)):
        candidates = [str(item) for item in value]
    else:
        candidates = [str(value)]
    speeds: list[str] = []
    for candidate in candidates:
        speed = candidate.strip()
        if not speed:
            msg = f"speeds must not contain an empty entry: {value!r}"
            raise vol.Invalid(msg)
        if speed not in speeds:
            speeds.append(speed)
    if not speeds:
        msg = "speeds must not be empty"
        raise vol.Invalid(msg)
    return speeds


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_DIRECTION_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_DIRECTION_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_DIRECTION_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_DIRECTION_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_OSCILLATION_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_OSCILLATION_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_OSCILLATION_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_OSCILLATION_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_PERCENTAGE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_PERCENTAGE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_PERCENTAGE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_PERCENTAGE_VALUE_TEMPLATE): cv.template,
        # ``preset_modes``/``preset_mode_command_topic`` and
        # ``speeds``/``speed_command_topic`` are inclusive pairs in the official
        # platform.  ``voluptuous`` injects the default of an ``Inclusive``
        # member even when the rest of the group is absent, which would break a
        # configuration that uses neither key, so both pairs are plain optional
        # keys and the pairing rules run in ``valid_preset_mode_configuration``
        # and ``valid_speed_list_configuration
        vol.Optional(CONF_PRESET_MODE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_PRESET_MODES_LIST, default=[]): ensure_list,
        vol.Optional(CONF_PRESET_MODE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_PRESET_MODE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_PRESET_MODE_VALUE_TEMPLATE): cv.template,
        vol.Optional(
            CONF_SPEED_RANGE_MIN, default=DEFAULT_SPEED_RANGE_MIN
        ): positive_int,
        vol.Optional(
            CONF_SPEED_RANGE_MAX, default=DEFAULT_SPEED_RANGE_MAX
        ): positive_int,
        vol.Optional(
            CONF_PAYLOAD_RESET_PERCENTAGE, default=DEFAULT_PAYLOAD_RESET
        ): string,
        vol.Optional(
            CONF_PAYLOAD_RESET_PRESET_MODE, default=DEFAULT_PAYLOAD_RESET
        ): string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): string,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): string,
        vol.Optional(
            CONF_PAYLOAD_OSCILLATION_OFF, default=OSCILLATE_OFF_PAYLOAD
        ): string,
        vol.Optional(CONF_PAYLOAD_OSCILLATION_ON, default=OSCILLATE_ON_PAYLOAD): string,
        vol.Optional(CONF_STATE_VALUE_TEMPLATE): cv.template,
        # The legacy speed list of the official platform.  ``speeds`` and
        # ``speed_command_topic`` are an inclusive pair; the state topic and the
        # two templates may only be used together with their own pair.
        # No schema default: an absent list has to stay absent so the legacy
        # keys can be told apart from the percentage keys, whose list is the
        # official ``DEFAULT_SPEED_LIST`` applied in ``_setup_from_config``.
        vol.Optional(CONF_SPEED_LIST): _ordered_speeds,
        vol.Optional(CONF_SPEED_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_SPEED_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_SPEED_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_SPEED_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): boolean,
    },
    extra=vol.ALLOW_EXTRA,
)


def _validate_fan_config(config: ConfigType) -> ConfigType:
    """Run every cross key validator of the official platform in order."""
    config = valid_speed_range_configuration(config)
    config = valid_percentage_configuration(config)
    config = valid_speed_list_configuration(config)
    return valid_preset_mode_configuration(config)


DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN,
    PLATFORM_SCHEMA_MODERN,
    validator=_validate_fan_config,
)


class MqttFan(MultiMqttPlatformEntity, RestoreEntity, FanEntity):
    """A Multi MQTT fan.

    Mirrors ``MqttFan`` of the official MQTT integration, including the
    per-attribute optimistic handling and the ``speed_range`` mapping.
    """

    _platform_domain = FAN_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ENTITY_ID_FORMAT
    _attributes_extra_blocked = FAN_ATTRIBUTES_BLOCKED | MULTI_MQTT_ATTRIBUTES_BLOCKED

    _attr_percentage: int | None = None
    _attr_preset_mode: str | None = None

    def __init__(
        self,
        hass: HomeAssistant,
        hub: MultiMqttHub,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the fan."""
        self._command_templates: dict[str, MqttCommandTemplate] = {}
        self._value_templates: dict[str, MqttValueTemplate] = {}
        self._payload: dict[str, str] = {}
        self._topic: dict[str, Any] = {}
        self._speed_range: tuple[int, int] = (
            DEFAULT_SPEED_RANGE_MIN,
            DEFAULT_SPEED_RANGE_MAX,
        )
        self._speed_list: list[str] = []
        self._feature_percentage = False
        self._feature_speed_list = False
        self._feature_preset_mode = False
        self._optimistic = DEFAULT_OPTIMISTIC
        self._optimistic_direction = DEFAULT_OPTIMISTIC
        self._optimistic_oscillation = DEFAULT_OPTIMISTIC
        self._optimistic_percentage = DEFAULT_OPTIMISTIC
        self._optimistic_preset_mode = DEFAULT_OPTIMISTIC
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the config schema of the platform."""
        return DISCOVERY_SCHEMA

    def _template(self, key: str) -> MqttValueTemplate:
        """Return the value template registered for *key*."""
        return self._value_templates[key]

    def _command(self, key: str) -> MqttCommandTemplate:
        """Return the command template registered for *key*."""
        return self._command_templates[key]

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)Setup the entity."""
        self._speed_range = (
            int(config[CONF_SPEED_RANGE_MIN]),
            int(config[CONF_SPEED_RANGE_MAX]),
        )
        self._topic = {key: config.get(key) for key in TOPIC_KEYS}
        self._payload = {
            "STATE_ON": str(config[CONF_PAYLOAD_ON]),
            "STATE_OFF": str(config[CONF_PAYLOAD_OFF]),
            "OSCILLATE_ON_PAYLOAD": str(config[CONF_PAYLOAD_OSCILLATION_ON]),
            "OSCILLATE_OFF_PAYLOAD": str(config[CONF_PAYLOAD_OSCILLATION_OFF]),
            "PERCENTAGE_RESET": str(config[CONF_PAYLOAD_RESET_PERCENTAGE]),
            "PRESET_MODE_RESET": str(config[CONF_PAYLOAD_RESET_PRESET_MODE]),
        }

        # ``speeds`` wins over the explicit list lookup, and the percentage
        # quartet is only used when the configuration has no legacy speeds.
        speeds = config.get(CONF_SPEED_LIST)
        self._speed_list = _ordered_speeds(speeds) if speeds else DEFAULT_SPEED_LIST
        self._feature_speed_list = config.get(CONF_SPEED_COMMAND_TOPIC) is not None
        self._feature_percentage = (
            config.get(CONF_PERCENTAGE_COMMAND_TOPIC) is not None
            and not self._feature_speed_list
        )
        self._feature_preset_mode = CONF_PRESET_MODE_COMMAND_TOPIC in config
        if self._feature_preset_mode:
            self._attr_preset_modes = [
                str(mode) for mode in config[CONF_PRESET_MODES_LIST]
            ]
        else:
            self._attr_preset_modes = []

        self._attr_speed_count = (
            min(int_states_in_range(self._speed_range), 100)
            if self._feature_percentage
            else len(self._speed_list) or 100
        )

        optimistic: bool = bool(config[CONF_OPTIMISTIC])
        self._optimistic = optimistic or self._topic[CONF_STATE_TOPIC] is None
        self._attr_assumed_state = bool(self._optimistic)
        self._optimistic_direction = (
            optimistic or self._topic[CONF_DIRECTION_STATE_TOPIC] is None
        )
        self._optimistic_oscillation = (
            optimistic or self._topic[CONF_OSCILLATION_STATE_TOPIC] is None
        )
        self._optimistic_percentage = optimistic or (
            self._topic[CONF_PERCENTAGE_STATE_TOPIC] is None
            and self._topic[CONF_SPEED_STATE_TOPIC] is None
        )
        self._optimistic_preset_mode = (
            optimistic or self._topic[CONF_PRESET_MODE_STATE_TOPIC] is None
        )

        features = FanEntityFeature.TURN_OFF | FanEntityFeature.TURN_ON
        if self._topic[CONF_OSCILLATION_COMMAND_TOPIC] is not None:
            features |= FanEntityFeature.OSCILLATE
        if self._topic[CONF_DIRECTION_COMMAND_TOPIC] is not None:
            features |= FanEntityFeature.DIRECTION
        if self._feature_percentage or self._feature_speed_list:
            features |= FanEntityFeature.SET_SPEED
        if self._feature_preset_mode:
            features |= FanEntityFeature.PRESET_MODE
        self._attr_supported_features = features

        command_templates: dict[str, Any] = {
            CONF_STATE: config.get(CONF_COMMAND_TEMPLATE),
            ATTR_DIRECTION: config.get(CONF_DIRECTION_COMMAND_TEMPLATE),
            ATTR_PERCENTAGE: config.get(
                CONF_SPEED_COMMAND_TEMPLATE,
                config.get(CONF_PERCENTAGE_COMMAND_TEMPLATE),
            ),
            ATTR_PRESET_MODE: config.get(CONF_PRESET_MODE_COMMAND_TEMPLATE),
            ATTR_OSCILLATING: config.get(CONF_OSCILLATION_COMMAND_TEMPLATE),
        }
        self._command_templates = {
            key: MqttCommandTemplate(templ, entity=self)
            for key, templ in command_templates.items()
        }

        value_templates: dict[str, Any] = {
            CONF_STATE: config.get(CONF_STATE_VALUE_TEMPLATE),
            ATTR_DIRECTION: config.get(CONF_DIRECTION_VALUE_TEMPLATE),
            ATTR_PERCENTAGE: config.get(
                CONF_SPEED_VALUE_TEMPLATE, config.get(CONF_PERCENTAGE_VALUE_TEMPLATE)
            ),
            ATTR_PRESET_MODE: config.get(CONF_PRESET_MODE_VALUE_TEMPLATE),
            ATTR_OSCILLATING: config.get(CONF_OSCILLATION_VALUE_TEMPLATE),
        }
        self._value_templates = {
            key: MqttValueTemplate(templ, entity=self)
            for key, templ in value_templates.items()
        }

    def _payload_of(self, msg: MessageData, key: str, template_key: str) -> Any:
        """Return the value *key* of a JSON payload, or the rendered payload.

        A device may publish every fan attribute in one JSON object.  Without a
        value template the payload is parsed and *key* is picked out of it; a
        configured template takes precedence because it already describes where
        the value lives.
        """
        rendered = self._template(template_key).async_render_with_possible_json_value(
            msg.payload
        )
        if (
            rendered is not None
            and self._value_templates[template_key].template is None
        ):
            parsed = parse_json_dict(rendered)
            if parsed is not None:
                return parsed.get(key)
        return rendered

    @callback
    def _state_received(self, msg: MessageData) -> None:
        """Handle a new state payload."""
        payload = self._payload_of(msg, JSON_STATE_KEY, CONF_STATE)
        if not payload:
            _LOGGER.debug("Ignoring empty state from '%s'", msg.topic)
            return
        if payload == self._payload["STATE_ON"]:
            self._attr_is_on = True
        elif payload == self._payload["STATE_OFF"]:
            self._attr_is_on = False
        elif payload == PAYLOAD_NONE:
            self._attr_is_on = None

    @callback
    def _percentage_received(self, msg: MessageData) -> None:
        """Handle a new percentage payload."""
        rendered = self._payload_of(msg, JSON_PERCENTAGE_KEY, ATTR_PERCENTAGE)
        if rendered is None:
            _LOGGER.debug("Ignoring empty speed from '%s'", msg.topic)
            return
        speed = str(rendered)
        if speed == self._payload["PERCENTAGE_RESET"]:
            self._attr_percentage = None
            return
        if self._feature_speed_list:
            try:
                self._attr_percentage = ordered_list_item_to_percentage(
                    self._speed_list, speed
                )
            except ValueError:
                _LOGGER.warning(
                    "'%s' received on topic %s. '%s' is not a valid speed name",
                    speed,
                    msg.topic,
                    speed,
                )
            return
        try:
            percentage = ranged_value_to_percentage(self._speed_range, int(speed))
        except ValueError:
            _LOGGER.warning(
                (
                    "'%s' received on topic %s. '%s' is not a valid speed within"
                    " the speed range"
                ),
                speed,
                msg.topic,
                speed,
            )
            return
        if percentage < 0 or percentage > 100:
            _LOGGER.warning(
                (
                    "'%s' received on topic %s. '%s' is not a valid speed within"
                    " the speed range"
                ),
                speed,
                msg.topic,
                speed,
            )
            return
        self._attr_percentage = percentage

    @callback
    def _preset_mode_received(self, msg: MessageData) -> None:
        """Handle a new preset mode payload."""
        rendered = self._payload_of(msg, JSON_PRESET_MODE_KEY, ATTR_PRESET_MODE)
        if rendered is None:
            return
        preset_mode = str(rendered)
        if preset_mode == self._payload["PRESET_MODE_RESET"]:
            self._attr_preset_mode = None
            return
        if not preset_mode:
            _LOGGER.debug("Ignoring empty preset_mode from '%s'", msg.topic)
            return
        if not self.preset_modes or preset_mode not in self.preset_modes:
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid preset mode",
                preset_mode,
                msg.topic,
                preset_mode,
            )
            return
        self._attr_preset_mode = preset_mode

    @callback
    def _oscillation_received(self, msg: MessageData) -> None:
        """Handle a new oscillation payload."""
        payload = self._payload_of(msg, JSON_OSCILLATING_KEY, ATTR_OSCILLATING)
        if not payload:
            _LOGGER.debug("Ignoring empty oscillation from '%s'", msg.topic)
            return
        if payload == self._payload["OSCILLATE_ON_PAYLOAD"]:
            self._attr_oscillating = True
        elif payload == self._payload["OSCILLATE_OFF_PAYLOAD"]:
            self._attr_oscillating = False

    @callback
    def _direction_received(self, msg: MessageData) -> None:
        """Handle a new direction payload."""
        direction = self._payload_of(msg, JSON_CURRENT_DIRECTION_KEY, ATTR_DIRECTION)
        if not direction:
            _LOGGER.debug("Ignoring empty direction from '%s'", msg.topic)
            return
        self._attr_current_direction = str(direction)

    def _prepare_subscribe_topics(self) -> None:
        """(Re)Subscribe to topics."""
        self.add_subscription(CONF_STATE_TOPIC, self._state_received, {"_attr_is_on"})
        self.add_subscription(
            CONF_PERCENTAGE_STATE_TOPIC, self._percentage_received, {"_attr_percentage"}
        )
        self.add_subscription(
            CONF_SPEED_STATE_TOPIC, self._percentage_received, {"_attr_percentage"}
        )
        self.add_subscription(
            CONF_PRESET_MODE_STATE_TOPIC,
            self._preset_mode_received,
            {"_attr_preset_mode"},
        )
        if self.add_subscription(
            CONF_OSCILLATION_STATE_TOPIC,
            self._oscillation_received,
            {"_attr_oscillating"},
        ):
            self._attr_oscillating = False
        self.add_subscription(
            CONF_DIRECTION_STATE_TOPIC,
            self._direction_received,
            {"_attr_current_direction"},
        )

    async def async_added_to_hass(self) -> None:
        """Restore the optimistic parts of the last state and subscribe."""
        await super().async_added_to_hass()
        state = await self.async_get_last_state()
        if state is None:
            return
        attributes: Mapping[str, Any] = state.attributes
        if self._optimistic and state.state not in (STATE_UNAVAILABLE, STATE_UNKNOWN):
            self._attr_is_on = state.state == STATE_ON
        if self._optimistic_percentage and (
            (percentage := attributes.get(ATTR_PERCENTAGE)) is not None
        ):
            with suppress(TypeError, ValueError):
                self._attr_percentage = int(percentage)
        if (
            self._optimistic_preset_mode
            and (preset_mode := attributes.get(ATTR_PRESET_MODE)) is not None
            and self.preset_modes
            and str(preset_mode) in self.preset_modes
        ):
            self._attr_preset_mode = str(preset_mode)
        if self._optimistic_oscillation and (
            (oscillating := attributes.get(ATTR_OSCILLATING)) is not None
        ):
            self._attr_oscillating = bool(oscillating)
        if self._optimistic_direction and (
            (direction := attributes.get(ATTR_DIRECTION)) is not None
        ):
            self._attr_current_direction = str(direction)
        write_state_request(self)

    @property
    def is_on(self) -> bool | None:
        """Return True if the fan is on.

        ``FanEntity`` computes this from the percentage; the official MQTT fan
        keeps the value reported on ``state_topic``.
        """
        return self._attr_is_on

    async def async_turn_on(
        self,
        percentage: int | None = None,
        preset_mode: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Turn the fan on, optionally with a percentage or preset mode."""
        await self._publish(CONF_COMMAND_TOPIC, CONF_STATE, self._payload["STATE_ON"])
        if percentage:
            await self.async_set_percentage(percentage)
        if preset_mode:
            await self.async_set_preset_mode(preset_mode)
        if self._optimistic:
            self._attr_is_on = True
            write_state_request(self)

    async def async_turn_off(self, **kwargs: Any) -> None:
        """Turn the fan off."""
        await self._publish(CONF_COMMAND_TOPIC, CONF_STATE, self._payload["STATE_OFF"])
        if self._optimistic:
            self._attr_is_on = False
            write_state_request(self)

    async def _publish(self, topic_key: str, template_key: str, value: Any) -> None:
        """Render *value* with the command template of *template_key* and publish."""
        payload = self._command(template_key).async_render(value)
        await self.async_publish_with_config(str(self._config[topic_key]), payload)

    async def async_set_percentage(self, percentage: int) -> None:
        """Set the percentage of the fan."""
        if percentage == 0:
            await self.async_turn_off()
            return
        if self._feature_speed_list:
            topic_key: str = CONF_SPEED_COMMAND_TOPIC
            payload: Any = percentage_to_ordered_list_item(self._speed_list, percentage)
        else:
            topic_key = CONF_PERCENTAGE_COMMAND_TOPIC
            payload = math.ceil(
                percentage_to_ranged_value(self._speed_range, percentage)
            )
        await self._publish(topic_key, ATTR_PERCENTAGE, payload)
        if self._optimistic_percentage:
            self._attr_percentage = percentage
            write_state_request(self)

    async def async_set_preset_mode(self, preset_mode: str) -> None:
        """Set the preset mode of the fan."""
        await self._publish(
            CONF_PRESET_MODE_COMMAND_TOPIC, ATTR_PRESET_MODE, preset_mode
        )
        if self._optimistic_preset_mode:
            self._attr_preset_mode = preset_mode
            write_state_request(self)

    async def async_oscillate(self, oscillating: bool) -> None:
        """Set the oscillation of the fan."""
        value = (
            self._payload["OSCILLATE_ON_PAYLOAD"]
            if oscillating
            else self._payload["OSCILLATE_OFF_PAYLOAD"]
        )
        await self._publish(CONF_OSCILLATION_COMMAND_TOPIC, ATTR_OSCILLATING, value)
        if self._optimistic_oscillation:
            self._attr_oscillating = oscillating
            write_state_request(self)

    async def async_set_direction(self, direction: str) -> None:
        """Set the direction of the fan."""
        await self._publish(CONF_DIRECTION_COMMAND_TOPIC, ATTR_DIRECTION, direction)
        if self._optimistic_direction:
            self._attr_current_direction = direction
            write_state_request(self)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the fan platform of one hub through MQTT discovery."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttFan, MqttFan
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: EntityPlatform,
    platform_name: str,
    discovery_hash: str | None = None,
) -> None:
    """Set up one fan of this platform from a YAML configuration block.

    ``yaml.py`` calls this hook; *discovery_hash* keeps the entity addressable
    when the YAML block is edited in place.
    """
    await async_setup_platform_yaml(
        hass,
        entry,
        config,
        platform,
        platform_name,
        MqttFan,
        discovery_hash,
    )
