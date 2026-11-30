"""Support for MQTT vacuums in the Multi MQTT integration.

The platform mirrors the state vacuum of the official MQTT integration: a command
topic carrying the official payloads, an optional plain or JSON ``state_topic``,
an optional fan speed and brightness quartet, and the battery level reported by a
JSON status payload.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Iterable, Mapping
from contextlib import suppress
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.vacuum import (
    ATTR_FAN_SPEED,
    ATTR_FAN_SPEED_LIST,
    ENTITY_ID_FORMAT,
    StateVacuumEntity,
    VacuumActivity,
    VacuumEntityFeature,
)
from homeassistant.components.vacuum import (
    DOMAIN as VACUUM_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_BATTERY_LEVEL,
    CONF_NAME,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback, EntityPlatform
from homeassistant.helpers.json import json_dumps
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import (
    ConfigType,
    DiscoveryInfoType,
    VolSchemaType,
)
from homeassistant.util.percentage import (
    scale_ranged_value_to_int_range,
    scale_to_ranged_value,
)

from .client import MessageData
from .config_schema import (
    PAYLOAD_NONE,
    boolean,
    register_platform_schema,
    string,
)
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_DEFAULT_VALUE,
    CONF_ENCODING,
    CONF_QOS,
    CONF_RETAIN,
    CONF_SCHEMA,
    CONF_STATE_TOPIC,
    CONF_STATE_VALUE_TEMPLATE,
    CONF_VALUE_TEMPLATE,
    DEFAULT_ENCODING,
    DEFAULT_QOS,
    DEFAULT_RETAIN,
)
from .entity import (
    CONF_OPTIMISTIC,
    MULTI_MQTT_ATTRIBUTES_BLOCKED,
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    check_state_too_long,
    cv,
    make_discovery_schema,
    parse_json_dict,
    positive_int,
    valid_publish_topic,
    valid_qos_schema,
    valid_subscribe_topic,
    write_state_request,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = VACUUM_DOMAIN
PARALLEL_UPDATES = 0

DEFAULT_NAME: Final = "MQTT Vacuum"
#: The fan speeds a vacuum without an explicit ``speeds`` list offers.
DEFAULT_SPEEDS: Final[list[str]] = ["min", "medium", "high"]
#: The official default of ``brightness_scale``.
DEFAULT_BRIGHTNESS_SCALE: Final = 10
#: The only schema accepted so far: a JSON status payload.
SUPPORTED_SCHEMA: Final = "json"

# The configuration keys of this platform that ``homeassistant.const`` does not
# export.
CONF_PAYLOAD_START: Final = "payload_start"
CONF_PAYLOAD_STOP: Final = "payload_stop"
CONF_PAYLOAD_RETURN_TO_BASE: Final = "payload_return_to_base"
CONF_PAYLOAD_TURN_ON: Final = "payload_turn_on"
CONF_PAYLOAD_TURN_OFF: Final = "payload_turn_off"
CONF_PAYLOAD_CLEAN_SPOT: Final = "payload_clean_spot"
CONF_PAYLOAD_LOCATE: Final = "payload_locate"
CONF_PAYLOAD_START_PAUSE: Final = "payload_start_pause"
CONF_PAYLOAD_PAUSE: Final = "payload_pause"
CONF_STATE_IDLE: Final = "state_idle"
CONF_STATE_PAUSED: Final = "state_paused"
CONF_STATE_RETURNING: Final = "state_returning"
CONF_STATE_CLEANING: Final = "state_cleaning"
CONF_STATE_DOCKED: Final = "state_docked"

#: The key of a JSON status payload that reports one activity, paired with
#: the configuration key that overrides the payload of that activity.
ACTIVITY_KEYS: Final[Mapping[VacuumActivity, tuple[str, str]]] = {
    VacuumActivity.IDLE: ("idle", CONF_STATE_IDLE),
    VacuumActivity.PAUSED: ("paused", CONF_STATE_PAUSED),
    VacuumActivity.RETURNING: ("returning", CONF_STATE_RETURNING),
    VacuumActivity.CLEANING: ("cleaning", CONF_STATE_CLEANING),
    VacuumActivity.DOCKED: ("docked", CONF_STATE_DOCKED),
}
CONF_SPEEDS: Final = "speeds"
CONF_FAN_SPEED_STATE_TOPIC: Final = "fan_speed_state_topic"
CONF_FAN_SPEED_COMMAND_TOPIC: Final = "fan_speed_command_topic"
CONF_FAN_SPEED_VALUE_TEMPLATE: Final = "fan_speed_value_template"
CONF_FAN_SPEED_COMMAND_TEMPLATE: Final = "fan_speed_command_template"
CONF_BRIGHTNESS_STATE_TOPIC: Final = "brightness_state_topic"
CONF_BRIGHTNESS_COMMAND_TOPIC: Final = "brightness_command_topic"
CONF_BRIGHTNESS_VALUE_TEMPLATE: Final = "brightness_value_template"
CONF_BRIGHTNESS_COMMAND_TEMPLATE: Final = "brightness_command_template"
CONF_BRIGHTNESS_SCALE: Final = "brightness_scale"
ATTR_BRIGHTNESS: Final = "brightness"

# The official payloads of the command topic.
DEFAULT_PAYLOAD_START: Final = "START"
DEFAULT_PAYLOAD_STOP: Final = "STOP"
DEFAULT_PAYLOAD_RETURN_TO_BASE: Final = "RETURN_TO_BASE"
DEFAULT_PAYLOAD_CLEAN_SPOT: Final = "CLEAN_SPOT"
DEFAULT_PAYLOAD_LOCATE: Final = "LOCATE"
DEFAULT_PAYLOAD_START_PAUSE: Final = "START_PAUSE"
DEFAULT_PAYLOAD_PAUSE: Final = "PAUSE"
DEFAULT_PAYLOAD_ON: Final = "on"
DEFAULT_PAYLOAD_OFF: Final = "off"
#: The official activity payloads of a JSON status message.
DEFAULT_STATE_IDLE: Final = "IDLE"
DEFAULT_STATE_PAUSED: Final = "PAUSED"
DEFAULT_STATE_RETURNING: Final = "RETURNING"
DEFAULT_STATE_CLEANING: Final = "CLEANING"
DEFAULT_STATE_DOCKED: Final = "DOCKED"

# The keys of a combined JSON status payload.
JSON_STATE_KEY: Final = "state"
JSON_FAN_SPEED_KEY: Final = "fan_speed"
JSON_BRIGHTNESS_KEY: Final = "brightness"
JSON_BATTERY_LEVEL_KEY: Final = "battery_level"
JSON_BATTERY_KEY: Final = "battery"
JSON_FEATURES_KEY: Final = "features"

#: The attributes a JSON status payload owns and that are not extra attributes.
JSON_OWN_KEYS: Final[frozenset[str]] = frozenset(
    {
        JSON_STATE_KEY,
        JSON_FAN_SPEED_KEY,
        JSON_BRIGHTNESS_KEY,
        JSON_BATTERY_LEVEL_KEY,
        JSON_BATTERY_KEY,
        JSON_FEATURES_KEY,
    }
)

#: The features a JSON status payload may announce, by their official name.
STRING_TO_FEATURE: Final[Mapping[str, VacuumEntityFeature]] = {
    "turn_on": VacuumEntityFeature.TURN_ON,
    "turn_off": VacuumEntityFeature.TURN_OFF,
    "pause": VacuumEntityFeature.PAUSE,
    "stop": VacuumEntityFeature.STOP,
    "return_home": VacuumEntityFeature.RETURN_HOME,
    "fan_speed": VacuumEntityFeature.FAN_SPEED,
    "battery": VacuumEntityFeature.BATTERY,
    "status": VacuumEntityFeature.STATUS,
    "send_command": VacuumEntityFeature.SEND_COMMAND,
    "locate": VacuumEntityFeature.LOCATE,
    "clean_spot": VacuumEntityFeature.CLEAN_SPOT,
    "map": VacuumEntityFeature.MAP,
    "state": VacuumEntityFeature.STATE,
    "start": VacuumEntityFeature.START,
}

#: The activities a ``state`` key or a boolean attribute may name.
POSSIBLE_STATES: Final[Mapping[str, VacuumActivity]] = {
    "idle": VacuumActivity.IDLE,
    "paused": VacuumActivity.PAUSED,
    "returning": VacuumActivity.RETURNING,
    "cleaning": VacuumActivity.CLEANING,
    "docked": VacuumActivity.DOCKED,
    "error": VacuumActivity.ERROR,
}

#: Every configuration key the entity keeps a topic or template for.
TOPIC_KEYS: Final[tuple[str, ...]] = (
    CONF_STATE_TOPIC,
    CONF_COMMAND_TOPIC,
    CONF_FAN_SPEED_STATE_TOPIC,
    CONF_FAN_SPEED_COMMAND_TOPIC,
    CONF_BRIGHTNESS_STATE_TOPIC,
    CONF_BRIGHTNESS_COMMAND_TOPIC,
)


def _ordered_speeds(value: Any) -> list[str]:
    """Return *value* as a de-duplicated list of non-empty fan speed names."""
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


def _features_from_strings(value: Any) -> VacuumEntityFeature:
    """Return the features announced by a ``features`` key of a payload."""
    features = VacuumEntityFeature(0)
    names = (
        value if isinstance(value, Iterable) and not isinstance(value, str) else [value]
    )
    for name in names:
        flag = STRING_TO_FEATURE.get(str(name))
        if flag is not None:
            features |= flag
    return features


def _paired(
    config: ConfigType, pairs: tuple[tuple[str, str], ...], label: str
) -> ConfigType:
    """Require every topic *pair* of *label* to be configured together.

    The official platform cross-validates the fan speed and the brightness
    configuration: a value topic without its command topic -- or the other way
    round -- is a configuration error, because a control whose state cannot be
    read and a state that cannot be written are both useless on their own.
    """
    for first, second in pairs:
        has_first = config.get(first) is not None
        has_second = config.get(second) is not None
        if has_first == has_second:
            continue
        present, missing = (first, second) if has_first else (second, first)
        msg = f"{missing} of the {label} configuration requires {present}"
        raise vol.Invalid(msg)
    return config


def valid_fan_speed_configuration(config: ConfigType) -> ConfigType:
    """Require the fan speed state and command topic of a vacuum together."""
    return _paired(
        config,
        ((CONF_FAN_SPEED_STATE_TOPIC, CONF_FAN_SPEED_COMMAND_TOPIC),),
        "fan speed",
    )


def valid_brightness_configuration(config: ConfigType) -> ConfigType:
    """Require the brightness state and command topic of a vacuum together."""
    return _paired(
        config,
        ((CONF_BRIGHTNESS_STATE_TOPIC, CONF_BRIGHTNESS_COMMAND_TOPIC),),
        "brightness",
    )


def valid_state_configuration(config: ConfigType) -> ConfigType:
    """Require a status topic for every attribute the status payload reports.

    A fan speed, brightness or battery *template* only makes sense together with
    the state topic that carries the JSON object those templates read, exactly
    like in the official platform.
    """
    if config.get(CONF_STATE_TOPIC) is not None:
        return config
    extras = [
        key
        for key in (
            CONF_FAN_SPEED_VALUE_TEMPLATE,
            CONF_BRIGHTNESS_VALUE_TEMPLATE,
            CONF_SPEEDS,
        )
        if config.get(key) is not None
    ]
    if not extras:
        return config
    msg = (
        f"{', '.join(sorted(extras))} report the JSON status payload and"
        f" require {CONF_STATE_TOPIC}"
    )
    raise vol.Invalid(msg)


def _validate_vacuum_config(config: ConfigType) -> ConfigType:
    """Run every cross key validator of the platform in order."""
    schema = config.get(CONF_SCHEMA)
    if schema is not None and str(schema) != SUPPORTED_SCHEMA:
        msg = f"'{schema}' is not a supported schema, expected '{SUPPORTED_SCHEMA}'"
        raise vol.Invalid(msg)
    if (speeds := config.get(CONF_SPEEDS)) is not None:
        config[CONF_SPEEDS] = _ordered_speeds(speeds)
    config = valid_fan_speed_configuration(config)
    config = valid_brightness_configuration(config)
    return valid_state_configuration(config)


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_SCHEMA): vol.All(vol.Coerce(str), vol.Any(SUPPORTED_SCHEMA)),
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_STATE_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_PAYLOAD_START, default=DEFAULT_PAYLOAD_START): string,
        vol.Optional(CONF_PAYLOAD_STOP, default=DEFAULT_PAYLOAD_STOP): string,
        vol.Optional(
            CONF_PAYLOAD_RETURN_TO_BASE, default=DEFAULT_PAYLOAD_RETURN_TO_BASE
        ): string,
        vol.Optional(CONF_PAYLOAD_TURN_ON, default=DEFAULT_PAYLOAD_ON): string,
        vol.Optional(CONF_PAYLOAD_TURN_OFF, default=DEFAULT_PAYLOAD_OFF): string,
        vol.Optional(
            CONF_PAYLOAD_CLEAN_SPOT, default=DEFAULT_PAYLOAD_CLEAN_SPOT
        ): string,
        vol.Optional(CONF_PAYLOAD_LOCATE, default=DEFAULT_PAYLOAD_LOCATE): string,
        vol.Optional(
            CONF_PAYLOAD_START_PAUSE, default=DEFAULT_PAYLOAD_START_PAUSE
        ): string,
        vol.Optional(CONF_PAYLOAD_PAUSE, default=DEFAULT_PAYLOAD_PAUSE): string,
        vol.Optional(CONF_STATE_IDLE, default=DEFAULT_STATE_IDLE): string,
        vol.Optional(CONF_STATE_PAUSED, default=DEFAULT_STATE_PAUSED): string,
        vol.Optional(CONF_STATE_RETURNING, default=DEFAULT_STATE_RETURNING): string,
        vol.Optional(CONF_STATE_CLEANING, default=DEFAULT_STATE_CLEANING): string,
        vol.Optional(CONF_STATE_DOCKED, default=DEFAULT_STATE_DOCKED): string,
        vol.Optional(CONF_FAN_SPEED_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_FAN_SPEED_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_FAN_SPEED_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_FAN_SPEED_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_BRIGHTNESS_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_BRIGHTNESS_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_BRIGHTNESS_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_BRIGHTNESS_COMMAND_TEMPLATE): cv.template,
        vol.Optional(
            CONF_BRIGHTNESS_SCALE, default=DEFAULT_BRIGHTNESS_SCALE
        ): positive_int,
        # No schema default: an absent list has to stay absent so a
        # configuration without a fan speed control is not mistaken for one with
        # the default speeds; ``_setup_from_config`` applies the default list.
        vol.Optional(CONF_SPEEDS): _ordered_speeds,
        vol.Optional(CONF_DEFAULT_VALUE): vol.Any(string, None),
        vol.Optional(CONF_OPTIMISTIC, default=False): boolean,
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): valid_qos_schema,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): boolean,
        vol.Optional(CONF_ENCODING, default=DEFAULT_ENCODING): string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN,
    PLATFORM_SCHEMA_MODERN,
    validator=_validate_vacuum_config,
)

register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttVacuum(MultiMqttPlatformEntity, RestoreEntity, StateVacuumEntity):
    """A vacuum cleaner that is updated and controlled over MQTT.

    Mirrors the state vacuum of the official MQTT integration: the command topic
    carries the official payloads, a plain or JSON status payload reports the
    activity, the fan speed, the brightness and the battery level, and every
    attribute without a state topic is optimistic.
    """

    _platform_domain = VACUUM_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ENTITY_ID_FORMAT
    _attributes_extra_blocked = MULTI_MQTT_ATTRIBUTES_BLOCKED | {
        ATTR_BATTERY_LEVEL,
        ATTR_FAN_SPEED,
        ATTR_FAN_SPEED_LIST,
        ATTR_BRIGHTNESS,
    }

    _attr_battery_level: int | None = None
    _attr_fan_speed: str | None = None
    _attr_fan_speed_list: list[str]

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the vacuum."""
        self._topic: dict[str, Any] = {}
        self._payload: dict[str, str] = {}
        self._activity_payloads: dict[VacuumActivity, str] = {}
        self._command_templates: dict[str, MqttCommandTemplate] = {}
        self._value_templates: dict[str, MqttValueTemplate] = {}
        self._brightness_scale: int = DEFAULT_BRIGHTNESS_SCALE
        self._brightness: int | None = None
        self._optimistic_brightness_level: int | None = None
        self._attr_fan_speed_list = list(DEFAULT_SPEEDS)
        self._optimistic: bool = False
        self._optimistic_fan_speed: bool = False
        self._optimistic_brightness: bool = False
        self._optimistic_battery: bool = False
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    # ------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------
    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the vacuum from *config*.

        Every default is resolved here with an explicit fallback because the
        defaults injected through the schema are not reliable (yet).
        """
        self._topic = {key: config.get(key) for key in TOPIC_KEYS}
        self._payload = {
            key: str(config.get(key, default))
            for key, default in (
                (CONF_PAYLOAD_START, DEFAULT_PAYLOAD_START),
                (CONF_PAYLOAD_STOP, DEFAULT_PAYLOAD_STOP),
                (CONF_PAYLOAD_RETURN_TO_BASE, DEFAULT_PAYLOAD_RETURN_TO_BASE),
                (CONF_PAYLOAD_TURN_ON, DEFAULT_PAYLOAD_ON),
                (CONF_PAYLOAD_TURN_OFF, DEFAULT_PAYLOAD_OFF),
                (CONF_PAYLOAD_CLEAN_SPOT, DEFAULT_PAYLOAD_CLEAN_SPOT),
                (CONF_PAYLOAD_LOCATE, DEFAULT_PAYLOAD_LOCATE),
                (CONF_PAYLOAD_START_PAUSE, DEFAULT_PAYLOAD_START_PAUSE),
                (CONF_PAYLOAD_PAUSE, DEFAULT_PAYLOAD_PAUSE),
            )
        }
        activity_defaults: Mapping[VacuumActivity, str] = {
            VacuumActivity.IDLE: DEFAULT_STATE_IDLE,
            VacuumActivity.PAUSED: DEFAULT_STATE_PAUSED,
            VacuumActivity.RETURNING: DEFAULT_STATE_RETURNING,
            VacuumActivity.CLEANING: DEFAULT_STATE_CLEANING,
            VacuumActivity.DOCKED: DEFAULT_STATE_DOCKED,
        }
        self._activity_payloads = {
            activity: str(
                config.get(ACTIVITY_KEYS[activity][1], activity_defaults[activity])
            )
            for activity in ACTIVITY_KEYS
        }

        self._brightness_scale = int(
            config.get(CONF_BRIGHTNESS_SCALE, DEFAULT_BRIGHTNESS_SCALE)
        )
        speeds = config.get(CONF_SPEEDS)
        self._attr_fan_speed_list = (
            _ordered_speeds(speeds) if speeds else list(DEFAULT_SPEEDS)
        )

        optimistic: bool = bool(config.get(CONF_OPTIMISTIC, False))
        self._optimistic = optimistic or self._topic[CONF_STATE_TOPIC] is None
        # The fan speed and the battery level are keys of the JSON status
        # payload, so an attribute the payload cannot report is optimistic.
        json_status = str(config.get(CONF_SCHEMA) or "") == SUPPORTED_SCHEMA
        self._optimistic_fan_speed = optimistic or (
            not json_status and self._topic[CONF_FAN_SPEED_STATE_TOPIC] is None
        )
        self._optimistic_brightness = (
            optimistic or self._topic[CONF_BRIGHTNESS_STATE_TOPIC] is None
        )
        self._optimistic_battery = optimistic or not json_status

        command_templates: dict[str, Any] = {
            CONF_COMMAND_TOPIC: config.get(CONF_COMMAND_TEMPLATE),
            CONF_FAN_SPEED_COMMAND_TOPIC: config.get(CONF_FAN_SPEED_COMMAND_TEMPLATE),
            CONF_BRIGHTNESS_COMMAND_TOPIC: config.get(CONF_BRIGHTNESS_COMMAND_TEMPLATE),
        }
        self._command_templates = {
            key: MqttCommandTemplate(template, entity=self)
            for key, template in command_templates.items()
        }
        state_template = config.get(CONF_VALUE_TEMPLATE)
        if state_template is None:
            state_template = config.get(CONF_STATE_VALUE_TEMPLATE)
        self._value_templates = {
            CONF_STATE_TOPIC: MqttValueTemplate(state_template, entity=self),
            CONF_FAN_SPEED_STATE_TOPIC: MqttValueTemplate(
                config.get(CONF_FAN_SPEED_VALUE_TEMPLATE), entity=self
            ),
            CONF_BRIGHTNESS_STATE_TOPIC: MqttValueTemplate(
                config.get(CONF_BRIGHTNESS_VALUE_TEMPLATE), entity=self
            ),
        }
        self._attr_supported_features = self._supported_features(config)

    @staticmethod
    def _supported_features(config: ConfigType) -> VacuumEntityFeature:
        """Return the commands and states *config* enables.

        The features follow the configured topics and payloads, like the
        ``async_update_supported_features`` helper of the official platform does;
        a JSON status payload may announce more of them later on.  Without a
        command topic only the reported state of the vacuum remains.
        """
        features = VacuumEntityFeature(0)
        if config.get(CONF_COMMAND_TOPIC) is not None:
            features |= VacuumEntityFeature.STOP | VacuumEntityFeature.RETURN_HOME
            for key, flag in (
                (CONF_PAYLOAD_START, VacuumEntityFeature.START),
                (CONF_PAYLOAD_START_PAUSE, VacuumEntityFeature.START),
                (CONF_PAYLOAD_PAUSE, VacuumEntityFeature.PAUSE),
                (CONF_PAYLOAD_CLEAN_SPOT, VacuumEntityFeature.CLEAN_SPOT),
                (CONF_PAYLOAD_LOCATE, VacuumEntityFeature.LOCATE),
                (CONF_PAYLOAD_TURN_ON, VacuumEntityFeature.TURN_ON),
                (CONF_PAYLOAD_TURN_OFF, VacuumEntityFeature.TURN_OFF),
            ):
                # Every payload has a default, so an ordinary command topic
                # enables the whole set, like in the official platform.
                if str(config.get(key, "") or ""):
                    features |= flag
        if config.get(CONF_FAN_SPEED_COMMAND_TOPIC) is not None:
            features |= VacuumEntityFeature.FAN_SPEED
        if config.get(CONF_STATE_TOPIC) is not None:
            # The battery level is a key of the JSON status payload, so it can
            # only be reported when there is a status topic at all.
            features |= (
                VacuumEntityFeature.STATE
                | VacuumEntityFeature.STATUS
                | VacuumEntityFeature.BATTERY
            )
        return features

    # ------------------------------------------------------------------
    # incoming state
    # ------------------------------------------------------------------
    @staticmethod
    def _text(payload: bytes | str | None) -> str:
        """Return the text of one received payload.

        The shared client hands a callback the payload as received from the
        broker, so a bytes payload is decoded here, exactly like the official
        integration decodes it before a value template sees the payload.
        """
        if isinstance(payload, bytes):
            return payload.decode("utf-8", "replace")
        return "" if payload is None else str(payload)

    def _render(self, key: str, msg: MessageData) -> str | None:
        """Return the payload of *msg*, rendered with the template of *key*.

        A value template that yields an object -- the whole JSON payload of a
        status message, for instance -- is serialised again so the caller can
        parse it; a template that yields nothing is reported as ``None``.
        """
        rendered = self._value_templates[key].async_render_with_possible_json_value(
            msg.payload, None
        )
        if rendered is None:
            return None
        if isinstance(rendered, (Mapping, list)):
            return json_dumps(
                dict(rendered) if isinstance(rendered, Mapping) else rendered
            )
        return str(rendered)

    @callback
    def _state_received(self, msg: MessageData) -> None:
        """Update the vacuum from one message of the state topic."""
        text = self._render(CONF_STATE_TOPIC, msg)
        if not text or not text.strip():
            _LOGGER.debug(
                "Ignoring empty payload '%s' after rendering for topic %s",
                text,
                msg.topic,
            )
            return
        if text == PAYLOAD_NONE:
            self._attr_activity = None
            return
        parsed = parse_json_dict(text)
        if parsed is None:
            self._set_activity_from_state(text, msg)
            return
        self._update_from_json(parsed, msg)

    def _set_activity_from_state(self, state: str, msg: MessageData) -> None:
        """Set the activity from one plain state payload."""
        activity = POSSIBLE_STATES.get(state.lower())
        if activity is None:
            _LOGGER.warning(
                "Received unexpected payload: %s on topic %s for %s",
                state,
                msg.topic,
                self.entity_id,
            )
            return
        self._attr_activity = activity
        check_state_too_long(_LOGGER, state, self.entity_id, msg)

    def _update_from_json(self, payload: Mapping[str, Any], msg: MessageData) -> None:
        """Update the entity from one combined JSON status payload.

        The official platform reports the activity either through the ``state``
        key or through one boolean attribute per activity (``idle``, ``paused``,
        ``returning``, ``cleaning``, ``docked``), so both forms are honoured here;
        everything the entity does not own is kept as an extra state attribute.
        """
        if (state := payload.get(JSON_STATE_KEY)) is not None:
            if state is None:
                self._attr_activity = None
            else:
                self._set_activity_from_state(str(state), msg)
        else:
            for activity, (json_key, _) in ACTIVITY_KEYS.items():
                value = payload.get(json_key)
                if value is None:
                    continue
                expected = self._activity_payloads[activity]
                if value is True or self._text(str(value)).lower() == expected.lower():
                    self._attr_activity = activity
                    break
                if value is False and self._attr_activity is activity:
                    self._attr_activity = None
                    break
        if (fan_speed := payload.get(JSON_FAN_SPEED_KEY)) is not None:
            self._attr_fan_speed = str(fan_speed)
        reported_brightness = JSON_BRIGHTNESS_KEY in payload
        if reported_brightness:
            self._brightness = self._brightness_from_payload(
                payload[JSON_BRIGHTNESS_KEY], msg
            )
        level: Any = payload.get(JSON_BATTERY_LEVEL_KEY, payload.get(JSON_BATTERY_KEY))
        if level is not None:
            self._attr_battery_level = self._battery_from_payload(level, msg)
        if not reported_brightness and self._optimistic_brightness:
            # The payload does not report the brightness, so the value the last
            # command asked for is the state the entity assumes.
            self._brightness = self._optimistic_brightness_level
        if (features := payload.get(JSON_FEATURES_KEY)) is not None:
            self._attr_supported_features = _features_from_strings(features)
        self._attr_extra_state_attributes = {
            key: value for key, value in payload.items() if key not in JSON_OWN_KEYS
        }

    def _battery_from_payload(self, value: Any, msg: MessageData) -> int | None:
        """Return the clamped battery level *value* reports."""
        try:
            level = int(float(value))
        except (TypeError, ValueError):
            _LOGGER.warning(
                "Received non numeric battery level: %s on topic %s for %s",
                value,
                msg.topic,
                self.entity_id,
            )
            return self._attr_battery_level
        return max(0, min(100, level))

    def _brightness_from_payload(self, value: Any, msg: MessageData) -> int | None:
        """Return the percentage *value* of a brightness payload reports.

        A device publishes the brightness on its own scale, so the value is
        mapped from ``1..brightness_scale`` onto ``0..100``.
        """
        try:
            level = int(float(value))
        except (TypeError, ValueError):
            _LOGGER.warning(
                "Received non numeric brightness: %s on topic %s for %s",
                value,
                msg.topic,
                self.entity_id,
            )
            return self._brightness
        return int(
            scale_ranged_value_to_int_range(
                (1, self._brightness_scale), (0, 100), level
            )
        )

    @callback
    def _fan_speed_received(self, msg: MessageData) -> None:
        """Update the fan speed from one message of the fan speed state topic."""
        fan_speed = self._render(CONF_FAN_SPEED_STATE_TOPIC, msg)
        if not fan_speed:
            _LOGGER.debug("Ignoring empty fan speed from '%s'", msg.topic)
            return
        if fan_speed == PAYLOAD_NONE:
            self._attr_fan_speed = None
            return
        if fan_speed not in self._attr_fan_speed_list:
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid fan speed",
                fan_speed,
                msg.topic,
                fan_speed,
            )
            return
        self._attr_fan_speed = fan_speed

    @callback
    def _brightness_received(self, msg: MessageData) -> None:
        """Update the brightness from one message of the brightness state topic."""
        text = self._render(CONF_BRIGHTNESS_STATE_TOPIC, msg)
        if not text:
            _LOGGER.debug("Ignoring empty brightness from '%s'", msg.topic)
            return
        if text == PAYLOAD_NONE:
            self._brightness = None
            return
        self._brightness = self._brightness_from_payload(text, msg)

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the subscriptions of every state topic of the vacuum."""
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._state_received,
            {
                "_attr_activity",
                "_attr_battery_level",
                "_attr_fan_speed",
                "_attr_extra_state_attributes",
                "_attr_supported_features",
                "_brightness",
                "_available",
            },
        )
        self.add_subscription(
            CONF_FAN_SPEED_STATE_TOPIC,
            self._fan_speed_received,
            {"_attr_fan_speed", "_available"},
        )
        self.add_subscription(
            CONF_BRIGHTNESS_STATE_TOPIC,
            self._brightness_received,
            {"_brightness", "_available"},
        )

    async def async_added_to_hass(self) -> None:
        """Restore the optimistic parts of the last state and subscribe."""
        await super().async_added_to_hass()
        state = await self.async_get_last_state()
        if state is None:
            return
        attributes: Mapping[str, Any] = state.attributes
        if (
            self._optimistic
            and state.state not in (STATE_UNAVAILABLE, STATE_UNKNOWN)
            and (activity := POSSIBLE_STATES.get(state.state.lower())) is not None
        ):
            self._attr_activity = activity
        if (
            self._optimistic_fan_speed
            and (fan_speed := attributes.get(ATTR_FAN_SPEED)) is not None
            and str(fan_speed) in self._attr_fan_speed_list
        ):
            self._attr_fan_speed = str(fan_speed)
        if (brightness := attributes.get(ATTR_BRIGHTNESS)) is not None:
            with suppress(TypeError, ValueError):
                self._brightness = int(brightness)
        if (level := attributes.get(ATTR_BATTERY_LEVEL)) is not None:
            with suppress(TypeError, ValueError):
                self._attr_battery_level = max(0, min(100, int(float(level))))
        write_state_request(self)

    @property
    def brightness(self) -> int | None:
        """Return the brightness of this vacuum, between 0 and 100."""
        return self._brightness

    @property
    def brightness_scale(self) -> int:
        """Return the scale used to represent the brightness."""
        return self._brightness_scale

    # ------------------------------------------------------------------
    # outgoing commands
    # ------------------------------------------------------------------
    async def _async_publish(
        self, topic_key: str, template_key: str, value: Any
    ) -> None:
        """Render *value* and publish it to the topic of *topic_key*.

        The command template of the group receives the value as ``value``, so a
        device that wants a JSON envelope can build one; the quality of service,
        the retain flag and the encoding are the configured ones, each with an
        explicit fallback.
        """
        topic = self._config.get(topic_key)
        if topic is None:
            return
        payload = self._command_templates[template_key].async_render(
            value, variables={"value": value}
        )
        await self.async_publish(
            str(topic),
            payload,
            int(self._config.get(CONF_QOS, DEFAULT_QOS)),
            bool(self._config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            str(self._config.get(CONF_ENCODING, DEFAULT_ENCODING)),
        )

    async def _async_publish_command(
        self, feature: VacuumEntityFeature, payload_key: str
    ) -> None:
        """Publish the payload of *payload_key* when *feature* is supported."""
        if not self.supported_features & feature:
            return
        await self._async_publish(
            CONF_COMMAND_TOPIC, CONF_COMMAND_TOPIC, self._payload[payload_key]
        )

    async def async_start(self) -> None:
        """Start or resume the vacuum.

        The official platform sends the combined ``payload_start_pause`` payload
        when the device has one, because the device itself decides whether the
        command starts or resumes cleaning; a payload configured for something
        else would pause a running vacuum, so only the official default counts.
        """
        combined = str(self._config.get(CONF_PAYLOAD_START_PAUSE) or "")
        payload_key = (
            CONF_PAYLOAD_START_PAUSE
            if combined == DEFAULT_PAYLOAD_START_PAUSE
            else CONF_PAYLOAD_START
        )
        await self._async_publish_command(VacuumEntityFeature.START, payload_key)

    async def async_pause(self) -> None:
        """Pause the cleaning task."""
        await self._async_publish_command(VacuumEntityFeature.PAUSE, CONF_PAYLOAD_PAUSE)

    async def async_stop(self, **kwargs: Any) -> None:
        """Stop the vacuum cleaner."""
        await self._async_publish_command(VacuumEntityFeature.STOP, CONF_PAYLOAD_STOP)

    async def async_return_to_base(self, **kwargs: Any) -> None:
        """Set the vacuum cleaner to return to the dock."""
        await self._async_publish_command(
            VacuumEntityFeature.RETURN_HOME, CONF_PAYLOAD_RETURN_TO_BASE
        )

    async def async_clean_spot(self, **kwargs: Any) -> None:
        """Do a spot clean."""
        await self._async_publish_command(
            VacuumEntityFeature.CLEAN_SPOT, CONF_PAYLOAD_CLEAN_SPOT
        )

    async def async_locate(self, **kwargs: Any) -> None:
        """Locate the vacuum."""
        await self._async_publish_command(
            VacuumEntityFeature.LOCATE, CONF_PAYLOAD_LOCATE
        )

    async def async_turn_on(self, **kwargs: Any) -> None:
        """Turn the vacuum on."""
        await self._async_publish_command(
            VacuumEntityFeature.TURN_ON, CONF_PAYLOAD_TURN_ON
        )

    async def async_turn_off(self, **kwargs: Any) -> None:
        """Turn the vacuum off."""
        await self._async_publish_command(
            VacuumEntityFeature.TURN_OFF, CONF_PAYLOAD_TURN_OFF
        )

    async def async_set_fan_speed(self, fan_speed: str, **kwargs: Any) -> None:
        """Set the fan speed of the vacuum."""
        if (
            self._config.get(CONF_FAN_SPEED_COMMAND_TOPIC) is None
            or not self.supported_features & VacuumEntityFeature.FAN_SPEED
            or fan_speed not in self._attr_fan_speed_list
        ):
            return
        await self._async_publish(
            CONF_FAN_SPEED_COMMAND_TOPIC,
            CONF_FAN_SPEED_COMMAND_TOPIC,
            fan_speed,
        )
        if self._optimistic_fan_speed:
            self._attr_fan_speed = fan_speed
            write_state_request(self)

    async def async_set_brightness(self, brightness: int) -> None:
        """Set the brightness of the vacuum, between 0 and 100.

        Home Assistant has no brightness feature flag for a vacuum, so the
        presence of a brightness command topic is what makes the platform accept
        the call; the percentage is mapped onto the configured scale.
        """
        if self._config.get(CONF_BRIGHTNESS_COMMAND_TOPIC) is None:
            return
        level = math.ceil(
            scale_to_ranged_value((0, 100), (1, self._brightness_scale), brightness)
        )
        await self._async_publish(
            CONF_BRIGHTNESS_COMMAND_TOPIC,
            CONF_BRIGHTNESS_COMMAND_TOPIC,
            level,
        )
        if self._optimistic_brightness:
            self._brightness = self._optimistic_brightness_level = brightness
            write_state_request(self)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the vacuum platform of one hub through MQTT discovery."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttVacuum, MqttVacuum
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: EntityPlatform,
    platform_name: str,
    discovery_hash: str | None = None,
) -> None:
    """Set up one vacuum of this platform from a YAML configuration block.

    ``yaml.py`` calls this hook; *discovery_hash* keeps the entity addressable
    when the YAML block is edited in place.
    """
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttVacuum, discovery_hash
    )
