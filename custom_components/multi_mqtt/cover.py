"""Support for MQTT covers in the Multi MQTT integration."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.cover import (
    ATTR_CURRENT_TILT_POSITION,
    ATTR_POSITION,
    ATTR_TILT_POSITION,
    CoverEntity,
    CoverEntityFeature,
    CoverState,
)
from homeassistant.components.cover import (
    DEVICE_CLASSES_SCHEMA as COVER_DEVICE_CLASSES_SCHEMA,
)
from homeassistant.components.cover import DOMAIN as COVER_DOMAIN
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_DEVICE_CLASS,
    CONF_NAME,
    CONF_VALUE_TEMPLATE,
    STATE_CLOSED,
    STATE_CLOSING,
    STATE_OPEN,
    STATE_OPENING,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import (
    AddEntitiesCallback,
    EntityPlatform,
)
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.percentage import (
    percentage_to_ranged_value,
    ranged_value_to_percentage,
)

from .client import MessageData
from .config_schema import (
    PAYLOAD_NONE,
    QOS_SCHEMA,
    TEMPLATE_VALIDATOR,
    boolean,
    register_platform_schema,
    string,
)
from .const import (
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
    valid_publish_topic,
    valid_subscribe_topic,
    write_state_request,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = COVER_DOMAIN
PARALLEL_UPDATES = 0

# ---------------------------------------------------------------------------
# configuration keys (owned by the official integration; defined locally here)
# ---------------------------------------------------------------------------
CONF_PAYLOAD_CLOSE: Final = "payload_close"
CONF_PAYLOAD_OPEN: Final = "payload_open"
CONF_PAYLOAD_STOP: Final = "payload_stop"
CONF_POSITION_CLOSED: Final = "position_closed"
CONF_POSITION_OPEN: Final = "position_open"
CONF_STATE_CLOSED: Final = "state_closed"
CONF_STATE_CLOSING: Final = "state_closing"
CONF_STATE_OPEN: Final = "state_open"
CONF_STATE_OPENING: Final = "state_opening"
CONF_STATE_STOPPED: Final = "state_stopped"
CONF_GET_POSITION_TOPIC: Final = "position_topic"
CONF_GET_POSITION_TEMPLATE: Final = "position_template"
CONF_SET_POSITION_TOPIC: Final = "set_position_topic"
CONF_SET_POSITION_TEMPLATE: Final = "set_position_template"
CONF_TILT_COMMAND_TOPIC: Final = "tilt_command_topic"
CONF_TILT_COMMAND_TEMPLATE: Final = "tilt_command_template"
CONF_TILT_STATUS_TOPIC: Final = "tilt_status_topic"
CONF_TILT_STATUS_TEMPLATE: Final = "tilt_status_template"
CONF_TILT_CLOSED_POSITION: Final = "tilt_closed_value"
CONF_TILT_MAX: Final = "tilt_max"
CONF_TILT_MIN: Final = "tilt_min"
CONF_TILT_OPEN_POSITION: Final = "tilt_opened_value"
CONF_TILT_STATE_OPTIMISTIC: Final = "tilt_optimistic"
CONF_TILT_STATUS_PAYLOAD_OPENED: Final = "tilt_status_payload_opened"
CONF_TILT_STATUS_PAYLOAD_CLOSED: Final = "tilt_status_payload_closed"
CONF_TILT_STATUS_PAYLOAD_STOPPED: Final = "tilt_status_payload_stopped"
CONF_TILT_STATUS_PAYLOAD_DISABLED: Final = "tilt_status_payload_disabled"
CONF_STOP_TILT_TOPIC: Final = "stop_tilt_topic"

# ---------------------------------------------------------------------------
# defaults, mirroring the official MQTT cover platform
# ---------------------------------------------------------------------------
DEFAULT_NAME: Final = "MQTT Cover"
DEFAULT_PAYLOAD_OPEN: Final = "OPEN"
DEFAULT_PAYLOAD_CLOSE: Final = "CLOSE"
DEFAULT_PAYLOAD_STOP: Final = "STOP"
DEFAULT_POSITION_OPEN: Final = 100
DEFAULT_POSITION_CLOSED: Final = 0
DEFAULT_STATE_OPEN: Final = STATE_OPEN
DEFAULT_STATE_CLOSED: Final = STATE_CLOSED
DEFAULT_STATE_CLOSING: Final = STATE_CLOSING
DEFAULT_STATE_OPENING: Final = STATE_OPENING
DEFAULT_STATE_STOPPED: Final = "stopped"
DEFAULT_TILT_MIN: Final = 37.5
DEFAULT_TILT_MAX: Final = 67.5
DEFAULT_TILT_OPEN_POSITION: Final = 100
DEFAULT_TILT_CLOSED_POSITION: Final = 0
DEFAULT_TILT_OPTIMISTIC: Final = False
DEFAULT_TILT_STATUS_PAYLOAD_OPENED: Final = "OPEN"
DEFAULT_TILT_STATUS_PAYLOAD_CLOSED: Final = "CLOSE"
DEFAULT_TILT_STATUS_PAYLOAD_STOPPED: Final = "STOPPED"
DEFAULT_TILT_STATUS_PAYLOAD_DISABLED: Final = "DISABLED"

#: The JSON keys of a combined position / tilt status payload.
JSON_POSITION_KEY: Final = "position"
JSON_TILT_POSITION_KEY: Final = "tilt_position"
JSON_STATE_KEY: Final = "state"

#: The tilt features are all driven by the tilt command topic.
TILT_FEATURES: Final = (
    CoverEntityFeature.OPEN_TILT
    | CoverEntityFeature.CLOSE_TILT
    | CoverEntityFeature.STOP_TILT
    | CoverEntityFeature.SET_TILT_POSITION
)

#: Attributes the ``json_attributes_topic`` of a cover may not override.
COVER_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        "current_position",
        "current_tilt_position",
        "device_class",
        "supported_features",
    }
)

_TOPIC_PAIRS: Final = ((CONF_SET_POSITION_TOPIC, CONF_GET_POSITION_TOPIC),)
_TEMPLATE_PAIRS: Final = (
    (CONF_GET_POSITION_TEMPLATE, CONF_GET_POSITION_TOPIC),
    (CONF_SET_POSITION_TEMPLATE, CONF_SET_POSITION_TOPIC),
    (CONF_TILT_COMMAND_TEMPLATE, CONF_TILT_COMMAND_TOPIC),
    (CONF_TILT_STATUS_TEMPLATE, CONF_TILT_STATUS_TOPIC),
)


def validate_options(config: ConfigType) -> ConfigType:
    """Validate the cover specific combinations of *config*.

    Mirrors the checks of the official platform: topics and templates that only
    make sense together with another option are rejected on their own, and the
    position and tilt ranges have to be usable.
    """
    for key, partner in _TOPIC_PAIRS:
        if key in config and partner not in config:
            error = f"{key} must be set together with {partner}"
            raise vol.Invalid(error)
    for template_key, topic_key in _TEMPLATE_PAIRS:
        if template_key in config and topic_key not in config:
            error = f"{template_key} must be set together with {topic_key}"
            raise vol.Invalid(error)
    if CONF_VALUE_TEMPLATE in config and CONF_STATE_TOPIC not in config:
        error = f"{CONF_VALUE_TEMPLATE} must be set together with {CONF_STATE_TOPIC}"
        raise vol.Invalid(error)
    if CONF_TILT_COMMAND_TEMPLATE in config and (
        CONF_SET_POSITION_TEMPLATE in config or CONF_TILT_STATUS_TEMPLATE in config
    ):
        error = (
            f"{CONF_TILT_COMMAND_TEMPLATE} cannot be used together with"
            f" {CONF_SET_POSITION_TEMPLATE} or {CONF_TILT_STATUS_TEMPLATE}"
        )
        raise vol.Invalid(error)
    tilt_min = float(config.get(CONF_TILT_MIN, DEFAULT_TILT_MIN))
    tilt_max = float(config.get(CONF_TILT_MAX, DEFAULT_TILT_MAX))
    if tilt_min == tilt_max:
        error = f"{CONF_TILT_MIN} and {CONF_TILT_MAX} must be different"
        raise vol.Invalid(error)
    position_open = float(config.get(CONF_POSITION_OPEN, DEFAULT_POSITION_OPEN))
    position_closed = float(config.get(CONF_POSITION_CLOSED, DEFAULT_POSITION_CLOSED))
    if position_open == position_closed:
        error = f"{CONF_POSITION_OPEN} and {CONF_POSITION_CLOSED} must be different"
        raise vol.Invalid(error)
    return config


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_DEVICE_CLASS): vol.Any(COVER_DEVICE_CLASSES_SCHEMA, None),
        vol.Optional(CONF_ENCODING): string,
        vol.Optional(CONF_GET_POSITION_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_GET_POSITION_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): boolean,
        vol.Optional(CONF_PAYLOAD_CLOSE): vol.Any(string, None),
        vol.Optional(CONF_PAYLOAD_OPEN): vol.Any(string, None),
        vol.Optional(CONF_PAYLOAD_STOP): vol.Any(string, None),
        vol.Optional(CONF_POSITION_CLOSED, default=DEFAULT_POSITION_CLOSED): int,
        vol.Optional(CONF_POSITION_OPEN, default=DEFAULT_POSITION_OPEN): int,
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): QOS_SCHEMA,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): boolean,
        vol.Optional(CONF_SET_POSITION_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_SET_POSITION_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_CLOSED, default=DEFAULT_STATE_CLOSED): string,
        vol.Optional(CONF_STATE_CLOSING, default=DEFAULT_STATE_CLOSING): string,
        vol.Optional(CONF_STATE_OPEN, default=DEFAULT_STATE_OPEN): string,
        vol.Optional(CONF_STATE_OPENING, default=DEFAULT_STATE_OPENING): string,
        vol.Optional(CONF_STATE_STOPPED, default=DEFAULT_STATE_STOPPED): string,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_STOP_TILT_TOPIC): valid_publish_topic,
        vol.Optional(
            CONF_TILT_CLOSED_POSITION, default=DEFAULT_TILT_CLOSED_POSITION
        ): vol.Coerce(float),
        vol.Optional(CONF_TILT_COMMAND_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_TILT_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_TILT_MAX, default=DEFAULT_TILT_MAX): vol.Coerce(float),
        vol.Optional(CONF_TILT_MIN, default=DEFAULT_TILT_MIN): vol.Coerce(float),
        vol.Optional(
            CONF_TILT_OPEN_POSITION, default=DEFAULT_TILT_OPEN_POSITION
        ): vol.Coerce(float),
        vol.Optional(
            CONF_TILT_STATE_OPTIMISTIC, default=DEFAULT_TILT_OPTIMISTIC
        ): boolean,
        vol.Optional(CONF_TILT_STATUS_PAYLOAD_CLOSED): vol.Any(string, None),
        vol.Optional(CONF_TILT_STATUS_PAYLOAD_DISABLED): vol.Any(string, None),
        vol.Optional(CONF_TILT_STATUS_PAYLOAD_OPENED): vol.Any(string, None),
        vol.Optional(CONF_TILT_STATUS_PAYLOAD_STOPPED): vol.Any(string, None),
        vol.Optional(CONF_TILT_STATUS_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_TILT_STATUS_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_VALUE_TEMPLATE): TEMPLATE_VALIDATOR,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_options
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttCover(MultiMqttPlatformEntity, RestoreEntity, CoverEntity):
    """Representation of a cover that is controlled through MQTT."""

    _platform_domain = COVER_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = COVER_DOMAIN + ".{}"
    _attributes_extra_blocked = COVER_ATTRIBUTES_BLOCKED | MULTI_MQTT_ATTRIBUTES_BLOCKED
    _attr_is_closed: bool | None = None

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the cover."""
        self._value_template: MqttValueTemplate | None = None
        self._position_template: MqttValueTemplate | None = None
        self._set_position_template: MqttCommandTemplate | None = None
        self._tilt_status_template: MqttValueTemplate | None = None
        self._set_tilt_template: MqttCommandTemplate | None = None
        self._payloads: dict[str, str | None] = {}
        self._optimistic = DEFAULT_OPTIMISTIC
        self._tilt_optimistic = DEFAULT_TILT_OPTIMISTIC
        self._pos_range: tuple[int, int] = (1, DEFAULT_POSITION_OPEN)
        self._tilt_range: tuple[float, float] = (
            DEFAULT_TILT_MIN + 1,
            DEFAULT_TILT_MAX,
        )
        self._tilt_closed_percentage = 0
        self._tilt_open_percentage = 100
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the cover from *config*."""
        payload_defaults = {
            CONF_PAYLOAD_OPEN: DEFAULT_PAYLOAD_OPEN,
            CONF_PAYLOAD_CLOSE: DEFAULT_PAYLOAD_CLOSE,
            CONF_PAYLOAD_STOP: DEFAULT_PAYLOAD_STOP,
            CONF_TILT_STATUS_PAYLOAD_OPENED: DEFAULT_TILT_STATUS_PAYLOAD_OPENED,
            CONF_TILT_STATUS_PAYLOAD_CLOSED: DEFAULT_TILT_STATUS_PAYLOAD_CLOSED,
            CONF_TILT_STATUS_PAYLOAD_STOPPED: DEFAULT_TILT_STATUS_PAYLOAD_STOPPED,
            CONF_TILT_STATUS_PAYLOAD_DISABLED: DEFAULT_TILT_STATUS_PAYLOAD_DISABLED,
        }
        # The default payloads of the official platform live in its schema; the
        # defaults are applied here explicitly because the shared schema
        # defaults are not resolved (yet).
        self._payloads = {
            key: None if (value := config.get(key, default)) is None else str(value)
            for key, default in payload_defaults.items()
        }
        position_open = int(config.get(CONF_POSITION_OPEN, DEFAULT_POSITION_OPEN))
        position_closed = int(config.get(CONF_POSITION_CLOSED, DEFAULT_POSITION_CLOSED))
        tilt_min = float(config.get(CONF_TILT_MIN, DEFAULT_TILT_MIN))
        tilt_max = float(config.get(CONF_TILT_MAX, DEFAULT_TILT_MAX))
        self._pos_range = (position_closed + 1, position_open)
        self._tilt_range = (tilt_min + 1, tilt_max)
        self._tilt_closed_percentage = self._clamp_tilt_percentage(
            ranged_value_to_percentage(
                self._tilt_range,
                float(
                    config.get(CONF_TILT_CLOSED_POSITION, DEFAULT_TILT_CLOSED_POSITION)
                ),
            )
        )
        self._tilt_open_percentage = self._clamp_tilt_percentage(
            ranged_value_to_percentage(
                self._tilt_range,
                float(config.get(CONF_TILT_OPEN_POSITION, DEFAULT_TILT_OPEN_POSITION)),
            )
        )
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._position_template = MqttValueTemplate(
            config.get(CONF_GET_POSITION_TEMPLATE), entity=self
        )
        self._tilt_status_template = MqttValueTemplate(
            config.get(CONF_TILT_STATUS_TEMPLATE), entity=self
        )
        self._set_position_template = MqttCommandTemplate(
            config.get(CONF_SET_POSITION_TEMPLATE), entity=self
        )
        self._set_tilt_template = MqttCommandTemplate(
            config.get(CONF_TILT_COMMAND_TEMPLATE), entity=self
        )
        self._optimistic = bool(
            config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC)
        ) or self._is_optimistic_by_default(config)
        self._tilt_optimistic = bool(
            config.get(CONF_TILT_STATE_OPTIMISTIC, DEFAULT_TILT_OPTIMISTIC)
        ) or (
            config.get(CONF_TILT_STATUS_TOPIC) is None
            and config.get(CONF_TILT_COMMAND_TOPIC) is not None
        )
        self._attr_assumed_state = self._optimistic
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_supported_features = self._supported_features(config)

    @staticmethod
    def _is_optimistic_by_default(config: Mapping[str, Any]) -> bool:
        """Return whether the configured topics leave no way to learn the state."""
        has_position = bool(
            config.get(CONF_GET_POSITION_TOPIC) or config.get(CONF_SET_POSITION_TOPIC)
        )
        has_state = bool(config.get(CONF_STATE_TOPIC) or config.get(CONF_COMMAND_TOPIC))
        has_tilt = bool(
            config.get(CONF_TILT_STATUS_TOPIC) or config.get(CONF_TILT_COMMAND_TOPIC)
        )
        if not any((has_position, has_state, has_tilt)):
            return True
        position_optimistic = bool(
            config.get(CONF_SET_POSITION_TOPIC)
            and config.get(CONF_GET_POSITION_TOPIC) is None
        )
        state_optimistic = bool(
            config.get(CONF_COMMAND_TOPIC) and config.get(CONF_STATE_TOPIC) is None
        )
        tilt_optimistic = bool(
            config.get(CONF_TILT_COMMAND_TOPIC)
            and config.get(CONF_TILT_STATUS_TOPIC) is None
        )
        return (
            (not has_position or position_optimistic)
            and (not has_state or state_optimistic)
            and (not has_tilt or tilt_optimistic)
        )

    @staticmethod
    def _supported_features(config: Mapping[str, Any]) -> CoverEntityFeature:
        """Return the features enabled by the payload configuration of *config*."""
        features = CoverEntityFeature(0)
        if config.get(CONF_COMMAND_TOPIC):
            if config.get(CONF_PAYLOAD_OPEN, DEFAULT_PAYLOAD_OPEN):
                features |= CoverEntityFeature.OPEN
            if config.get(CONF_PAYLOAD_CLOSE, DEFAULT_PAYLOAD_CLOSE):
                features |= CoverEntityFeature.CLOSE
            if config.get(CONF_PAYLOAD_STOP, DEFAULT_PAYLOAD_STOP):
                features |= CoverEntityFeature.STOP
        if config.get(CONF_SET_POSITION_TOPIC):
            features |= CoverEntityFeature.SET_POSITION
        if config.get(CONF_TILT_COMMAND_TOPIC):
            features |= TILT_FEATURES
        return features

    @staticmethod
    def _clamp_tilt_percentage(percentage: float) -> int:
        """Return *percentage* limited to the range of a tilt position."""
        return min(100, max(0, int(percentage)))

    def _command_variables(self) -> dict[str, Any]:
        """Return the variables the command templates of a cover always receive."""
        config = self._config
        return {
            "entity_id": self.entity_id,
            "position_open": config.get(CONF_POSITION_OPEN, DEFAULT_POSITION_OPEN),
            "position_closed": config.get(
                CONF_POSITION_CLOSED, DEFAULT_POSITION_CLOSED
            ),
            "tilt_min": config.get(CONF_TILT_MIN, DEFAULT_TILT_MIN),
            "tilt_max": config.get(CONF_TILT_MAX, DEFAULT_TILT_MAX),
        }

    def _render(
        self,
        template: MqttValueTemplate | None,
        msg: MessageData,
        what: str,
    ) -> str | None:
        """Render *msg* with *template*; return None to ignore the message."""
        if template is None:
            rendered: Any = msg.payload
        else:
            try:
                rendered = template.async_render_with_possible_json_value(
                    msg.payload, None
                )
            except MqttValueTemplateError as err:
                _LOGGER.warning("%s", err)
                return None
        if rendered is None:
            return None
        payload = (
            json.dumps(rendered, ensure_ascii=False)
            if isinstance(rendered, Mapping)
            else str(rendered)
        )
        if not payload:
            _LOGGER.debug("Ignoring empty %s message from %s", what, msg.topic)
            return None
        if check_state_too_long(_LOGGER, payload, self.entity_id, msg):
            return None
        return payload

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Handle a new cover state message."""
        payload = self._render(self._value_template, msg, "state")
        if payload is None:
            return
        state = self._state_from_payload(payload)
        if state is None:
            _LOGGER.warning(
                "Payload for cover %s is not supported (e.g. open, closed, opening,"
                " closing, stopped): %s",
                self.entity_id,
                payload,
            )
            return
        self._update_state(state)
        if self._config.get(CONF_GET_POSITION_TOPIC) is not None:
            write_state_request(self)

    def _state_from_payload(self, payload: str) -> str | None:
        """Return the cover state announced by *payload*."""
        config = self._config
        state_payloads = {
            str(
                config.get(CONF_STATE_STOPPED, DEFAULT_STATE_STOPPED)
            ): CoverState.STOPPED,
            str(
                config.get(CONF_STATE_OPENING, DEFAULT_STATE_OPENING)
            ): CoverState.OPENING,
            str(
                config.get(CONF_STATE_CLOSING, DEFAULT_STATE_CLOSING)
            ): CoverState.CLOSING,
            str(config.get(CONF_STATE_OPEN, DEFAULT_STATE_OPEN)): CoverState.OPEN,
            str(config.get(CONF_STATE_CLOSED, DEFAULT_STATE_CLOSED)): CoverState.CLOSED,
            PAYLOAD_NONE: None,
        }
        if payload not in state_payloads:
            parsed = parse_json_dict(payload)
            if parsed is not None and (value := parsed.get(JSON_STATE_KEY)) is not None:
                return self._state_from_payload(str(value))
            return None
        state = state_payloads[payload]
        if state != CoverState.STOPPED:
            return state
        if self._config.get(CONF_GET_POSITION_TOPIC) is not None:
            closed = self._attr_current_cover_position in (None, 0)
        else:
            closed = self._attr_is_closed is True or self._attr_is_closing is True
        return CoverState.CLOSED if closed else CoverState.OPEN

    @callback
    def _position_message_received(self, msg: MessageData) -> None:
        """Handle a new cover position message."""
        payload = self._render(self._position_template, msg, "position")
        if payload is None:
            return
        parsed = parse_json_dict(payload)
        if parsed is not None:
            tilt = parsed.get(JSON_TILT_POSITION_KEY)
            if tilt is not None:
                if not self._config.get(
                    CONF_TILT_STATE_OPTIMISTIC, DEFAULT_TILT_OPTIMISTIC
                ):
                    # The tilt position is reported, so it is not assumed.
                    self._tilt_optimistic = False
                self._handle_tilt_payload(str(tilt))
            value = parsed.get(JSON_POSITION_KEY)
            if value is None:
                _LOGGER.warning(
                    "Template (%s) returned JSON without a %s attribute for cover %s",
                    CONF_GET_POSITION_TEMPLATE,
                    JSON_POSITION_KEY,
                    self.entity_id,
                )
                return
            payload = str(value)
        self._handle_position_payload(payload)

    @callback
    def _handle_position_payload(self, payload: str) -> None:
        """Store the cover position announced by *payload*."""
        try:
            percentage = ranged_value_to_percentage(self._pos_range, float(payload))
        except (TypeError, ValueError):
            _LOGGER.warning("Payload %s is not numeric", payload)
            return
        self._attr_current_cover_position = min(100, max(0, int(percentage)))
        if self._config.get(CONF_STATE_TOPIC) is None:
            closed = self._attr_current_cover_position <= 0
            self._update_state(CoverState.CLOSED if closed else CoverState.OPEN)

    @callback
    def _tilt_message_received(self, msg: MessageData) -> None:
        """Handle a new tilt status message."""
        payload = self._render(self._tilt_status_template, msg, "tilt")
        if payload is None:
            return
        self._handle_tilt_payload(payload)

    @callback
    def _handle_tilt_payload(self, payload: str) -> None:
        """Store the tilt position announced by *payload*."""
        payloads = self._payloads
        stopped = payloads.get(CONF_TILT_STATUS_PAYLOAD_STOPPED)
        disabled = payloads.get(CONF_TILT_STATUS_PAYLOAD_DISABLED)
        if payload in (stopped, disabled):
            # A stopped or disabled tilt keeps the last known tilt position.
            return
        opened = payloads.get(CONF_TILT_STATUS_PAYLOAD_OPENED)
        if opened is not None and payload == opened:
            self._attr_current_cover_tilt_position = self._tilt_open_percentage
            return
        closed = payloads.get(CONF_TILT_STATUS_PAYLOAD_CLOSED)
        if closed is not None and payload == closed:
            self._attr_current_cover_tilt_position = self._tilt_closed_percentage
            return
        try:
            value = round(float(payload))
        except (TypeError, ValueError):
            _LOGGER.warning("Payload %s is not numeric", payload)
            return
        tilt_min = float(self._config.get(CONF_TILT_MIN, DEFAULT_TILT_MIN))
        tilt_max = float(self._config.get(CONF_TILT_MAX, DEFAULT_TILT_MAX))
        low, high = min(tilt_min, tilt_max), max(tilt_min, tilt_max)
        if not low <= value <= high:
            _LOGGER.warning(
                "Payload %s is out of range, must be between %s and %s inclusive "
                "for cover %s",
                payload,
                tilt_min,
                tilt_max,
                self.entity_id,
            )
            return
        self._attr_current_cover_tilt_position = self._clamp_tilt_percentage(
            ranged_value_to_percentage(self._tilt_range, value)
        )

    @callback
    def _update_state(self, state: str | None) -> None:
        """Store *state* in the attributes of this entity."""
        if state is None:
            self._attr_is_closed = None
        else:
            self._attr_is_closed = state == CoverState.CLOSED
        self._attr_is_opening = state == CoverState.OPENING
        self._attr_is_closing = state == CoverState.CLOSING

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state, position and tilt subscriptions."""
        state_attributes = {
            "_attr_is_closed",
            "_attr_is_closing",
            "_attr_is_opening",
        }
        self.add_subscription(
            CONF_GET_POSITION_TOPIC,
            self._position_message_received,
            state_attributes
            | {
                "_attr_current_cover_position",
                "_attr_current_cover_tilt_position",
            },
        )
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._state_message_received,
            state_attributes,
        )
        self.add_subscription(
            CONF_TILT_STATUS_TOPIC,
            self._tilt_message_received,
            {"_attr_current_cover_tilt_position"},
        )

    async def async_added_to_hass(self) -> None:
        """Restore the state an optimistic cover has to assume."""
        await super().async_added_to_hass()
        if not (self._optimistic or self._tilt_optimistic):
            return
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        if self._optimistic and last_state.state in (
            CoverState.CLOSED,
            CoverState.OPEN,
            CoverState.OPENING,
            CoverState.CLOSING,
        ):
            self._update_state(last_state.state)
        if not self._tilt_optimistic:
            return
        tilt = last_state.attributes.get(ATTR_CURRENT_TILT_POSITION)
        if isinstance(tilt, int):
            self._attr_current_cover_tilt_position = tilt

    async def _async_publish(
        self,
        topic_key: str,
        payload: Any,
        template: MqttCommandTemplate | None,
        variables: Mapping[str, Any] | None = None,
    ) -> None:
        """Publish a command on the configured topic *topic_key*."""
        topic = self._config.get(topic_key)
        if topic is None:
            error = f"Cover {self.entity_id} has no {topic_key} configured"
            raise HomeAssistantError(error)
        render_variables = self._command_variables()
        if variables:
            render_variables.update(variables)
        rendered = (
            payload
            if template is None
            else template.async_render(payload, render_variables)
        )
        config = self._config
        await self.async_publish(
            str(topic),
            rendered,
            int(config.get(CONF_QOS, DEFAULT_QOS)),
            bool(config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            config.get(CONF_ENCODING),
        )
        write_state_request(self)

    async def async_open_cover(self, **kwargs: Any) -> None:
        """Open the cover."""
        await self._async_publish(
            CONF_COMMAND_TOPIC, self._payloads[CONF_PAYLOAD_OPEN], None
        )
        if self._optimistic:
            # Optimistically assume that the cover has changed state.
            self._update_state(CoverState.OPEN)
            if self._config.get(CONF_GET_POSITION_TOPIC) is not None:
                self._attr_current_cover_position = 100

    async def async_close_cover(self, **kwargs: Any) -> None:
        """Close the cover."""
        await self._async_publish(
            CONF_COMMAND_TOPIC, self._payloads[CONF_PAYLOAD_CLOSE], None
        )
        if self._optimistic:
            # Optimistically assume that the cover has changed state.
            self._update_state(CoverState.CLOSED)
            if self._config.get(CONF_GET_POSITION_TOPIC) is not None:
                self._attr_current_cover_position = 0

    async def async_stop_cover(self, **kwargs: Any) -> None:
        """Stop the cover."""
        await self._async_publish(
            CONF_COMMAND_TOPIC, self._payloads[CONF_PAYLOAD_STOP], None
        )

    async def async_set_cover_position(self, **kwargs: Any) -> None:
        """Move the cover to a specific position."""
        position_percentage = int(kwargs[ATTR_POSITION])
        position = round(
            percentage_to_ranged_value(self._pos_range, position_percentage)
        )
        await self._async_publish(
            CONF_SET_POSITION_TOPIC,
            position,
            self._set_position_template,
            {"position": position_percentage},
        )
        if self._optimistic:
            position_closed = int(
                self._config.get(CONF_POSITION_CLOSED, DEFAULT_POSITION_CLOSED)
            )
            closed = position_percentage <= position_closed
            self._update_state(CoverState.CLOSED if closed else CoverState.OPEN)
            self._attr_current_cover_position = position_percentage

    async def async_open_cover_tilt(self, **kwargs: Any) -> None:
        """Tilt the cover open."""
        tilt_position = float(
            self._config.get(CONF_TILT_OPEN_POSITION, DEFAULT_TILT_OPEN_POSITION)
        )
        await self._async_publish(
            CONF_TILT_COMMAND_TOPIC,
            tilt_position,
            self._set_tilt_template,
            {"tilt_position": self._tilt_open_percentage},
        )
        if self._tilt_optimistic:
            self._attr_current_cover_tilt_position = self._tilt_open_percentage

    async def async_close_cover_tilt(self, **kwargs: Any) -> None:
        """Tilt the cover closed."""
        tilt_position = float(
            self._config.get(CONF_TILT_CLOSED_POSITION, DEFAULT_TILT_CLOSED_POSITION)
        )
        await self._async_publish(
            CONF_TILT_COMMAND_TOPIC,
            tilt_position,
            self._set_tilt_template,
            {"tilt_position": self._tilt_closed_percentage},
        )
        if self._tilt_optimistic:
            self._attr_current_cover_tilt_position = self._tilt_closed_percentage

    async def async_set_cover_tilt_position(self, **kwargs: Any) -> None:
        """Move the cover tilt to a specific position."""
        tilt_percentage = int(kwargs[ATTR_TILT_POSITION])
        tilt_position = round(
            percentage_to_ranged_value(self._tilt_range, tilt_percentage)
        )
        await self._async_publish(
            CONF_TILT_COMMAND_TOPIC,
            tilt_position,
            self._set_tilt_template,
            {"tilt_position": tilt_percentage},
        )
        if self._tilt_optimistic:
            _LOGGER.debug("Set tilt value for %s optimistically", self.entity_id)
            self._attr_current_cover_tilt_position = tilt_percentage

    async def async_stop_cover_tilt(self, **kwargs: Any) -> None:
        """Stop the cover tilt."""
        topic_key = CONF_STOP_TILT_TOPIC
        if self._config.get(topic_key) is None:
            topic_key = CONF_TILT_COMMAND_TOPIC
        payload = self._payloads[CONF_PAYLOAD_STOP]
        if payload is None:
            payload = str(DEFAULT_PAYLOAD_STOP)
        await self._async_publish(topic_key, payload, self._set_tilt_template)

    async def async_toggle_tilt(self, **kwargs: Any) -> None:
        """Toggle the tilt of the cover."""
        current = self.current_cover_tilt_position
        if current is not None and current <= self._tilt_closed_percentage:
            await self.async_open_cover_tilt(**kwargs)
        else:
            await self.async_close_cover_tilt(**kwargs)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the platform of one hub through MQTT discovery."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttCover, MqttCover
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
        MqttCover,
        discovery_hash,
    )
