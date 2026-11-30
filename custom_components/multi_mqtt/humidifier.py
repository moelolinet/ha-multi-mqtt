"""Support for MQTT humidifiers in the Multi MQTT integration."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any, Final, cast

import voluptuous as vol
from homeassistant.components.humidifier import (
    ATTR_ACTION,
    ATTR_AVAILABLE_MODES,
    ATTR_HUMIDITY,
    ATTR_MAX_HUMIDITY,
    ATTR_MIN_HUMIDITY,
    ATTR_MODE,
    HumidifierAction,
    HumidifierDeviceClass,
    HumidifierEntity,
    HumidifierEntityFeature,
)
from homeassistant.components.humidifier import DOMAIN as HUMIDIFIER_DOMAIN
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_DEVICE_CLASS,
    CONF_NAME,
    CONF_OPTIMISTIC,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_STATE,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import (
    AddEntitiesCallback,
    EntityPlatform,
)
from homeassistant.helpers.template import Template
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import (
    PAYLOAD_NONE,
    QOS_SCHEMA,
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
    DEFAULT_OPTIMISTIC,
    DEFAULT_QOS,
    DEFAULT_RETAIN,
)
from .entity import (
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
    payload_to_float,
    valid_publish_topic,
    valid_subscribe_topic,
)
from .hub import MultiMqttHub

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = HUMIDIFIER_DOMAIN
PARALLEL_UPDATES = 0

DEFAULT_NAME: Final = "MQTT Humidifier"

#: The humidity limits used when the configuration has none, matching the
#: official MQTT humidifier defaults rather than the component wide ones.
DEFAULT_MIN_HUMIDITY: Final = 30
DEFAULT_MAX_HUMIDITY: Final = 99

#: The keys this platform owns that ``homeassistant.const`` does not export.
CONF_ACTION_TEMPLATE: Final = "action_template"
CONF_ACTION_TOPIC: Final = "action_topic"
CONF_AVAILABLE_MODES_LIST: Final = "modes"
CONF_CURRENT_HUMIDITY_TEMPLATE: Final = "current_humidity_template"
CONF_CURRENT_HUMIDITY_TOPIC: Final = "current_humidity_topic"
CONF_MODE_COMMAND_TEMPLATE: Final = "mode_command_template"
CONF_MODE_COMMAND_TOPIC: Final = "mode_command_topic"
CONF_MODE_STATE_TEMPLATE: Final = "mode_state_template"
CONF_MODE_STATE_TOPIC: Final = "mode_state_topic"
CONF_MODE_TOPIC: Final = "mode_topic"
CONF_PAYLOAD_RESET_HUMIDITY: Final = "payload_reset_humidity"
CONF_PAYLOAD_RESET_MODE: Final = "payload_reset_mode"
CONF_STATE_VALUE_TEMPLATE: Final = "state_value_template"
CONF_TARGET_HUMIDITY_COMMAND_TEMPLATE: Final = "target_humidity_command_template"
CONF_TARGET_HUMIDITY_COMMAND_TOPIC: Final = "target_humidity_command_topic"
CONF_TARGET_HUMIDITY_STATE_TEMPLATE: Final = "target_humidity_state_template"
CONF_TARGET_HUMIDITY_STATE_TOPIC: Final = "target_humidity_state_topic"
CONF_TARGET_HUMIDITY_MAX: Final = "max_humidity"
CONF_TARGET_HUMIDITY_MIN: Final = "min_humidity"
#: The deprecated aliases of the humidity limits the official platform accepts.
CONF_MAX_HYGRO: Final = "max_hygro"
CONF_MIN_HYGRO: Final = "min_hygro"

#: The JSON keys of a combined humidifier state payload.
JSON_ACTION_KEY: Final = ATTR_ACTION
JSON_CURRENT_HUMIDITY_KEY: Final = "humidity"
JSON_MODE_KEY: Final = ATTR_MODE
JSON_STATE_KEY: Final = "state"
JSON_TARGET_HUMIDITY_KEY: Final = "target_humidity"

#: The official payload defaults.
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
DEFAULT_PAYLOAD_RESET: Final = PAYLOAD_NONE
DEFAULT_MODES: Final[list[str]] = ["normal", "eco"]
DEFAULT_DEVICE_CLASS: Final = HumidifierDeviceClass.HUMIDIFIER

#: The extraction templates of the platform, one per JSON state key.  A payload
#: that is not a JSON object is used unchanged -- an empty template renders it
#: verbatim -- so a device publishing one combined JSON state works without any
#: template, exactly like in the official integration.
DEFAULT_STATE_TEMPLATE: Final = "{{ value_json.state }}"
DEFAULT_TARGET_HUMIDITY_TEMPLATE: Final = "{{ value_json.target_humidity }}"
DEFAULT_MODE_TEMPLATE: Final = "{{ value_json.mode }}"
DEFAULT_ACTION_TEMPLATE: Final = "{{ value_json.action }}"
DEFAULT_CURRENT_HUMIDITY_TEMPLATE: Final = "{{ value_json.humidity }}"
#: The command template used without an explicit one: it publishes the value.
DEFAULT_COMMAND_TEMPLATE: Final = "{{value}}"


def jinja_form(text: str) -> str:
    """Return the form *text* has after Jinja whitespace normalisation.

    Jinja strips whitespace control, so a template written across several lines
    and the same template written on one line are the same template; every
    comparison of a configured template against the defaults below has to use
    that form.
    """
    return " ".join(text.split())


#: The extraction templates of this platform, keyed by the JSON state key they
#: read.  A configured template that is one of these (the defaults above and the
#: plain ``{{ value_json.<key> }}`` form) is resolved by :meth:`_render` itself,
#: because the shared wrapper cannot expose ``value_json`` to a template: a
#: *variables* argument of the core render helper is keyword-only.  Any other
#: template is rendered normally.
JSON_EXTRACTOR_TEMPLATES: Final[dict[str, frozenset[str]]] = {
    key: frozenset({jinja_form(default), jinja_form("{{ value_json." + key + " }}")})
    for key, default in (
        (JSON_STATE_KEY, DEFAULT_STATE_TEMPLATE),
        (JSON_TARGET_HUMIDITY_KEY, DEFAULT_TARGET_HUMIDITY_TEMPLATE),
        (JSON_MODE_KEY, DEFAULT_MODE_TEMPLATE),
        (JSON_ACTION_KEY, DEFAULT_ACTION_TEMPLATE),
        (JSON_CURRENT_HUMIDITY_KEY, DEFAULT_CURRENT_HUMIDITY_TEMPLATE),
    )
}

#: Attributes a ``json_attributes_topic`` may not override on a humidifier.
HUMIDIFIER_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        ATTR_ACTION,
        ATTR_AVAILABLE_MODES,
        ATTR_HUMIDITY,
        ATTR_MAX_HUMIDITY,
        ATTR_MIN_HUMIDITY,
        ATTR_MODE,
    }
)

#: Every state topic of this platform.
STATE_TOPIC_KEYS: Final[tuple[str, ...]] = (
    CONF_ACTION_TOPIC,
    CONF_CURRENT_HUMIDITY_TOPIC,
    CONF_MODE_STATE_TOPIC,
    CONF_STATE_TOPIC,
    CONF_TARGET_HUMIDITY_STATE_TOPIC,
)


# ``cv.template`` of the shared entity module accepts the ``Template`` object it
# produced itself, which keeps a validated configuration valid for a second pass.
template = cv.template


def string_list(value: Any) -> list[str]:
    """Return the de-duplicated string entries of a list.

    The entries are stringified because a discovery payload may carry them as
    numbers.  An empty list is allowed -- the platform does not advertise modes
    then, like the official ``modes``/``mode_command_topic`` inclusive pair.
    """
    items = [str(item).strip() for item in cv.ensure_list(value) if str(item).strip()]
    unique: list[str] = []
    for item in items:
        if item not in unique:
            unique.append(item)
    return unique


def valid_mode_configuration(config: ConfigType) -> ConfigType:
    """Raise when the mode reset payload is one of the available modes."""
    modes = config.get(CONF_AVAILABLE_MODES_LIST) or []
    reset = config.get(CONF_PAYLOAD_RESET_MODE, DEFAULT_PAYLOAD_RESET)
    if reset in modes:
        msg = "payload_reset_mode must not be one of modes"
        raise vol.Invalid(msg)
    if config.get(CONF_MODE_COMMAND_TOPIC) is None and reset != DEFAULT_PAYLOAD_RESET:
        msg = "payload_reset_mode requires mode_command_topic"
        raise vol.Invalid(msg)
    if config.get(CONF_TARGET_HUMIDITY_COMMAND_TOPIC) is None and (
        config.get(CONF_PAYLOAD_RESET_HUMIDITY, DEFAULT_PAYLOAD_RESET)
        != DEFAULT_PAYLOAD_RESET
    ):
        msg = "payload_reset_humidity requires target_humidity_command_topic"
        raise vol.Invalid(msg)
    return config


def valid_humidity_range_configuration(
    config: Mapping[str, Any],
) -> tuple[int, int] | None:
    """Return the usable target humidity range of *config*.

    The deprecated ``min_hygro``/``max_hygro`` aliases win over the modern keys,
    like in the official platform.  ``None`` is returned when the configured
    range makes no sense, so the caller can fall back to the defaults.
    """
    low = config.get(CONF_MIN_HYGRO, config.get(CONF_TARGET_HUMIDITY_MIN))
    high = config.get(CONF_MAX_HYGRO, config.get(CONF_TARGET_HUMIDITY_MAX))
    if low is None:
        low = DEFAULT_MIN_HUMIDITY
    if high is None:
        high = DEFAULT_MAX_HUMIDITY
    try:
        low_int = int(cast("int", low))
        high_int = int(cast("int", high))
    except (TypeError, ValueError):
        return None
    if not 0 <= low_int < high_int <= 100:
        return None
    return low_int, high_int


def valid_template_topics(config: ConfigType) -> ConfigType:
    """Raise when a value template is configured without its topic.

    ``mode_topic`` is the accepted discovery alias of ``mode_state_topic``, so it
    satisfies the pairing of the mode template as well.

    A ``mode_topic`` doubles as the state topic of the mode, so it also satisfies
    the mode of the device: the modes advertised with ``modes`` are only usable
    when the device can be told which one to use.
    """
    pairs = (
        (CONF_TARGET_HUMIDITY_STATE_TOPIC, CONF_TARGET_HUMIDITY_STATE_TEMPLATE),
        (CONF_MODE_STATE_TOPIC, CONF_MODE_STATE_TEMPLATE),
        (CONF_CURRENT_HUMIDITY_TOPIC, CONF_CURRENT_HUMIDITY_TEMPLATE),
        (CONF_ACTION_TOPIC, CONF_ACTION_TEMPLATE),
    )
    for topic_key, template_key in pairs:
        has_topic = config.get(topic_key) is not None or (
            topic_key == CONF_MODE_STATE_TOPIC
            and (
                config.get(CONF_MODE_TOPIC) is not None
                or config.get(CONF_MODE_COMMAND_TOPIC) is not None
            )
        )
        if config.get(template_key) is not None and not has_topic:
            msg = f"{template_key} requires {topic_key}"
            raise vol.Invalid(msg)
    return config


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_ACTION_TEMPLATE): template,
        vol.Optional(CONF_ACTION_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_AVAILABLE_MODES_LIST, default=DEFAULT_MODES): string_list,
        vol.Optional(CONF_COMMAND_TEMPLATE): template,
        vol.Optional(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_CURRENT_HUMIDITY_TEMPLATE): template,
        vol.Optional(CONF_CURRENT_HUMIDITY_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_DEVICE_CLASS, default=DEFAULT_DEVICE_CLASS): vol.Any(
            vol.In(
                [
                    HumidifierDeviceClass.HUMIDIFIER,
                    HumidifierDeviceClass.DEHUMIDIFIER,
                ]
            ),
            None,
        ),
        vol.Optional(CONF_ENCODING): string,
        vol.Optional(CONF_MAX_HYGRO): vol.Coerce(int),
        vol.Optional(CONF_MIN_HYGRO): vol.Coerce(int),
        vol.Optional(CONF_MODE_COMMAND_TEMPLATE): template,
        vol.Optional(CONF_MODE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_MODE_STATE_TEMPLATE): template,
        vol.Optional(CONF_MODE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_MODE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): boolean,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): string,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): string,
        vol.Optional(
            CONF_PAYLOAD_RESET_HUMIDITY, default=DEFAULT_PAYLOAD_RESET
        ): string,
        vol.Optional(CONF_PAYLOAD_RESET_MODE, default=DEFAULT_PAYLOAD_RESET): string,
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): QOS_SCHEMA,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): boolean,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_STATE_VALUE_TEMPLATE): template,
        vol.Optional(
            CONF_TARGET_HUMIDITY_MAX, default=DEFAULT_MAX_HUMIDITY
        ): vol.Coerce(int),
        vol.Optional(
            CONF_TARGET_HUMIDITY_MIN, default=DEFAULT_MIN_HUMIDITY
        ): vol.Coerce(int),
        vol.Optional(CONF_TARGET_HUMIDITY_COMMAND_TEMPLATE): template,
        vol.Optional(CONF_TARGET_HUMIDITY_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_TARGET_HUMIDITY_STATE_TEMPLATE): template,
        vol.Optional(CONF_TARGET_HUMIDITY_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): template,
    },
    extra=vol.ALLOW_EXTRA,
)


def _validate_humidifier_config(config: ConfigType) -> ConfigType:
    """Run the cross key validators of the official platform in order.

    The humidity range is not rejected here: the official platform only requires
    ``min < max``, while this integration prefers to keep working with its own
    defaults and warns about an unusable range instead.
    """
    valid_mode_configuration(config)
    return valid_template_topics(config)


DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN,
    PLATFORM_SCHEMA_MODERN,
    validator=_validate_humidifier_config,
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttHumidifier(MultiMqttPlatformEntity, HumidifierEntity):
    """Representation of a humidifier driven over MQTT."""

    _platform_domain = HUMIDIFIER_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = HUMIDIFIER_DOMAIN + ".{}"
    _attributes_extra_blocked = HUMIDIFIER_ATTRIBUTES_BLOCKED | (
        MULTI_MQTT_ATTRIBUTES_BLOCKED
    )

    def __init__(
        self,
        hass: HomeAssistant,
        hub: MultiMqttHub,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the humidifier."""
        self._command_templates: dict[str, MqttCommandTemplate] = {}
        self._value_templates: dict[str, MqttValueTemplate] = {}
        self._payload: dict[str, str] = {}
        self._optimistic = DEFAULT_OPTIMISTIC
        self._optimistic_mode = DEFAULT_OPTIMISTIC
        self._optimistic_target_humidity = DEFAULT_OPTIMISTIC
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _template_for(self, key: str, value: Any) -> Template | None:
        """Return the template *value* of *key*, or ``None`` when unconfigured.

        ``MqttValueTemplate``/``MqttCommandTemplate`` pass the payload through
        unchanged when they hold no template, which is exactly the behaviour a
        configuration without a template of its own needs -- and it keeps the
        JSON ``value_json`` fallback of :meth:`_payload_of` reachable.  A text
        template is bound to the hass of this entity here, so a render never
        trips the assertion of the template helper.
        """
        if value is None:
            return None
        if isinstance(value, Template):
            if value.hass is self.hass:
                return value
            return Template(value.template, self.hass)
        return Template(str(value), self.hass)

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the humidifier from *config*.

        Every default is resolved here with an explicit fallback so a payload
        that skipped schema default injection still works.  The cross-key rules
        run as the validator of the registered schema and are re-checked here,
        because a re-applied configuration bypasses the schema.
        """
        _validate_humidifier_config(config)
        # ``value_template`` is the generic alias of the state value template.
        state_template = config.get(
            CONF_STATE_VALUE_TEMPLATE, config.get(CONF_VALUE_TEMPLATE)
        )

        def state_of(key: str) -> Any:
            """Return the configured template of *key*, or ``None``.

            Without a template of its own the raw payload is used; a JSON
            payload is still unpacked by :meth:`_payload_of`, which mirrors the
            ``value_json`` behaviour of the official platform.
            """
            return config.get(key)

        self._value_templates = {
            CONF_STATE: MqttValueTemplate(
                self._template_for(CONF_STATE_VALUE_TEMPLATE, state_template),
                entity=self,
            ),
            ATTR_ACTION: MqttValueTemplate(
                self._template_for(
                    CONF_ACTION_TEMPLATE, state_of(CONF_ACTION_TEMPLATE)
                ),
                entity=self,
            ),
            JSON_CURRENT_HUMIDITY_KEY: MqttValueTemplate(
                self._template_for(
                    CONF_CURRENT_HUMIDITY_TEMPLATE,
                    state_of(CONF_CURRENT_HUMIDITY_TEMPLATE),
                ),
                entity=self,
            ),
            ATTR_HUMIDITY: MqttValueTemplate(
                self._template_for(
                    CONF_TARGET_HUMIDITY_STATE_TEMPLATE,
                    state_of(CONF_TARGET_HUMIDITY_STATE_TEMPLATE),
                ),
                entity=self,
            ),
            ATTR_MODE: MqttValueTemplate(
                self._template_for(
                    CONF_MODE_STATE_TEMPLATE, state_of(CONF_MODE_STATE_TEMPLATE)
                ),
                entity=self,
            ),
        }
        self._command_templates = {
            CONF_STATE: MqttCommandTemplate(
                self._template_for(
                    CONF_COMMAND_TEMPLATE, config.get(CONF_COMMAND_TEMPLATE)
                ),
                entity=self,
            ),
            ATTR_HUMIDITY: MqttCommandTemplate(
                self._template_for(
                    CONF_TARGET_HUMIDITY_COMMAND_TEMPLATE,
                    config.get(CONF_TARGET_HUMIDITY_COMMAND_TEMPLATE),
                ),
                entity=self,
            ),
            ATTR_MODE: MqttCommandTemplate(
                self._template_for(
                    CONF_MODE_COMMAND_TEMPLATE, config.get(CONF_MODE_COMMAND_TEMPLATE)
                ),
                entity=self,
            ),
        }
        self._payload = {
            "STATE_ON": str(config.get(CONF_PAYLOAD_ON, DEFAULT_PAYLOAD_ON)),
            "STATE_OFF": str(config.get(CONF_PAYLOAD_OFF, DEFAULT_PAYLOAD_OFF)),
            "HUMIDITY_RESET": str(
                config.get(CONF_PAYLOAD_RESET_HUMIDITY, DEFAULT_PAYLOAD_RESET)
            ),
            "MODE_RESET": str(
                config.get(CONF_PAYLOAD_RESET_MODE, DEFAULT_PAYLOAD_RESET)
            ),
        }

        self._attr_device_class = config.get(CONF_DEVICE_CLASS, DEFAULT_DEVICE_CLASS)
        self._attr_min_humidity = int(
            config.get(CONF_TARGET_HUMIDITY_MIN, DEFAULT_MIN_HUMIDITY)
        )
        if (min_hygro := config.get(CONF_MIN_HYGRO)) is not None:
            self._attr_min_humidity = int(min_hygro)
        self._attr_max_humidity = int(
            config.get(CONF_TARGET_HUMIDITY_MAX, DEFAULT_MAX_HUMIDITY)
        )
        if (max_hygro := config.get(CONF_MAX_HYGRO)) is not None:
            self._attr_max_humidity = int(max_hygro)
        humidity_range = valid_humidity_range_configuration(config)
        if humidity_range is None:
            _LOGGER.warning(
                "Ignoring invalid humidity range %s..%s for %s; the device "
                "defaults %s..%s are used instead",
                self._attr_min_humidity,
                self._attr_max_humidity,
                config.get(CONF_NAME, DEFAULT_NAME),
                DEFAULT_MIN_HUMIDITY,
                DEFAULT_MAX_HUMIDITY,
            )
            self._attr_min_humidity = DEFAULT_MIN_HUMIDITY
            self._attr_max_humidity = DEFAULT_MAX_HUMIDITY
        else:
            self._attr_min_humidity, self._attr_max_humidity = humidity_range

        modes = [
            str(mode)
            for mode in config.get(CONF_AVAILABLE_MODES_LIST) or []
            if str(mode)
        ]
        if config.get(CONF_MODE_COMMAND_TOPIC) is None:
            # Modes are only usable when the integration can publish them, like
            # the official platform, where ``modes`` and ``mode_command_topic``
            # are an inclusive pair.  A device that advertises modes without a
            # mode command topic keeps working as a modeless humidifier.
            if modes:
                _LOGGER.warning(
                    "Ignoring %s of %s: %s is required to select a mode",
                    CONF_AVAILABLE_MODES_LIST,
                    config.get(CONF_NAME, DEFAULT_NAME),
                    CONF_MODE_COMMAND_TOPIC,
                )
            modes = []
        self._attr_available_modes = modes
        if modes:
            self._attr_supported_features = HumidifierEntityFeature.MODES
        else:
            self._attr_available_modes = []

        optimistic = bool(config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC))
        self._optimistic = optimistic or config.get(CONF_STATE_TOPIC) is None
        self._attr_assumed_state = self._optimistic
        # Nothing reports the mode back unless one of its state topics is
        # configured, so the mode selection is optimistic.
        self._optimistic_mode = optimistic or (
            not config.get(CONF_MODE_STATE_TOPIC) and not config.get(CONF_MODE_TOPIC)
        )
        self._optimistic_target_humidity = optimistic or (
            config.get(CONF_TARGET_HUMIDITY_STATE_TOPIC) is None
        )

    # ------------------------------------------------------------------
    # incoming state
    # ------------------------------------------------------------------
    @staticmethod
    def _text(payload: bytes | str | None) -> str:
        """Return the text of one received payload.

        The shared client hands a callback the payload as received from the
        broker, so the payload of a message is decoded here, exactly like the
        official integration does before handing it to a value template.
        """
        if isinstance(payload, bytes):
            return payload.decode("utf-8", "replace")
        return "" if payload is None else str(payload)

    def payload_to_text(self, msg: MessageData) -> str:
        """Return the decoded payload of one received message."""
        return self._text(msg.payload)

    @staticmethod
    def _is_extractor(renderer: MqttValueTemplate, key: str) -> bool:
        """Return True when *renderer* is the JSON extractor of *key*.

        The extraction is done by the platform itself for an absent template, for
        the default template of the key and for the plain
        ``{{ value_json.<key> }}`` form; a template that does something else is
        rendered through the shared wrapper.
        """
        configured = renderer.template
        if configured is None:
            return True
        return jinja_form(str(configured.template)) in JSON_EXTRACTOR_TEMPLATES[key]

    def _render(
        self, renderer: MqttValueTemplate, msg: MessageData, key: str
    ) -> Any | None:
        """Render *msg* and return ``None`` when it yields nothing usable.

        A JSON payload is looked up under *key* -- like the default template of
        the platform prescribes -- and every other payload is rendered through
        the configured template.  A JSON boolean survives as a boolean because
        the official platform accepts ``true``/``false`` as the on/off state.
        """
        text = self.payload_to_text(msg)
        parsed = parse_json_dict(text)
        if parsed is not None and self._is_extractor(renderer, key):
            rendered: Any = parsed.get(key)
        else:
            rendered = renderer.async_render_with_possible_json_value(text, None)
        if rendered is None or isinstance(rendered, (Mapping, list)):
            return None
        if isinstance(rendered, bool):
            return rendered
        return str(rendered)

    @callback
    def _state_received(self, msg: MessageData) -> None:
        """Update the on/off state from one message of the state topic."""
        payload = self._render(self._value_templates[CONF_STATE], msg, JSON_STATE_KEY)
        if not payload:
            _LOGGER.debug("Ignoring empty state from '%s'", msg.topic)
            return
        if payload is True or payload == self._payload["STATE_ON"]:
            self._attr_is_on = True
        elif payload is False or payload == self._payload["STATE_OFF"]:
            self._attr_is_on = False
        elif payload == PAYLOAD_NONE:
            self._attr_is_on = None
        else:
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid state",
                self.payload_to_text(msg),
                msg.topic,
                payload,
            )
            return
        check_state_too_long(_LOGGER, str(payload), self.entity_id, msg)

    @callback
    def _action_received(self, msg: MessageData) -> None:
        """Update the current action from one message of the action topic."""
        payload = self._render(self._value_templates[ATTR_ACTION], msg, JSON_ACTION_KEY)
        if not payload or payload == PAYLOAD_NONE:
            _LOGGER.debug("Ignoring empty action from '%s'", msg.topic)
            return
        if isinstance(payload, bool):
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid action",
                payload,
                msg.topic,
                payload,
            )
            return
        try:
            self._attr_action = HumidifierAction(payload)
        except ValueError:
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid action",
                self.payload_to_text(msg),
                msg.topic,
                payload,
            )
            return
        check_state_too_long(_LOGGER, str(payload), self.entity_id, msg)

    @callback
    def _current_humidity_received(self, msg: MessageData) -> None:
        """Update the current humidity from one message."""
        payload = self._render(
            self._value_templates[JSON_CURRENT_HUMIDITY_KEY],
            msg,
            JSON_CURRENT_HUMIDITY_KEY,
        )
        if payload is None:
            return
        if payload == self._payload["HUMIDITY_RESET"]:
            self._attr_current_humidity = None
            return
        if not payload:
            _LOGGER.debug("Ignoring empty current humidity from '%s'", msg.topic)
            return
        humidity = self._parse_humidity(str(payload), msg, "humidity")
        if humidity is None:
            return
        if humidity < 0 or humidity > 100:
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid humidity",
                self.payload_to_text(msg),
                msg.topic,
                payload,
            )
            return
        self._attr_current_humidity = humidity

    @callback
    def _target_humidity_received(self, msg: MessageData) -> None:
        """Update the target humidity from one message."""
        payload = self._render(
            self._value_templates[ATTR_HUMIDITY], msg, JSON_TARGET_HUMIDITY_KEY
        )
        if payload is None:
            return
        if payload == self._payload["HUMIDITY_RESET"]:
            self._attr_target_humidity = None
            return
        if not payload:
            _LOGGER.debug("Ignoring empty target humidity from '%s'", msg.topic)
            return
        humidity = self._parse_humidity(str(payload), msg, "target humidity")
        if humidity is None:
            return
        if humidity < self._attr_min_humidity or humidity > self._attr_max_humidity:
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid target humidity",
                self.payload_to_text(msg),
                msg.topic,
                payload,
            )
            return
        self._attr_target_humidity = humidity

    @callback
    def _mode_received(self, msg: MessageData) -> None:
        """Update the mode from one message."""
        payload = self._render(self._value_templates[ATTR_MODE], msg, JSON_MODE_KEY)
        if payload is None:
            return
        if payload == self._payload["MODE_RESET"]:
            self._attr_mode = None
            return
        if not payload:
            _LOGGER.debug("Ignoring empty mode from '%s'", msg.topic)
            return
        if payload not in self._attr_available_modes:
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid mode",
                self.payload_to_text(msg),
                msg.topic,
                payload,
            )
            return
        self._attr_mode = payload

    def _parse_humidity(self, payload: str, msg: MessageData, kind: str) -> int | None:
        """Return the rounded humidity *payload*, logging a rejection."""
        try:
            return round(payload_to_float(payload))
        except (TypeError, ValueError):
            _LOGGER.warning(
                "'%s' received on topic %s. '%s' is not a valid %s",
                self.payload_to_text(msg),
                msg.topic,
                payload,
                kind,
            )
            return None

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register every configured state subscription."""
        callbacks: Mapping[str, Any] = {
            CONF_STATE_TOPIC: self._state_received,
            CONF_ACTION_TOPIC: self._action_received,
            CONF_CURRENT_HUMIDITY_TOPIC: self._current_humidity_received,
            CONF_TARGET_HUMIDITY_STATE_TOPIC: self._target_humidity_received,
            CONF_MODE_STATE_TOPIC: self._mode_received,
        }
        tracked: Mapping[str, set[str]] = {
            CONF_STATE_TOPIC: {"_attr_is_on", "_available"},
            CONF_ACTION_TOPIC: {"_attr_action", "_available"},
            CONF_CURRENT_HUMIDITY_TOPIC: {"_attr_current_humidity", "_available"},
            CONF_TARGET_HUMIDITY_STATE_TOPIC: {"_attr_target_humidity", "_available"},
            CONF_MODE_STATE_TOPIC: {"_attr_mode", "_available"},
        }
        for key in STATE_TOPIC_KEYS:
            self.add_subscription(key, callbacks[key], tracked[key])
        if self._config.get(CONF_MODE_TOPIC) is not None:
            # ``mode_topic`` is an alias of the mode state topic, so the very
            # same callback consumes it; it is registered under its own key so a
            # reconfiguration that drops it also drops the subscription.
            self.add_subscription(
                CONF_MODE_TOPIC,
                self._mode_received,
                tracked[CONF_MODE_STATE_TOPIC],
            )

    # ------------------------------------------------------------------
    # outgoing commands
    # ------------------------------------------------------------------
    async def _async_publish(
        self, topic_key: str, value: Any, template_key: str
    ) -> bool:
        """Publish *value* through the command template of *template_key*."""
        topic = self._config.get(topic_key)
        if topic is None:
            _LOGGER.warning(
                "Ignoring %s command of %s: no %s configured",
                template_key,
                self.entity_id,
                topic_key,
            )
            return False
        payload = self._command_templates[template_key].async_render(value)
        await self.async_publish(
            str(topic),
            payload,
            int(self._config.get(CONF_QOS, DEFAULT_QOS)),
            bool(self._config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            self._config.get(CONF_ENCODING) or "utf-8",
        )
        return True

    async def async_turn_on(self, **kwargs: Any) -> None:
        """Turn the humidifier on."""
        await self._async_publish(
            CONF_COMMAND_TOPIC, self._payload["STATE_ON"], CONF_STATE
        )
        if self._optimistic:
            self._attr_is_on = True
            self.async_write_ha_state()

    async def async_turn_off(self, **kwargs: Any) -> None:
        """Turn the humidifier off."""
        await self._async_publish(
            CONF_COMMAND_TOPIC, self._payload["STATE_OFF"], CONF_STATE
        )
        if self._optimistic:
            self._attr_is_on = False
            self.async_write_ha_state()

    async def async_set_humidity(self, humidity: int) -> None:
        """Set the target humidity of the humidifier."""
        if humidity < self._attr_min_humidity or humidity > self._attr_max_humidity:
            msg = (
                f"Target humidity must be between {self._attr_min_humidity} "
                f"and {self._attr_max_humidity}%"
            )
            raise ValueError(msg)
        await self._async_publish(
            CONF_TARGET_HUMIDITY_COMMAND_TOPIC, humidity, ATTR_HUMIDITY
        )
        if self._optimistic_target_humidity:
            self._attr_target_humidity = humidity
            self.async_write_ha_state()

    async def async_set_mode(self, mode: str) -> None:
        """Set the mode of the humidifier."""
        if mode not in self._attr_available_modes:
            _LOGGER.warning("'%s' is not a valid mode", mode)
            return
        await self._async_publish(CONF_MODE_COMMAND_TOPIC, mode, ATTR_MODE)
        if self._optimistic_mode:
            self._attr_mode = mode
            self.async_write_ha_state()


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the platform of one hub through MQTT discovery."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttHumidifier, MqttHumidifier
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: EntityPlatform,
    platform_name: str,
    discovery_hash: str | None = None,
) -> None:
    """Set up one entity of this platform from a YAML configuration block.

    ``yaml.py`` calls this hook; *discovery_hash* keeps the entity addressable
    when the YAML block is edited in place.
    """
    await async_setup_platform_yaml(
        hass,
        entry,
        config,
        platform,
        platform_name,
        MqttHumidifier,
        discovery_hash,
    )
