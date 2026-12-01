"""Support for MQTT alarm control panels in the Multi MQTT integration."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.alarm_control_panel import (
    ATTR_CHANGED_BY,
    ATTR_CODE_ARM_REQUIRED,
    ATTR_CODE_FORMAT,
    AlarmControlPanelEntity,
    AlarmControlPanelEntityFeature,
    AlarmControlPanelState,
    CodeFormat,
)
from homeassistant.components.alarm_control_panel import (
    DOMAIN as ALARM_CONTROL_PANEL_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_CODE, CONF_NAME, CONF_VALUE_TEMPLATE
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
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
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)


def _payload_text(payload: bytes | str | None) -> str:
    """Return the text of one received payload.

    The shared client hands a callback the payload as received from the
    broker, so a bytes payload is decoded here, exactly like the official
    integration does before a value template sees the payload.
    """
    if isinstance(payload, bytes):
        return payload.decode("utf-8", "replace")
    return "" if payload is None else str(payload)


DOMAIN: Final = ALARM_CONTROL_PANEL_DOMAIN
PARALLEL_UPDATES = 0

DEFAULT_NAME: Final = "MQTT Alarm"

#: The keys this platform owns that ``homeassistant.const`` does not export.
CONF_CODE_ARM_REQUIRED: Final = "code_arm_required"
CONF_CODE_DISARM_REQUIRED: Final = "code_disarm_required"
CONF_CODE_TRIGGER_REQUIRED: Final = "code_trigger_required"
CONF_SUPPORTED_FEATURES: Final = "supported_features"
CONF_PAYLOAD_ARM_HOME: Final = "payload_arm_home"
CONF_PAYLOAD_ARM_AWAY: Final = "payload_arm_away"
CONF_PAYLOAD_ARM_NIGHT: Final = "payload_arm_night"
CONF_PAYLOAD_ARM_VACATION: Final = "payload_arm_vacation"
CONF_PAYLOAD_ARM_CUSTOM_BYPASS: Final = "payload_arm_custom_bypass"
CONF_PAYLOAD_DISARM: Final = "payload_disarm"
CONF_PAYLOAD_TRIGGER: Final = "payload_trigger"

#: The JSON keys of a combined alarm state payload.
JSON_STATE_KEY: Final = "state"
JSON_ATTRIBUTE_KEY: Final = "attribute"
JSON_CHANGED_BY_KEY: Final = ATTR_CHANGED_BY
JSON_CODE_DISARM_REQUIRED_KEY: Final = "code_disarm_required"
JSON_CODE_TRIGGER_REQUIRED_KEY: Final = "code_trigger_required"

#: The JSON keys that are not read from the state topic: the code requirements of
#: an alarm are configuration options, like in the official platform, where they
#: arrive on the ``command_topic`` as a ``code_setting`` payload.
JSON_COMMAND_KEYS: Final = (
    JSON_CODE_DISARM_REQUIRED_KEY,
    JSON_CODE_TRIGGER_REQUIRED_KEY,
)

#: The extra command template variables of an alarm command (official names).
ATTR_TO_STATE: Final = "to_state"
ATTR_ATTR: Final = "attr"
ATTR_CHANGE_CODE: Final = "change_code"

#: The command template used without an explicit one: it publishes the action.
DEFAULT_COMMAND_TEMPLATE: Final = "{{ value }}"
DEFAULT_ARM_HOME: Final = "ARM_HOME"
DEFAULT_ARM_AWAY: Final = "ARM_AWAY"
DEFAULT_ARM_NIGHT: Final = "ARM_NIGHT"
DEFAULT_ARM_VACATION: Final = "ARM_VACATION"
DEFAULT_ARM_CUSTOM_BYPASS: Final = "ARM_CUSTOM_BYPASS"
DEFAULT_DISARM: Final = "DISARM"
DEFAULT_TRIGGER: Final = "TRIGGER"

#: The state template used when the configuration does not carry one.  It is
#: equivalent to the template of the official integration: it reads the state
#: from ``value_json.state``, falls back to ``value_json.attribute`` and
#: otherwise uses the payload itself.
DEFAULT_STATE_TEMPLATE: Final = (
    "{{ value_json.state if value_json is mapping and value_json.state is defined "
    "else (value_json.attribute if value_json is mapping and "
    "value_json.attribute is defined else value) }}"
)

DEFAULT_CODE: Final = ""
DEFAULT_CODE_ARM_REQUIRED: Final = True
DEFAULT_CODE_DISARM_REQUIRED: Final = False
DEFAULT_CODE_TRIGGER_REQUIRED: Final = False

#: A numeric code that is requested from the user with every command.
REMOTE_CODE: Final = "REMOTE_CODE"
#: A free text code that is requested from the user with every command.
REMOTE_CODE_TEXT: Final = "REMOTE_CODE_TEXT"

#: The alarm states a state payload may report; ``None`` clears the state.
ALARM_STATES: Final[frozenset[str]] = frozenset(
    str(state)
    for state in (
        AlarmControlPanelState.ARMED_HOME,
        AlarmControlPanelState.ARMED_AWAY,
        AlarmControlPanelState.ARMED_NIGHT,
        AlarmControlPanelState.ARMED_VACATION,
        AlarmControlPanelState.ARMED_CUSTOM_BYPASS,
        AlarmControlPanelState.PENDING,
        AlarmControlPanelState.DISARMED,
        AlarmControlPanelState.ARMING,
        AlarmControlPanelState.TRIGGERED,
    )
)

#: Attributes a ``json_attributes_topic`` may not override on an alarm.
ALARM_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        ATTR_CHANGED_BY,
        ATTR_CODE_ARM_REQUIRED,
        ATTR_CODE_FORMAT,
    }
)

#: The features an explicit ``supported_features`` entry may name.
SUPPORTED_FEATURE_ALIASES: Final[Mapping[str, AlarmControlPanelEntityFeature]] = (
    MappingProxyType(
        {
            "arm_home": AlarmControlPanelEntityFeature.ARM_HOME,
            "arm_away": AlarmControlPanelEntityFeature.ARM_AWAY,
            "arm_night": AlarmControlPanelEntityFeature.ARM_NIGHT,
            "arm_vacation": AlarmControlPanelEntityFeature.ARM_VACATION,
            "arm_custom_bypass": AlarmControlPanelEntityFeature.ARM_CUSTOM_BYPASS,
            "trigger": AlarmControlPanelEntityFeature.TRIGGER,
        }
    )
)

#: The feature enabled by one configured arm or trigger payload.
PAYLOAD_FEATURES: Final[tuple[tuple[str, AlarmControlPanelEntityFeature], ...]] = (
    (CONF_PAYLOAD_ARM_HOME, AlarmControlPanelEntityFeature.ARM_HOME),
    (CONF_PAYLOAD_ARM_AWAY, AlarmControlPanelEntityFeature.ARM_AWAY),
    (CONF_PAYLOAD_ARM_NIGHT, AlarmControlPanelEntityFeature.ARM_NIGHT),
    (CONF_PAYLOAD_ARM_VACATION, AlarmControlPanelEntityFeature.ARM_VACATION),
    (
        CONF_PAYLOAD_ARM_CUSTOM_BYPASS,
        AlarmControlPanelEntityFeature.ARM_CUSTOM_BYPASS,
    ),
    (CONF_PAYLOAD_TRIGGER, AlarmControlPanelEntityFeature.TRIGGER),
)


def _state_from_json(value: Mapping[str, Any]) -> str:
    """Return the alarm state carried by a JSON state payload.

    ``state`` wins, ``attribute`` is the fallback, mirroring the default value
    template of the official platform.
    """
    if (state := value.get(JSON_STATE_KEY)) is not None:
        return str(state)
    if (attribute := value.get(JSON_ATTRIBUTE_KEY)) is not None:
        return str(attribute)
    return ""


def supported_feature_names(value: Any) -> list[str]:
    """Validate the names of the supported arm and trigger commands.

    ``vol.In`` cannot be used here: an entity configuration may be validated
    more than once and the second pass sees what the first pass produced, so
    both names and ``AlarmControlPanelEntityFeature`` members are accepted.
    """
    names: list[str] = []
    for item in cv.ensure_list(value):
        name = _feature_name(item)
        if name is None:
            msg = f"value must be one of {sorted(SUPPORTED_FEATURE_ALIASES)}"
            raise vol.Invalid(msg)
        if name not in names:
            names.append(name)
    if not names:
        raise vol.Invalid("supported_features must not be empty")
    return names


def _feature_name(item: Any) -> str | None:
    """Return the configuration name of one supported-features entry."""
    if isinstance(item, AlarmControlPanelEntityFeature):
        for name, flag in SUPPORTED_FEATURE_ALIASES.items():
            if flag is item:
                return name
        return None
    if isinstance(item, str) and item in SUPPORTED_FEATURE_ALIASES:
        return item
    return None


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_CODE): vol.Any(string, int, None),
        vol.Optional(
            CONF_CODE_ARM_REQUIRED, default=DEFAULT_CODE_ARM_REQUIRED
        ): boolean,
        vol.Optional(
            CONF_CODE_DISARM_REQUIRED, default=DEFAULT_CODE_DISARM_REQUIRED
        ): boolean,
        vol.Optional(
            CONF_CODE_TRIGGER_REQUIRED, default=DEFAULT_CODE_TRIGGER_REQUIRED
        ): boolean,
        vol.Optional(
            CONF_COMMAND_TEMPLATE, default=DEFAULT_COMMAND_TEMPLATE
        ): cv.template,
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_ENCODING): string,
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_PAYLOAD_ARM_HOME, default=DEFAULT_ARM_HOME): string,
        vol.Optional(CONF_PAYLOAD_ARM_AWAY, default=DEFAULT_ARM_AWAY): string,
        vol.Optional(CONF_PAYLOAD_ARM_NIGHT, default=DEFAULT_ARM_NIGHT): string,
        vol.Optional(CONF_PAYLOAD_ARM_VACATION, default=DEFAULT_ARM_VACATION): string,
        vol.Optional(
            CONF_PAYLOAD_ARM_CUSTOM_BYPASS, default=DEFAULT_ARM_CUSTOM_BYPASS
        ): string,
        vol.Optional(CONF_PAYLOAD_DISARM, default=DEFAULT_DISARM): string,
        vol.Optional(CONF_PAYLOAD_TRIGGER, default=DEFAULT_TRIGGER): string,
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): QOS_SCHEMA,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): boolean,
        vol.Required(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_SUPPORTED_FEATURES): supported_feature_names,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttAlarmControlPanel(MultiMqttPlatformEntity, AlarmControlPanelEntity):
    """Representation of an alarm control panel driven over MQTT."""

    _platform_domain = ALARM_CONTROL_PANEL_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ALARM_CONTROL_PANEL_DOMAIN + ".{}"
    _attributes_extra_blocked = ALARM_ATTRIBUTES_BLOCKED | (
        MULTI_MQTT_ATTRIBUTES_BLOCKED
    )

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the alarm control panel."""
        self._command_template: MqttCommandTemplate = MqttCommandTemplate(None)
        self._state_template: MqttValueTemplate = MqttValueTemplate(None)
        self._payloads: dict[str, str] = {}
        self._code: str | None = None
        self._code_arm_required = DEFAULT_CODE_ARM_REQUIRED
        self._code_disarm_required = DEFAULT_CODE_DISARM_REQUIRED
        self._code_trigger_required = DEFAULT_CODE_TRIGGER_REQUIRED
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    @staticmethod
    def _as_template(value: Any) -> Template:
        """Return a ``Template`` for *value*, tolerating an existing one.

        One entity configuration is validated twice (by the shared validation
        and by the entity base) and ``cv.template`` rejects the ``Template``
        object it produced itself, so an existing template is rebuilt from its
        own source text, which keeps the validator idempotent.
        """
        if isinstance(value, Template):
            return cv.template(value.template)
        return cv.template(str(value))

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the alarm from *config*.

        Every default is resolved here with an explicit fallback because the
        defaults injected through the schema are not reliable (yet).
        """
        command_template = config.get(CONF_COMMAND_TEMPLATE)
        self._command_template = MqttCommandTemplate(
            None if command_template is None else self._as_template(command_template),
            entity=self,
        )
        state_template = config.get(CONF_VALUE_TEMPLATE)
        if state_template is None:
            # The default is the JSON extraction the official platform does,
            # written with the key names of this module so the schema, the
            # extractor detection below and the payload keys cannot drift.
            state_template = (
                "{% if value_json." + JSON_STATE_KEY + " is defined %}{{ "
                "value_json."
                + JSON_STATE_KEY
                + " }}{% elif value_json."
                + JSON_ATTRIBUTE_KEY
                + " is defined %}{{ value_json."
                + JSON_ATTRIBUTE_KEY
                + " }}{% else %}{{ value }}{% endif %}"
            )
        self._state_template = MqttValueTemplate(
            self._as_template(state_template),
            entity=self,
        )
        self._payloads = {
            CONF_PAYLOAD_ARM_HOME: str(
                config.get(CONF_PAYLOAD_ARM_HOME, DEFAULT_ARM_HOME)
            ),
            CONF_PAYLOAD_ARM_AWAY: str(
                config.get(CONF_PAYLOAD_ARM_AWAY, DEFAULT_ARM_AWAY)
            ),
            CONF_PAYLOAD_ARM_NIGHT: str(
                config.get(CONF_PAYLOAD_ARM_NIGHT, DEFAULT_ARM_NIGHT)
            ),
            CONF_PAYLOAD_ARM_VACATION: str(
                config.get(CONF_PAYLOAD_ARM_VACATION, DEFAULT_ARM_VACATION)
            ),
            CONF_PAYLOAD_ARM_CUSTOM_BYPASS: str(
                config.get(CONF_PAYLOAD_ARM_CUSTOM_BYPASS, DEFAULT_ARM_CUSTOM_BYPASS)
            ),
            CONF_PAYLOAD_DISARM: str(config.get(CONF_PAYLOAD_DISARM, DEFAULT_DISARM)),
            CONF_PAYLOAD_TRIGGER: str(
                config.get(CONF_PAYLOAD_TRIGGER, DEFAULT_TRIGGER)
            ),
        }

        raw_code = config.get(CONF_CODE, DEFAULT_CODE)
        self._code = code = None if raw_code is None else str(raw_code) or None
        if code is None:
            self._attr_code_format = None
        elif code == REMOTE_CODE or code.isdigit():
            self._attr_code_format = CodeFormat.NUMBER
        else:
            self._attr_code_format = CodeFormat.TEXT

        self._code_arm_required = bool(
            config.get(CONF_CODE_ARM_REQUIRED, DEFAULT_CODE_ARM_REQUIRED)
        )
        self._attr_code_arm_required = self._code_arm_required
        self._code_disarm_required = bool(
            config.get(CONF_CODE_DISARM_REQUIRED, DEFAULT_CODE_DISARM_REQUIRED)
        )
        self._code_trigger_required = bool(
            config.get(CONF_CODE_TRIGGER_REQUIRED, DEFAULT_CODE_TRIGGER_REQUIRED)
        )
        self._attr_supported_features = self._supported_features(config)

    @staticmethod
    def _supported_features(
        config: Mapping[str, Any],
    ) -> AlarmControlPanelEntityFeature:
        """Return the arm and trigger commands *config* enables.

        The features follow the configured arm/trigger payloads; each of them
        has a default, so an unremarkable configuration yields the full feature
        set, like in the official integration.  An explicit
        ``supported_features`` list restricts that set and a missing command
        topic disables every command.
        """
        features = AlarmControlPanelEntityFeature(0)
        if config.get(CONF_COMMAND_TOPIC) is None:
            return features
        wanted = config.get(CONF_SUPPORTED_FEATURES)
        wanted_names = set(wanted) if wanted else None
        for key, flag in PAYLOAD_FEATURES:
            if not str(config.get(key) or ""):
                continue
            if wanted_names is not None and _feature_name(flag) not in wanted_names:
                continue
            features |= flag
        return features

    # ------------------------------------------------------------------
    # incoming state
    # ------------------------------------------------------------------
    @staticmethod
    def _is_json_extractor(template_state: Template | None) -> bool:
        """Return True when the state template is the default JSON extractor.

        The shared value template wrapper cannot expose ``value_json`` as a
        template variable (``async_render_with_possible_json_value`` rejects a
        *variables* argument as positional: a user template is a keyword-only
        argument there), so the extraction the default template performs is done
        by :meth:`_state_message_received` itself.  A configuration with its own
        template keeps using that template.
        """
        if template_state is None:
            return True
        source = " ".join(str(template_state.template).split())
        return source in {
            " ".join(DEFAULT_STATE_TEMPLATE.split()),
            "{{ value_json.state }}",
            "{{ value_json.attribute }}",
        }

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the alarm state from one message of the state topic."""
        text = _payload_text(msg.payload)
        parsed = parse_json_dict(text)
        if parsed is not None and self._is_json_extractor(
            self._state_template._value_template  # noqa: SLF001
        ):
            state = _state_from_json(parsed)
            self._attr_changed_by = parsed.get(JSON_CHANGED_BY_KEY)
            if any(key in parsed for key in JSON_COMMAND_KEYS):
                _LOGGER.debug(
                    "Ignoring the %s keys of a JSON payload on the state topic;"
                    " the code settings arrive on the command topic",
                    JSON_COMMAND_KEYS,
                )
        else:
            rendered = render_value_or_none(self._state_template, text, None)
            if rendered is None:
                return
            state = str(rendered)
        if not state.strip():
            _LOGGER.debug(
                "Ignoring empty payload '%s' after rendering for topic %s",
                state,
                msg.topic,
            )
            return
        if state == PAYLOAD_NONE:
            self._attr_alarm_state = None
            return
        if state not in ALARM_STATES:
            _LOGGER.warning("Received unexpected payload: %s", text)
            return
        if check_state_too_long(_LOGGER, state, self.entity_id, msg):
            return
        self._attr_alarm_state = AlarmControlPanelState(state)

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the subscription of the state topic."""
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._state_message_received,
            {"_attr_alarm_state", "_attr_changed_by", "_available"},
        )

    # ------------------------------------------------------------------
    # outgoing commands
    # ------------------------------------------------------------------
    async def _async_publish_command(
        self, action: str, code: str | None, to_state: AlarmControlPanelState
    ) -> bool:
        """Publish one alarm command; return False when *code* is rejected."""
        command_topic = self._config.get(CONF_COMMAND_TOPIC)
        if command_topic is None:
            return False
        variables: dict[str, Any] = {
            "action": action,
            "code": code,
            ATTR_TO_STATE: str(to_state),
            "state": (
                "" if self._attr_alarm_state is None else str(self._attr_alarm_state)
            ),
            ATTR_ATTR: dict(self._attr_extra_state_attributes),
            ATTR_CHANGE_CODE: self._code or "",
        }
        payload = render_command_or_none(
            self._command_template, action, variables=variables
        )
        await self.async_publish(
            str(command_topic),
            payload,
            int(self._config.get(CONF_QOS, DEFAULT_QOS)),
            bool(self._config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            self._config.get(CONF_ENCODING) or "utf-8",
        )
        return True

    @callback
    def _validate_code(self, code: str | None, action_name: str) -> bool:
        """Return True when *code* authorises the action named *action_name*."""
        configured = self._code
        authorised = bool(
            configured is None
            or code == configured
            or (configured == REMOTE_CODE and bool(code))
            or (configured == REMOTE_CODE_TEXT and bool(code))
        )
        if not authorised:
            _LOGGER.warning("Wrong code entered for %s", action_name)
        return authorised

    async def async_alarm_disarm(self, code: str | None = None) -> None:
        """Send the disarm command."""
        if self._code_disarm_required and not self._validate_code(code, "disarming"):
            return
        await self._async_publish_command(
            self._payloads[CONF_PAYLOAD_DISARM],
            code,
            AlarmControlPanelState.DISARMED,
        )

    async def async_alarm_arm_home(self, code: str | None = None) -> None:
        """Send the arm home command."""
        if self._code_arm_required and not self._validate_code(code, "arming home"):
            return
        await self._async_publish_command(
            self._payloads[CONF_PAYLOAD_ARM_HOME],
            code,
            AlarmControlPanelState.ARMED_HOME,
        )

    async def async_alarm_arm_away(self, code: str | None = None) -> None:
        """Send the arm away command."""
        if self._code_arm_required and not self._validate_code(code, "arming away"):
            return
        await self._async_publish_command(
            self._payloads[CONF_PAYLOAD_ARM_AWAY],
            code,
            AlarmControlPanelState.ARMED_AWAY,
        )

    async def async_alarm_arm_night(self, code: str | None = None) -> None:
        """Send the arm night command."""
        if self._code_arm_required and not self._validate_code(code, "arming night"):
            return
        await self._async_publish_command(
            self._payloads[CONF_PAYLOAD_ARM_NIGHT],
            code,
            AlarmControlPanelState.ARMED_NIGHT,
        )

    async def async_alarm_arm_vacation(self, code: str | None = None) -> None:
        """Send the arm vacation command."""
        if self._code_arm_required and not self._validate_code(code, "arming vacation"):
            return
        await self._async_publish_command(
            self._payloads[CONF_PAYLOAD_ARM_VACATION],
            code,
            AlarmControlPanelState.ARMED_VACATION,
        )

    async def async_alarm_arm_custom_bypass(self, code: str | None = None) -> None:
        """Send the arm custom bypass command."""
        if self._code_arm_required and not self._validate_code(
            code, "arming custom bypass"
        ):
            return
        await self._async_publish_command(
            self._payloads[CONF_PAYLOAD_ARM_CUSTOM_BYPASS],
            code,
            AlarmControlPanelState.ARMED_CUSTOM_BYPASS,
        )

    async def async_alarm_trigger(self, code: str | None = None) -> None:
        """Send the trigger command."""
        if self._code_trigger_required and not self._validate_code(code, "triggering"):
            return
        await self._async_publish_command(
            self._payloads[CONF_PAYLOAD_TRIGGER],
            code,
            AlarmControlPanelState.TRIGGERED,
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT alarm control panel platform of one hub."""
    await async_setup_platform_entry(
        hass,
        entry,
        async_add_entities,
        DOMAIN,
        MqttAlarmControlPanel,
        MqttAlarmControlPanel,
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT alarm control panel from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttAlarmControlPanel
    )
