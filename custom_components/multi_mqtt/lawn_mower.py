"""Support for MQTT lawn mowers in the Multi MQTT integration.

Multi MQTT platform support: this module implements the ``lawn_mower`` platform
of the integration on top of the hub of one config entry.  It offers both
layouts the official MQTT lawn mower platform of Home Assistant 2025.1 has:

* the classic layout with a single ``command_topic`` plus
  ``payload_start``/``payload_pause``/``payload_return_to_dock``, the
  ``state_topic`` with a plain text activity and the ``status_topic`` with a
  JSON status; it is what the platform started with and what most firmware
  still speaks, and
* the per command topics of the current official platform
  (``start_mowing_command_topic``, ``pause_command_topic`` and
  ``dock_command_topic``, each with its optional ``*_command_template``),
  ``activity_state_topic``/``activity_value_template`` and ``optimistic``.

When at least one per command topic is configured the classic layout steps back
and the command topics win, exactly like the official platform, which only has
the per command layout.  Nothing here imports ``homeassistant.components.mqtt``.
"""

from __future__ import annotations

import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.lawn_mower import (
    DOMAIN as LAWN_MOWER_DOMAIN,
)
from homeassistant.components.lawn_mower import (
    LawnMowerActivity,
    LawnMowerEntity,
    LawnMowerEntityFeature,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_NAME, CONF_OPTIMISTIC
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.json import json_loads

from .client import MessageData
from .config_schema import register_platform_schema
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
    CONF_VALUE_TEMPLATE,
)
from .entity import (
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    config_has_any,
    cv,
    make_discovery_schema,
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_qos_schema,
    valid_subscribe_topic,
    write_state_request,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = LAWN_MOWER_DOMAIN
PARALLEL_UPDATES = 0

CONF_STATUS_TOPIC: Final = "status_topic"
CONF_ACTIVITY_STATE_TOPIC: Final = "activity_state_topic"
CONF_ACTIVITY_VALUE_TEMPLATE: Final = "activity_value_template"
CONF_DOCK_COMMAND_TOPIC: Final = "dock_command_topic"
CONF_DOCK_COMMAND_TEMPLATE: Final = "dock_command_template"
CONF_PAUSE_COMMAND_TOPIC: Final = "pause_command_topic"
CONF_PAUSE_COMMAND_TEMPLATE: Final = "pause_command_template"
CONF_START_MOWING_COMMAND_TOPIC: Final = "start_mowing_command_topic"
CONF_START_MOWING_COMMAND_TEMPLATE: Final = "start_mowing_command_template"
CONF_PAYLOAD_START: Final = "payload_start"
CONF_PAYLOAD_PAUSE: Final = "payload_pause"
CONF_PAYLOAD_RETURN_TO_DOCK: Final = "payload_return_to_dock"

DEFAULT_NAME: Final = "MQTT Lawn Mower"
DEFAULT_PAYLOAD_START: Final = "START"
DEFAULT_PAYLOAD_PAUSE: Final = "PAUSE"
DEFAULT_PAYLOAD_RETURN_TO_DOCK: Final = "RETURN_TO_DOCK"

#: ``CONF_STATE_TOPIC`` carries plain text, so its values are matched one by one.
STATE_VALUE_TEMPLATE: Final = "state_value_template"

#: The activity names the platform understands in a ``state_topic``,
#: ``activity_state_topic`` or ``status_topic`` payload.  ``docking`` and
#: ``attaching`` are the strings of the official platform that describe the
#: mower on its way home; this Home Assistant version calls that activity
#: ``returning``.
_ACTIVITY_STATES: Final[dict[str, LawnMowerActivity]] = {
    activity.value: activity for activity in LawnMowerActivity
} | {
    "docking": LawnMowerActivity.RETURNING,
    "attaching": LawnMowerActivity.RETURNING,
}

#: The classic layout publishes its activity names in the status payload; the
#: keys are the names of the official ``state_docking``/``state_idle``/...
#: options and the values the defaults of those options.
_STATE_KEYS: Final = (
    ("state_docking", "docking"),
    ("state_idle", "idle"),
    ("state_mowing", "mowing"),
    ("state_paused", "paused"),
)


#: The activity an optimistic mower reports after one of the commands.
_OPTIMISTIC_ACTIVITIES: Final = {
    LawnMowerEntityFeature.START_MOWING: LawnMowerActivity.MOWING,
    LawnMowerEntityFeature.PAUSE: LawnMowerActivity.PAUSED,
    LawnMowerEntityFeature.DOCK: LawnMowerActivity.RETURNING,
}


def _activity_from_value(value: Any) -> LawnMowerActivity | None:
    """Return the activity *value* names, or ``None`` when it names none."""
    if isinstance(value, LawnMowerActivity):
        return value
    text = str(value).strip().lower()
    return _ACTIVITY_STATES.get(text)


def validate_lawn_mower_config(config: ConfigType) -> ConfigType:
    """Validate the lawn mower options of *config*.

    The classic layout needs ``command_topic``, the current official layout
    needs at least one per command topic, and a state source is required to
    make the reported activity more than an assumption.
    """
    has_classic = config.get(CONF_COMMAND_TOPIC) is not None
    has_command_topics = any(
        config.get(key) is not None
        for key in (
            CONF_DOCK_COMMAND_TOPIC,
            CONF_PAUSE_COMMAND_TOPIC,
            CONF_START_MOWING_COMMAND_TOPIC,
        )
    )
    if not has_classic and not has_command_topics:
        msg = (
            "'command_topic' is required unless a per command topic "
            "('start_mowing_command_topic', 'pause_command_topic' or "
            "'dock_command_topic') is configured"
        )
        raise vol.Invalid(msg)
    has_state_source = any(
        config.get(key) is not None
        for key in (
            CONF_STATE_TOPIC,
            CONF_STATUS_TOPIC,
            CONF_ACTIVITY_STATE_TOPIC,
        )
    )
    if not has_state_source and not config.get(CONF_OPTIMISTIC, False):
        msg = (
            "a state source ('state_topic', 'activity_state_topic' or "
            "'status_topic') is required unless 'optimistic' is enabled"
        )
        raise vol.Invalid(msg)
    return config


PLATFORM_SCHEMA_MODERN = vol.Schema(
    {
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_STATUS_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_ACTIVITY_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_ACTIVITY_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_START_MOWING_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_START_MOWING_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_PAUSE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_PAUSE_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_DOCK_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_DOCK_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_PAYLOAD_START, default=DEFAULT_PAYLOAD_START): cv.string,
        vol.Optional(CONF_PAYLOAD_PAUSE, default=DEFAULT_PAYLOAD_PAUSE): cv.string,
        vol.Optional(
            CONF_PAYLOAD_RETURN_TO_DOCK, default=DEFAULT_PAYLOAD_RETURN_TO_DOCK
        ): cv.string,
        vol.Optional(CONF_OPTIMISTIC, default=False): cv.boolean,
        vol.Optional(CONF_RETAIN, default=False): cv.boolean,
        vol.Optional(CONF_QOS, default=0): valid_qos_schema,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_lawn_mower_config
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttLawnMower(MultiMqttPlatformEntity, RestoreEntity, LawnMowerEntity):
    """Representation of a lawn mower that is updated by MQTT."""

    _platform_domain = LAWN_MOWER_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = LAWN_MOWER_DOMAIN + ".{}"

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the lawn mower."""
        self._value_template: MqttValueTemplate | None = None
        self._activity_value_template: MqttValueTemplate | None = None
        self._command_template: MqttCommandTemplate | None = None
        self._command_templates: dict[str, MqttCommandTemplate] = {}
        self._command_topics: dict[str, str] = {}
        self._payload_start: str = DEFAULT_PAYLOAD_START
        self._payload_pause: str = DEFAULT_PAYLOAD_PAUSE
        self._payload_return_to_dock: str = DEFAULT_PAYLOAD_RETURN_TO_DOCK
        self._optimistic: bool = False
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the lawn mower from *config*."""
        self._activity_value_template = MqttValueTemplate(
            config.get(CONF_ACTIVITY_VALUE_TEMPLATE) or config.get(CONF_VALUE_TEMPLATE),
            entity=self,
        )
        self._value_template = self._activity_value_template
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        self._payload_start = str(config.get(CONF_PAYLOAD_START, DEFAULT_PAYLOAD_START))
        self._payload_pause = str(config.get(CONF_PAYLOAD_PAUSE, DEFAULT_PAYLOAD_PAUSE))
        self._payload_return_to_dock = str(
            config.get(CONF_PAYLOAD_RETURN_TO_DOCK, DEFAULT_PAYLOAD_RETURN_TO_DOCK)
        )
        self._optimistic = bool(config.get(CONF_OPTIMISTIC, False))
        self._attr_assumed_state = self._optimistic

        # The per command topics of the official layout win over the classic
        # single ``command_topic`` as soon as one of them is configured.
        self._command_templates = {}
        self._command_topics = {}
        supported = LawnMowerEntityFeature(0)
        for feature, topic_key, template_key in (
            (
                LawnMowerEntityFeature.DOCK,
                CONF_DOCK_COMMAND_TOPIC,
                CONF_DOCK_COMMAND_TEMPLATE,
            ),
            (
                LawnMowerEntityFeature.PAUSE,
                CONF_PAUSE_COMMAND_TOPIC,
                CONF_PAUSE_COMMAND_TEMPLATE,
            ),
            (
                LawnMowerEntityFeature.START_MOWING,
                CONF_START_MOWING_COMMAND_TOPIC,
                CONF_START_MOWING_COMMAND_TEMPLATE,
            ),
        ):
            topic = config.get(topic_key)
            if topic is None:
                continue
            self._command_topics[feature] = str(topic)
            self._command_templates[feature] = MqttCommandTemplate(
                config.get(template_key), entity=self
            )
            supported |= feature
        if not self._command_topics and config.get(CONF_COMMAND_TOPIC) is not None:
            supported = (
                LawnMowerEntityFeature.START_MOWING
                | LawnMowerEntityFeature.PAUSE
                | LawnMowerEntityFeature.DOCK
            )
        self._attr_supported_features = supported

    async def async_added_to_hass(self) -> None:
        """Restore the last activity when no topic reports the state."""
        await super().async_added_to_hass()
        has_state_source = any(
            self._config.get(key) is not None
            for key in (
                CONF_STATE_TOPIC,
                CONF_STATUS_TOPIC,
                CONF_ACTIVITY_STATE_TOPIC,
            )
        )
        if has_state_source:
            return
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        activity = _activity_from_value(last_state.state)
        if activity is not None:
            self._attr_activity = activity

    def _state_value(self, msg: MessageData, template: MqttValueTemplate | None) -> str:
        """Render the plain text activity of a state topic message."""
        rendered = render_value_or_none(template, msg.payload, None)
        if rendered is None:
            return ""
        if isinstance(rendered, bytes):
            rendered = rendered.decode("utf-8", "replace")
        return str(rendered).strip()

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the activity from the plain text payload of ``state_topic``."""
        activity = _activity_from_value(self._state_value(msg, self._value_template))
        if activity is None:
            _LOGGER.debug(
                "Ignoring unknown lawn mower activity for %s: %s",
                self.entity_id,
                msg.payload,
            )
            return
        self._attr_activity = activity

    @callback
    def _status_message_received(self, msg: MessageData) -> None:
        """Update the activity from the JSON payload of ``status_topic``."""
        payload = render_value_or_none(self._value_template, msg.payload, None)
        if payload is None:
            return
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8", "replace")
        if isinstance(payload, str):
            try:
                payload = json_loads(payload)
            except ValueError:
                _LOGGER.warning(
                    "Status payload for %s is not JSON: %s", self.entity_id, payload
                )
                return
        if not isinstance(payload, dict):
            _LOGGER.warning(
                "Status payload for %s is not a JSON object: %s",
                self.entity_id,
                payload,
            )
            return
        if error := payload.get("error"):
            _LOGGER.error("Lawn mower %s reports an error: %s", self.entity_id, error)
            self._attr_activity = LawnMowerActivity.ERROR
            return
        state = payload.get("state")
        if state is not None:
            activity = _activity_from_value(state)
            if activity is not None:
                self._attr_activity = activity
                return
            _LOGGER.warning(
                "Ignoring unknown lawn mower activity for %s: %s", self.entity_id, state
            )

    @callback
    def _activity_state_message_received(self, msg: MessageData) -> None:
        """Update the activity from the ``activity_state_topic`` payload."""
        activity = _activity_from_value(
            self._state_value(msg, self._activity_value_template)
        )
        if activity is None:
            _LOGGER.debug(
                "Ignoring unknown lawn mower activity for %s: %s",
                self.entity_id,
                msg.payload,
            )
            return
        self._attr_activity = activity

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state, activity and status subscriptions."""
        tracked = {"activity", "supported_features", "available"}
        self.add_subscription(
            CONF_STATE_TOPIC, self._state_message_received, set(tracked)
        )
        self.add_subscription(
            CONF_ACTIVITY_STATE_TOPIC,
            self._activity_state_message_received,
            set(tracked),
        )
        self.add_subscription(
            CONF_STATUS_TOPIC, self._status_message_received, set(tracked)
        )

    async def _async_publish_activity(
        self, feature: LawnMowerEntityFeature, payload: str | None
    ) -> None:
        """Publish one command for *feature*; ``None`` sets the activity optimistically.

        The per command topics of the official layout win when they are
        configured; otherwise the classic single ``command_topic`` carries the
        payload.  A mower without any command topic and without the state source
        of an activity is optimistic and only updates its own state.
        """
        topic = self._command_topics.get(feature)
        if topic is None and config_has_any(self._config, (CONF_COMMAND_TOPIC,)):
            topic = str(self._config[CONF_COMMAND_TOPIC])
        if topic is None:
            return
        renderer = self._command_templates.get(feature) or self._command_template
        rendered = render_command_or_none(renderer, payload)
        await self.hub.async_publish(
            topic,
            rendered,
            qos=int(self._config.get(CONF_QOS, 0)),
            retain=bool(self._config.get(CONF_RETAIN, False)),
        )
        if self._optimistic and payload is not None:
            self._attr_activity = _OPTIMISTIC_ACTIVITIES[feature]
            write_state_request(self)

    async def async_start_mowing(self) -> None:
        """Publish the payload that starts (or resumes) mowing."""
        await self._async_publish_activity(
            LawnMowerEntityFeature.START_MOWING, self._payload_start
        )

    async def async_pause_mowing(self) -> None:
        """Publish the payload that pauses mowing."""
        await self._async_publish_activity(
            LawnMowerEntityFeature.PAUSE, self._payload_pause
        )

    async def async_return_to_base(self) -> None:
        """Publish the payload that returns the mower to its dock."""
        await self._async_publish_activity(
            LawnMowerEntityFeature.DOCK, self._payload_return_to_dock
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT lawn mower platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttLawnMower, MqttLawnMower
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT lawn mower from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttLawnMower
    )
