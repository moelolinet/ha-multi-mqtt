"""Support for MQTT event entities in the Multi MQTT integration.

An MQTT event fires a Home Assistant event when a payload arrives on its
``topic``.  The topic may either expose a single event type (every payload
triggers it) or a list of event types (only a payload matching one of them
triggers that event type).

Hard rule of this integration: no default value is taken from the schema, every
default is applied explicitly with ``config.get(key, DEFAULT)``.
"""

from __future__ import annotations

import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.event import (
    DOMAIN as EVENT_DOMAIN,
)
from homeassistant.components.event import (
    ENTITY_ID_FORMAT,
    EventDeviceClass,
    EventEntity,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_DEVICE_CLASS,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import register_platform_schema
from .const import (
    CONF_DEVICE_CLASS,
    CONF_NAME,
    CONF_QOS,
    CONF_TOPIC,
    DEFAULT_QOS,
)
from .entity import (
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    cv,
    make_discovery_schema,
    valid_qos_schema,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = EVENT_DOMAIN
PARALLEL_UPDATES = 0

CONF_EVENT_TYPE: Final = "event_type"
CONF_EVENT_TYPES: Final = "event_types"
CONF_FORCE_UPDATE: Final = "force_update"

DEFAULT_NAME: Final = "MQTT Event"

#: The device class may be configured as a string or omitted entirely.
DEVICE_CLASS_SCHEMA: Final = vol.Any(
    vol.All(vol.Coerce(str), vol.Coerce(EventDeviceClass)), None
)

EVENT_ATTRIBUTES_BLOCKED: Final = frozenset({ATTR_DEVICE_CLASS, CONF_FORCE_UPDATE})


def _validate_event_types(value: Any) -> list[str]:
    """Return *value* as a non empty list of event type strings."""
    entries = cv.ensure_list(value)
    if not entries:
        msg = "event_types must contain at least one entry"
        raise vol.Invalid(msg)
    return [str(entry) for entry in entries]


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): valid_qos_schema,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Required(CONF_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_EVENT_TYPE): cv.string,
        vol.Optional(CONF_EVENT_TYPES): _validate_event_types,
        vol.Optional(CONF_DEVICE_CLASS): DEVICE_CLASS_SCHEMA,
        vol.Optional(CONF_FORCE_UPDATE, default=False): cv.boolean,
    },
    extra=vol.ALLOW_EXTRA,
)


def validate_event_schema(config: ConfigType) -> ConfigType:
    """Ensure *config* configures exactly one of ``event_type``/``event_types``."""
    has_single = CONF_EVENT_TYPE in config
    has_list = CONF_EVENT_TYPES in config
    if has_single == has_list:
        msg = "exactly one of event_type or event_types is required"
        raise vol.Invalid(msg)
    return config


DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_event_schema
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttEvent(MultiMqttPlatformEntity, EventEntity):
    """Representation of an MQTT event.

    The entity has no own state; every matching payload triggers one of the
    configured event types, including the topic, QoS and retain flag of the
    message as event attributes.
    """

    _platform_domain = EVENT_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ENTITY_ID_FORMAT
    _attributes_extra_blocked = EVENT_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the event entity."""
        self._value_template: MqttValueTemplate = MqttValueTemplate(None)
        self._event_types_config: list[str] = []
        self._single_event_type: str | None = None
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the event entity from *config*."""
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._attr_force_update = bool(config.get(CONF_FORCE_UPDATE, False))
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        single = config.get(CONF_EVENT_TYPE)
        listed = config.get(CONF_EVENT_TYPES)
        if single is not None:
            self._single_event_type = str(single)
            self._event_types_config = []
            self._attr_event_types = [self._single_event_type]
        else:
            self._single_event_type = None
            self._event_types_config = [str(entry) for entry in listed or []]
            self._attr_event_types = list(self._event_types_config)

    @callback
    def _message_received(self, msg: MessageData) -> None:
        """Trigger the configured event for one incoming payload."""
        rendered = self._value_template.async_render_with_possible_json_value(
            msg.payload, None
        )
        if rendered is None or str(rendered) == "":
            _LOGGER.debug("Ignoring empty payload on event topic '%s'", msg.topic)
            return
        value = str(rendered)
        if self._event_types_config:
            if value not in self._event_types_config:
                _LOGGER.warning(
                    "Received unknown event type '%s' for event entity %s, expected"
                    " one of %s",
                    value,
                    self.entity_id,
                    ", ".join(self._event_types_config),
                )
                return
            event_type = value
        else:
            event_type = str(self._single_event_type)
        attributes: dict[str, Any] = {
            "topic": msg.topic,
            "qos": msg.qos,
            "retain": msg.retain,
        }
        self._trigger_event(event_type, attributes)
        self.async_write_ha_state()

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the trigger topic subscription."""
        self.add_subscription(CONF_TOPIC, self._message_received, None)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT event platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttEvent, MqttEvent
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT event entity from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttEvent
    )
