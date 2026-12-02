"""Support for MQTT text entities in the Multi MQTT integration."""

from __future__ import annotations

import logging
import re
from typing import Any, Final

import voluptuous as vol
from homeassistant.components import text
from homeassistant.components.text import TextEntity, TextMode
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_MODE,
    CONF_NAME,
    CONF_OPTIMISTIC,
    CONF_VALUE_TEMPLATE,
    MAX_LENGTH_STATE_STATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.dispatcher import (
    async_dispatcher_connect,
    async_dispatcher_send,
)
from homeassistant.helpers.entity_platform import AddEntitiesCallback, EntityPlatform
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import QOS_SCHEMA, register_platform_schema
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_ENCODING,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
    SIGNAL_DISCOVERY_UPDATE,
)
from .entity import (
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    check_state_too_long,
    discovery_service_existing_entities,
    get_hub,
    make_discovery_schema,
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = text.DOMAIN
PARALLEL_UPDATES = 0

CONF_MAX: Final = "max"
CONF_MIN: Final = "min"
CONF_PATTERN: Final = "pattern"

DEFAULT_NAME: Final = "MQTT Text"

MQTT_TEXT_ATTRIBUTES_BLOCKED: Final = frozenset(
    {text.ATTR_MAX, text.ATTR_MIN, text.ATTR_MODE, text.ATTR_PATTERN}
)


def valid_text_size_configuration(config: ConfigType) -> ConfigType:
    """Validate the configured text length limits, like the official platform."""
    if config[CONF_MIN] > config[CONF_MAX]:
        raise vol.Invalid("text length min must be <= max")
    if config[CONF_MAX] > MAX_LENGTH_STATE_STATE:
        raise vol.Invalid(f"max text length must be <= {MAX_LENGTH_STATE_STATE}")
    return config


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_OPTIMISTIC, default=False): cv.boolean,
        vol.Optional(CONF_RETAIN, default=False): cv.boolean,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_MAX, default=MAX_LENGTH_STATE_STATE): cv.positive_int,
        vol.Optional(CONF_MIN, default=0): cv.positive_int,
        vol.Optional(CONF_MODE, default=TextMode.TEXT): vol.In(
            [TextMode.TEXT, TextMode.PASSWORD]
        ),
        vol.Optional(CONF_PATTERN): cv.is_regex,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_QOS, default=0): QOS_SCHEMA,
        vol.Optional(CONF_ENCODING, default="utf-8"): cv.string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=valid_text_size_configuration
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttTextEntity(MultiMqttPlatformEntity, TextEntity):
    """Representation of an MQTT text entity that is updated through one hub."""

    _platform_domain = DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = text.ENTITY_ID_FORMAT
    _attributes_extra_blocked = MQTT_TEXT_ATTRIBUTES_BLOCKED
    _attr_native_value: str | None = None

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the text entity."""
        self._command_template: MqttCommandTemplate | None = None
        self._value_template: MqttValueTemplate | None = None
        self._compiled_pattern: re.Pattern[str] | None = None
        self._optimistic: bool = False
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema validating the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the text entity from *config*."""
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._attr_native_max = int(config.get(CONF_MAX, MAX_LENGTH_STATE_STATE))
        self._attr_native_min = int(config.get(CONF_MIN, 0))
        self._attr_mode = config.get(CONF_MODE, TextMode.TEXT)
        self._compiled_pattern = config.get(CONF_PATTERN)
        self._attr_pattern = (
            self._compiled_pattern.pattern if self._compiled_pattern else None
        )
        self._optimistic = bool(config.get(CONF_OPTIMISTIC, False)) or (
            config.get(CONF_STATE_TOPIC) is None
        )
        self._attr_assumed_state = bool(self._optimistic)

    @callback
    def _handle_state_message_received(self, msg: MessageData) -> None:
        """Update the value from one incoming state message."""
        rendered = render_value_or_none(self._value_template, msg.payload)
        payload = "" if rendered is None else str(rendered)
        if check_state_too_long(_LOGGER, payload, self.entity_id, msg):
            return
        self._attr_native_value = payload

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state topic subscription."""
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._handle_state_message_received,
            {"_attr_native_value"},
        )

    async def async_set_value(self, value: str) -> None:
        """Publish the new text to the command topic."""
        payload = render_command_or_none(self._command_template, value)
        await self.async_publish_with_config(self._config[CONF_COMMAND_TOPIC], payload)
        if self._optimistic:
            self._attr_native_value = value
            self.async_write_ha_state()


@callback
def _async_ignore_payload(msg_platform: str, config: DiscoveryInfoType) -> None:
    """Swallow one re-published discovery payload.

    ``async_setup_platform_entry`` already registered the handler creating the
    entities; this placeholder keeps the re-publish in :func:`async_setup_entry`
    from running a second handler for the same payload.
    """


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT text platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttTextEntity, MqttTextEntity
    )
    hub = get_hub(hass, entry)
    signal = SIGNAL_DISCOVERY_UPDATE.format(hub_id=hub.hub_id)
    entry.async_on_unload(async_dispatcher_connect(hass, signal, _async_ignore_payload))
    for config in discovery_service_existing_entities(hub, DOMAIN).values():
        async_dispatcher_send(hass, signal, DOMAIN, dict(config))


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
    """Set up one MQTT text entity from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, DOMAIN, MqttTextEntity, discovery_hash
    )
