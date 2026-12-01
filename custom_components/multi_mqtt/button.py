"""Support for MQTT buttons in the Multi MQTT integration."""

from __future__ import annotations

import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.button import (
    DEVICE_CLASSES_SCHEMA as BUTTON_DEVICE_CLASSES_SCHEMA,
)
from homeassistant.components.button import DOMAIN as BUTTON_DOMAIN
from homeassistant.components.button import ButtonEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_DEVICE_CLASS, CONF_NAME
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .config_schema import (
    CONF_PAYLOAD_PRESS,
    QOS_SCHEMA,
    TEMPLATE_VALIDATOR,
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
    DEFAULT_QOS,
    DEFAULT_RETAIN,
)
from .entity import (
    MULTI_MQTT_ATTRIBUTES_BLOCKED,
    MqttCommandTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    make_discovery_schema,
    render_command_or_none,
    valid_publish_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = BUTTON_DOMAIN
PARALLEL_UPDATES = 0

#: The deprecated name of ``command_template`` accepted by the official integration.
CONF_VALUE_TEMPLATE: Final = "value_template"

DEFAULT_NAME: Final = "MQTT Button"
DEFAULT_PAYLOAD_PRESS: Final = "PRESS"

#: Attributes the ``json_attributes_topic`` of a button may not override.
BUTTON_ATTRIBUTES_BLOCKED: Final = frozenset({"device_class", "supported_features"})

PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_COMMAND_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_VALUE_TEMPLATE): TEMPLATE_VALIDATOR,
        vol.Optional(CONF_DEVICE_CLASS): vol.Any(BUTTON_DEVICE_CLASSES_SCHEMA, None),
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_PAYLOAD_PRESS, default=DEFAULT_PAYLOAD_PRESS): string,
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): QOS_SCHEMA,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): boolean,
        vol.Optional(CONF_ENCODING): string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttButton(MultiMqttPlatformEntity, ButtonEntity):
    """Representation of a button that is pressed through MQTT."""

    _platform_domain = BUTTON_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = BUTTON_DOMAIN + ".{}"
    _attributes_extra_blocked = (
        BUTTON_ATTRIBUTES_BLOCKED | MULTI_MQTT_ATTRIBUTES_BLOCKED
    )

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the button."""
        self._command_template: MqttCommandTemplate | None = None
        self._payload_press: str = DEFAULT_PAYLOAD_PRESS
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the button from *config*."""
        command_template = config.get(CONF_COMMAND_TEMPLATE)
        if command_template is None:
            # ``value_template`` is the deprecated name of ``command_template``.
            command_template = config.get(CONF_VALUE_TEMPLATE)
        self._command_template = MqttCommandTemplate(command_template, entity=self)
        self._payload_press = str(config.get(CONF_PAYLOAD_PRESS, DEFAULT_PAYLOAD_PRESS))
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)

    def _prepare_subscribe_topics(self) -> None:
        """Return early; a button reports no state and therefore subscribes to nothing."""

    async def async_press(self) -> None:
        """Handle a button press requested from Home Assistant."""
        await self._async_press(None)

    async def _async_press(self, press_payload: Any) -> None:
        """Publish the press command of this button."""
        command_topic = self._config.get(CONF_COMMAND_TOPIC)
        if command_topic is None:
            _LOGGER.warning(
                "Cannot press %s: no %s configured",
                self.entity_id or self,
                CONF_COMMAND_TOPIC,
            )
            return
        payload = render_command_or_none(self._command_template, self._payload_press)
        await self.async_publish(
            str(command_topic),
            payload,
            int(self._config.get(CONF_QOS, DEFAULT_QOS)),
            bool(self._config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            self._config.get(CONF_ENCODING),
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT button platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttButton, MqttButton
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT button from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttButton
    )
