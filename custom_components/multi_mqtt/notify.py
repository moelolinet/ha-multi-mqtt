"""Support for MQTT notifications in the Multi MQTT integration.

Multi MQTT platform support: this module implements the ``notify`` platform of
the integration on top of the hub of one config entry.  It mirrors the behaviour
of the official MQTT ``notify`` platform of Home Assistant 2025.1: every
configuration block creates a :class:`~homeassistant.components.notify.NotifyEntity`
that publishes its rendered payload to a command topic.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.notify import (
    ATTR_TITLE_DEFAULT,
    NotifyEntity,
    NotifyEntityFeature,
)
from homeassistant.components.notify import (
    DOMAIN as NOTIFY_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_NAME
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.template import Template
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .config_schema import register_platform_schema
from .const import CONF_COMMAND_TOPIC, CONF_PAYLOAD, CONF_QOS, CONF_RETAIN
from .entity import (
    MqttCommandTemplate,
    MqttValueTemplateError,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    cv,
    make_discovery_schema,
    render_command_or_none,
    valid_publish_topic,
    valid_qos_schema,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = NOTIFY_DOMAIN
PARALLEL_UPDATES = 0

DEFAULT_NAME: Final = "MQTT Notify"

#: The payload template the official platform falls back to.  It sends the bare
#: message and only wraps message and title into a JSON object when a title is
#: part of the notification.
DEFAULT_PAYLOAD_TEMPLATE: Final = (
    "{%- if title is not none -%}"
    "{{ json.dumps({'message': message, 'title': title}) }}"
    "{%- else -%} "
    "{{ message }}"
    "{%- endif -%}"
)

PLATFORM_SCHEMA_MODERN = vol.Schema(
    {
        vol.Required(CONF_NAME): cv.string,
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_QOS, default=0): valid_qos_schema,
        vol.Optional(CONF_RETAIN, default=False): cv.boolean,
        vol.Optional(CONF_PAYLOAD): cv.template,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


def _default_payload_template(hass: HomeAssistant | None) -> Template:
    """Return the compiled fallback payload template for this platform."""
    template = Template(DEFAULT_PAYLOAD_TEMPLATE, hass)
    template.ensure_valid()
    return template


class MqttNotify(MultiMqttPlatformEntity, NotifyEntity):
    """A notification target that publishes to the command topic of one hub."""

    _platform_domain = NOTIFY_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = NOTIFY_DOMAIN + ".{}"

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the notify entity."""
        self._command_template: MqttCommandTemplate | None = None
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the notify entity from *config*."""
        payload_template = config.get(CONF_PAYLOAD)
        if payload_template is None:
            # ``_setup_from_config`` also runs for discovery payloads, where no
            # hass bound template was created by the schema validation yet.
            payload_template = _default_payload_template(self.hass)
        self._command_template = MqttCommandTemplate(payload_template, entity=self)
        # A notify entity has no state that is reported back by the broker; it
        # only publishes, so it subscribes to the availability and attribute
        # topics the base class handles and to nothing of its own.
        # ``TITLE`` promises a title aware payload, which the fallback template
        # of the platform is; a user supplied template has to mention it itself.
        supports_title = config.get(CONF_PAYLOAD) is None or "title" in str(
            getattr(payload_template, "template", payload_template)
        )
        self._attr_supported_features = (
            NotifyEntityFeature.TITLE if supports_title else NotifyEntityFeature(0)
        )

    def _prepare_subscribe_topics(self) -> None:
        """Register no topic of its own; a notify target only publishes."""

    async def async_send_message(self, message: str, title: str | None = None) -> None:
        """Publish one notification message to the command topic."""
        variables: dict[str, Any] = {
            "message": message,
            "title": title if title is not None else ATTR_TITLE_DEFAULT,
            "target": None,
        }
        try:
            rendered = render_command_or_none(
                self._command_template, message, variables
            )
        except MqttValueTemplateError as err:
            _LOGGER.warning("%s", err)
            return
        if rendered is None:
            rendered = message
        if not isinstance(rendered, str):
            rendered = json.dumps(rendered)
        await self.hub.async_publish(
            str(self._config[CONF_COMMAND_TOPIC]),
            rendered,
            qos=int(self._config.get(CONF_QOS, 0)),
            retain=bool(self._config.get(CONF_RETAIN, False)),
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT notify platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttNotify, MqttNotify
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT notify entity from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttNotify
    )
