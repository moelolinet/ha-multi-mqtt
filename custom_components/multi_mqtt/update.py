"""Support for MQTT update entities in the Multi MQTT integration."""

from __future__ import annotations

import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components import update
from homeassistant.components.update import (
    DEVICE_CLASSES_SCHEMA,
    UpdateEntity,
    UpdateEntityFeature,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_DEVICE_CLASS, CONF_NAME, CONF_VALUE_TEMPLATE
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.dispatcher import (
    async_dispatcher_connect,
    async_dispatcher_send,
)
from homeassistant.helpers.entity_platform import AddEntitiesCallback, EntityPlatform
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.json import JSON_DECODE_EXCEPTIONS, json_loads

from .client import MessageData
from .config_schema import PAYLOAD_EMPTY_JSON, QOS_SCHEMA, register_platform_schema
from .const import (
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
    discovery_service_existing_entities,
    get_hub,
    make_discovery_schema,
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = update.DOMAIN
PARALLEL_UPDATES = 0

CONF_DISPLAY_PRECISION: Final = "display_precision"
CONF_LATEST_VERSION_TEMPLATE: Final = "latest_version_template"
CONF_LATEST_VERSION_TOPIC: Final = "latest_version_topic"
CONF_PAYLOAD_INSTALL: Final = "payload_install"
CONF_RELEASE_SUMMARY: Final = "release_summary"
CONF_RELEASE_URL: Final = "release_url"
CONF_TITLE: Final = "title"
CONF_ENTITY_PICTURE: Final = "entity_picture"
CONF_INSTALLED_VERSION: Final = "installed_version"
CONF_LATEST_VERSION: Final = "latest_version"
CONF_IN_PROGRESS: Final = "in_progress"
CONF_UPDATE_PERCENTAGE: Final = "update_percentage"

DEFAULT_NAME: Final = "MQTT Update"
DEFAULT_DISPLAY_PRECISION: Final = 0
DEFAULT_PAYLOAD_INSTALL: Final = "INSTALL"
DEFAULT_RETAIN: Final = False

#: The attribute names of a JSON state payload.
JSON_KEYS: Final = (
    CONF_INSTALLED_VERSION,
    CONF_LATEST_VERSION,
    CONF_TITLE,
    CONF_RELEASE_SUMMARY,
    CONF_RELEASE_URL,
    CONF_ENTITY_PICTURE,
    CONF_IN_PROGRESS,
    CONF_UPDATE_PERCENTAGE,
)

MQTT_UPDATE_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        update.ATTR_DISPLAY_PRECISION,
        update.ATTR_INSTALLED_VERSION,
        update.ATTR_IN_PROGRESS,
        update.ATTR_LATEST_VERSION,
        update.ATTR_RELEASE_SUMMARY,
        update.ATTR_RELEASE_URL,
        update.ATTR_TITLE,
        update.ATTR_UPDATE_PERCENTAGE,
    }
)

PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Required(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_QOS, default=0): QOS_SCHEMA,
        vol.Optional(CONF_ENCODING, default="utf-8"): cv.string,
        vol.Optional(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): cv.boolean,
        vol.Optional(CONF_PAYLOAD_INSTALL, default=DEFAULT_PAYLOAD_INSTALL): cv.string,
        vol.Optional(CONF_LATEST_VERSION_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_LATEST_VERSION_TEMPLATE): cv.template,
        vol.Optional(CONF_TITLE): cv.string,
        vol.Optional(CONF_RELEASE_SUMMARY): cv.string,
        vol.Optional(CONF_RELEASE_URL): cv.string,
        vol.Optional(CONF_ENTITY_PICTURE): cv.string,
        vol.Optional(CONF_DISPLAY_PRECISION, default=DEFAULT_DISPLAY_PRECISION): (
            cv.positive_int
        ),
        vol.Optional(CONF_DEVICE_CLASS): vol.Any(DEVICE_CLASSES_SCHEMA, None),
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)

#: The schema a JSON state payload is validated against.
MQTT_JSON_UPDATE_SCHEMA: Final = vol.Schema(
    {
        vol.Optional(CONF_INSTALLED_VERSION): cv.string,
        vol.Optional(CONF_LATEST_VERSION): cv.string,
        vol.Optional(CONF_TITLE): cv.string,
        vol.Optional(CONF_RELEASE_SUMMARY): cv.string,
        vol.Optional(CONF_RELEASE_URL): cv.url,
        vol.Optional(CONF_ENTITY_PICTURE): cv.url,
        vol.Optional(CONF_IN_PROGRESS): cv.boolean,
        vol.Optional(CONF_UPDATE_PERCENTAGE): vol.Any(vol.Range(min=0, max=100), None),
    }
)


class MqttUpdate(MultiMqttPlatformEntity, UpdateEntity):
    """Representation of an MQTT update entity that is updated through one hub."""

    _platform_domain = DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = update.ENTITY_ID_FORMAT
    _attributes_extra_blocked = MQTT_UPDATE_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the update entity."""
        self._value_template: MqttValueTemplate | None = None
        self._latest_version_template: MqttValueTemplate | None = None
        self._command_template: MqttCommandTemplate | None = None
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema validating the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the update entity from *config*."""
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._latest_version_template = MqttValueTemplate(
            config.get(CONF_LATEST_VERSION_TEMPLATE), entity=self
        )
        self._command_template = MqttCommandTemplate(
            config.get("command_template"), entity=self
        )
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_display_precision = int(
            config.get(CONF_DISPLAY_PRECISION, DEFAULT_DISPLAY_PRECISION)
        )
        self._attr_release_summary = config.get(CONF_RELEASE_SUMMARY)
        self._attr_release_url = config.get(CONF_RELEASE_URL)
        self._attr_title = config.get(CONF_TITLE)
        if (entity_picture := config.get(CONF_ENTITY_PICTURE)) is not None:
            self._attr_entity_picture = str(entity_picture)

    @property
    def entity_picture(self) -> str | None:
        """Return the picture of the update, the configured one takes precedence."""
        if self._attr_entity_picture is not None:
            return self._attr_entity_picture
        return super().entity_picture

    @property
    def supported_features(self) -> UpdateEntityFeature:
        """Return the features the configuration enables."""
        support = UpdateEntityFeature(UpdateEntityFeature.PROGRESS)
        if self._config.get(CONF_COMMAND_TOPIC) is not None:
            support |= UpdateEntityFeature.INSTALL
        if self._config.get(CONF_RELEASE_SUMMARY) is not None:
            support |= UpdateEntityFeature.RELEASE_NOTES
        if self._config.get(CONF_TITLE) is not None:
            support |= UpdateEntityFeature.TITLE
        return support

    @callback
    def _handle_state_message_received(self, msg: MessageData) -> None:
        """Update the state from one incoming state message."""
        payload = render_value_or_none(self._value_template, msg.payload)
        if not payload or payload == PAYLOAD_EMPTY_JSON:
            _LOGGER.debug(
                "Ignoring empty payload '%s' after rendering for topic %s",
                payload,
                msg.topic,
            )
            return
        json_payload: dict[str, Any] = {}
        try:
            rendered_json_payload = json_loads(payload)
            if isinstance(rendered_json_payload, dict):
                _LOGGER.debug(
                    "JSON payload detected after processing payload '%s' on topic %s",
                    rendered_json_payload,
                    msg.topic,
                )
                json_payload = MQTT_JSON_UPDATE_SCHEMA(  # type: ignore[assignment]
                    rendered_json_payload
                )
            else:
                _LOGGER.debug(
                    "Non-dictionary JSON payload detected after processing"
                    " payload '%s' on topic %s",
                    payload,
                    msg.topic,
                )
                json_payload = {CONF_INSTALLED_VERSION: str(payload)}
        except vol.MultipleInvalid as exc:
            _LOGGER.warning(
                "Schema violation after processing payload '%s' on topic '%s' for"
                " entity '%s': %s",
                payload,
                msg.topic,
                self.entity_id,
                exc,
            )
            return
        except JSON_DECODE_EXCEPTIONS:
            _LOGGER.debug(
                "No valid (JSON) payload detected after processing payload '%s' on"
                " topic '%s' for entity '%s'",
                payload,
                msg.topic,
                self.entity_id,
            )
            json_payload[CONF_INSTALLED_VERSION] = str(payload)

        if CONF_INSTALLED_VERSION in json_payload:
            self._attr_installed_version = json_payload[CONF_INSTALLED_VERSION]
        if CONF_LATEST_VERSION in json_payload:
            self._attr_latest_version = json_payload[CONF_LATEST_VERSION]
        if CONF_TITLE in json_payload:
            self._attr_title = json_payload[CONF_TITLE]
        if CONF_RELEASE_SUMMARY in json_payload:
            self._attr_release_summary = json_payload[CONF_RELEASE_SUMMARY]
        if CONF_RELEASE_URL in json_payload:
            self._attr_release_url = json_payload[CONF_RELEASE_URL]
        if CONF_ENTITY_PICTURE in json_payload:
            self._attr_entity_picture = json_payload[CONF_ENTITY_PICTURE]
        if CONF_UPDATE_PERCENTAGE in json_payload:
            self._attr_update_percentage = json_payload[CONF_UPDATE_PERCENTAGE]
            self._attr_in_progress = self._attr_update_percentage is not None
        if CONF_IN_PROGRESS in json_payload:
            self._attr_in_progress = json_payload[CONF_IN_PROGRESS]

    @callback
    def _handle_latest_version_received(self, msg: MessageData) -> None:
        """Handle one latest version announcement."""
        latest_version = render_value_or_none(
            self._latest_version_template, msg.payload
        )
        if isinstance(latest_version, str) and latest_version != "":
            self._attr_latest_version = latest_version

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state and latest version subscriptions."""
        self.add_subscription(
            CONF_STATE_TOPIC,
            self._handle_state_message_received,
            {
                "_attr_entity_picture",
                "_attr_in_progress",
                "_attr_installed_version",
                "_attr_latest_version",
                "_attr_title",
                "_attr_release_summary",
                "_attr_release_url",
                "_attr_update_percentage",
            },
        )
        self.add_subscription(
            CONF_LATEST_VERSION_TOPIC,
            self._handle_latest_version_received,
            {"_attr_latest_version"},
        )

    async def async_install(
        self, version: str | None, backup: bool, **kwargs: Any
    ) -> None:
        """Publish the install payload to the command topic."""
        payload = render_command_or_none(
            self._command_template,
            self._config[CONF_PAYLOAD_INSTALL],
            {"version": version, "backup": backup},
        )
        await self.async_publish_with_config(self._config[CONF_COMMAND_TOPIC], payload)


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
    """Set up the MQTT update platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttUpdate, MqttUpdate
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
    """Set up one MQTT update entity from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, DOMAIN, MqttUpdate, discovery_hash
    )
