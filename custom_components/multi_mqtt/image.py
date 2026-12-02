"""Support for MQTT images in the Multi MQTT integration."""

from __future__ import annotations

import binascii
import logging
from base64 import b64decode
from typing import TYPE_CHECKING, Any, Final

import httpx
import voluptuous as vol
from homeassistant.components import image
from homeassistant.components.image import DEFAULT_CONTENT_TYPE, ImageEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_NAME
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.dispatcher import (
    async_dispatcher_connect,
    async_dispatcher_send,
)
from homeassistant.helpers.entity_platform import AddEntitiesCallback, EntityPlatform
from homeassistant.helpers.httpx_client import get_async_client
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util import dt as dt_util

from .client import MessageData
from .config_schema import QOS_SCHEMA, register_platform_schema
from .const import (
    CONF_ENCODING,
    CONF_ENTITY_PICTURE,
    CONF_QOS,
    SIGNAL_DISCOVERY_UPDATE,
)
from .entity import (
    MqttValueTemplate,
    MqttValueTemplateError,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    discovery_service_existing_entities,
    get_hub,
    make_discovery_schema,
    render_value_or_none,
    valid_subscribe_topic,
    write_state_request,
)
from .msg_data import payload_bytes

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = image.DOMAIN
PARALLEL_UPDATES = 0

CONF_CONTENT_TYPE: Final = "content_type"
CONF_IMAGE_ENCODING: Final = "image_encoding"
CONF_IMAGE_TOPIC: Final = "image_topic"
CONF_URL_TEMPLATE: Final = "url_template"
CONF_URL_TOPIC: Final = "url_topic"

#: Images larger than this are rejected: an entity state carrying a multi
#: megabyte payload makes neither the recorder nor the frontend happy.
MAX_DATA_IMAGE_SIZE: Final = 10485760  # 10 MB

#: The only accepted value of ``image_encoding`` -- base64 encoded payloads.
IMAGE_ENCODING_B64: Final = "b64"

DEFAULT_NAME: Final = "MQTT Image"

MQTT_IMAGE_ATTRIBUTES_BLOCKED: Final = frozenset({"content_type"})


def validate_topic_required(config: ConfigType) -> ConfigType:
    """Ensure *config* configures exactly one of the two image sources.

    ``image_topic`` and ``url_topic`` are mutually exclusive (a ``vol.Exclusive``
    pair), so "at least one of them" is equivalent to "exactly one of them".
    """
    if CONF_IMAGE_TOPIC not in config and CONF_URL_TOPIC not in config:
        raise vol.Invalid("Expected one of [`image_topic`, `url_topic`], got none")
    if CONF_CONTENT_TYPE in config and CONF_URL_TOPIC in config:
        raise vol.Invalid(
            "Option `content_type` can not be used together with `url_topic`"
        )
    return config


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Exclusive(CONF_IMAGE_TOPIC, "image_topic"): valid_subscribe_topic,
        vol.Exclusive(CONF_URL_TOPIC, "image_topic"): valid_subscribe_topic,
        vol.Optional(CONF_IMAGE_ENCODING): vol.All(
            cv.string, vol.In([IMAGE_ENCODING_B64])
        ),
        vol.Optional(CONF_CONTENT_TYPE): cv.string,
        vol.Optional(CONF_URL_TEMPLATE): cv.template,
        vol.Optional(CONF_ENTITY_PICTURE): cv.string,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_QOS, default=0): QOS_SCHEMA,
        vol.Optional(CONF_ENCODING, default="utf-8"): cv.string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_topic_required
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttImage(MultiMqttPlatformEntity, ImageEntity):
    """Representation of an MQTT image that is updated through one hub."""

    _platform_domain = DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = image.ENTITY_ID_FORMAT
    _attributes_extra_blocked = MQTT_IMAGE_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the image."""
        self._client: httpx.AsyncClient = get_async_client(hass)
        self._url_template: MqttValueTemplate | None = None
        self._last_image: bytes | None = None
        ImageEntity.__init__(self, hass)
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema validating the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the image from *config*."""
        self._url_template = MqttValueTemplate(
            config.get(CONF_URL_TEMPLATE), entity=self
        )
        if CONF_IMAGE_TOPIC in config:
            self._attr_content_type = config.get(
                CONF_CONTENT_TYPE, DEFAULT_CONTENT_TYPE
            )
        if CONF_URL_TOPIC in config:
            self._attr_image_url = None

    @callback
    def _image_data_received(self, msg: MessageData) -> None:
        """Handle one image payload received on ``image_topic``."""
        raw = payload_bytes(msg)
        size = 0 if raw is None else len(raw)
        try:
            if size > MAX_DATA_IMAGE_SIZE:
                _LOGGER.error(
                    "Image received at topic %s is too large (%s bytes, max %s)",
                    msg.topic,
                    size,
                    MAX_DATA_IMAGE_SIZE,
                )
                self._last_image = None
            elif CONF_IMAGE_ENCODING in self._config:
                # A message without a payload names no image at all; the base64
                # of nothing is an empty body, which the platform rejects below.
                self._last_image = b64decode(raw or b"")
            else:
                if TYPE_CHECKING:
                    assert isinstance(raw, bytes)
                self._last_image = raw
        except (binascii.Error, ValueError, AssertionError):
            _LOGGER.exception(
                "Error processing image data received at topic %s", msg.topic
            )
            self._last_image = None
        self._attr_image_last_updated = dt_util.utcnow()
        write_state_request(self)

    @callback
    def _image_from_url_request_received(self, msg: MessageData) -> None:
        """Handle one image URL received on ``url_topic``."""
        try:
            rendered = render_value_or_none(self._url_template, msg.payload)
            self._attr_image_url = cv.url(str(rendered))
            # Only a rendered template that is a usable URL refreshes the image;
            # an invalid URL keeps the previous image and its timestamp.
            self._attr_image_last_updated = dt_util.utcnow()
            self._cached_image = None
        except MqttValueTemplateError as err:
            _LOGGER.warning("%s", err)
            return
        except vol.Invalid:
            _LOGGER.exception(
                "Invalid image URL '%s' received at topic %s", msg.payload, msg.topic
            )
            return
        self._cached_image = None
        write_state_request(self)

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the image and the URL subscription."""
        self.add_subscription(
            CONF_IMAGE_TOPIC, self._image_data_received, None, disable_encoding=True
        )
        self.add_subscription(
            CONF_URL_TOPIC, self._image_from_url_request_received, None
        )

    async def async_image(self) -> bytes | None:
        """Return the image bytes, downloading the URL when one is configured."""
        if CONF_IMAGE_TOPIC in self._config:
            return self._last_image
        return await super().async_image()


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
    """Set up the MQTT image platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttImage, MqttImage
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
    """Set up one MQTT image from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, DOMAIN, MqttImage, discovery_hash
    )
