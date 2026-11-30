"""Support for MQTT cameras in the Multi MQTT integration.

Multi MQTT platform support: this module implements the ``camera`` platform of
the integration on top of the hub of one config entry.  It mirrors the behaviour
of the official MQTT ``camera`` platform of Home Assistant 2025.1: the topic
carries a JSON payload with an ``image_url`` key and the picture is downloaded
with the shared HTTP client whenever Home Assistant asks for an image.
"""

from __future__ import annotations

import logging
from typing import Any, Final

import httpx
import voluptuous as vol
from homeassistant.components import camera
from homeassistant.components.camera import Camera, Image
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_NAME
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.httpx_client import get_async_client
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.json import json_loads

from .client import MessageData
from .config_schema import register_platform_schema
from .const import CONF_QOS, CONF_TOPIC
from .entity import (
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    cv,
    make_discovery_schema,
    valid_qos_schema,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = camera.DOMAIN
PARALLEL_UPDATES = 0

CONF_ENCODING: Final = "encoding"

DEFAULT_NAME: Final = "MQTT Camera"
#: The camera platform of the official integration only accepts an empty string
#: here because the payload of the topic is JSON and therefore always UTF-8.
DEFAULT_ENCODING: Final = ""
DEFAULT_CONTENT_TYPE: Final = "image/jpeg"

#: Pictures larger than this are rejected, like the MQTT image platform does.
MAX_IMAGE_SIZE: Final = 10485760  # 10 MB

CAMERA_ATTRIBUTES_BLOCKED: Final = frozenset({"content_type"})

ENCODING_SCHEMA = vol.All(cv.string, vol.In([""]))

PLATFORM_SCHEMA_MODERN = vol.Schema(
    {
        vol.Required(CONF_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_ENCODING, default=DEFAULT_ENCODING): ENCODING_SCHEMA,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_QOS, default=0): valid_qos_schema,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class CameraImageError(HomeAssistantError):
    """Raised when the picture of an MQTT camera cannot be downloaded."""


class CameraNotReadyError(HomeAssistantError):
    """Raised when an MQTT camera has not received a picture location yet."""


class MqttCamera(MultiMqttPlatformEntity, Camera):
    """A camera whose picture is advertised as a JSON payload on MQTT."""

    _platform_domain = camera.DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = camera.ENTITY_ID_FORMAT
    _attributes_extra_blocked = CAMERA_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the camera."""
        self._client: httpx.AsyncClient = get_async_client(hass)
        self._image_url: str | None = None
        # ``Camera.__init__`` takes no arguments and owns the access token and
        # the stream bookkeeping of the entity; it has to run before the Multi
        # MQTT base initialiser because the latter renders the entity name.
        Camera.__init__(self)
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the camera from *config*."""
        self.content_type = DEFAULT_CONTENT_TYPE
        self._attr_frame_interval = camera.MIN_STREAM_INTERVAL

    @callback
    def _message_received(self, msg: MessageData) -> None:
        """Handle one JSON payload advertising the location of the picture."""
        payload = msg.payload
        if payload is None:
            return
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8", "replace")
        try:
            parsed: Any = json_loads(payload)
        except ValueError:
            _LOGGER.warning(
                "Camera %s received a payload that is not JSON at topic %s: %s",
                self.entity_id,
                msg.topic,
                payload,
            )
            return
        if not isinstance(parsed, dict):
            _LOGGER.warning(
                "Camera %s received a payload that is not a JSON object: %s",
                self.entity_id,
                payload,
            )
            return
        if not (image_url := parsed.get("image_url")):
            _LOGGER.warning(
                "Camera %s received a payload without an 'image_url' key: %s",
                self.entity_id,
                payload,
            )
            return
        try:
            url = cv.url(str(image_url))
        except vol.Invalid:
            _LOGGER.warning(
                "Camera %s received an invalid image URL: %s",
                self.entity_id,
                image_url,
            )
            return
        self._image_url = url
        self._attr_extra_state_attributes = {
            **self._attr_extra_state_attributes,
            "image_url": url,
        }

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the topic subscription of this camera."""
        self.add_subscription(
            CONF_TOPIC,
            self._message_received,
            {"extra_state_attributes", "available"},
        )

    async def async_handle_image(self) -> Image:
        """Download and return the picture referenced by the last payload."""
        if not self._image_url:
            msg = f"{self.entity_id} has not received a camera image yet"
            raise CameraNotReadyError(msg)
        try:
            response = await self._client.get(self._image_url)
            response.raise_for_status()
        except httpx.HTTPError as err:
            msg = f"Error fetching camera image from {self._image_url}: {err}"
            raise CameraImageError(msg) from err
        content = response.content
        if len(content) > MAX_IMAGE_SIZE:
            msg = f"Camera image from {self._image_url} exceeds {MAX_IMAGE_SIZE} bytes"
            raise CameraImageError(msg)
        content_type = response.headers.get("Content-Type", self.content_type)
        return Image(content_type.split(";")[0].strip() or self.content_type, content)

    async def async_camera_image(
        self, width: int | None = None, height: int | None = None
    ) -> bytes | None:
        """Return the latest picture of the camera."""
        try:
            image = await self.async_handle_image()
        except CameraImageError as err:
            _LOGGER.debug("%s", err)
            return None
        return image.content

    async def stream_source(self) -> str | None:
        """Return the source of the stream; this platform does not provide one."""
        return None


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT camera platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttCamera, MqttCamera
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT camera from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttCamera
    )
