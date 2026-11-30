"""Support for MQTT device trackers in the Multi MQTT integration.

Multi MQTT platform support: this module implements the ``device_tracker``
platform of the integration on top of the hub of one config entry.  It mirrors
the behaviour of the official MQTT ``device_tracker`` platform of Home Assistant
2025.1 without importing anything from ``homeassistant.components.mqtt``.

The official platform pushes every incoming message through the
``device_tracker.see`` service of the device tracker component, which registers a
scanner entity for the payload.  This platform instead keeps the location in the
entity itself and exposes it through :class:`TrackerEntity`; Home Assistant then
resolves the zone state from latitude/longitude exactly like ``async_see`` would,
and the device is registered from the ``device`` block of the configuration by
the shared entity base class.
"""

from __future__ import annotations

import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.device_tracker import DOMAIN as DEVICE_TRACKER_DOMAIN
from homeassistant.components.device_tracker import SourceType
from homeassistant.components.device_tracker.config_entry import TrackerEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_NAME,
    CONF_VALUE_TEMPLATE,
    STATE_HOME,
    STATE_NOT_HOME,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.json import json_loads

from .client import MessageData
from .config_schema import register_platform_schema
from .const import CONF_QOS, CONF_TOPIC
from .entity import (
    AVAILABILITY_KEYS,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    check_state_too_long,
    cv,
    make_discovery_schema,
    valid_qos_schema,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = DEVICE_TRACKER_DOMAIN
PARALLEL_UPDATES = 0

CONF_SOURCE_TYPE: Final = "source_type"
CONF_GPS_POINT_TEMPLATE: Final = "gps_point_template"
CONF_NUMBER_TEMPLATE: Final = "number_template"
CONF_TEXT_TEMPLATE: Final = "text_template"
CONF_ATTRIBUTES_TEMPLATE: Final = "attr_template"
CONF_PAYLOAD_HOME: Final = "payload_home"
CONF_PAYLOAD_NOT_HOME: Final = "payload_not_home"

DEFAULT_NAME: Final = "MQTT Device Tracker"
DEFAULT_SOURCE_TYPE: Final = SourceType.GPS
DEFAULT_PAYLOAD_HOME: Final = "home"
DEFAULT_PAYLOAD_NOT_HOME: Final = "not_home"

#: Attributes a ``attr_template`` payload may never override, because the
#: location of a tracker is derived from the payload itself.
TRACKER_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        "battery_level",
        "gps",
        "gps_accuracy",
        "lat",
        "location_accuracy",
        "location_name",
        "longitude",
        "lon",
        "latitude",
        "source_type",
    }
)

#: The state the subscriptions of this platform watch for changes.
_TRACKED_ATTRIBUTES: Final = frozenset(
    {
        "extra_state_attributes",
        "latitude",
        "location_accuracy",
        "location_name",
        "longitude",
        "available",
    }
)

_SOURCE_TYPE_KEYS: Final = {
    "gps": SourceType.GPS,
    "router": SourceType.ROUTER,
    "bluetooth": SourceType.BLUETOOTH,
    "bluetooth_le": SourceType.BLUETOOTH_LE,
}

_SOURCE_TYPE_SCHEMA = vol.Any(vol.Coerce(str), None)


def _coerce_source_type(value: Any) -> SourceType:
    """Return the configured source type as :class:`SourceType`.

    Anything the device tracker component does not know degrades to the default
    instead of raising, so a hub keeps working with a broker that publishes a
    newer (or a typo-ed) source type.
    """
    text = str(value).strip().lower()
    if text in _SOURCE_TYPE_KEYS:
        return _SOURCE_TYPE_KEYS[text]
    _LOGGER.warning(
        "Ignoring unknown MQTT device tracker source type %r, using %s",
        value,
        DEFAULT_SOURCE_TYPE.value,
    )
    return DEFAULT_SOURCE_TYPE


def _as_dict(rendered: Any) -> dict[str, Any] | None:
    """Return *rendered* (a JSON string, bytes or mapping) as a dictionary."""
    if isinstance(rendered, bytes):
        rendered = rendered.decode("utf-8", "replace")
    if isinstance(rendered, str):
        try:
            rendered = json_loads(rendered)
        except ValueError:
            return None
    if isinstance(rendered, dict):
        return {str(key): item for key, item in rendered.items()}
    return None


def _gps_from_dict(payload: dict[str, Any] | None) -> tuple[float, float, int] | None:
    """Return ``(lat, lon, accuracy)`` of *payload* or ``None``."""
    if not payload:
        return None
    latitude, longitude = payload.get("lat"), payload.get("lon")
    if latitude is None or longitude is None:
        return None
    try:
        lat = float(latitude)
        lon = float(longitude)
    except (TypeError, ValueError):
        return None
    accuracy = payload.get("gps_accuracy", payload.get("accuracy", 0))
    try:
        acc = int(accuracy)
    except (TypeError, ValueError):
        acc = 0
    return lat, lon, acc


PLATFORM_SCHEMA_MODERN = vol.Schema(
    {
        vol.Required(CONF_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_GPS_POINT_TEMPLATE): cv.template,
        vol.Optional(CONF_NUMBER_TEMPLATE): cv.template,
        vol.Optional(CONF_TEXT_TEMPLATE): cv.template,
        vol.Optional(CONF_ATTRIBUTES_TEMPLATE): cv.template,
        vol.Optional(CONF_SOURCE_TYPE, default=DEFAULT_SOURCE_TYPE): vol.Any(
            _SOURCE_TYPE_SCHEMA,
            vol.In([SourceType.GPS.value, SourceType.ROUTER.value]),
        ),
        vol.Optional(CONF_PAYLOAD_HOME, default=DEFAULT_PAYLOAD_HOME): cv.string,
        vol.Optional(
            CONF_PAYLOAD_NOT_HOME, default=DEFAULT_PAYLOAD_NOT_HOME
        ): cv.string,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_QOS, default=0): valid_qos_schema,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttDeviceTracker(MultiMqttPlatformEntity, TrackerEntity):
    """Representation of a device tracker that is updated by MQTT."""

    _platform_domain = DEVICE_TRACKER_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = DEVICE_TRACKER_DOMAIN + ".{}"
    _attributes_extra_blocked = TRACKER_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the device tracker."""
        self._value_template: MqttValueTemplate | None = None
        self._gps_point_template: MqttValueTemplate | None = None
        self._number_template: MqttValueTemplate | None = None
        self._text_template: MqttValueTemplate | None = None
        self._attributes_template: MqttValueTemplate | None = None
        self._payload_home: str = DEFAULT_PAYLOAD_HOME
        self._payload_not_home: str = DEFAULT_PAYLOAD_NOT_HOME
        self._source_type: SourceType = DEFAULT_SOURCE_TYPE
        self._location: str | None = None
        self._latitude: float | None = None
        self._longitude: float | None = None
        self._accuracy: int = 0
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _availability_setup_from_config(self, config: ConfigType) -> None:
        """Ignore the payload keys of the tracker when reading availability.

        ``payload_home``/``payload_not_home`` describe the location, not the
        availability, so (like the official platform) only an explicit
        ``availability_topic``/``availability`` block may make the entity
        unavailable.
        """
        ignored = {CONF_PAYLOAD_HOME, CONF_PAYLOAD_NOT_HOME, *AVAILABILITY_KEYS}
        super()._availability_setup_from_config(
            {key: value for key, value in config.items() if key not in ignored}
        )

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the device tracker from *config*."""
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._gps_point_template = MqttValueTemplate(
            config.get(CONF_GPS_POINT_TEMPLATE), entity=self
        )
        self._number_template = MqttValueTemplate(
            config.get(CONF_NUMBER_TEMPLATE), entity=self
        )
        self._text_template = MqttValueTemplate(
            config.get(CONF_TEXT_TEMPLATE), entity=self
        )
        self._attributes_template = MqttValueTemplate(
            config.get(CONF_ATTRIBUTES_TEMPLATE), entity=self
        )
        self._payload_home = str(config.get(CONF_PAYLOAD_HOME, DEFAULT_PAYLOAD_HOME))
        self._payload_not_home = str(
            config.get(CONF_PAYLOAD_NOT_HOME, DEFAULT_PAYLOAD_NOT_HOME)
        )
        self._source_type = _coerce_source_type(
            config.get(CONF_SOURCE_TYPE, DEFAULT_SOURCE_TYPE)
        )
        self._attr_source_type = self._source_type
        self._attr_location_accuracy = self._accuracy

    # ------------------------------------------------------------------
    # TrackerEntity interface
    # ------------------------------------------------------------------
    @property
    def source_type(self) -> SourceType:
        """Return the source type of the tracked device."""
        return self._source_type

    @property
    def latitude(self) -> float | None:
        """Return the latitude reported by the device."""
        return self._latitude

    @property
    def longitude(self) -> float | None:
        """Return the longitude reported by the device."""
        return self._longitude

    @property
    def location_accuracy(self) -> int:
        """Return the radius of the reported location in meters."""
        return self._accuracy

    @property
    def location_name(self) -> str | None:
        """Return an explicit location name which overrides the zone lookup."""
        return self._location

    # ------------------------------------------------------------------
    # message handling
    # ------------------------------------------------------------------
    @callback
    def _message_received(self, msg: MessageData) -> None:
        """Handle one message received on the (single) topic of the tracker."""
        if msg.payload is None:
            return
        rendered = self._value_template.async_render_with_possible_json_value(
            msg.payload, None
        )
        if rendered is None:
            return
        if isinstance(rendered, bytes):
            rendered = rendered.decode("utf-8", "replace")
        self._update_attributes(rendered)
        if rendered == self._payload_home:
            self._set_location(STATE_HOME)
            return
        if rendered == self._payload_not_home:
            self._set_location(STATE_NOT_HOME)
            return
        if self._source_type is SourceType.GPS:
            gps = _gps_from_dict(_as_dict(rendered))
            if gps is not None:
                self._attr_location_accuracy = self._accuracy = gps[2]
                self._set_position(gps[0], gps[1])
                return
            if (gps_text := self._render(self._gps_point_template, rendered)) and (
                gps_point := _gps_from_dict(_as_dict(gps_text))
            ):
                self._attr_location_accuracy = self._accuracy = gps_point[2]
                self._set_position(gps_point[0], gps_point[1])
                return
        if (number := self._render(self._number_template, rendered)) is not None:
            self._set_location(number)
            return
        if (text := self._render(self._text_template, rendered)) is not None:
            self._set_location(text)
            return
        if self._source_type is SourceType.GPS:
            # Neither a GPS point nor a location name: keep the last fix.
            _LOGGER.debug(
                "Ignoring payload without a location for %s: %s",
                self.entity_id,
                rendered,
            )
            return
        text = str(rendered).strip()
        if not text:
            return
        if check_state_too_long(_LOGGER, text, self.entity_id, msg):
            return
        self._set_location(text)

    @staticmethod
    def _render(template_object: MqttValueTemplate | None, rendered: Any) -> str | None:
        """Return the non empty result of one optional value template."""
        if template_object is None:
            return None
        value = template_object.async_render_with_possible_json_value(rendered, None)
        if value is None or not str(value).strip():
            return None
        return str(value).strip()

    @callback
    def _update_attributes(self, rendered: Any) -> None:
        """Merge the ``attr_template`` payload into the extra state attributes."""
        if self._attributes_template is None:
            return
        attributes = self._attributes_template.async_render_with_possible_json_value(
            rendered, None
        )
        if attributes is None:
            return
        if not (parsed := _as_dict(attributes)):
            _LOGGER.warning(
                "The attribute template of %s did not return a dictionary: %s",
                self.entity_id,
                attributes,
            )
            return
        merged = {
            key: value
            for key, value in self._attr_extra_state_attributes.items()
            if key not in TRACKER_ATTRIBUTES_BLOCKED
        }
        for key, value in parsed.items():
            if key in TRACKER_ATTRIBUTES_BLOCKED:
                continue
            merged[key] = value
        self._attr_extra_state_attributes = merged

    @callback
    def _set_position(self, latitude: float, longitude: float) -> None:
        """Remember a GPS position and drop an explicit location name."""
        self._attr_latitude = self._latitude = latitude
        self._attr_longitude = self._longitude = longitude
        self._attr_location_name = self._location = None

    @callback
    def _set_location(self, location_name: str) -> None:
        """Remember an explicit location name and drop the GPS position."""
        self._attr_location_name = self._location = location_name
        self._attr_latitude = self._latitude = None
        self._attr_longitude = self._longitude = None
        self._attr_location_accuracy = self._accuracy = 0

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the topic subscription of this tracker."""
        self.add_subscription(
            CONF_TOPIC,
            self._message_received,
            set(_TRACKED_ATTRIBUTES),
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT device tracker platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttDeviceTracker, MqttDeviceTracker
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT device tracker from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttDeviceTracker
    )
