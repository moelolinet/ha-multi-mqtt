"""Support for MQTT valves in the Multi MQTT integration.

Multi MQTT platform support: this module implements the ``valve`` platform of
the integration on top of the hub of one config entry.  It mirrors the behaviour
of the official MQTT ``valve`` platform of Home Assistant 2025.1 without
importing anything from ``homeassistant.components.mqtt``.
"""

from __future__ import annotations

import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.valve import (
    DOMAIN as VALVE_DOMAIN,
)
from homeassistant.components.valve import (
    ValveDeviceClass,
    ValveEntity,
    ValveEntityFeature,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_DEVICE_CLASS,
    CONF_NAME,
    CONF_OPTIMISTIC,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import register_platform_schema
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
)
from .entity import (
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    cv,
    make_discovery_schema,
    payload_to_int,
    render_command_or_none,
    render_value_or_none,
    valid_publish_topic,
    valid_qos_schema,
    valid_subscribe_topic,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = VALVE_DOMAIN
PARALLEL_UPDATES = 0

CONF_POSITION_TOPIC: Final = "position_topic"
CONF_SET_POSITION_TOPIC: Final = "set_position_topic"
CONF_SET_POSITION_TEMPLATE: Final = "set_position_template"
CONF_POSITION_OPEN: Final = "position_open"
CONF_POSITION_CLOSED: Final = "position_closed"
CONF_PAYLOAD_OPEN: Final = "payload_open"
CONF_PAYLOAD_CLOSE: Final = "payload_close"
CONF_PAYLOAD_STOP: Final = "payload_stop"
CONF_STATE_OPEN: Final = "state_open"
CONF_STATE_CLOSED: Final = "state_closed"
CONF_STATE_OPENING: Final = "state_opening"
CONF_STATE_CLOSING: Final = "state_closing"

DEFAULT_NAME: Final = "MQTT Valve"
DEFAULT_PAYLOAD_OPEN: Final = "OPEN"
DEFAULT_PAYLOAD_CLOSE: Final = "CLOSE"
DEFAULT_PAYLOAD_STOP: Final = "STOP"
DEFAULT_POSITION_CLOSED: Final = 0
DEFAULT_POSITION_OPEN: Final = 100
DEFAULT_STATE_OPENED: Final = "open"
DEFAULT_STATE_CLOSED: Final = "closed"
DEFAULT_STATE_OPENING: Final = "opening"
DEFAULT_STATE_CLOSING: Final = "closing"

VALVE_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        "current_position",
        "max_position",
        "min_position",
        "supported_features",
        "device_class",
    }
)

_DEVICE_CLASS_SCHEMA = vol.Any(
    vol.All(vol.Coerce(str), vol.Coerce(ValveDeviceClass)), None
)


def validate_valve_config(config: ConfigType) -> ConfigType:
    """Validate the valve specific options of *config*.

    Mirrors the checks of the official platform: the two position limits have to
    describe an actual range and ``set_position_template`` is only useful
    together with ``set_position_topic``.
    """
    if config.get(CONF_POSITION_CLOSED, DEFAULT_POSITION_CLOSED) >= config.get(
        CONF_POSITION_OPEN, DEFAULT_POSITION_OPEN
    ):
        msg = "'position_open' must be > 'position_closed'"
        raise vol.Invalid(msg)
    if CONF_SET_POSITION_TEMPLATE in config and CONF_SET_POSITION_TOPIC not in config:
        msg = "'set_position_template' can only be used with 'set_position_topic'"
        raise vol.Invalid(msg)
    return config


PLATFORM_SCHEMA_MODERN = vol.Schema(
    {
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_POSITION_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_SET_POSITION_TOPIC): valid_publish_topic,
        vol.Optional(CONF_SET_POSITION_TEMPLATE): cv.template,
        vol.Optional(CONF_POSITION_CLOSED, default=DEFAULT_POSITION_CLOSED): int,
        vol.Optional(CONF_POSITION_OPEN, default=DEFAULT_POSITION_OPEN): int,
        vol.Optional(CONF_PAYLOAD_OPEN, default=DEFAULT_PAYLOAD_OPEN): cv.string,
        vol.Optional(CONF_PAYLOAD_CLOSE, default=DEFAULT_PAYLOAD_CLOSE): cv.string,
        vol.Optional(CONF_PAYLOAD_STOP, default=DEFAULT_PAYLOAD_STOP): vol.Any(
            cv.string, None
        ),
        vol.Optional(CONF_STATE_OPENING, default=DEFAULT_STATE_OPENING): cv.string,
        vol.Optional(CONF_STATE_CLOSING, default=DEFAULT_STATE_CLOSING): cv.string,
        vol.Optional(CONF_STATE_OPEN, default=DEFAULT_STATE_OPENED): cv.string,
        vol.Optional(CONF_STATE_CLOSED, default=DEFAULT_STATE_CLOSED): cv.string,
        vol.Optional(CONF_DEVICE_CLASS): _DEVICE_CLASS_SCHEMA,
        vol.Optional(CONF_OPTIMISTIC, default=False): cv.boolean,
        vol.Optional(CONF_RETAIN, default=False): cv.boolean,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_QOS, default=0): valid_qos_schema,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_valve_config
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttValve(MultiMqttPlatformEntity, RestoreEntity, ValveEntity):
    """Representation of a valve that is updated by MQTT."""

    _platform_domain = VALVE_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = VALVE_DOMAIN + ".{}"
    _attributes_extra_blocked = VALVE_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the valve."""
        self._command_template: MqttCommandTemplate | None = None
        self._position_template: MqttCommandTemplate | None = None
        self._value_template: MqttValueTemplate | None = None
        self._optimistic: bool = False
        self._position_open: int = DEFAULT_POSITION_OPEN
        self._position_closed: int = DEFAULT_POSITION_CLOSED
        self._payload_open: str = DEFAULT_PAYLOAD_OPEN
        self._payload_close: str = DEFAULT_PAYLOAD_CLOSE
        self._payload_stop: str | None = DEFAULT_PAYLOAD_STOP
        self._state_open: str = DEFAULT_STATE_OPENED
        self._state_closed: str = DEFAULT_STATE_CLOSED
        self._state_opening: str = DEFAULT_STATE_OPENING
        self._state_closing: str = DEFAULT_STATE_CLOSING
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the valve from *config*."""
        report_position = config.get(CONF_POSITION_TOPIC) is not None
        set_position = config.get(CONF_SET_POSITION_TOPIC) is not None
        self._optimistic = bool(config.get(CONF_OPTIMISTIC, False)) or not (
            report_position or set_position
        )
        self._position_open = int(config.get(CONF_POSITION_OPEN, DEFAULT_POSITION_OPEN))
        self._position_closed = int(
            config.get(CONF_POSITION_CLOSED, DEFAULT_POSITION_CLOSED)
        )
        self._payload_open = str(config.get(CONF_PAYLOAD_OPEN, DEFAULT_PAYLOAD_OPEN))
        self._payload_close = str(config.get(CONF_PAYLOAD_CLOSE, DEFAULT_PAYLOAD_CLOSE))
        payload_stop = config.get(CONF_PAYLOAD_STOP, DEFAULT_PAYLOAD_STOP)
        self._payload_stop = None if payload_stop is None else str(payload_stop)
        self._state_open = str(config.get(CONF_STATE_OPEN, DEFAULT_STATE_OPENED))
        self._state_closed = str(config.get(CONF_STATE_CLOSED, DEFAULT_STATE_CLOSED))
        self._state_opening = str(config.get(CONF_STATE_OPENING, DEFAULT_STATE_OPENING))
        self._state_closing = str(config.get(CONF_STATE_CLOSING, DEFAULT_STATE_CLOSING))
        self._value_template = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        self._position_template = MqttCommandTemplate(
            config.get(CONF_SET_POSITION_TEMPLATE), entity=self
        )

        supported = ValveEntityFeature(0)
        if config.get(CONF_STATE_TOPIC) is not None:
            supported |= ValveEntityFeature.OPEN | ValveEntityFeature.CLOSE
        if report_position:
            supported |= ValveEntityFeature.SET_POSITION
        if set_position:
            supported |= ValveEntityFeature.OPEN | ValveEntityFeature.CLOSE
            if not report_position:
                supported |= ValveEntityFeature.SET_POSITION
        if self._payload_stop is not None:
            supported |= ValveEntityFeature.STOP
        self._attr_supported_features = supported
        self._attr_device_class = config.get(CONF_DEVICE_CLASS)
        self._attr_reports_position = not self._optimistic
        if self._attr_supported_features & ValveEntityFeature.SET_POSITION:
            self._attr_min_position = self._position_closed
            self._attr_max_position = self._position_open

    # ------------------------------------------------------------------
    # state handling
    # ------------------------------------------------------------------
    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the open/close state from the ``state_topic`` payload."""
        rendered = render_value_or_none(self._value_template, msg.payload, None)
        if rendered is None:
            return
        value = "" if isinstance(rendered, bytes) else str(rendered).strip()
        if value == self._state_open:
            self._attr_is_closed = False
            self._attr_is_opening = False
            self._attr_is_closing = False
        elif value == self._state_closed:
            self._attr_is_closed = True
            self._attr_is_opening = False
            self._attr_is_closing = False
        elif value == self._state_opening:
            self._attr_is_opening = True
            self._attr_is_closing = False
        elif value == self._state_closing:
            self._attr_is_closing = True
            self._attr_is_opening = False
        else:
            _LOGGER.debug(
                "Valve %s received an unexpected state: %s", self.entity_id, value
            )

    @callback
    def _position_message_received(self, msg: MessageData) -> None:
        """Update the reported position from the ``position_topic`` payload."""
        position = payload_to_int(msg.payload)
        if position < self._position_closed or position > self._position_open:
            _LOGGER.error(
                "Valve at topic %s reports %s%% which is outside the supported"
                " range of %s%% - %s%%, ignoring",
                msg.topic,
                position,
                self._position_closed,
                self._position_open,
            )
            return
        self._attr_current_valve_position = position
        if self._attr_supported_features & (
            ValveEntityFeature.OPEN | ValveEntityFeature.CLOSE
        ):
            self._attr_is_opening = self._attr_is_closing = False
            self._attr_is_closed = position <= self._position_closed
        if (
            self._attr_supported_features & ValveEntityFeature.STOP
            and not self._optimistic
        ):
            # A reported position is only meaningful when it changed; a valve
            # that keeps reporting the same value is neither opening nor closing
            self._attr_is_opening = False
            self._attr_is_closing = False

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state and position subscriptions."""
        tracked = {
            "current_valve_position",
            "is_closed",
            "is_opening",
            "is_closing",
            "available",
        }
        self.add_subscription(
            CONF_STATE_TOPIC, self._state_message_received, set(tracked)
        )
        self.add_subscription(
            CONF_POSITION_TOPIC, self._position_message_received, set(tracked)
        )

    async def async_added_to_hass(self) -> None:
        """Restore the last position and closed flag when in optimistic mode."""
        await super().async_added_to_hass()
        if not (self._attr_supported_features & ValveEntityFeature.SET_POSITION):
            return
        if not self._optimistic:
            return
        last_state = await self.async_get_last_state()
        if last_state is None:
            return
        position = last_state.attributes.get("current_position")
        try:
            self._attr_current_valve_position = int(position)
        except (TypeError, ValueError):
            self._attr_current_valve_position = None

    # ------------------------------------------------------------------
    # commands
    # ------------------------------------------------------------------
    async def _async_publish(self, payload: Any) -> None:
        """Publish one rendered command payload to the command topic."""
        topic: str = self._config[CONF_COMMAND_TOPIC]
        rendered = render_command_or_none(self._command_template, payload)
        await self.hub.async_publish(
            topic,
            rendered,
            qos=int(self._config.get(CONF_QOS, 0)),
            retain=bool(self._config.get(CONF_RETAIN, False)),
        )

    async def async_open_valve(self) -> None:
        """Publish the payload that opens the valve."""
        if not self._attr_supported_features & ValveEntityFeature.OPEN:
            msg = "Valve does not support open feature"
            raise AttributeError(msg)
        if self._attr_supported_features & ValveEntityFeature.SET_POSITION:
            await self._async_publish_position(self._position_open)
        else:
            await self._async_publish(self._payload_open)
        if self._optimistic:
            self._attr_current_valve_position = self._position_open
            self._attr_is_closed = False
            self._attr_is_opening = None
            self._attr_is_closing = None
            self.async_write_ha_state()

    async def async_close_valve(self) -> None:
        """Publish the payload that closes the valve."""
        if not self._attr_supported_features & ValveEntityFeature.CLOSE:
            msg = "Valve does not support close feature"
            raise AttributeError(msg)
        if self._attr_supported_features & ValveEntityFeature.SET_POSITION:
            await self._async_publish_position(self._position_closed)
        else:
            await self._async_publish(self._payload_close)
        if self._optimistic:
            self._attr_current_valve_position = self._position_closed
            self._attr_is_closed = True
            self._attr_is_opening = None
            self._attr_is_closing = None
            self.async_write_ha_state()

    async def async_stop_valve(self) -> None:
        """Publish the payload that stops the valve."""
        if not self._attr_supported_features & ValveEntityFeature.STOP:
            msg = "Valve does not support stop feature"
            raise AttributeError(msg)
        if self._payload_stop is None:
            msg = "Payload stop was None while stopping valve, this should not happen"
            raise AttributeError(msg)
        await self._async_publish(self._payload_stop)
        if self._optimistic:
            self._attr_is_opening = False
            self._attr_is_closing = False
            self.async_write_ha_state()

    async def async_set_valve_position(self, position: int) -> None:
        """Publish the new position to the position command topic."""
        if not self._attr_supported_features & ValveEntityFeature.SET_POSITION:
            msg = "Valve does not support setting position"
            raise AttributeError(msg)
        await self._async_publish_position(position)
        if self._optimistic:
            self._attr_current_valve_position = position
            self._attr_is_closed = position <= self._position_closed
            self.async_write_ha_state()

    async def _async_publish_position(self, position: int) -> None:
        """Publish *position* to ``set_position_topic``."""
        topic: str = self._config[CONF_SET_POSITION_TOPIC]
        rendered = render_command_or_none(self._position_template, position)
        await self.hub.async_publish(
            topic,
            rendered,
            qos=int(self._config.get(CONF_QOS, 0)),
            retain=bool(self._config.get(CONF_RETAIN, False)),
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT valve platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttValve, MqttValve
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT valve from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttValve
    )
