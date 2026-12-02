"""Support for MQTT scenes in the Multi MQTT integration."""

from __future__ import annotations

import json
import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components import scene
from homeassistant.components.scene import Scene
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_NAME, CONF_PAYLOAD_OFF, CONF_PAYLOAD_ON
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
    CONF_VALUE_TEMPLATE,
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

DOMAIN: Final = scene.DOMAIN
PARALLEL_UPDATES = 0

#: The keys listing the attributes a scene may be activated with.
CONF_FEATURES: Final = "features"
CONF_OPT: Final = "opt"
CONF_VERIFY: Final = "verify"

#: The payloads announcing that a scene has been turned on / off.
SCENE_ON: Final = "SCENE_ON"
SCENE_OFF: Final = "SCENE_OFF"

DEFAULT_NAME: Final = "MQTT Scene"
DEFAULT_RETAIN: Final = False
DEFAULT_VERIFY: Final = True

#: The default payloads announcing an activated / deactivated scene.
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"

MQTT_SCENE_ATTRIBUTES_BLOCKED: Final = frozenset({"scene"})

PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_VERIFY, default=DEFAULT_VERIFY): cv.boolean,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): cv.string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): cv.string,
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): cv.boolean,
        vol.Optional(CONF_FEATURES): vol.Schema([cv.string]),
        vol.Optional(CONF_OPT): vol.Schema([cv.string]),
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Optional(CONF_QOS, default=0): QOS_SCHEMA,
        vol.Optional(CONF_ENCODING, default="utf-8"): cv.string,
    },
    extra=vol.ALLOW_EXTRA,
)

DISCOVERY_SCHEMA: Final = make_discovery_schema(DOMAIN, PLATFORM_SCHEMA_MODERN)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttScene(MultiMqttPlatformEntity, Scene):
    """Representation of an MQTT scene that is activated through one hub."""

    _platform_domain = DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = scene.DOMAIN + ".{}"
    _attributes_extra_blocked = MQTT_SCENE_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the scene."""
        self._command_template: MqttCommandTemplate | None = None
        self._scene_state: MqttValueTemplate | None = None
        self._features: list[str] = []
        self._verify = DEFAULT_VERIFY
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema validating the configuration of an entity."""
        return DISCOVERY_SCHEMA

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the scene from *config*."""
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        self._scene_state = MqttValueTemplate(
            config.get(CONF_VALUE_TEMPLATE), entity=self
        )
        listed = config.get(CONF_FEATURES) or config.get(CONF_OPT) or []
        self._features = list(dict.fromkeys(str(feature) for feature in listed))
        self._verify = bool(config.get(CONF_VERIFY, DEFAULT_VERIFY)) and bool(
            config.get(CONF_STATE_TOPIC)
        )

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Handle the ``SCENE_ON`` / ``SCENE_OFF`` announcement of the scene."""
        rendered = render_value_or_none(self._scene_state, msg.payload)
        payload = "" if rendered is None else str(rendered)
        if not payload.strip():
            _LOGGER.debug(
                "Ignoring empty payload '%s' after rendering for topic %s",
                payload,
                msg.topic,
            )
            return
        if payload == SCENE_ON:
            self._attr_extra_state_attributes = {
                "scene": self._config[CONF_PAYLOAD_ON],
            }
        elif payload == SCENE_OFF:
            self._attr_extra_state_attributes = {
                "scene": self._config[CONF_PAYLOAD_OFF],
            }
        else:
            _LOGGER.error(
                "Received scene state '%s' on topic %s which is not one of '%s' / '%s'",
                payload,
                msg.topic,
                SCENE_ON,
                SCENE_OFF,
            )
            return
        self.async_write_ha_state()

    def _prepare_subscribe_topics(self) -> None:
        """(Re)register the state topic subscription."""
        if not self._verify:
            return
        self.add_subscription(CONF_STATE_TOPIC, self._state_message_received, None)

    async def async_activate(self, **kwargs: Any) -> None:
        """Activate the scene by publishing its command payload."""
        if self._features:
            payload: Any = {
                feature: json.dumps(kwargs.get(feature)) for feature in self._features
            }
        else:
            payload = kwargs or None
        rendered = render_command_or_none(self._command_template, payload)
        await self.async_publish_with_config(self._config[CONF_COMMAND_TOPIC], rendered)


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
    """Set up the MQTT scene platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttScene, MqttScene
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
    """Set up one MQTT scene from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, DOMAIN, MqttScene, discovery_hash
    )
