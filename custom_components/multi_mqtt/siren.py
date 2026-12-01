"""Support for MQTT sirens in the Multi MQTT integration.

:class:`MqttSiren` mirrors the official MQTT siren platform: the entity is
optimistic when no ``state_topic`` is configured, the supported features are
derived from the configured topics and ``available_tones``, and every command is
published as a JSON payload rendered through the optional ``command_template``.

Hard rule of this integration: no default value is taken from the schema, every
default is applied explicitly with ``config.get(key, DEFAULT)``.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Final

import voluptuous as vol
from homeassistant.components.siren import (
    ATTR_DURATION,
    ATTR_TONE,
    ATTR_VOLUME_LEVEL,
    SirenEntity,
    SirenEntityFeature,
)
from homeassistant.components.siren import (
    DOMAIN as SIREN_DOMAIN,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_OPTIMISTIC,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType

from .client import MessageData
from .config_schema import register_platform_schema
from .const import (
    CONF_COMMAND_TEMPLATE,
    CONF_COMMAND_TOPIC,
    CONF_NAME,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
    DEFAULT_OPTIMISTIC,
    DEFAULT_QOS,
    DEFAULT_RETAIN,
)
from .entity import (
    MqttCommandTemplate,
    MqttValueTemplate,
    MultiMqttPlatformEntity,
    async_setup_platform_entry,
    async_setup_platform_yaml,
    cv,
    make_discovery_schema,
    payload_to_float,
    render_command_or_none,
    valid_publish_topic,
    valid_qos_schema,
    valid_subscribe_topic,
    write_state_request,
)

_LOGGER = logging.getLogger(__name__)

DOMAIN: Final = SIREN_DOMAIN
PARALLEL_UPDATES = 0

#: homeassistant.components.siren has no ENTITY_ID_FORMAT constant.
ENTITY_ID_FORMAT: Final = DOMAIN + ".{}"

# ---------------------------------------------------------------------------
# Configuration keys
# ---------------------------------------------------------------------------
CONF_DURATION_COMMAND_TEMPLATE: Final = "duration_command_template"
CONF_DURATION_COMMAND_TOPIC: Final = "duration_command_topic"
CONF_DURATION_DEFAULT: Final = "duration_default"
CONF_DURATION_MAX: Final = "duration_max"
CONF_DURATION_STATE_TEMPLATE: Final = "duration_state_template"
CONF_DURATION_STATE_TOPIC: Final = "duration_state_topic"
CONF_STATE_ON: Final = "state_on"
CONF_STATE_OFF: Final = "state_off"
CONF_TONE_COMMAND_TOPIC: Final = "tone_command_topic"
CONF_TONE_PAYLOAD: Final = "tone_payload"
CONF_TONE_STATE_PAYLOAD: Final = "tone_state_payload"
CONF_TONE_STATE_TOPIC: Final = "tone_state_topic"
CONF_VOLUME_COMMAND_TEMPLATE: Final = "volume_command_template"
CONF_VOLUME_COMMAND_TOPIC: Final = "volume_command_topic"
CONF_VOLUME_DEFAULT: Final = "volume_default"
CONF_VOLUME_MAX: Final = "volume_max"
CONF_VOLUME_MIN: Final = "volume_min"
CONF_VOLUME_STATE_TOPIC: Final = "volume_state_topic"
CONF_VOLUME_VALUE_TEMPLATE: Final = "volume_value_template"

DEFAULT_NAME: Final = "MQTT Siren"
DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
DEFAULT_STATE_ON: Final = "ON"
DEFAULT_STATE_OFF: Final = "OFF"
DEFAULT_VOLUME_MAX: Final = 0
DEFAULT_VOLUME_MIN: Final = 1
DEFAULT_DURATION_DEFAULT: Final = 0
DEFAULT_DURATION_MAX: Final = 0

#: The ``tone`` and ``volume`` fields are only published when the siren supports
#: them; the feature flags are derived, never configured.
SIREN_ATTRIBUTES_BLOCKED: Final = frozenset({ATTR_TONE, ATTR_VOLUME_LEVEL})

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
#: A tone is either a plain effect name or an effect/payload pair.
AVAILABLE_TONES_SCHEMA: Final = vol.Schema(
    {
        vol.Required("effect"): vol.Any(cv.string, cv.positive_int),
        vol.Required("payload"): vol.Any(cv.string, cv.positive_int),
    }
)


def _available_tones(value: Any) -> dict[str, str]:
    """Normalise ``available_tones`` into an effect to payload mapping."""
    entries = cv.ensure_list(value)
    tones: dict[str, str] = {}
    for entry in entries:
        if isinstance(entry, dict):
            tones[str(entry["effect"])] = str(entry["payload"])
        else:
            tones[str(entry)] = str(entry)
    return tones


PLATFORM_SCHEMA_MODERN: Final = vol.Schema(
    {
        vol.Optional(CONF_QOS, default=DEFAULT_QOS): valid_qos_schema,
        vol.Optional(CONF_RETAIN, default=DEFAULT_RETAIN): cv.boolean,
        vol.Optional(CONF_OPTIMISTIC, default=DEFAULT_OPTIMISTIC): cv.boolean,
        vol.Optional(CONF_NAME): vol.Any(cv.string, None),
        vol.Required(CONF_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional("state_value_template"): cv.template,
        vol.Optional(CONF_TONE_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_TONE_STATE_PAYLOAD): vol.Any(cv.string, cv.positive_int),
        vol.Required(CONF_TONE_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_TONE_PAYLOAD): vol.Any(cv.string, cv.positive_int),
        vol.Optional(CONF_VOLUME_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_VOLUME_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_VOLUME_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_VOLUME_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_VOLUME_MAX, default=DEFAULT_VOLUME_MAX): cv.positive_int,
        vol.Optional(CONF_VOLUME_MIN, default=DEFAULT_VOLUME_MIN): cv.positive_int,
        vol.Optional(CONF_VOLUME_DEFAULT): vol.All(
            vol.Coerce(float), vol.Range(min=0, max=1)
        ),
        vol.Optional(CONF_DURATION_STATE_TOPIC): valid_subscribe_topic,
        vol.Optional(CONF_DURATION_STATE_TEMPLATE): cv.template,
        vol.Optional(CONF_DURATION_COMMAND_TOPIC): valid_publish_topic,
        vol.Optional(CONF_DURATION_COMMAND_TEMPLATE): cv.template,
        vol.Optional(
            CONF_DURATION_DEFAULT, default=DEFAULT_DURATION_DEFAULT
        ): cv.positive_int,
        vol.Optional(CONF_DURATION_MAX, default=DEFAULT_DURATION_MAX): cv.positive_int,
        vol.Optional("available_tones"): vol.All(cv.ensure_list, _available_tones),
        vol.Optional(CONF_STATE_ON, default=DEFAULT_STATE_ON): cv.string,
        vol.Optional(CONF_STATE_OFF, default=DEFAULT_STATE_OFF): cv.string,
        vol.Optional(CONF_COMMAND_TEMPLATE): cv.template,
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): cv.string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): cv.string,
    },
    extra=vol.ALLOW_EXTRA,
)


def validate_siren_schema(config: ConfigType) -> ConfigType:
    """Validate the siren specific pairing rules of *config*.

    Mirrors the official checks: ``available_tones`` requires a tone command
    topic and ``volume_default`` has to be inside the configured volume range.
    """
    if config.get("available_tones") and CONF_TONE_COMMAND_TOPIC not in config:
        msg = "available_tones requires tone_command_topic"
        raise vol.Invalid(msg)
    volume_min = float(config.get(CONF_VOLUME_MIN, DEFAULT_VOLUME_MIN))
    volume_max = float(config.get(CONF_VOLUME_MAX, DEFAULT_VOLUME_MAX))
    default_volume = config.get(CONF_VOLUME_DEFAULT)
    if default_volume is None:
        return config
    low = 0.0 if volume_min == 0 else volume_min
    high = 1.0 if volume_max == 0 else volume_max
    if not low <= float(default_volume) <= high:
        msg = "volume_default must be between volume_min and volume_max"
        raise vol.Invalid(msg)
    return config


DISCOVERY_SCHEMA: Final = make_discovery_schema(
    DOMAIN, PLATFORM_SCHEMA_MODERN, validator=validate_siren_schema
)
register_platform_schema(DOMAIN, DISCOVERY_SCHEMA)


class MqttSiren(MultiMqttPlatformEntity, SirenEntity):
    """Representation of an MQTT siren.

    The siren is optimistic when it has no ``state_topic``; the supported
    features are derived from the configured topics and tone list.
    """

    _platform_domain = SIREN_DOMAIN
    _default_name = DEFAULT_NAME
    _entity_id_format = ENTITY_ID_FORMAT
    _attributes_extra_blocked = SIREN_ATTRIBUTES_BLOCKED

    def __init__(
        self,
        hass: HomeAssistant,
        hub: Any,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the siren."""
        self._value_templates: dict[str, MqttValueTemplate] = {}
        self._command_template: MqttCommandTemplate = MqttCommandTemplate(None)
        super().__init__(hass, hub, config, discovery_data)

    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the schema used to validate the configuration of an entity."""
        return DISCOVERY_SCHEMA

    # ------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------
    def _template(self, key: str) -> MqttValueTemplate:
        """Return the (always present) value template of *key*."""
        return self._value_templates.get(key) or MqttValueTemplate(None, entity=self)

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)initialise the siren from *config*."""
        self._value_templates = {
            "state_value_template": MqttValueTemplate(
                config.get("state_value_template"), entity=self
            ),
            CONF_DURATION_STATE_TEMPLATE: MqttValueTemplate(
                config.get(CONF_DURATION_STATE_TEMPLATE), entity=self
            ),
            CONF_VOLUME_VALUE_TEMPLATE: MqttValueTemplate(
                config.get(CONF_VOLUME_VALUE_TEMPLATE), entity=self
            ),
        }
        self._command_template = MqttCommandTemplate(
            config.get(CONF_COMMAND_TEMPLATE), entity=self
        )
        self._payload_on = str(config.get(CONF_PAYLOAD_ON, DEFAULT_PAYLOAD_ON))
        self._payload_off = str(config.get(CONF_PAYLOAD_OFF, DEFAULT_PAYLOAD_OFF))
        self._state_on = str(config.get(CONF_STATE_ON, DEFAULT_STATE_ON))
        self._state_off = str(config.get(CONF_STATE_OFF, DEFAULT_STATE_OFF))
        self._tone_state_payload = config.get(CONF_TONE_STATE_PAYLOAD)
        self._tone_payload = config.get(CONF_TONE_PAYLOAD)
        self._volume_min = int(config.get(CONF_VOLUME_MIN, DEFAULT_VOLUME_MIN))
        self._volume_max = int(config.get(CONF_VOLUME_MAX, DEFAULT_VOLUME_MAX))
        self._duration_default = int(
            config.get(CONF_DURATION_DEFAULT, DEFAULT_DURATION_DEFAULT)
        )
        self._duration_max = int(config.get(CONF_DURATION_MAX, DEFAULT_DURATION_MAX))
        tones = config.get("available_tones")
        self._attr_available_tones = None if not tones else dict(tones)
        # A siren without a state topic can never report its state.
        self._optimistic = (
            bool(config.get(CONF_OPTIMISTIC, DEFAULT_OPTIMISTIC))
            or CONF_STATE_TOPIC not in config
        )
        features = SirenEntityFeature(0)
        if self._config.get(CONF_STATE_TOPIC) or self._config.get(CONF_PAYLOAD_OFF):
            features |= SirenEntityFeature.TURN_OFF
        if self._config.get(CONF_STATE_TOPIC) or self._config.get(CONF_PAYLOAD_ON):
            features |= SirenEntityFeature.TURN_ON
        if (
            self._config.get("available_tones")
            and CONF_TONE_COMMAND_TOPIC in self._config
        ):
            features |= SirenEntityFeature.TONES
        if CONF_VOLUME_COMMAND_TOPIC in self._config or CONF_VOLUME_STATE_TOPIC in (
            self._config
        ):
            features |= SirenEntityFeature.VOLUME_SET
        if CONF_DURATION_COMMAND_TOPIC in self._config:
            features |= SirenEntityFeature.DURATION
        self._attr_supported_features = features
        if self._attr_available_tones is None and (features & SirenEntityFeature.TONES):
            self._attr_available_tones = None

    def _scale_volume(self, volume: float) -> float:
        """Map *volume* (0 - 1) onto the configured ``volume_min``/``volume_max``."""
        volume_min = float(self._volume_min or 0)
        volume_max = float(self._volume_max or 0)
        if volume_min == 0 and volume_max == 0:
            return volume
        if volume_min == 0 and volume_max > 0:
            return volume * volume_max
        if volume_min > 0 and volume_max == 0:
            return volume_min + (1 - volume_min) * volume
        return volume_min + (volume_max - volume_min) * volume

    def _unscale_volume(self, volume: float) -> float:
        """Map a device volume back onto the 0 - 1 range HA uses."""
        volume_min = float(self._volume_min or 0)
        volume_max = float(self._volume_max or 0)
        if volume_min == 0 and volume_max == 0:
            return volume
        if volume_min == 0 and volume_max > 0:
            return volume / volume_max
        if volume_min > 0 and volume_max == 0:
            return (volume - volume_min) / (1 - volume_min)
        return (volume - volume_min) / (volume_max - volume_min)

    def _limit_duration(self, duration: int) -> int:
        """Clamp *duration* to the configured ``duration_max``."""
        if duration > self._duration_max > 0:
            _LOGGER.warning(
                "Duration %s exceeds duration_max %s, using the maximum",
                duration,
                self._duration_max,
            )
            return self._duration_max
        return duration

    # ------------------------------------------------------------------
    # incoming messages
    # ------------------------------------------------------------------
    def _text(self, key: str, msg: MessageData) -> str | None:
        """Render the payload through the template of *key* as plain text."""
        rendered = self._template(key).async_render_with_possible_json_value(
            msg.payload, None
        )
        if rendered is None:
            return None
        if isinstance(rendered, dict | list):
            return json.dumps(rendered, ensure_ascii=False)
        return str(rendered)

    def _payload_matches(self, value: Any, expected: Any) -> bool:
        """Return True when *value* equals *expected* (numbers compared loosely)."""
        if expected is None or value is None:
            return False
        if isinstance(expected, int) or str(expected).lstrip("-").isdigit():
            try:
                return payload_to_float(value) == float(expected)
            except (TypeError, ValueError):
                return False
        return str(value) == str(expected)

    @callback
    def _state_message_received(self, msg: MessageData) -> None:
        """Update the on/off state reported on ``state_topic``."""
        value = self._text("state_value_template", msg)
        if value is None:
            return
        if value == self._state_on:
            self._attr_is_on = True
        elif value == self._state_off:
            self._attr_is_on = False
        write_state_request(self)

    @callback
    def _tone_state_received(self, msg: MessageData) -> None:
        """Report the tone the siren is currently playing."""
        if not self._payload_matches(msg.payload, self._tone_state_payload):
            return
        self._attr_tone = None
        tones = self._attr_available_tones
        if isinstance(tones, dict):
            for effect, payload in tones.items():
                if self._payload_matches(payload, self._tone_state_payload):
                    self._attr_tone = effect
                    break
        write_state_request(self)

    @callback
    def _volume_received(self, msg: MessageData) -> None:
        """Update the volume reported on ``volume_state_topic``."""
        value = self._text(CONF_VOLUME_VALUE_TEMPLATE, msg)
        if value is None:
            return
        try:
            device_value = payload_to_float(value)
        except (TypeError, ValueError):
            _LOGGER.warning("Could not parse volume from '%s'", value)
            return
        volume = self._unscale_volume(device_value)
        self._attr_volume_level = min(max(volume, 0.0), 1.0)
        write_state_request(self)

    @callback
    def _duration_received(self, msg: MessageData) -> None:
        """Update the duration the siren reports it is playing for."""
        value = self._text(CONF_DURATION_STATE_TEMPLATE, msg)
        if value is None:
            return
        try:
            self._attr_duration = int(payload_to_float(value))
        except (TypeError, ValueError):
            _LOGGER.warning("Could not parse duration from '%s'", value)
            return
        write_state_request(self)

    # ------------------------------------------------------------------
    # subscriptions
    # ------------------------------------------------------------------
    def _prepare_subscribe_topics(self) -> None:
        """(Re)register every topic subscription of this siren."""
        subscriptions = (
            (CONF_STATE_TOPIC, self._state_message_received),
            (CONF_TONE_STATE_TOPIC, self._tone_state_received),
            (CONF_VOLUME_STATE_TOPIC, self._volume_received),
            (CONF_DURATION_STATE_TOPIC, self._duration_received),
        )
        for key, handler in subscriptions:
            self.add_subscription(key, handler, None)

    # ------------------------------------------------------------------
    # publishing
    # ------------------------------------------------------------------
    def _tone_payload_for(self, effect: Any) -> Any:
        """Return the device payload that plays the tone *effect*."""
        tones = self._attr_available_tones
        if isinstance(tones, dict) and str(effect) in tones:
            return tones[str(effect)]
        if self._tone_payload is not None:
            return self._tone_payload
        return effect

    async def _async_publish(self, payload: dict[str, Any]) -> None:
        """Publish *payload* rendered through ``command_template``."""
        rendered = await self._async_render(payload)
        await self.async_publish_with_config(
            str(self._config[CONF_COMMAND_TOPIC]), rendered
        )

    async def _async_render(self, payload: dict[str, Any]) -> Any:
        """Render the outgoing command payload through `command_template`.

        The template receives the individual fields (`state`, `tone`,
        `volume`, `duration`) as variables; without a template the fields are
        published as a JSON object.
        """
        rendered = render_command_or_none(self._command_template, payload, payload)
        if rendered is payload:
            return json.dumps(payload, ensure_ascii=False)
        return rendered

    # ------------------------------------------------------------------
    # service actions
    # ------------------------------------------------------------------
    async def async_turn_on(self, **kwargs: Any) -> None:
        """Turn the siren on, optionally with a tone, volume and duration."""
        payload: dict[str, Any] = {"state": self._payload_on}
        if (tone := kwargs.get(ATTR_TONE)) is not None and (
            SirenEntityFeature.TONES & self.supported_features
        ):
            payload["tone"] = self._tone_payload_for(tone)
        if (duration := kwargs.get(ATTR_DURATION)) is not None and (
            SirenEntityFeature.DURATION & self.supported_features
        ):
            payload["duration"] = self._limit_duration(int(duration))
        if (volume := kwargs.get(ATTR_VOLUME_LEVEL)) is not None and (
            SirenEntityFeature.VOLUME_SET & self.supported_features
        ):
            payload["volume"] = self._scale_volume(float(volume))
        await self._async_publish(payload)
        if self._optimistic:
            self._attr_is_on = True
            write_state_request(self)

    async def async_turn_off(self, **kwargs: Any) -> None:
        """Turn the siren off."""
        await self._async_publish({"state": self._payload_off})
        if self._optimistic:
            self._attr_is_on = False
            write_state_request(self)

    async def async_set_volume(self, volume: float = 0.5) -> None:
        """Set the volume of the siren."""
        if not SirenEntityFeature.VOLUME_SET & self.supported_features:
            _LOGGER.error("Got 'set volume' command for an unsupported device")
            return
        if not 0 <= volume <= 1:
            raise ValueError("Volume must be between 0.0 and 1.0")
        device_volume = self._scale_volume(float(volume))
        if CONF_VOLUME_COMMAND_TOPIC in self._config:
            payload = self._command(CONF_VOLUME_COMMAND_TEMPLATE).async_render(
                device_volume
            )
            await self.async_publish_with_config(
                str(self._config[CONF_VOLUME_COMMAND_TOPIC]), payload
            )
        else:
            await self._async_publish({"volume": device_volume})
        self._attr_volume_level = volume
        write_state_request(self)

    def _command(self, key: str) -> MqttCommandTemplate:
        """Return the command template configured for *key*."""
        return MqttCommandTemplate(self._config.get(key), entity=self)

    async def async_set_tone(self, tone: str, duration: float | None = None) -> None:
        """Play a tone on the siren."""
        if not SirenEntityFeature.TONES & self.supported_features:
            _LOGGER.error("Got 'set tone' command for an unsupported device")
            return
        tones = self._attr_available_tones
        if tones and tone not in tones:
            raise ValueError(f"Got unsupported tone {tone}")
        payload: dict[str, Any] = {
            "tone": self._tone_payload_for(tone),
            "duration": self._limit_duration(
                int(duration if duration is not None else self._duration_default)
            ),
        }
        if CONF_TONE_COMMAND_TOPIC in self._config:
            await self.async_publish_with_config(
                str(self._config[CONF_TONE_COMMAND_TOPIC]), payload["tone"]
            )
        if CONF_DURATION_COMMAND_TOPIC in self._config:
            await self.async_publish_with_config(
                str(self._config[CONF_DURATION_COMMAND_TOPIC]), payload["duration"]
            )
        await self._async_publish({"state": self._payload_on} | payload)
        self._attr_tone = tone
        write_state_request(self)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the MQTT siren platform of one hub."""
    await async_setup_platform_entry(
        hass, entry, async_add_entities, DOMAIN, MqttSiren, MqttSiren
    )


async def async_setup_platform_entities(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: Any,
    platform_name: str,
) -> None:
    """Set up one MQTT siren from a YAML configuration block."""
    await async_setup_platform_yaml(
        hass, entry, config, platform, platform_name, MqttSiren
    )
