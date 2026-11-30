"""Services for the Multi MQTT integration.

- ``multi_mqtt.publish`` publish on one, several or all hubs.
- ``multi_mqtt.dump`` capture the messages of a topic on one, several or all
  hubs and write them into a JSON lines file.
- ``multi_mqtt.reload`` reload the YAML configuration and/or the hubs.

A hub is addressed by its friendly name (the config entry title), by its config
entry id, by a list of either, or by the literal ``all``.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import voluptuous as vol
from homeassistant.core import (
    HomeAssistant,
    ServiceCall,
    ServiceResponse,
    SupportsResponse,
)
from homeassistant.exceptions import (
    HomeAssistantError,
    ServiceValidationError,
    TemplateError,
)
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.reload import async_integration_yaml_config
from homeassistant.helpers.template import Template

from .client import MqttError
from .config_schema import PROPERTIES_SCHEMA, QOS_SCHEMA
from .const import (
    ATTR_DURATION,
    ATTR_EVALUATE_PAYLOAD,
    ATTR_FILE,
    ATTR_HUB,
    ATTR_MAX_MESSAGES,
    ATTR_PAYLOAD,
    ATTR_PAYLOAD_TEMPLATE,
    ATTR_PROPERTIES,
    ATTR_QOS,
    ATTR_RETAIN,
    ATTR_TOPIC,
    DATA_HUBS,
    DATA_SERVICES,
    DOMAIN,
    HUB_TARGET_ALL,
    SERVICE_DUMP,
    SERVICE_PUBLISH,
    SERVICE_RELOAD,
)
from .dump import (
    MAX_DUMP_DURATION_SECONDS,
    MAX_DUMP_MESSAGES,
    DumpError,
    async_dump,
)
from .entity import valid_publish_topic, valid_subscribe_topic
from .hub import MultiMqttHub

_LOGGER = logging.getLogger(__name__)

#: Hub selector: a name, an entry id, ``all`` or a list of either.
HUB_TARGET_SCHEMA = vol.Any(cv.string, vol.All(cv.ensure_list, [cv.string]))


def _payload_field(value: Any) -> Any:
    """Accept any payload a user can write in a service call.

    ``vol.Any(None, cv.boolean, ...)`` would coerce the ordinary string and
    number payloads (``"1"`` becomes ``True``), so the value is passed through
    untouched when it is already a string, bytes or a simple scalar and only
    rejected for shapes a payload cannot have (mappings, sequences).
    """
    if value is None or isinstance(value, (str, bytes, bool, int, float)):
        return value
    raise vol.Invalid("payload must be a string, number or boolean")


#: Schema of the ``multi_mqtt.publish`` service.
PUBLISH_SCHEMA = vol.Schema(
    {
        vol.Required(ATTR_HUB): HUB_TARGET_SCHEMA,
        vol.Required(ATTR_TOPIC): valid_publish_topic,
        vol.Optional(ATTR_PAYLOAD): _payload_field,
        vol.Optional(ATTR_PAYLOAD_TEMPLATE): cv.template,
        vol.Optional(ATTR_QOS, default=0): QOS_SCHEMA,
        vol.Optional(ATTR_RETAIN, default=False): cv.boolean,
        vol.Optional(ATTR_PROPERTIES): PROPERTIES_SCHEMA,
        vol.Optional(ATTR_EVALUATE_PAYLOAD, default=False): cv.boolean,
    }
)

#: Schema of the ``multi_mqtt.dump`` service.
DUMP_SCHEMA = vol.Schema(
    {
        vol.Required(ATTR_HUB): HUB_TARGET_SCHEMA,
        vol.Required(ATTR_TOPIC): valid_subscribe_topic,
        vol.Optional(ATTR_DURATION, default=5): vol.All(
            cv.positive_int,
            vol.Range(min=1, max=MAX_DUMP_DURATION_SECONDS),
        ),
        vol.Optional(ATTR_MAX_MESSAGES, default=100): vol.All(
            cv.positive_int, vol.Range(min=1, max=MAX_DUMP_MESSAGES)
        ),
        vol.Optional(ATTR_FILE): cv.string,
    }
)

#: Schema of the ``multi_mqtt.reload`` service.
RELOAD_SCHEMA = vol.Schema(
    {vol.Optional(ATTR_HUB, default=HUB_TARGET_ALL): HUB_TARGET_SCHEMA}
)


def async_get_hubs(hass: HomeAssistant) -> dict[str, MultiMqttHub]:
    """Return every hub of this integration that is currently set up."""
    store = hass.data.get(DATA_HUBS) or {}
    return {
        key: value for key, value in store.items() if isinstance(value, MultiMqttHub)
    }


def _resolve_hubs(hass: HomeAssistant, target: Any) -> list[MultiMqttHub]:
    """Return the hubs *target* selects, raising when nothing matches.

    A target is matched against the hub name (the config entry title) first and
    against the config entry id second, so both spellings work in automations
    and in the developer services tool.
    """
    hubs = async_get_hubs(hass)
    if isinstance(target, str):
        if target == HUB_TARGET_ALL:
            return list(hubs.values())
        targets = [target]
    else:
        targets = [str(item) for item in target]
        if HUB_TARGET_ALL in targets:
            return list(hubs.values())
    selected: list[MultiMqttHub] = []
    unknown: list[str] = []
    for name in targets:
        found = None
        for hub in hubs.values():
            if name in {hub.name, hub.hub_id}:
                found = hub
                break
        if found is None or found in selected:
            unknown.append(name)
            continue
        selected.append(found)
    if unknown:
        raise ServiceValidationError(
            translation_key="unknown_hub",
            translation_placeholders={
                "hubs": ", ".join(sorted(unknown)),
                "available": ", ".join(sorted(hub.name for hub in hubs.values()))
                or "none",
            },
        )
    if not selected:
        raise ServiceValidationError(
            translation_key="no_hub",
            translation_placeholders={"domain": DOMAIN},
        )
    return selected


def _user_properties_to_wire(
    properties: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Return *properties* ready for :func:`dict_to_properties`.

    ``user_properties`` may be given as a mapping or as a list of pairs; paho
    only accepts the pair form, so mappings are converted here.
    """
    if not properties:
        return None
    data = dict(properties)
    user = data.get("user_properties")
    if isinstance(user, dict):
        data["user_properties"] = [[key, value] for key, value in user.items()]
    return data


_properties_to_wire = _user_properties_to_wire


def _payload_to_text(value: Any) -> str | bytes | None:
    """Return *value* as the payload text a publish sends.

    ``None`` keeps the payload unset (an explicit ``None`` publishes an empty
    payload), booleans are written the way the official service does it.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bytes):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


async def async_publish_service(hass: HomeAssistant, call: ServiceCall) -> None:
    """Handle one ``publish`` service call."""
    try:
        hubs = _resolve_hubs(hass, call.data[ATTR_HUB])
    except vol.Invalid as err:
        raise ServiceValidationError(str(err)) from err
    topic = str(call.data[ATTR_TOPIC])
    qos = int(call.data[ATTR_QOS])
    retain = bool(call.data[ATTR_RETAIN])
    evaluate = bool(call.data.get(ATTR_EVALUATE_PAYLOAD, False))
    properties = _user_properties_to_wire(call.data.get(ATTR_PROPERTIES))
    payload = _payload_of(call, evaluate)

    for hub in hubs:
        try:
            await hub.async_publish(
                topic,
                payload=payload,
                qos=qos,
                retain=retain,
                properties=properties,
            )
        except MqttError:
            _LOGGER.exception("Publishing %s on hub %s failed", topic, hub.name)
            raise


def _payload_of(call: ServiceCall, evaluate: bool) -> str | bytes | None:
    """Return the payload of a publish call, rendering templates if needed."""
    raw_template = call.data.get(ATTR_PAYLOAD_TEMPLATE)
    if raw_template is None:
        return _payload_to_text(call.data.get(ATTR_PAYLOAD))
    if not isinstance(raw_template, Template):
        raw_template = Template(str(raw_template), parse_result=evaluate)
    if raw_template.hass is None:
        raw_template.hass = call.hass
    try:
        rendered = raw_template.async_render(parse_result=evaluate)
    except TemplateError as err:
        raise HomeAssistantError(
            f"Error while rendering the payload template: {err}"
        ) from err
    if isinstance(rendered, (dict, list)):
        return json.dumps(rendered)
    return _payload_to_text(rendered)


async def async_dump_service(hass: HomeAssistant, call: ServiceCall) -> ServiceResponse:
    """Handle one ``dump`` service call."""
    try:
        hubs = _resolve_hubs(hass, call.data[ATTR_HUB])
    except vol.Invalid as err:
        raise ServiceValidationError(str(err)) from err
    topic = str(call.data[ATTR_TOPIC])
    duration = int(call.data[ATTR_DURATION])
    max_messages = int(call.data[ATTR_MAX_MESSAGES])
    filename = call.data.get(ATTR_FILE)
    files: list[str] = []
    for hub in hubs:
        name = None
        if filename:
            name = filename if len(hubs) == 1 else f"{filename}_{hub.hub_id[:8]}"
        try:
            path = await async_dump(hass, hub, topic, duration, max_messages, name)
        except DumpError as err:
            raise HomeAssistantError(str(err)) from err
        files.append(str(path))
    return {"files": files, "hubs": [hub.name for hub in hubs]}


async def async_reload_service(hass: HomeAssistant, call: ServiceCall) -> None:
    """Handle one ``reload`` service call.

    Reloading always re-reads ``configuration.yaml``.  When the call names hubs
    those config entries are reloaded as well, which re-runs their YAML entities
    against the freshly stored configuration.
    """
    from .yaml import async_reload_yaml_config

    new_config = await async_integration_yaml_config(hass, DOMAIN)
    await async_reload_yaml_config(hass, new_config)
    target = call.data.get(ATTR_HUB, HUB_TARGET_ALL)
    if target == HUB_TARGET_ALL:
        return
    for hub in _resolve_hubs(hass, target):
        await hass.config_entries.async_reload(hub.hub_id)


SERVICE_SCHEMAS: dict[str, vol.Schema] = {
    SERVICE_PUBLISH: PUBLISH_SCHEMA,
    SERVICE_DUMP: DUMP_SCHEMA,
    SERVICE_RELOAD: RELOAD_SCHEMA,
}


async def async_setup_services(hass: HomeAssistant) -> None:
    """Register the services of this integration (idempotent)."""
    if hass.data.get(DATA_SERVICES):
        return
    hass.services.async_register(
        DOMAIN, SERVICE_PUBLISH, async_publish_service, schema=PUBLISH_SCHEMA
    )
    hass.services.async_register(
        DOMAIN,
        SERVICE_DUMP,
        async_dump_service,
        schema=DUMP_SCHEMA,
        supports_response=SupportsResponse.ONLY,
    )
    hass.services.async_register(
        DOMAIN, SERVICE_RELOAD, async_reload_service, schema=RELOAD_SCHEMA
    )
    hass.data[DATA_SERVICES] = True


async def async_unload_services(hass: HomeAssistant) -> None:
    """Remove the services again when the last hub is gone."""
    if not hass.data.pop(DATA_SERVICES, None):
        return
    for service in (SERVICE_PUBLISH, SERVICE_DUMP, SERVICE_RELOAD):
        hass.services.async_remove(DOMAIN, service)
