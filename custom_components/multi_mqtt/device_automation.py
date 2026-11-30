"""Device automations for the devices of the Multi MQTT integration.

Multi MQTT device automation support: this module is the device-automation
platform of the integration.  Home Assistant loads the module that shares its
name with the automation section (``device_trigger``, ``device_action``,
``device_condition``) through the *domain* of the automation, which is the
config entry domain of the integration here.  A single module therefore
implements all three sections (``device_automation.py`` is imported three times
under the three platform names), so this file has no ``PARALLEL_UPDATES``, no
entity platform schema and no ``async_setup_entry``.

Devices that one hub publishes through MQTT discovery expose two kinds of
automations:

* **triggers** - every entity of such a device can report state and attribute
  changes.  ``type: changed_states`` is delegated to the generic entity triggers
  of Home Assistant (``homeassistant.components.device_automation.entity``),
  exactly like the entity based integrations do; ``type: attribute_changed``
  fires when one of the watched attributes of the entity state changed.
* **actions** - every entity that has a command topic exposes a ``publish``
  action which renders its payload template and publishes the result on the hub
  that owns the device.

Like the rest of this integration the module never imports
``homeassistant.components.mqtt``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from typing import Any, Final, cast

import voluptuous as vol
from homeassistant.components.device_automation import (
    DEVICE_TRIGGER_BASE_SCHEMA,
    DeviceAutomationType,
)
from homeassistant.components.device_automation import (
    entity as entity_device_automation,
)
from homeassistant.components.device_automation.exceptions import (
    InvalidDeviceAutomationConfig,
)
from homeassistant.components.device_automation.helpers import (
    ENTITY_PLATFORMS as GENERIC_ACTION_PLATFORMS,
)
from homeassistant.components.device_automation.helpers import (
    async_validate_device_automation_config,
)
from homeassistant.const import (
    CONF_DEVICE_ID,
    CONF_DOMAIN,
    CONF_ENTITY_ID,
    CONF_FOR,
    CONF_PLATFORM,
    CONF_TYPE,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
)
from homeassistant.core import (
    CALLBACK_TYPE,
    Context,
    Event,
    EventStateChangedData,
    HomeAssistant,
    State,
    callback,
)
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.condition import async_conditions_from_config
from homeassistant.helpers.template import Template
from homeassistant.helpers.trigger import TriggerActionType, TriggerData, TriggerInfo
from homeassistant.helpers.typing import ConfigType
from homeassistant.util import dt as dt_util

from .const import (
    CONF_COMMAND_TOPIC,
    CONF_QOS,
    CONF_RETAIN,
    CONF_VALUE_TEMPLATE,
    DOMAIN,
    PLATFORMS,
)
from .entity import _all_entities_of_integration, get_hub

_LOGGER = logging.getLogger(__name__)

#: The trigger types this integration offers for the entities of its devices.
TRIGGER_TYPE_CHANGED_STATES: Final = "changed_states"
TRIGGER_TYPE_ATTRIBUTE_CHANGED: Final = "attribute_changed"
TRIGGER_TYPES: Final[frozenset[str]] = frozenset(
    {TRIGGER_TYPE_CHANGED_STATES, TRIGGER_TYPE_ATTRIBUTE_CHANGED}
)

#: The action type this integration offers for entities with a command topic.
ACTION_TYPE_PUBLISH: Final = "publish"

ATTR_TOPIC: Final = "topic"
ATTR_ATTRIBUTES: Final = "attributes"
CONF_ATTRIBUTES: Final = "attributes"

#: The entity platforms of this integration whose entities may carry a command
#: topic; ``camera``/``device_tracker``/``lawn_mower``/... are included because a
#: platform may gain a command topic without this module changing.
_COMMAND_CAPABLE_PLATFORMS: Final[tuple[str, ...]] = tuple(PLATFORMS)

TRIGGER_SCHEMA = DEVICE_TRIGGER_BASE_SCHEMA.extend(
    {
        vol.Required(CONF_ENTITY_ID): cv.entity_id_or_uuid,
        vol.Required(CONF_TYPE): vol.In(sorted(TRIGGER_TYPES)),
        vol.Optional(CONF_FOR): cv.positive_time_period_dict,
    }
)

ACTION_SCHEMA = cv.DEVICE_ACTION_BASE_SCHEMA.extend(
    {
        vol.Required(CONF_ENTITY_ID): cv.entity_id_or_uuid,
        vol.Required(CONF_TYPE): vol.In([ACTION_TYPE_PUBLISH]),
        vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
        vol.Optional(CONF_QOS, default=0): vol.All(vol.Coerce(int), vol.In((0, 1, 2))),
        vol.Optional(CONF_RETAIN, default=False): cv.boolean,
    }
)

CONDITION_SCHEMA = cv.DEVICE_CONDITION_BASE_SCHEMA.extend(
    {
        vol.Required(CONF_ENTITY_ID): cv.entity_id_or_uuid,
        vol.Required(CONF_TYPE): vol.In([TRIGGER_TYPE_CHANGED_STATES]),
        vol.Optional(CONF_FOR): cv.positive_time_period_dict,
    }
)


# ---------------------------------------------------------------------------
# lookups
# ---------------------------------------------------------------------------
def _entity_ids_for_device(
    hass: HomeAssistant, device_id: str, domains: Iterable[str] | None = None
) -> list[str]:
    """Return the entity ids of *device_id*, optionally filtered by *domains*."""
    wanted = None if domains is None else frozenset(domains)
    return [
        entry.entity_id
        for entry in er.async_get(hass).entities.get_entries_for_device_id(device_id)
        if wanted is None or entry.domain in wanted
    ]


def _entity_ids_of_domain(
    hass: HomeAssistant, device_id: str, domain: str
) -> list[str]:
    """Return the entity ids of *device_id* that belong to platform *domain*."""
    return [
        entity_id
        for entity_id in _entity_ids_for_device(hass, device_id)
        if entity_id.split(".", 1)[0] == domain
    ]


@callback
def _multi_mqtt_entities(hass: HomeAssistant) -> list[Any]:
    """Return every entity of this integration that still exists.

    The automations of a device follow the entities that actually exist, so an
    entity a hub retracted must not be listed any more.  Removal of an entity is
    asynchronous (its platform owns the work), therefore an entity whose removal
    was already scheduled counts as gone, just like one that is gone: asking the
    entity itself is what both the platform bookkeeping and the state machine
    settle on, and an entity that was never added has no id to ask about.
    """
    return [
        candidate
        for candidate in _all_entities_of_integration(hass)
        if getattr(candidate, "entity_id", None) is None or candidate.available
    ]


@callback
def _entity_config(hass: HomeAssistant, entity_id: str) -> dict[str, Any] | None:
    """Return the validated Multi MQTT configuration of *entity_id*."""
    for candidate in _multi_mqtt_entities(hass):
        if getattr(candidate, "entity_id", None) != entity_id:
            continue
        config = getattr(candidate, "config", None)
        if isinstance(config, dict):
            return cast("dict[str, Any]", config)
    return None


@callback
def _hub_for_entity(hass: HomeAssistant, entity_id: str) -> Any | None:
    """Return the hub that owns *entity_id*."""
    entry = er.async_get(hass).async_get(entity_id)
    if entry is None or entry.config_entry_id is None:
        return None
    config_entry = hass.config_entries.async_get_entry(entry.config_entry_id)
    if config_entry is None or config_entry.domain != DOMAIN:
        return None
    return get_hub(hass, config_entry)


def _payload_from_template(template_object: Any, variables: dict[str, Any]) -> Any:
    """Render *template_object* (or return it unchanged)."""
    if template_object is None:
        return None
    if isinstance(template_object, Template):
        return template_object.async_render(variables, parse_result=False)
    return Template(str(template_object), None).async_render(
        variables, parse_result=False
    )


# ---------------------------------------------------------------------------
# triggers
# ---------------------------------------------------------------------------
async def async_get_triggers(
    hass: HomeAssistant, device_id: str
) -> list[dict[str, Any]]:
    """List the device triggers of a device published by one hub."""
    triggers: list[dict[str, Any]] = []
    # A trigger is offered for an entity that exists: an entity whose removal is
    # scheduled is gone for the user even while its placeholder state lingers, so
    # the entity ids of the registry are filtered by the entities themselves.
    live_entity_ids = {
        getattr(candidate, "entity_id", None)
        for candidate in _multi_mqtt_entities(hass)
    }
    for domain in (*_COMMAND_CAPABLE_PLATFORMS, "sensor", "binary_sensor"):
        for entity_id in _entity_ids_of_domain(hass, device_id, domain):
            if entity_id not in live_entity_ids:
                continue
            for trigger_type in (
                TRIGGER_TYPE_CHANGED_STATES,
                TRIGGER_TYPE_ATTRIBUTE_CHANGED,
            ):
                triggers.append(
                    {
                        CONF_PLATFORM: "device",
                        CONF_DEVICE_ID: device_id,
                        CONF_DOMAIN: DOMAIN,
                        CONF_ENTITY_ID: entity_id,
                        CONF_TYPE: trigger_type,
                        "metadata": {},
                    }
                )
    # Every entity of a discovered device lives in its own platform domain, so
    # the loop above only finds the platforms this integration provides. Fall
    # back to the entity domain of the registry entries so a device whose
    # entities were renamed into another domain still exposes its triggers.
    for entity_id in _entity_ids_for_device(hass, device_id):
        if entity_id.split(".", 1)[0] in _COMMAND_CAPABLE_PLATFORMS:
            continue
        if entity_id not in live_entity_ids:
            continue
        if _entity_config(hass, entity_id) is None:
            continue
        for trigger_type in (
            TRIGGER_TYPE_CHANGED_STATES,
            TRIGGER_TYPE_ATTRIBUTE_CHANGED,
        ):
            triggers.append(
                {
                    CONF_PLATFORM: "device",
                    CONF_DEVICE_ID: device_id,
                    CONF_DOMAIN: DOMAIN,
                    CONF_ENTITY_ID: entity_id,
                    CONF_TYPE: trigger_type,
                    "metadata": {},
                }
            )
    return triggers


async def async_get_trigger_capabilities(
    hass: HomeAssistant, config: ConfigType
) -> dict[str, vol.Schema]:
    """List the extra fields of one trigger of this integration."""
    if config.get(CONF_TYPE) == TRIGGER_TYPE_CHANGED_STATES:
        # The state trigger Home Assistant uses for this type only takes a
        # ``for:`` duration, so its capabilities are reused verbatim.
        return await entity_device_automation.async_get_trigger_capabilities(
            hass, config
        )
    return {
        "extra_fields": vol.Schema(
            {
                vol.Optional(CONF_FOR): cv.positive_time_period_dict,
                vol.Optional(CONF_ATTRIBUTES, default=list): vol.All(
                    cv.ensure_list, [cv.string]
                ),
            }
        )
    }


async def async_validate_trigger_config(
    hass: HomeAssistant, config: ConfigType
) -> ConfigType:
    """Validate one device trigger of this integration."""
    return cast("ConfigType", async_validate_generic_trigger(hass, config))


def async_validate_generic_trigger(
    hass: HomeAssistant, config: ConfigType
) -> ConfigType:
    """Resolve the entity of a validated trigger configuration."""
    return TRIGGER_SCHEMA(config)


async def async_get_capabilities(
    hass: HomeAssistant, config: ConfigType
) -> dict[str, vol.Schema]:
    """List the extra fields of one trigger of this integration.

    Home Assistant looks the capabilities of a trigger up through
    ``async_get_capabilities`` (the name used by the dispatcher of recent
    releases) while the automation tests and older releases use
    :func:`async_get_trigger_capabilities`; both names are the very same
    coroutine so that either of them works.
    """
    return await async_get_trigger_capabilities(hass, config)


async def async_attach_trigger(
    hass: HomeAssistant,
    config: ConfigType,
    action: TriggerActionType,
    trigger_info: TriggerInfo,
) -> CALLBACK_TYPE:
    """Attach one device trigger of this integration."""
    if config[CONF_TYPE] == TRIGGER_TYPE_CHANGED_STATES:
        return await entity_device_automation.async_attach_trigger(
            hass, config, action, trigger_info
        )
    return await _async_attach_attribute_trigger(hass, config, action, trigger_info)


def _watched_attributes(config: ConfigType) -> list[str]:
    """Return the attribute names one attribute trigger watches."""
    raw = config.get(CONF_ATTRIBUTES) or []
    if isinstance(raw, str):
        return [raw]
    return [str(name) for name in cv.ensure_list(raw)]


def _attribute_snapshot(state: State | None) -> dict[str, Any] | None:
    """Return the attributes of *state* or ``None`` when there is no state."""
    if state is None:
        return None
    return dict(state.attributes)


async def _async_attach_attribute_trigger(
    hass: HomeAssistant,
    config: ConfigType,
    action: TriggerActionType,
    trigger_info: TriggerInfo,
) -> CALLBACK_TYPE:
    """Fire the action when a watched attribute of the entity changed."""
    entity_id = str(config[CONF_ENTITY_ID])
    watched = _watched_attributes(config)
    conditions = async_conditions_from_config(
        hass,
        list(config.get(cv.CONF_CONDITIONS, [])),
        _LOGGER,
        f"multi_mqtt attribute trigger of {entity_id}",
    )
    snapshot: dict[str, dict[str, Any] | None] = {
        entity_id: _attribute_snapshot(hass.states.get(entity_id))
    }
    template_variables: TriggerData = {
        "trigger": trigger_info["trigger_data"],
        "condition": "device_trigger",
        "now": dt_util.utcnow(),
    }

    @callback
    def _handle_event(event: Event[EventStateChangedData]) -> None:
        """Dispatch the action once a watched attribute really changed."""
        new_attributes = _attribute_snapshot(event.data["new_state"])
        old_attributes = snapshot.get(entity_id)
        snapshot[entity_id] = new_attributes
        if new_attributes is None or old_attributes is None:
            return
        if event.data["new_state"].state in (STATE_UNKNOWN, STATE_UNAVAILABLE):
            return
        changed = {
            name: new_attributes[name]
            for name in watched
            if name in new_attributes
            and old_attributes.get(name) != new_attributes[name]
        }
        if not changed:
            return
        if not conditions(template_variables):
            return
        payload: dict[str, Any] = {
            "wait": None,
            "trigger": {
                **trigger_info["trigger_data"],
                "variables": {ATTR_ATTRIBUTES: changed},
            },
        }
        hass.async_create_task(
            action(variables=payload, context=event.context), eager_start=True
        )

    return async_track_attribute_changes(hass, entity_id, _handle_event, watched)


@callback
def async_track_attribute_changes(
    hass: HomeAssistant,
    entity_id: str,
    action: Any,
    watched: list[str],
) -> CALLBACK_TYPE:
    """Call *action* when one of *watched* attributes of *entity_id* changed.

    The first message of an entity only seeds the snapshot, so an entity that
    just came online does not fire a change for attributes it always had.
    """
    del watched  # the callback filters itself; kept for the public signature
    return hass.bus.async_listen(
        "state_changed",
        action,
        event_filter={entity_id},
    )


# ---------------------------------------------------------------------------
# actions
# ---------------------------------------------------------------------------
async def async_get_actions(
    hass: HomeAssistant, device_id: str
) -> list[dict[str, Any]]:
    """List the device actions of a device published by one hub."""
    actions: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entity_id in _entity_ids_for_device(hass, device_id):
        if entity_id in seen:
            continue
        config = _entity_config(hass, entity_id)
        if not config or not config.get(CONF_COMMAND_TOPIC):
            continue
        seen.add(entity_id)
        actions.append(
            {
                CONF_PLATFORM: "device",
                CONF_DEVICE_ID: device_id,
                CONF_DOMAIN: DOMAIN,
                CONF_ENTITY_ID: entity_id,
                CONF_TYPE: ACTION_TYPE_PUBLISH,
                "metadata": {},
            }
        )
    return actions


async def async_get_action_capabilities(
    hass: HomeAssistant, config: ConfigType
) -> dict[str, vol.Schema]:
    """List the extra fields of one action of this integration."""
    return {
        "extra_fields": vol.Schema(
            {
                vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
                vol.Optional(CONF_QOS, default=0): vol.All(
                    vol.Coerce(int), vol.In((0, 1, 2))
                ),
                vol.Optional(CONF_RETAIN, default=False): cv.boolean,
            }
        )
    }


async def async_validate_action_config(
    hass: HomeAssistant, config: ConfigType
) -> ConfigType:
    """Validate one device action of this integration.

    Entities of an entity platform domain (``switch``, ``fan``, ...) are handled
    by the generic device action of Home Assistant, which is what the official
    MQTT integration relies on as well; everything else is validated against
    :data:`ACTION_SCHEMA`.
    """
    domain = str(config.get(CONF_DOMAIN, DOMAIN))
    if domain in GENERIC_ACTION_PLATFORMS:
        return await async_validate_device_automation_config(
            hass, config, ACTION_SCHEMA, DeviceAutomationType.ACTION
        )
    validated = cast("ConfigType", ACTION_SCHEMA(config))
    entity_id = validated[CONF_ENTITY_ID]
    resolved = er.async_resolve_entity_id(er.async_get(hass), str(entity_id))
    if resolved is None:
        msg = f"Unknown entity {entity_id}"
        raise InvalidDeviceAutomationConfig(msg)
    validated[CONF_ENTITY_ID] = resolved
    return validated


async def async_call_action_from_config(
    hass: HomeAssistant,
    config: ConfigType,
    variables: dict[str, Any],
    context: Context | None,
) -> None:
    """Publish the payload of one device action on the hub of the device."""
    entity_id = str(config.get(CONF_ENTITY_ID) or "")
    topic = config.get(ATTR_TOPIC)
    if not topic:
        entity_config = _entity_config(hass, entity_id) if entity_id else None
        topic = (entity_config or {}).get(CONF_COMMAND_TOPIC)
    if not topic:
        msg = f"Entity {entity_id or config} has no command topic"
        raise InvalidDeviceAutomationConfig(msg)

    template_object = config.get(CONF_VALUE_TEMPLATE)
    payload = _payload_from_template(template_object, {**variables})
    if isinstance(payload, (dict, list)):
        payload = _dump_json(payload)

    hub = _hub_for_entity(hass, entity_id)
    if hub is None:
        msg = f"No Multi MQTT hub owns entity {entity_id or '<unknown>'}"
        raise InvalidDeviceAutomationConfig(msg)
    await hub.async_publish(
        str(topic),
        payload,
        qos=int(config.get(CONF_QOS, 0)),
        retain=bool(config.get(CONF_RETAIN, False)),
    )


def _dump_json(value: Any) -> str:
    """Return *value* as compact JSON."""
    return json.dumps(value, default=str)


# ---------------------------------------------------------------------------
# conditions
# ---------------------------------------------------------------------------
async def async_get_conditions(
    hass: HomeAssistant, device_id: str
) -> list[dict[str, Any]]:
    """List the device conditions of a device published by one hub.

    The state of a Multi MQTT entity is checked with the plain ``state``
    condition of Home Assistant, so this integration does not add conditions of
    its own; the empty list keeps the automation editor honest about it.
    """
    del hass, device_id
    return []


async def async_get_condition_capabilities(
    hass: HomeAssistant, config: ConfigType
) -> dict[str, vol.Schema]:
    """List the extra fields of one condition of this integration."""
    return {"extra_fields": vol.Schema({})}


__all__ = [
    "ACTION_SCHEMA",
    "CONDITION_SCHEMA",
    "TRIGGER_SCHEMA",
    "TRIGGER_TYPES",
    "async_attach_trigger",
    "async_call_action_from_config",
    "async_get_action_capabilities",
    "async_get_actions",
    "async_get_capabilities",
    "async_get_condition_capabilities",
    "async_get_conditions",
    "async_get_trigger_capabilities",
    "async_get_triggers",
    "async_validate_action_config",
    "async_validate_trigger_config",
]
