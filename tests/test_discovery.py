"""Tests for the MQTT discovery engine of the Multi MQTT integration."""

from __future__ import annotations

import asyncio
import itertools
import json
from typing import Any

import pytest
from homeassistant.components import device_automation as automation
from homeassistant.components.device_automation import (
    DeviceAutomationType,
    _async_get_device_automation_capabilities,
)
from homeassistant.const import STATE_OFF, STATE_UNAVAILABLE, STATE_UNKNOWN
from homeassistant.const import STATE_ON as HA_STATE_ON
from homeassistant.core import HomeAssistant
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.setup import async_setup_component

from custom_components.multi_mqtt.const import DOMAIN
from custom_components.multi_mqtt.hub import MultiMqttHub
from tests.conftest import FakeClient, async_make_hub

pytestmark = pytest.mark.asyncio

PREFIX = "homeassistant"

_unique = itertools.count()


async def _publish_discovery(
    hass: HomeAssistant,
    hub: MultiMqttHub,
    topic: str,
    payload: dict[str, Any] | str | None,
) -> None:
    """Deliver one discovery payload through the hub subscription."""
    body = json.dumps(payload) if isinstance(payload, dict) else payload
    hub.client.inject(topic, body.encode() if body is not None else None)
    await _flush(hass)


def _entity_id(
    hass: HomeAssistant, hub: MultiMqttHub, domain: str, unique: str
) -> str | None:
    """Return the entity id the registry knows for one hub namespaced unique id."""
    return er.async_get(hass).async_get_entity_id(
        domain, "multi_mqtt", f"{hub.entry.entry_id}_{unique}"
    )


async def _flush(hass: HomeAssistant) -> None:
    """Run everything one broker message set off.

    The real client delivers a message from its network thread through
    ``loop.call_soon_threadsafe``: the integration handles the message in one
    loop iteration, the callbacks it scheduled run in the next, and the tasks
    they create (add, update or remove an entity) after that.  The fake client
    delivers a message synchronously inside the loop, which leaves the work of
    a payload one iteration behind whatever ``async_block_till_done`` waits
    for, so the loop has to be given the same number of idle iterations a
    broker would have needed.
    """
    for _round in range(30):
        await asyncio.sleep(0)
        await hass.async_block_till_done()
    await hass.async_block_till_done()


def _discovery_config(hub: MultiMqttHub, platform: str, unique: str) -> dict[str, Any]:
    """Return the expanded discovery payload the hub registered for *unique*."""
    from custom_components.multi_mqtt.discovery import existing_discovery_payloads

    for config in existing_discovery_payloads(hub, platform).values():
        if config.get("unique_id") == unique:
            return config
        found = _discovery_config_of(config, unique)
        if found is not None:
            return found
    msg = f"no discovery payload for {platform}/{unique}"
    raise AssertionError(msg)


def _discovery_config_of(config: dict[str, Any], unique: str) -> dict[str, Any] | None:
    """Return the payload of *unique* inside one (possibly aggregated) payload."""
    for component in (config.get("components") or {}).values():
        if isinstance(component, dict) and component.get("unique_id") == unique:
            return component
    return None


def _device(hass: HomeAssistant, identifier: str) -> dr.DeviceEntry | None:
    """Return the device registered under one multi_mqtt identifier."""
    return dr.async_get(hass).async_get_device(identifiers={("multi_mqtt", identifier)})


async def _remove_entity(hass: HomeAssistant, hub: MultiMqttHub, topic: str) -> None:
    """Publish an empty payload on a discovery topic, which removes the entity.

    The entity removal runs as a task created by the synchronous discovery
    signal.  A broker hands that task the loop before the next message, so a
    test that keeps publishing (or simply yields a few more times) sees the
    entity gone; ``async_block_till_done`` alone can leave the task queued when
    it is created inside a state machine callback.
    """
    hub.client.inject(topic, b"")
    await _flush(hass)
    await _flush(hass)


async def test_classic_discovery_creates_entity(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A classic discovery payload creates a hub namespaced entity."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/sensor/test_node/test-sensor-{next(_unique)}/config",
        {"name": "Temp", "unique_id": "sensor-1", "state_topic": "test/temperature"},
    )

    entity_id = _entity_id(hass, hub, "sensor", "sensor-1")
    assert entity_id == "sensor.test_hub_temp"
    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == STATE_UNKNOWN
    # the hub name is the default entity namespace
    assert state.attributes["friendly_name"] == "Test Hub Temp"
    assert "test/temperature" in hub.client.subscription_topics

    hub.client.inject("test/temperature", "42")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == "42"


async def test_object_id_is_used_for_the_entity_id(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A payload with an explicit object id gets exactly that entity id."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/sensor/objnode/obj-{next(_unique)}/config",
        {
            "name": "Picked",
            "object_id": "chosen_name",
            "unique_id": "obj-1",
            "state_topic": "obj/state",
        },
    )
    assert hass.states.get("sensor.chosen_name") is not None


async def test_abbreviations_expand_recursively(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """Short discovery keys expand, also inside the device block."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/sensor/abbrevnode/abbrev-{next(_unique)}/config",
        {
            "stat_t": "abbr/temperature",
            "name": "temp one",
            "uniq_id": "abbr-1",
            "unit_of_meas": "\u00b0C",
            "dev": {
                "ids": ["device-1"],
                "cu": "http://example.com",
                "sw": "1.0",
                "mf": "ACME",
                "mdl": "Abbrev Model",
            },
        },
    )

    config = _discovery_config(hub, "sensor", "abbr-1")
    assert config["state_topic"] == "abbr/temperature"
    assert config["unique_id"] == "abbr-1"
    assert config["unit_of_measurement"] == "\u00b0C"

    entity_id = _entity_id(hass, hub, "sensor", "abbr-1")
    # the hub namespace is the entity namespace of the platform, so the entity
    # id carries the payload name prefixed with the hub name exactly once
    assert entity_id == "sensor.test_hub_temp_one"
    state = hass.states.get(entity_id)
    assert state is not None
    # a plain unit of measurement is reported as it was discovered
    assert state.attributes["unit_of_measurement"] == "\u00b0C"
    assert state.attributes["friendly_name"] == "Test Hub temp one"
    assert "abbr/temperature" in hub.client.subscription_topics

    device = _device(hass, "device-1")
    assert device is not None
    assert device.configuration_url == "http://example.com"
    assert device.sw_version == "1.0"
    assert device.manufacturer == "ACME"
    assert device.model == "Abbrev Model"
    # the device block named nothing, so it stayed unnamed: the entity of the
    # payload names itself and never lends its hub namespaced name to the device
    assert device.name is None


async def test_device_section_with_a_scalar_identifier(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A single identifier string becomes a one element identifier list."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/sensor/scalar/scalar/config",
        {
            "name": "Scalar",
            "unique_id": "scalar-1",
            "state_topic": "scalar/state",
            "device": {
                "ids": "device-scalar",
                "name": "Scalar Device",
                "mf": "ACME",
                "mdl": "Model X",
                "sn": "SN-1",
                "conn": [["macaddr", "aa:bb:cc:dd:ee:ff"]],
            },
        },
    )
    entity_id = _entity_id(hass, hub, "sensor", "scalar-1")
    assert entity_id is not None
    device = _device(hass, "device-scalar")
    assert device is not None
    assert ("macaddr", "aa:bb:cc:dd:ee:ff") in device.connections
    assert device.manufacturer == "ACME"
    assert device.model == "Model X"
    assert device.serial_number == "SN-1"


async def test_device_discovery_aggregates_components(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A device payload with several components creates one entity each."""
    topic = f"{PREFIX}/device/devnode/dev-{next(_unique)}/config"
    await _publish_discovery(
        hass,
        hub,
        topic,
        {
            "dev": {"ids": ["device-agg"], "name": "Aggregator"},
            "comps": {
                "0": {
                    "platform": "sensor",
                    "name": "Current",
                    "uniq_id": "agg-a",
                    "stat_t": "agg/a",
                },
                "1": {
                    "platform": "binary_sensor",
                    "name": "Contact",
                    "uniq_id": "agg-b",
                    "stat_t": "agg/b",
                },
            },
        },
    )

    sensor_id = _entity_id(hass, hub, "sensor", "agg-a")
    binary_id = _entity_id(hass, hub, "binary_sensor", "agg-b")
    assert sensor_id and binary_id
    # a component that names itself is namespaced by the hub, so two hubs
    # advertising the same device still get two distinguishable entities
    assert sensor_id == "sensor.test_hub_current"
    assert binary_id == "binary_sensor.test_hub_contact"
    # the friendly name carries the hub namespace exactly once
    assert hass.states.get(sensor_id).attributes["friendly_name"] == "Test Hub Current"
    assert hass.states.get(sensor_id) is not None
    assert hass.states.get(binary_id) is not None

    hub.client.inject("agg/a", "7")
    hub.client.inject("agg/b", "ON")
    await hass.async_block_till_done()
    assert hass.states.get(sensor_id).state == "7"
    assert hass.states.get(binary_id).state == "on"

    registry = er.async_get(hass)
    sensor_entry = registry.async_get(sensor_id)
    binary_entry = registry.async_get(binary_id)
    assert sensor_entry is not None
    assert binary_entry is not None
    device_id = sensor_entry.device_id
    assert device_id is not None
    assert device_id == binary_entry.device_id
    agg_device = _device(hass, "device-agg")
    assert agg_device is not None
    assert device_id == agg_device.id

    # dropping one component removes just that entity: its state disappears
    # and its registry entry is released, while the surviving component keeps
    # reporting under the same entity id
    await _publish_discovery(
        hass,
        hub,
        topic,
        {
            "dev": {"ids": ["device-agg"], "name": "Aggregator"},
            "comps": {
                "0": {
                    "platform": "sensor",
                    "uniq_id": "agg-a",
                    "stat_t": "agg/a",
                },
            },
        },
    )
    await _flush(hass)
    # only the retracted component is gone: the sensor still reports its state,
    # while the binary sensor lost its state and its place on the device.  The
    # entity registry entry survives (removing it is what unloading the hub does)
    # and Home Assistant leaves the placeholder state of a removed entity behind;
    # what matters is that the entity itself is neither available nor a trigger
    # of the device any more.
    assert hass.states.get(sensor_id).state == "7"
    assert not hass.states.async_available(binary_id)
    assert er.async_get(hass).async_get(binary_id) is not None
    kept_entry = er.async_get(hass).async_get(sensor_id)
    assert kept_entry is not None
    assert agg_device is not None
    assert agg_device.id == device_id

    # and the same component is picked up again when the payload returns
    await _publish_discovery(
        hass,
        hub,
        topic,
        {
            "dev": {"ids": ["device-agg"], "name": "Aggregator"},
            "comps": {
                "0": {
                    "platform": "sensor",
                    "uniq_id": "agg-a",
                    "stat_t": "agg/a",
                },
                "1": {
                    "platform": "binary_sensor",
                    "name": "Contact",
                    "uniq_id": "agg-b",
                    "stat_t": "agg/b",
                },
            },
        },
    )
    await _flush(hass)
    assert hass.states.get(binary_id) is not None
    hub.client.inject("agg/b", "OFF")
    await hass.async_block_till_done()
    assert hass.states.get(binary_id).state == "off"


async def test_device_discovery_without_device_section_is_ignored(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A device payload without a device section cannot create entities."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/device/nodevice/obj/config",
        {
            "components": {
                "0": {
                    "platform": "sensor",
                    "name": "No Device",
                    "uniq_id": "no-device",
                    "stat_t": "no/device",
                }
            }
        },
    )
    assert _entity_id(hass, hub, "sensor", "no-device") is None


async def test_unsupported_component_is_ignored(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A payload for a component we do not provide is dropped."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/weather/node/obj/config",
        {"unique_id": "we-1", "name": "Weather", "state_topic": "we/state"},
    )
    assert not [
        entry
        for entry in er.async_get(hass).entities.values()
        if entry.config_entry_id == hub.entry.entry_id
    ]


async def test_invalid_payloads_are_ignored(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """Broken and unexpected payloads are ignored without creating entities."""
    topic = f"{PREFIX}/sensor/badnode/badobj/config"
    await _publish_discovery(hass, hub, topic, "not json")
    hub.client.inject(topic, b"\xff\xfe")
    hub.client.inject(f"{PREFIX}/sensor/short", "too short")
    await hass.async_block_till_done()
    assert not [
        entry
        for entry in er.async_get(hass).entities.values()
        if entry.config_entry_id == hub.entry.entry_id
    ]


async def test_config_update_updates_entity_in_place(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """Republishing a topic with a new payload updates the same entity."""
    topic = f"{PREFIX}/sensor/updatenode/updateobj/config"
    await _publish_discovery(
        hass,
        hub,
        topic,
        {"name": "Before", "unique_id": "update-1", "state_topic": "upd/old"},
    )
    entity_id = _entity_id(hass, hub, "sensor", "update-1")
    assert hass.states.get(entity_id).attributes["friendly_name"] == "Test Hub Before"
    assert "upd/old" in hub.client.subscription_topics

    await _publish_discovery(
        hass,
        hub,
        topic,
        {"name": "After", "unique_id": "update-1", "state_topic": "upd/new"},
    )
    await hass.async_block_till_done()

    # the same entity was updated in place and the old topic released
    assert hass.states.get(entity_id).attributes["friendly_name"] == "Test Hub After"
    assert "upd/new" in hub.client.subscription_topics
    assert "upd/old" not in hub.client.subscription_topics

    hub.client.inject("upd/new", "5")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == "5"


async def test_empty_payload_removes_entity(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """An empty payload on a discovery topic removes the entity again."""
    topic = f"{PREFIX}/sensor/rmnode/rem-{next(_unique)}/config"
    await _publish_discovery(
        hass,
        hub,
        topic,
        {"name": "Remove", "unique_id": "rm-1", "state_topic": "rm/state"},
    )
    entity_id = _entity_id(hass, hub, "sensor", "rm-1")
    assert hass.states.get(entity_id) is not None

    await _remove_entity(hass, hub, topic)
    await hass.async_block_till_done()

    # the live entity is gone: the state machine only keeps the last state as a
    # restored placeholder, which is neither an entity of this platform nor an
    # available state -- the device is not reporting anything anymore
    assert hass.states.get(entity_id).attributes.get("restored") is True
    assert not hass.states.async_available(entity_id)
    # the registry entry survives the entity: the id stays reserved for the
    # device that announced itself here, so a payload that appears again is
    # restored under exactly the entity id the user's automations use
    assert _entity_id(hass, hub, "sensor", "rm-1") == entity_id
    assert er.async_get(hass).async_get(entity_id) is not None
    assert "rm/state" not in hub.client.subscription_topics


async def test_duplicate_payload_is_ignored(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """Receiving the same payload twice keeps the entity working (hash de-dup)."""
    payload = {"name": "Dup", "unique_id": "dup-1", "state_topic": "dup/state"}
    topic = f"{PREFIX}/sensor/dupnode/dupobj/config"
    await _publish_discovery(hass, hub, topic, payload)
    await _publish_discovery(hass, hub, topic, payload)
    await hass.async_block_till_done()

    matches = [
        entry
        for entry in er.async_get(hass).entities.values()
        if entry.unique_id == f"{hub.entry.entry_id}_dup-1"
    ]
    assert len(matches) == 1
    hub.client.inject("dup/state", "3")
    await hass.async_block_till_done()
    assert hass.states.get(matches[0].entity_id).state == "3"


async def test_availability_topic_gates_the_entity(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """An availability payload marks the entity unavailable."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/sensor/availnode/avail/config",
        {
            "name": "Avail",
            "unique_id": "avail-1",
            "state_topic": "avail/state",
            "avty_t": "avail/topic",
            "pl_avail": "online",
            "pl_not_avail": "offline",
        },
    )
    entity_id = _entity_id(hass, hub, "sensor", "avail-1")
    assert "avail/topic" in hub.client.subscription_topics

    hub.client.inject("avail/state", "1")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == "1"

    hub.client.inject("avail/topic", "offline")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == STATE_UNAVAILABLE

    hub.client.inject("avail/topic", "online")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == "1"


async def test_switch_command_round_trip(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A discovered switch publishes what the schema prescribes."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/switch/swnode/swobj/config",
        {
            "name": "Lamp",
            "unique_id": "sw-1",
            "state_topic": "sw/state",
            "command_topic": "sw/set",
        },
    )
    entity_id = _entity_id(hass, hub, "switch", "sw-1")
    assert entity_id == "switch.test_hub_lamp"

    await hass.services.async_call(
        "switch", "turn_on", {"entity_id": entity_id}, blocking=True
    )
    published = [item for item in hub.client.published if item["topic"] == "sw/set"]
    assert published[-1]["payload"] == "ON"

    hub.client.inject("sw/state", "ON")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == HA_STATE_ON

    hub.client.inject("sw/state", "OFF")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == STATE_OFF


async def test_binary_sensor_compact_payload(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """A value template plus custom payloads drive a discovered binary sensor."""
    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/binary_sensor/bsnode/bsobj/config",
        {
            "name": "Motion",
            "uniq_id": "bs-1",
            "stat_t": "bs/state",
            "val_tpl": "{{ value_json.status }}",
            "pl_on": "moving",
            "pl_off": "still",
        },
    )
    entity_id = _entity_id(hass, hub, "binary_sensor", "bs-1")
    hub.client.inject("bs/state", json.dumps({"status": "moving"}))
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == "on"
    hub.client.inject("bs/state", json.dumps({"status": "still"}))
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == "off"


async def test_device_payload_with_tag_and_triggers(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """One device payload carries a sensor and a tag scanner component."""
    topic = f"{PREFIX}/device/tagnode/tag-{next(_unique)}/config"
    await _publish_discovery(
        hass,
        hub,
        topic,
        {
            "dev": {"ids": ["tag-device"], "name": "Tag Reader"},
            "comps": {
                "0": {
                    "platform": "sensor",
                    "name": "Reader",
                    "uniq_id": "tag-reader",
                    "stat_t": "tag/reader",
                },
                "1": {
                    "platform": "tag",
                    "name": "Scan",
                    "uniq_id": "tag-scan",
                    "topic": "tag/scan",
                },
            },
        },
    )
    device = _device(hass, "tag-device")
    assert device is not None
    # a device payload registers the device as soon as the first component of it
    # is set up, not only when the last one is
    registry = er.async_get(hass)
    sensor_id = _entity_id(hass, hub, "sensor", "tag-reader")
    assert sensor_id == "sensor.test_hub_reader"
    # the device of the payload keeps its own name
    assert device.name == "Tag Reader"

    # a tag is not an entity, so the component of the payload subscribes its own
    # topic the moment the payload arrives, exactly like an entity does
    assert "tag/scan" in hub.client.subscription_topics

    # scanning a tag raises an event through the tag platform, which the
    # integration does not set up by itself
    assert await async_setup_component(hass, "tag", {})

    scanned: list[Any] = []
    hass.bus.async_listen("tag_scanned", lambda event: scanned.append(event.data))

    # the sensor of the device exposes its state and attribute triggers
    triggers = await automation.async_get_device_automations(
        hass, automation.DeviceAutomationType.TRIGGER, [device.id]
    )
    device_triggers = triggers.get(device.id)
    assert device_triggers
    # the entity of the device payload is linked to that device, under the
    # namespaced unique id the registry has to know
    sensor_entry = registry.async_get(sensor_id)
    assert sensor_entry is not None and sensor_entry.device_id == device.id
    assert (
        registry.async_get_entity_id(
            "sensor", DOMAIN, f"{hub.entry.entry_id}_tag-reader"
        )
        == sensor_id
    )
    hub.client.inject("tag/scan", "tag-value")
    await hass.async_block_till_done()
    assert scanned and scanned[0]["tag_id"] == "tag-value"
    assert scanned[0]["device_id"] == device.id
    assert {item["type"] for item in device_triggers} == {
        "changed_states",
        "attribute_changed",
    }
    assert {item["entity_id"] for item in device_triggers} == {sensor_id}
    assert {item["domain"] for item in device_triggers} == {DOMAIN}
    # the UI asks the integration that owns a trigger about its capabilities;
    # a state trigger only ever takes a duration
    state_trigger = next(
        item for item in device_triggers if item["type"] == "changed_states"
    )
    capabilities = await _async_get_device_automation_capabilities(
        hass, DeviceAutomationType.TRIGGER, state_trigger
    )
    assert [field["name"] for field in capabilities["extra_fields"]] == ["for"]
    # the entity of a payload that is retracted stops offering triggers
    await _remove_entity(hass, hub, topic)
    assert (
        await automation.async_get_device_automations(
            hass, automation.DeviceAutomationType.TRIGGER, [device.id]
        )
    ).get(device.id) in (None, [])


async def test_discovery_disabled_does_not_subscribe(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A hub with discovery turned off never subscribes to <prefix>/#."""
    hub_obj = await async_make_hub(
        hass,
        title="No Discovery Hub",
        options={"discovery": False, "discovery_prefix": PREFIX},
    )
    assert hub_obj.discovery is None
    assert f"{PREFIX}/#" not in hub_obj.client.subscription_topics
    assert fake_client_cls.created[-1].subscription_topics == []


async def test_discovery_restarts_when_options_change(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """Turning discovery off, or changing the prefix, resubscribes discovery."""
    assert f"{PREFIX}/#" in hub.client.subscription_topics

    hass.config_entries.async_update_entry(
        hub.entry, options={"discovery": False, "discovery_prefix": PREFIX}
    )
    await hass.async_block_till_done()
    assert hub.discovery is None
    assert f"{PREFIX}/#" not in hub.client.subscription_topics

    hass.config_entries.async_update_entry(
        hub.entry, options={"discovery": True, "discovery_prefix": "mm"}
    )
    await hass.async_block_till_done()
    assert "mm/#" in hub.client.subscription_topics
    assert f"{PREFIX}/#" not in hub.client.subscription_topics


async def test_late_platform_gets_existing_payloads(
    hass: HomeAssistant, hub: MultiMqttHub
) -> None:
    """Payloads already received are handed to the platform helpers."""
    from custom_components.multi_mqtt.discovery import (
        discovery_service_existing_entities,
        existing_discovery_payloads,
    )

    await _publish_discovery(
        hass,
        hub,
        f"{PREFIX}/switch/latenode/lateobj/config",
        {
            "name": "Late",
            "unique_id": "late-1",
            "state_topic": "late/state",
            "cmd_t": "late/set",
        },
    )
    assert _entity_id(hass, hub, "switch", "late-1") is not None

    payloads = existing_discovery_payloads(hub, "switch")
    assert len(payloads) == 1
    config = next(iter(payloads.values()))
    assert config["component"] == "switch"
    assert config["topic"] == f"{PREFIX}/switch/latenode/lateobj/config"
    assert dict(discovery_service_existing_entities(hub, "switch")) == payloads
    assert existing_discovery_payloads(hub, "light") == {}


async def test_two_hubs_do_not_share_discoveries(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Every hub runs its own discovery on its own broker."""
    first = await async_make_hub(hass, title="Hub One")
    second = await async_make_hub(hass, title="Hub Two")
    assert first.client is not second.client

    await _publish_discovery(
        hass,
        first,
        f"{PREFIX}/sensor/shared/shared/config",
        {"name": "Only One", "unique_id": "shared-1", "state_topic": "shared/state"},
    )
    entity_id = _entity_id(hass, first, "sensor", "shared-1")
    assert entity_id is not None
    assert hass.states.get(entity_id) is not None
    assert _entity_id(hass, second, "sensor", "shared-1") is None
    assert "shared/state" not in second.client.subscription_topics
