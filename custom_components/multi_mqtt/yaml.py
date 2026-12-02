"""The ``multi_mqtt:`` YAML configuration.

The YAML block is a list of hub blocks::

    multi_mqtt:
      - hub: living-room              # hub name (entry title) or entry id
        sensor:
          - name: Temperature
            state_topic: home/temperature
            unique_id: livingroom-temp
        switch:
          - name: Lamp
            state_topic: home/lamp/state
            command_topic: home/lamp/set

Each platform section is a list of entity configurations handed to that
platform, so the platform module itself decides how one block becomes entities
(including device automations and tag scanners, which are not entity
platforms).

A hub block can be processed before its config entry is loaded (the YAML
configuration is set up before entries), so blocks whose hub is not ready yet
are parked in ``hass.data`` and injected by :func:`async_inject_pending`.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import timedelta
from typing import Any, Final, cast

import voluptuous as vol
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.entity_platform import EntityPlatform
from homeassistant.helpers.singleton import singleton
from homeassistant.helpers.typing import ConfigType
from homeassistant.loader import async_get_integration

from .config_schema import CONF_HUB, validate_config
from .const import (
    CONF_ENTITIES,
    CONF_ENTITY_HASH,
    CONF_UNIQUE_ID,
    DATA_ENTITY_HANDLES,
    DATA_HUBS,
    DATA_YAML,
    DOMAIN,
)
from .entity import yaml_hash
from .hub import MultiMqttHub
from .voluptuous_compat import humanize_error

_NO_SCAN_INTERVAL = timedelta(seconds=0)

_LOGGER = logging.getLogger(__name__)

#: Platform names a hub cannot carry as an entity block.  These are not entity
#: platforms: their modules keep a record of the block instead of creating one
#: entity per block, so the shared entity loader only stores them.
UI_ONLY_PLATFORMS: Final[tuple[str, ...]] = ("device_automation", "tag")

#: Platform names a YAML hub block may carry.  ``device_automation`` and
#: ``tag`` are loaded through their own module, every other name is an entity
#: platform and reaches the platform through ``async_setup_platform``.
YAML_PLATFORMS: Final[tuple[str, ...]] = (
    "alarm_control_panel",
    "binary_sensor",
    "button",
    "camera",
    "climate",
    "cover",
    "device_automation",
    "device_tracker",
    "event",
    "fan",
    "image",
    "lawn_mower",
    "light",
    "lock",
    "notify",
    "number",
    "scene",
    "select",
    "sensor",
    "siren",
    "switch",
    "tag",
    "text",
    "update",
    "vacuum",
    "valve",
    "water_heater",
    "humidifier",
)

#: One hub block: the hub selector plus any number of platform sections.
YAML_HUB_SCHEMA: Final = vol.Schema(
    {
        vol.Required(CONF_HUB): cv.string,
        **dict.fromkeys(YAML_PLATFORMS, cv.ensure_list),
    },
    extra=vol.ALLOW_EXTRA,
)

#: The whole ``multi_mqtt:`` YAML block.
YAML_SCHEMA: Final = vol.All(cv.ensure_list, [YAML_HUB_SCHEMA])


class YamlHubNotFoundError(HomeAssistantError):
    """Raised when a YAML block names a hub that is not set up (yet)."""


@singleton(f"{DOMAIN}.{DATA_YAML}")
def _yaml_store(hass: HomeAssistant) -> dict[str, Any]:
    """Return (creating when needed) the YAML bookkeeping of this integration.

    ``by_hub`` maps a hub id to the platform configurations that belong to it
    ``pending`` holds the blocks whose hub is not set up yet, keyed by the
    selector the user wrote, so the hub can pick them up when it appears.

    The store is a singleton rather than a hand-rolled slot of ``hass.data``:
    the module keeps a private name for it (the official MQTT integration does
    the same with its ``DATA_CONFIG``), and a test that replaces the whole
    integration namespace still sees one coherent record.
    """
    return {"by_hub": {}, "pending": {}, "unsub": {}}


def _handle_store(hass: HomeAssistant) -> dict[str, Any]:
    """Return (creating when needed) the platform objects created per hub.

    Keyed by hub id and then by platform name.  Entities created from YAML and
    entities the UI added share these handles: one :class:`EntityPlatform` per
    hub and platform, because a second object for the same platform would set
    up the same entities twice.
    """
    handles = hass.data.get(DATA_ENTITY_HANDLES)
    if not isinstance(handles, dict):
        handles = hass.data[DATA_ENTITY_HANDLES] = {}
    return cast("dict[str, Any]", handles)


def hub_by_selector(hass: HomeAssistant, selector: str) -> MultiMqttHub | None:
    """Return the hub named *selector* (hub name first, entry id second)."""
    hubs = hass.data.get(DATA_HUBS) or {}
    for hub in hubs.values():
        if isinstance(hub, MultiMqttHub) and selector in {hub.name, hub.hub_id}:
            return hub
    return None


def platform_configs_by_hub(hass: HomeAssistant, hub: MultiMqttHub) -> dict[str, Any]:
    """Return every stored platform configuration of *hub* (a plain mapping)."""
    platforms = _merged_platform_configs(hass, hub)
    return {
        platform: _as_config_list(configs)
        for platform, configs in platforms.items()
        if platform in YAML_PLATFORMS
    }


def platform_configs_for(hub: MultiMqttHub, platform: str) -> list[ConfigType]:
    """Return the stored configurations of one platform of one hub.

    The YAML blocks of the hub and the entities the UI added are handed to the
    platform the same way, so this returns both (the UI ones last).
    """
    platforms = _merged_platform_configs(hub.hass, hub)
    configs = platforms.get(platform) or []
    return [dict(config) for config in configs if isinstance(config, Mapping)]


def _merged_platform_configs(
    hass: HomeAssistant, hub: MultiMqttHub
) -> dict[str, list[ConfigType]]:
    """Return the YAML blocks of *hub* with the UI entities appended.

    A UI entity is stored by hash so that editing or removing one stays possible
    after a restart; the blocks are flattened back into the shape the YAML path
    uses, which keeps one loader for both sources.  The hash travels with each
    block so the bookkeeping of the platform can name it (see
    :func:`_stored_yaml_blocks`).
    """
    yaml = _yaml_store(hass)
    platforms = {
        platform: _as_config_list(configs)
        for platform, configs in (yaml["by_hub"].get(hub.hub_id) or {}).items()
    }
    for platform, blocks in _ui_blocks(hass, hub):
        platforms.setdefault(platform, []).extend(blocks)
    return platforms


def _ui_blocks(
    hass: HomeAssistant, hub: MultiMqttHub
) -> list[tuple[str, list[ConfigType]]]:
    """Return the entity blocks the UI stored in the options of *hub*.

    The blocks are validated on their way out as well: an option written by an
    older release, or edited by hand, must not take the whole hub down, so a
    block the platform refuses is logged and dropped.
    """
    stored = (hub.options or {}).get(CONF_ENTITIES) or {}
    if not isinstance(stored, Mapping):
        return []
    out: list[tuple[str, list[ConfigType]]] = []
    for platform_name in YAML_PLATFORMS:
        blocks: list[ConfigType] = []
        for entity in stored.get(platform_name) or []:
            if not isinstance(entity, Mapping):
                continue
            block = dict(entity)
            block_hash = (
                str(block.get(CONF_ENTITY_HASH) or "")
                or str(block.get(CONF_UNIQUE_ID) or "")
                or yaml_hash(block)
            )
            try:
                validated = validate_config(platform_name, block)
            except vol.Invalid as err:
                _LOGGER.warning(
                    "Ignoring the stored multi_mqtt %s entity of hub %s: %s",
                    platform_name,
                    hub.name,
                    humanize_error(block, err),
                )
                continue
            validated[CONF_ENTITY_HASH] = block_hash
            blocks.append(validated)
        if blocks:
            out.append((platform_name, blocks))
    return out


async def async_setup_yaml_configuration(
    hass: HomeAssistant, config: ConfigType | None
) -> None:
    """Validate and store the ``multi_mqtt:`` block of configuration.yaml."""
    yaml = _yaml_store(hass)
    _store_platform_blocks(hass, yaml, _yaml_blocks(config))


def _yaml_blocks(config: ConfigType | None) -> list[ConfigType]:
    """Validate the ``multi_mqtt:`` value of configuration.yaml."""
    raw = (config or {}).get(DOMAIN)
    if raw is None:
        return []
    try:
        return [dict(block) for block in YAML_SCHEMA(raw)]
    except vol.Invalid as err:
        raise HomeAssistantError(
            f"Invalid multi_mqtt YAML configuration: {humanize_error(raw, err)}"
        ) from err


async def async_reload_yaml_config(
    hass: HomeAssistant, config: ConfigType | None
) -> None:
    """Apply a freshly read YAML configuration (used by ``multi_mqtt.reload``).

    Only the YAML half is re-read: the entities the UI added live in the options
    of their entry, so they are handed back to the platforms from there instead
    of being thrown away with the YAML blocks.
    """
    yaml = _yaml_store(hass)
    yaml["by_hub"] = {}
    hubs = hass.data.get(DATA_HUBS) or {}
    for hub_id, handle in list(_handle_store(hass).items()):
        for platform in list(handle.values()):
            await platform.async_reset()
        handle.clear()
        hub = hubs.get(hub_id)
        if isinstance(hub, MultiMqttHub):
            _clear_yaml_bookkeeping(hass, hub, "")
    _store_platform_blocks(hass, yaml, _yaml_blocks(config))
    await async_apply_stored_config(hass)


def _store_platform_blocks(
    hass: HomeAssistant, yaml: dict[str, Any], blocks: list[ConfigType]
) -> None:
    """Record the YAML blocks of every hub without creating platforms yet.

    ``async_setup`` of an integration runs before its config entries are set up,
    so the hub a block names usually does not exist yet.  Every block is parked
    under its selector and resolved when it is applied: by
    :func:`async_apply_stored_config` for a hub that is already loaded, and by
    :func:`async_inject_pending` for a hub that appears later.  Resolving at
    apply time also keeps a block working after its hub has been renamed.
    """
    for block in blocks:
        selector = str(block.get(CONF_HUB))
        platforms = {
            platform: _as_config_list(block.get(platform, []))
            for platform in YAML_PLATFORMS
            if block.get(platform)
        }
        if unknown := [
            key for key in block if key != CONF_HUB and key not in YAML_PLATFORMS
        ]:
            _LOGGER.warning(
                "Ignoring unknown multi_mqtt YAML key(s) %s in the %s hub block",
                ", ".join(sorted(unknown)),
                selector,
            )
        _merge_platform_configs(yaml["pending"].setdefault(selector, {}), platforms)


async def async_apply_stored_config(hass: HomeAssistant) -> None:
    """Load the stored platform sections of every hub that is set up."""
    _async_inject_all_pending(hass)
    await _async_setup_ready_platforms(hass)


def _as_config_list(value: Any) -> list[ConfigType]:
    """Return *value* as a list of configuration dictionaries."""
    if isinstance(value, Mapping):
        return [dict(value)]
    if value is None:
        return []
    return [dict(item) for item in value if isinstance(item, Mapping)]


def _merge_platform_configs(
    target: dict[str, list[ConfigType]], platforms: dict[str, list[ConfigType]]
) -> None:
    """Append *platforms* to the stored configurations of one hub."""
    for platform, configs in platforms.items():
        target.setdefault(platform, []).extend(configs)


async def _async_setup_ready_platforms(hass: HomeAssistant) -> None:
    """Load the platform sections of every hub that is set up."""
    yaml = _yaml_store(hass)
    hubs = hass.data.get(DATA_HUBS) or {}
    for hub_id, platforms in list((yaml.get("by_hub") or {}).items()):
        hub = hubs.get(hub_id)
        if not isinstance(hub, MultiMqttHub):
            continue
        await async_load_platform_sections(hass, hub, platforms)


async def async_load_platform_sections(
    hass: HomeAssistant, hub: MultiMqttHub, platforms: Mapping[str, Any]
) -> None:
    """Load every stored platform section of *hub*.

    An entity platform is loaded by creating its :class:`EntityPlatform` and
    letting the platform module set up one entity per configuration block; the
    platform object is kept so a reload can remove the entities that vanished
    from the configuration.
    """
    yaml = _yaml_store(hass)
    book = yaml["by_hub"].setdefault(hub.hub_id, {})
    for platform_name in YAML_PLATFORMS:
        configs = _as_config_list(platforms.get(platform_name, []))
        if platform_name in UI_ONLY_PLATFORMS:
            # These are not entity platforms; their modules keep their own
            # registry and simply record the blocks.
            book[platform_name] = configs
            _LOGGER.debug(
                "Stored %s multi_mqtt %s block(s) for hub %s",
                len(configs),
                platform_name,
                hub.name,
            )
            continue
        if not configs and platform_name not in book:
            continue
        book[platform_name] = configs
        await _async_setup_entity_platform(hass, hub, platform_name, configs)


async def _async_setup_entity_platform(
    hass: HomeAssistant,
    hub: MultiMqttHub,
    platform_name: str,
    configs: list[ConfigType],
) -> None:
    """Set up one entity platform of *hub* from YAML configurations."""
    handles = _handle_store(hass).setdefault(hub.hub_id, {})
    previous: EntityPlatform | None = handles.get(platform_name)
    if previous is not None:
        await previous.async_reset()
        _clear_yaml_bookkeeping(hass, hub, platform_name)
    if not configs:
        handles.pop(platform_name, None)
        return
    try:
        integration = await async_get_integration(hass, DOMAIN)
        platform = await integration.async_get_platform(platform_name)
    except (ImportError, ValueError) as err:
        raise HomeAssistantError(
            f"Platform {DOMAIN}.{platform_name} is not available: {err}"
        ) from err
    entity_platform = EntityPlatform(
        hass=hass,
        logger=_LOGGER,
        domain=platform_name,
        platform_name=DOMAIN,
        platform=platform,
        scan_interval=_NO_SCAN_INTERVAL,
        entity_namespace=hub.entity_namespace,
    )
    handles[platform_name] = entity_platform
    setup = getattr(platform, "async_setup_platform_entities", None)
    if setup is None:
        _LOGGER.error(
            "Platform %s.%s cannot be configured through YAML",
            DOMAIN,
            platform_name,
        )
        return
    for config in configs:
        try:
            await setup(hass, hub.entry, config, entity_platform, platform_name)
        except Exception:
            _LOGGER.exception(
                "Error while setting up multi_mqtt %s from YAML for hub %s",
                platform_name,
                hub.name,
            )


def _clear_yaml_bookkeeping(
    hass: HomeAssistant, hub: MultiMqttHub, platform_name: str
) -> None:
    """Forget the YAML entities of *platform_name* after its platform reset.

    An empty platform name clears the bookkeeping of every platform of the hub:
    a reset that happened without the per-platform path (a full reload) has to
    leave no record behind, or an entity of a platform that is set up again would
    be handed a stale config.
    """
    from .entity import _platform_bookkeeping

    names = [platform_name] if platform_name else list(YAML_PLATFORMS)
    for name in names:
        book = _platform_bookkeeping(hass, name, hub.hub_id)
        book.pop("yaml", None)
        book.pop("entity_platform", None)


@callback
def _async_inject_all_pending(hass: HomeAssistant) -> None:
    """Resolve the parked block of every hub that is loaded."""
    for hub in list((hass.data.get(DATA_HUBS) or {}).values()):
        async_inject_pending(hass, hub)


@callback
def async_inject_pending(hass: HomeAssistant, hub: MultiMqttHub) -> None:
    """Move the YAML blocks that belong to *hub* from pending to stored."""
    yaml = _yaml_store(hass)
    for selector in [key for key in list(yaml["pending"]) if _matches(hass, hub, key)]:
        pending = yaml["pending"].pop(selector)
        _merge_platform_configs(yaml["by_hub"].setdefault(hub.hub_id, {}), pending)
        _LOGGER.debug(
            "Applying deferred multi_mqtt YAML block for hub %s",
            hub.name,
        )
    sections = yaml["by_hub"].get(hub.hub_id) or {}
    if sections:
        hass.async_create_task(async_load_platform_sections(hass, hub, sections))


def _matches(hass: HomeAssistant, hub: MultiMqttHub, selector: str) -> bool:
    """Return True when *selector* addresses *hub*."""
    return selector in {hub.name, hub.hub_id}


def yaml_device_automation_configs(hub: MultiMqttHub) -> list[ConfigType]:
    """Return the stored ``device_automation`` blocks of one hub."""
    return platform_configs_for(hub, "device_automation")


def yaml_tag_configs(hub: MultiMqttHub) -> list[ConfigType]:
    """Return the stored ``tag`` blocks of one hub."""
    return platform_configs_for(hub, "tag")
