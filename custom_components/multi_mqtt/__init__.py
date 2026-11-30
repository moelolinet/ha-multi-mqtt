"""The Multi MQTT integration.

Every config entry of this integration represents exactly one MQTT broker
connection (a hub).  Hubs are completely independent: each one owns its client,
subscriptions, discovery registry and entities, so a broker going away never
affects the others.  Nothing in this package imports
``homeassistant.components.mqtt``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import cast

import voluptuous as vol
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import ConfigEntryError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.typing import ConfigType
from homeassistant.loader import bind_hass

from .client import MqttConnectionError, MqttCredentialsError, MqttTLSLError
from .config_schema import CONF_HUB
from .const import (
    DATA_HUBS,
    DOMAIN,
    PLATFORMS,
    SERVICE_PUBLISH,
)
from .hub import MultiMqttHub
from .services import async_setup_services, async_unload_services
from .websocket_api import async_register_websocket_api
from .yaml import (
    async_apply_stored_config,
    async_setup_yaml_configuration,
)

_LOGGER = logging.getLogger(__name__)

type HubConfigEntry = ConfigEntry[MultiMqttHub]

#: Non entity platforms a hub sets up itself (device triggers, tag scanners).
EXTRA_PLATFORMS: tuple[str, ...] = ("device_automation", "tag")

#: ``multi_mqtt:`` in configuration.yaml is a list of per hub blocks.  Each
#: block names a hub and carries the platform sections validated by .yaml.
CONFIG_SCHEMA = vol.Schema(
    {
        DOMAIN: vol.All(
            cv.ensure_list,
            [vol.Schema({vol.Required(CONF_HUB): cv.string}, extra=vol.ALLOW_EXTRA)],
        )
    },
    extra=vol.ALLOW_EXTRA,
)


@bind_hass
async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Register the YAML entities and prepare the hub registry."""
    hass.data.setdefault(DATA_HUBS, {})
    await async_setup_yaml_configuration(hass, config)
    # The platform sections can be applied now: this integration is set up, so
    # its platform objects exist and a section can become entities.  The hubs of
    # a fresh start load after this call and pick their blocks up themselves.
    await async_apply_stored_config(hass)
    return True


async def async_setup_entry(hass: HomeAssistant, entry: HubConfigEntry) -> bool:
    """Set up one hub: connect, forward platforms, start discovery."""
    hub = MultiMqttHub(hass, entry, dict(entry.data), dict(entry.options))
    entry.runtime_data = hub
    store = cast("dict[str, MultiMqttHub]", hass.data.setdefault(DATA_HUBS, {}))
    store[entry.entry_id] = hub
    # Unloading the entry has to take the hub out of the store again; a hub whose
    # setup raised a configuration error below is exempt, because Home Assistant
    # unloads such an entry right away and the reason of the refusal is all the UI
    # and the reauth flow have (see :func:`_unregister_hub`).
    entry.async_on_unload(_unregister_hub(store, entry.entry_id, hub))

    entry.async_on_unload(entry.add_update_listener(_async_update_listener))

    try:
        await hub.async_setup()
    except (MqttCredentialsError, MqttTLSLError) as err:
        # A refused certificate or credential set is a configuration error, so
        # Home Assistant marks the entry for re-authentication and unloads it again.
        # The unloader registered above leaves such a hub in the store: the client of
        # the refused attempt holds no thread and its status is what the reauth flow
        # and the UI report.
        raise ConfigEntryError(str(err)) from err
    except MqttConnectionError as err:
        # Connection problems are retried by the client itself (exponential
        # backoff), so the entry still loads: the hub shows as disconnected
        # and the diagnostics entity reports it.  Only an unrecoverable
        # configuration error aborts the setup.
        _LOGGER.warning("Hub %s is not connected yet: %s", entry.title, err)

    hub.async_attach_listeners()
    hub.async_start_platform_forwarding()
    entry.async_on_unload(hub.async_register_ha_stop_listener())

    if not hass.services.has_service(DOMAIN, SERVICE_PUBLISH):
        await async_setup_services(hass)
    entry.async_on_unload(async_register_websocket_api(hass))
    await hub.async_wait_for_platforms()
    return True


def _unregister_hub(
    store: dict[str, MultiMqttHub], entry_id: str, hub: MultiMqttHub
) -> Callable[[], None]:
    """Return an unloader that deregisters *hub* unless its setup aborted.

    Home Assistant runs the unloaders of an entry whenever it unloads it, also when
    the setup raised.  For an entry that loaded the hub has to leave the store (the
    caller tears the hub itself down through :func:'async_unload_entry'), while the
    hub of an aborted setup stays: a refused CONNECT is a configuration error the
    user has to fix, its client holds no thread, and the status of that attempt is
    the only thing the UI and the reauth flow can report.
    """

    def _unregister() -> None:
        if hub.async_setup_aborted():
            hub.async_setup_was_aborted()
            return
        store.pop(entry_id, None)

    return _unregister


async def _async_update_listener(hass: HomeAssistant, entry: HubConfigEntry) -> None:
    """Push changed options into the live hub (no reload needed)."""
    hub = entry.runtime_data
    await hub.async_update_options(entry)


async def async_unload_entry(hass: HomeAssistant, entry: HubConfigEntry) -> bool:
    """Unload a hub and clean every trace of it up."""
    hub = entry.runtime_data
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if not unload_ok:
        return False
    await hub.async_unload()
    store = cast("dict[str, MultiMqttHub]", hass.data[DATA_HUBS])
    store.pop(entry.entry_id, None)
    if not any(isinstance(value, MultiMqttHub) for value in store.values()):
        await async_unload_services(hass)
    return True


async def async_remove_config_entry_device(
    hass: HomeAssistant, entry: HubConfigEntry, device_entry: dr.DeviceEntry
) -> bool:
    """Allow removing a device that has no entities left on this hub."""
    return entry.runtime_data.async_can_remove_device(device_entry)


@callback
def async_get_hubs(hass: HomeAssistant) -> dict[str, MultiMqttHub]:
    """Return the live hubs, keyed by config entry id."""
    store = cast("dict[str, MultiMqttHub]", hass.data.get(DATA_HUBS, {}))
    return {key: hub for key, hub in store.items() if isinstance(hub, MultiMqttHub)}
