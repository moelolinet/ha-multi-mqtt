"""Diagnostics for the Multi MQTT integration.

Everything a user might attach to an issue report ends up here, so the
sensitive parts of a hub configuration (passwords, certificate bodies) are
redacted before anything leaves the process.
"""

from __future__ import annotations

import hashlib
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant

from .const import (
    CONF_BIRTH,
    CONF_CA_CERT,
    CONF_CLIENT_CERT,
    CONF_CLIENT_KEY,
    CONF_PASSWORD,
    CONF_WILL,
    CONF_WS_HEADERS,
)

__all__ = ["async_get_config_entry_diagnostics"]

#: Config keys whose value must never appear verbatim in diagnostics.
SENSITIVE_KEYS = (CONF_PASSWORD, CONF_CA_CERT, CONF_CLIENT_CERT, CONF_CLIENT_KEY)


def _redact_value(value: Any) -> dict[str, Any]:
    """Return a fingerprint of one certificate / password value."""
    if value is None:
        return {"present": False}
    if isinstance(value, str):
        digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
        return {"present": True, "length": len(value), "sha256": digest[:16]}
    return {"present": True}


def _redact_mapping(data: Any) -> dict[str, Any]:
    """Return *data* with every sensitive key redacted."""
    if not isinstance(data, dict):
        return {}
    result: dict[str, Any] = {}
    for key, value in data.items():
        if key in SENSITIVE_KEYS:
            result[key] = _redact_value(value)
        elif key == CONF_WS_HEADERS and isinstance(value, dict):
            result[key] = {
                header: _redact_value(header_value)
                for header, header_value in value.items()
            }
        elif key in (CONF_BIRTH, CONF_WILL) and isinstance(value, dict):
            result[key] = {
                sub_key: _redact_value(sub_value) if sub_key == "payload" else sub_value
                for sub_key, sub_value in value.items()
            }
        else:
            result[key] = value
    return result


def _subscription_topics(hub: Any) -> list[str]:
    """Return the topics the hub is subscribed to (names only).

    The client keeps its subscriptions as objects with a ``topic`` attribute;
    a stand-in client (or an older one) may use plain dictionaries instead, so
    both shapes are read, and the attribute name is probed with a fallback.
    """
    client = getattr(hub, "client", None)
    if client is None:
        return []
    topics: set[str] = set()
    for attribute in ("_subscriptions", "subscriptions"):
        container = getattr(client, attribute, None) or {}
        values = container.values() if hasattr(container, "values") else container
        for entry in values:
            topic = getattr(entry, "topic", None)
            if topic is None and isinstance(entry, dict):
                topic = entry.get("topic")
            if topic is not None:
                topics.add(str(topic))
    return sorted(topics)


def _discovery_summary(hub: Any) -> dict[str, Any]:
    """Return a redacted overview of the discovery registry of *hub*."""
    discovery = getattr(hub, "discovery", None)
    if discovery is None:
        return {"enabled": False}
    registry = discovery.registry
    entries = []
    for (component, node_id, object_id), components in registry.discovered.items():
        for cmp_id, entry in components.items():
            config = entry.get("config", {}) if isinstance(entry, dict) else {}
            entries.append(
                {
                    "component": component,
                    "node_id": node_id,
                    "object_id": object_id,
                    "unique_id": cmp_id,
                    "topic": config.get("topic"),
                }
            )
    return {
        "enabled": True,
        "prefix": discovery.discovery_prefix,
        "entries": entries,
        "availability": dict(registry.availability),
    }


async def async_get_config_entry_diagnostics(
    hass: HomeAssistant, entry: ConfigEntry
) -> dict[str, Any]:
    """Return the diagnostics of one hub (config entry)."""
    from .hub import MultiMqttHub

    hub = getattr(entry, "runtime_data", None)
    if not isinstance(hub, MultiMqttHub):
        hub = None
    data: dict[str, Any] = {
        "entry": {
            "title": entry.title,
            "version": entry.version,
            "minor_version": entry.minor_version,
        },
        "data": _redact_mapping(dict(entry.data or {})),
        "options": _redact_mapping(dict(entry.options or {})),
    }
    if hub is None:
        data["hub"] = None
        return data
    data["hub"] = {
        "status": hub.status_data,
        "subscriptions": _subscription_topics(hub),
        "discovery": _discovery_summary(hub),
        "tag_scanners": sorted(hub.tag_scanners),
        "device_triggers": sorted(hub.device_triggers),
    }
    return data
