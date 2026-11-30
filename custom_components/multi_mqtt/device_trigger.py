"""Device triggers of the Multi MQTT integration.

Home Assistant loads ``device_trigger`` for the triggers of a device of this
integration; the implementation lives in :mod:`device_automation` which serves
all three automation sections, this module only re-exports it.
"""

from __future__ import annotations

from .device_automation import (
    ACTION_SCHEMA,
    CONDITION_SCHEMA,
    TRIGGER_SCHEMA,
    TRIGGER_TYPES,
    async_attach_trigger,
    async_call_action_from_config,
    async_get_action_capabilities,
    async_get_actions,
    async_get_capabilities,
    async_get_condition_capabilities,
    async_get_conditions,
    async_get_trigger_capabilities,
    async_get_triggers,
    async_validate_action_config,
    async_validate_trigger_config,
)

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
