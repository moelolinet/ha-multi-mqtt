"""Device actions of the Multi MQTT integration.

Home Assistant loads ``device_action`` for the actions of a device of this
integration; the implementation lives in :mod:`device_automation`, this module
only re-exports the action half of it.
"""

from __future__ import annotations

from .device_automation import (
    ACTION_SCHEMA,
    async_call_action_from_config,
    async_get_action_capabilities,
    async_get_actions,
    async_get_capabilities,
    async_validate_action_config,
)

__all__ = [
    "ACTION_SCHEMA",
    "async_call_action_from_config",
    "async_get_action_capabilities",
    "async_get_actions",
    "async_get_capabilities",
    "async_validate_action_config",
]
