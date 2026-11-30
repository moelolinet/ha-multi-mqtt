"""Device conditions of the Multi MQTT integration.

Home Assistant loads ``device_condition`` for the conditions of a device of this
integration; the implementation lives in :mod:`device_automation`, this module
only re-exports the condition half of it.  The state of a Multi MQTT entity is
checked with the plain ``state`` condition of Home Assistant, so this
integration does not add conditions of its own.
"""

from __future__ import annotations

from .device_automation import (
    CONDITION_SCHEMA,
    async_get_capabilities,
    async_get_condition_capabilities,
    async_get_conditions,
)

__all__ = [
    "CONDITION_SCHEMA",
    "async_get_capabilities",
    "async_get_condition_capabilities",
    "async_get_conditions",
]
