"""Lazy schema defaults compatible with Home Assistant.

Home Assistant fills in a schema default by calling a callable default with the
configuration being validated, which lets a default depend on sibling keys.
``voluptuous`` only supports a plain callable default (without arguments), so
:func:`resolve_defaults` performs the evaluation pass the integration runs
after validation.  ``voluptuous`` represents "no default" by its ``Undefined``
sentinel; this module re-exports it as ``NO_DEFAULT``.

Derived from the Home Assistant code base (MIT licensed, Copyright (c) 2013
Paulus Schoutsen and the Home Assistant contributors).
"""

from __future__ import annotations

from typing import Any

import voluptuous as vol
from voluptuous.schema_builder import UNDEFINED

from .vol_helpers import evaluate_default

#: Sentinel voluptuous uses when a marker carries no default.
NO_DEFAULT: Any = UNDEFINED

__all__ = ["NO_DEFAULT", "resolve_defaults"]


def resolve_defaults(schema: Any, config: dict[str, Any]) -> dict[str, Any]:
    """Return *config* with every missing default of *schema* filled in.

    A callable default is evaluated through :func:`evaluate_default`, exactly
    like Home Assistant does; a default equal to ``NO_DEFAULT`` means "no
    default".  The function is idempotent: keys already present in *config* are
    never overwritten.
    """
    resolved = dict(config)
    entries = getattr(schema, "schema", {})
    if not isinstance(entries, dict):
        return resolved
    for key in entries:
        if not isinstance(key, (vol.Required, vol.Optional)):
            continue
        if key.default is NO_DEFAULT:
            continue
        name = str(key)
        if name in resolved:
            continue
        resolved[name] = evaluate_default(key.default, resolved)
    return resolved
