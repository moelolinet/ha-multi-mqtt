"""Voluptuous schema helpers compatible with Home Assistant.

Home Assistant builds its MQTT platform schemas with helpers from
``homeassistant.helpers.config_validation``.  This integration may not import
``homeassistant.components.mqtt``, so the helpers it needs are provided here.
They are small and API compatible with the helpers used by the core MQTT
integration (MIT licensed, Copyright (c) 2013 Paulus Schoutsen and the Home
Assistant contributors).
"""

from __future__ import annotations

from collections.abc import Callable, Hashable
from typing import Any, cast

import voluptuous as vol


def string(value: Any) -> str:
    """Accept a non-empty string and strip surrounding whitespace."""
    if value is None:
        raise vol.Invalid("string value is None")
    if not isinstance(value, str):
        raise vol.Invalid(f"expected string, got {type(value)}")
    text = value.strip()
    if not text:
        raise vol.Invalid("string value is empty")
    return text


def boolean(value: Any) -> bool:
    """Validate and coerce a boolean value."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.lower().strip()
        if text in ("1", "true", "yes", "on", "enable"):
            return True
        if text in ("0", "false", "no", "off", "disable"):
            return False
    elif isinstance(value, (int, float)):
        return value != 0
    raise vol.Invalid(f"invalid boolean value '{value}'")


def comma_separated_string_list(value: Any) -> list[str]:
    """Read a comma separated string into a list."""
    if not isinstance(value, str):
        raise vol.Invalid(f"list value is {type(value)}")
    return [entry.strip() for entry in value.split(",") if entry.strip()]


def ensure_list(value: Any) -> list[Any]:
    """Wrap value in a list if it is not one."""
    if value is None:
        return []
    return list(value) if isinstance(value, list) else [value]


def entity_id(value: Any) -> str:
    """Validate an entity id."""
    str_value = string(value).lower()
    if "." not in str_value:
        raise vol.Invalid(f"Invalid entity_id: {value}")
    return str_value


def entity_ids(value: Any) -> list[str]:
    """Validate and normalise a list of entity ids."""
    return [entity_id(entry) for entry in ensure_list(value)]


def temperature(value: Any) -> float:
    """Validate a temperature value in Celsius."""
    val = float(value)
    if not -273.15 <= val <= 100:
        raise vol.Invalid(f"Invalid temperature: {value}")
    return val


def positive_int(value: Any) -> int:
    """Validate a positive integer."""
    int_value = int(value)
    if int_value <= 0:
        raise vol.Invalid(f"expected a positive integer, got {value}")
    return int_value


def positive_float(value: Any) -> float:
    """Validate a positive float."""
    float_value = float(value)
    if float_value <= 0:
        raise vol.Invalid(f"expected a positive float, got {value}")
    return float_value


def multi_validate(
    models: dict[Hashable, Any] | None = None,
) -> Callable[[dict[Any, Any]], dict[Any, Any]]:
    """Return a validator selecting one sub schema based on a key in the config.

    ``models`` maps a selection key to a schema.  The matching schema validates
    the whole configuration dictionary.  Sub schemas are instantiated lazily.
    """
    models = models or {}
    validators: dict[Hashable, Any] = {}

    def validate(config: dict[Any, Any]) -> dict[Any, Any]:
        """Validate one configuration against the selected model."""
        selection = next(
            (key for key in models if key in (config, *config.values())), None
        )
        if selection is None:
            msg = f"Could not determine method: {config}"
            raise vol.Invalid(msg)
        validator = validators.get(selection)
        if validator is None:
            validator = vol.Schema(models[selection])
            validators[selection] = validator
        # A sub schema validates a configuration dictionary and returns one.
        return cast("dict[Any, Any]", validator(config))

    return validate


class ConfigDefault:
    """A schema default that may depend on the validated configuration.

    ``voluptuous`` resolves a callable default by calling it *without*
    arguments, while Home Assistant calls it with the configuration being
    validated, which lets a default depend on sibling keys.  This class is the
    marker the integration uses for such defaults; ``is_config_default`` and
    ``evaluate_default`` expose it to the post-validation pass in
    :mod:`custom_components.multi_mqtt.vol_defaults`.
    """

    __slots__ = ("factory",)

    def __init__(self, factory: Callable[[Any], Any]) -> None:
        """Store *factory*, a callable receiving the validated configuration."""
        self.factory = factory

    def __call__(self, config: Any = None) -> Any:
        """Return the default for *config* (an empty mapping when absent)."""
        return self.factory(config if config is not None else {})

    def __repr__(self) -> str:
        """Return a readable representation for schema debugging."""
        return f"ConfigDefault({self.factory!r})"


def default_factory(factory: Callable[[Any], Any]) -> ConfigDefault:
    """Return a lazy default that receives the validated configuration."""
    return ConfigDefault(factory)


def is_config_default(default: Any) -> bool:
    """Return whether *default* is a :class:`ConfigDefault` marker."""
    return isinstance(default, ConfigDefault)


def evaluate_default(default: Any, config: dict[str, Any]) -> Any:
    """Return the value of *default* for *config*.

    Mirrors Home Assistant: a ``voluptuous`` ``Schema`` default -- and a
    :class:`ConfigDefault` -- is called with the validated configuration, any
    other callable is called without arguments, everything else is used as is.
    """
    if type(default).__name__ == "ConfigDefault":
        return default(config)
    if isinstance(default, vol.Schema):
        return default(config)
    if callable(default):
        return default()
    return default
