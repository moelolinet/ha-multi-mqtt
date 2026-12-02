"""The entity forms of the options flow.

The form of an entity is generated from the schema the platform registered
(:func:`.config_schema.merged_platform_schema`), so the UI offers exactly the keys
the platform validates: nothing the user cannot understand, and nothing the
platform would refuse.  The same schema validates the submission again (see
:func:`clean_entity_form`), which is why a wrong QoS or an unknown device class
never reaches the stored block.

The layout follows the official MQTT integration: the identity of the device
first (name, model, manufacturer, configuration url), the wiring of the entity
after it (topic, QoS, expire), and everything else behind one expander.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterable, Mapping
from importlib import import_module
from typing import Any, Final

import voluptuous as vol
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.selector import (
    BooleanSelector,
    BooleanSelectorConfig,
    DurationSelector,
    DurationSelectorConfig,
    IconSelector,
    IconSelectorConfig,
    NumberSelector,
    NumberSelectorConfig,
    ObjectSelector,
    ObjectSelectorConfig,
    SelectSelector,
    SelectSelectorConfig,
    SelectSelectorMode,
    TemplateSelector,
    TemplateSelectorConfig,
    TextSelector,
    TextSelectorConfig,
)

from .config_schema import PLATFORM_SCHEMAS, merged_platform_schema, validate_config
from .const import (
    CONF_AVAILABILITY,
    CONF_AVAILABILITY_TOPIC,
    CONF_COMMAND_TOPIC,
    CONF_COMPONENT,
    CONF_DEVICE,
    CONF_DEVICE_CLASS,
    CONF_ENTITY_CATEGORY,
    CONF_ENTITY_HASH,
    CONF_ENTITY_PICTURE,
    CONF_EXPIRE_AFTER,
    CONF_ICON,
    CONF_NAME,
    CONF_OBJECT_ID,
    CONF_PAYLOAD,
    CONF_PAYLOAD_OFF,
    CONF_PAYLOAD_ON,
    CONF_QOS,
    CONF_STATE_CLASS,
    CONF_STATE_TOPIC,
    CONF_UNIQUE_ID,
    CONF_UNIT_OF_MEASUREMENT,
    CONF_VALUE_TEMPLATE,
)
from .voluptuous_compat import humanize_error

#: The form key of the expander that reveals every field of the platform.  It
#: names no configuration value, so it never reaches the stored block.
CONF_ADVANCED_FIELDS: Final = "advanced_fields"

#: The keys a form never shows: the platform is chosen by the step before it, the
#: hub comes from the entry the flow belongs to, and the identity of the block is
#: written by the flow itself.
HIDDEN_KEYS: Final = frozenset({CONF_COMPONENT, CONF_ENTITY_HASH, "hub", "platform"})

#: The nested blocks a form collects as its own flat rows, the way the official
#: integration asks for the identity of an MQTT device (identifier, name, model,
#: manufacturer, configuration url) and for the origin of a discovery payload.  The
#: block is rebuilt from those rows on submission, and an untouched block survives
#: the submission of a form that does not show them.
NESTED_FORM_BLOCKS: Final[dict[str, dict[str, str]]] = {
    CONF_DEVICE: {
        "identifiers": "device_ids",
        "connections": "device_connections",
        "name": "device_name",
        "manufacturer": "device_manufacturer",
        "model": "device_model",
        "sw_version": "device_sw_version",
        "hw_version": "device_hw_version",
        "configuration_url": "device_configuration_url",
        "serial_number": "device_serial_number",
        "suggested_area": "device_suggested_area",
        "via_device": "device_via_device",
    },
    "origin": {
        "name": "origin_name",
        "sw": "origin_sw_version",
        "url": "origin_url",
    },
}

#: The rows of one nested block flattened into the form of an entity.
DEVICE_FORM_KEYS: Final[dict[str, str]] = dict(NESTED_FORM_BLOCKS[CONF_DEVICE])

#: The nested blocks the first screen of a form shows.  The origin of a payload is
#: part of the discovery message rather than of an entity, so it waits behind the
#: expander with the other keys a user rarely touches.
FORM_BLOCK_CORE: Final[frozenset[str]] = frozenset({CONF_DEVICE})


#: The keys whose stored shape is richer than the one line the form offers, so a
#: suggestion has to flatten them (see :func:`_form_values`).
SIMPLE_TEXT_KEYS: Final[frozenset[str]] = frozenset({"availability"})

#: The flat fields a device block is made of, so a submission can be folded back
#: into the nested block without a key of the platform being mistaken for one.
DEVICE_FIELD_NAMES: Final[frozenset[str]] = frozenset(DEVICE_FORM_KEYS.values())

#: The keys that name the device an entity belongs to: a form without them would
#: leave a device block unreachable, so they belong to the first screen.  The rest
#: of the block (the hardware identity) waits behind the expander, which is how the
#: official form grows.
CORE_DEVICE_KEYS: Final[frozenset[str]] = frozenset(
    {
        "device_ids",
        "device_name",
        "device_manufacturer",
        "device_model",
        "device_configuration_url",
    }
)

#: The rows of one nested block that the first screen of a form shows.  The device
#: identity opens the form, the hardware identity and the origin of a payload wait
#: behind the expander: the rows that wait are named here so the form of the first
#: screen leaves them out *altogether* rather than offering them a second time.
BLOCK_CORE_ROWS: Final[dict[str, frozenset[str]]] = {
    CONF_DEVICE: CORE_DEVICE_KEYS,
}

#: The fields every platform shows on the first screen: what the entity is called,
#: what it is wired to, and how it is found again.  The identity of the device
#: travels with them, because a sensor of a room is useless without a room.
CORE_ALWAYS: Final[frozenset[str]] = frozenset(
    {
        CONF_NAME,
        CONF_UNIQUE_ID,
        CONF_OBJECT_ID,
        CONF_STATE_TOPIC,
        CONF_COMMAND_TOPIC,
        CONF_AVAILABILITY_TOPIC,
        CONF_AVAILABILITY,
        CONF_QOS,
        CONF_ENTITY_CATEGORY,
        "optimistic",
    }
)

#: The fields the first screen shows for one platform only.  The list is short on
#: purpose: the state a user reads, the payloads a device answers with, and the
#: classification or unit that makes the reading readable are the handful of
#: settings the official wizard shows before its expander, so they are the ones
#: worth a place on the first screen of every platform.
CORE_BY_PLATFORM: Final[dict[str, frozenset[str]]] = {
    "alarm_control_panel": frozenset(
        {"code_arm_required", "code_disarm_required", "code_trigger_required", "code"}
    ),
    "binary_sensor": frozenset(
        {
            CONF_DEVICE_CLASS,
            CONF_EXPIRE_AFTER,
            CONF_PAYLOAD_ON,
            CONF_PAYLOAD_OFF,
            CONF_VALUE_TEMPLATE,
        }
    ),
    "button": frozenset({"payload_press"}),
    "camera": frozenset({"topic"}),
    "climate": frozenset(
        {
            "temperature_command_topic",
            "temperature_state_topic",
            "current_temperature_topic",
            "hvac_modes",
            "min_temp",
            "max_temp",
        }
    ),
    "cover": frozenset(
        {
            "payload_open",
            "payload_close",
            "payload_stop",
            "position_topic",
            "set_position_topic",
        }
    ),
    "device_tracker": frozenset({"payload_home", "payload_not_home", "source_type"}),
    "event": frozenset({"event_types"}),
    "fan": frozenset(
        {
            "percentage_state_topic",
            "percentage_command_topic",
            "percentage_value_template",
            "speeds",
            "preset_mode",
        }
    ),
    "humidifier": frozenset(
        {
            "target_humidity_command_topic",
            "target_humidity_state_topic",
            "min_humidity",
            "max_humidity",
        }
    ),
    "image": frozenset({"image_topic", "url_topic", CONF_ENTITY_PICTURE}),
    "lawn_mower": frozenset({"start_mowing_topic", "dock_topic"}),
    "light": frozenset(
        {
            "brightness_state_topic",
            "brightness_command_topic",
            "brightness_value_template",
            "color_temp_state_topic",
            "color_temp_command_topic",
            "rgb_command_topic",
            "rgb_state_topic",
        }
    ),
    "lock": frozenset(
        {
            CONF_PAYLOAD_ON,
            CONF_PAYLOAD_OFF,
            "state_locked",
            "state_unlocked",
            "state_jammed",
        }
    ),
    "notify": frozenset({"payload"}),
    "number": frozenset({"min", "max", "step", "mode"}),
    "scene": frozenset({CONF_PAYLOAD_ON, CONF_PAYLOAD_OFF, "verify", "opt"}),
    "select": frozenset({"options"}),
    "sensor": frozenset(
        {
            CONF_DEVICE_CLASS,
            CONF_STATE_CLASS,
            CONF_UNIT_OF_MEASUREMENT,
            CONF_EXPIRE_AFTER,
            CONF_VALUE_TEMPLATE,
        }
    ),
    "siren": frozenset(
        {
            CONF_PAYLOAD_ON,
            CONF_PAYLOAD_OFF,
            "tone_command_topic",
            "volume_state_topic",
            "volume_command_topic",
        }
    ),
    "switch": frozenset(
        {CONF_PAYLOAD_ON, CONF_PAYLOAD_OFF, CONF_DEVICE_CLASS, CONF_VALUE_TEMPLATE}
    ),
    "text": frozenset({"min", "max", "pattern", "mode"}),
    "update": frozenset(
        {
            CONF_VALUE_TEMPLATE,
            "latest_version_topic",
            "entity_picture",
            "release_summary",
            "release_url",
            "title",
            "display_precision",
        }
    ),
    "vacuum": frozenset(
        {
            CONF_PAYLOAD_ON,
            CONF_PAYLOAD_OFF,
            "payload_start",
            "payload_stop",
            "fan_speed_command_topic",
            "fan_speed_state_topic",
            "fan_speed_value_template",
            "fan_speeds",
        }
    ),
    "valve": frozenset(
        {
            CONF_PAYLOAD_ON,
            CONF_PAYLOAD_OFF,
            "position_topic",
            "set_position_topic",
            "position_template",
            CONF_DEVICE_CLASS,
        }
    ),
    "water_heater": frozenset(
        {
            "temperature_command_topic",
            "temperature_state_topic",
            "min_temp",
            "max_temp",
            "away_temperature_on",
            "away_temperature_off",
        }
    ),
}


def core_keys(platform: str) -> frozenset[str]:
    """Return the fields the first screen of *platform* shows.

    Everything the schema offers that is not in this set waits behind the expander,
    so a platform with eighty keys (a light, a climate) still opens on a form a user
    can read at a glance.
    """
    return CORE_ALWAYS | CORE_BY_PLATFORM.get(platform, frozenset())


def is_core(platform: str, field: FormField) -> bool:
    """Return True when *field* belongs on the first screen of the form.

    A required key of an ``ANY`` group can be answered by its siblings -- the
    availability of an entity, say, which travels as a list, as a topic or as a
    template -- so the group is core only when one of its members is named on
    the first screen anyway.  A required key that stands alone cannot be hidden:
    the form would have no way to answer it.
    """
    if field.is_device:
        return True
    if field.required:
        if field.alternatives & core_keys(platform):
            return True
        if not field.alternatives:
            return True
    return field.key in core_keys(platform)


def _text(multiline: bool = False) -> TextSelector:
    """Return a one or multi line text selector."""
    return TextSelector(TextSelectorConfig(multiline=multiline))


def _flatten(value: Any) -> list[Any]:
    """Return every validator an ``All``/``Any`` pipeline carries."""
    validators = getattr(value, "validators", None)
    if isinstance(validators, (list, tuple)):
        out: list[Any] = []
        for item in validators:
            out.extend(_flatten(item))
        return out
    return [value]


def _peel(value: Any) -> Any:
    """Return the validator *value* describes, peeling coercions off."""
    while isinstance(value, vol.Coerce):
        value = value.type
    return value


def _in_container(value: Any) -> list[Any] | None:
    """Return the answers of one ``vol.In`` (also behind a wrapper), or None."""
    if isinstance(value, vol.In):
        container: Any = value.container
        if isinstance(container, (str, bytes)):
            return [container]
        if isinstance(container, Iterable):
            return list(container)
        return None
    for attr in ("type", "validator"):
        inner = getattr(value, attr, None)
        if inner is not None and inner is not value:
            container = _in_container(inner)
            if container is not None:
                return container
    return None


def _enum_of(value: Any) -> list[Any] | None:
    """Return the fixed answers *value* allows, or None when it allows more.

    A device class is spelled ``vol.Any(vol.All(vol.Lower, vol.Coerce(Enum)), None)``
    by the platform schemas, so an enumeration is only reported when *every* branch
    names one.  ``None`` is the answer "none" (a unit-less sensor, a class-less
    binary sensor) and is kept, so the user can take the classification off again.
    """
    options: list[Any] = []
    for item in _flatten(value):
        if item is None or item is type(None):
            options.append("none")
            continue
        container = _in_container(item)
        if container is None:
            return None
        options.extend(container)
    return options or None


def _is_template_validator(value: Any) -> bool:
    """Return True when *value* compiles a Jinja template."""
    return any(
        item is cv.template or item is getattr(cv, "template", None)
        for item in _flatten(value)
    )


def _is_bool_validator(value: Any) -> bool:
    """Return True when *value* only accepts a toggle."""
    for item in _flatten(value):
        if item is bool or item is cv.boolean:
            return True
        if isinstance(item, type) and issubclass(item, (int, float, str)):
            return False
    return False


def _is_topic_validator(value: Any) -> bool:
    """Return True when *value* validates the topic of an MQTT address."""
    for item in _flatten(value):
        if callable(item) and getattr(item, "__name__", "").startswith("valid_"):
            return True
    return False


def _is_number_validator(value: Any) -> bool:
    """Return True when *value* accepts a number."""
    return any(item is int or item is float for item in _flatten(value))


def _is_text_validator(value: Any) -> bool:
    """Return True when *value* accepts a string."""
    return any(item is str for item in _flatten(value))


def _is_duration_validator(value: Any) -> bool:
    """Return True when *value* wants a span of time."""
    for item in _flatten(value):
        if item is cv.time_period:
            return True
        if isinstance(item, type) and issubclass(item, dt.timedelta):
            return True
    return False


def _number_bounds(value: Any) -> dict[str, float]:
    """Return the bounds and the step the validators of *value* spell out."""
    bounds: dict[str, float] = {}
    for item in _flatten(value):
        if isinstance(item, vol.Range):
            if isinstance(item.min, (int, float)):
                bounds.setdefault("minimum", float(item.min))
            if isinstance(item.max, (int, float)):
                bounds.setdefault("maximum", float(item.max))
    return bounds


#: The keys whose answer the user spells themselves: a payload, a unit, a list of
#: options, a name, an identifier.  Their validators often accept a template as
#: well, which would otherwise make the form open the template editor for what is
#: meant to be ``ON``; the name of the key says which of the two the user wants.
TEXT_KEYS: Final[frozenset[str]] = frozenset(
    {
        "availability",
        "availability_topic",
        "availability_template",
        "command_offline_template",
        "command_offline_value",
        "command_online_template",
        "command_online_value",
        "command_template",
        "command_topic",
        "device_configuration_url",
        "device_hw_version",
        "device_ids",
        "device_manufacturer",
        "device_model",
        "device_name",
        "device_serial_number",
        "device_suggested_area",
        "device_sw_version",
        "encoding",
        CONF_ENTITY_PICTURE,
        "event_types",
        "json_attributes_template",
        "mode",
        "name",
        CONF_OBJECT_ID,
        "optimistic",
        "options",
        "pattern",
        CONF_PAYLOAD,
        "payload_available",
        "payload_not_available",
        "payload_close",
        "payload_cycle",
        "payload_open",
        "payload_play",
        "payload_press",
        "payload_reset",
        "payload_reset_humidity",
        "payload_reset_mode",
        "payload_reset_percentage",
        "payload_reset_preset_mode",
        "payload_stop",
        "payload_stop_tone",
        "payload_toggle",
        "payload_turn_off",
        "payload_turn_on",
        "payload_install",
        "release_summary",
        "release_url",
        "state_class",
        "state_topic",
        "title",
        CONF_UNIT_OF_MEASUREMENT,
        CONF_UNIQUE_ID,
        CONF_VALUE_TEMPLATE,
    }
)

#: The free text answers that read better in a box that grows: a list of options
#: and the template that lists them for a select.
MULTILINE_TEXT_KEYS: Final[frozenset[str]] = frozenset({"options", "select_template"})


def selector_for(key: str, validator: Any) -> Any:
    """Return the selector that renders one schema entry.

    An enumeration gets a dropdown -- that is what makes a device class or a QoS
    usable without a manual -- a template gets the template editor, a span of time
    gets the ``dd:hh:mm:ss`` control, a number gets a bounded box, a topic or a
    string gets a text line, and a nested schema the form cannot flatten gets a
    JSON editor, so no key of the platform becomes unreachable through the UI.
    """
    options = _enum_of(validator)
    if options is not None:
        return SelectSelector(
            SelectSelectorConfig(
                options=[_option_value(option) for option in options],
                mode=SelectSelectorMode.DROPDOWN,
            )
        )
    if _is_template_validator(validator) and key not in TEXT_KEYS:
        return TemplateSelector(TemplateSelectorConfig())
    if _is_duration_validator(validator):
        return DurationSelector(DurationSelectorConfig(enable_day=True))
    if _is_bool_validator(validator):
        return BooleanSelector(BooleanSelectorConfig())
    if _is_topic_validator(validator):
        return _text()
    if key in TEXT_KEYS:
        # A key the platform spells freely (a payload, a unit, a URL, a list of
        # options) is a text line even when its validator also accepts a template
        # or the answer of an enumeration this integration cannot name.
        return _text(multiline=key in MULTILINE_TEXT_KEYS)
    if isinstance(_peel(validator), type) and issubclass(
        _peel(validator), (dt.date, dt.time)
    ):
        return _text()
    if isinstance(_peel(validator), (vol.Schema, dict)):
        return ObjectSelector(ObjectSelectorConfig())
    if key == CONF_ICON:
        return IconSelector(IconSelectorConfig())
    if _is_number_validator(validator):
        return NumberSelector(
            NumberSelectorConfig(mode="box", **_number_bounds(validator))
        )
    return _text()


def _duration_value(value: Any) -> dict[str, float] | None:
    """Return *value* in the shape a duration selector submits."""
    if isinstance(value, dt.timedelta):
        return {"seconds": float(value.total_seconds())}
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return {"seconds": float(value)}
    if isinstance(value, str):
        try:
            return {"seconds": float(value)}
        except ValueError:
            return None
    if isinstance(value, Mapping):
        return {str(key): float(item) for key, item in value.items()}
    return None


def _entries_of(schema: Any) -> dict[Any, Any]:
    """Return the entries of *schema*, unwrapping a validator pipeline.

    ``vol.Schema`` keeps them in ``schema``; the ``vol.All`` a cross-key validator
    produces keeps the schema as its first validator, which is where the platform
    spells its keys.
    """
    inner = getattr(schema, "schema", None)
    if isinstance(inner, dict):
        return inner
    for validator in getattr(schema, "validators", ()) or ():
        inner = getattr(validator, "schema", None)
        if isinstance(inner, dict):
            return inner
    return {}


class FormField:
    """One row of an entity form."""

    def __init__(
        self,
        key: str,
        selector: Any,
        *,
        required: bool,
        description: str,
        alternatives: frozenset[str] = frozenset(),
    ) -> None:
        """Remember the rendered form of one schema entry.

        *alternatives* names the keys that answer for this one when it belongs to
        an ``ANY`` group; the form needs them to know whether hiding the row
        still lets the user submit the form.
        """
        self.key = key
        self.selector = selector
        self.required = required
        self.description = description
        self.alternatives = alternatives

    @property
    def is_device(self) -> bool:
        """Return True when the entry is the nested device block."""
        return self.key == CONF_DEVICE


# 中文：列出某平台在表单里可以出现的字段，顺序与平台注册的 schema 一致。
def fields_of(platform: str) -> list[FormField]:
    """Return every form field *platform* accepts, in the order of its schema.

    The merged schema is what a block is validated against, so the entries it names
    are what the form offers: a key the platform does not know is never offered, and
    a key it knows can never go missing from the form because a hand-written list
    forgot it.
    """
    try:
        schema = merged_platform_schema(platform)
    except vol.Invalid:
        return []
    # A platform whose schema carries a cross-key validator is wrapped in the
    # pipeline that runs it (what ``make_discovery_schema`` builds); the entries of
    # the wrapped schema are the fields of the form.
    entries = _entries_of(schema)
    fields: list[FormField] = []
    for marker, validator in entries.items():
        key = str(marker)
        if key in HIDDEN_KEYS:
            continue
        fields.append(
            FormField(
                key,
                selector_for(key, validator),
                required=isinstance(marker, (vol.Required, vol.Exclusive)),
                description=_description_of(marker),
                alternatives=_alternatives_of(validator, entries),
            )
        )
    return fields


def _alternatives_of(validator: Any, entries: Mapping[Any, Any]) -> frozenset[str]:
    """Return the keys that answer for *validator* in one ``ANY`` group.

    The cross-key validators of a platform spell their groups as ``vol.Any`` over
    several markers or over ``vol.HasValue`` of one; the group is the set of keys
    a user may choose between, and the form shows all of them or none.
    """
    names: set[str] = set()
    for item in _flatten(validator):
        if isinstance(item, vol.Any):
            for member in _flatten(item):
                name = _group_member_name(member)
                if name:
                    names.add(name)
        elif isinstance(item, (vol.Required, vol.Optional, vol.Exclusive)):
            name = _group_member_name(item)
            if name:
                names.add(name)
    names.discard("")
    known = {str(marker) for marker in entries}
    return frozenset(
        name for name in names if name in known and name not in HIDDEN_KEYS
    )


def _group_member_name(member: Any) -> str:
    """Return the key one member of an ``ANY`` group names.

    The platforms spell the members three ways: a bare key, a marker of the key,
    or a schema that merely insists the key is present.  All three name the key
    the user may answer instead of the one this field describes.
    """
    if isinstance(member, str):
        return member
    schema = getattr(member, "schema", None)
    return str(schema) if isinstance(schema, str) else ""


def _description_of(marker: Any) -> str:
    """Return the translation key of the description of one schema entry.

    Every row of the form and of the description table is named after the field
    itself, so the name of the marker is the key; a description spelled out by the
    schema replaces it only when it names another key of this integration.
    """
    raw = getattr(marker, "description", None)
    if isinstance(raw, Mapping):
        raw = raw.get("description")
    if isinstance(raw, str) and raw.startswith(".") and len(raw) > 1:
        return raw[1:]
    return str(marker)


def _form_values(block: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return the suggestions of *block*, in the shape the form shows them.

    A few keys have a validator too rich for one control -- the availability of
    an entity, say, which travels as a list of blocks, as a single topic or as a
    template.  The form offers the key as a text line, so a stored block is
    suggested as the line the user would type: the topic of a single block, or
    the JSON the user wrote the list in.
    """
    values = dict(block)
    for key in SIMPLE_TEXT_KEYS:
        value = values.get(key)
        if isinstance(value, Mapping):
            topic = value.get("topic")
            values[key] = (
                topic if isinstance(topic, str) else json.dumps(value, sort_keys=True)
            )
        elif isinstance(value, (list, tuple)):
            values[key] = json.dumps(list(value))
    return values


def _marker_for(field: FormField, block: Mapping[str, Any]) -> Any:
    """Return the form marker of *field*, prefilling it with *block*.

    A field the user has already answered is offered with its stored value as the
    suggestion, exactly like the forms of the official integration: a suggestion can
    be emptied again, while a schema default would hide what the block holds and an
    untouched submission would then lose it.
    """
    if field.key in block:
        return vol.Optional(
            field.key,
            description={
                "description": field.description,
                **_suggestion(field, block[field.key]),
            },
        )
    # 中文：只有平台真的写了一句话说明时才给 description。空的说明会被序列化成
    # {"description": null}，前端会把这一行当成没有说明，不如干脆不给。
    description = {"description": field.description} if field.description else None
    if field.required:
        return vol.Required(field.key, description=description)
    return vol.Optional(field.key, description=description)


def _suggestion(field: FormField, value: Any) -> dict[str, Any]:
    """Return the suggested value of one prefilled field."""
    if isinstance(field.selector, DurationSelector):
        return {"suggested_value": _duration_value(value)}
    if isinstance(field.selector, SelectSelector):
        shown = _option_value(value)
        offered = _selector_options(field.selector)
        if shown in offered or not shown:
            return {"suggested_value": shown or None}
        # A stored answer the schema has stopped offering (the device class of a
        # newer Home Assistant, say) is still shown: the user sees what the entity
        # is and may well change it back.
        return {"suggested_value": shown}
    if isinstance(field.selector, ObjectSelector):
        return {"suggested_value": dict(value) if isinstance(value, Mapping) else value}
    if isinstance(value, (list, tuple)):
        return {"suggested_value": ", ".join(str(item) for item in value)}
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return {"suggested_value": str(value)}
    return {"suggested_value": value}


def _selector_options(selector: SelectSelector) -> list[str]:
    """Return the answers one dropdown offers."""
    options = getattr(selector.config, "options", None) or []
    return [_option_value(option) for option in options]


def _option_value(value: Any) -> str:
    """Return the answer a stored value or an option spells for a dropdown."""
    if value is None or value is type(None):
        return "none"
    inner = getattr(value, "value", None)
    if inner is not None:
        return str(inner)
    if isinstance(value, Mapping) and "value" in value:
        return str(value["value"])
    return str(value)


# 中文：把一个嵌套块（device、origin 等）摊平成表单里的若干行。
# hidden 里的行本次完全不出现，而不是被禁掉。
def block_rows(
    block: Mapping[str, Any],
    block_key: str,
    *,
    core_only: bool = False,
    hidden: frozenset[str] = frozenset(),
) -> dict[Any, Any]:
    """Return the flat form rows of the nested *block_key* of *block*.

    The official integration asks the same way (identifier, name, manufacturer,
    model, configuration url) and puts the hardware identity behind its expander, so
    the rows follow that split: *core_only* keeps the rows of the first screen, and
    *hidden* names the rows the form leaves out altogether.  The identifier of a
    device is prefilled with the same line the user typed in, so a pair of a
    connection reads ``mac,aa:bb:cc`` and not like a Python literal.
    """
    stored = block.get(block_key)
    stored = dict(stored) if isinstance(stored, Mapping) else {}
    rows: dict[Any, Any] = {}
    for nested, form_key in NESTED_FORM_BLOCKS[block_key].items():
        if form_key in hidden:
            continue
        if core_only and form_key not in CORE_KEYS_FOR_BLOCK[block_key]:
            continue
        value = stored.get(nested)
        if isinstance(value, (list, tuple)):
            joiner = " " if nested == "connections" else ", "
            value = joiner.join(_plain_member(item) for item in value)
        rows[vol.Optional(form_key, description={"suggested_value": value or None})] = (
            _text()
        )
    return rows


def _plain_member(value: Any) -> str:
    """Return one member of a stored list as the line the form shows."""
    if isinstance(value, (list, tuple)):
        return ",".join(str(item) for item in value)
    return str(value)


#: The rows of a nested block that belong to the first screen of the form.
CORE_KEYS_FOR_BLOCK: Final[dict[str, frozenset[str]]] = {
    CONF_DEVICE: CORE_DEVICE_KEYS,
    "origin": frozenset({"origin_name", "origin_sw_version", "origin_url"}),
}


def form_to_block(form: Mapping[str, Any], block_key: str) -> dict[str, Any]:
    """Return the nested *block_key* the flat rows of *form* spell.

    A comma separated answer becomes the list the schema of the block expects.  A
    connection is a pair rather than a word, so one line spells ``transport,id``
    and the lines are separated by whitespace; an empty answer drops its key, so
    clearing the model of a device empties it instead of storing an empty string.
    """
    block: dict[str, Any] = {}
    for nested, form_key in NESTED_FORM_BLOCKS[block_key].items():
        value = form.get(form_key)
        if value in (None, ""):
            continue
        if nested in ("identifiers", "connections"):
            if nested == "connections":
                if isinstance(value, str):
                    value = [item.strip() for item in value.split() if item.strip()]
                block[nested] = [_connection_pair(item) for item in value]
            else:
                if isinstance(value, str):
                    value = [item.strip() for item in value.split(",") if item.strip()]
                block[nested] = [str(item) for item in value]
        else:
            block[nested] = value
    return block


def _connection_pair(value: Any) -> list[str]:
    """Return the ``[transport, identifier]`` pair one answer line spells."""
    parts = [str(item).strip() for item in str(value).split(",")]
    if len(parts) == 1:
        parts.append("")
    return parts[:2]


def form_to_device(form: Mapping[str, Any]) -> dict[str, Any]:
    """Return the ``device`` block the flat device rows of *form* spell."""
    return form_to_block(form, CONF_DEVICE)


# 中文：生成某个实体平台的表单。
#   * 第一屏只有核心字段（名称、主题、设备身份），勾选“显示进阶选项”后才
#     列出该平台接受的其余字段；嵌套块的行由 BLOCK_CORE_ROWS 决定哪些留在
#     第一屏，不会被两个界面同时显示，也不会凭空消失。
#   * 表单与平台校验用的是同一份 schema，所以用户看到的每一项都是平台真的
#     会保存的项；提交再由 clean_entity_form 复核一遍。
def form_schema(
    platform: str,
    block: Mapping[str, Any] | None = None,
    *,
    advanced: bool = False,
) -> vol.Schema:
    """Return the form of one entity of *platform*, prefilled with *block*.

    The first screen carries the core fields; *advanced* adds every other field the
    platform accepts, which is what the expander of the form reveals.  The schema is
    deliberately lenient (``ALLOW_EXTRA``): the submission is judged by the schema of
    the platform itself in :func:`clean_entity_form`, which is the one that can
    explain a refusal in the language of the platform.
    """
    stored = _form_values(block or {})
    schema: dict[Any, Any] = {
        vol.Optional(
            CONF_ADVANCED_FIELDS, description={"suggested_value": advanced}
        ): BooleanSelector(BooleanSelectorConfig())
    }
    for field in fields_of(platform):
        if field.key in NESTED_FORM_BLOCKS:
            # The first screen asks for the identity of the device; the expander adds
            # the hardware version and the serial number, which the official form
            # keeps behind its "other device settings" the same way.
            if advanced:
                hidden = frozenset()
            else:
                # A closed expander offers the core rows of the block and hides the
                # rows the expander will reveal -- which keeps the first screen short
                # without letting a row of the block vanish from every screen.
                hidden = frozenset(NESTED_FORM_BLOCKS[field.key].values()) - (
                    BLOCK_CORE_ROWS.get(field.key, frozenset())
                )
            schema.update(block_rows(stored, field.key, hidden=hidden))
            continue
        if not (advanced or is_core(platform, field)):
            continue
        schema[_marker_for(field, stored)] = field.selector
    # Every row of the sheet is optional: a closed expander submits nothing rather
    # than zeroes, so a required marker would refuse the very form that reveals
    # the field it guards (an exclusive group spells its members as required
    # markers).  A marker and the bare name it carries compare equal and hash the
    # markers).  A marker and the bare name it carries compare equal and hash the
    # same, so the entries are rebuilt one by one under their bare names -- and
    # rebuilt *before* they meet each other.  Two markers of one name collide in
    # the sheet above, and the loser of that collision would reach the form with
    # no value: the rows of the device block arrive through :func:`block_rows`,
    # while a platform whose own schema spells a field of the same flat name
    # would push the prefilled row out of the dict.  Editing an entity would then
    # offer an empty form, and saving it would drop what the entity already held.
    # 中文：同名行相撞时，带着已存值的建议优先：后到的同名行只能把说明补全，
    # 不能把前面的值抹掉。序列化之前先手动合并，因为建议只存在于标记对象身上，
    # 字典的 update 与赋值都会让相撞的标记带着空值进入表单——编辑已有实体时
    # 表单会变成空白，一保存就把实体原有的内容丢掉。表单的真正校验在
    # clean_entity_form 里由平台自己的架构完成，这里只负责显示与预填。
    rebuilt: dict[Any, Any] = {}
    suggestions: dict[str, dict[str, Any]] = {}
    descriptions: dict[str, Any] = {}
    for marker, selector in schema.items():
        name = str(marker)
        held = getattr(marker, "description", None) or {}
        suggestions.setdefault(name, {}).update(held)
        if not descriptions.get(name) and held.get("description"):
            descriptions[name] = held["description"]
        rebuilt.setdefault(vol.Optional(name), selector)
    for row in rebuilt:
        name = str(row)
        note = descriptions.get(name) or ""
        hint = suggestions[name].get("suggested_value")
        shown: dict[str, Any] = {}
        if note:
            shown["description"] = note
        if hint is not None:
            shown["suggested_value"] = hint
        row.description = shown or None
    return vol.Schema(rebuilt, extra=vol.ALLOW_EXTRA)


# 中文：校验一次实体表单的提交，返回要保存的配置块和表单错误。
# 编辑时被折叠、表单没有显示的字段保留原来的值（折叠的进阶区什么都不提交），
# 空值则删掉对应的键，这与官方 MQTT 集成的表单行为一致。
def clean_entity_form(
    platform: str,
    current: Mapping[str, Any] | None,
    user_input: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, str]]:
    """Return the block to store and the form errors of one submission.

    *current* is the block of the entity being edited and empty for a new one.  A
    submission replaces the fields its form showed and keeps the rest of the block:
    an entity edited from its first screen must not lose the tuning it got behind
    the expander, because a closed expander submits nothing rather than zeroes.  An
    empty answer drops its key, which is how an optional field is emptied.

    The merged block is validated by the schema of the platform.  A refusal becomes
    one form error that quotes what the schema found, so a stored block is always one
    a hub can create an entity from.
    """
    merged = dict(current or {})
    form = dict(user_input)
    # The sheet the user filled names its own platform; a submission that
    # disagrees with the caller is refused rather than filed away somewhere.
    # The row is spelled by :mod:`.config_flow`, which owns the step it belongs
    # to; it names no configuration value of the stored block.
    named = form.get("entity_platform")
    if isinstance(named, str) and named and named != platform:
        return merged, {"base": f"the form was built for {named}, not {platform}"}
    # A closed expander submits nothing rather than zeroes, and a submission can
    # carry the markers of the flow around it (the entity dropdown of the settings
    # form travels with every sheet), so the keys that name no field of this
    # platform are dropped before the rest is merged into the block.
    form.pop(CONF_ADVANCED_FIELDS, None)
    offered = {field.key for field in fields_of(platform)} | DEVICE_FIELD_NAMES
    offered.add("entity_platform")
    offered |= {row for rows in NESTED_FORM_BLOCKS.values() for row in rows.values()}
    form = {key: value for key, value in form.items() if key in offered}

    for block_key, rows in NESTED_FORM_BLOCKS.items():
        named = [key for key in rows.values() if key in form]
        for key in rows.values():
            form.pop(key, None)
        if not named:
            # The form showed no row of the block (or the block travels with the
            # entity untouched), so what is stored keeps its value.
            continue
        block = form_to_block(user_input, block_key)
        if block:
            merged[block_key] = block
        else:
            merged.pop(block_key, None)

    for key, value in form.items():
        if _is_empty(value):
            merged.pop(key, None)
        else:
            merged[key] = _converted(key, value)

    stored_hash = (current or {}).get(CONF_ENTITY_HASH)
    if isinstance(stored_hash, str) and stored_hash:
        merged[CONF_ENTITY_HASH] = stored_hash

    try:
        validated = validate_config(platform, dict(merged))
    except vol.Invalid as err:
        return merged, {"base": humanize_error(merged, err)}
    validated.pop(CONF_COMPONENT, None)
    if CONF_ENTITY_HASH in merged:
        validated[CONF_ENTITY_HASH] = merged[CONF_ENTITY_HASH]
    return validated, {}


def _converted(key: str, value: Any) -> Any:
    """Return the stored shape of one submitted answer.

    The duration control answers a dict of the enabled units while the schema wants
    a span of time, and a dropdown answers a string where the schema wants an
    integer, so both are handed over in the shape the validators of the platform
    expect.
    """
    if isinstance(value, Mapping) and any(
        name in value
        for name in ("days", "hours", "minutes", "seconds", "milliseconds")
    ):
        try:
            return dt.timedelta(
                **{str(name): float(item) for name, item in value.items()}
            )
        except (TypeError, ValueError):
            return value
    if key == CONF_QOS and isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return value
    return value


def _is_empty(value: Any) -> bool:
    """Return True for an answer that says nothing.

    A block whose every member says nothing says nothing itself: a device block
    left with an empty list of identifiers is refused by the schema of every
    platform, so a form that was submitted without an answer for the identity of
    the device has to drop the block rather than store a hollow one.
    """
    if value is None or value in ("", [], {}):
        return True
    return isinstance(value, Mapping) and all(
        _is_empty(member) for member in value.values()
    )


# 中文：实体列表里那一行的摘要文字（名称、主题等），由集成自己写出，
# 因此不进翻译目录。
def block_summary(platform: str, block: Mapping[str, Any]) -> str:
    """Return the one line the list of entities shows for *block*.

    The name first -- that is what the user typed -- then the topic that says what
    the entity is wired to.  A block with neither still gets a line, so a row of the
    list is never blank.
    """
    parts = [
        str(value)
        for value in (
            block.get(CONF_NAME),
            block.get(CONF_STATE_TOPIC)
            or block.get(CONF_COMMAND_TOPIC)
            or block.get(CONF_AVAILABILITY_TOPIC)
            or block.get(CONF_AVAILABILITY),
        )
        if value not in (None, "")
    ]
    if parts:
        return " · ".join(parts)
    return str(block.get(CONF_ENTITY_HASH) or platform)


def platform_can_create_entities(platform: str) -> bool:
    """Return True when *platform* turns a block of the options into entities.

    The module of the platform must expose the hook the YAML configuration uses --
    ``async_setup_platform_entities``, or the ``async_setup_yaml`` the platforms with
    a cross-key validator spell that way.  A module that only answers discovery
    cannot be driven by the form, and an entity that could never be created would sit
    in the options of the hub forever.
    """
    try:
        module = import_module(f"{__package__}.{platform}")
    except ImportError:
        return False
    return callable(getattr(module, "async_setup_platform_entities", None)) or callable(
        getattr(module, "async_setup_yaml", None)
    )


# 中文：中枢可以创建哪些实体平台，按名字的字母顺序返回。
def ui_platforms() -> list[str]:
    """Return the platforms a hub can carry entities for, ready for a menu.

    A platform that was never imported has no schema registered yet, so the modules
    of the integration are imported first; the answer is sorted and limited to the
    platforms that both registered a schema and can create entities, which keeps the
    menu of the flow and the promise of the integration in step.
    """
    for platform in sorted(PLATFORM_SCHEMAS):
        _import_platform(platform)
    import_all_platforms()
    return sorted(
        platform
        for platform in PLATFORM_SCHEMAS
        if platform_can_create_entities(platform)
    )


def import_all_platforms() -> None:
    """Import every platform module of this integration.

    A platform registers its schema when its module is imported, and the options flow
    needs the whole catalog before it can offer a menu; the hub imports a module only
    when a block of it has to become an entity, so the flow does it once here.
    """
    from .const import PLATFORMS

    for platform in PLATFORMS:
        _import_platform(str(platform))


def _import_platform(platform: str) -> None:
    """Import one platform module of this integration, ignoring a failure."""
    try:
        import_module(f"{__package__}.{platform}")
    except ImportError:  # pragma: no cover - a module of this package
        return


#: The name each platform wears in the picker and in the catalogue of the
#: translated dropdown.  The catalogue of ``selector``/``platforms`` is generated
#: from this table, so the interface and the code cannot drift apart: a platform
#: added to the integration needs its own row here and nothing else.
PLATFORM_LABELS: Final[dict[str, str]] = {
    "alarm_control_panel": "报警面板",
    "binary_sensor": "二进制传感器",
    "button": "按钮",
    "camera": "摄像头",
    "climate": "温控",
    "cover": "帘布",
    "device_tracker": "设备追踪器",
    "event": "事件",
    "fan": "风扇",
    "humidifier": "加湿器",
    "image": "图像",
    "lawn_mower": "割草机",
    "light": "灯光",
    "lock": "门锁",
    "notify": "通知",
    "number": "数值",
    "scene": "场景",
    "select": "选择",
    "sensor": "传感器",
    "siren": "警报器",
    "switch": "开关",
    "text": "文本",
    "update": "更新",
    "vacuum": "吸尘器",
    "valve": "阀门",
    "water_heater": "热水器",
}


def duration_to_form(value: Any) -> Any:
    """Return *value* as the dict a duration selector submits (used by the tests)."""
    return _duration_value(value)
