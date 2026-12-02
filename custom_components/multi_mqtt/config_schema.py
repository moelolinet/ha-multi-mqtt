"""Shared validation for the Multi MQTT integration (no core MQTT imports).

This module owns the configuration keys of the integration and the schema
helpers that build the per-platform discovery/YAML schemas.  It deliberately
does not import :mod:`homeassistant.components.mqtt`; the voluptuous helpers
Home Assistant uses internally are provided by :mod:`.vol_helpers` instead, so
the schema defaults behave exactly like the ones of the official integration
(lazy defaults may depend on sibling keys).
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any, Final, cast

import voluptuous as vol
from homeassistant.const import (
    CONF_DEVICE,
    CONF_ENTITY_CATEGORY,
    CONF_ICON,
    CONF_NAME,
    CONF_VALUE_TEMPLATE,
)
from homeassistant.helpers.typing import VolSchemaType

from . import vol_helpers as v_helper
from .const import (
    CONF_AVAILABILITY,
    CONF_AVAILABILITY_MODE,
    CONF_AVAILABILITY_TEMPLATE,
    CONF_AVAILABILITY_TOPIC,
    CONF_COMPONENT,
    CONF_ENCODING,
    CONF_ENTITY_HASH,
    CONF_ENTITY_PICTURE,
    CONF_JSON_ATTRS_TEMPLATE,
    CONF_JSON_ATTRS_TOPIC,
    CONF_OBJECT_ID,
    CONF_ORIGIN,
    CONF_PLATFORM,
    CONF_UNIQUE_ID,
    DOMAIN,
)
from .util import valid_publish_topic, valid_subscribe_topic
from .vol_defaults import resolve_defaults
from .voluptuous_compat import UNSET as UNSET_MARKER

# Re-export the HA compatible validators so platform modules can use them.
string = v_helper.string
boolean = v_helper.boolean
ensure_list = v_helper.ensure_list
entity_id = v_helper.entity_id
entity_ids = v_helper.entity_ids
temperature = v_helper.temperature
positive_int = v_helper.positive_int
positive_float = v_helper.positive_float
multi_validate = v_helper.multi_validate

# ---------------------------------------------------------------------------
# Keys the integration owns (not exported by homeassistant.const)
# ---------------------------------------------------------------------------
CONF_OPTIONS: Final = "options"
CONF_HUB: Final = "hub"
CONF_QOS: Final = "qos"
CONF_RETAIN: Final = "retain"
CONF_STATE_TOPIC: Final = "state_topic"
CONF_TOPIC: Final = "topic"
CONF_AVAILABILITY_PAYLOAD_ON: Final = "payload_available"
CONF_AVAILABILITY_PAYLOAD_OFF: Final = "payload_not_available"
CONF_PAYLOAD_ON: Final = "payload_on"
CONF_PAYLOAD_OFF: Final = "payload_off"
CONF_PAYLOAD_RESET: Final = "payload_reset"
CONF_PAYLOAD_PRESS: Final = "payload_press"
CONF_SCHEMA: Final = "schema"
CONF_SUGGESTED_AREA: Final = "suggested_area"
CONF_ENABLED_BY_DEFAULT: Final = "enabled_by_default"
CONF_DISABLED_BY_DEFAULT: Final = "disabled_by_default"
CONF_FORCE_UPDATE: Final = "force_update"

DEFAULT_PAYLOAD_ON: Final = "ON"
DEFAULT_PAYLOAD_OFF: Final = "OFF"
DEFAULT_PAYLOAD_AVAILABLE: Final = "online"
DEFAULT_PAYLOAD_NOT_AVAILABLE: Final = "offline"
DEFAULT_AVAILABILITY_MODE: Final = "latest"

AVAILABILITY_MODES: Final = ("latest", "any", "all")
PAYLOAD_NONE: Final = "None"
PAYLOAD_EMPTY_JSON: Final = "{}"


# ---------------------------------------------------------------------------
# Template validators (bound to the running hass instance)
# ---------------------------------------------------------------------------
def _template_value(value: Any) -> Any:
    """Validate a Jinja2 template through the core validator.

    ``cv.template`` needs a hass instance; during schema validation the core
    helper resolves it from the event loop context, which is always the case for
    this integration because entity configurations are validated from the loop.
    A configuration that is validated a second time carries the ``Template`` the
    first pass produced; it is re-bound here so the value always belongs to the
    hass instance that validates it, exactly like the core validator does.  The
    instance is taken from the same context helper ``cv.template`` uses, because
    a template that is compiled against a stand-in for the running instance
    raises as soon as it renders.
    """
    from homeassistant.helpers import config_validation as cv
    from homeassistant.helpers.frame import MissingIntegrationFrame

    from .entity import _rebind

    try:
        # The same helper ``cv.template`` resolves its instance with.
        hass = cv._async_get_hass_or_none()
    except MissingIntegrationFrame:
        hass = None
    try:
        validated = cv.template(value)
    except vol.Invalid:
        if not template_ish(value):
            raise
        validated = value
    if hass is not None and template_ish(validated):
        return _rebind(validated, hass)
    return validated


def template_ish(value: Any) -> bool:
    """Return True when *value* is a Home Assistant template object."""
    from homeassistant.helpers import template

    return isinstance(value, template.Template)


TEMPLATE_VALIDATOR: Final = _template_value


def icon(value: Any) -> str:
    """Validate a Material Design icon name."""
    from homeassistant.helpers import config_validation as cv

    return cv.icon(value)


def url(value: Any) -> str:
    """Validate an URL."""
    from homeassistant.helpers import config_validation as cv

    return cv.url(value)


def regex(value: Any) -> Any:
    """Validate a regular expression."""
    from homeassistant.helpers import config_validation as cv

    return cv.is_regex(value)


def time_period(value: Any) -> Any:
    """Validate a time period."""
    from homeassistant.helpers import config_validation as cv

    return cv.time_period(value)


# ---------------------------------------------------------------------------
# Validators
# ---------------------------------------------------------------------------
def valid_publish_topic_strict(value: str) -> str:
    """Return *value*, raising when it cannot be published to."""
    if not valid_publish_topic(str(value)):
        raise vol.Invalid(f"Invalid publish topic: {value}")
    return str(value)


def valid_subscribe_topic_strict(value: str) -> str:
    """Return *value*, raising when it is not a valid subscription filter."""
    if not valid_subscribe_topic(str(value)):
        raise vol.Invalid(f"Invalid subscribe topic: {value}")
    return str(value)


QOS_SCHEMA = vol.All(vol.Coerce(int), vol.In((0, 1, 2)))
SINGLE_QOS_SCHEMA = QOS_SCHEMA
ENCODING_SCHEMA = vol.All(string, vol.Any("utf-8", "raw"))
AVAILABILITY_MODE_SCHEMA = vol.All(string, vol.In(AVAILABILITY_MODES))
ENTITY_CATEGORIES_SCHEMA = vol.In(("config", "diagnostic", "system"))


#: Namespace with the validators, mirroring ``homeassistant.helpers.cv`` usage
#: inside the platform modules of the official integration.
class _CvNamespace:
    """Validator namespace so call sites read like the HA helpers."""

    string = staticmethod(string)
    boolean = staticmethod(boolean)
    positive_int = staticmethod(positive_int)
    positive_float = staticmethod(positive_float)
    icon = staticmethod(icon)
    url = staticmethod(url)
    is_regex = staticmethod(regex)
    time_period = staticmethod(time_period)
    template = staticmethod(_template_value)
    ensure_list = staticmethod(ensure_list)
    entity_id = staticmethod(entity_id)
    entity_ids = staticmethod(entity_ids)
    temperature = staticmethod(temperature)


cv = _CvNamespace()


def _connection_pairs(value: Any) -> Any:
    """Return the connection pairs of a device block.

    ``connections`` is normally written as a list of ``[kind, value]`` pairs, but
    a ``{kind: value}`` mapping is accepted as well: ``ensure_list`` would wrap a
    mapping into one single non-pair item, so the pairs are unpacked first.
    The payload of a device block is validated outside of an entity context, so
    the pairs are kept as plain lists.
    """
    if isinstance(value, Mapping):
        return [[str(key), str(item)] for key, item in value.items()]
    return ensure_list(value)


def validate_device_has_at_least_one_identifier(value: dict) -> dict:
    """Validate a device info block has at least one identifying value."""
    if value.get("identifiers") or value.get("connections"):
        return value
    raise vol.Invalid(
        "Device must have at least one identifying value in "
        "'identifiers' and/or 'connections'"
    )


# ---------------------------------------------------------------------------
# Shared schema blocks (equivalents of the official *_SCHEMA helpers)
# ---------------------------------------------------------------------------
AVAILABILITY_SINGLE_SCHEMA = vol.Schema(
    {
        vol.Exclusive(
            CONF_AVAILABILITY_TOPIC, "availability"
        ): valid_subscribe_topic_strict,
        vol.Optional(CONF_AVAILABILITY_TEMPLATE): cv.template,
        vol.Optional(
            CONF_AVAILABILITY_PAYLOAD_ON, default=DEFAULT_PAYLOAD_AVAILABLE
        ): string,
        vol.Optional(
            CONF_AVAILABILITY_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_NOT_AVAILABLE
        ): string,
    }
)

# A single availability entry may be written as a plain mapping; it is wrapped
# into a list so every entry carries the payload defaults of the block below.
_AVAILABILITY_ENTRY_SCHEMA = vol.All(
    cv.ensure_list,
    [
        vol.Schema(
            {
                vol.Optional(CONF_AVAILABILITY_TOPIC): valid_subscribe_topic_strict,
                vol.Optional(CONF_AVAILABILITY_TEMPLATE): cv.template,
                vol.Optional(
                    CONF_AVAILABILITY_PAYLOAD_ON,
                    default=DEFAULT_PAYLOAD_AVAILABLE,
                ): string,
                vol.Optional(
                    CONF_AVAILABILITY_PAYLOAD_OFF,
                    default=DEFAULT_PAYLOAD_NOT_AVAILABLE,
                ): string,
                vol.Optional(CONF_VALUE_TEMPLATE): cv.template,
            },
            extra=vol.ALLOW_EXTRA,
        )
    ],
)

AVAILABILITY_LIST_SCHEMA = vol.Schema(
    {
        vol.Exclusive(CONF_AVAILABILITY, "availability"): _AVAILABILITY_ENTRY_SCHEMA,
    }
)

AVAILABILITY_SCHEMA = AVAILABILITY_SINGLE_SCHEMA.extend(AVAILABILITY_LIST_SCHEMA.schema)

DEVICE_INFO_SCHEMA = vol.All(
    vol.Schema(
        {
            vol.Optional("identifiers", default=list): vol.All(
                cv.ensure_list, [string]
            ),
            vol.Optional("connections", default=list): vol.All(
                _connection_pairs,
                vol.Any(
                    [],
                    vol.All(
                        vol.Length(min=1),
                        [
                            vol.All(
                                vol.Coerce(list),
                                vol.Length(2, 2),
                                [vol.Coerce(str)],
                            )
                        ],
                    ),
                ),
            ),
            vol.Optional("manufacturer"): string,
            vol.Optional("model"): string,
            vol.Optional("model_id"): string,
            vol.Optional(CONF_NAME): string,
            vol.Optional("hw_version"): string,
            vol.Optional("serial_number"): string,
            vol.Optional("sw_version"): string,
            vol.Optional("via_device"): string,
            vol.Optional(CONF_SUGGESTED_AREA): string,
            vol.Optional("configuration_url"): cv.url,
            vol.Optional("entry_type"): string,
        }
    ),
    validate_device_has_at_least_one_identifier,
)

ORIGIN_INFO_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_NAME): string,
        vol.Optional("sw"): string,
        vol.Optional("url"): cv.url,
    }
)

BASE_SCHEMA = vol.Schema(
    {
        # The hash that names a UI entity for editing.  It is written by the
        # options flow and read by the loader of the stored entities, and no
        # platform asks for it, so the shared block is where it belongs.
        vol.Optional(CONF_ENTITY_HASH): string,
        vol.Optional(
            CONF_AVAILABILITY_MODE, default=DEFAULT_AVAILABILITY_MODE
        ): AVAILABILITY_MODE_SCHEMA,
        vol.Optional(CONF_ENCODING, default="utf-8"): string,
        vol.Optional(CONF_QOS, default=0): QOS_SCHEMA,
    }
)

ENTITY_COMMON_SCHEMA = vol.Schema(
    {
        vol.Optional(CONF_DEVICE): DEVICE_INFO_SCHEMA,
        vol.Optional(CONF_ORIGIN): ORIGIN_INFO_SCHEMA,
        vol.Optional(CONF_ENABLED_BY_DEFAULT, default=True): cv.boolean,
        vol.Optional(CONF_ENTITY_CATEGORY): ENTITY_CATEGORIES_SCHEMA,
        vol.Optional(CONF_ENTITY_PICTURE): string,
        vol.Optional(CONF_ICON): cv.icon,
        vol.Optional(CONF_JSON_ATTRS_TOPIC): valid_subscribe_topic_strict,
        vol.Optional(CONF_JSON_ATTRS_TEMPLATE): cv.template,
        vol.Optional(CONF_NAME): vol.Any(string, None),
        vol.Optional(CONF_OBJECT_ID): string,
        vol.Optional(CONF_UNIQUE_ID): string,
    }
)

PAYLOAD_ON_OFF_SCHEMA = vol.Schema(
    {
        vol.Optional(CONF_PAYLOAD_ON, default=DEFAULT_PAYLOAD_ON): string,
        vol.Optional(CONF_PAYLOAD_OFF, default=DEFAULT_PAYLOAD_OFF): string,
    }
)

#: MQTT 5 user properties: ``{name: value}`` or ``[[name, value], ...]``.
USER_PROPERTIES_SCHEMA = vol.Any(
    {str: vol.Coerce(str)},
    vol.All(
        cv.ensure_list,
        [vol.All(vol.Length(2, 2), [vol.Coerce(str), vol.Coerce(str)])],
    ),
)

#: The MQTT 5 properties a ``publish`` service call may carry.  Only the
#: properties paho supports for PUBLISH packets are accepted.
PROPERTIES_SCHEMA = vol.Schema(
    {
        vol.Optional("content_type"): cv.string,
        vol.Optional("content_encoding"): cv.string,
        vol.Optional("user_properties"): USER_PROPERTIES_SCHEMA,
    },
    extra=vol.ALLOW_EXTRA,
)

HUB_TARGET_SCHEMA = vol.Any(string, vol.All(cv.ensure_list, [string]))

# ---------------------------------------------------------------------------
# Platform schema registry
# ---------------------------------------------------------------------------
PLATFORM_SCHEMAS: dict[str, VolSchemaType] = {}


def register_platform_schema(platform: str, schema: VolSchemaType) -> VolSchemaType:
    """Register the discovery/YAML schema of one entity platform.

    Platforms call this at import time.  The schema is used by the discovery
    engine (``validate_config``) and by the YAML configuration of the
    integration.  It must be an extending-capable schema so the shared blocks
    below can be merged into it.
    """
    PLATFORM_SCHEMAS[platform] = schema
    return schema


#: The schema blocks every entity configuration accepts, no matter which platform
#: it belongs to.  ``make_discovery_schema`` merges them into the platform schema.
COMMON_ENTITY_BLOCKS: Final = (AVAILABILITY_SCHEMA, ENTITY_COMMON_SCHEMA, BASE_SCHEMA)

_COMMON_BLOCKS: Final = COMMON_ENTITY_BLOCKS


def _schema_dict(schema: VolSchemaType) -> dict[Any, Any]:
    """Return the schema entries of *schema* as a plain dictionary.

    A ``voluptuous`` ``Schema`` stores its marker objects (``Required`` /
    ``Optional`` / ``Exclusive``) as keys, and two markers with the same name
    compare equal while the *first* inserted key object is kept by ``dict``.
    Bare string keys are normalised to the marker object that carries their
    default so a merge can never leave two entries with the same name behind.
    A ``vol.All`` / ``vol.Schema`` wrapper -- what ``make_discovery_schema``
    builds around a platform schema -- is unwrapped first.
    """
    schema = _unwrap_dict_schema(schema)
    inner = getattr(schema, "schema", schema)
    if not isinstance(inner, dict):
        msg = f"Schema {schema!r} is not dictionary based"
        raise vol.Invalid(msg)
    # ``voluptuous`` stores its markers as keys, and two markers of the same
    # name compare equal while a ``dict`` keeps the *first* key object; the
    # entry of the marker that carries a default is the one a merge must keep,
    # otherwise the default of a shared block replaces the default of the
    # platform schema and disappears with it (a binary sensor would lose its
    # ``ON`` state payload in favour of the shared ``online``).
    entries: dict[str, tuple[Any, Any]] = {}
    markers: dict[str, Any] = {}
    for key, value in inner.items():
        if isinstance(key, (vol.Exclusive, vol.Remove)):
            # An ``Exclusive`` marker only groups its entries inside its own
            # schema and ``Remove`` deletes one, so both are handed over as
            # plain entries -- an exclusive pair merged into a schema that
            # spells one of its keys differently is still a valid either/or.
            name = key.schema if hasattr(key, "schema") else key
            markers.setdefault(str(name), key)
            entries.setdefault(str(name), (key, value))
            continue
        name = key if isinstance(key, str) else getattr(key, "schema", key)
        current = entries.get(str(name))
        if current is None or _marker_default_weight(key) > _marker_default_weight(
            current[0]
        ):
            markers[str(name)] = key
            entries[str(name)] = (key, value)
    return {markers[name]: value for name, (_marker, value) in entries.items()}


_DEFAULT_WEIGHTS: Final = {
    "required": 4,
    "exclusive": 3,
    "in": 2,
    "marker": 1,
    "string": 0,
}


def _marker_default_weight(key: Any) -> int:
    """Rank schema keys by how much information they carry.

    A ``Required`` marker or a plain string without a default cannot be
    allowed to win over an ``Optional(..., default=...)`` marker of the same
    name: the default would be lost when the entries are merged.  ``Ellipsis``
    is ``Required``'s spelling, hence the same rank.
    """
    if isinstance(key, vol.Required):
        return _DEFAULT_WEIGHTS["required"]
    if key is Ellipsis:
        return _DEFAULT_WEIGHTS["required"]
    if isinstance(key, vol.Exclusive):
        return _DEFAULT_WEIGHTS["exclusive"]
    if isinstance(key, vol.In):
        return _DEFAULT_WEIGHTS["in"]
    if isinstance(key, vol.Optional):
        has_default = getattr(key, "default", UNSET_MARKER) is not UNSET_MARKER
        return _DEFAULT_WEIGHTS["marker"] + (1 if has_default else 0)
    if isinstance(key, str):
        return _DEFAULT_WEIGHTS["string"]
    return -1


def _unwrap_dict_schema(schema: VolSchemaType) -> Any:
    """Return the ``Schema`` (or mapping) inside voluptuous wrappers.

    ``vol.All`` keeps its validators in ``validators`` and ``vol.Schema`` wraps
    one schema in another; both appear when a platform registers a schema that
    carries cross-key validation.
    """
    current: Any = schema
    seen: set[int] = set()
    while id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, dict):
            return current
        if isinstance(current, vol.Schema):
            # ``Schema.schema`` of a compiled schema *is* its entry mapping.
            inner = current.schema
            if isinstance(inner, dict):
                return inner
        inner = getattr(current, "schema", None)
        if isinstance(inner, dict):
            return inner
        validators = getattr(current, "validators", None)
        if isinstance(validators, (list, tuple)) and validators:
            current = validators[0]
            continue
        if inner is None:
            break
        current = inner
    msg = f"Schema {schema!r} is not dictionary based"
    raise vol.Invalid(msg)


def merged_platform_schema(platform: str) -> VolSchemaType:
    """Return the *platform* schema extended with every shared block.

    The merged schema is what ``validate_config`` runs a discovery payload (or a
    YAML block) through.  Platform entries are applied *last*, so a platform's
    own defaults always win over the shared blocks -- in the official
    integration ``binary_sensor`` extends the availability block the same way
    and therefore defaults ``payload_available`` to ``ON``, while a platform
    without its own ``payload_available`` keeps the shared ``online`` default.
    """
    platform_schema: VolSchemaType = PLATFORM_SCHEMAS.get(platform) or vol.Schema(
        {}, extra=vol.ALLOW_EXTRA
    )
    merged: dict[Any, Any] = _schema_dict(platform_schema)
    for block in _COMMON_BLOCKS:
        for key, value in _schema_dict(block).items():
            # ``str(vol.Optional("qos")) == "qos"``: a name the platform already
            # defines keeps its own entry, everything else is added.
            if str(key) not in {str(name) for name in merged}:
                merged[key] = value
    merged_schema: VolSchemaType = vol.Schema(merged, extra=vol.ALLOW_EXTRA)
    cross_validator = _cross_validator(platform_schema)
    if cross_validator is not None:
        # A platform registered ``vol.All(<dict schema>, <validator>)`` (what
        # ``make_discovery_schema`` produces for e.g. ``fan``/``humidifier``);
        # keep the cross-key validation alive after the merge.
        merged_schema = vol.All(merged_schema, cross_validator)
    return merged_schema


def _cross_validator(schema: Any) -> Any:
    """Return the extra validators a wrapped platform schema carries."""
    validators = getattr(schema, "validators", None)
    if not isinstance(validators, (list, tuple)) or len(validators) < 2:
        return None
    extra = list(validators[1:])
    if len(extra) == 1:
        return extra[0]
    return vol.All(*extra)


def validate_config(platform: str, config: dict[str, Any]) -> dict[str, Any]:
    """Validate/normalise one entity configuration for *platform*.

    Unknown platforms are passed through so a hub keeps working when a platform
    module has not been imported (yet).
    """
    try:
        schema = merged_platform_schema(platform)
    except vol.Invalid:
        return config
    try:
        validated = cast("dict", schema(config))
    except vol.Invalid:
        # Re-run the bare dict schema so the error names the offending key
        # instead of the outer validator pipeline.
        inner = _unwrap_dict_schema(schema)
        if isinstance(inner, dict):
            cast("dict", vol.Schema(inner, extra=vol.ALLOW_EXTRA)(config))
        raise
    return resolve_defaults(schema, validated)


def unique_id_is_derived(config: Mapping[str, Any]) -> bool:
    """Return True when *config* has no unique id of its own.

    Every entity platform derives the default unique id from the ``name`` (or
    the ``object_id``) of the block when the block carries none, so the caller
    cannot tell the two cases apart from the validated config alone.
    """
    value = config.get(CONF_UNIQUE_ID)
    return not (isinstance(value, str) and value)


def namespaced_unique_id(hub: Any, config: dict[str, Any]) -> str | None:
    """Return the unique id of an entity, namespaced with the hub id.

    Entities discovered through MQTT get ``<hub entry id>_<unique id>`` (or a
    hash of the discovery topic when the payload carries no ``unique_id``), so
    two brokers advertising the same device never collide in the registry.
    """
    unique_id = config.get(CONF_UNIQUE_ID) or config.get(CONF_ENTITY_HASH)
    if isinstance(unique_id, str) and unique_id:
        # Home Assistant namespaces the unique id of an entity with the id of
        # the config entry that created it; the payload carries the bare value
        # its author wrote.  A value that already carries one namespace (the
        # entry id or the generic integration prefix) is kept as it is so an
        # update never nests a second namespace and never renames the entity.
        for prefix in (f"{hub.hub_id}_", DOMAIN + "_"):
            if unique_id.startswith(prefix):
                return unique_id
        entry_id = getattr(hub, "hub_id", None)
        if isinstance(entry_id, str) and entry_id:
            return f"{entry_id}_{unique_id}"
        return unique_id
    topic = config.get("topic")
    platform = config.get(CONF_PLATFORM) or config.get(CONF_COMPONENT) or ""
    if isinstance(topic, str) and topic:
        digest = hashlib.sha256(f"{platform}|{topic}".encode()).hexdigest()[:16]
        return f"{hub.hub_id}_{digest}"
    return None


async def async_discovery_service_data(hub: Any) -> dict[str, Any]:
    """Return the service data used by the (legacy) discovery service."""
    return {
        "hub": hub.hub_id,
        "prefix": hub.discovery_prefix,
        "enabled": hub.discovery_enabled,
    }
