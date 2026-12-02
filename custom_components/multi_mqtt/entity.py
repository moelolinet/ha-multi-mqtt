"""Shared plumbing for the Multi MQTT entity platforms.

This module is private to the Multi MQTT integration.  It replaces the parts of
``homeassistant.components.mqtt.{entity,models,subscription,config,schemas}``
that a custom integration may not import: payload/value templates, topic
subscriptions, availability, ``json_attributes``, device info and the discovery
plumbing are re-implemented here on top of the Multi MQTT hub and client.

Contracts owned by other Multi MQTT modules that this module consumes.  Every
lookup happens at runtime so a helper that is not implemented yet degrades
gracefully instead of breaking the import:

* ``config_schema.validate_config(platform, config) -> dict``
  Validate and normalise one entity configuration for *platform*; raises
  ``vol.Invalid`` when the configuration is not usable.
* ``config_schema.namespaced_unique_id(hub, config) -> str``
  Return the hub namespaced unique id used as the entity unique id.
* ``discovery.discovery_service_existing_entities(hub, platform) -> dict``
  Return the discovery payloads already registered for *platform* (keyed by
  discovery hash) so a platform loaded late still creates the entities it missed.
* ``hub.MultiMqttHub.async_subscribe(topic, callback_, qos, options)`` where
  ``callback_(topic, payload: bytes | None, qos: int, retain: bool)`` is called
  from the event loop and the returned callable unsubscribes.
* ``hub.MultiMqttHub.async_publish(topic, payload, qos, retain, encoding,
  properties)``.
* ``client.MessageData`` -- ``topic``, ``payload``, ``qos``, ``retain``,
  ``properties``.
* optional ``hub.MULTI_MQTT_STATE_WRITE_REQUESTS`` -- an object exposing
  ``write_state_request(entity)`` (or the coroutine ``async_request(entity)``)
  used to coalesce state writes.  Without it this module uses its own
  :class:`MqttStateWriteRequests` helper.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import functools
import hashlib
import importlib
import inspect
import json
import logging
import re
import threading
import weakref
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any, Final, Protocol, cast, runtime_checkable

import voluptuous as vol
from homeassistant.components.sensor import ATTR_LAST_RESET
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    ATTR_ENTITY_ID,
    ATTR_NAME,
    CONF_DEVICE,
    CONF_ENTITY_CATEGORY,
    CONF_ICON,
    CONF_NAME,
    CONF_PLATFORM,
    CONF_UNIQUE_ID,
)
from homeassistant.core import (
    CALLBACK_TYPE,
    HassJob,
    HassJobType,
    HomeAssistant,
    callback,
)
from homeassistant.exceptions import HomeAssistantError, TemplateError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity, template
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.config_validation import time_period as cv_time_period
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback, EntityPlatform
from homeassistant.helpers.typing import ConfigType, DiscoveryInfoType, VolSchemaType
from homeassistant.util.json import json_loads

from .client import MessageData
from .config_schema import (
    CONF_ENABLED_BY_DEFAULT,
    CONF_HUB,
)
from .const import (
    AVAILABILITY_ALL,
    AVAILABILITY_ANY,
    CONF_AVAILABILITY,
    CONF_AVAILABILITY_MODE,
    CONF_AVAILABILITY_TEMPLATE,
    CONF_AVAILABILITY_TOPIC,
    CONF_COMMAND_TOPIC,
    CONF_COMPONENT,
    CONF_ENCODING,
    CONF_ENTITY_HASH,
    CONF_ENTITY_PICTURE,
    CONF_OBJECT_ID,
    CONF_QOS,
    CONF_RETAIN,
    CONF_STATE_TOPIC,
    CONF_TOPIC,
    CONF_VALUE_TEMPLATE,
    DATA_HUBS,
    DATA_LISTENERS,
    DEFAULT_ENCODING,
    DEFAULT_QOS,
    DEFAULT_RETAIN,
    DOMAIN,
    SIGNAL_DISCOVERY_REMOVE,
    SIGNAL_DISCOVERY_UPDATE,
)
from .hub import MultiMqttHub

_LOGGER = logging.getLogger(__name__)

PLATFORM_NUMBER: Final = "number"
PLATFORM_TEXT: Final = "text"
PLATFORM_SELECT: Final = "select"
PLATFORM_SCENE: Final = "scene"
PLATFORM_IMAGE: Final = "image"
PLATFORM_UPDATE: Final = "update"

PLATFORM_NAMES: Final[frozenset[str]] = frozenset(
    {
        PLATFORM_NUMBER,
        PLATFORM_TEXT,
        PLATFORM_SELECT,
        PLATFORM_SCENE,
        PLATFORM_IMAGE,
        PLATFORM_UPDATE,
    }
)

# ---------------------------------------------------------------------------
# keys shared with the official MQTT integration
# ---------------------------------------------------------------------------
CONF_AVAILABILITY_PAYLOAD_ON: Final = "availability_payload_on"
CONF_AVAILABILITY_PAYLOAD_OFF: Final = "availability_payload_off"
CONF_PAYLOAD_AVAILABLE: Final = "payload_available"
CONF_PAYLOAD_NOT_AVAILABLE: Final = "payload_not_available"
CONF_JSON_ATTRS_TOPIC: Final = "json_attributes_topic"
CONF_JSON_ATTRS_TEMPLATE: Final = "json_attributes_template"
CONF_OPTIMISTIC: Final = "optimistic"

AVAILABILITY_LATEST: Final = "latest"
AVAILABILITY_MODES: Final = (AVAILABILITY_ALL, AVAILABILITY_ANY, AVAILABILITY_LATEST)

DEFAULT_PAYLOAD_AVAILABLE: Final = "online"
DEFAULT_PAYLOAD_NOT_AVAILABLE: Final = "offline"
DEFAULT_AVAILABILITY_MODE: Final = AVAILABILITY_LATEST
DEFAULT_OPTIMISTIC: Final = False
DEFAULT_NAME: Final = "MQTT"

TOPIC: Final = "topic"
DISCOVERY_HASH: Final = "discovery_hash"
ATTR_VALUE_TEMPLATE: Final = "value_template"
ATTR_COMMAND_TEMPLATE: Final = "command_template"

UNSET: Final = object()

ReceiveMessageType = MessageData


# ---------------------------------------------------------------------------
# config validation primitives (equivalents of the ``cv.*`` helpers)
# ---------------------------------------------------------------------------
def string(value: Any) -> str:
    """Accept a string, like ``cv.string`` does."""
    if isinstance(value, str):
        return value
    raise vol.Invalid(f"expected a string, got {value!r}")


def boolean(value: Any) -> bool:
    """Accept a boolean, like ``cv.boolean`` does."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.lower()
        if lowered in ("true", "yes", "on", "1"):
            return True
        if lowered in ("false", "no", "off", "0"):
            return False
    raise vol.Invalid(f"expected a boolean, got {value!r}")


def positive_int(value: Any) -> int:
    """Accept a non negative integer, like ``cv.positive_int`` does."""
    try:
        number = int(value)
    except (TypeError, ValueError) as err:
        raise vol.Invalid(f"expected an integer, got {value!r}") from err
    if number < 0:
        raise vol.Invalid(f"expected a positive integer, got {number}")
    return number


def icon(value: Any) -> str:
    """Accept an icon, like ``cv.icon`` does."""
    text = string(value)
    if ":" not in text:
        raise vol.Invalid("Icons should be specified in the form 'prefix:name'")
    return text


def url(value: Any) -> str:
    """Accept an URL, like ``cv.url`` does."""
    text = string(value)
    if re.match(r"^\w+\:\/\/", text) is None:
        raise vol.Invalid("does not match regular expression ^\\w+\\:\\/\\/")
    return text


def regex(value: Any) -> re.Pattern[str]:
    """Accept a regular expression, like ``cv.is_regex`` does."""
    text = string(value)
    try:
        return re.compile(text)
    except re.error as err:
        raise vol.Invalid(f"Regular expression is invalid: {err}") from err


def time_period(value: Any) -> dt.timedelta:
    """Accept a time period, like ``cv.time_period`` does."""
    if isinstance(value, dt.timedelta):
        return value
    if isinstance(value, Mapping):
        try:
            return dt.timedelta(
                **{str(key): float(item) for key, item in value.items()}
            )
        except (TypeError, ValueError) as err:
            raise vol.Invalid(f"Invalid time period: {value!r}") from err
    try:
        return cv_time_period(value)
    except vol.Invalid:
        raise
    except (TypeError, ValueError, OverflowError) as err:
        raise vol.Invalid(f"Invalid time period: {value!r}") from err


def make_template_factory(hass: HomeAssistant) -> Callable[[Any], template.Template]:
    """Return a template validator bound to *hass*.

    ``homeassistant.helpers.template.Template`` needs a hass instance to build
    the Jinja environment; the core ``cv.template`` validator resolves one from
    the running event loop.  Schemas in this integration are built while a hub
    is being set up, so platforms use this factory instead of ``cv.template``.
    The validator is idempotent: an entity configuration is validated more than
    once and the second pass sees the ``Template`` the first pass produced.
    """

    def _validate(value: Any) -> template.Template:
        if isinstance(value, template.Template):
            return _rebind(value, hass)
        text = string(value)
        if not text:
            msg = "Template cannot be empty"
            raise vol.Invalid(msg)
        try:
            compiled = template.Template(text, hass)
            compiled.ensure_valid()
        except TemplateError as err:
            raise vol.Invalid(str(err)) from err
        return compiled

    return _validate


def bind_config_templates(
    hass: HomeAssistant, config: Mapping[str, Any]
) -> dict[str, Any]:
    """Return *config* with every template bound to *hass*.

    A schema is validated outside of an entity context, so the ``Template``
    objects a validated configuration carries may have been built without a hass
    instance.  Home Assistant binds them when an integration consumes the
    configuration; without that step a render trips the assertion of the helper.
    A configuration that is a :class:`~homeassistant.helpers.template.Template`
    itself (a name or icon template) is bound the same way.
    """
    bound: dict[str, Any] = {}
    for key, value in config.items():
        bound[str(key)] = _bind_value(value, hass)
    return bound


def _bind_value(value: Any, hass: HomeAssistant) -> Any:
    """Return *value* with every reachable template bound to *hass*."""
    if isinstance(value, template.Template):
        return _rebind(value, hass)
    if isinstance(value, Mapping):
        return {key: _bind_value(item, hass) for key, item in value.items()}
    if isinstance(value, list):
        return [_bind_value(item, hass) for item in value]
    if isinstance(value, tuple):
        return tuple(_bind_value(item, hass) for item in value)
    return value


#: The template wrappers that hold one template, kept weakly so a removed entity
#: does not keep its templates alive.
_TEMPLATE_OWNERS: Final = weakref.WeakKeyDictionary()


def add_template_owner(value: template.Template, owner: entity.Entity | object) -> None:
    """Remember that *owner* renders *value*.

    The entity base prepares every template of an entity through this registry:
    platforms keep their template wrappers in their own containers, so walking the
    configuration alone would not find them.
    """
    owners = _TEMPLATE_OWNERS.setdefault(value, [])
    ref = weakref.ref(owner)
    if not any(existing() is owner for existing in owners):
        owners.append(ref)


_WRAPPER_TYPES: tuple[type, ...] = ()


@runtime_checkable
@runtime_checkable
class _TemplateOwner(Protocol):
    """What the preparation needs from a wrapper of a template."""

    @property
    def hass(self) -> HomeAssistant | None:
        """Return the hass instance of the entity that renders the template."""


def _wrapper_types() -> tuple[type, ...]:
    """Return the renderer classes of this module.

    The classes are declared further down the module than the walk that needs
    them, so the pair is resolved the first time the walk runs.
    """
    global _WRAPPER_TYPES
    if not _WRAPPER_TYPES:
        _WRAPPER_TYPES = (MqttCommandTemplate, MqttValueTemplate)
    return _WRAPPER_TYPES


def _is_wrapper(item: Any) -> bool:
    """Return True for a template renderer of this integration."""
    return type(item) in _wrapper_types()


_OPAQUE_TYPES: tuple[type, ...] = (
    template.Template,
    template.TemplateStateFromEntityId,
    template.AllStates,
    template.DomainStates,
    template.StateTranslated,
)


def _opaque(item: Any) -> bool:
    """Return True for a node whose attributes are not the values it holds.

    A template, a state accessor of a template and the state proxies of the
    template helpers answer an unknown attribute with a domain lookup, so a
    probe for the instance dictionary of such an object raises instead of
    returning nothing.  None of those kinds holds a renderer: a template is
    reached through the wrapper that wraps it.
    """
    return isinstance(item, _OPAQUE_TYPES)


def _descend(item: Any) -> list[Any]:
    """Return the values a node of a walk hands over to the next step.

    Only a real dictionary is read here: a mapping that is not one -- the
    header container of a client library, for instance -- can refuse to be
    iterated at all.
    """
    if isinstance(item, dict):
        return list(item.values())
    if isinstance(item, (str, bytes)):
        return []
    if isinstance(item, (list, tuple, set, frozenset)):
        return list(item)
    # A renderer hands its template to the walk -- that is what the
    # preparation compiles -- and the preparation gives it back its entity,
    # which the walk of an entity finds again through the owner of the wrapper.
    if _is_wrapper(item):
        # A renderer of this module hands over its own internals.
        return [item.template, item._entity]
    return []


def _children(item: Any) -> list[Any]:
    """Return the values *item* holds, tolerating objects that refuse a probe.

    A node hands its values over twice over: as the elements of a container or
    the template of a renderer (see :func:`_descend`), and as the public
    instance attributes of an object.  The attributes of a renderer are
    followed because the preparation looks only at the templates an entity
    reaches through them, while the owner of a renderer -- the entity, usually
    -- brings the walk back to the renderers the configuration does not name.
    """
    try:
        values = _descend(item)
    except Exception:
        return []
    if isinstance(item, (str, bytes, int, float, complex, bool, type)):
        return values
    if _opaque(item):
        return values
    try:
        attributes = list(vars(item).items())
    except Exception:
        return values
    for name, attribute in attributes:
        if name.startswith("__"):
            continue
        try:
            if callable(attribute):
                continue
        except Exception:
            continue
        values.append(attribute)
    return values


def _walk(value: Any) -> Iterator[Any]:
    """Yield every node reachable from *value*, once.

    A platform stores its renderers in its own attributes rather than in the
    configuration mapping, so the walk reads the instance attributes of the
    objects it reaches as well, including the private ones: a platform keeps
    its renderers there.  What the walk does not follow is the bookkeeping of
    Home Assistant itself -- the dunders of an object -- and a callable, which
    is a bound method of an object rather than a value it presents.  Every
    probe is guarded, because a node the walk cannot read is a node that
    cannot hold a renderer of this integration: a mapping that is not a
    dictionary can refuse to be iterated, and an object that answers an unknown
    attribute with a lookup of its own raises on a probe for its attributes.
    """
    seen: set[int] = set()
    stack: list[Any] = [value]
    while stack:
        item = stack.pop()
        if id(item) in seen:
            continue
        seen.add(id(item))
        # A wrapper is yielded once: the entity that reaches it first is the
        # entity it belongs to, so a later node must not take its owner away.
        yield item
        for child in _children(item):
            if id(child) not in seen:
                stack.append(child)


def refresh_template_owners(owner: Any) -> None:
    """Give *owner* to every renderer reachable from it.

    The owner registry is keyed by the template object, so it cannot name a
    renderer that wraps no template: the optional feature of a platform keeps
    such a renderer until a payload gives it one.  Walking the entity lets the
    preparation below name those renderers too, which is what keeps a platform
    that hands over a fresh renderer -- instead of rebinding the old one --
    from losing the entity, and with it the hass instance and the ``this``
    variable, of its templates.
    """
    for node in _walk(owner):
        if _is_wrapper(node):
            # The walk owns every renderer it binds, so it may use the hook the
            # renderers keep for it.
            node._bind_owner(owner)


async def async_prepare_config_templates(config: Mapping[str, Any]) -> None:
    """Bind and compile every template an entity renders.

    An integration that consumes a configuration has to bind its templates to its
    hass instance and compile them (the way ``Template.async_init`` does),
    otherwise the first render trips the assertion of the helper.  The templates
    of the configuration and every wrapper registered for them are prepared here
    once, off the event loop.  A template that is prepared already is left alone.

    The walk of the entity hands the context to its renderers first, so those
    renderers take part in the pass below with the templates they wrap.
    """
    subject = config.get("entity")
    if isinstance(subject, MultiMqttEntity):
        refresh_template_owners(subject)
    pending: list[template.Template] = []
    for value in _iter_templates(config):
        for owner in _template_owners(value):
            if not isinstance(owner, _TemplateOwner):
                continue
            owner_hass = owner.hass
            if owner_hass is not None and value.hass is not owner_hass:
                value.hass = owner_hass
        if value.hass is not None and not value.is_static:
            pending.append(value)


def _template_owners(value: template.Template) -> list[Any]:
    """Return the live wrappers that render *value*."""
    owners = []
    for ref in _TEMPLATE_OWNERS.get(value, ()):
        owner = ref()
        if owner is not None:
            owners.append(owner)
    return owners


def _iter_templates(value: Any) -> Iterator[template.Template]:
    """Yield every template reachable from *value*."""
    seen: set[int] = set()
    stack: list[Any] = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, template.Template):
            if id(item) not in seen:
                seen.add(id(item))
                yield item
            continue
        stack.extend(_descend(item))
        if _is_wrapper(item):
            # The entity of a renderer is reached by the walk above rather
            # than through the registry here: a renderer that wraps no
            # template is not in the registry at all.
            continue


def _rebind(value: template.Template, hass: HomeAssistant) -> template.Template:
    """Return a *value* bound to *hass*, keeping its source text.

    A configuration that is validated a second time carries the ``Template`` of
    the first pass, which may have been built without a hass instance.  Rebinding
    it here is what lets a platform validate the same configuration twice.
    """
    if value.hass is hass:
        return value
    rebound = template.Template(value.template, hass)
    rebound.ensure_valid()
    return rebound


def template_value(value: Any) -> template.Template:
    """Accept a Jinja2 template without a hass instance (syntax check only).

    Idempotent like :func:`make_template_factory`: an existing ``Template`` is
    returned as it is, so a validated configuration stays valid.
    """
    if isinstance(value, template.Template):
        return value
    text = string(value)
    if not text:
        raise vol.Invalid("Template cannot be empty")
    try:
        template.Template(text, None).ensure_valid()
    except (TemplateError, ValueError) as err:
        raise vol.Invalid(str(err)) from err
    return template.Template(text, None)


def ensure_list(value: Any) -> list[Any]:
    """Wrap *value* in a list, like ``cv.ensure_list`` does."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return []
    if isinstance(value, list):
        return list(value)
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, str):
        return [value]
    if isinstance(value, Iterable) and not isinstance(value, Mapping):
        return list(value)
    return [value]


def valid_publish_topic(value: Any) -> str:
    """Validate a topic usable for publishing (wildcards are not allowed)."""
    text = string(value)
    if not text or "\x00" in text or "#" in text or "+" in text:
        raise vol.Invalid(f"Invalid topic for publishing: {text}")
    return text


def valid_subscribe_topic(value: Any) -> str:
    """Validate a topic filter usable for subscribing (wildcards allowed)."""
    text = string(value)
    if not text or "\x00" in text:
        raise vol.Invalid(f"Invalid topic to subscribe to: {text}")
    levels = text.split("/")
    for index, level in enumerate(levels):
        if "#" in level and (level != "#" or index != len(levels) - 1):
            raise vol.Invalid(f"Invalid topic to subscribe to: {text}")
        if "+" in level and level != "+":
            raise vol.Invalid(f"Invalid topic to subscribe to: {text}")
    return text


def valid_qos_schema(value: Any) -> int:
    """Validate an MQTT QoS class."""
    number = positive_int(value)
    if number > 2:
        raise vol.Invalid("QoS must be between 0 and 2 (inclusive)")
    return number


class _Cv:
    """Namespace with the validators so call sites read like the HA helpers."""

    string = staticmethod(string)
    boolean = staticmethod(boolean)
    positive_int = staticmethod(positive_int)
    icon = staticmethod(icon)
    url = staticmethod(url)
    is_regex = staticmethod(regex)
    time_period = staticmethod(time_period)
    template = staticmethod(template_value)
    ensure_list = staticmethod(ensure_list)


cv = _Cv()

VALID_PUBLISH_TOPIC = valid_publish_topic
VALID_SUBSCRIBE_TOPIC = valid_subscribe_topic
VALID_QOS_SCHEMA = valid_qos_schema


def _config_get(config: Mapping[str, Any], *keys: str) -> Any:
    """Return the value of the first key present in *config*."""
    for key in keys:
        if key in config:
            return config[key]
    return None


def availability_payloads(config: Mapping[str, Any]) -> tuple[str, str]:
    """Return the (available, not available) payloads of an availability block."""
    payload_on = _config_get(
        config, CONF_PAYLOAD_AVAILABLE, CONF_AVAILABILITY_PAYLOAD_ON
    )
    payload_off = _config_get(
        config, CONF_PAYLOAD_NOT_AVAILABLE, CONF_AVAILABILITY_PAYLOAD_OFF
    )
    return (
        DEFAULT_PAYLOAD_AVAILABLE if payload_on is None else str(payload_on),
        DEFAULT_PAYLOAD_NOT_AVAILABLE if payload_off is None else str(payload_off),
    )


# ---------------------------------------------------------------------------
# payload / value templates
# ---------------------------------------------------------------------------
def convert_outgoing_mqtt_payload(payload: Any) -> Any:
    """Publish text payloads that look like bytes literals as bytes."""
    if isinstance(payload, str) and payload.startswith(("b'", 'b"')):
        try:
            return (
                payload.encode("utf-8")[1:-1].decode("unicode_escape").encode("latin-1")
            )
        except UnicodeError:
            pass
    return payload


class MqttCommandTemplateError(HomeAssistantError):
    """Raised when a command template could not be rendered."""

    def __init__(
        self,
        base_exception: Exception,
        command_template: str,
        value: Any,
        entity_id: str | None = None,
    ) -> None:
        """Initialise the exception."""
        self.base_exception = base_exception
        self.command_template = command_template
        self.value = value
        self.entity_id = entity_id
        entity_text = "" if entity_id is None else f" for entity '{entity_id}'"
        super().__init__(
            f"{type(base_exception).__name__}: {base_exception} rendering template"
            f"{entity_text}, template: '{command_template}' and payload: {value}"
        )


class MqttValueTemplateError(HomeAssistantError):
    """Raised when a value template could not be rendered."""

    def __init__(
        self,
        base_exception: Exception,
        payload: Any,
        value_template: str,
        entity_id: str | None = None,
    ) -> None:
        """Initialise the exception."""
        self.base_exception = base_exception
        self.payload = payload
        self.value_template = value_template
        self.entity_id = entity_id
        entity_text = "" if entity_id is None else f" for entity '{entity_id}'"
        super().__init__(
            f"{type(base_exception).__name__}: {base_exception} rendering template"
            f"{entity_text}, payload: {payload} template: '{value_template}'"
        )


def render_command_or_none(
    renderer: MqttCommandTemplate | None,
    value: Any = None,
    variables: Mapping[str, Any] | None = None,
) -> Any:
    """Render *value* through *renderer*, which may be absent.

    A platform that can live without its command topic keeps no renderer at
    all; every place that renders one therefore has to answer the same question
    -- what is the payload when the template was never configured -- and the
    answer of the renderer itself is the value it was handed.
    """
    if renderer is None:
        return value
    return renderer.async_render(value, variables)


def render_value_or_none(
    renderer: MqttValueTemplate | None,
    payload: Any,
    default: Any = UNSET,
    variables: Mapping[str, Any] | None = None,
) -> Any:
    """Render *payload* through *renderer*, which may be absent.

    Without a renderer the payload is what was received, exactly as the
    renderer of a platform that configured no template hands it back.
    """
    if renderer is None:
        return payload if default is UNSET else default
    return renderer.async_render_with_possible_json_value(payload, default, variables)


class MqttCommandTemplate(_TemplateOwner):
    """Render an outgoing payload through a command template."""

    def __init__(
        self,
        command_template: template.Template | None,
        *,
        entity: entity.Entity | None = None,
    ) -> None:
        """Initialise the command template."""
        self._template_state: template.TemplateStateFromEntityId | None = None
        self._command_template = command_template
        self._entity = entity
        if isinstance(command_template, template.Template):
            # Templates are prepared by ``MultiMqttEntity.async_added_to_hass``.
            add_template_owner(command_template, self)

    def _bind_owner(self, owner: Any) -> None:
        """Remember that *owner* renders this template.

        The preparation of an entity hands the entity to every renderer it
        reaches while it walks the entity.  The owner registry is keyed by the
        template object, so a renderer that wraps no template -- the optional
        feature of a platform that has not been given one yet -- cannot be
        named by that registry at all; the entity kept here is what lets the
        template a platform installs later inherit the hass instance of its
        owner and the ``this`` variable of its entity.
        """
        self._entity = owner

    @property
    def hass(self) -> HomeAssistant | None:
        """Return the hass instance of the entity that renders this template.

        The entity base binds the wrapped template through this attribute when
        it prepares the templates of an entity.
        """
        return None if self._entity is None else self._entity.hass

    @property
    def template(self) -> template.Template | None:
        """Return the wrapped template."""
        return self._command_template

    @callback
    def async_render(
        self, value: Any = None, variables: Mapping[str, Any] | None = None
    ) -> Any:
        """Render the command template for *value*."""
        if self._command_template is None:
            return value
        values: dict[str, Any] = {"value": value}
        if self._entity is not None:
            values[ATTR_ENTITY_ID] = self._entity.entity_id
            values[ATTR_NAME] = self._entity.name
            if self._template_state is None and self._command_template.hass is not None:
                self._template_state = template.TemplateStateFromEntityId(
                    self._entity.hass, self._entity.entity_id
                )
            values["this"] = self._template_state
        if variables is not None:
            values.update(variables)
        try:
            return convert_outgoing_mqtt_payload(
                self._command_template.async_render(values, parse_result=False)
            )
        except TemplateError as err:
            raise MqttCommandTemplateError(
                err,
                self._command_template.template,
                value,
                self._entity.entity_id if self._entity is not None else None,
            ) from err


class MqttValueTemplate(_TemplateOwner):
    """Render an incoming payload through a value template."""

    def __init__(
        self,
        value_template: template.Template | None = None,
        *,
        entity: entity.Entity | None = None,
    ) -> None:
        """Initialise the value template."""
        self._value_template = value_template
        self._entity = entity
        if isinstance(value_template, template.Template):
            # Templates are prepared by ``MultiMqttEntity.async_added_to_hass``.
            add_template_owner(value_template, self)

    def _bind_owner(self, owner: Any) -> None:
        """Remember that *owner* renders this template.

        The preparation of an entity hands the entity to every renderer it
        reaches while it walks the entity.  The owner registry is keyed by the
        template object, so a renderer that wraps no template -- the optional
        feature of a platform that has not been given one yet -- cannot be
        named by that registry at all; the entity kept here is what lets the
        template a platform installs later inherit the hass instance of its
        owner and the ``this`` variable of its entity.
        """
        self._entity = owner

    @property
    def hass(self) -> HomeAssistant | None:
        """Return the hass instance of the entity that renders this template.

        The entity base binds the wrapped template through this attribute when
        it prepares the templates of an entity.
        """
        return None if self._entity is None else self._entity.hass

    @property
    def template(self) -> template.Template | None:
        """Return the wrapped template."""
        return self._value_template

    def _template_variables(self, payload: Any) -> dict[str, Any]:
        """Return the template variables for a received payload.

        Like the official integration, a payload that parses as a JSON object is
        also handed to the template as ``value_json``, so ``value_json.key``
        works without a ``from_json`` filter.
        """
        values: dict[str, Any] = {"value": payload, "value_json": payload}
        if isinstance(payload, str):
            try:
                parsed = json.loads(payload)
            except ValueError:
                parsed = None
            if isinstance(parsed, dict):
                values["value_json"] = parsed
        if self._entity is not None and self._entity.hass is not None:
            values["this"] = template.TemplateStateFromEntityId(
                self._entity.hass, self._entity.entity_id
            )
        return values

    @staticmethod
    def _as_text(payload: Any) -> Any:
        """Return the text of a received payload.

        The shared client hands a callback the bytes as received from the
        broker, while a value template and every payload comparison a platform
        does work on text, so the payload is decoded here exactly like the
        official integration decodes it in its subscription wrapper.  A payload
        that is not valid UTF-8 is kept as-is; it can only ever be binary data
        and then the template renders its literal form.
        """
        if isinstance(payload, bytes):
            try:
                return payload.decode("utf-8")
            except UnicodeDecodeError:
                return payload
        return payload

    @callback
    def async_render_with_possible_json_value(
        self,
        payload: Any,
        default: Any = UNSET,
        variables: Mapping[str, Any] | None = None,
    ) -> Any:
        """Render *payload*, passing it through unchanged without a template."""
        payload = self._as_text(payload)
        if self._value_template is None:
            return payload
        values = self._template_variables(payload)
        if variables is not None:
            values.update(variables)
        try:
            rendered = self._value_template.async_render(values, parse_result=False)
        except TemplateError as err:
            if default is not UNSET:
                return default
            raise MqttValueTemplateError(
                err,
                payload,
                self._value_template.template,
                self._entity.entity_id if self._entity is not None else None,
            ) from err
        if rendered is None and default is not UNSET:
            return default
        return rendered

    @callback
    def async_render(
        self, value: Any = None, variables: Mapping[str, Any] | None = None
    ) -> Any:
        """Render the value template for *value*."""
        value = self._as_text(value)
        if self._value_template is None:
            return value
        values = self._template_variables(value)
        if variables is not None:
            values.update(variables)
        try:
            return self._value_template.async_render(values, parse_result=False)
        except TemplateError as err:
            raise MqttValueTemplateError(
                err,
                value,
                self._value_template.template,
                self._entity.entity_id if self._entity is not None else None,
            ) from err


# ---------------------------------------------------------------------------
# state write coalescing
# ---------------------------------------------------------------------------
class MqttStateWriteRequests:
    """Coalesce the state write requests of all Multi MQTT entities."""

    def __init__(self, hass: HomeAssistant) -> None:
        """Initialise the writer."""
        self.hass = hass
        self._pending: dict[str, entity.Entity] = {}
        self._handles: dict[str, asyncio.TimerHandle] = {}

    @callback
    def _async_write(self, entity_id: str) -> None:
        """Write the queued state of one entity, if it still exists."""
        self._handles.pop(entity_id, None)
        subject = self._pending.pop(entity_id, None)
        if subject is None or subject.hass is None:
            return
        if self.hass.states.get(entity_id) is None:
            # A new entity has no state yet; the entity added callback writes
            # it, and a removed entity must not be resurrected by a state write
            # that was still queued when it went away.
            return
        # ``hass.states.get`` alone lags behind an entity removal (the state is
        # deleted asynchronously), so the entity itself is asked as well.
        if getattr(subject, "available_in_hass", True):
            subject.async_write_ha_state()

    @callback
    def write_state_request(self, subject: entity.Entity) -> None:
        """Queue a state write for *subject*, replacing a pending request."""
        entity_id = subject.entity_id
        if not entity_id:
            _LOGGER.warning(
                "Entity without entity id asked for a state write: %s", subject
            )
            return
        handle = self._handles.get(entity_id)
        self._pending[entity_id] = subject
        if handle is not None:
            handle.cancel()
        self._handles[entity_id] = self.hass.loop.call_soon(
            self._async_write, entity_id
        )


#: the coalescing helper of every running Home Assistant instance
_STATE_WRITE_REQUESTS: weakref.WeakKeyDictionary[
    HomeAssistant, MqttStateWriteRequests
] = weakref.WeakKeyDictionary()
_STATE_WRITE_LOCK = threading.Lock()


def _published_write_requests() -> Any:
    """Return the state write helper published by the hub module, if any."""
    from . import hub as hub_module

    return getattr(hub_module, "MULTI_MQTT_STATE_WRITE_REQUESTS", None)


def _global_write_requests(hass: HomeAssistant) -> MqttStateWriteRequests:
    """Return (creating it when needed) the helper of *hass*.

    The helper is keyed by the Home Assistant instance: a process-wide
    singleton would keep scheduling state writes on the loop of the first
    instance (which pytest closes after every test).
    """
    with _STATE_WRITE_LOCK:
        requests = _STATE_WRITE_REQUESTS.get(hass)
        if requests is None:
            requests = MqttStateWriteRequests(hass)
            _STATE_WRITE_REQUESTS[hass] = requests
    return requests


def write_state_request(subject: entity.Entity) -> None:
    """Ask the integration to write the state of *subject* (coalesced)."""
    hass = subject.hass
    if hass is None:
        return
    for candidate in (
        _published_write_requests(),
        hass.data.get(DOMAIN, {}).get("state_write_requests")
        if isinstance(hass.data.get(DOMAIN), Mapping)
        else None,
    ):
        write = getattr(candidate, "write_state_request", None)
        if callable(write):
            write(subject)
            return
        request = getattr(candidate, "async_request", None)
        if callable(request):
            hass.async_create_task(request(subject))
            return
    _global_write_requests(hass).write_state_request(subject)


# ---------------------------------------------------------------------------
# late bound lookups for helpers owned by other modules
# ---------------------------------------------------------------------------
def merged_platform_schema(platform: str) -> VolSchemaType:
    """Return the merged schema registered for *platform*.

    The merge itself lives in ``config_schema``; the call is routed through
    ``_call_owner`` so a failure to import that module cannot crash a platform
    module at import time.
    """
    schema = _call_owner("config_schema", "merged_platform_schema", platform)
    if schema is None:  # pragma: no cover - defensive
        return vol.Schema({}, extra=vol.ALLOW_EXTRA)
    return cast("VolSchemaType", schema)


def _call_owner(module_name: str, func_name: str, *args: Any) -> Any:
    """Call ``<package>.module_name.func_name`` when it provides it."""
    try:
        module = importlib.import_module(f".{module_name}", __package__)
    except ImportError:
        return None
    func = getattr(module, func_name, None)
    if not callable(func):
        return None
    try:
        return func(*args)
    except Exception:
        _LOGGER.exception("Optional helper %s.%s failed", module_name, func_name)
        return None


def cast_config(value: Mapping[str, Any]) -> ConfigType:
    """Return *value* as a plain configuration dict."""
    return {str(key): item for key, item in value.items()}


def validate_entity_config(platform: str, config: ConfigType) -> ConfigType:
    """Validate one entity configuration through ``config_schema``.

    The platform name is injected as ``platform`` -- the key the official MQTT
    integration uses inside a discovery payload -- so platform schemas can rely
    on it being present even when the payload does not carry it.
    """
    payload = dict(config)
    payload[CONF_PLATFORM] = platform
    validated = _call_owner("config_schema", "validate_config", platform, payload)
    if isinstance(validated, Mapping):
        return cast_config(validated)
    return cast_config(config)


def namespaced_unique_id(hub: MultiMqttHub, config: ConfigType) -> str | None:
    """Return the hub namespaced unique id for one entity configuration."""
    unique_id = _call_owner("config_schema", "namespaced_unique_id", hub, dict(config))
    if isinstance(unique_id, str) and unique_id:
        return unique_id
    own = (
        config.get(CONF_UNIQUE_ID)
        or config.get(CONF_ENTITY_HASH)
        or config.get("unique_id")
    )
    if isinstance(own, str) and own:
        prefix = f"{hub.hub_id}_"
        return own if own.startswith(prefix) else f"{prefix}{own}"
    return None


def discovery_service_existing_entities(
    hub: MultiMqttHub, platform_name: str
) -> Mapping[str, DiscoveryInfoType]:
    """Return the discovery payloads already registered for *platform_name*."""
    found = _call_owner(
        "discovery", "discovery_service_existing_entities", hub, platform_name
    )
    if isinstance(found, Mapping):
        return {str(key): dict(value) for key, value in found.items()}
    payloads: dict[str, DiscoveryInfoType] = {}
    registry = hub.discovery.registry if hub.discovery is not None else None
    if registry is None:
        return payloads
    for ledger_key, entries in registry.discovered.items():
        if ledger_key[0] != platform_name:
            continue
        for entry in entries.values():
            config = dict(entry["config"])
            if DISCOVERY_HASH in config:
                payloads[str(config[DISCOVERY_HASH])] = config
    return payloads


def get_hub_from_entry(hass: HomeAssistant, entry: ConfigEntry) -> MultiMqttHub:
    """Return the hub of *entry*, read from ``entry.runtime_data``."""
    hub = getattr(entry, "runtime_data", None)
    if isinstance(hub, MultiMqttHub):
        return hub
    store = hass.data.get(DATA_HUBS)
    if isinstance(store, Mapping):
        candidate = store.get(entry.entry_id)
        if isinstance(candidate, MultiMqttHub):
            return candidate
    raise HomeAssistantError(
        f"The {DOMAIN} hub of config entry {entry.entry_id} is not set up"
    )


# ---------------------------------------------------------------------------
# device info
# ---------------------------------------------------------------------------
DEVICE_INFO_KEYS: Final = (
    "identifiers",
    "connections",
    "manufacturer",
    "model",
    "model_id",
    "name",
    "hw_version",
    "serial_number",
    "sw_version",
    "via_device",
    # ``suggested_area`` is a runtime only attribute of the device registry: it
    # is not part of the accepted ``device_info`` keys, so it is kept out of the
    # info and applied separately.
    "configuration_url",
    "entry_type",
)

#: device info keys Home Assistant only accepts at run time
RUNTIME_ONLY_DEVICE_INFO_KEYS: Final = frozenset({"suggested_area"})


def _entry_type(value: Any) -> Any:
    """Convert a serialised entry type into a ``dr.DeviceEntryType``."""
    if value is None or isinstance(value, dr.DeviceEntryType):
        return value
    try:
        return dr.DeviceEntryType[str(value).lower()]
    except (KeyError, ValueError):
        return None


def _normalize_identifiers(value: Any) -> set[tuple[str, str]] | None:
    """Normalise identifiers into the ``{(manufacturer, model)}`` form."""
    if value is None:
        return None
    identifiers: set[tuple[str, str]] = set()
    for item in ensure_list(value):
        if isinstance(item, (tuple, list)) and len(item) == 2:
            identifiers.add((str(item[0]), str(item[1])))
        else:
            identifiers.add((DOMAIN, str(item)))
    return identifiers


def _normalize_connections(value: Any) -> set[tuple[str, str]] | None:
    """Normalise connections into the ``{(kind, value)}`` form."""
    if value is None:
        return None
    items = ensure_list(value)
    connections: set[tuple[str, str]] = set()
    for index, item in enumerate(items):
        if isinstance(item, (tuple, list)) and len(item) == 2:
            connections.add((str(item[0]), str(item[1])))
        elif index % 2 == 0 and index + 1 < len(items):
            connections.add((str(item), str(items[index + 1])))
    return connections


def device_info_from_specifications(
    specifications: Mapping[str, Any] | None,
) -> dr.DeviceInfo | None:
    """Return the device registry information of a ``device`` block."""
    if not specifications:
        return None
    info: dict[str, Any] = {}
    for key in DEVICE_INFO_KEYS:
        if key not in specifications:
            continue
        value = specifications[key]
        if value is None or (isinstance(value, (list, dict, tuple, set)) and not value):
            # The schema gives every device key a default; an empty or absent
            # value means the payload did not describe that part of the device.
            continue
        if key == "identifiers":
            info[key] = _normalize_identifiers(specifications[key])
        elif key == "connections":
            info[key] = _normalize_connections(specifications[key])
        elif key == "entry_type":
            entry_type = _entry_type(specifications[key])
            if entry_type is not None:
                info[key] = entry_type
        else:
            info[key] = specifications[key]
    if not info.get("identifiers") and not info.get("connections"):
        return None
    via = info.get("via_device")
    if isinstance(via, (tuple, list)):
        via = tuple(str(part) for part in via)
    elif isinstance(via, str):
        via = (DOMAIN, via)
    else:
        via = None
    if via is None:
        info.pop("via_device", None)
    else:
        info["via_device"] = via
    # ``DeviceInfo`` is a plain dictionary at run time; building it through the
    # class itself would fail outside of type checking.
    return cast("dr.DeviceInfo", info)


def device_info_kwargs(device_info: dr.DeviceInfo | None) -> dict[str, Any]:
    """Return the device registry keyword arguments of one device block.

    The schema of a device block gives ``identifiers`` and ``connections`` an
    empty default, so a block that named only one of them carries the other as
    an empty list.  The registry declares both parameters as optional and treats
    an empty sequence as the absence of that kind of identity, so the empty
    default must not be handed over: it would erase the identity an earlier
    payload gave the device, which a component that only carries ``identifiers``
    updates in place.  The same is true of the ``name`` an unnamed block gets
    from the schema: handing over an empty name would drop the name a device
    already had, exactly like an empty name typed by a user clears it.
    """
    if device_info is None:
        return {}
    kwargs: dict[str, Any] = {}
    named = False
    for key, value in dict(device_info).items():
        if key == "entry_type" or key in RUNTIME_ONLY_DEVICE_INFO_KEYS:
            continue
        if isinstance(value, (list, set, tuple, frozenset)) and not value:
            continue
        if key == "name":
            # An empty name is the default of a block that did not name its
            # device: a create would fall back to the hub title and an update
            # would clear the name another payload gave the device.
            named = bool(value)
            if not named:
                continue
        if value is not None:
            kwargs[key] = value
    if not named:
        # ``None`` asks the registry to derive the name from the entities of
        # the device -- but only as long as the device does not have one.
        kwargs["name"] = None
    return kwargs


def register_device_info(hub: Any, device_info: dr.DeviceInfo | None) -> None:
    """Write one device block of a payload into the device registry of *hub*.

    Device payloads create their device through the entities they carry; a
    payload without an entity (a bare automation, or a device whose only
    component is a tag) would never appear in the device registry at all.
    """
    kwargs = device_info_kwargs(device_info)
    if not kwargs:
        return
    dr.async_get(hub.hass).async_get_or_create(
        config_entry_id=hub.entry.entry_id, **kwargs
    )


async def _async_assign_suggested_area(
    hass: HomeAssistant, device_info: dr.DeviceInfo, area_name: str
) -> None:
    """Place a discovered device into the area its payload suggested."""
    from homeassistant.helpers import area_registry as ar

    registry = ar.async_get(hass)
    entry = registry.async_get_or_create(area_name)
    device = dr.async_get(hass).async_get_device(
        identifiers=device_info.get("identifiers"),
        connections=device_info.get("connections"),
    )
    if device is not None and device.area_id != entry.id:
        dr.async_get(hass).async_update_device(device.id, area_id=entry.id)


def _ensure_via_device_exists(
    hass: HomeAssistant, device_info: dr.DeviceInfo | None, entry: ConfigEntry
) -> None:
    """Make sure the via device reference exists in the device registry."""
    if device_info is None:
        return
    via_device = device_info.get("via_device")
    if isinstance(via_device, (list, set, frozenset)):
        # The payload may name the via device among several identifiers; only a
        # single ``(domain, identifier)`` pair can be a link target.
        via_device = next(iter(via_device), None)
    if via_device is None:
        return
    device_registry = dr.async_get(hass)
    if device_registry.async_get_device(identifiers={via_device}):
        return
    device_registry.async_get_or_create(
        config_entry_id=entry.entry_id, identifiers={via_device}
    )


# ---------------------------------------------------------------------------
# blocked state attributes
# ---------------------------------------------------------------------------
ATTR_MAX: Final = "max"
ATTR_MIN: Final = "min"
ATTR_STEP: Final = "step"
ATTR_MODE: Final = "mode"
ATTR_PATTERN: Final = "pattern"
ATTR_OPTIONS: Final = "options"

MQTT_ATTRIBUTES_BLOCKED: Final[frozenset[str]] = frozenset(
    {
        "assumed_state",
        "attribution",
        "available",
        "brightness",
        "device_class",
        "device_id",
        "entity_category",
        "entity_id",
        "entity_picture",
        "friendly_name",
        "icon",
        "installed_version",
        "in_progress",
        "latest_version",
        "max",
        "max_temp",
        "min",
        "min_temp",
        "mode",
        "options",
        "pattern",
        "percentage",
        "precision",
        "preset_mode",
        "preset_modes",
        "release_summary",
        "release_url",
        "selected_option",
        "source",
        "source_type",
        "speed",
        "speed_count",
        "step",
        "supported_color_modes",
        "supported_features",
        "temperature",
        "title",
        "unit_of_measurement",
        "update_percentage",
        "value",
    }
)


#: MQTT5 subscription options accepted per topic (``<topic_key>_no_local`` ...)
MQTT5_SUBSCRIPTION_OPTIONS: Final = frozenset(
    {"rapm", "rh", "no_local", "retain_as_published"}
)


# ---------------------------------------------------------------------------
# the entity base class every platform builds on
# ---------------------------------------------------------------------------
class TopicSubscription:
    """One (prepared or active) topic subscription of an entity."""

    def __init__(
        self,
        topic: str,
        message_callback: Callable[[MessageData], Any],
        qos: int,
        encoding: str | None,
        options: Mapping[str, Any] | None = None,
    ) -> None:
        """Initialise the subscription."""
        self.topic = topic
        self.message_callback = message_callback
        self.qos = qos
        self.encoding = encoding
        self.options = dict(options) if options else None
        self._unsubscribe: CALLBACK_TYPE | None = None
        self._lock = asyncio.Lock()
        #: an unsubscribe requested while this subscription is re-subscribing
        self._pending_unsubscribe: CALLBACK_TYPE | None = None
        #: True while :meth:`async_subscribe` holds the lock
        self._subscribing = False

    async def _async_run_unsubscribe(self, unsubscribe: CALLBACK_TYPE) -> None:
        """Run one unsubscribe and await the removal it scheduled."""
        result = unsubscribe()
        if inspect.isawaitable(result):
            await result

    def same_target(self, other: TopicSubscription) -> bool:
        """Return True when both subscriptions describe the same subscription."""
        return (
            self.topic == other.topic
            and self.message_callback is other.message_callback
            and self.qos == other.qos
            and self.encoding == other.encoding
            and self.options == other.options
        )

    @property
    def is_resubscribing(self) -> bool:
        """Return True while a (re)subscribe of this subscription is running."""
        return self._subscribing

    def park_unsubscribe(self) -> None:
        """Remember the live unsubscribe for :meth:`async_subscribe` to run."""
        self._pending_unsubscribe = self._unsubscribe
        self._unsubscribe = None

    async def async_subscribe(self, hub: MultiMqttHub) -> None:
        """(Re)subscribe to the topic."""
        self._subscribing = True
        try:
            async with self._lock:
                if self._unsubscribe is not None:
                    return
                self._unsubscribe = await _subscribe_topic(
                    hub,
                    self.topic,
                    self.message_callback,
                    self.qos,
                    self.encoding,
                    self.options,
                )
                pending = self._pending_unsubscribe
                self._pending_unsubscribe = None
            if pending is not None:
                # an unsubscribe was requested while the re-subscribe ran
                await self._async_run_unsubscribe(pending)
        finally:
            self._subscribing = False

    async def async_unsubscribe(self) -> None:
        """Unsubscribe from the topic, waiting until the removal finished.

        ``MultiMqttHub.async_subscribe`` hands back a coroutine function; when
        the subscription is in the middle of a re-subscribe the removal is
        parked in :attr:`_pending_unsubscribe` so it cannot be lost.
        """
        async with self._lock:
            if self._unsubscribe is None:
                return
            unsubscribe, self._unsubscribe = self._unsubscribe, None
            await self._async_run_unsubscribe(unsubscribe)


def _per_topic_key(config_key: str, suffix: str) -> str:
    """Return the config key of one topic specific option ("switch_state_qos")."""
    return f"{config_key}_{suffix}"


async def _subscribe_topic(
    hub: MultiMqttHub,
    topic: str,
    message_callback: Callable[[MessageData], Any],
    qos: int,
    encoding: str | None,
    options: Mapping[str, Any] | None = None,
) -> CALLBACK_TYPE:
    """Subscribe to *topic* on *hub*, decoding the payload when asked to."""
    job = HassJob(message_callback, job_type=HassJobType.Callback)

    @callback
    def _forward(
        msg_topic: str, payload: bytes | None, msg_qos: int, retain: bool
    ) -> None:
        received: Any = payload
        if encoding:
            received = None if payload is None else payload.decode(encoding, "replace")
        hub.hass.async_run_hass_job(
            job, MessageData(msg_topic, received, msg_qos, retain)
        )

    return await hub.async_subscribe(
        topic, _forward, qos=qos, options=dict(options) if options else None
    )


class MultiMqttEntity(entity.Entity):
    """Representation of a Multi MQTT entity.

    This is the equivalent of
    ``homeassistant.components.mqtt.entity.MqttEntity`` implemented on top of a
    :class:`~custom_components.multi_mqtt.hub.MultiMqttHub`.
    """

    _attr_should_poll = False
    _attr_force_update = False
    # this integration spells the hub namespace into the names itself (see
    # ``_set_entity_name``) and hands the device block to the device registry
    # verbatim, so the entity name must never be combined with a device name.
    _attr_has_entity_name = False
    _attributes_extra_blocked: frozenset[str] = frozenset()
    _default_name: str | None = DEFAULT_NAME
    _entity_id_format: str = DOMAIN + ".{}"

    def __init__(
        self,
        hass: HomeAssistant,
        hub_or_config: MultiMqttHub | ConfigType,
        config_or_entry: ConfigType | ConfigEntry,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialise the entity.

        Platforms call ``cls(hass, hub, config, discovery_data)``; the hub also
        provides the config entry this entity belongs to.
        """
        if isinstance(hub_or_config, MultiMqttHub):
            hub: MultiMqttHub | None = hub_or_config
            config: ConfigType = cast("ConfigType", config_or_entry)
        else:
            hub = None
            config = cast("ConfigType", hub_or_config)
        entry = hub.entry if hub is not None else cast("ConfigEntry", config_or_entry)
        self.hass = hass
        self._entry = entry
        #: config entry of this entity; Home Assistant namespaces unique ids
        #: with this id inside an entry setup, and the entity records it so the
        #: lookup of a discovery update can try that spelling later on.
        self._config_entry_id = getattr(entry, "entry_id", None)
        self._hub = hub if hub is not None else get_hub_from_entry(hass, entry)
        self._platform_name = str(
            config.get(CONF_PLATFORM) or getattr(self, "_platform_domain", "")
        )
        raw_config = bind_config_templates(hass, cast_config(config))
        raw_config.setdefault(CONF_PLATFORM, self._platform_name)
        # ``merged_platform_schema`` applies the platform entries after the
        # shared blocks, so platform specific defaults (a binary sensor's
        # ``ON``/``OFF`` payloads) win over the shared ``online``/``offline``
        # availability payloads.
        self._config = cast(
            "ConfigType", merged_platform_schema(self._platform_name)(raw_config)
        )
        self._entity_config: ConfigType = self._config
        self._discovery_data = discovery_data
        self._discovery_hash: str | None = None
        if discovery_data is not None and DISCOVERY_HASH in discovery_data:
            self._discovery_hash = str(discovery_data[DISCOVERY_HASH])
        #: every discovery hash this entity answers to (see ``set_discovery_hash``)
        self._discovery_hashes: set[str] = {
            hash_value for hash_value in (self._discovery_hash,) if hash_value
        }
        # The aggregate payload books the entity under a second hash as well (see
        # ``add_discovery_hashes``); the payload that retracts the component
        # sends both, and the entity must answer to either.
        self._extra_discovery_hashes: set[str] = set()
        self._collect_extra_discovery_hashes(discovery_data)
        #: the ids of the device payloads that configured this entity
        self._component_ids: set[str] = set()
        self._sub_state: dict[str, TopicSubscription] = {}
        #: unsubscribe tasks scheduled while preparing the subscriptions
        self._pending_unsubscribes: list[Any] = []
        self._attributes_sub_state: dict[str, TopicSubscription] = {}
        self._availability_sub_state: dict[str, TopicSubscription] = {}
        self._pending_subscriptions: dict[str, dict[str, Any]] = {}
        self._tracked_attributes: dict[
            str, tuple[set[str] | None, Callable[[MessageData], None]]
        ] = {}
        self._avail_topics: dict[str, dict[str, Any]] = {}
        self._available: dict[str, bool] = {}
        # Availability of a fresh entity is optimistic: an entity that has not
        # seen one of its availability topics yet is treated as available, just
        # like the official integration, because the retained availability of the
        # broker has not been replayed at this point.
        self._available_latest = True
        self._attributes_template: MqttValueTemplate | None = None
        self._attr_extra_state_attributes: dict[str, Any] = {}
        self._device_specifications: Mapping[str, Any] | None = self._config.get(
            CONF_DEVICE
        )
        self._suggested_area: str | None = None
        self._attr_unique_id = namespaced_unique_id(self._hub, self._config)

        self._setup_from_config(self._config)
        self._setup_common_attributes_from_config(self._config)
        self._availability_setup_from_config(self._config)
        self._init_entity_id()

    # ------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------
    @staticmethod
    def config_schema() -> VolSchemaType:
        """Return the (discovery) configuration schema of the platform."""
        raise NotImplementedError

    @property
    def suggested_object_id(self) -> str | None:
        """Return the object id Home Assistant should derive the entity id from.

        A payload with an explicit ``object_id`` pins the entity id outright
        and is ignored here, as in the official MQTT integration.  The hub
        namespace has to appear in the entity id exactly once, and Home
        Assistant only applies the platform ``entity_namespace`` to an id it
        builds itself -- never to one suggested through this property.  An
        entity that names itself already carries the namespace inside that
        name, so it suggests the name and nothing is prefixed; an entity
        whose name comes from the device or the platform default carries it
        nowhere, so it suggests nothing and lets the namespace be prefixed
        (which is also what keeps two hubs advertising it apart).
        """
        if self._config.get(CONF_OBJECT_ID):
            return None
        name = self._attr_name if hasattr(self, "_attr_name") else None
        namespace = self._hub.entity_namespace
        if name is None or not namespace:
            return None
        if str(name).startswith(f"{namespace} ") or str(name) == namespace:
            # The payload named the entity (or the hub itself is the name):
            # the namespace is already there, so the id must not get it again.
            return str(name).lower()
        # A platform default name has no namespace: suggest nothing so the
        # namespace in front of the id Home Assistant generates is applied.
        return None

    def _init_entity_id(self) -> None:
        """Set the entity id the configuration suggests.

        Only an explicit ``object_id`` of the payload pins the entity id; in
        every other case Home Assistant derives it from the friendly name,
        which this integration prefixes with the hub name.
        """
        object_id = self._config.get(CONF_OBJECT_ID)
        if object_id:
            self.entity_id = self._entity_id_format.format(object_id)

    def _set_entity_name(self, config: ConfigType) -> None:
        """Set the name attribute from the configuration.

        When the hub is configured with an entity name namespace, the namespace
        is prefixed to the entity name so two brokers advertising the same device
        do not produce the same friendly name.
        """
        namespace = self._hub.entity_namespace
        if CONF_NAME in config:
            # The payload names the entity (or, with an explicit null, says that
            # it is named after the device it belongs to).  A name of its own is
            # namespaced by the hub -- two brokers advertising the same device
            # then still produce two distinguishable entities -- while the device
            # derived name is not, because the device of a payload has to keep its
            # own name rather than inherit the hub name.  ``None`` is the value
            # that asks for the device name.
            name = config[CONF_NAME]
            if name is None:
                self._attr_name = None
            else:
                text = str(name)
                self._attr_name = f"{namespace} {text}" if namespace else text
            return
        if CONF_OBJECT_ID in config:
            # The payload pins the entity id but stays silent about the name:
            # the entity is named after the device it belongs to.
            self._attr_name = None
            return
        if self._default_name is not None:
            self._attr_name = self._default_name
        elif namespace:
            self._attr_name = namespace

    def _setup_common_attributes_from_config(self, config: ConfigType) -> None:
        """(Re)setup the attributes every MQTT entity shares."""
        self._attr_entity_category = config.get(CONF_ENTITY_CATEGORY)
        self._attr_entity_registry_enabled_default = bool(
            config.get(CONF_ENABLED_BY_DEFAULT, True)
        )
        self._attr_icon = config.get(CONF_ICON)
        self._attr_entity_picture = config.get(CONF_ENTITY_PICTURE)
        # Only an entity that no longer subscribes for JSON attributes forgets
        # the attributes it rendered: the value templates belong to the
        # configuration they were built from, so a payload whose attribute
        # subscription survives keeps its last rendered attributes (the state
        # is not rewritten until the next message arrives) while a payload that
        # dropped the subscription must not keep advertising stale values.
        if CONF_JSON_ATTRS_TOPIC not in config:
            self._attr_extra_state_attributes = {}
        self._set_entity_name(config)

    def _setup_from_config(self, config: ConfigType) -> None:
        """(Re)setup the platform specific parts; to be extended by platforms."""

    # ------------------------------------------------------------------
    # device registry
    # ------------------------------------------------------------------
    @property
    def device_info(self) -> dr.DeviceInfo | None:
        """Return a device description for the device registry.

        ``suggested_area`` is a runtime only attribute of the device registry: it
        is not one of the keys Home Assistant accepts inside ``device_info``
        (passing it would make the whole info invalid), so the area name is taken
        out here and applied separately.

        Only a ``device`` block that names itself hands a name to the registry.
        Otherwise Home Assistant derives the device name from the entities that
        have no name of their own and combines it with their names, which would
        show the hub namespace of every entity twice.
        """
        device_info = device_info_from_specifications(self._device_specifications)
        self._suggested_area = None
        if device_info is not None:
            area = device_info.get("suggested_area")
            if isinstance(area, str) and area:
                self._suggested_area = area
            device_info.pop("suggested_area", None)
            # Only a ``device`` block that names its own ``name`` contributes
            # one to the device registry: the entity name -- whether it comes
            # from the payload (namespaced by the hub) or is derived from the
            # device -- must not be handed over, or Home Assistant would
            # combine the device name with the entity name of every entity.
            specs = self._device_specifications or {}
            if CONF_NAME not in specs or specs[CONF_NAME] is None:
                device_info.pop("name", None)
        return device_info

    @callback
    def _async_update_device_registry(self) -> None:
        """Create or update the device this entity belongs to."""
        device_info = self.device_info
        if not device_info or not (
            device_info.get("identifiers") or device_info.get("connections")
        ):
            # A device block with properties but no identity is ignored, just
            # like the official integration does not create a device for it.
            return
        _ensure_via_device_exists(self.hass, device_info, self._entry)
        dr.async_get(self.hass).async_get_or_create(
            config_entry_id=self._entry.entry_id, **device_info_kwargs(device_info)
        )
        if self._suggested_area:
            self.hass.async_create_task(
                _async_assign_suggested_area(
                    self.hass, device_info, self._suggested_area
                )
            )

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    async def async_added_to_hass(self) -> None:
        """Subscribe to the MQTT topics of this entity."""
        await super().async_added_to_hass()
        await async_prepare_config_templates(self._template_context())
        self._prepare_subscribe_topics()
        await self._subscribe_topics()
        self._attributes_prepare_subscribe_topics()
        await self._attributes_subscribe_topics()
        self._availability_prepare_subscribe_topics()
        await self._availability_subscribe_topics()
        self._async_update_device_registry()
        if self._discovery_hash is not None:
            self.async_on_remove(
                async_dispatcher_connect(
                    self.hass,
                    SIGNAL_DISCOVERY_UPDATE.format(hub_id=self._hub.hub_id),
                    self._async_discovery_updated,
                )
            )

    async def async_will_remove_from_hass(self) -> None:
        """Unsubscribe from every topic of this entity."""
        await super().async_will_remove_from_hass()
        if self._hub.closed:
            # The hub tore itself down first: every subscription of the broker is
            # gone already, so the entity only forgets its own bookkeeping.
            self._forget_pending_unsubscribes()
            for sub_state in (
                self._sub_state,
                self._attributes_sub_state,
                self._availability_sub_state,
            ):
                sub_state.clear()
            return
        await self._async_process_pending_unsubscribes()
        for sub_state in (
            self._sub_state,
            self._attributes_sub_state,
            self._availability_sub_state,
        ):
            for subscription in sub_state.values():
                await subscription.async_unsubscribe()
            sub_state.clear()

    @callback
    def _async_discovery_updated(
        self, platform_name: str, config: DiscoveryInfoType
    ) -> None:
        """Handle an updated discovery payload for this entity."""
        if platform_name != self._platform_name or not self._discovery_hashes:
            return
        new_hash = str(config.get(DISCOVERY_HASH) or "")
        # The payload is the same one that created this entity when it names the
        # entity by any of the hashes the entity answers to: the hash of its own
        # identity, and -- for a component of an aggregate payload -- the hash the
        # payload gives a component that travels alone.
        if new_hash not in self.discovery_hashes:
            return
        # A payload that describes a component by its own identity again drops the
        # device section it carried for the entity: the entity of a classic payload
        # is a deviceless entity then, and an update that leaves the device out
        # must not keep the entity on the device it was attributed to before.
        if CONF_DEVICE not in config and "dev" not in config:
            config = {**config, CONF_DEVICE: {}, "dev": {}}
        self._collect_extra_discovery_hashes(config)
        try:
            validated = self.config_schema()(dict(config))
        except vol.Invalid as err:
            _LOGGER.warning(
                "Ignoring invalid discovery update for %s: %s",
                self.entity_id or self,
                err,
            )
            return
        # Reuse the in-place update path: ``apply_config`` re-binds the
        # templates, revalidates the payload, re-creates the value templates,
        # resubscribes, refreshes the device registry and writes the state. It
        # keeps the entity object, its bookkeeping entry and every discovery
        # hash it answers to, which an entry-id based re-creation would lose.
        self.apply_config(validated)
        self.set_discovery_hash(new_hash)

    async def _async_resubscribe_topics(self) -> None:
        """(Re)subscribe to every topic of this entity."""
        self._prepare_subscribe_topics()
        await self._subscribe_topics()
        self._attributes_prepare_subscribe_topics()
        await self._attributes_subscribe_topics()
        self._availability_prepare_subscribe_topics()
        await self._availability_subscribe_topics()
        self._async_update_device_registry()

    # ------------------------------------------------------------------
    # availability
    # ------------------------------------------------------------------
    def _availability_setup_from_config(self, config: ConfigType) -> None:
        """(Re)setup the availability configuration."""
        self._avail_topics = {}
        if availability_topic := config.get(CONF_AVAILABILITY_TOPIC):
            payload_on, payload_off = availability_payloads(config)
            self._avail_topics[str(availability_topic)] = {
                CONF_PAYLOAD_AVAILABLE: payload_on,
                CONF_PAYLOAD_NOT_AVAILABLE: payload_off,
                CONF_AVAILABILITY_TEMPLATE: config.get(CONF_AVAILABILITY_TEMPLATE),
            }
        for availability in ensure_list(config.get(CONF_AVAILABILITY)):
            if not isinstance(availability, Mapping):
                continue
            # The schema key of an availability entry is ``availability_topic``
            # (``availability.topic`` only exists in a YAML block).
            topic = availability.get(CONF_AVAILABILITY_TOPIC) or availability.get(
                CONF_TOPIC
            )
            if not topic:
                continue
            payload_on, payload_off = availability_payloads(availability)
            self._avail_topics[str(topic)] = {
                CONF_PAYLOAD_AVAILABLE: payload_on,
                CONF_PAYLOAD_NOT_AVAILABLE: payload_off,
                CONF_AVAILABILITY_TEMPLATE: availability.get(CONF_VALUE_TEMPLATE),
            }
        for avail_topic_conf in self._avail_topics.values():
            if raw_template := avail_topic_conf[CONF_AVAILABILITY_TEMPLATE]:
                avail_topic_conf[CONF_AVAILABILITY_TEMPLATE] = MqttValueTemplate(
                    template_value(raw_template), entity=self
                ).async_render_with_possible_json_value

    @callback
    def _availability_prepare_subscribe_topics(self) -> None:
        """(Re)prepare the availability subscriptions."""
        # Topics the entity has already seen keep their state; a topic it never
        # received a message for is assumed available (``availability_mode: any``
        # would otherwise never become true before the retained message arrives).
        self._available = {
            topic: bool(self._available[topic]) if topic in self._available else True
            for topic in self._avail_topics
        }
        self._availability_sub_state = self._prepare_subscriptions(
            self._availability_sub_state,
            {
                f"availability_{topic}": {
                    "topic": topic,
                    "callback": functools.partial(
                        self._availability_message_received, topic
                    ),
                    "qos": availability.get(CONF_QOS),
                }
                for topic, availability in self._avail_topics.items()
            },
        )

    @callback
    def _availability_message_received(self, topic: str, msg: MessageData) -> None:
        """Handle an availability payload."""
        avail_topic = self._avail_topics[topic]
        render = avail_topic[CONF_AVAILABILITY_TEMPLATE]
        payload = render(msg.payload) if callable(render) else msg.payload
        if payload == avail_topic[CONF_PAYLOAD_AVAILABLE]:
            self._available[topic] = True
            self._available_latest = True
        elif payload == avail_topic[CONF_PAYLOAD_NOT_AVAILABLE]:
            self._available[topic] = False
            self._available_latest = False
        write_state_request(self)

    async def _availability_subscribe_topics(self) -> None:
        """(Re)subscribe to the availability topics."""
        await self._async_process_pending_unsubscribes()
        self._availability_sub_state = await self._activate_subscriptions(
            self._availability_sub_state
        )

    @property
    def available(self) -> bool:
        """Return True when the entity is available."""
        if not self._avail_topics:
            return True
        mode = self._config.get(CONF_AVAILABILITY_MODE, DEFAULT_AVAILABILITY_MODE)
        if mode == AVAILABILITY_ALL:
            return all(self._available.values())
        if mode == AVAILABILITY_ANY:
            return any(self._available.values())
        return self._available_latest

    # ------------------------------------------------------------------
    # json attributes
    # ------------------------------------------------------------------
    @callback
    def _attributes_prepare_subscribe_topics(self) -> None:
        """(Re)prepare the ``json_attributes`` subscription."""
        raw_template = self._config.get(CONF_JSON_ATTRS_TEMPLATE)
        self._attributes_template = (
            MqttValueTemplate(template_value(raw_template), entity=self)
            if raw_template
            else None
        )
        json_attrs_topic = self._config.get(CONF_JSON_ATTRS_TOPIC)
        self._attributes_sub_state = self._prepare_subscriptions(
            self._attributes_sub_state,
            {}
            if not json_attrs_topic
            else {
                CONF_JSON_ATTRS_TOPIC: {
                    "topic": str(json_attrs_topic),
                    "callback": self._attributes_message_received,
                    "qos": self._config.get(
                        _per_topic_key(CONF_JSON_ATTRS_TOPIC, CONF_QOS)
                    ),
                }
            },
        )

    @callback
    def _attributes_message_received(self, msg: MessageData) -> None:
        """Update the extra state attributes from a JSON payload."""
        payload = (
            self._attributes_template.async_render_with_possible_json_value(msg.payload)
            if self._attributes_template is not None
            else msg.payload
        )
        try:
            json_dict = json_loads(payload) if isinstance(payload, str) else None
        except ValueError:
            _LOGGER.warning("Erroneous JSON: %s", payload)
            return
        if not isinstance(json_dict, dict):
            _LOGGER.warning("JSON result was not a dictionary")
            return
        self._attr_extra_state_attributes = {
            key: value
            for key, value in json_dict.items()
            if key not in MQTT_ATTRIBUTES_BLOCKED
            and key not in self._attributes_extra_blocked
        }
        write_state_request(self)

    async def _attributes_subscribe_topics(self) -> None:
        """(Re)subscribe to the ``json_attributes`` topic."""
        await self._async_process_pending_unsubscribes()
        self._attributes_sub_state = await self._activate_subscriptions(
            self._attributes_sub_state
        )

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Return the extra state attributes of this entity."""
        return self._attr_extra_state_attributes

    # ------------------------------------------------------------------
    # subscriptions
    # ------------------------------------------------------------------
    def add_subscription(
        self,
        config_key: str,
        message_callback: Callable[[MessageData], None],
        tracked_attributes: set[str] | None = None,
        disable_encoding: bool = False,
    ) -> bool:
        """Register a topic subscription; return False when the topic is unset.

        QoS, encoding and the MQTT5 subscription options may be set for *all*
        topics of the entity (``qos``, ``encoding``, ...) or for this topic alone
        (``<config_key>_qos``, ``<config_key>_encoding``, ``<config_key>_no_local``
        ...); the topic specific key wins, like in the official integration.
        """
        topic = self._config.get(config_key)
        if not topic:
            self._pending_subscriptions.pop(config_key, None)
            return False
        encoding = self._config.get(
            _per_topic_key(config_key, CONF_ENCODING),
            None if disable_encoding else self._config.get(CONF_ENCODING) or None,
        )
        if (
            disable_encoding
            and _per_topic_key(config_key, CONF_ENCODING) not in self._config
        ):
            encoding = None
        options = self._subscription_options(config_key)
        self._pending_subscriptions[config_key] = {
            "topic": str(topic),
            "callback": message_callback,
            "tracked_attributes": tracked_attributes,
            "encoding": encoding,
            "qos": self._config.get(_per_topic_key(config_key, CONF_QOS)),
            "options": options,
        }
        return True

    def _subscription_options(self, config_key: str) -> dict[str, Any] | None:
        """Return the MQTT5 subscription options configured for one topic."""
        collected: dict[str, Any] = {}
        for option in MQTT5_SUBSCRIPTION_OPTIONS:
            if (
                value := self._config.get(_per_topic_key(config_key, option))
            ) is not None:
                collected[option] = value
        return collected or None

    def _prepare_subscribe_topics(self) -> None:
        """(Re)prepare the platform subscriptions; to be extended by platforms."""

    async def _subscribe_topics(self) -> None:
        """Activate the platform subscriptions registered with ``add_subscription``."""
        topics: dict[str, dict[str, Any]] = {}
        tracked: dict[str, tuple[set[str] | None, Callable[[MessageData], None]]] = {}
        for key, spec in self._pending_subscriptions.items():
            callback_ = spec["callback"]
            tracked[key] = (spec.get("tracked_attributes"), callback_)
            topics[key] = {
                "topic": spec["topic"],
                "callback": functools.partial(self._handle_message, key),
                "encoding": spec.get("encoding"),
                "qos": spec.get("qos"),
                "options": spec.get("options"),
            }
        self._tracked_attributes = tracked
        self._sub_state = self._prepare_subscriptions(self._sub_state, topics)
        await self._async_process_pending_unsubscribes()
        self._sub_state = await self._activate_subscriptions(self._sub_state)

    @callback
    def _handle_message(self, key: str, msg: MessageData) -> None:
        """Run the message callback and request a state write when it changed."""
        attributes, callback_ = self._tracked_attributes[key]
        snapshot = (
            None
            if attributes is None
            else {name: getattr(self, name, UNSET) for name in attributes}
        )
        try:
            callback_(msg)
        except MqttValueTemplateError as err:
            _LOGGER.warning("%s", err)
            return
        if snapshot is None:
            return
        if self._attr_force_update or any(
            getattr(self, name, UNSET) != value for name, value in snapshot.items()
        ):
            write_state_request(self)

    def _prepare_subscriptions(
        self,
        sub_state: dict[str, TopicSubscription],
        topics: Mapping[str, Mapping[str, Any]],
    ) -> dict[str, TopicSubscription]:
        """Compute the subscriptions described by *topics*."""
        desired: dict[str, TopicSubscription] = {}
        for key, spec in topics.items():
            topic = spec.get("topic")
            message_callback = spec.get("callback")
            if not topic or not callable(message_callback):
                continue
            desired[key] = TopicSubscription(
                str(topic),
                message_callback,
                int(self._config.get(CONF_QOS, DEFAULT_QOS)),
                spec.get("encoding", self._config.get(CONF_ENCODING) or None),
            )
        for key, subscription in list(sub_state.items()):
            replacement = desired.pop(key, None)
            if replacement is None:
                sub_state.pop(key)
                self._schedule_unsubscribe(subscription)
            elif not subscription.same_target(replacement):
                sub_state[key] = replacement
                self._schedule_unsubscribe(subscription)
        sub_state.update(desired)
        return sub_state

    def _schedule_unsubscribe(self, subscription: TopicSubscription) -> None:
        """Drop a stale subscription now, or park it when re-subscribing.

        ``async_unsubscribe`` awaits the removal, which would deadlock when it
        runs while :meth:`TopicSubscription.async_subscribe` holds the lock of
        the very subscription (a re-subscribe triggered by an updated discovery
        payload).  In that window the removal is parked on the subscription
        itself; :meth:`TopicSubscription.async_subscribe` performs it once the
        (re)subscribe finished, so it can never be lost.
        """
        if subscription.is_resubscribing:
            subscription.park_unsubscribe()
            return
        self._pending_unsubscribes.append(
            asyncio.ensure_future(subscription.async_unsubscribe())
        )

    async def _async_process_pending_unsubscribes(self) -> None:
        """Await the removals scheduled while preparing the subscriptions."""
        pending, self._pending_unsubscribes = self._pending_unsubscribes, []
        if pending:
            await asyncio.gather(*pending)

    def _forget_pending_unsubscribes(self) -> None:
        """Drop the unsubscribe tasks of a subscription state being discarded."""
        for task in self._pending_unsubscribes:
            task.cancel()
        self._pending_unsubscribes = []

    async def _activate_subscriptions(
        self, sub_state: dict[str, TopicSubscription]
    ) -> dict[str, TopicSubscription]:
        """Subscribe to every prepared subscription."""
        for subscription in sub_state.values():
            await subscription.async_subscribe(self._hub)
        return sub_state

    # ------------------------------------------------------------------
    # publishing
    # ------------------------------------------------------------------
    async def async_publish(
        self,
        topic: str,
        payload: Any,
        qos: int = DEFAULT_QOS,
        retain: bool = DEFAULT_RETAIN,
        encoding: str | None = DEFAULT_ENCODING,
    ) -> None:
        """Publish a payload on the hub of this entity."""
        await self._hub.async_publish(topic, payload, qos, retain, encoding, None)

    async def async_publish_with_config(self, topic: str, payload: Any) -> None:
        """Publish using the QoS, retain flag and encoding of the configuration."""
        await self.async_publish(
            topic,
            payload,
            int(self._config.get(CONF_QOS, DEFAULT_QOS)),
            bool(self._config.get(CONF_RETAIN, DEFAULT_RETAIN)),
            self._config.get(CONF_ENCODING, DEFAULT_ENCODING),
        )


def check_state_too_long(
    logger: logging.Logger, proposed_state: str, entity_id: str | None, msg: MessageData
) -> bool:
    """Log and return True when *proposed_state* exceeds the state length limit."""
    from homeassistant.const import MAX_LENGTH_STATE_STATE

    if (state_length := len(proposed_state)) > MAX_LENGTH_STATE_STATE:
        logger.warning(
            "Cannot update state for entity %s after processing payload on topic %s."
            " The requested state (%s) exceeds the maximum allowed length (%s)."
            " Failed state: %s",
            entity_id,
            msg.topic,
            state_length,
            MAX_LENGTH_STATE_STATE,
            proposed_state[:8192],
        )
        return True
    return False


# ---------------------------------------------------------------------------
# discovery based setup, used by every platform's ``async_setup_entry``
# ---------------------------------------------------------------------------
_LOCK = threading.RLock()


def _platform_registry(
    hass: HomeAssistant, entry: ConfigEntry, platform_name: str
) -> dict[str, Any]:
    """Return (creating it when needed) the bookkeeping of one platform."""
    per_domain = hass.data.setdefault(DATA_LISTENERS, {})
    per_entry = per_domain.setdefault(entry.entry_id, {})
    per_platform = per_entry.setdefault("entity_platforms", {})
    with _LOCK:
        return per_platform.setdefault(
            platform_name,
            {"unsub": None, "hashes": {}, "entities": {}},
        )


def yaml_platform_configs(
    hass: HomeAssistant, entry: ConfigEntry, platform_name: str
) -> list[ConfigType]:
    """Return the manually configured (YAML) entities of *platform_name*."""
    candidates: list[Any] = []
    for store in (entry.options, entry.data):
        if isinstance(store, Mapping) and platform_name in store:
            candidates.append(store[platform_name])
    domain_store = hass.data.get(DOMAIN)
    if isinstance(domain_store, Mapping):
        candidates.extend(domain_store.get(platform_name, []))
    for candidate in candidates:
        if isinstance(candidate, Iterable) and not isinstance(
            candidate, (str, Mapping)
        ):
            continue
    configs: list[ConfigType] = []
    for candidate in candidates:
        for item in ensure_list(candidate):
            if isinstance(item, Mapping):
                configs.append(cast_config(item))
    return configs


async def async_setup_entity_entry_helper(
    hass: HomeAssistant,
    entry: ConfigEntry,
    entity_class: type[MultiMqttEntity],
    platform_name: str,
    async_add_entities: Callable[[Iterable[entity.Entity], bool], None],
    discovery_schema: VolSchemaType,
    platform_schema: VolSchemaType,
) -> None:
    """Set up one platform of the integration through YAML and MQTT discovery."""
    hub = get_hub_from_entry(hass, entry)
    state = _platform_registry(hass, entry, platform_name)

    def _track(entity_obj: entity.Entity, discovery_hash: str | None) -> None:
        with _LOCK:
            state["entities"][str(discovery_hash)] = entity_obj
            if discovery_hash is not None:
                state["hashes"][discovery_hash] = True

    @callback
    def _handle_update(update_platform: str, config: DiscoveryInfoType) -> None:
        """Handle a discovery update signal for one entity configuration."""
        if update_platform != platform_name:
            return
        payload = dict(config)
        payload.setdefault(CONF_PLATFORM, platform_name)
        try:
            validated = discovery_schema(payload)
        except vol.Invalid as err:
            _LOGGER.warning(
                "Invalid %s discovery payload for topic %s: %s",
                platform_name,
                payload.get(TOPIC, "unknown"),
                err,
            )
            return
        validated = validate_entity_config(platform_name, cast_config(validated))
        validated.setdefault(CONF_PLATFORM, platform_name)
        entity_obj = entity_class(hass, validated, entry, payload)
        async_add_entities([entity_obj], False)
        _track(entity_obj, payload.get(DISCOVERY_HASH))

    @callback
    def _handle_remove(remove_platform: str, discovery_hash: str) -> None:
        """Handle a discovery remove signal for one entity configuration."""
        if remove_platform != platform_name:
            return
        with _LOCK:
            victim = state["entities"].pop(str(discovery_hash), None)
            state["hashes"].pop(discovery_hash, None)
        if victim is None:
            return
        with contextlib.suppress(HomeAssistantError):
            hass.async_create_task(victim.async_remove(force_remove=True))

    if state["unsub"] is None:
        update_unsub = async_dispatcher_connect(
            hass, SIGNAL_DISCOVERY_UPDATE.format(hub_id=hub.hub_id), _handle_update
        )
        remove_unsub = async_dispatcher_connect(
            hass, SIGNAL_DISCOVERY_REMOVE.format(hub_id=hub.hub_id), _handle_remove
        )

        def _detach() -> None:
            """Stop listening for discovery signals of this platform."""
            with _LOCK:
                state["unsub"] = None
                state["hashes"] = {}
                state["entities"] = {}
            update_unsub()
            remove_unsub()

        entry.async_on_unload(_detach)
        state["unsub"] = _detach

    tracked_hashes = set(state["hashes"])
    for discovery_hash, config in discovery_service_existing_entities(
        hub, platform_name
    ).items():
        if discovery_hash in tracked_hashes:
            continue
        _handle_update(platform_name, config)

    entities: list[entity.Entity] = []
    for config in yaml_platform_configs(hass, entry, platform_name):
        try:
            validated = platform_schema(config)
        except vol.Invalid as err:
            _LOGGER.warning(
                "Invalid configuration for a manually configured MQTT %s item: %s",
                platform_name,
                err,
            )
            continue
        validated = validate_entity_config(platform_name, cast_config(validated))
        validated.setdefault(CONF_PLATFORM, platform_name)
        entity_obj = entity_class(hass, validated, entry, None)
        entities.append(entity_obj)
        _track(entity_obj, None)
    if entities:
        async_add_entities(entities, False)


def self_configured(config: Mapping[str, Any], key: str) -> bool:
    """Return True when *key* is configured with a non-None value.

    Platforms use this together with :func:`check_feature` to decide whether a
    feature supporting configuration option makes a state feature flag usable.
    """
    return key in config and config[key] is not None


def config_has_any(config: Mapping[str, Any], keys: Iterable[str]) -> bool:
    """Return True when any of *keys* is present in *config*."""
    return any(key in config for key in keys)


# ---------------------------------------------------------------------------
# platform-facing helpers (hub lookups, entity bookkeeping, discovery plumbing)
# ---------------------------------------------------------------------------
def get_hub(hass: HomeAssistant, entry: ConfigEntry) -> MultiMqttHub:
    """Return the hub of *entry*."""
    return get_hub_from_entry(hass, entry)


def current_platform(hass: HomeAssistant, platform_name: str) -> EntityPlatform | None:
    """Return the entity platform of one of our platforms, when it is loaded.

    The bookkeeping of a platform is the one place that pairs the platform with
    the name it was set up under, so it is read back from there rather than
    guessed from the platform objects of Home Assistant, which name the domain
    only (and therefore cannot tell this integration from another one).
    """
    domain = _platform_domain(platform_name)
    for per_hub in _platform_records(hass).get(domain, {}).values():
        if not isinstance(per_hub, dict):
            continue
        for key in ("platform_name", "alias"):
            if key not in per_hub:
                continue
            platform = per_hub.get("entity_platform")
            if isinstance(platform, EntityPlatform):
                return platform
    return None


def _platform_records(hass: HomeAssistant) -> dict[str, Any]:
    """Return the per-domain bookkeeping of the platforms of this integration."""
    integration = hass.data.get(DOMAIN)
    if not isinstance(integration, dict):
        return {}
    records = integration.get("platforms")
    return records if isinstance(records, dict) else {}


def platform_entities(hass: HomeAssistant, platform_name: str) -> list[entity.Entity]:
    """Return the entities currently registered for one of our platforms."""
    platform = current_platform(hass, platform_name)
    if platform is None:
        return []
    return list(platform.entities)


def _platform_bookkeeping(
    hass: HomeAssistant, platform_name: str, hub_id: str | None = None
) -> dict[str, Any]:
    """Return (creating when needed) the bookkeeping of one platform of one hub.

    Bookkeeping is keyed by the platform *domain* and the hub id because every
    hub keeps its own set of discovered entities.
    """
    integration = hass.data.setdefault(DOMAIN, {})
    if not isinstance(integration, dict):  # pragma: no cover - defensive
        integration = hass.data[DOMAIN] = {}
    return (
        integration.setdefault("platforms", {})
        .setdefault(platform_name, {})
        .setdefault(hub_id or "*", {})
    )


def _entities_of(book: dict[str, Any]) -> dict[str, Any]:
    """Return the entities of one platform bookkeeping record, keyed by unique id."""
    entity_platform: EntityPlatform | None = book.get("entity_platform")
    if entity_platform is not None:
        return {
            ent.unique_id: ent
            for ent in entity_platform.entities.values()
            if getattr(ent, "unique_id", None) is not None
        }
    return {
        key: value
        for key, value in book.get("pending", {}).items()
        if getattr(value, "unique_id", None) is not None
    }


def _all_entities_of_integration(hass: HomeAssistant) -> list[Any]:
    """Return every entity of this integration that is currently registered.

    Used to re-publish the configuration of the entities of a platform that is
    set up again (a reload of a hub): the platform object of the previous load
    is gone, so the entities cannot be found through its bookkeeping.
    """
    entities: list[Any] = []
    integration = hass.data.get(DOMAIN)
    if not isinstance(integration, Mapping):
        return entities
    platforms = integration.get("platforms")
    if not isinstance(platforms, Mapping):
        return entities
    # A discovery payload that removes an entity schedules the removal of the
    # entity; while that runs the bookkeeping is updated.  Iterate over a
    # snapshot of the nested dictionaries so that a concurrent update of the
    # bookkeeping never raises while the caller walks it.
    for per_hub in list(platforms.values()):
        if not isinstance(per_hub, Mapping):
            continue
        for book in list(per_hub.values()):
            if not isinstance(book, dict):
                continue
            entities.extend(list(_entities_of(cast("dict[str, Any]", book)).values()))
    return entities


def _unique_id_candidates(*values: Any) -> list[Any]:
    """Return every spelling of the unique ids of one discovery payload.

    ``_entities_of`` keys its entities with what the entity registry stores,
    which is the config entry namespaced unique id, while a discovery payload
    carries the bare value the device author wrote.  A lookup therefore tries
    the plain spelling, the generic integration prefix and the entry namespace
    of every candidate, always exactly one namespace deep (the registry never
    nests one prefix into another, and a double prefixed spelling would miss
    the entity that exists, making one update add a duplicate).
    """
    candidates: list[Any] = []
    for value in values:
        if value is None:
            continue
        candidates.append(value)
        if not isinstance(value, str) or not value:
            continue
        for candidate in _strip_namespace(value):
            candidates.append(candidate)
            candidates.append(hub_namespaced_unique_id(candidate))
            entry_prefix = _entry_unique_id_prefix()
            if entry_prefix:
                candidates.append(f"{entry_prefix}{candidate}")
    return candidates


def _forget_entity(book: dict[str, Any], entity_obj: Any) -> None:
    """Drop *entity_obj* from the bookkeeping of one platform of one hub.

    The bookkeeping of a platform is keyed by the unique id the entity registry
    stores for the entity (its config-entry-namespaced spelling), while the
    payload of the device author carries the bare value; an entity therefore
    registers itself under every spelling it can be looked up by, and it has to
    be forgotten under all of them too.  Removal of an entity is asynchronous
    (the platform owns the actual work), so a caller that asks right afterwards
    which entities exist must not see one whose removal is pending, otherwise a
    device automation of a retracted entity is still offered to the user.
    """
    entities = book.get("entities")
    if not isinstance(entities, dict):
        return
    for key in _unique_id_candidates(
        getattr(entity_obj, "unique_id", None),
        getattr(entity_obj, "_unique_id", None),
    ):
        entities.pop(str(key), None)


def _strip_namespace(value: str) -> set[str]:
    """Return *value* and its spelling without one leading namespace.

    The registry stores exactly one prefix, so one level of stripping is enough;
    both the generic ``multi_mqtt_`` prefix and the config entry namespace of
    the payload are recognised.
    """
    stripped: set[str] = {value}
    for prefix in (_UNIQUE_ID_PREFIX, _entry_unique_id_prefix()):
        if prefix and value.startswith(prefix):
            stripped.add(value[len(prefix) :])
    return stripped


def hub_namespaced_unique_id(unique_id: str) -> str:
    """Return *unique_id* with the generic integration prefix applied."""
    prefix = _UNIQUE_ID_PREFIX
    if unique_id.startswith(prefix):
        return unique_id
    return f"{prefix}{unique_id}"


def _entity_entry_id(entity: Any) -> str | None:
    """Return the config entry id of an entity, when it records one."""
    return getattr(entity, "_config_entry_id", None)


def _entry_unique_id_prefix() -> str:
    """Return the unique id namespace of the config entry being set up.

    Home Assistant namespaces the unique id of an entity with the id of the
    config entry that created it.  Inside a config entry setup the entry is the
    current one; outside of a setup there is no such entry and no namespace is
    applied.
    """
    try:
        from homeassistant.config_entries import current_entry
    except ImportError:  # pragma: no cover - defensive
        return ""
    entry = current_entry.get()
    return "" if entry is None else f"{entry.entry_id}_"


def _lookup_entity(
    book: dict[str, Any],
    unique_id: str | None,
    discovery_hash: Any,
    config_unique_id: str | None = None,
    component_id: str | None = None,
    component_book_key: str | None = None,
) -> Any:
    """Return the entity registered for *unique_id* (or falling back to *discovery_hash*).

    The payload of a discovery update carries the unique id as the device
    author wrote it, while the entity registry stores the namespaced form
    ``<hub entry id>_<unique id>``; both spellings (plus the generic hub name
    prefix a caller may pass) are tried before the hash of the payload is used.
    """
    entities = _entities_of(book)
    candidates = _unique_id_candidates(
        unique_id, config_unique_id, component_id, component_book_key
    )
    for existing in entities.values():
        entity_entry_id = _entity_entry_id(existing)
        if entity_entry_id and isinstance(unique_id, str):
            namespaced = f"{entity_entry_id}_{unique_id}"
            if namespaced not in candidates:
                candidates.append(namespaced)
    for candidate_id in candidates:
        if candidate_id is None:
            continue
        found = entities.get(candidate_id)
        if found is not None:
            return found
    if discovery_hash is None:
        return None
    for candidate in entities.values():
        if discovery_hash in getattr(candidate, "discovery_hashes", ()):
            return candidate
    return None


def topic_config_keys(config: ConfigType) -> tuple[str, ...]:
    """Return the inbound topic keys found in *config* (diagnostics helper)."""
    return tuple(
        key
        for key in (
            CONF_STATE_TOPIC,
            CONF_TOPIC,
            CONF_COMMAND_TOPIC,
            CONF_AVAILABILITY_TOPIC,
        )
        if key in config
    )


def _has_availability_keys(config: Mapping[str, Any]) -> bool:
    """Return True when *config* mentions availability in any shape."""
    return bool(
        config.get(CONF_AVAILABILITY)
        or config.get(CONF_AVAILABILITY_TOPIC)
        or CONF_AVAILABILITY_PAYLOAD_ON in config
        or CONF_AVAILABILITY_PAYLOAD_OFF in config
        or CONF_AVAILABILITY in config
    )


def _availability_entries(
    config: Mapping[str, Any],
    avail_topics: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Return the availability list form of the topics an entity runs with.

    An updated discovery payload that does not talk about availability must not
    change how the entity gates its availability: the topics the entity actually
    listens to are handed back as ``availability`` entries, template callables
    included, so re-validating the configuration keeps them.
    """
    if config.get(CONF_AVAILABILITY):
        return list(config[CONF_AVAILABILITY])
    entries: list[dict[str, Any]] = []
    for topic, availability in avail_topics.items():
        entry: dict[str, Any] = {CONF_AVAILABILITY_TOPIC: topic}
        for key in (
            CONF_PAYLOAD_AVAILABLE,
            CONF_PAYLOAD_NOT_AVAILABLE,
            CONF_AVAILABILITY_TEMPLATE,
        ):
            if availability.get(key) is not None:
                entry[key] = availability[key]
        entries.append(entry)
    return entries


#: the namespace a hub applies to the unique id of every entity it discovers
_UNIQUE_ID_PREFIX: Final = DOMAIN + "_"  # e.g. ``multi_mqtt_``


def _has_topic_keys(
    old_config: Mapping[str, Any], new_config: Mapping[str, Any]
) -> bool:
    """Return True when the set of topic-bearing keys changed between configs."""
    return set(topic_config_keys(old_config)) != set(topic_config_keys(new_config))


class MultiMqttPlatformEntity(MultiMqttEntity):
    """Base class that adds the hub/protocol surface used by the platforms."""

    _attr_force_update = False

    #: HA domain of the platform, set by every platform module.
    _platform_domain: str = ""
    #: namespace used when this integration has to generate an entity id
    _entity_id_format: str = DOMAIN + ".{}"

    def __init__(
        self,
        hass: HomeAssistant,
        hub: MultiMqttHub,
        config: ConfigType,
        discovery_data: DiscoveryInfoType | None = None,
    ) -> None:
        """Initialize the entity."""
        self._hub = hub
        payload = dict(config)
        payload.setdefault(CONF_PLATFORM, self._platform_domain)
        super().__init__(hass, hub, payload, discovery_data)

    @property
    def hub(self) -> MultiMqttHub:
        """Return the hub this entity belongs to."""
        return self._hub

    @property
    def hub_id(self) -> str:
        """Return the id of the hub this entity belongs to."""
        return self._hub.hub_id

    def _template_context(self) -> dict[str, Any]:
        """Return the values whose templates have to be prepared.

        The configuration carries the templates of a schema and the entity
        itself carries every renderer a platform built while it applied that
        schema, so the two together are everything this entity renders.  The
        preparation walks the entity to find the renderers that wrap no
        template yet and therefore are not named by the registry.
        """
        return {"entity": self, "config": self._config}

    @property
    def config(self) -> ConfigType:
        """Return the (validated) configuration of this entity."""
        return self._entity_config

    @property
    def discovery_hash(self) -> str | None:
        """Return the discovery hash of this entity (when discovered)."""
        return self._discovery_hash

    @property
    def discovery_hashes(self) -> set[str]:
        """Return every discovery hash that identifies this entity."""
        return (
            self._discovery_hashes | self._extra_discovery_hashes | self._component_ids
        )

    def apply_config(self, config: ConfigType) -> None:
        """Update the entity in place when a discovery payload is republished.

        The templates of *config* are re-bound to the hass of this entity: a
        discovery payload arrives through the schema, which validates it outside
        of an entity context.
        """
        named_hash = config.get(CONF_ENTITY_HASH)
        new_config = validate_entity_config(
            self._platform_name or self._platform_domain,
            bind_config_templates(self.hass, dict(config)),
        )
        if isinstance(named_hash, str) and named_hash:
            # Republished by the UI: the identity of the block is the record of
            # the entity, so it survives the re-validation (which cannot know it).
            new_config[CONF_ENTITY_HASH] = named_hash
        new_config[CONF_PLATFORM] = self._platform_name or self._platform_domain
        # The payload was re-validated from scratch, so every optional block
        # it did not mention now carries the schema default again.  Keep the
        # availability configuration the entity was actually running with when
        # the update does not talk about availability at all, otherwise the
        # entity would be marked unavailable by the default payloads.
        if not _has_availability_keys(config) and self._avail_topics:
            new_config[CONF_AVAILABILITY] = _availability_entries(
                self._config, self._avail_topics
            )
            new_config[CONF_AVAILABILITY_MODE] = self._config.get(
                CONF_AVAILABILITY_MODE, DEFAULT_AVAILABILITY_MODE
            )
        self._config = new_config
        self._entity_config = new_config
        self._setup_from_config(new_config)
        self._setup_common_attributes_from_config(new_config)
        self._availability_setup_from_config(new_config)
        # Always re-run the subscription passes: the entries of the previous
        # configuration have to be re-activated so their callbacks point at
        # this call (an entry kept from the old configuration would keep
        # dispatching through the templates and snapshots of the payload that
        # created it), and the passes unsubscribe whatever the new
        # configuration does not use any more.
        self._prepare_subscribe_topics()
        self._attributes_prepare_subscribe_topics()
        self._availability_prepare_subscribe_topics()
        self.hass.async_create_task(self._resubscribe_all())
        self._async_update_device_registry()
        self.async_write_ha_state()

    def set_component_id(self, component_id: str) -> None:
        """Remember the component id of the device payload that configured this.

        A device payload lists its components by id; the id becomes a lookup
        key so an update that renames the component (or moves it to another
        platform) still finds the entity instead of adding a duplicate.
        """
        self._component_ids.add(str(component_id))

    def _collect_extra_discovery_hashes(self, data: Mapping[str, Any]) -> None:
        """Remember every secondary hash of a device discovery payload.

        A component of an aggregate payload is booked under the hash derived from
        its own identity *and* under the hash the payload would give it when it
        travelled alone; the payload that retracts the component sends both, and
        the entity has to answer to either of them.
        """
        extra_hashes = data.get("extra_discovery_hashes") or ()
        if isinstance(extra_hashes, str):
            extra_hashes = (extra_hashes,)
        if isinstance(extra_hashes, (list, tuple, set, frozenset)):
            self._extra_discovery_hashes.update(
                str(hash_value) for hash_value in extra_hashes if hash_value
            )

    def set_discovery_hash(self, discovery_hash: Any) -> None:
        """Remember the discovery hash of the payload that configured this entity.

        The hash is stripped from the configuration the entity validates (it is
        not a platform option) but the remove signal of the discovery engine
        still identifies an entity by it.  A device payload aggregates several
        components under one topic and updates one component by its id, so the
        hashes of both spellings are kept.
        """
        if discovery_hash is None:
            return
        text = str(discovery_hash)
        self._discovery_hashes.add(text)
        self._entity_config[DISCOVERY_HASH] = text

    async def _resubscribe_all(self) -> None:
        """Re-establish every subscription of this entity."""
        await self._subscribe_topics()
        await self._attributes_subscribe_topics()
        await self._availability_subscribe_topics()


async def async_setup_platform_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
    platform_name: str,
    entity_type: type[MultiMqttPlatformEntity],
    existing_entity_types: type[Any] | tuple[type[Any], ...] = (),
    extra_restore_state_types: tuple[type[Any], ...] = (),
) -> None:
    """Set up one entity platform of one hub through the discovery signals.

    Every hub keeps its own bookkeeping (keyed by platform domain and hub id) so
    two brokers advertising the same device never share state.  Discovery
    payloads are validated with the schema the platform registered through
    ``config_schema.register_platform_schema``; the schema is resolved lazily so
    importing this module does not depend on import order.
    """
    hub = get_hub_from_entry(hass, entry)
    domain = _platform_domain(platform_name)
    book = _platform_bookkeeping(hass, domain, hub.hub_id)
    book["entity_type"] = entity_type
    book["add_entities"] = async_add_entities
    book["platform_name"] = platform_name
    entity_platform: EntityPlatform | None = getattr(
        async_add_entities, "__self__", None
    )
    if isinstance(entity_platform, EntityPlatform):
        # Home Assistant caches the platform of a component, so a reload hands
        # the same object again: the record simply keeps pointing at it.
        book["entity_platform"] = entity_platform
    else:
        # A setup that cannot name its platform (a hand-made add-entities
        # callback) owns the record alone; a stale platform of an earlier setup
        # would otherwise still answer to ``current_platform``.
        book.pop("entity_platform", None)

    @callback
    def _async_handle_update(msg_platform: str, config: ConfigType) -> None:
        if msg_platform != platform_name or not isinstance(config, Mapping):
            return
        # ``config`` comes out of ``validate_config`` of the discovery engine,
        # so it already carries every default and the bookkeeping keys the
        # platform schema does not know about; ``validate_entity_config`` keeps
        # both (it re-runs the bare dict schema only to name the offending key
        # in an error) while the merged schema alone would reject such a payload
        # and drop the defaults of the keys it omits.  The payload is validated
        # with ``platform_name`` -- the component the engine dispatched it for
        # and the key the platform schemas look at -- so the schema of an alias
        # platform (``device_automation`` for ``device_trigger``) is the one the
        # payload was accepted by.
        try:
            merged_platform_schema(platform_name)
            validated: ConfigType = validate_entity_config(platform_name, config)
        except (vol.Invalid, AssertionError):
            _LOGGER.exception(
                "Error when processing %s discovery message topic: %s, message: %s",
                platform_name,
                config.get("topic", "?"),
                config,
            )
            return
        unique_id = namespaced_unique_id(hub, validated)
        if unique_id is None:
            _LOGGER.warning(
                "Skipping %s discovery payload without a unique id or topic: %s",
                platform_name,
                config.get("topic", "?"),
            )
            return
        validated[CONF_UNIQUE_ID] = unique_id
        # The hash of the payload is part of the configuration of the entity: it
        # is what the remove signal and the re-publish on platform (re)load
        # match on, so it survives the platform schema (which allows extras).
        discovery_hash = validated.get(DISCOVERY_HASH) or config.get(DISCOVERY_HASH)
        # A device discovery payload names its components with ``platform`` rather
        # than with a unique id, so that id is part of the lookup as well.
        # The component a payload was published for is the platform of the
        # lookup key; a component of a device payload names it ``platform``.
        component_id = validated.get(CONF_COMPONENT) or validated.get("_cmp_id")
        # A component of a device payload is identified inside the payload by
        # its position in the component list; the entity records that id so a
        # payload that renames the platform of the component still finds it.
        component_book_key = validated.get("_cmp_id")
        existing = _lookup_entity(
            book,
            unique_id,
            discovery_hash,
            config.get(CONF_UNIQUE_ID),
            component_id,
            component_book_key,
        )
        if existing is not None:
            existing.apply_config(validated)
            existing.set_discovery_hash(discovery_hash)
            return
        new_entity = entity_type(hass, hub, validated, validated)
        new_entity.set_discovery_hash(discovery_hash)
        if component_book_key is not None:
            new_entity.set_component_id(component_book_key)
        # ``async_add_entities`` is a coroutine when the platform was created
        # by Home Assistant; this handler is a callback, so schedule it.
        result = (
            entity_platform.async_add_entities([new_entity])  # pyright: ignore[reportOptionalMemberAccess]
            if isinstance(entity_platform, EntityPlatform)
            else async_add_entities([new_entity])
        )
        if inspect.isawaitable(result):
            hass.async_create_task(result)

    @callback
    def _async_handle_remove(msg_platform: str, discovery_hash: str) -> None:
        if msg_platform != platform_name:
            return
        victims = [
            candidate
            for candidate in _all_entities_of_integration(hass)
            if discovery_hash in getattr(candidate, "discovery_hashes", ())
            and getattr(candidate, "hub_id", None) == hub.hub_id
            and (getattr(candidate, "_platform_name", "") or "")
            in (domain, platform_name)
        ]
        # An entity added through a payload is only in the bookkeeping of its
        # platform once the task that added it has run; the entity of a YAML block
        # is in it from the start.  The bookkeeping is the place an entity is
        # offered from, so anything that names the retracted payload has to leave
        # it -- entity or not -- and a victim found outside it (the integration
        # wide lookup above) is forgotten from it under every key as well.
        if not victims:
            book_key = str(discovery_hash)
            entities = book.get("entities")
            if isinstance(entities, dict) and book_key in entities:
                candidate = entities.pop(book_key)
                victims = [candidate]
        # Only the entity goes away; its registry entry survives exactly as long
        # as the hub that created it, so the entity id stays reserved and a device
        # that announces itself again is restored under it.  The entity removes
        # itself asynchronously (the platform of the entity owns that removal),
        # so it is out of the bookkeeping the moment the removal is scheduled: a
        # caller that asks right afterwards which entities exist must not see one
        # whose removal is pending, and a device automation of a removed entity
        # must not be offered any more.
        for candidate in victims:
            _forget_entity(book, candidate)
            hass.async_create_task(candidate.async_remove())
        if victims:
            return
        pending = book.get("pending") or {}
        victim = pending.pop(str(discovery_hash), None)
        if victim is not None:
            hass.async_create_task(victim.async_remove())

    entry.async_on_unload(
        async_dispatcher_connect(
            hass,
            SIGNAL_DISCOVERY_UPDATE.format(hub_id=hub.hub_id),
            _async_handle_update,
        )
    )
    entry.async_on_unload(
        async_dispatcher_connect(
            hass,
            SIGNAL_DISCOVERY_REMOVE.format(hub_id=hub.hub_id),
            _async_handle_remove,
        )
    )

    # (re)publish the configuration of entities we already know about so a
    # platform loaded after the discovery message still creates its entities.
    # The entity of a previous platform load is not (yet) registered on this
    # platform, so it is looked up by its ids in the whole integration rather
    # than through the bookkeeping of the platform, which would only find the
    # entities added after the (re)load and add a duplicate for every entity
    # that survived it.
    for stored in list(_all_entities_of_integration(hass)):
        config = getattr(stored, "config", None)
        if (
            isinstance(config, Mapping)
            and getattr(stored, "hub_id", None) == hub.hub_id
            and (getattr(stored, "_platform_name", "") or "") in (platform_name, domain)
        ):
            _async_handle_update(platform_name, dict(config))

    for config in _existing_discovery_payloads(hub, platform_name).values():
        _async_handle_update(platform_name, dict(config))

    restore_configs: list[ConfigType] = []
    for existing_type in _as_tuple(existing_entity_types) + extra_restore_state_types:
        with contextlib.suppress(Exception):
            restore_configs.extend(
                _async_restore_state_configs(hass, entry, existing_type)
            )
    for config in restore_configs:
        unique_id = namespaced_unique_id(hub, config)
        if _lookup_entity(book, unique_id, config.get(DISCOVERY_HASH)) is None:
            new_config = dict(config)
            if unique_id is not None:
                new_config[CONF_UNIQUE_ID] = unique_id
            new_entity = entity_type(hass, hub, new_config, None)
            result = (
                entity_platform.async_add_entities([new_entity])  # pyright: ignore[reportOptionalMemberAccess]
                if isinstance(entity_platform, EntityPlatform)
                else async_add_entities([new_entity])
            )
            if inspect.isawaitable(result):
                hass.async_create_task(result)


def _platform_domain(platform_name: str) -> str:
    """Return the HA domain a platform name maps to.

    ``device_automation`` and ``tag`` are not entity platforms and are handled by
    their own modules; every other platform uses its own name as domain.
    """
    return platform_name


def _existing_discovery_payloads(
    hub: MultiMqttHub, platform_name: str
) -> dict[str, Any]:
    """Return discovery payloads already received for *platform_name*."""
    try:
        from .discovery import existing_discovery_payloads
    except ImportError:  # pragma: no cover - defensive
        return {}
    try:
        return dict(existing_discovery_payloads(hub, platform_name))
    except Exception:
        _LOGGER.debug("Could not look up existing discovery payloads", exc_info=True)
        return {}


def _as_tuple(value: Any) -> tuple[Any, ...]:
    """Normalise a class or tuple of classes into a tuple."""
    if isinstance(value, type):
        return (value,)
    return tuple(value or ())


def _async_restore_state_configs(
    hass: HomeAssistant, entry: ConfigEntry, entity_class: type[Any]
) -> list[ConfigType]:
    """Return stored configs of entities of *entity_class* belonging to *entry*."""
    from homeassistant.helpers import restore_state as rs

    store: Any = rs.async_get(hass)
    configs: list[ConfigType] = []
    registry = er.async_get(hass)
    for state in store.last_states.values():
        with contextlib.suppress(Exception):
            entity_entry = registry.async_get(state.entity_id)
            if entity_entry is None or entity_entry.config_entry_id != entry.entry_id:
                continue
            extra = state.extra_state_attributes or {}
            stored = extra.get("mqtt_restore_config")
            if isinstance(stored, dict):
                configs.append(dict(stored))
    return configs


def yaml_hash(config: Mapping[str, Any]) -> str:
    """Return a stable hash for one YAML entity configuration.

    Used to detect renamed or removed entities when ``multi_mqtt`` YAML
    configuration is reloaded.
    """
    payload = {
        key: str(value) if not isinstance(value, (int, float, bool)) else value
        for key, value in config.items()
        if key not in (CONF_PLATFORM, CONF_HUB, CONF_ENTITY_HASH)
    }
    encoded = json.dumps(payload, sort_keys=True, default=str).encode()
    return hashlib.sha256(encoded).hexdigest()[:16]


async def async_setup_platform_yaml(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: EntityPlatform,
    platform_name: str,
    entity_type: type[MultiMqttPlatformEntity],
    discovery_hash: str | None = None,
) -> None:
    """Set up one entity of one platform from a YAML configuration block."""
    hub = get_hub_from_entry(hass, entry)
    domain = _platform_domain(platform_name)
    book = _platform_bookkeeping(hass, domain, hub.hub_id)
    book["entity_platform"] = platform
    book.setdefault("entity_type", entity_type)
    yaml_entities: dict[str, Any] = book.setdefault("yaml", {})
    # A block created by the UI carries its own identity: the options flow has to
    # find the entity again after a restart to edit or remove it, and a change of
    # an unrelated field must not read as "one entity vanished, another appeared".
    # The key is no part of the platform schema, so it leaves the block here and
    # is put back by :meth:`MultiMqttPlatformEntity.apply_config`.
    named_hash = config.pop(CONF_ENTITY_HASH, None)
    hash_key = discovery_hash if discovery_hash is not None else yaml_hash(config)
    if isinstance(named_hash, str) and named_hash:
        hash_key = named_hash
    existing = yaml_entities.get(hash_key)
    if existing is not None:
        existing.apply_config(dict(config))
        return
    if isinstance(named_hash, str) and named_hash:
        config[CONF_ENTITY_HASH] = named_hash
    validated = validate_entity_config(domain, dict(config))
    unique_id = namespaced_unique_id(hub, validated)
    if unique_id is None:
        _LOGGER.warning(
            "Skipping %s YAML entity without a unique id: %s", platform_name, config
        )
        return
    if _call_owner("config_schema", "unique_id_is_derived", validated):
        # The block carried no unique id, so the entity derives one from its own
        # (global) unique id.  The suffix of that derived id is the second half
        # of the entity id, and a hub whose YAML entities were removed from the
        # configuration would keep the plain derived id of its predecessor: the
        # id then belongs to another hub, the registry refuses the add and the
        # entity never appears.  Adding the hub id keeps a YAML entity id
        # exclusive to the hub that created it.
        validated[CONF_UNIQUE_ID] = f"{unique_id}-{hub.hub_id}"
    else:
        validated[CONF_UNIQUE_ID] = unique_id
    new_entity = entity_type(hass, hub, validated, validated)
    new_entity._discovery_hash = hash_key
    yaml_entities[hash_key] = new_entity
    await platform.async_add_entities([new_entity])


# ---------------------------------------------------------------------------
# Shared discovery schema helpers
# ---------------------------------------------------------------------------
def make_discovery_schema(
    platform: str,
    *blocks: VolSchemaType,
    validator: Callable[[Any], Any] | None = None,
    yaml_schema: VolSchemaType | None = None,
) -> VolSchemaType:
    """Return the schema used to validate discovery payloads of *platform*.

    The *blocks* hold the platform specific entries.  The shared blocks (payload
    availability, device info, ``qos``/``encoding``/``availability_mode`` ...)
    are merged in by ``config_schema.merged_platform_schema`` at validation
    time, so a platform entry always keeps its own default -- exactly like the
    official integration, where every platform schema ends with
    ``BASE_SCHEMA.extend(AVAILABILITY_SCHEMA).extend(ENTITY_COMMON_SCHEMA)``.

    Pass *yaml_schema* when the platform has a stricter YAML schema; it is
    merged the same way.  Extra keys are always allowed: a discovery payload may
    carry keys of a newer integration version or keys whose abbreviation this
    integration does not know (yet), and those must not make the payload invalid.
    """
    entries: dict[Any, Any] = {}
    for block in (yaml_schema, *blocks) if yaml_schema is not None else blocks:
        entries.update(_as_schema_dict(block))
    schema: Any = vol.Schema(entries, extra=vol.ALLOW_EXTRA)
    if validator is not None:
        schema = vol.All(schema, validator)
    from .config_schema import register_platform_schema

    register_platform_schema(platform, schema)
    return schema


def _as_schema_dict(block: VolSchemaType) -> dict[Any, Any]:
    """Return the dictionary entries of a dict-based schema.

    ``voluptuous`` wrappers such as ``vol.All`` or ``vol.Schema`` are unwrapped so
    platforms may hand over either form.
    """
    schema: Any = block
    seen: set[int] = set()
    while id(schema) not in seen:
        seen.add(id(schema))
        if isinstance(schema, vol.Schema) and isinstance(schema.schema, dict):
            return dict(schema.schema)
        inner = getattr(schema, "schema", None)
        if inner is None:
            inner = getattr(schema, "validator", None)
        if isinstance(inner, dict):
            return dict(inner)
        if inner is None or isinstance(inner, (str, bytes)):
            break
        schema = inner
    msg = f"Schema block {block!r} is not dictionary based"
    raise vol.Invalid(msg)


_COMMON_PLATFORM_BLOCKS: tuple[VolSchemaType, ...] | None = None


def _shared_blocks() -> tuple[VolSchemaType, ...]:
    """Return the shared schema blocks every entity configuration accepts."""
    global _COMMON_PLATFORM_BLOCKS
    if _COMMON_PLATFORM_BLOCKS is None:
        from . import config_schema as cs

        _COMMON_PLATFORM_BLOCKS = cs.COMMON_ENTITY_BLOCKS
    return _COMMON_PLATFORM_BLOCKS


#: The expiry of a sensor state and the keys an availability block may name its
#: payloads with.  The platforms read them through this module, which is the
#: namespace they know; :mod:`custom_components.multi_mqtt.keys` owns the values.
CONF_EXPIRE_AFTER: Final = "expire_after"
AVAILABILITY_KEYS: Final = frozenset({"payload_available", "payload_not_available"})

PAYLOAD_SCHEMA = vol.Any(str, bytes, bytearray, int, float, None)


def publish_controller_config(entity_obj: MultiMqttEntity) -> None:
    """Log the controller configuration of *entity_obj* at debug level."""
    _LOGGER.debug(
        "Configured %s entity %s on hub %s: %s",
        entity_obj._platform_name,
        entity_obj.entity_id,
        entity_obj.hub_id,
        sorted(entity_obj.config),
    )


def report_state_error(
    logger: logging.Logger, entity_obj: MultiMqttEntity, err: Exception
) -> None:
    """Log a state handling error of *entity_obj* once per occurrence type."""
    logger.warning("Error handling state for %s: %s", entity_obj.entity_id, err)


def conf_max(value: Any) -> dt.timedelta:
    """Validate a duration expressed as seconds or a time period."""
    return time_period(value)


def availability_payloads_from_config(config: Mapping[str, Any]) -> tuple[str, str]:
    """Return the (on, off) payloads of one availability block."""
    return availability_payloads(config)


#: Attributes the integration never copies from ``json_attributes_topic``.
MULTI_MQTT_ATTRIBUTES_BLOCKED: Final = frozenset(
    {
        "available",
        "device_class",
        "entity_id",
        "entity_picture",
        "friendly_name",
        "icon",
        "id",
        "json_attributes",
        "last_reset",
        "name",
        "supported_features",
        "unit_of_measurement",
    }
)


def make_simple_schema(
    platform: str, extra: Mapping[Any, Any] | None = None
) -> VolSchemaType:
    """Return the merged schema of *platform* plus the *extra* entries."""
    base = merged_platform_schema(platform)
    if extra:
        base = base.extend(dict(extra))
    return base


# ---------------------------------------------------------------------------
# state payload helpers (final)
# ---------------------------------------------------------------------------
def payload_to_number(payload: Any) -> int | float:
    """Convert a rendered payload into an int or float.

    Raises ``ValueError`` when the payload does not describe a number, mirroring
    the behaviour of the official number platform.
    """
    text = str(payload).strip()
    if text.isnumeric():
        return int(text)
    return float(text)


def payload_to_float(payload: Any) -> float:
    """Convert a rendered payload into a float."""
    return float(str(payload).strip())


def payload_to_int(payload: Any) -> int:
    """Convert a rendered payload into an int, also accepting ``1.0`` style text."""
    return int(payload_to_float(payload))


def payload_to_bool(
    payload: Any,
    payload_on: Any,
    payload_off: Any,
    payload_progress: Any | None = None,
) -> bool:
    """Interpret a text payload using the configured on/off/progress payloads."""
    text = "" if payload is None else str(payload)
    if payload_on is not None and text == str(payload_on):
        return True
    if payload_off is not None and text == str(payload_off):
        return False
    if payload_progress is not None and text == str(payload_progress):
        return True
    lowered = text.lower()
    return lowered not in ("", "false", "none", "unavailable", "offline", "0", "null")


def payload_to_optional_bool(
    payload: Any, payload_on: Any, payload_off: Any
) -> bool | None:
    """Map a payload onto True/False, or return ``None`` when it matches neither."""
    text = "" if payload is None else str(payload)
    if payload_on is not None and text == str(payload_on):
        return True
    if payload_off is not None and text == str(payload_off):
        return False
    return None


def parse_json_dict(payload: Any) -> dict[str, Any] | None:
    """Parse *payload* into a dict, returning ``None`` when it is not a JSON object."""
    if not isinstance(payload, str) or not payload:
        return None
    try:
        parsed = json_loads(payload)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def parse_datetime_payload(payload: Any) -> dt.datetime | None:
    """Parse *payload* into a datetime, accepting ISO 8601 text and timestamps."""
    import homeassistant.util.dt as dt_util

    if payload is None:
        return None
    if isinstance(payload, dt.datetime):
        return payload
    text = str(payload).strip()
    if not text:
        return None
    parsed = dt_util.parse_datetime(text)
    if parsed is not None:
        return parsed
    try:
        return dt_util.utc_from_timestamp(float(text))
    except (OverflowError, OSError, ValueError):
        return None


def parse_time_period_payload(payload: Any) -> dt.timedelta | None:
    """Parse *payload* into a time period, given in seconds or as ``HH:MM:SS``."""
    if isinstance(payload, dt.timedelta):
        return payload
    text = "" if payload is None else str(payload).strip()
    if not text:
        return None
    try:
        return dt.timedelta(seconds=float(text))
    except ValueError:
        pass
    match = re.fullmatch(r"(?:(\d+):)?(\d{1,2}):(\d{1,2})(?:\.(\d+))?", text)
    if match is None:
        return None
    hours, minutes, seconds, microseconds = match.groups()
    return dt.timedelta(
        hours=int(hours or 0),
        minutes=int(minutes),
        seconds=int(seconds),
        microseconds=int((microseconds or "0").ljust(6, "0")[:6]),
    )


def check_feature(
    subject: entity.Entity,
    features: int,
    feature: Any,
    attribute: str,
    platform_name: str,
    config_keys: Iterable[str] = (),
) -> bool:
    """Return True when *feature* may be used together with *attribute*.

    Mirrors the helper of the official integration: a feature supporting option
    in the configuration always implies the feature, and a feature flag taken
    from the (JSON) state requires the matching configuration option.
    """
    feature_value = int(feature)
    if not feature_value & features:
        return False
    config = getattr(subject, "_config", {}) or {}
    for key in config_keys:
        if config.get(key) is not None:
            return True
    _LOGGER.warning(
        "Attribute '%s' used for platform %s without any config option supporting"
        " the feature %s (add one of %s to the configuration)",
        attribute,
        platform_name,
        feature,
        ", ".join(sorted(config_keys)),
    )
    return False


def get_last_reset(
    last_reset_topic: str | None,
    payload: Any,
    logger: logging.Logger,
    msg: MessageData,
    entity_id: str | None,
) -> Any:
    """Return the last reset value of a payload (``None`` when it is absent)."""
    if last_reset_topic and isinstance(payload, str):
        parsed_payload = parse_json_dict(payload)
        if parsed_payload is None:
            logger.debug(
                "Payload is not a JSON dictionary. Automatic conversion to JSON"
                " will be attempted."
            )
        json_dict = parsed_payload or {}
        if (last_reset := json_dict.get(LAST_RESET)) is not None:
            return last_reset
    return None


LAST_RESET: Final = ATTR_LAST_RESET
