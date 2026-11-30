"""Utility helpers for the Multi MQTT integration."""

from __future__ import annotations

import json
import re
from typing import Any

from homeassistant.core import HomeAssistant, State, callback
from homeassistant.exceptions import TemplateError
from homeassistant.helpers import template
from homeassistant.util.json import json_loads

_TEMPLATE_RE = re.compile(r"\{[{%]")

AVAILABILITY_ALL = "all"
AVAILABILITY_ANY = "any"
AVAILABILITY_LATEST = "latest"

TOPIC_WILDCARDS = ("+", "#")


def topic_matches(filter_: str, topic: str) -> bool:
    """Return True when an MQTT *filter* (with wildcards) matches *topic*.

    The first argument is the subscription filter and the second the topic of
    one published message, which is the spelling every caller of this helper
    uses.  Note that the arguments of such a pair are *not* symmetric: the
    filter may carry the wildcards and the topic never may, so a call with the
    two swapped never matches a wildcard filter at all.
    """
    if filter_ == topic:
        return True
    filter_levels = filter_.split("/")
    topic_levels = topic.split("/")
    for index, level in enumerate(filter_levels):
        if level == "#":
            # Multi-level wildcard must be last and does not match zero levels
            # of a topic that is shorter than the filter prefix.
            return index == len(filter_levels) - 1 and len(topic_levels) >= index
        if index >= len(topic_levels):
            return False
        if level != "+" and level != topic_levels[index]:
            return False
    return len(filter_levels) == len(topic_levels)


def topics_overlap(filter_a: str, filter_b: str) -> bool:
    """Return True when two subscription filters can match a common topic."""
    levels_a = filter_a.split("/")
    levels_b = filter_b.split("/")
    return _topics_overlap(levels_a, levels_b)


def _topics_overlap(levels_a: list[str], levels_b: list[str]) -> bool:
    if not levels_a or not levels_b:
        return True
    head_a, *rest_a = levels_a
    head_b, *rest_b = levels_b
    if head_a == "#" or head_b == "#":
        return True
    if head_a in ("+", head_b) or head_b == "+":
        return _topics_overlap(rest_a, rest_b)
    return False


def is_template_string(value: Any) -> bool:
    """Return True when *value* looks like a Jinja2 template."""
    return isinstance(value, str) and bool(_TEMPLATE_RE.search(value))


async def render_template(
    hass: HomeAssistant, to_render: str | None, variables: dict[str, Any] | None = None
) -> str | None:
    """Render *to_render* with the HA template engine."""
    if to_render is None:
        return None
    if not is_template_string(to_render):
        return to_render
    tmpl = template.Template(to_render, hass)
    try:
        return await tmpl.async_render(variables=variables or None, parse_result=False)
    except TemplateError:
        return None


def publish_payload(value: Any) -> str | bytes | None:
    """Normalise a payload for publishing."""
    if isinstance(value, (str, bytes, bytearray)) or value is None:
        return value
    if isinstance(value, (int, float)):
        return str(value)
    return json.dumps(value)


def state_on_off(value: Any, payload_on: str, payload_off: str) -> bool | None:
    """Map an arbitrary state value onto the on/off payloads."""
    text = "" if value is None else str(value)
    if payload_on is not None and text == payload_on:
        return True
    if payload_off is not None and text == payload_off:
        return False
    return None


def availability_state(value: Any) -> bool:
    """Interpret an availability payload."""
    if value is None:
        return False
    text = str(value).strip().lower()
    return text not in ("offline", "unavailable", "none", "")


def parse_json_or_none(payload: str | bytes | None) -> Any:
    """Parse a JSON payload, returning ``None`` when it is not valid JSON."""
    if payload is None:
        return None
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8", "replace")
    try:
        return json_loads(payload)
    except ValueError:
        return None


def valid_publish_topic(topic: str) -> bool:
    """Return True when *topic* is usable for publishing (no wildcards)."""
    return bool(topic) and "#" not in topic and "+" not in topic and "\x00" not in topic


def valid_subscribe_topic(topic: str) -> bool:
    """Return True when *topic* is a syntactically valid subscribe filter."""
    if not topic or "\x00" in topic:
        return False
    levels = topic.split("/")
    for index, level in enumerate(levels):
        if "#" in level and (level != "#" or index != len(levels) - 1):
            return False
        if "+" in level and level != "+":
            return False
    return True


@callback
def async_current_state(hass: HomeAssistant, entity_id: str) -> State | None:
    """Return the current state of *entity_id*."""
    return hass.states.get(entity_id)
