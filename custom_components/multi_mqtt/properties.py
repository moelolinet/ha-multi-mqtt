"""MQTT 5 property helpers for the Multi MQTT integration.

The public representation of a property set is a dict keyed by the *names of
the official Home Assistant MQTT integration* (snake case, e.g.
``content_type``).  paho-mqtt instead stores the values as attributes named
after the MQTT 5 spec property names without spaces (``ContentType``) and
knows them through :attr:`paho.mqtt.properties.Properties.names`.  Both
directions are translated here, and unknown keys are rejected so a typo in a
service call surfaces as an error instead of being silently dropped.
"""

from __future__ import annotations

from typing import Any

from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

PAIR_LEN = 2

#: snake case -> paho attribute name for the properties the official
#: integration exposes under a name that differs from the spec.
_NAME_ALIASES: dict[str, str] = {
    "payload_format_indicator": "PayloadFormatIndicator",
    "message_expiry_interval": "MessageExpiryInterval",
    "content_type": "ContentType",
    "response_topic": "ResponseTopic",
    "correlation_data": "CorrelationData",
    "subscription_identifier": "SubscriptionIdentifier",
    "session_expiry_interval": "SessionExpiryInterval",
    "assigned_client_identifier": "AssignedClientIdentifier",
    "server_keep_alive": "ServerKeepAlive",
    "authentication_method": "AuthenticationMethod",
    "authentication_data": "AuthenticationData",
    "request_problem_information": "RequestProblemInformation",
    "will_delay_interval": "WillDelayInterval",
    "request_response_information": "RequestResponseInformation",
    "response_information": "ResponseInformation",
    "server_reference": "ServerReference",
    "reason_string": "ReasonString",
    "receive_maximum": "ReceiveMaximum",
    "topic_alias_maximum": "TopicAliasMaximum",
    "topic_alias": "TopicAlias",
    "maximum_qos": "MaximumQoS",
    "retain_available": "RetainAvailable",
    "user_properties": "UserProperty",
    "maximum_packet_size": "MaximumPacketSize",
    "wildcard_subscription_available": "WildcardSubscriptionAvailable",
    "subscription_identifier_available": "SubscriptionIdentifierAvailable",
    "shared_subscription_available": "SharedSubscriptionAvailable",
}

#: paho attribute name -> snake case (the reverse of the table above).
_ATTR_TO_KEY: dict[str, str] = {value: key for key, value in _NAME_ALIASES.items()}


def _attr_name(key: str) -> str:
    """Return the paho attribute name for a snake case property *key*."""
    if key in _NAME_ALIASES:
        return _NAME_ALIASES[key]
    candidate = "".join(part.title() for part in str(key).replace(" ", "").split("_"))
    identifier = Properties(PacketTypes.PUBLISH).getIdentFromName(candidate)
    if identifier == -1:
        raise ValueError(f"Unknown MQTT 5 property: {key}")
    return candidate


def properties_to_dict(properties: Properties | None) -> dict[str, Any] | None:
    """Convert paho MQTT 5 properties into a JSON serialisable dict.

    The returned dict uses the snake case keys of the official integration so
    that a payload received on one hub can be republished unchanged.
    """
    if properties is None:
        return None
    data: dict[str, Any] = {}
    for attr, key in _ATTR_TO_KEY.items():
        value = getattr(properties, attr, None)
        if value is None or (isinstance(value, (list, tuple)) and not value):
            continue
        if key == "user_properties":
            data[key] = [
                [
                    item[0].decode("utf-8", "replace")
                    if isinstance(item[0], bytes)
                    else item[0],
                    item[1].decode("utf-8", "replace")
                    if isinstance(item[1], bytes)
                    else item[1],
                ]
                for item in value
            ]
        elif isinstance(value, bytes):
            data[key] = value.decode("utf-8", "replace")
        elif isinstance(value, (list, tuple)):
            data[key] = [
                item.decode("utf-8", "replace") if isinstance(item, bytes) else item
                for item in value
            ]
        else:
            data[key] = value
    return data or None


def dict_to_properties(data: dict[str, Any] | None) -> Properties | None:
    """Convert a dict of MQTT 5 properties into paho ``Properties``.

    Raises :class:`ValueError` for an unknown key so that a typo in a service
    call is reported instead of being dropped silently.
    """
    if not data:
        return None
    properties = Properties(PacketTypes.PUBLISH)
    for key, value in data.items():
        attr = _attr_name(str(key))
        if attr == "UserProperty":
            pairs: list[tuple[Any, Any]] = []
            if isinstance(value, dict):
                pairs.extend(value.items())
            elif isinstance(value, (list, tuple)):
                for item in value:
                    if isinstance(item, dict):
                        pairs.extend(item.items())
                    elif isinstance(item, (list, tuple)) and len(item) == PAIR_LEN:
                        pairs.append((item[0], item[1]))
                    else:
                        raise ValueError(
                            "user_properties must be a mapping or a list of "
                            "key/value pairs"
                        )
            else:
                raise ValueError(
                    "user_properties must be a mapping or a list of key/value pairs"
                )
            properties.UserProperty = [
                (str(k).encode("utf-8"), str(v).encode("utf-8")) for k, v in pairs
            ]
            continue
        setattr(properties, attr, value)
    return properties
