"""Configuration keys the integration itself owns.

None of these names appear in a device author payload as an independent
authoring choice: they are either names the discovery engine writes into the
configuration it hands a platform, or names the platforms read back out of it.
They live here, rather than in :mod:`homeassistant.const`, because the upstream
integration defines them in a dozen different places and this component is a
full reimplementation that must not import from it.
"""

from __future__ import annotations

from typing import Final

#: The key that holds the discovery hash inside a dispatched configuration. It
#: is not part of the payload a device author writes; the engine writes it so the
#: ledger of a payload can tell which entity a component owns, and so that a
#: retraction can name an entity without recomputing a hash from an identity the
#: payload no longer uses.
CONF_DISCOVERY_HASH: Final = "discovery_hash"

#: Key a component of a device payload gets the topic it listens on under. The
#: payload itself carries its discovery topic in ``topic``, so a platform that
#: names a topic of its own (``tag``) cannot use that key; the constant mirrors
#: ``tag.CONF_COMPONENT_TOPIC``, which cannot be imported there (cycle).
CONF_COMPONENT_TOPIC: Final = "_cmp_topic"

#: The key a payload may ask for the optimistic mode of its entity under.
CONF_OPTIMISTIC: Final = "optimistic"

#: The key a sensor or binary sensor payload may set an expiry under.
CONF_EXPIRE_AFTER: Final = "expire_after"

#: The keys an availability block may use to name its online and offline
#: payloads. The upstream payloads are ``payload_available`` and
#: ``payload_not_available``; a device author may also spell them
#: ``availability_payload_on`` and ``availability_payload_off``.
CONF_AVAILABILITY_PAYLOAD_ON: Final = "payload_available"
CONF_AVAILABILITY_PAYLOAD_OFF: Final = "payload_not_available"

#: Availability payload keys a platform that reports its own availability
#: (device tracker, ...) must not see duplicated in its own block.
AVAILABILITY_KEYS: Final = frozenset(
    {CONF_AVAILABILITY_PAYLOAD_ON, CONF_AVAILABILITY_PAYLOAD_OFF}
)
