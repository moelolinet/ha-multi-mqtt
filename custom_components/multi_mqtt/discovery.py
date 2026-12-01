"""MQTT discovery engine for the Multi MQTT integration.

The discovery engine runs per hub: every hub subscribes to
``<discovery_prefix>/#`` on *its own* broker and creates, updates or removes
entities for the discovery payloads it receives.  Payload keys support the
same abbreviations as the official integration.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import re
from collections.abc import Mapping
from typing import Any, Final, Literal, cast

from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.util import slugify

from .abbreviations import ABBREVIATIONS, expand_abbreviations
from .client import MqttUnavailableError
from .const import (
    CONF_COMPONENT,
    CONF_COMPONENTS,
    CONF_DEVICE,
    CONF_ORIGIN,
    CONF_PLATFORM,
    CONF_TOPIC,
    CONF_UNIQUE_ID,
    SIGNAL_DISCOVERY_REMOVE,
    SIGNAL_DISCOVERY_UPDATE,
)

_LOGGER = logging.getLogger(__name__)

#: The key that holds the discovery hash inside a dispatched configuration.  It
#: is not part of the payload a device author writes; the engine writes it so the
#: ledger of a payload can tell which entity a component owns.
CONF_DISCOVERY_HASH: Final = "discovery_hash"

#: Key a component of a device payload gets the topic it listens on under.  The
#: payload itself carries its discovery topic in ``topic``, so a platform that
#: names a topic of its own (``tag``) cannot use that key; the constant mirrors
#: ``tag.CONF_COMPONENT_TOPIC``, which cannot be imported here (cycle).
CONF_COMPONENT_TOPIC: Final = "_cmp_topic"

# discovery topic: <prefix>/<component>/[<node_id>/]<object_id>/(config|avail)
TOPIC_DISCOVERY = re.compile(
    r"^(?P<prefix>[^/]+)/[^/]+/(?:(?P<node_id>[^/]+)/)?(?P<object_id>[^/]+)/(?P<type>config|avail)$"
)

# device based discovery: <prefix>/device/<object_id>/config
DEVICE_AUTOMATION_PLATFORM = "device_automation"
TYPE_CONFIG = "config"
TYPE_AVAIL = "avail"

DISCOVERY_SCHEMA = {
    "identifiers": ["ids", "i"],
    "connections": ["conn", "c"],
    "manufacturer": ["mf", "man"],
    "model": ["mdl"],
    "name": ["n"],
    "sw_version": ["sw"],
    "hw_version": ["hw"],
    "via_device": ["via"],
    "configuration_url": ["cu"],
    "entry_type": ["et"],
    "serial_number": ["sn"],
    "suggested_area": ["sa"],
}

ORIGIN_SCHEMA = {"name": ["name"], "sw": ["sw"], "url": ["url"]}

VALID_OBJECT_ID = re.compile(r"^[a-zA-Z0-9_-]+$")

SUPPORTED_PLATFORMS = frozenset(
    {
        "alarm_control_panel",
        "binary_sensor",
        "button",
        "camera",
        "climate",
        "cover",
        "device_tracker",
        "event",
        "fan",
        "humidifier",
        "image",
        "lawn_mower",
        "light",
        "lock",
        "notify",
        "number",
        "scene",
        "select",
        "sensor",
        "siren",
        "switch",
        "tag",
        "text",
        "update",
        "vacuum",
        "valve",
        "water_heater",
        "device_automation",
    }
)


def expand_schema(abbreviations: dict[str, str] | None = None) -> dict[str, str]:
    """Return a mapping of short key -> long key."""
    return dict(abbreviations or ABBREVIATIONS)


#: the key of one ledger of the registry: the identity of a plain payload or
#: the topic an aggregate (``device``) payload arrived on
ComponentKey = tuple[str, str | None, str]
LedgerKey = ComponentKey | tuple[Literal["device"], str]


class DiscoveryRegistry:
    """Remember the discovery payloads of one hub."""

    def __init__(self) -> None:
        """Initialize the registry."""
        # a ledger is keyed either by (component, node_id, object_id) or, for
        # the components of an aggregate payload, by ("device", topic); the
        # entries of a ledger are keyed by the bookkeeping key of a component
        self.discovered: dict[LedgerKey, dict[str, dict[str, Any]]] = {}
        # availability topic -> availability state (latest retained message)
        self.availability: dict[str, bool] = {}
        # discovery hash -> the ledgers currently publishing that hash
        self.discovery_info_for_hash: dict[str, set[LedgerKey]] = {}


class MultiMqttDiscovery:
    """Handle MQTT discovery for one hub."""

    def __init__(self, hass: HomeAssistant, hub: Any) -> None:
        """Initialize the discovery handler."""
        self.hass = hass
        self.hub = hub
        self._registry = DiscoveryRegistry()
        self._unsub: CALLBACK_TYPE | None = None
        self._unsub_task: asyncio.Task | None = None
        self._prefix = hub.discovery_prefix
        # Payloads that arrived before the entity platforms of the hub were set
        # up.  Nothing listens for the dispatch signal while the platforms are
        # still loading, so the payload is parked here (in arrival order) and
        # replayed by :meth:`async_replay_pending`; without this the entity of a
        # retained discovery message would only appear after a restart.
        self._pending: list[tuple[str, dict[str, Any]]] = []
        self._ready = bool(getattr(hub, "platforms_ready", True))

    @property
    def discovery_prefix(self) -> str:
        """Return the prefix this handler is subscribed to."""
        return self._prefix

    # ------------------------------------------------------------------
    @property
    def platforms_ready(self) -> bool:
        """Return True once the entity platforms of the hub can receive payloads."""
        return self._ready

    def async_mark_platforms_ready(self) -> None:
        """Accept and dispatch discovery payloads from now on."""
        self._ready = True

    async def async_replay_pending(self) -> None:
        """Dispatch the payloads that arrived before the platforms were ready.

        Every payload is handed over exactly as it arrived, so the platform
        takes the same path for it as it would for a live message; the ledger of
        the engine already holds them, so a payload that a broker re-sends after
        this point is still recognised as the duplicate it is.
        """
        self.async_mark_platforms_ready()
        pending, self._pending = self._pending, []
        for component, config in pending:
            self._dispatch_config(component, config)

    def _dispatch_config(self, component: str, config: dict[str, Any]) -> None:
        """Send one discovery payload to the listeners of the hub."""
        async_dispatcher_send(
            self.hass,
            SIGNAL_DISCOVERY_UPDATE.format(hub_id=self.hub.hub_id),
            component,
            config,
        )

    # ------------------------------------------------------------------
    def async_start(self) -> None:
        """Subscribe to the discovery topics."""
        self._prefix = self.hub.discovery_prefix
        self.async_schedule_start()

    @callback
    def async_schedule_start(self) -> None:
        """Start discovery from the event loop (used on connect)."""
        self._unsub_task = self.hass.async_create_task(
            self._async_subscribe(f"{self._prefix}/#")
        )

    async def _async_subscribe(self, topic: str) -> None:
        """Subscribe to *topic* on the hub (ignoring a not-yet-connected hub)."""
        try:
            self._unsub = await self.hub.async_subscribe(
                topic, self._async_on_message, qos=0
            )
        except MqttUnavailableError:
            _LOGGER.debug(
                "Hub %s not connected; discovery will start on connect", self.hub.hub_id
            )
        finally:
            current = asyncio.current_task()
            if self._unsub_task is current:
                self._unsub_task = None

    async def async_stop(self) -> None:
        """Unsubscribe from the discovery topics.

        The discovered payloads are forgotten (their entities were removed) but
        the availability states are kept: they come from retained messages and
        the entities stay subscribed to their availability topics, so dropping
        them here would wrongly mark entities unavailable until the next
        (re)subscribe replays the retained message.
        """
        if self._unsub_task is not None and not self._unsub_task.done():
            self._unsub_task.cancel()
        self._unsub_task = None
        if self._unsub is not None:
            unsub, self._unsub = self._unsub, None
            result = unsub()
            if inspect.isawaitable(result):
                await result
        for hash_key in list(self._registry.discovered):
            self._remove_all(hash_key)
        self._registry.discovered.clear()
        self._registry.discovery_info_for_hash.clear()

    # ------------------------------------------------------------------
    @callback
    def _async_on_message(
        self,
        topic: str,
        payload: bytes | None,
        qos: int,
        retain: bool,
    ) -> None:
        """Handle an incoming discovery message."""
        if payload is None or topic.count("/") < 2:
            return
        parts = topic.split("/")
        msg_type = parts[-1]
        if msg_type not in (TYPE_CONFIG, TYPE_AVAIL):
            return
        if msg_type == TYPE_AVAIL:
            self._async_handle_availability(topic, payload)
            return
        if len(parts) < 4 or len(parts) > 5:
            return
        prefix = parts[0]
        if prefix != self._prefix:
            return
        component = parts[1]
        if len(parts) == 5:
            node_id: str | None = parts[2]
            object_id = parts[3]
        else:
            node_id = None
            object_id = parts[2]
        if not VALID_OBJECT_ID.match(object_id) or (
            node_id and not VALID_OBJECT_ID.match(node_id)
        ):
            _LOGGER.debug(
                "Ignoring discovery topic with invalid node/object id: %s", topic
            )
            return
        try:
            decoded: str | None = payload.decode("utf-8")
        except UnicodeDecodeError:
            _LOGGER.debug("Discovery payload is not valid UTF-8: %s", topic)
            return
        if not decoded:
            # An empty payload retracts the topic.  The ledger of the payload is
            # dropped whatever the component of the topic is, and every component
            # of it is retracted with both of the hashes its entity answers to;
            # the device handler is called as well, because it owns the retraction
            # path of the components of a device payload.
            self._remove_all((component, node_id, object_id))
            self._async_handle_device_discovery(node_id, object_id, {}, topic)
            return
        try:
            parsed: Any = json.loads(decoded)
        except ValueError:
            _LOGGER.debug("Discovery payload is not valid JSON: %s", topic)
            return
        if not isinstance(parsed, dict):
            _LOGGER.debug("Discovery payload is not a JSON object: %s", topic)
            return
        # A payload that is empty but for its device section is the end of what
        # the topic used to describe, whatever the component of the topic says.
        # A device payload books its components under two hashes, and only a
        # retraction that runs component by component -- the path of the device
        # handler -- can name both of them.  Hence a topic whose payload has
        # become device-only first retracts whatever the device ledger books under
        # it, and then follows the path the component of the topic selects: a
        # device topic is done with that (the payload describes no component of
        # its own), while a sensor or tag topic still means its own component,
        # which the payload describes again through the keys of the device.
        raw_config: Any = parsed
        payload_is_device_only = bool(raw_config.get(CONF_DEVICE)) and not (
            raw_config.get(CONF_COMPONENTS)
            or raw_config.get("cmps")
            or raw_config.get("comps")
            or raw_config.get(CONF_PLATFORM)
            or raw_config.get(CONF_COMPONENT)
            or raw_config.get("p")
            or raw_config.get("cmp")
            or raw_config.get("v")
            or raw_config.get("stat_t")
            or raw_config.get("stat_T")
            or raw_config.get("cmd_t")
            or raw_config.get("avty_t")
            or raw_config.get(CONF_UNIQUE_ID)
            or raw_config.get("uniq_id")
            or raw_config.get("name")
        )
        if payload_is_device_only and component != "device":
            # The payload of a component topic grew a device section and no longer
            # describes a component of its own.  Whatever the device ledger booked
            # under this topic is retracted first, component by component, because
            # only that path can name both hashes a component of an aggregate
            # payload carries.  The device section is what a component of a classic
            # payload carries too, not a component of its own, so the payload still
            # describes the component of the topic and the classic path handles it.
            self._async_handle_device_discovery(node_id, object_id, {}, topic)
            self._async_handle_component_discovery(
                component, node_id, object_id, raw_config, topic
            )
            return
        if component == "device":
            self._async_handle_device_discovery(node_id, object_id, raw_config, topic)
            return
        self._async_handle_component_discovery(
            component, node_id, object_id, raw_config, topic
        )

    # ------------------------------------------------------------------
    def _async_handle_availability(self, topic: str, payload: bytes | str) -> None:
        """Handle an availability message for discovery."""
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8", "replace")
        value = payload.strip().lower()
        self._registry.availability[topic] = value in ("", "online")

    def _async_handle_component_discovery(
        self,
        component: str,
        node_id: str | None,
        object_id: str,
        raw_config: dict[str, Any],
        topic: str,
    ) -> None:
        """Handle a single component discovery payload."""
        config = _expand_discovery_config(raw_config)
        platform = config.get(CONF_COMPONENT) or component
        if platform not in SUPPORTED_PLATFORMS:
            _LOGGER.debug(
                "Ignoring discovery message for unsupported component %s: %s",
                platform,
                topic,
            )
            return
        if component == DEVICE_AUTOMATION_PLATFORM:
            # The automations of this integration are not entities: a trigger is
            # looked up through the device registry, so a payload that names a
            # device has to make sure that device exists.  A hub that discovers
            # nothing but automations would otherwise never show up under that
            # device in the UI at all.
            device_spec = config.get(CONF_DEVICE)
            if isinstance(device_spec, dict):
                _async_register_device(self.hub, device_spec)
        if component == DEVICE_AUTOMATION_PLATFORM:
            # Device triggers are dispatched through the same signal. Their
            # payload identity takes part in the hash, like the official
            # integration computes it from the discovery data, and the book-
            # keeping entry is keyed by the topic part of the payload so an update
            # (which may rename the type or move the device) replaces, instead of
            # adds, the entry of the previous payload.
            self._dispatch(
                component,
                node_id,
                object_id,
                None,
                config,
                topic,
                "add",
                registry_id=f"{node_id or ''}/{object_id}",
            )
            return
        unique_id = config.get(CONF_UNIQUE_ID) or config.get(CONF_COMPONENT)
        if not unique_id:
            # entities without unique id are keyed by the topic
            unique_id = f"no_unique_{slugify(topic.replace(chr(47), chr(95)))}"
            config[CONF_UNIQUE_ID] = None
        self._dispatch(
            component, node_id, object_id, str(unique_id), config, topic, "add"
        )

    def _async_handle_device_discovery(
        self,
        node_id: str | None,
        object_id: str,
        raw_config: dict[str, Any],
        topic: str,
    ) -> None:
        """Handle a device based discovery payload.

        One payload describes several components, so the bookkeeping is kept for
        the payload as a whole: every component is accounted for by its position
        inside the payload, which the next payload can describe with another
        platform, another name, or not at all.  The ledger of the payload is
        written once, at the end, so a component the new payload no longer
        carries cannot linger in it.
        """
        config = _expand_discovery_config(raw_config)
        components: dict[str, Any] = config.get(CONF_COMPONENTS) or {}
        device: Any = config.get(CONF_DEVICE)
        if not isinstance(device, dict):
            # A payload that carries no device section retracts everything the
            # topic used to describe; that is what an empty payload expands to.
            components = {}
        origin = config.get(CONF_ORIGIN) or {}
        if not isinstance(origin, dict):
            origin = {}
        # Everything a device payload shares with its components is handed to
        # them, except the component list itself and the device and origin
        # sections, which every component carries explicitly anyway.
        shared = {
            key: value
            for key, value in config.items()
            if key
            not in (
                CONF_COMPONENTS,
                "cmps",
                "comps",
                CONF_DEVICE,
                "dev",
                CONF_ORIGIN,
                "or",
            )
        }
        # The ledger of a payload is keyed by the topic it arrived on: the empty
        # payload that retracts it spells neither a node id nor the device of the
        # payload, so only the topic identifies the payload itself.
        book_key = ("device", topic)
        old_entries = dict(self._registry.discovered.get(book_key, {}))

        # The ledger of the payload is the bookkeeping of the whole payload (its
        # components share their topic), so it is rewritten here, once, at the end,
        # and it holds exactly the components the new payload describes.  A
        # component of the previous payload that the new payload no longer
        # describes -- or no longer describes at the position it was booked under
        # -- is retracted below, so its entity cannot linger.
        new_components: dict[str, dict[str, Any]] = {}
        # the positions the new payload books its components under, and the second
        # hash that belongs to the entity of each of them
        new_positions: set[str] = set()
        new_topic_part_hashes: dict[str, str] = {}
        # the bookkeeping of every component the new payload describes, by the
        # position it is booked under, used for the retraction below and for
        # the ledger written at the end
        new_entry_hashes: dict[str, dict[str, Any]] = {}
        new_configs: dict[str, dict[str, Any]] = {}
        # the position a component of the previous payload was booked under, by the
        # identity of that component, so an id that the author adds later keeps it
        carried_positions = {
            str(entry["unique_id"]): str(cmp_id)
            for cmp_id, entry in old_entries.items()
            if entry.get("unique_id")
        }
        for cmp_id, cmp_config in components.items():
            if not isinstance(cmp_config, dict):
                continue
            # The payload was expanded recursively, so the nested component
            # configs are expanded as well.
            expanded = cmp_config
            platform = expanded.get(CONF_PLATFORM)
            if not platform or platform not in SUPPORTED_PLATFORMS:
                continue
            merged = {**shared, **expanded}
            merged["device"] = device
            if origin:
                merged.setdefault("origin", origin)
            # The platform of a component is what its entity is looked up by when
            # the payload shrinks or the platform module loads late, so it is
            # written into the config explicitly.
            merged[CONF_PLATFORM] = str(platform)
            # The position inside the payload travels with the config: a device
            # payload books its components by position, and a platform that names
            # a topic of its own (``tag``) cannot spell it ``topic``, because the
            # engine uses that key for the topic the payload came on.
            merged["_cmp_id"] = str(cmp_id)
            merged["_ledger_position"] = str(cmp_id)
            if isinstance(expanded.get(CONF_TOPIC), str):
                merged[CONF_COMPONENT_TOPIC] = expanded[CONF_TOPIC]
            # Two components of one payload share their discovery topic, so their
            # hash comes from their own identity; the official integration derives
            # it from the unique id of a component for that reason, and one
            # without a unique id is identified by its position.
            component_unique_id = str(merged.get(CONF_UNIQUE_ID) or cmp_id)
            discovery_hash = _discovery_hash(
                (str(platform), node_id, object_id), component_unique_id, topic
            )
            # ``_dispatch`` records the hash inside the configuration it hands to
            # the listeners; keeping it in our own copy too lets the ledger be
            # written without a second lookup.  The payload part of the hash is
            # what an empty payload on this topic derives its retraction from, so
            # it is recorded here as well, whatever the position of the component
            # inside the payload turns out to be.
            merged[CONF_DISCOVERY_HASH] = discovery_hash
            merged["_payload_part_hash"] = _discovery_hash(
                (str(platform), node_id, object_id), None, topic
            )
            new_components[component_unique_id] = merged
            # The hash a component gets when it is dispatched alone -- without the
            # identity of the aggregate payload -- belongs to its entity as well,
            # because the entity is created from a payload that carries both
            # hashes.  The aggregate has to account for that second hash too: the
            # payload that carries the component books it, and the payload that no
            # longer carries it retracts it, or a platform loaded after the
            # removal would resurrect the entity from a hash nobody owns.
            topic_part_hash = _discovery_hash(
                (str(platform), node_id, object_id), None, topic
            )
            # A component that the previous payload carried without a unique id is
            # booked under the position it grows now, so that adding an id to a
            # component does not turn it into a second component of the payload.
            ledger_position = _ledger_position(
                carried_positions,
                old_entries,
                component_unique_id,
                cmp_id,
                platform,
                node_id,
                object_id,
                topic,
            )
            merged["_ledger_position"] = ledger_position
            new_positions.add(ledger_position)
            new_topic_part_hashes[ledger_position] = topic_part_hash
            # The entity of a component of an aggregate payload answers to the
            # second hash as well, so the config handed to the platform carries
            # it explicitly.
            merged["extra_discovery_hashes"] = (topic_part_hash,)
            merged["_payload_part_hash"] = topic_part_hash
            # Remember the hashes of the entity this payload books at this
            # position: the aggregate hash the dispatch just delivered, the
            # hash the component answers to when it is dispatched alone, and
            # the identity it was dispatched under, so the retraction below
            # can name all of them the way the entity remembers them.
            new_entry_hashes[ledger_position] = {
                "component": str(platform),
                "node_id": node_id,
                "object_id": object_id,
                "topic": topic,
                "unique_id": component_unique_id,
                "add_hash": str(discovery_hash),
                "topic_part_hash": str(topic_part_hash),
            }
            new_configs[ledger_position] = merged

            self._dispatch(
                str(platform),
                node_id,
                object_id,
                component_unique_id,
                merged,
                topic,
                "add",
                registry_id=str(cmp_id),
                discovery_hash=discovery_hash,
            )
        # remove the components that the new payload no longer describes; the
        # ledger entry of the previous payload remembers the platform and the
        # identity a component was dispatched under, either of which the payload
        # can spell differently the next time it is published.
        for cmp_id, old_entry in list(old_entries.items()):
            old_config = old_entry.get("config", {})
            old_identity = str(old_entry.get("unique_id") or cmp_id)
            # A component the new payload still describes under the identity it
            # already had was dispatched again above; its bookkeeping moved to the
            # position the ledger now uses, so it is not retracted.
            if cmp_id in new_entry_hashes or (
                old_identity in carried_positions
                and carried_positions[old_identity] in new_entry_hashes
            ):
                continue
            platform = str(
                old_config.get(CONF_PLATFORM)
                or old_config.get(CONF_COMPONENT)
                or old_entry.get("component")
                or "unknown"
            )
            # Retract both identities of the component's entity: the aggregate
            # hash the payload delivered when it booked the component, and the
            # lone hash the entity answers to as well.  A ledger entry written by
            # an older version of this module has neither stored, so both are
            # recomputed from what the entry does remember.
            recorded_add_hash = old_config.get(CONF_DISCOVERY_HASH) or _discovery_hash(
                _identity_of(old_entry, platform),
                old_identity,
                str(old_entry.get("topic", topic)),
            )
            self._dispatch(
                platform,
                node_id,
                object_id,
                old_identity,
                old_config,
                topic,
                "remove",
                registry_id=cmp_id,
                discovery_hash=str(recorded_add_hash),
            )
            # The entity answers to the hash of the payload as a whole too, which
            # the ledger remembered when it booked the component; a ledger entry
            # written by an older version of this module has it not, and the
            # retraction of an empty payload recomputes it from the topic.
            recorded_topic_hash = (
                old_entry.get("topic_part_hash")
                or old_config.get("_payload_part_hash")
                or _discovery_hash(
                    _identity_of(old_entry, platform),
                    None,
                    str(old_entry.get("topic", topic)),
                )
            )
            for stale_hash in (str(recorded_add_hash), str(recorded_topic_hash)):
                self._registry.discovery_info_for_hash.pop(stale_hash, None)
                async_dispatcher_send(
                    self.hass,
                    SIGNAL_DISCOVERY_REMOVE.format(hub_id=self.hub.hub_id),
                    platform,
                    stale_hash,
                )
        # A payload that no longer describes any component is the end of what the
        # topic used to describe: the ledger of the payload is dropped as well, so
        # that a platform loaded later cannot resurrect an entity from a payload
        # nobody owns any more.
        if new_entry_hashes:
            self._registry.discovered[book_key] = {
                position: {
                    "config": new_configs[position],
                    "component": info["component"],
                    "topic": info["topic"],
                    "node_id": info["node_id"],
                    "object_id": info["object_id"],
                    "unique_id": info["unique_id"],
                    "add_hash": info["add_hash"],
                    # The payload part hash recorded in the config of the
                    # component is the one its entity carries: it is the spelling
                    # the platform and the ledger agree on.  The hash of the
                    # position is the same value for every component of one
                    # payload on one topic, and it is what an older ledger entry
                    # remembers.
                    "topic_part_hash": str(
                        new_configs[position].get("_payload_part_hash")
                        or info["topic_part_hash"]
                    ),
                }
                for position, info in new_entry_hashes.items()
            }
        else:
            self._registry.discovered.pop(book_key, None)

    def _dispatch(
        self,
        component: str,
        node_id: str | None,
        object_id: str,
        unique_id: str | None,
        config: dict[str, Any],
        topic: str,
        action: str,
        *,
        registry_id: str | None = None,
        discovery_hash: str | None = None,
    ) -> None:
        """Send a discovery update signal for one component.

        *unique_id* identifies the payload inside the registry; *registry_id*
        overrides it for the bookkeeping key, which is what a device payload
        uses so the entry survives a payload that renames the platform of one of
        its components; *discovery_hash* overrides the hash, which a device
        payload computes from the identity of the component itself, because two
        components of one payload share their topic and must not share their
        hash.
        """
        identity = (component, node_id, object_id)
        if discovery_hash is None:
            discovery_hash = _discovery_hash(identity, unique_id, topic)
        book_key = unique_id if registry_id is None else registry_id
        extra_hashes = [
            extra_hash
            for extra_hash in config.get("extra_discovery_hashes", ())
            if extra_hash != discovery_hash
        ]
        config = {
            **config,
            "discovery_hash": discovery_hash,
            "extra_discovery_hashes": extra_hashes,
            "topic": topic,
        }
        if action == "remove":
            # forget the payload before the listeners run: a listener that asks
            # the hub for the payloads it still knows must not get the one that
            # was just retracted, because the platform of a late loaded entity
            # would re-create the entity that is being removed.  A removal that
            # names no identity of its own is booked by the hash the entity of
            # the payload answers to, which is what the ledger remembers.
            device_ledger: LedgerKey = ("device", topic)
            for ledger in (identity, device_ledger):
                self._registry.discovered.get(ledger, {}).pop(
                    book_key or discovery_hash, None
                )
            self._registry.discovery_info_for_hash.pop(discovery_hash, None)
            async_dispatcher_send(
                self.hass,
                SIGNAL_DISCOVERY_REMOVE.format(hub_id=self.hub.hub_id),
                component,
                discovery_hash,
            )
            return
        entry = {
            "config": config,
            "component": component,
            "topic": topic,
            "node_id": node_id,
            "object_id": object_id,
        }
        # A device payload accounts its components by the position of the
        # component, because the payload of the next update does not have to name
        # the platform of a component the same way twice; every other payload is
        # accounted for by its own identity.
        ledger_key: LedgerKey = identity if registry_id is None else ("device", topic)
        # A component of a device payload is booked by the update routine of the
        # payload itself, which knows which components the payload still carries;
        # only a plain payload books its single component here.
        if registry_id is not None:
            self._registry.discovery_info_for_hash.setdefault(
                discovery_hash, set()
            ).add(ledger_key)
            self._async_send(component, config)
            return
        ledger = self._registry.discovered.get(ledger_key, {})
        # The hash identifies the topic and component, not the payload values:
        # republishing the same topic keeps the same hash (so the entity is
        # updated in place), while a payload that moves to another topic gets a
        # new hash and the bookkeeping of the previous one is dropped.
        for old_entry in ledger.values():
            old_hash = old_entry.get("config", {}).get(CONF_DISCOVERY_HASH)
            if old_hash and old_hash != discovery_hash:
                self._registry.discovery_info_for_hash.pop(old_hash, None)
        ledger[str(book_key or discovery_hash)] = entry
        self._registry.discovered[ledger_key] = ledger
        self._registry.discovery_info_for_hash.setdefault(discovery_hash, set()).add(
            ledger_key
        )
        self._async_send(component, config)

    def _async_send(self, component: str, config: dict[str, Any]) -> None:
        """Dispatch one update, or park it while the platforms are loading."""
        if not self._ready:
            self._pending.append((component, config))
            return
        self._dispatch_config(component, config)

    @property
    def existing_payloads(self) -> dict[str, dict[str, Any]]:
        """Return every discovery payload of this hub, keyed by discovery hash.

        Platforms that are set up after their discovery message was received use
        this to create the entities they missed.
        """
        payloads: dict[str, dict[str, Any]] = {}
        for components in self._registry.discovered.values():
            for entry in components.values():
                config = entry.get("config")
                if not isinstance(config, dict) or not config.get("discovery_hash"):
                    continue
                enriched = dict(config)
                # ``component`` is the platform a payload was published for; a
                # component of a device payload names it ``platform`` instead.
                enriched.setdefault(CONF_COMPONENT, entry.get(CONF_COMPONENT))
                if enriched.get(CONF_COMPONENT) is None:
                    enriched[CONF_COMPONENT] = enriched.get(CONF_PLATFORM)
                payloads[str(config["discovery_hash"])] = enriched
        return payloads

    def _remove_all(self, hash_key: LedgerKey, topic: str | None = None) -> None:
        """Remove every component of one discovery topic.

        The ledger of a device payload and the ledger of a plain payload are two
        different things: the first is keyed by the topic its payload arrived on
        (an empty payload names neither a device nor a platform), the second by
        the component, node and object id of that topic.  This routine retracts
        only the ledger of the component of the topic it is called for; the
        caller retracts the ledger of a device payload through the device handler,
        which is the only path that knows the two hashes a component of an
        aggregate payload is booked under.
        """
        components = self._registry.discovered.pop(hash_key, None)
        if not components:
            return
        for entry in components.values():
            config = entry.get("config", {})
            platform = str(entry.get("component", "unknown"))
            discovery_hash = config.get("discovery_hash")
            if discovery_hash is None:
                continue
            # The entity of a component of an aggregate payload answers to a
            # second hash too, and a retraction that names only one of them would
            # leave the entity alive; both are sent whenever the ledger knows
            # them, which it does for everything the payload handler booked.
            topic_part_hash = entry.get("topic_part_hash")
            stale_hashes = [str(discovery_hash)]
            if topic_part_hash is not None:
                stale_hashes.append(str(topic_part_hash))
            for stale_hash in dict.fromkeys(stale_hashes):
                self._registry.discovery_info_for_hash.pop(stale_hash, None)
                async_dispatcher_send(
                    self.hass,
                    SIGNAL_DISCOVERY_REMOVE.format(hub_id=self.hub.hub_id),
                    platform,
                    stale_hash,
                )

    @property
    def registry(self) -> DiscoveryRegistry:
        """Return the discovery registry (for diagnostics)."""
        return self._registry

    def availability_state(self, topic: str) -> bool | None:
        """Return the last known availability of a discovery avail topic.

        ``None`` means the hub has not seen a message (retained or otherwise)
        for that topic; the caller treats that as "assume available", matching
        the official integration, which also cannot answer the question.
        """
        return self._registry.availability.get(topic)


#: keys the ``device`` section of a discovery payload may abbreviate (the
#: equivalent of ``DEVICE_ABBREVIATIONS`` of the official integration).
DEVICE_ABBREVIATIONS = {
    # ``name`` is deliberately absent: the generic table already maps ``name``
    # to itself, and listing it here would make it look like a device-only key
    # that the global expansion renames (to ``friendly_name``).
    "ids": "identifiers",
    "conn": "connections",
    "cu": "configuration_url",
    "mdl": "model",
    "mf": "manufacturer",
    "sa": "suggested_area",
    "sw": "sw_version",
    "hw": "hw_version",
    "via": "via_device",
    "et": "entry_type",
    "sn": "serial_number",
    "at": "areas",
}

#: keys the ``origin`` section of a discovery payload may abbreviate.
ORIGIN_ABBREVIATIONS = {"name": "name", "sw": "sw_version", "url": "url"}


def _expand_device_abbreviations(config: dict[str, Any]) -> None:
    """Expand the device and origin abbreviations of *config* (in place).

    The device and origin sections of a payload carry their own abbreviations,
    which the generic table does not know about.  The sections are looked up
    under both their long and their short key, because this runs after
    :func:`expand_abbreviations` for the component payloads but before it for
    the nested component list of a device payload.  The components of a device
    payload are expanded as well, so a nested device section is handled by the
    recursive call.
    """
    for section_key in (CONF_DEVICE, "dev"):
        device = config.get(section_key)
        if isinstance(device, dict):
            _expand_section(device, DEVICE_ABBREVIATIONS)
            identifiers = device.get("identifiers")
            if isinstance(identifiers, (str, bytes)):
                device["identifiers"] = [identifiers]
    for section_key in (CONF_ORIGIN, "or"):
        origin = config.get(section_key)
        if isinstance(origin, dict):
            _expand_section(origin, ORIGIN_ABBREVIATIONS)
    for components_key in (CONF_COMPONENTS, "cmps", "comps"):
        components = config.get(components_key)
        if isinstance(components, dict):
            for component in components.values():
                if isinstance(component, dict):
                    _expand_device_abbreviations(component)


def _expand_discovery_config(raw_config: dict[str, Any]) -> dict[str, Any]:
    """Return *raw_config* with every (also device specific) abbreviation expanded.

    The generic abbreviations are expanded first; afterwards the device and
    origin sections, whatever short key they were written under, are expanded
    with their own table (just like the official integration expands the
    payload and then the device block).
    """
    config = cast("dict[str, Any]", expand_abbreviations(raw_config))
    _expand_device_abbreviations(config)
    return config


def _expand_section(section: dict[str, Any], abbreviations: dict[str, str]) -> None:
    """Replace the abbreviated keys of one payload section in place."""
    for short, long_key in abbreviations.items():
        if short in section:
            section.setdefault(long_key, section.pop(short))


def _identity_of(entry: Mapping[str, Any], component: str) -> ComponentKey:
    """Return the identity a ledger entry remembers for one component."""
    return (
        component,
        entry.get("node_id"),
        str(entry.get("object_id") or ""),
    )


def _discovery_hash(
    hash_key: tuple[str, str | None, str], unique_id: str | None, topic: str
) -> str:
    """Return a stable hash for one discovery payload.

    The hash identifies the *topic and component* a payload was received on (as
    the official integration does), not the values inside the payload: the same
    topic keeps the same hash across updates so an existing entity is updated
    in place, while a payload republished on a different topic gets a different
    hash and therefore a new entity.
    """
    hasher = hashlib.sha256()
    hasher.update(hash_key[0].encode())
    hasher.update(b"\x00")
    hasher.update(topic.encode())
    hasher.update(b"\x00")
    hasher.update(json.dumps(hash_key[1] or "", sort_keys=True).encode())
    hasher.update(b"\x00")
    hasher.update(json.dumps(hash_key[2] or "", sort_keys=True).encode())
    hasher.update(b"\x00")
    if unique_id:
        hasher.update(unique_id.encode())
    return hasher.hexdigest()[:16]


def _ledger_position(
    carried_positions: dict[str, str],
    old_entries: dict[str, dict[str, Any]],
    component_unique_id: str,
    cmp_id: Any,
    platform: Any,
    node_id: str | None,
    object_id: str,
    topic: str,
) -> str:
    """Return the position of an aggregate payload one component is booked under.

    The position of a component inside the payload is only an address, and the
    author of a payload is free to move a component to another address, to give
    it a unique id it did not have, or to take that id away again.  A component
    the payload carried under another identity is therefore the *same* component
    when the platform it names has not changed: it keeps the position of the
    component it grew from, so its entity is updated in place rather than
    duplicated and the payload cannot end up with one component under two
    positions.
    """
    carried = carried_positions.get(component_unique_id)
    if carried is not None:
        return carried
    grown_from = _component_grew_from(
        old_entries, str(platform), node_id, object_id, topic
    )
    return grown_from if grown_from is not None else str(cmp_id)


def _component_grew_from(
    old_entries: dict[str, dict[str, Any]],
    platform: str,
    node_id: str | None,
    object_id: str,
    topic: str,
) -> str | None:
    """Return the position of the old component a new component grew from.

    A component of the previous payload that no component of the new payload was
    booked under, that names the same platform, and that the new payload no
    longer describes under its own identity, is the component the new one
    describes with another identity: the identity of a component is what it is
    looked up by, while the position it sits at is only the address the ledger
    remembers it under.
    """
    for old_cmp_id, entry in old_entries.items():
        old_config = entry.get("config", {})
        old_platform = str(
            old_config.get(CONF_PLATFORM)
            or old_config.get(CONF_COMPONENT)
            or entry.get("component")
            or "unknown"
        )
        if old_platform != platform:
            continue
        return str(old_cmp_id)
    return None


def existing_discovery_payloads(hub: Any, platform_name: str) -> dict[str, Any]:
    """Return the discovery payloads of one hub that belong to *platform_name*.

    Keys are the discovery hash of each payload so callers can de-duplicate.
    """
    return discovery_service_existing_entities(hub, platform_name)


def discovery_service_existing_entities(hub: Any, platform_name: str) -> dict[str, Any]:
    """Return the discovery payloads of *hub* that belong to *platform_name*.

    This is the equivalent of the ``mqtt.discovery_service_existing_entities``
    helper of the official integration: a platform loaded late asks the discovery
    handler of the hub for the payloads it has already processed.
    """
    discovery = getattr(hub, "discovery", None)
    if discovery is None:
        return {}
    return {
        discovery_hash: dict(config)
        for discovery_hash, config in getattr(
            discovery, "existing_payloads", {}
        ).items()
        if config.get(CONF_COMPONENT) == platform_name
        or (config.get(CONF_DEVICE) and config.get(CONF_PLATFORM) == platform_name)
    }


def _async_register_device(hub: Any, spec: Mapping[str, Any]) -> None:
    """Register the device an automation payload names.

    The block is written with the same keyword arguments an entity uses, so a
    payload that carries both an automation and an entity ends up on one device
    registry entry either way.
    """
    from .entity import device_info_from_specifications, register_device_info

    register_device_info(hub, device_info_from_specifications(dict(spec)))
