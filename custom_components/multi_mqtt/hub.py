"""MQTT hub: owns the client, subscriptions and discovery per config entry."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Callable, Mapping
from contextlib import suppress
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import (
    CALLBACK_TYPE,
    Event,
    HomeAssistant,
    callback,
)
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.dispatcher import async_dispatcher_send

from .client import (
    MessageData,
    MqttClient,
    MqttConnectionError,
    MqttCredentialsError,
    MqttTLSLError,
    MqttUnavailableError,
)
from .const import (
    CONF_BIRTH,
    CONF_CA_CERT,
    CONF_CLIENT_CERT,
    CONF_CLIENT_ID,
    CONF_CLIENT_KEY,
    CONF_DISCOVERY,
    CONF_DISCOVERY_PREFIX,
    CONF_ENTITY_NAMESPACE,
    CONF_KEEPALIVE,
    CONF_NAME,
    CONF_PASSWORD,
    CONF_PROTOCOL,
    CONF_TLS_INSECURE,
    CONF_TLS_VERSION,
    CONF_TRANSPORT,
    CONF_USERNAME,
    CONF_WILL,
    CONF_WS_HEADERS,
    CONF_WS_PATH,
    DEFAULT_DISCOVERY_PREFIX,
    DOMAIN,
    SIGNAL_HUB_STATE_CHANGED,
)
from .discovery import MultiMqttDiscovery

_LOGGER = logging.getLogger(__name__)


class HubStatus:
    """Hold the connection status for one hub."""

    def __init__(self) -> None:
        """Initialize the status."""
        self.connected: bool = False
        self.error: str | None = None
        self.error_code: str | None = None
        self.last_connected: float | None = None
        self.connect_count: int = 0
        self.disconnect_count: int = 0
        self.reauth_required: bool = False


class ListenerEntry:
    """Hold one message listener registered by a consumer."""

    def __init__(
        self,
        id_: str,
        topic: str,
        qos: int,
        callback_: Callable[[str, bytes | None, int, bool], None],
        options: dict[str, Any] | None = None,
    ) -> None:
        """Initialize the listener."""
        self.id = id_
        self.topic = topic
        self.qos = qos
        self.callback = callback_
        self.options = options
        self.unsub: CALLBACK_TYPE | None = None


class _MergedSubscription:
    """One broker subscription shared by all consumers of the same topic.

    A broker keeps exactly one subscription per client and topic filter, so
    this object owns the single client subscription for its filter and fans
    the arriving messages out to the hub listeners; N consumers of one filter
    therefore cost one SUBSCRIBE and one dispatch loop.  Consumers asking for
    a lower QoS than the live subscription simply receive the higher QoS, the
    way a shared broker subscription always behaves.
    """

    def __init__(
        self,
        hub: MultiMqttHub,
        topic: str,
        qos: int,
        options: dict[str, Any] | None,
    ) -> None:
        """Initialize the merged subscription."""
        self.hub = hub
        self.topic = topic
        self.qos = qos
        self.options = options
        self.ref_count = 0
        self.client_sub_id: int | None = None
        self.listeners: list[ListenerEntry] = []

    def fan_out(self, msg: MessageData) -> None:
        """Hand *msg* to every live listener of this subscription."""
        listeners = list(self.listeners)
        if not listeners:
            # The last consumer unsubscribed while the message was in flight;
            # the UNSUBSCRIBE is on its way, dropping the message is correct.
            logging.getLogger(f"{DOMAIN}.hub").debug(
                "Message on %s arrived for a subscription nobody holds any more",
                self.topic,
            )
            return
        for listener in listeners:
            try:
                result = listener.callback(msg.topic, msg.payload, msg.qos, msg.retain)
            except Exception:
                logging.getLogger(f"{DOMAIN}.hub").exception(
                    "Error in hub message listener for %s", self.topic
                )
                continue
            if inspect.isawaitable(result):
                self.hub.hass.async_create_task(result)


class MultiMqttHub:
    """Manage one broker connection and its consumers."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        data: Mapping[str, Any],
        options: Mapping[str, Any] | None = None,
    ) -> None:
        """Initialize the hub from the data and options of one config entry."""
        self.hass = hass
        self.entry = entry
        self.hub_id: str = entry.entry_id
        self.data: dict[str, Any] = dict(data)
        self.options: dict[str, Any] = dict(options or {})
        self.config: dict[str, Any] = {**self.data, **self.options}
        self.name: str = self.config.get(CONF_NAME) or entry.title or self.hub_id[:8]
        self.logger = logging.getLogger(f"{DOMAIN}.{self.hub_id}")
        self.status = HubStatus()
        self.client = MqttClient(hass, self.config, hub_id=self.hub_id)
        self.client.add_status_listener(self._on_client_status)
        self.discovery: MultiMqttDiscovery | None = None
        self._listeners: dict[str, ListenerEntry] = {}
        self._merged: dict[str, _MergedSubscription] = {}
        self._listener_seq = 0
        self._status_listeners: list[Callable[[], None]] = []
        self._cleanups: list[CALLBACK_TYPE] = []
        self._tag_scanners: dict[str, Any] = {}
        self._device_triggers: dict[str, Any] = {}
        self._unsub_stop: CALLBACK_TYPE | None = None
        self._closed = False
        # Set when the setup of the entry aborted (refused credentials or
        # certificate): the hub then holds no thread and stays in the hub store
        # so the UI, the diagnostics entity and the reauth flow have something
        # to report (see :func:'_unregister_hub' in ``__init__``).
        self._setup_aborted = False
        self._platforms_ready = asyncio.Event()
        self._platform_forward_task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------------
    # tag scanners and device triggers (registered by .tag / .device_trigger)
    # ------------------------------------------------------------------
    @property
    def tag_scanners(self) -> Mapping[str, Any]:
        """Return the tag scanners registered on this hub, keyed by topic."""
        return self._tag_scanners

    @property
    def device_triggers(self) -> Mapping[str, Any]:
        """Return the device triggers registered on this hub, keyed by id."""
        return self._device_triggers

    def async_add_tag_scanner(self, topic: str, scanner: Any) -> CALLBACK_TYPE:
        """Register a tag scanner for *topic*; the last registration wins."""
        self._tag_scanners[topic] = scanner

        @callback
        def _async_remove() -> None:
            if self._tag_scanners.get(topic) is scanner:
                self._tag_scanners.pop(topic, None)

        return _async_remove

    def async_add_device_trigger(self, trigger_id: str, trigger: Any) -> CALLBACK_TYPE:
        """Register a device trigger under *trigger_id*."""
        self._device_triggers[trigger_id] = trigger

        @callback
        def _async_remove() -> None:
            if self._device_triggers.get(trigger_id) is trigger:
                self._device_triggers.pop(trigger_id, None)

        return _async_remove

    # ------------------------------------------------------------------
    @property
    def connected(self) -> bool:
        """Return True when the broker connection is up."""
        return self.client.connected

    @property
    def discovery_enabled(self) -> bool:
        """Return True when discovery is enabled for this hub."""
        return bool(self.config.get(CONF_DISCOVERY, True))

    @property
    def discovery_prefix(self) -> str:
        """Return the discovery prefix of this hub."""
        return str(self.config.get(CONF_DISCOVERY_PREFIX, DEFAULT_DISCOVERY_PREFIX))

    @property
    def closed(self) -> bool:
        """Return True once the hub has been torn down.

        Entities read this to avoid unsubscriptions the hub already performed as
        part of its teardown.
        """
        return self._closed

    @property
    def subscriptions(self) -> list[dict[str, Any]]:
        """Return the subscriptions currently running on the broker connection."""
        subscriptions = getattr(self.client, "subscriptions", None) or {}
        try:
            values = list(subscriptions.values())
        except AttributeError:  # pragma: no cover - defensive
            return []
        result: list[dict[str, Any]] = []
        for subscription in values:
            topic = getattr(subscription, "topic", None)
            if topic is None and isinstance(subscription, dict):
                topic = subscription.get("topic")
            if topic is None:
                continue
            result.append(
                {
                    "topic": str(topic),
                    "qos": int(
                        getattr(
                            subscription,
                            "qos",
                            subscription.get("qos", 0)
                            if isinstance(subscription, dict)
                            else 0,
                        )
                        or 0
                    ),
                }
            )
        return result

    @property
    def entity_namespace(self) -> str | None:
        """Return the optional entity name namespace of this hub.

        When the user enabled a namespace for this hub, every entity created
        through discovery or YAML that does not carry an explicit ``name`` gets
        ``<hub name> <entity name>`` instead of the bare entity name, so two
        brokers advertising the same device do not collide in the UI.
        """
        namespace = self.config.get(CONF_ENTITY_NAMESPACE)
        if namespace is False or namespace == "":
            return None
        if namespace is None or namespace is True:
            # Default: every hub namespaces its entities with its own name so
            # two brokers advertising the same device do not collide.  The raw
            # name is kept (Home Assistant slugs it for the entity id) so the
            # friendly name stays readable.
            return self.name or None
        return str(namespace) or None

    def namespaced_unique_id(self, unique_id: str) -> str:
        """Namespace an entity unique id with the hub id.

        ``unique_id`` is the entity's own (unnamespaced) unique id; when it
        already carries the hub prefix it is returned unchanged so callers may
        apply this helper more than once.
        """
        prefix = f"{self.hub_id}_"
        if unique_id.startswith(prefix):
            return unique_id
        return f"{prefix}{unique_id}"

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    def async_setup_aborted(self) -> bool:
        """Return True when the setup of the entry aborted for this hub.

        A hub whose setup aborted is not registered as the runtime data of the
        entry and the entity platforms of the entry never load, so a consumer
        that asks this hub for a subscription has to be refused instead of being
        remembered forever, and the hub itself may not create entities.
        """
        return self._setup_aborted

    @callback
    def async_setup_was_aborted(self) -> None:
        """Remember that the setup of the entry of this hub aborted.

        ``_async_abort_entries_setup`` of Home Assistant runs the on-unload
        callbacks of an entry whose setup raised a ``ConfigEntryError`` and
        clears the runtime data of that entry afterwards.  From that moment
        on the hub is the only copy of the status left, it owns no thread and
        no socket, and a teardown of it must not reach for a client that
        never came up.
        """
        self._setup_aborted = True
        self._closed = True

    async def async_setup(self) -> None:
        """Connect the client and start discovery.

        A broker that refuses the credentials or the certificate raises here and
        aborts the setup of the entry; every other connection error leaves the
        entry loaded, because the client keeps retrying on its own and the hub
        reports its state through the diagnostics entity.  Discovery starts
        before the connect attempt so that the retained discovery messages of a
        broker answer the subscribe of the engine itself.
        """
        self._start_discovery()
        try:
            await self.client.async_connect()
        except (MqttCredentialsError, MqttTLSLError):
            self._setup_aborted = True
            raise
        except MqttConnectionError as err:
            # The client owns the retrying: an attempt that could not be
            # made at all has handed its answer to the loop by now, so the
            # status the UI, the diagnostics entity and the reauth flow read
            # describes the attempt that just ended rather than the state of
            # an attempt that is still under way.
            await self.client.async_wait_for_attempt()
            _LOGGER.debug("Hub %s connects later: %s", self.name, err)

    def _start_discovery(self) -> None:
        """Create and start the discovery engine of this hub (idempotent)."""
        if self.discovery_enabled and self.discovery is None:
            self.discovery = MultiMqttDiscovery(self.hass, self)
            self.discovery.async_start()

    async def async_wait_for_platforms(self) -> None:
        """Wait until the entity platforms of this hub are set up.

        The setup of the entry may not report success while the platforms are
        still loading: a caller that reloads or unloads the entry right after
        setup would otherwise race the forward, and a UI that waits for the entry
        would see a hub without any of its entities.
        """
        await self._platforms_ready.wait()

    @property
    def platforms_ready(self) -> bool:
        """Return True once the entity platforms of this hub are set up."""
        return self._platforms_ready.is_set()

    def async_start_platform_forwarding(self) -> None:
        """Forward the entry to the entity platforms (called by ``async_setup_entry``).

        The forward may not be awaited from inside ``async_setup_entry``: the
        config entry is not LOADED yet while its setup runs and Home Assistant
        refuses a forward for anything but a loaded entry, so the setup of the
        entry returns first and the forward runs as its own task.  Until that
        task has finished, discovery payloads are parked by the discovery engine
        (the platforms have not registered their signal handlers yet) and the
        YAML entities are parked by :mod:`.yaml`; both are replayed by
        :meth:`async_replay_parked_payloads` once every platform is set up.
        """
        if self._platform_forward_task is None:
            self._platform_forward_task = self.hass.async_create_task(
                self._async_forward_platforms(), eager_start=False
            )

    async def _async_forward_platforms(self) -> None:
        """Forward the entry to all entity platforms and replay what waited."""
        from . import PLATFORMS

        await self.hass.config_entries.async_forward_entry_setups(self.entry, PLATFORMS)
        # Tag scanners are not entities, so they are set up here once every
        # entity platform exists; the discovery payloads they missed are replayed
        # by the module itself out of the ledger of the engine.
        await self.async_setup_extra_platforms()
        await self.async_process_pending_yaml_entities()
        self._platforms_ready.set()
        if self.discovery is not None:
            await self.discovery.async_replay_pending()

    async def async_publish_offline_birth(self) -> None:
        """Publish the offline birth message while still connected."""
        await self.client.async_publish_offline_birth_now()

    async def async_update_options(self, entry: ConfigEntry) -> None:
        """Apply the (new) options of *entry* to the live hub.

        Connection relevant options (TLS, keepalive, transport, client id)
        reconnect the client; birth/will changes are pushed into the client
        configuration; discovery changes (re)start the discovery handler.  The
        method is a no-op when nothing changed, so the update listener can call
        it on every options write.
        """
        new_data = dict(entry.data)
        new_options = dict(entry.options or {})
        new_config = {**new_data, **new_options}
        old_prefix = self.discovery_prefix
        old_discovery = self.discovery_enabled
        old_connect_keys = {
            key: self.config.get(key)
            for key in (
                "host",
                "port",
                CONF_KEEPALIVE,
                CONF_USERNAME,
                CONF_PASSWORD,
                CONF_CLIENT_ID,
                CONF_PROTOCOL,
                CONF_TRANSPORT,
                CONF_WS_PATH,
                CONF_WS_HEADERS,
                CONF_TLS_INSECURE,
                CONF_TLS_VERSION,
                CONF_CA_CERT,
                CONF_CLIENT_CERT,
                CONF_CLIENT_KEY,
            )
        }
        new_connect_keys = {key: new_config.get(key) for key in old_connect_keys}
        birth_will_changed = self.config.get(CONF_BIRTH) != new_config.get(
            CONF_BIRTH
        ) or self.config.get(CONF_WILL) != new_config.get(CONF_WILL)
        self.data = new_data
        self.options = new_options
        self.config = new_config
        name = new_config.get(CONF_NAME) or entry.title or self.hub_id[:8]
        if isinstance(name, str) and name:
            self.name = name
        if old_connect_keys != new_connect_keys or birth_will_changed:
            await self.client.async_update_config(new_config, new_options)
        await self._async_update_discovery(old_discovery, old_prefix)

    async def _async_update_discovery(
        self, old_discovery: bool, old_prefix: str
    ) -> None:
        """(Re)start or stop the discovery handler after an options change."""
        if old_discovery and not self.discovery_enabled:
            await self.async_stop_discovery()
        elif not old_discovery and self.discovery_enabled:
            self.discovery = MultiMqttDiscovery(self.hass, self)
            self.discovery.async_start()
        elif self.discovery_enabled and old_prefix != self.discovery_prefix:
            await self.async_stop_discovery()
            self.discovery = MultiMqttDiscovery(self.hass, self)
            self.discovery.async_start()

    async def async_reload(self) -> None:
        """Reconnect and run discovery again."""
        await self.async_cleanup()
        await self.async_setup()
        # The hub was connected before the reload, so the connect listener does
        # not fire again and discovery has to be (re)started explicitly.
        if self.discovery_enabled and self.discovery is not None:
            self.discovery.async_start()

    async def async_cleanup(self) -> None:
        """Disconnect, stop discovery and drop all listeners."""
        await self._async_teardown()

    async def _async_teardown(self) -> None:
        """Disconnect and forget every subscription and listener of this hub.

        Teardown is idempotent: a hub that already went through it (for example
        after an unload) does not run it again, so a cleanup scheduled
        afterwards (the unsubscribe of a shared broker subscription handed to
        ``entry.async_on_unload``) cannot trigger a second disconnect nor a
        second removal of listeners Home Assistant has already dropped.
        """
        if self._closed:
            return
        self._closed = True
        await self.async_publish_offline_birth()
        await self.async_stop_discovery()
        for listener_id in list(self._listeners):
            await self.async_remove_listener(listener_id)
        await self.client.async_disconnect()

    async def async_unload(self) -> None:
        """Fully tear the hub down (config entry unload)."""
        from . import tag

        tag.async_unload_hub(self.hass, self)
        for unsub in self._cleanups:
            result = unsub()
            if inspect.isawaitable(result):
                await result
        self._cleanups.clear()
        if self._unsub_stop is not None:
            self._unsub_stop()
            self._unsub_stop = None
        await self._async_teardown()
        self._tag_scanners.clear()
        self._device_triggers.clear()
        self._status_listeners.clear()

    def async_add_cleanup(self, unsub: CALLBACK_TYPE) -> None:
        """Register *unsub* to run when the hub is unloaded."""
        if self._closed:
            # The hub is torn down already: honour the registration right away
            # so the caller never leaves a dangling listener behind.
            result = unsub()
            if inspect.isawaitable(result):
                self.hass.async_create_task(result)
            return
        self._cleanups.append(unsub)

    def async_attach_listeners(self) -> None:
        """Attach the registry listeners of this hub (currently none required).

        The entity/device registries do not need listeners for the hub to work;
        the hook exists so future additions (for example cleanup of orphaned
        devices) have one obvious place.
        """
        return

    def async_register_ha_stop_listener(self) -> CALLBACK_TYPE:
        """Publish the offline birth message when Home Assistant stops."""
        listener: list[CALLBACK_TYPE] = []

        async def _async_stop(_event: Event) -> None:
            # Home Assistant removes a one time listener before it fires; when
            # the hub now shuts the client down, a later unload must not ask for
            # the removal of the listener that is gone already, because the
            # registry logs a failed removal as an error.
            listener.clear()
            await self.async_shutdown()

        listener.append(
            self.hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, _async_stop)
        )

        def _unsubscribe() -> None:
            if listener:
                listener.pop()()

        self._unsub_stop = _unsubscribe
        return _unsubscribe

    def async_can_remove_device(self, device_entry: dr.DeviceEntry) -> bool:
        """Return True when *device_entry* has no entities owned by this hub."""
        from homeassistant.helpers import entity_registry as er

        registry = er.async_get(self.hass)
        for entity_entry in er.async_entries_for_device(
            registry, device_entry.id, include_disabled_entities=True
        ):
            if entity_entry.config_entry_id == self.hub_id:
                return False
        return True

    async def async_setup_extra_platforms(self) -> None:
        """Set up the non entity platforms of this hub (tag scanners)."""
        from . import tag

        await tag.async_setup_hub(self.hass, self)

    async def async_process_pending_yaml_entities(self) -> None:
        """Load the YAML blocks that were parked before this hub existed."""
        from . import yaml as mm_yaml

        mm_yaml.async_inject_pending(self.hass, self)
        platforms = mm_yaml.platform_configs_by_hub(self.hass, self)
        await mm_yaml.async_load_platform_sections(self.hass, self, platforms)

    async def async_shutdown(self) -> None:
        """Disconnect when Home Assistant shuts down (entities stay)."""
        await self.client.async_publish_offline_birth_now()
        await self.client.async_disconnect()
        await self.async_stop_discovery()

    async def async_stop_discovery(self) -> None:
        """Stop discovery without disconnecting."""
        if self.discovery is not None:
            await self.discovery.async_stop()
            self.discovery = None

    # ------------------------------------------------------------------
    # publishing / subscribing
    # ------------------------------------------------------------------
    async def async_publish(
        self,
        topic: str,
        payload: str | bytes | None = None,
        qos: int = 0,
        retain: bool = False,
        encoding: str | None = "utf-8",
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Publish a message on this hub."""
        await self.client.async_publish(
            topic,
            payload=payload,
            qos=qos,
            retain=retain,
            encoding=encoding,
            properties=properties,
        )

    async def async_subscribe(
        self,
        topic: str,
        callback_: Callable[[str, bytes | None, int, bool], None],
        qos: int = 0,
        options: dict[str, Any] | None = None,
    ) -> CALLBACK_TYPE:
        """Subscribe on this hub, return an unsubscribe callable.

        Consumers that ask for the same topic (and the same QoS/subscription
        options) share one broker subscription; the messages are fanned out by
        :class:`_MergedSubscription`.
        """
        self._listener_seq += 1
        listener = ListenerEntry(
            f"{self.hub_id}_{self._listener_seq}", topic, qos, callback_, options
        )
        self._listeners[listener.id] = listener
        try:
            merged = await self._async_retain_subscription(topic, qos, options)
        except Exception:
            # A subscription that never came into being must not stay behind
            # as a listener no consumer can release, and a merged bookkeeping
            # entry whose SUBSCRIBE was refused must not pretend the filter is
            # on the wire for the next consumer of the same topic.
            self._listeners.pop(listener.id, None)
            merged = self._merged.get(topic)
            if merged is not None and not merged.listeners and merged.ref_count <= 0:
                self._merged.pop(topic, None)
            raise
        merged.listeners.append(listener)

        async def _async_remove() -> None:
            await self.async_remove_listener(listener.id)

        return _async_remove

    async def _async_retain_subscription(
        self, topic: str, qos: int, options: dict[str, Any] | None
    ) -> _MergedSubscription:
        """Return the merged subscription for *topic*, creating it when needed."""
        merged = self._merged.get(topic)
        if merged is None:
            merged = _MergedSubscription(self, topic, qos, options)
            merged.ref_count = 1
            merged.client_sub_id = await self.client.async_subscribe(
                topic, merged.fan_out, qos=qos, options=options
            )
            self._merged[topic] = merged
            return merged
        if qos > merged.qos:
            # A consumer needs a stronger delivery guarantee than the shared
            # subscription currently provides: raise it in place.  Re-sending
            # the SUBSCRIBE atomically replaces the subscription on the broker,
            # so no UNSUBSCRIBE/SUBSCRIBE round-trip (and no message gap) is
            # needed and the other consumers keep working untouched.
            merged.qos = qos
            await self.client.async_resubscribe(topic, qos, options)
            merged.options = options
        merged.ref_count += 1
        return merged

    async def async_release_topic(
        self,
        topic: str,
        callback_: Callable[[str, bytes | None, int, bool], None],
    ) -> None:
        """Unsubscribe *callback_* from *topic* (the counterpart of a subscribe).

        Listeners are matched by topic and by the callable a consumer passed to
        :meth:`async_subscribe`, including the bound methods that entity classes
        use, so a consumer can release a subscription it holds no handle for.
        When several listeners share the callback the first one is released,
        mirroring the way a broker removes one subscription per UNSUBSCRIBE.
        """
        for listener_id, listener in list(self._listeners.items()):
            if listener.topic != topic:
                continue
            if listener.callback is callback_:
                await self.async_remove_listener(listener_id)
                return
            candidate = getattr(listener.callback, "__func__", None)
            bound = getattr(callback_, "__func__", None)
            same_self = getattr(listener.callback, "__self__", None) is getattr(
                callback_, "__self__", None
            )
            if candidate is not None and candidate is bound and same_self:
                await self.async_remove_listener(listener_id)
                return

    async def async_remove_listener(self, listener_id: str) -> None:
        """Remove one listener and, when it was the last one, the subscription."""
        listener = self._listeners.pop(listener_id, None)
        if listener is None:
            return
        merged = self._merged.get(listener.topic)
        if merged is None:
            return
        with suppress(ValueError):
            merged.listeners.remove(listener)
        merged.ref_count -= 1
        if merged.ref_count <= 0:
            self._merged.pop(listener.topic, None)
            if merged.client_sub_id is not None:
                # Awaiting the removal keeps the teardown deterministic: no
                # client task may outlive the unload of the hub.
                await self.client.async_unsubscribe_id(merged.client_sub_id)
                merged.client_sub_id = None

    # ------------------------------------------------------------------
    # status
    # ------------------------------------------------------------------
    def add_status_listener(self, callback_: Callable[[], None]) -> CALLBACK_TYPE:
        """Add a listener called when the hub status changes."""
        self._status_listeners.append(callback_)

        def _remove() -> None:
            if callback_ in self._status_listeners:
                self._status_listeners.remove(callback_)

        return _remove

    def _on_client_status(
        self, connected: bool, error: MqttConnectionError | None
    ) -> None:
        """Handle a status change from the client."""
        self.status.connected = connected
        if connected:
            self.status.error = None
            self.status.error_code = None
            self.status.last_connected = self.hass.loop.time()
            self.status.connect_count += 1
        else:
            self.status.disconnect_count += 1
            self.status.error = str(error) if error is not None else None
            self.status.error_code = error.error_code if error is not None else None
        for listener in list(self._status_listeners):
            try:
                listener()
            except Exception:
                self.logger.exception("Error in hub status listener")
        if (
            self.status.connected
            and not connected
            and error is not None
            and isinstance(error, MqttCredentialsError)
        ):
            # The broker refused us after a successful connect; credentials are
            # the most common reason, so the entry is marked for re-auth.
            self.status.reauth_required = True
        if connected and self.discovery_enabled and self.discovery is None:
            # The first connect may have happened before discovery was started.
            self.discovery = MultiMqttDiscovery(self.hass, self)
            self.discovery.async_start()
        async_dispatcher_send(
            self.hass, SIGNAL_HUB_STATE_CHANGED.format(hub_id=self.hub_id)
        )

    @property
    def reauth_required(self) -> bool:
        """Return True when the broker refused the configured credentials.

        Home Assistant marks the entry of such a hub for re-authentication; the
        flag is derived from the status so the UI, the diagnostics entity and the
        tests all read one and the same answer.
        """
        return self.status.error_code == "auth" or self.status.reauth_required

    @property
    def status_data(self) -> dict[str, Any]:
        """Return the status as a JSON friendly dict.

        The connection is mirrored from the client instead of the bookkeeping
        copy: the client owns the truth, and a status listener that a test
        double or a lost callback never fed must not report a connected hub as
        disconnected (or the other way around).
        """
        self.status.connected = self.client.connected
        return {
            "hub_id": self.hub_id,
            "name": self.name,
            "connected": self.status.connected,
            "error": self.status.error,
            "error_code": self.status.error_code,
            "reauth_required": self.reauth_required,
            "connect_count": self.status.connect_count,
            "disconnect_count": self.status.disconnect_count,
            "subscriptions": self.client.subscription_count,
            "messages_received": self.client.messages_received,
            "messages_sent": self.client.messages_sent,
        }


def get_hub(hass: HomeAssistant, entry: ConfigEntry) -> MultiMqttHub:
    """Return the hub stored on *entry*."""
    hub = getattr(entry, "runtime_data", None)
    if not isinstance(hub, MultiMqttHub):
        raise MqttUnavailableError("The MQTT hub is not set up")
    return hub
