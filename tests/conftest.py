"""Shared fixtures for the multi_mqtt test suite (no network needed)."""

from __future__ import annotations

import asyncio
import socket as _socket
from collections.abc import Callable, Generator
from typing import Any, ClassVar
from unittest.mock import patch

import pytest
from pytest_socket import _true_socket

from custom_components.multi_mqtt.client import MessageData
from custom_components.multi_mqtt.const import DOMAIN
from custom_components.multi_mqtt.hub import MultiMqttHub


def pytest_runtest_setup() -> None:
    """Neutralise the socket guard installed by the HA/pytest-socket harness.

    Home Assistant always binds a loopback server, and
    pytest-homeassistant-custom-component replaces ``socket.socket`` with
    a guard during test setup.  The suite runs against a local Mosquitto on
    the loopback interface (and, when explicitly enabled, against the EMQX
    public test broker), so every host is allowed; the guard is replaced by
    the plain socket factory and the per-test ``disable_socket`` teardown
    of pytest-socket is skipped by deselecting its hook (see the
    ``--force-enable-socket`` option passed from pytest.ini).

    Network I/O stays allowed for the whole session (this is a test
    harness for a network integration); the ``disable_socket`` teardown
    of pytest-socket is prevented from re-installing the guard by the
    ``socketfix_pytest_plugin`` module loaded from pytest.ini.

    The same plugin replaces the event-loop policy factories so the
    Windows *selector* policy is used: the proactor loop delivers socket
    data only to awaiters, and the low-water callback of a writer created
    in an executor thread never fires on it.  The config flow awaits such
    a writer (``aiohappyeyeballs``), so under the proactor loop the
    CONNECT packet is never handed to the kernel and every connection
    times out.  ``asyncio.set_event_loop_policy`` is therefore patched to
    install the selector policy for the whole suite.
    """
    _socket.socket = _true_socket


from .broker import broker_info  # noqa: F401  (session fixture: local Mosquitto)

HUB_DATA: dict[str, Any] = {
    "host": "broker.example.com",
    "port": 1883,
    "client_id": "ha-test-client",
    "protocol": "3.1.1",
    "transport": "tcp",
    "keepalive": 60,
    "name": "Test Hub",
}
HUB_OPTIONS: dict[str, Any] = {
    "discovery": True,
    "discovery_prefix": "homeassistant",
}


class FakeClient:
    """In-memory stand-in for :class:`MqttClient` used by every test.

    The real client hands message callbacks ``bytes`` payloads (paho always
    delivers the wire payload as bytes), so :meth:`inject` coerces str
    payloads the same way.
    """

    created: ClassVar[list[FakeClient]] = []

    def __init__(self, hass: Any, config: dict[str, Any], *, hub_id: str = "") -> None:
        """Initialise the fake client."""
        self.hass = hass
        self.config = dict(config)
        self.hub_id = hub_id
        self.connected = True
        self.published: list[dict[str, Any]] = []
        self.subscriptions: dict[int, dict[str, Any]] = {}
        self.status_listeners: list[Callable[[bool, Any], None]] = []
        self._sub_seq = 0
        self.messages_received = 0
        self.messages_sent = 0
        self.connect_calls = 0
        self.disconnect_calls = 0
        self.update_calls: list[dict[str, Any]] = []

    async def async_connect(self) -> None:
        """Pretend to connect."""
        self.connect_calls += 1
        self.connected = True

    async def async_disconnect(self) -> None:
        """Pretend to disconnect."""
        self.disconnect_calls += 1
        self.connected = False

    async def async_publish(
        self,
        topic: str,
        payload: Any = None,
        qos: int = 0,
        retain: bool = False,
        encoding: str | None = "utf-8",
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Record a published message."""
        if not self.connected:
            raise AssertionError("publish while disconnected")
        self.published.append(
            {
                "topic": topic,
                "payload": payload,
                "qos": qos,
                "retain": retain,
                "encoding": encoding,
                "properties": properties,
            }
        )
        self.messages_sent += 1

    async def async_publish_offline_birth_now(self) -> None:
        """No-op for the offline birth message."""

    async def async_update_config(
        self, config: dict[str, Any], options: dict[str, Any] | None = None
    ) -> None:
        """Record a config update (options flow)."""
        self.update_calls.append(
            {"config": dict(config), "options": dict(options or {})}
        )
        self.config.update(config)
        self.config.update(options or {})

    def add_status_listener(self, callback_: Callable[[bool, Any], None]) -> Any:
        """Register a status listener."""
        self.status_listeners.append(callback_)
        return lambda: self.status_listeners.remove(callback_)

    async def async_subscribe(
        self,
        topic: str,
        callback_: Callable[[MessageData], None],
        qos: int = 0,
        options: dict[str, Any] | None = None,
        loop_delivery: bool = False,
    ) -> int:
        # The fake has no network thread: *loop_delivery* is accepted and
        # ignored; :meth:`inject` always delivers on the running loop.
        """Register a subscription and return the id of the subscription."""
        self._sub_seq += 1
        sub_id = self._sub_seq
        self.subscriptions[sub_id] = {
            "topic": topic,
            "callback": callback_,
            "qos": qos,
            "options": options,
            "loop_delivery": loop_delivery,
        }

        return sub_id

    async def async_ack(self, packet: Any, __timeout: float = 5.0) -> int:
        """Mirror the real client: SUBACK/PUBACK/PUBREC completes at once."""
        await asyncio.sleep(0)
        return getattr(packet, "mid", 0) or 0

    async def async_roundtrip(
        self,
        topic: str,
        payload: Any = None,
        qos: int = 0,
        retain: bool = False,
        properties: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Record a roundtrip publish and return a fake mid/properties."""
        await self.async_publish(
            topic, payload=payload, qos=qos, retain=retain, properties=properties
        )
        self._sub_seq += 1
        return self._sub_seq, {}

    async def async_unsubscribe_id(self, sub_id: int) -> None:
        """Forget the subscription with *sub_id*."""
        self.subscriptions.pop(sub_id, None)

    async def async_resubscribe(
        self,
        topic: str,
        qos: int,
        options: dict[str, Any] | None = None,
    ) -> None:
        """Raise the recorded QoS of every subscription for *topic*."""
        for subscription in self.subscriptions.values():
            if subscription["topic"] == topic:
                subscription["qos"] = qos
                subscription["options"] = options

    # --- helpers used by tests -------------------------------------------
    def inject(
        self,
        topic: str,
        payload: str | bytes | None = None,
        *,
        qos: int = 0,
        retain: bool = False,
    ) -> None:
        """Deliver *payload* to every callback subscribed to *topic*."""
        if isinstance(payload, str):
            payload = payload.encode()
        data = MessageData(topic, payload, qos, retain)
        self.messages_received += 1
        for sub in list(self.subscriptions.values()):
            if topic_matches(str(sub["topic"]), topic):
                sub["callback"](data)

    def set_connected(self, connected: bool, error: Any = None) -> None:
        """Flip the connection state and notify listeners."""
        self.connected = connected
        for listener in list(self.status_listeners):
            listener(connected, error)

    @property
    def subscription_count(self) -> int:
        """Return the number of live subscriptions."""
        return len(self.subscriptions)

    @property
    def subscription_topics(self) -> list[str]:
        """Return the topics of all live subscriptions."""
        return sorted(str(sub["topic"]) for sub in self.subscriptions.values())


def topic_matches(filter_: str, topic: str) -> bool:
    """Return True when *topic* matches the (possibly wildcard) *filter_*."""
    f_parts = filter_.split("/")
    t_parts = topic.split("/")
    for index, part in enumerate(f_parts):
        if part == "#":
            return True
        if index >= len(t_parts):
            return False
        if part == "+":
            continue
        if part != t_parts[index]:
            return False
    return len(f_parts) == len(t_parts)


def published_payloads(client: FakeClient, topic: str) -> list[Any]:
    """Return the payloads published to *topic* (in order)."""
    return [m["payload"] for m in client.published if m["topic"] == topic]


@pytest.fixture
def fake_client_cls() -> Generator[type[FakeClient], None, None]:
    """Patch ``MqttClient`` in the hub with :class:`FakeClient`."""
    created: ClassVar[list[FakeClient]] = []

    def _factory(hass: Any, config: dict[str, Any], *, hub_id: str = "") -> FakeClient:
        client = FakeClient(hass, config, hub_id=hub_id)
        created.append(client)
        return client

    FakeClient.created = created
    with patch("custom_components.multi_mqtt.hub.MqttClient", side_effect=_factory):
        yield FakeClient


async def async_make_hub(
    hass: Any,
    *,
    title: str = "Test Hub",
    data: dict[str, Any] | None = None,
    options: dict[str, Any] | None = None,
) -> MultiMqttHub:
    """Create and set up a hub backed by :class:`FakeClient`."""
    from pytest_homeassistant_custom_component.common import MockConfigEntry

    entry = MockConfigEntry(
        domain=DOMAIN,
        data={**HUB_DATA, **(data or {})} if data else dict(HUB_DATA),
        options=dict(options or HUB_OPTIONS),
        title=title,
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    hub_obj = entry.runtime_data
    assert isinstance(hub_obj, MultiMqttHub)
    return hub_obj


@pytest.fixture
async def hub(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> Generator[MultiMqttHub, None, None]:
    """Return a set up hub backed by a fake client."""
    return await async_make_hub(hass)
