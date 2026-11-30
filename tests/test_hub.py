"""Test the fake client wiring and the hub lifecycle."""

from __future__ import annotations

from typing import Any

from custom_components.multi_mqtt.const import DOMAIN
from custom_components.multi_mqtt.hub import MultiMqttHub
from tests.conftest import FakeClient


async def test_hub_setup_connects_and_starts_discovery(
    hass: Any, hub: MultiMqttHub, fake_client_cls: type[FakeClient]
) -> None:
    """A hub connects once and subscribes to the discovery prefix."""
    client = fake_client_cls.created[0]
    assert client.connect_calls == 1
    assert hub.discovery is not None
    assert f"{hub.discovery_prefix}/#" in client.subscription_topics


async def test_hub_publish_passthrough(
    hass: Any, hub: MultiMqttHub, fake_client_cls: type[FakeClient]
) -> None:
    """Hub publishing reaches the client."""
    await hub.async_publish("a/b", "hello", qos=1, retain=True)
    client = fake_client_cls.created[0]
    assert client.published[0]["topic"] == "a/b"
    assert client.published[0]["payload"] == "hello"
    assert client.published[0]["qos"] == 1
    assert client.published[0]["retain"] is True


async def test_hub_merged_subscriptions(
    hass: Any, hub: MultiMqttHub, fake_client_cls: type[FakeClient]
) -> None:
    """Two listeners on one topic share one broker subscription."""
    received: list[str] = []
    await hub.async_subscribe("x/y", lambda topic, *_args: received.append(topic))
    await hub.async_subscribe(
        "x/y", lambda topic, *_args: received.append(topic.upper())
    )
    client = fake_client_cls.created[0]
    subs = [s for s in client.subscriptions.values() if s["topic"] == "x/y"]
    assert len(subs) == 1
    client.inject("x/y", "data")
    await hass.async_block_till_done()
    assert received == ["x/y", "X/Y"]


async def test_hub_unload_cleans_up(
    hass: Any, hub: MultiMqttHub, fake_client_cls: type[FakeClient]
) -> None:
    """Unloading a hub disconnects and leaves no subscriptions."""
    entry = hub.entry
    client = fake_client_cls.created[0]
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
    assert client.disconnect_calls >= 1
    assert client.subscriptions == {}
    assert DOMAIN + ".hubs" not in hass.data or all(
        not isinstance(v, MultiMqttHub) for v in hass.data[DOMAIN + ".hubs"].values()
    )
