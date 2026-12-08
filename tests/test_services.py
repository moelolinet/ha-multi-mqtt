"""Tests for the services, diagnostics, WebSocket API, flows and YAML config."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, patch

import pytest
import voluptuous as vol
from homeassistant.components import websocket_api
from homeassistant.config_entries import SOURCE_REAUTH, SOURCE_USER
from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN
from homeassistant.core import Context, HomeAssistant, ServiceCall
from homeassistant.exceptions import (
    HomeAssistantError,
    ServiceValidationError,
    Unauthorized,
)
from homeassistant.helpers import entity_registry as er
from homeassistant.setup import async_setup_component
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.multi_mqtt import client as client_module
from custom_components.multi_mqtt.const import DOMAIN, HUB_TARGET_ALL
from custom_components.multi_mqtt.diagnostics import (
    async_get_config_entry_diagnostics,
)
from custom_components.multi_mqtt.hub import MultiMqttHub
from custom_components.multi_mqtt.services import async_get_hubs
from custom_components.multi_mqtt.websocket_api import async_register_websocket_api
from tests.conftest import HUB_DATA, HUB_OPTIONS, FakeClient, async_make_hub

pytestmark = pytest.mark.asyncio


async def _call(
    hass: HomeAssistant,
    service: str,
    data: Mapping[str, Any],
    *,
    response: bool = False,
) -> Any:
    """Call one registered service the way Home Assistant core does.

    ``hass.services.async_call`` validates the raw data with the registered
    schema, translates schema violations into
    :class:`~homeassistant.exceptions.ServiceValidationError` and finally
    awaits the handler with a :class:`ServiceCall`.  This helper mirrors that
    flow exactly (including the ``vol.Invalid`` for a key that is not part of
    the schema at all), so the tests exercise the production defaults,
    coercion and validators without the extra indirection of the bus.
    """
    handler = hass.services._services[DOMAIN][service]
    try:
        if handler.schema is not None:
            validated: dict[str, Any] = handler.schema(dict(data))
        else:
            validated = dict(data)
    except vol.Invalid as err:
        raise ServiceValidationError(str(err)) from err
    call = ServiceCall(
        hass, DOMAIN, service, validated, Context(), return_response=response
    )
    return await handler.job.target(hass, call)


def _client_of(hub: MultiMqttHub) -> FakeClient:
    """Return the fake client behind *hub*."""
    return hub.client  # type: ignore[no-any-return]


def _published(client: FakeClient, topic: str) -> list[dict[str, Any]]:
    """Return every publish record of *client* for *topic*."""
    return [entry for entry in client.published if entry["topic"] == topic]


async def _two_hubs(hass: HomeAssistant) -> dict[str, MultiMqttHub]:
    """Return two hubs with distinguishable names."""
    return {
        "one": await async_make_hub(
            hass, title="One", data={**HUB_DATA, "name": "One"}
        ),
        "two": await async_make_hub(
            hass, title="Two", data={**HUB_DATA, "name": "Two"}
        ),
    }


async def _run_ws(
    hass: HomeAssistant, connection: Any, command: str, **message: Any
) -> list[dict[str, Any]]:
    """Run one registered WebSocket command and return the frames sent so far."""
    handler, schema = hass.data[websocket_api.DOMAIN][command]
    payload = schema({**message, "type": command})
    result = handler(hass, connection, payload)
    if result is not None:
        await result
    await hass.async_block_till_done()
    return _frames(connection)


def _frames(connection: Any) -> list[dict[str, Any]]:
    """Return every frame the connection has been asked to send."""
    return cast("list[dict[str, Any]]", connection.frames)


class _FakeConnection:
    """Minimal stand-in for a WebSocket connection that records every frame.

    A plain object (not a ``MagicMock``) so ``getattr`` defaults behave like
    they do against the real ``ActiveConnection``.
    """

    def __init__(self) -> None:
        """Start with an empty frame log."""
        self.subscriptions: dict[str, Any] = {}
        self.connected = True
        self.user = SimpleNamespace(is_admin=True)
        self.logger = logging.getLogger("tests.multi_mqtt.ws")
        self.frames: list[dict[str, Any]] = []

    def async_send_message(self, frame: dict[str, Any]) -> None:
        """Remember one outgoing frame."""
        self.frames.append(frame)

    def send_result(self, msg_id: int, result: Any) -> None:
        """Send a result frame."""
        self.async_send_message({"id": msg_id, "type": "result", "result": result})

    def send_error(self, msg_id: int, code: str, message: str) -> None:
        """Send an error frame."""
        self.async_send_message(
            {"id": msg_id, "type": "error", "code": code, "message": message}
        )

    def async_handle_exception(self, msg: dict, err: Exception) -> None:
        """Report an unexpected handler error as an error frame."""
        self.send_error(msg["id"], "home_assistant_error", str(err))


@pytest.fixture
def ws_connection() -> _FakeConnection:
    """Return a fake admin connection that records the frames written to it."""
    return _FakeConnection()


async def test_publish_service_by_name_id_list_and_all(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """``publish`` reaches the hubs a name, an id, a list or ``all`` selects."""
    hubs = await _two_hubs(hass)
    one, two = hubs["one"], hubs["two"]
    one_client, two_client = _client_of(one), _client_of(two)

    await _call(hass, "publish", {"hub": "One", "topic": "a/b", "payload": "1"})
    assert _published(one_client, "a/b")[0]["payload"] == "1"
    assert not _published(two_client, "a/b")

    await _call(
        hass,
        "publish",
        {"hub": two.hub_id, "topic": "a/b", "payload": "2", "qos": 2, "retain": True},
    )
    record = _published(two_client, "a/b")[0]
    assert (record["payload"], record["qos"], record["retain"]) == ("2", 2, True)

    await _call(
        hass, "publish", {"hub": ["One", "Two"], "topic": "a/list", "payload": "x"}
    )
    assert _published(one_client, "a/list") and _published(two_client, "a/list")

    await _call(
        hass, "publish", {"hub": HUB_TARGET_ALL, "topic": "a/all", "payload": "y"}
    )
    assert _published(one_client, "a/all") and _published(two_client, "a/all")


async def test_publish_service_template_and_types(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Templates, JSON evaluation and the payload types behave like the docs."""
    hub = await async_make_hub(hass)
    client = _client_of(hub)
    hass.states.async_set("sensor.outside", "21.5")

    await _call(
        hass,
        "publish",
        {
            "hub": hub.name,
            "topic": "t/template",
            "payload_template": "{{ states('sensor.outside') }} degrees",
        },
    )
    assert _published(client, "t/template")[0]["payload"] == "21.5 degrees"

    await _call(
        hass,
        "publish",
        {
            "hub": hub.name,
            "topic": "t/result",
            "payload_template": "{{ states('sensor.outside') | float }}",
            "evaluate_payload": True,
        },
    )
    assert _published(client, "t/result")[0]["payload"] == "21.5"

    await _call(
        hass,
        "publish",
        {
            "hub": hub.name,
            "topic": "t/json",
            "payload_template": '{"temp": {{ states.sensor.outside.state }}}',
            "evaluate_payload": True,
        },
    )
    assert json.loads(_published(client, "t/json")[0]["payload"]) == {"temp": 21.5}

    for kind, payload in (("bool", True), ("int", 42), ("float", 1.5), ("empty", None)):
        await _call(
            hass,
            "publish",
            {"hub": hub.name, "topic": f"t/{kind}", "payload": payload, "retain": True},
        )
    # the payload attribute is handed to the broker as text; booleans use the
    # MQTT wording, numbers keep their str() form
    assert [
        _published(client, f"t/{kind}")[0]["payload"]
        for kind in ("int", "float", "bool", "empty")
    ] == ["42", "1.5", "true", None]
    assert len(client.published) == 7


async def test_publish_service_rejects_bad_calls(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """An unknown hub, a wildcard topic and a broken template are errors."""
    hub = await async_make_hub(hass)

    for call, error in (
        ({"hub": "nope", "topic": "a/b"}, ServiceValidationError),
        ({"hub": [], "topic": "a/b"}, ServiceValidationError),
        ({"hub": hub.name, "topic": "a/+", "payload": "x"}, ServiceValidationError),
        ({"hub": hub.name, "topic": "a/b", "qos": 7}, ServiceValidationError),
        ({"hub": hub.name, "topic": "a/b", "qos": -1}, ServiceValidationError),
        (
            {"hub": hub.name, "topic": "a/b", "payload": {"nope": 1}},
            ServiceValidationError,
        ),
        (
            {
                "hub": hub.name,
                "topic": "a/b",
                "payload_template": "{{ this is no template",
            },
            HomeAssistantError,
        ),
    ):
        with pytest.raises(error):
            await _call(hass, "publish", call)


async def test_publish_service_mqtt5_properties(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """The MQTT 5 properties of a call reach the client, pairs normalised."""
    hub = await async_make_hub(hass)
    await _call(
        hass,
        "publish",
        {
            "hub": hub.name,
            "topic": "a/props",
            "payload": "x",
            "properties": {
                "content_type": "application/json",
                "user_properties": {"app": "multi_mqtt", "kind": "test"},
            },
        },
    )
    properties = _published(_client_of(hub), "a/props")[0]["properties"]
    assert properties["content_type"] == "application/json"
    assert sorted(properties["user_properties"]) == [
        ["app", "multi_mqtt"],
        ["kind", "test"],
    ]


async def test_publish_service_propagates_a_client_error(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A failing publish is raised instead of being swallowed."""
    hub = await async_make_hub(hass)
    client = _client_of(hub)
    with (
        patch.object(
            client,
            "async_publish",
            side_effect=client_module.MqttUnavailableError("down"),
        ),
        pytest.raises(client_module.MqttUnavailableError),
    ):
        await _call(hass, "publish", {"hub": hub.name, "topic": "a/b", "payload": "1"})


async def test_dump_service_captures_messages(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """``dump`` records the messages of a window and releases the subscription."""
    hub = await async_make_hub(hass)
    client = _client_of(hub)

    async def _feed() -> None:
        await asyncio.sleep(0.05)
        client.inject("dump/a", "first")
        client.inject("dump/b", "second", qos=1, retain=True)
        client.inject("dump/c", b"\xff\xfe")

    task = hass.async_create_task(_feed())
    response = await _call(
        hass,
        "dump",
        {"hub": hub.name, "topic": "dump/#", "duration": 1, "file": "mm_dump"},
        response=True,
    )
    await task

    path = Path(response["files"][0])
    assert path.name == "mm_dump.jsonl"
    assert str(path).startswith(str(Path(hass.config.path("."))))
    records = [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()
    ]
    assert [record["topic"] for record in records] == ["dump/a", "dump/b", "dump/c"]
    assert records[0]["payload"] == "first"
    assert records[1]["payload"] == "second"
    assert records[1]["retain"] is True
    assert records[1]["qos"] == 1
    assert records[2]["payload"] == "<2 bytes of binary data>"
    assert response["hubs"] == [hub.name]
    # the capture window ended, so nothing of the dump is subscribed any more
    assert "dump/#" not in client.subscription_topics


async def test_dump_service_stops_at_the_message_limit(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A capture never grows beyond ``max_messages``."""
    hub = await async_make_hub(hass)
    client = _client_of(hub)

    async def _feed() -> None:
        await asyncio.sleep(0.05)
        for index in range(5):
            client.inject("dump/limit", f"m{index}")

    task = hass.async_create_task(_feed())
    response = await _call(
        hass,
        "dump",
        {
            "hub": hub.name,
            "topic": "dump/limit",
            "duration": 1,
            "max_messages": 2,
        },
        response=True,
    )
    await task
    lines = Path(response["files"][0]).read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert [json.loads(line)["payload"] for line in lines] == ["m0", "m1"]


async def test_dump_service_rejects_a_bad_call(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """The duration and message limits of a capture are validated."""
    hub = await async_make_hub(hass)
    for data, error in (
        (
            {"hub": hub.name, "topic": "dump/#", "duration": 1, "max_messages": 0},
            ServiceValidationError,
        ),
        (
            {"hub": hub.name, "topic": "dump/#", "duration": 601},
            ServiceValidationError,
        ),
        ({"hub": "nope", "topic": "dump/#", "duration": 1}, ServiceValidationError),
    ):
        with pytest.raises(error):
            await _call(hass, "dump", data, response=True)


async def test_dump_service_reports_a_write_error(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A failing file write surfaces as a Home Assistant error."""
    hub = await async_make_hub(hass)
    with (
        patch(
            "custom_components.multi_mqtt.dump.MessageDump.write",
            side_effect=OSError("disk full"),
        ),
        pytest.raises(HomeAssistantError),
    ):
        await _call(
            hass,
            "dump",
            {"hub": hub.name, "topic": "dump/a", "duration": 1},
            response=True,
        )


async def test_reload_service_rereads_yaml_and_reloads_hubs(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """``reload`` re-reads the YAML config and reloads the hubs it names."""
    hub = await async_make_hub(hass)
    with (
        patch(
            "custom_components.multi_mqtt.services.async_integration_yaml_config",
            new=AsyncMock(return_value={}),
        ) as loader,
        patch(
            "custom_components.multi_mqtt.yaml.async_reload_yaml_config",
            new=AsyncMock(),
        ) as reloader,
        patch(
            "homeassistant.config_entries.ConfigEntries.async_reload",
            new=AsyncMock(),
        ) as entry_reload,
    ):
        await _call(hass, "reload", {"hub": HUB_TARGET_ALL})
        assert loader.await_count == 1
        assert reloader.await_count == 1
        # ``all`` re-reads the YAML sections only, no config entry is reloaded
        assert entry_reload.await_count == 0

        await _call(hass, "reload", {"hub": hub.name})
        assert entry_reload.await_count == 1
        assert entry_reload.await_args is not None
        assert entry_reload.await_args.args == (hub.entry.entry_id,)
        assert reloader.await_count == 2


async def test_diagnostics_redacts_secrets(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Passwords and certificate bodies only appear as fingerprints."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Secret Hub",
        unique_id="secret-hub",
        data={
            **HUB_DATA,
            "username": "tester",
            "password": "hunter2",
            "ca_cert": "-----BEGIN CERTIFICATE-----\nTOPSECRET\n-----END CERTIFICATE-----",
            "client_key": "-----BEGIN PRIVATE KEY-----\nTOPSECRET\n-----END PRIVATE KEY-----",
        },
        options={
            **HUB_OPTIONS,
            "ws_headers": {"authorization": "Bearer TOPSECRET"},
            "birth": {"disable": False, "topic": "b/o", "payload": "TOPSECRET"},
        },
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    diagnostics = await async_get_config_entry_diagnostics(hass, entry)
    dumped = json.dumps(diagnostics)
    assert "hunter2" not in dumped
    assert "TOPSECRET" not in dumped
    redacted = diagnostics["data"]["password"]
    assert redacted["present"] is True
    assert redacted["length"] == len("hunter2")
    assert len(redacted["sha256"]) == 16
    assert diagnostics["data"]["ca_cert"]["present"] is True
    assert diagnostics["data"]["client_key"]["present"] is True
    assert diagnostics["options"]["ws_headers"]["authorization"]["present"] is True
    assert diagnostics["options"]["birth"]["payload"]["present"] is True
    assert diagnostics["options"]["birth"]["topic"] == "b/o"
    # the username is not a secret and stays readable
    assert diagnostics["data"]["username"] == "tester"

    status = diagnostics["hub"]["status"]
    assert status["connected"] is True
    assert status["hub_id"] == entry.entry_id
    assert isinstance(diagnostics["hub"]["subscriptions"], list)


async def test_websocket_api_hubs_and_messages(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
    ws_connection: Any,
) -> None:
    """``multi_mqtt/hubs`` lists the hub and ``subscribe`` forwards messages."""
    hub = await async_make_hub(hass)
    client = _client_of(hub)
    async_register_websocket_api(hass)

    frames = await _run_ws(hass, ws_connection, "multi_mqtt/hubs", id=1)
    assert frames, "the connection received no frame at all"
    assert frames[-1]["type"] == "result"
    assert frames[-1]["result"][0]["name"] == hub.name
    assert frames[-1]["result"][0]["connected"] is True

    frames = await _run_ws(
        hass,
        ws_connection,
        "multi_mqtt/subscribe",
        id=2,
        hub=hub.hub_id,
        topic="ws/#",
        qos=1,
    )
    sub_id = frames[-1]["result"]["sub_id"]
    await hass.async_block_till_done()
    assert "ws/#" in client.subscription_topics

    client.inject("ws/a", "hello", qos=1)
    await hass.async_block_till_done()
    events = [
        frame
        for frame in _frames(ws_connection)
        if frame.get("id") == sub_id and frame.get("type") == "event"
    ]
    assert events, _frames(ws_connection)
    event = events[-1]["event"]
    assert event["topic"] == "ws/a"
    assert event["payload"] == "hello"
    assert event["hub_id"] == hub.hub_id
    assert event["qos"] == 1
    assert event["retain"] is False

    await _run_ws(hass, ws_connection, "multi_mqtt/unsubscribe", id=3, sub_id=sub_id)
    assert "ws/#" not in client.subscription_topics
    assert ws_connection.subscriptions == {}


async def test_websocket_api_subscribe_on_all_hubs(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
    ws_connection: Any,
) -> None:
    """``hub: all`` forwards the messages of every hub with their own id."""
    hubs = await _two_hubs(hass)
    async_register_websocket_api(hass)
    frames = await _run_ws(
        hass,
        ws_connection,
        "multi_mqtt/subscribe",
        id=4,
        hub=HUB_TARGET_ALL,
        topic="ws/all",
    )
    sub_id = frames[-1]["result"]["sub_id"]
    await hass.async_block_till_done()
    hubs["one"].client.inject("ws/all", "from One")
    hubs["two"].client.inject("ws/all", "from Two")
    await hass.async_block_till_done()
    events = [
        frame["event"]
        for frame in _frames(ws_connection)
        if frame.get("id") == sub_id and frame.get("type") == "event"
    ]
    assert {event["payload"] for event in events} == {"from One", "from Two"}
    assert {event["hub_id"] for event in events} == {
        hubs["one"].hub_id,
        hubs["two"].hub_id,
    }


async def test_websocket_api_rejects_an_unknown_hub(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
    ws_connection: Any,
) -> None:
    """Subscribing on a hub that does not exist answers with an error frame."""
    await async_make_hub(hass)
    async_register_websocket_api(hass)
    await _run_ws(
        hass,
        ws_connection,
        "multi_mqtt/subscribe",
        id=5,
        hub="01FFFFFFFFFFFFFFFFFFFFFFFF",
        topic="ws/a",
    )
    frames = _frames(ws_connection)
    assert frames[-1]["type"] == "error"
    assert "hub" in frames[-1]["message"].lower()


async def test_websocket_api_rejects_an_unknown_subscription(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
    ws_connection: Any,
) -> None:
    """Unsubscribing an unknown id is an error, not a silent no-op."""
    await async_make_hub(hass)
    async_register_websocket_api(hass)
    await _run_ws(hass, ws_connection, "multi_mqtt/unsubscribe", id=6, sub_id="nope")
    frames = _frames(ws_connection)
    assert frames[-1]["type"] == "error"
    assert "nope" in frames[-1]["message"]


async def test_websocket_api_requires_an_admin(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
    ws_connection: Any,
) -> None:
    """A non-admin connection may not watch the topics of a hub."""
    hub = await async_make_hub(hass)
    async_register_websocket_api(hass)
    ws_connection.user.is_admin = False
    handler, schema = hass.data[websocket_api.DOMAIN]["multi_mqtt/hubs"]
    message = schema({"id": 7, "type": "multi_mqtt/hubs"})
    with pytest.raises(Unauthorized):
        handler(hass, ws_connection, message)
    assert hub.hub_id


async def test_websocket_api_registers_only_once(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A second hub does not re-register the commands."""
    first = await async_make_hub(hass, title="One", data={**HUB_DATA, "name": "One"})
    unregister = async_register_websocket_api(hass)
    commands = set(hass.data[websocket_api.DOMAIN])
    assert await hass.config_entries.async_unload(first.entry.entry_id)
    await hass.async_block_till_done()
    second = await async_make_hub(hass, title="Two", data={**HUB_DATA, "name": "Two"})
    assert async_register_websocket_api(hass) is unregister
    assert set(hass.data[websocket_api.DOMAIN]) == commands
    assert second.hub_id in async_get_hubs(hass)


async def test_options_flow_updates_the_live_hub(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Changing the options re-configures the client and the discovery engine."""
    hub = await async_make_hub(hass)
    client = _client_of(hub)
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.options.async_init(hub.entry.entry_id)
        assert result["type"] == "form"
        assert result["step_id"] == "init"
        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            user_input={
                "discovery": False,
                "discovery_prefix": "custom-prefix",
                "entity_namespace": "ns",
                "keepalive": 45,
                "birth_disable": True,
                "will_disable": True,
                "reconnect_backoff_min": 2,
                "reconnect_backoff_max": 120,
            },
        )
    assert result["type"] == "create_entry"
    created = dict(result["data"])
    assert created["discovery"] is False
    assert created["discovery_prefix"] == "custom-prefix"
    assert created["birth"]["disable"] is True
    assert created["will"]["disable"] is True
    await hass.async_block_till_done()

    assert hub.discovery_enabled is False
    assert hub.discovery_prefix == "custom-prefix"
    assert client.update_calls
    updated = dict(client.update_calls[-1])
    config = dict(updated.get("config", updated))
    assert config["keepalive"] == 45
    assert config["reconnect_backoff_max"] == 120
    assert dict(updated.get("options", updated))["entity_namespace"] == "ns"
    assert "custom-prefix/#" not in client.subscription_topics


async def test_options_flow_reports_form_errors(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A half certificate pair and a failing test keep the form open."""
    hub = await async_make_hub(hass)
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.options.async_init(hub.entry.entry_id)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            user_input={"client_key": "-----BEGIN PRIVATE KEY-----"},
        )
        assert result["type"] == "form"
        assert result["errors"] == {"client_cert": "client_certificate_pair_required"}

        with patch(
            "custom_components.multi_mqtt.config_flow._async_test_config",
            new=AsyncMock(
                side_effect=client_module.MqttCredentialsError("bad credentials")
            ),
        ):
            result = await hass.config_entries.options.async_configure(
                result["flow_id"], user_input={"discovery": True}
            )
        assert result["type"] == "form"
        assert result["errors"] == {"base": "auth"}

        result = await hass.config_entries.options.async_configure(
            result["flow_id"], user_input={"discovery": True, "password": "ok"}
        )
    assert result["type"] == "create_entry"
    assert hub.entry.options["discovery"] is True


async def test_reauth_flow_updates_the_credentials(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A hub refused for credentials offers a working re-authentication flow."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Reauth Hub",
        unique_id="reauth-hub",
        data={**HUB_DATA, "username": "old", "password": "old"},
        options=dict(HUB_OPTIONS),
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    hub: MultiMqttHub = entry.runtime_data
    _client_of(hub).set_connected(
        False, client_module.MqttCredentialsError("bad credentials")
    )
    await hass.async_block_till_done()
    assert hub.reauth_required
    assert hub.status.error_code == "auth"

    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
            data=dict(entry.data),
        )
        assert result["type"] == "form"
        assert result["step_id"] == "reauth_confirm"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"username": "new", "password": "newer"}
        )
    assert result["type"] == "abort"
    assert result["reason"] == "reauth_successful"
    assert entry.data["password"] == "newer"
    assert entry.data["username"] == "new"
    await hass.async_block_till_done()
    assert hub.hub_id in async_get_hubs(hass)


async def test_reauth_flow_keeps_the_form_on_a_bad_password(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Wrong new credentials keep the re-auth form open with an error."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Reauth Hub",
        unique_id="reauth-hub",
        data={**HUB_DATA, "username": "old", "password": "old"},
        options=dict(HUB_OPTIONS),
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(
            side_effect=client_module.MqttCredentialsError("bad credentials")
        ),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
            data=dict(entry.data),
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"username": "new", "password": "wrong"}
        )
    assert result["type"] == "form"
    assert result["errors"] == {"base": "auth"}
    assert entry.data["password"] == "old"


async def test_reconfigure_flow_changes_the_address(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Reconfigure may move a hub to another host, port and client id."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Move Hub",
        unique_id="move-hub",
        data=dict(HUB_DATA),
        options=dict(HUB_OPTIONS),
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": "reconfigure", "entry_id": entry.entry_id},
        )
        assert result["type"] == "form"
        assert result["step_id"] == "reconfigure"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "host": "192.0.2.10",
                "port": 1884,
                "client_id": "ha-moved",
                "transport": "tcp",
                "protocol": "5",
            },
        )
    assert result["type"] == "abort"
    assert result["reason"] == "reconfigure_successful"
    assert entry.data["host"] == "192.0.2.10"
    assert entry.data["port"] == 1884
    assert entry.data["client_id"] == "ha-moved"
    assert entry.data["protocol"] == "5"
    # the options of the entry survive a reconfigure, including keepalive
    assert dict(entry.options) == {**HUB_OPTIONS, "keepalive": 60}
    assert entry.data["name"] == entry.title
    assert entry.data["port"] == 1884


async def test_user_flow_creates_a_hub(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """The forms of the UI flow store one data/options split.

    中文：凭据和代理地址一起在第一张表上问（官方那张「设置代理」就是这么排的）。勾上
    「高级选项」之后，向导会把客户端标识符、保持活动、协议与传输那几行再摆一屏让用户
    核对，然后才是证书与最后一屏；不勾的人一路只有官方那两屏加最后一屏。
    """
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        assert result["type"] == "form"
        assert result["step_id"] == "broker"
        # The first form carries the credentials beside the address, and the
        # expander that reveals them is a marker rather than a value.
        shown = {str(name) for name in result["data_schema"].schema}
        assert {"advanced_options", "username", "password", "client_id"} <= shown
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "name": "Created Hub",
                "host": "broker.example.com",
                "port": 1883,
                "transport": "tcp",
                "protocol": "3.1.1",
                "username": "user",
                "password": "secret",
                "client_id": "ha-created",
                "advanced_options": True,
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "tls"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"tls_insecure": True}
        )
        assert result["type"] == "form"
        assert result["step_id"] == "broker_options"
        # 中文：勾选了「高级选项」，所以这一屏把用户填过的客户端标识符原样摆回来核对。
        assert result["data_schema"].schema["client_id"] is not None
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "client_id": "ha-created",
                "keepalive": 60,
                "protocol": "3.1.1",
                "transport": "tcp",
                "ws_path": "/",
                "ws_headers": "{}",
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "advanced"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {"birth_disable": True, "will_disable": True, "discovery": True},
        )
    assert result["type"] == "create_entry"
    assert result["title"] == "Created Hub"
    entry = result["result"]
    assert entry.data["client_id"] == "ha-created"
    assert entry.data["password"] == "secret"
    assert entry.options["birth"]["disable"] is True
    assert entry.options["discovery"] is True
    await hass.async_block_till_done()
    assert entry.entry_id in async_get_hubs(hass)


async def test_user_flow_aborts_on_a_duplicate_hub(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """The same host, port and client id cannot be added twice.

    中文：这一条走的是「勾了高级选项、并且填了客户端标识符」那条路：填过的那一组行会被
    再摆一屏给用户核对（见 ``broker_options``），走完才走到查重那一步。
    """
    await async_make_hub(hass)
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "host": HUB_DATA["host"],
                "port": HUB_DATA["port"],
                "transport": "tcp",
                "protocol": "3.1.1",
                "client_id": HUB_DATA["client_id"],
                # 中文：勾了「高级选项」，填过的那一组行才会被再摆一屏核对。
                "advanced_options": True,
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "tls"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"tls_insecure": False}
        )
        assert result["type"] == "form"
        assert result["step_id"] == "broker_options"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "client_id": HUB_DATA["client_id"],
                "keepalive": 60,
                "protocol": "3.1.1",
                "transport": "tcp",
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "advanced"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"birth_disable": True, "will_disable": True}
        )
    assert result["type"] == "abort"
    assert result["reason"] == "already_configured"
    assert len(hass.config_entries.async_entries(DOMAIN)) == 1


async def test_the_wizard_skips_the_look_over_screen_without_advanced_options(
    hass: HomeAssistant,
    enable_custom_integrations: None,
) -> None:
    """一个新手只走官方那几屏：代理、证书、出生/遗嘱。

    中文：没勾「高级选项」也没动过那六行的人不会撞上核对屏；填过的值由第一屏收下，
    证书那一屏上的代理地址与凭据只是回填的行，不会把草稿清空。
    """
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "host": "skip.example.com",
                "port": 1883,
                "username": "user",
                "password": "secret",
                "client_id": "skip-me",
            },
        )
        assert result["step_id"] == "tls"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"set_ca_cert": "off", "host": "changed.example.com"}
        )
        assert result["step_id"] == "advanced"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"birth_disable": True, "will_disable": True}
        )
    assert result["type"] == "create_entry"
    entry = result["result"]
    # 中文：证书那一屏上带的地址只是回填：本屏没答它，草稿里那一条才算数。
    assert entry.data["host"] == "skip.example.com"
    assert entry.data["client_id"] == "skip-me"
    assert entry.data["password"] == "secret"


async def test_the_wizard_represents_the_advanced_rows_for_a_look_over(
    hass: HomeAssistant,
    enable_custom_integrations: None,
) -> None:
    """勾了「高级选项」的人会看到那一组行，答的东西照答的存。

    中文：核对屏只改自己那六行：一份这样的提交不许把代理地址清掉。传输从 WebSocket 改成
    TCP 之后，那两行用不上了：表单里就算还带着旧的路径与标头，草稿里也不再留它们，条目
    自然干净（客户端标识符是这一屏新答的一行，它才进条目）。
    """
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "host": "look.example.com",
                "port": 1883,
                "advanced_options": True,
                "transport": "websockets",
                "ws_path": "/ws",
                "ws_headers": '{"a":"b"}',
                "keepalive": 45,
            },
        )
        assert result["step_id"] == "tls"
        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})
        assert result["step_id"] == "broker_options"
        shown = {str(name) for name in result["data_schema"].schema}
        assert {
            "client_id",
            "keepalive",
            "protocol",
            "transport",
            "ws_path",
            "ws_headers",
        } <= shown
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "client_id": "look-1",
                "keepalive": 30,
                "protocol": "3.1.1",
                "transport": "tcp",
                "ws_path": "/",
                "ws_headers": "{}",
            },
        )
        assert result["step_id"] == "advanced"
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"birth_disable": True, "will_disable": True}
        )
    assert result["type"] == "create_entry"
    entry = result["result"]
    # 中文：保持活动与 WebSocket 那两行属于「不动地址也能改」的那一半（options）。
    assert entry.options["keepalive"] == 30
    assert entry.data["transport"] == "tcp"
    assert entry.data["client_id"] == "look-1"
    # 中文：答了 tcp，那两行不再留在条目里，连带的默认值也就不必写出来。
    assert "ws_path" not in entry.options
    assert "ws_headers" not in entry.options
    assert entry.data["host"] == "look.example.com"


async def test_user_flow_reports_a_connection_error(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A broker that cannot be reached keeps the first step open with an error.

    The whole sequence runs against one fake of the connection test, because
    the flow must not depend on how the machine this test runs on treats a
    real address.  The first answer refuses the connection, the second times
    out, the third resubmits the sheet while the broker is still down, and the
    last one succeeds and advances the wizard.
    """

    async def _test_config(config: dict[str, Any]) -> None:
        host = str(config.get("host") or "")
        if host == "192.0.2.1":
            # a socket that answered too slowly: the timeout the client reports
            raise client_module.MqttTimeoutError("no answer")
        if host != "broker.example.com":
            # a socket that never reached the broker: the plain connection
            # failure the first step of the UI shows
            raise client_module.MqttConnectionError(
                "cannot_connect", "no route to broker"
            )

    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=_test_config,
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_USER},
            data={
                "host": "192.0.2.9",
                "port": 1883,
                "transport": "tcp",
                "protocol": "3.1.1",
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "broker"
        assert result["errors"] == {"base": "cannot_connect"}
        # HA core hands the answers of the first step to "async_step_user" as
        # "user_input"; the flow tests them there and shows the form again.
        # The second address fails in its own way, and the handler of the first
        # step reports the failure of the candidate the draft plus that answer
        # makes.
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {"host": "192.0.2.1", "port": 1883},
        )
        assert result["type"] == "form"
        assert result["step_id"] == "broker"
        assert result["errors"] == {"base": "timeout"}
        # a third address resubmitted while it still refuses the connection
        # comes back with the same error
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "host": "192.0.2.5",
                "port": 1883,
                "transport": "tcp",
                "protocol": "3.1.1",
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "broker"
        assert result["errors"] == {"base": "cannot_connect"}
        # once the broker answers, the same submission advances to the next form
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "host": "broker.example.com",
                "port": 1883,
                "transport": "tcp",
                "protocol": "3.1.1",
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "tls"
    assert not hass.config_entries.async_entries(DOMAIN)


async def test_user_flow_reports_a_tls_error(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A failing handshake is reported on the form that collects the address."""
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(side_effect=client_module.MqttTLSLError("handshake failed")),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_USER},
            data={
                "host": "broker.example.com",
                "port": 8883,
                "transport": "tcp",
                "protocol": "3.1.1",
            },
        )
        assert result["type"] == "form"
        assert result["step_id"] == "broker"
        assert result["errors"] == {"base": "tls_error"}
        # the wizard: resubmitting the first sheet keeps it open with the
        # failure, because a form cannot repair its own address by itself
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "name": "TLS Hub",
                "host": "broker.example.com",
                "port": 8883,
                "transport": "tcp",
                "protocol": "3.1.1",
            },
        )
        assert result["step_id"] == "broker"
        assert result["errors"] == {"base": "tls_error"}
        # a submission that carries the marker of the step is accepted as the
        # whole sheet of that step as well
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "step": "broker",
                "name": "TLS Hub",
                "host": "broker.example.com",
                "port": 8883,
                "transport": "tcp",
                "protocol": "3.1.1",
            },
        )
        assert result["step_id"] == "broker"
        assert result["errors"] == {"base": "tls_error"}
        # An answer that names no field of the sheet is not its sheet, so the
        # wizard stays where the failure is.  The expander alone is such an
        # answer: it carries no address to repair, and the form comes back with
        # the failure the draft still holds.
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"advanced_options": True}
        )
        assert result["step_id"] == "broker"
        assert result["errors"] == {"base": "tls_error"}
        # The address and the TLS parameters now share one form, and a handshake
        # failure stays on it: the certificate fields the next form collects cannot
        # explain a broker that refused the handshake at all.
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                "name": "TLS Hub",
                "host": "broker.example.com",
                "port": 8883,
                "transport": "tcp",
                "protocol": "3.1.1",
            },
        )
    assert result["type"] == "form"
    assert result["step_id"] == "broker"
    assert result["errors"] == {"base": "tls_error"}


def _owned_entities(hass: HomeAssistant, hub: MultiMqttHub) -> list[str]:
    """Return the entity ids owned by *hub* (hub id namespace or entity namespace)."""
    registry = er.async_get(hass)
    owned: list[str] = []
    for entry in registry.entities.get_entries_for_config_entry_id(hub.entry.entry_id):
        unique = str(entry.unique_id or "")
        if unique.startswith(f"{hub.entry.entry_id}_") or entry.entity_id.startswith(
            f"sensor.{hub.entity_namespace}_"
        ):
            owned.append(entry.entity_id)
    return sorted(owned)


async def test_yaml_config_creates_namespaced_entities(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A ``multi_mqtt:`` hub block creates entities on the named hub."""
    # The YAML block is registered before the hub exists: the integration
    # processes the ``multi_mqtt:`` domain config when it is set up and parks
    # the block; the hub created afterwards receives it (see the injection
    # test below for the same path with a switch).
    assert await async_setup_component(
        hass,
        DOMAIN,
        {
            DOMAIN: [
                {
                    "hub": "Yaml Hub",
                    "sensor": [
                        {
                            "name": "Temperature",
                            "state_topic": "home/temperature",
                            "unique_id": "yaml-temp",
                        }
                    ],
                }
            ]
        },
    )
    hub = await async_make_hub(
        hass, title="Yaml Hub", data={**HUB_DATA, "name": "Yaml Hub"}
    )
    await hass.async_block_till_done()
    registry = er.async_get(hass)
    entity_id = registry.async_get_entity_id(
        "sensor", DOMAIN, f"{hub.entry.entry_id}_yaml-temp"
    )
    assert entity_id is not None
    # the hub entity namespace prefixes the suggested object id and the entity id
    # carries the hub id, so a YAML entity of one hub cannot collide with the
    # same name on another hub
    assert entity_id.startswith("sensor.yaml_hub")
    reg = registry.async_get(entity_id)
    assert reg is not None
    assert reg.original_name == "Yaml Hub Temperature"
    # A YAML entity without a ``device`` block belongs to the hub service,
    # which the registry entry already names through its config entry; the
    # entity itself carries no device of its own.
    assert reg.device_id is None
    _client_of(hub).inject("home/temperature", "21.5")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == "21.5"


async def test_yaml_config_for_a_later_hub_is_injected(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """A block parked before its hub exists is applied when the hub appears."""
    assert await async_setup_component(
        hass,
        DOMAIN,
        {
            DOMAIN: [
                {
                    "hub": "Later",
                    "switch": [
                        {
                            "name": "Lamp",
                            "state_topic": "home/lamp/state",
                            "command_topic": "home/lamp/set",
                            "unique_id": "yaml-lamp",
                        }
                    ],
                }
            ]
        },
    )
    await hass.async_block_till_done()
    assert not hass.states.async_entity_ids("switch")
    await async_make_hub(hass, title="Later", data={**HUB_DATA, "name": "Later"})
    await hass.async_block_till_done()
    assert hass.states.async_entity_ids("switch")


async def test_yaml_config_ignores_an_unknown_platform_key(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """An unexpected key in a hub block does not break the setup."""
    await async_make_hub(hass, title="Yaml Hub", data={**HUB_DATA, "name": "Yaml Hub"})
    assert await async_setup_component(
        hass,
        DOMAIN,
        {DOMAIN: [{"hub": "Yaml Hub", "bogus_platform": [{"name": "x"}]}]},
    )
    await hass.async_block_till_done()
    assert not hass.states.async_entity_ids("sensor")


async def test_yaml_templates_keep_their_entity_context(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Templates applied by a platform keep the entity that renders them.

    A platform installs its templates into renderers of its own when it applies
    a configuration, which replaces the wrappers the schema built.  A renderer
    that lost its entity would render without a hass instance -- the state
    would settle on ``unknown`` instead of raising -- so every kind of template
    a YAML entity can carry is checked here at once.
    """
    assert await async_setup_component(
        hass,
        DOMAIN,
        {
            DOMAIN: [
                {
                    "hub": "Tpl Hub",
                    "sensor": [
                        {
                            "name": "Parsed",
                            "state_topic": "tpl/state",
                            "availability_topic": "tpl/avail",
                            "unique_id": "tpl-parsed",
                            # a template given through the configuration, which
                            # the platform hands to a renderer of its own
                            "value_template": "{{ value_json.status }}",
                            # a template the platform builds itself when the
                            # payload is not JSON: it wraps no schema template
                            "availability_template": "{% if value %}online{% else %}offline{% endif %}",
                            # a template of an attribute renderer, which the
                            # platform builds from the configuration as well
                            "json_attributes_topic": "tpl/state",
                        }
                    ],
                }
            ]
        },
    )
    hub = await async_make_hub(
        hass, title="Tpl Hub", data={**HUB_DATA, "name": "Tpl Hub"}
    )
    await hass.async_block_till_done()
    registry = er.async_get(hass)
    entity_id = registry.async_get_entity_id(
        "sensor", DOMAIN, f"{hub.entry.entry_id}_tpl-parsed"
    )
    assert entity_id is not None
    client = _client_of(hub)
    # An empty availability payload keeps the entity unavailable, which only a
    # prepared availability template can tell from an absent one.
    client.inject("tpl/avail", "")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == STATE_UNAVAILABLE
    client.inject("tpl/avail", "1")
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).state == STATE_UNKNOWN
    client.inject("tpl/state", json.dumps({"status": "21.5", "unit": "C"}))
    await hass.async_block_till_done()
    state = hass.states.get(entity_id)
    assert state is not None
    assert state.state == "21.5"
    assert state.attributes.get("unit") == "C"


async def test_unload_leaves_no_residue(
    hass: HomeAssistant,
    fake_client_cls: type[FakeClient],
    enable_custom_integrations: None,
) -> None:
    """Unloading a hub disconnects it and removes every trace of it."""
    hub = await async_make_hub(hass, title="Temp", data={**HUB_DATA, "name": "Temp"})
    client = _client_of(hub)
    assert await async_setup_component(
        hass,
        DOMAIN,
        {
            DOMAIN: [
                {
                    "hub": "Temp",
                    "sensor": [
                        {
                            "name": "Outside",
                            "state_topic": "home/outside",
                        }
                    ],
                }
            ]
        },
    )
    await _call(hass, "publish", {"hub": "Temp", "topic": "a/b", "payload": "1"})
    assert client.subscriptions
    entry_id = hub.entry.entry_id
    owned = _owned_entities(hass, hub)
    assert await hass.config_entries.async_unload(entry_id)
    await hass.async_block_till_done()
    assert client.subscriptions == {}
    assert client.disconnect_calls >= 1
    assert hub.closed
    assert hub.subscriptions == []
    assert async_get_hubs(hass) == {}
    registry = er.async_get(hass)
    for entity_id in owned:
        assert registry.async_get(entity_id) is None
        assert hass.states.get(entity_id) is None
    assert not [task for task in asyncio.all_tasks() if "multi_mqtt" in repr(task)]
