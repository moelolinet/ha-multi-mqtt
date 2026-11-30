"""The WebSocket API of the Multi MQTT integration.

The official integration exposes a ``mqtt/subscribe`` command that the
developer tools use to watch topics.  This module provides the equivalent for
Multi MQTT, with an extra ``multi_mqtt/hubs`` command so the front end can
offer a hub picker:

* ``multi_mqtt/hubs`` -- list the hubs with their connection status.
* ``multi_mqtt/subscribe`` -- subscribe to *topic* on one hub (or every hub,
  when ``hub`` is ``"all"``) and push every matching message as an event.
* ``multi_mqtt/unsubscribe`` -- drop a subscription created above.

Nothing here imports ``homeassistant.components.mqtt``.
"""

from __future__ import annotations

import inspect
import itertools
import logging
from collections.abc import Awaitable
from typing import Any, cast

import voluptuous as vol
from homeassistant.components import websocket_api
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError

from .const import DOMAIN, HUB_TARGET_ALL
from .hub import MultiMqttHub

_LOGGER = logging.getLogger(__name__)

#: Unsubscribe handles of the WebSocket topic subscriptions, so a reload or a
#: dying connection can tear them down.
DATA_WS_SUBSCRIPTIONS = DOMAIN + ".ws_subscriptions"

#: Process wide counter that makes every subscription id unique.
_WS_SUB_SEQ = itertools.count(1)


def _string_field(value: Any) -> str:
    """Validate a non-empty string topic / hub selector."""
    if not isinstance(value, str) or not value:
        raise vol.Invalid("expected a non-empty string")
    return value


SUBSCRIBE_SCHEMA = vol.Schema(
    {
        vol.Required("hub"): vol.Any(_string_field, [_string_field]),
        vol.Required("topic"): _string_field,
        vol.Optional("qos", default=0): vol.All(
            vol.Coerce(int), vol.Range(min=0, max=2)
        ),
    }
)
UNSUBSCRIBE_SCHEMA = vol.Schema({vol.Required("sub_id"): str})


@callback
def async_register_websocket_api(hass: HomeAssistant) -> CALLBACK_TYPE:
    """Register the WebSocket commands (idempotent).

    Returns a callable that forgets the live subscriptions of the commands;
    the config entry unload uses it so nothing leaks between reloads.  Home
    Assistant itself has no public "unregister command" API, so the handlers
    stay registered for the lifetime of the process and simply report an error
    when the integration data is gone.
    """
    integration = hass.data.setdefault(DOMAIN, {})
    existing = integration.get("ws_registered")
    if callable(existing):
        return cast("CALLBACK_TYPE", existing)

    websocket_api.async_register_command(
        hass,
        "multi_mqtt/hubs",
        ws_hubs,
        vol.Schema({vol.Required("type"): "multi_mqtt/hubs", vol.Required("id"): int}),
    )
    websocket_api.async_register_command(
        hass,
        "multi_mqtt/subscribe",
        ws_subscribe,
        vol.Schema(
            {vol.Required("type"): "multi_mqtt/subscribe", vol.Required("id"): int}
        ).extend(SUBSCRIBE_SCHEMA.schema),
    )
    websocket_api.async_register_command(
        hass,
        "multi_mqtt/unsubscribe",
        ws_unsubscribe,
        vol.Schema(
            {vol.Required("type"): "multi_mqtt/unsubscribe", vol.Required("id"): int}
        ).extend(UNSUBSCRIBE_SCHEMA.schema),
    )

    async def _forget() -> None:
        for unsub in list(hass.data.get(DATA_WS_SUBSCRIPTIONS, [])):
            try:
                result = unsub()
            except Exception:
                _LOGGER.debug(
                    "Error while unsubscribing a WebSocket listener", exc_info=True
                )
                continue
            if inspect.isawaitable(result):
                try:
                    await cast("Awaitable[Any]", result)
                except Exception:
                    _LOGGER.debug(
                        "Error while awaiting a WebSocket unsubscribe", exc_info=True
                    )
        hass.data.get(DATA_WS_SUBSCRIPTIONS, []).clear()

    integration["ws_registered"] = _forget
    return _forget


def _ws_hubs_impl(
    hass: HomeAssistant, connection: websocket_api.ActiveConnection, msg: dict
) -> None:
    """Return the hubs and their status."""
    from . import async_get_hubs

    hubs = async_get_hubs(hass)
    connection.send_result(msg["id"], [hub.status_data for hub in hubs.values()])


@websocket_api.require_admin
@websocket_api.async_response
async def ws_hubs(
    hass: HomeAssistant, connection: websocket_api.ActiveConnection, msg: dict
) -> None:
    """Handle ``multi_mqtt/hubs``."""
    _ws_hubs_impl(hass, connection, msg)


@websocket_api.require_admin
@websocket_api.async_response
async def ws_subscribe(
    hass: HomeAssistant, connection: websocket_api.ActiveConnection, msg: dict
) -> None:
    """Handle ``multi_mqtt/subscribe``."""
    from . import async_get_hubs

    hubs = async_get_hubs(hass)
    selector: Any = msg["hub"]
    topic = str(msg["topic"])
    qos = int(msg.get("qos", 0))
    if selector == HUB_TARGET_ALL:
        selected = list(hubs.values())
    elif isinstance(selector, str):
        selected = [hubs[selector]] if selector in hubs else []
    else:
        selected = [hubs[hub_id] for hub_id in selector if hub_id in hubs]
    if not selected:
        known = ", ".join(sorted(hubs)) or "none"
        raise HomeAssistantError(
            f"No multi_mqtt hub matches {selector!r} (known hubs: {known})"
        )

    # The id must not reuse a slot of another connection's bookkeeping, so a
    # monotonically increasing counter keeps every subscription distinguishable.
    sub_id = f"multi_mqtt_{next(_WS_SUB_SEQ)}"
    handles: list[CALLBACK_TYPE] = []
    all_unsubs = hass.data.setdefault(DATA_WS_SUBSCRIPTIONS, [])
    # What the subscription loop managed to put on the wire.  The forwarder
    # only knows the hub it carries, so without this record it cannot tell
    # whether the message it received belongs to a subscription of this call
    # that is still in flight for another hub.
    on_the_wire: dict[str, CALLBACK_TYPE] = {}

    def _unsubscribe() -> None:
        for unsub in handles:
            if unsub in all_unsubs:
                all_unsubs.remove(unsub)
            result = unsub()
            if inspect.isawaitable(result):
                hass.async_create_task(cast("Awaitable[Any]", result))
        handles.clear()
        on_the_wire.clear()

    @callback
    def _async_forward(
        watched: MultiMqttHub,
        hub_id: str,
        msg_topic: str,
        payload: Any,
        msg_qos: int,
        retain: bool,
    ) -> None:
        """Push one hub message to the watching connection."""
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8", "replace")
        # A message can arrive while the subscription loop is still working
        # through the remaining hubs of this call (a shared broker
        # subscription, or a hub connected before this call began).  Only a
        # hub whose subscription this call has finished setting up forwards.
        if on_the_wire.get(watched.hub_id) is None:
            return
        # A hub can also go away while this connection watches it.  The client
        # owns the truth of a link, so its state decides directly; a hub whose
        # client is gone (an integration that was unloaded and cleaned up)
        # stops the stream.
        alive = bool(getattr(watched, "connected", False))
        if alive and connection.connected:
            connection.async_send_message(
                {
                    "id": sub_id,
                    "type": "event",
                    "event": {
                        "hub_id": hub_id,
                        "topic": msg_topic,
                        "payload": payload,
                        "qos": msg_qos,
                        "retain": retain,
                    },
                }
            )

    async def _async_subscribe_all() -> None:
        for hub in selected:
            try:
                unsub = await hub.async_subscribe(
                    topic,
                    (
                        lambda msg_topic, payload, msg_qos, retain, the_hub=hub: (
                            _async_forward(
                                the_hub,
                                the_hub.hub_id,
                                msg_topic,
                                payload,
                                msg_qos,
                                retain,
                            )
                        )
                    ),
                    qos,
                )
            except HomeAssistantError:
                # A broker that refused the subscription must not leave the
                # earlier hubs of the same call subscribed.
                _unsubscribe()
                raise
            handles.append(unsub)
            all_unsubs.append(unsub)
            on_the_wire[hub.hub_id] = unsub
        # The result goes out once the broker accepted the subscription, so a
        # caller that receives ``sub_id`` can already expect the messages.
        connection.send_result(msg["id"], {"sub_id": sub_id})

    connection.subscriptions[sub_id] = _unsubscribe
    try:
        await _async_subscribe_all()
    except HomeAssistantError as err:
        # A broker that refused the subscription (or a hub that vanished)
        # surfaces as an error frame instead of killing the connection.
        connection.subscriptions.pop(sub_id, None)
        connection.send_error(msg["id"], "home_assistant_error", str(err))


@websocket_api.require_admin
@websocket_api.async_response
async def ws_unsubscribe(
    hass: HomeAssistant, connection: websocket_api.ActiveConnection, msg: dict
) -> None:
    """Handle ``multi_mqtt/unsubscribe``."""
    sub_id = str(msg["sub_id"])
    unsubscribe = connection.subscriptions.pop(sub_id, None)
    if unsubscribe is None:
        raise HomeAssistantError(f"Unknown subscription: {sub_id}")
    unsubscribe()
    connection.send_result(msg["id"], {})
