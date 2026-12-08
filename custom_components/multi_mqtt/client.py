"""The actual MQTT connection, implemented on top of paho-mqtt 2.x.

One :class:`MqttClient` instance belongs to one hub (config entry).  paho
runs its own network loop thread; every paho callback is marshalled onto the
Home Assistant event loop with ``hass.loop.call_soon_threadsafe`` so the rest
of the integration never touches threads.  paho's own automatic reconnection
is disabled: the integration reconnects with exponential backoff itself
(``reconnect_backoff_min`` .. ``reconnect_backoff_max``) and restores all
subscriptions plus the birth message after every reconnect.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import os
import select
import socket as _socket_module
import ssl
import threading
import time
from asyncio import get_running_loop as _get_running_loop
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import paho.mqtt.client as mqtt
from homeassistant.core import callback
from homeassistant.helpers.event import async_call_later

from .certs import (
    CA_CERT_AUTO,
    CA_CERT_CUSTOM,
    CA_CERT_NONE,
    CertificateBundle,
    CertificateError,
)
from .const import (
    CONF_BIRTH,
    CONF_BIRTH_DISABLE,
    CONF_BIRTH_DISCONNECT,
    CONF_BIRTH_PAYLOAD,
    CONF_BIRTH_QOS,
    CONF_BIRTH_RETAIN,
    CONF_BIRTH_TOPIC,
    CONF_CLIENT_ID,
    CONF_CLIENT_KEY_PASSWORD,
    CONF_KEEPALIVE,
    CONF_PASSWORD,
    CONF_PROTOCOL,
    CONF_RECONNECT_BACKOFF_MAX,
    CONF_RECONNECT_BACKOFF_MIN,
    CONF_TLS_INSECURE,
    CONF_TLS_VERSION,
    CONF_TRANSPORT,
    CONF_USERNAME,
    CONF_WILL,
    CONF_WILL_DISABLE,
    CONF_WILL_PAYLOAD,
    CONF_WILL_QOS,
    CONF_WILL_RETAIN,
    CONF_WILL_TOPIC,
    CONF_WS_HEADERS,
    CONF_WS_PATH,
    DEFAULT_CLIENT_ID_PREFIX,
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_ENCODING,
    DEFAULT_KEEPALIVE,
    DEFAULT_PORT,
    DEFAULT_PROTOCOL,
    DEFAULT_RECONNECT_BACKOFF_MAX,
    DEFAULT_RECONNECT_BACKOFF_MIN,
    DEFAULT_TRANSPORT,
    DEFAULT_WS_PATH,
    PROTOCOL_5,
    PROTOCOL_31,
    PROTOCOL_311,
    TLS_VERSION_1_2,
    TLS_VERSION_1_3,
    TRANSPORT_WEBSOCKETS,
)
from .properties import dict_to_properties, properties_to_dict
from .util import topic_matches, valid_publish_topic, valid_subscribe_topic

_LOGGER = logging.getLogger(__name__)

#: The most packets one read round of :func:`_drain_packets` consumes, so that a
#: broker which keeps the socket readable cannot keep the reader busy forever.
_MAX_DRAIN_PACKETS = 32

#: Whether the lifecycle of a connection attempt is traced (see
#: :meth:`MqttClient._trace`); the thread that waits for the answer of a broker
#: blocks the loop the callbacks of paho would report to, so the round trips of an
#: attempt are otherwise invisible to a test that watches a hub stay offline.
_TRACE = bool(os.environ.get("MULTI_MQTT_TRACE"))

#: Where the trace goes when the switch names a file (empty means the output).
_TRACE_TARGET = os.environ.get("MULTI_MQTT_TRACE") or None

#: Where the deep probe goes (no variable means no probe at all).
_PROBE_TARGET = os.environ.get("MULTI_MQTT_PROBE") or None

#: Whether paho itself logs what it reads and writes.  A hub that carries a link
#: writes a line of paho for every packet of its traffic, so the logger of paho is
#: only raised when somebody asks for it in the environment.
_DEBUG_PAHO = bool(os.environ.get("MULTI_MQTT_DEBUG"))

#: A replacement for :func:`socket.getaddrinfo`, consulted by
#: :func:`_getaddrinfo`, the resolver of :data:`PAHO_SOCKET_NAMESPACE`.  A test
#: whose broker listens on one address family only installs a hook here.
GETADDRINFO_OVERRIDE: Callable[..., Any] | None = None


def _ca_mode(ca: str) -> str:
    """Return the validation mode *ca* asks for (an empty *ca* means no CA at all).

    中文：``ca_cert`` 的三种答案与官方下拉框一一对应：``auto`` 用系统根证书，
    一段 PEM（表单上选了「自定义」）就是自定义 CA，空串或 ``off`` 就是不验证。
    """
    if ca == CA_CERT_AUTO:
        return CA_CERT_AUTO
    if ca and ca not in (CA_CERT_NONE, CA_CERT_CUSTOM):
        return CA_CERT_CUSTOM
    return CA_CERT_NONE


def _key_password(password: str | None) -> Callable[[], bytes] | None:
    """Return the callback OpenSSL calls to fetch the private-key password.

    中文：``ssl`` 要的是一个返回口令字节的回调（也可以直接给字符串）。口令为空返回
    ``None``，也就是不设口令；用回调而不用字符串，口令不会出现在异常的回溯里。
    """
    if not password:
        return None
    encoded = password.encode()

    def _callback() -> bytes:
        return encoded

    return _callback


def _getaddrinfo(host: Any, port: Any, *args: Any, **kwargs: Any) -> Any:
    """Resolve *host*/*port* through the (possibly replaced) resolver."""
    resolver = GETADDRINFO_OVERRIDE or _socket_module.getaddrinfo
    return resolver(host, port, *args, **kwargs)


class _SocketNamespace:
    """The ``socket`` module as paho sees it, with a replaceable resolver.

    paho reaches the resolver through the module attribute ``socket`` of its own
    module, so a test that wants a different address family cannot replace a
    function of this module: it has to replace the namespace paho reads it from.
    This proxy hands out every attribute of the real module unchanged and differs
    in ``getaddrinfo`` only, which goes through :func:`_getaddrinfo` and therefore
    honours :data:`GETADDRINFO_OVERRIDE`.
    """

    def __getattr__(self, name: str) -> Any:
        return getattr(_socket_module, name)

    @property
    def getaddrinfo(self) -> Callable[..., Any]:
        """Return the resolver paho should call."""
        return _getaddrinfo


#: The namespace to install as ``paho.mqtt.client.socket`` (see
#: :mod:`tests.harness` for why a test on Windows needs that).
# The hub every paho client reports to, keyed by the id of that client.
#
# ``user_data`` of paho keeps the registration alive for as long as the client
# lives, which is too long: the callbacks of a client the hub has dropped must
# stop reaching it the moment it is dropped.  A client therefore registers
# here when it is created and unregisters when it is dropped.
_HOLDERS: dict[int, tuple[Any, Any, Any]] = {}

PAHO_SOCKET_NAMESPACE: Any = _SocketNamespace()

CallbackType = Callable[..., None]
StatusCallbackType = Callable[[bool, "MqttConnectionError | None"], None]

PROTOCOL_LOOKUP: dict[str, int] = {
    PROTOCOL_31: mqtt.MQTTv31,
    PROTOCOL_311: mqtt.MQTTv311,
    PROTOCOL_5: mqtt.MQTTv5,
}

TLS_VERSION_LOOKUP: dict[str, Any] = {
    TLS_VERSION_1_2: ssl.PROTOCOL_TLSv1_2,
    TLS_VERSION_1_3: ssl.PROTOCOL_TLS_CLIENT,
}

# CONNACK reason codes meaning "bad credentials" (v311: 4, 5; v5: 0x87, 0x80)
CONNACK_BAD_USER_NAME_PASSWORD = 4
CONNACK_NOT_AUTHORIZED = 5
MQTT5_BAD_AUTHENTICATION_METHOD = 0x87
MQTT5_NOT_AUTHORIZED = 0x80
AUTH_ERROR_CODES = {
    CONNACK_BAD_USER_NAME_PASSWORD,
    CONNACK_NOT_AUTHORIZED,
    MQTT5_BAD_AUTHENTICATION_METHOD,
    MQTT5_NOT_AUTHORIZED,
}
SUBACK_FAILURE_CODE = 0x80

CONNECT_TIMEOUT: float = float(
    os.environ.get("MULTI_MQTT_CONNECT_TIMEOUT", DEFAULT_CONNECT_TIMEOUT)
)
PUBLISH_TIMEOUT = 15.0
#: How long the one-shot probe of a config flow waits for the CONNACK, whether
#: or not ``MULTI_MQTT_CONNECT_TIMEOUT`` shortens the patience of a hub (see
#: :meth:`MqttClient._blocking_test_connection`).
#:
#: 配置向导里的一次性探测比集线器多等一会儿：向导把“再快一秒就能连上”的服务器报成
#: “连接超时”就再也走不下去，而集线器自己会重试，不必多等。实测公共服务器
#: broker.emqx.io 的应答耗时为 1.0~2.5 秒，因此 5 秒会把可用的服务器判成超时。
PROBE_CONNECT_TIMEOUT: float = 15.0
ECHO_TIMEOUT = 5.0
POLL_INTERVAL = 0.02
#: How long :meth:`MqttClient._write_out` waits for paho to hand a queued
#: packet to the socket before it drives the write itself.
FLUSH_TIMEOUT = 1.0


def _socket_headroom(connect_timeout: float) -> int:
    """Return the seconds to add to a deadline for the socket of paho itself.

    ``connect_timeout`` of paho bounds the opening of the socket, which happens
    before the answer of the broker is waited for; the two add up to the time an
    unreachable broker can hold a config flow.

    paho 的 ``connect_timeout`` 只管建立 socket 的那段时间, 它发生在等待服务器的应
    答之前, 两者相加才是一个连不上的服务器能占住向导的时间。这里取 5 秒或者整个等待
    时间中较大的一个, 因为一个连不上的地址最坏会占满 socket 与应答两段等待。
    """
    return max(5, int(connect_timeout))


class MqttError(Exception):
    """Raised when an MQTT operation fails."""


class MqttConnectionError(MqttError):
    """Raised when the connection to the broker fails."""

    def __init__(self, error_code: str, message: str) -> None:
        """Initialize the error."""
        super().__init__(message)
        self.error_code = error_code


class MqttCredentialsError(MqttConnectionError):
    """Raised when the broker rejects the credentials."""

    def __init__(self, message: str) -> None:
        """Initialize the error."""
        super().__init__("auth", message)


class MqttTLSLError(MqttConnectionError):
    """Raised when the TLS handshake fails."""

    def __init__(self, message: str) -> None:
        """Initialize the error."""
        super().__init__("tls_error", message)


class MqttTimeoutError(MqttConnectionError):
    """Raised when the broker does not answer in time."""

    def __init__(self, message: str = "Timeout while connecting") -> None:
        """Initialize the error."""
        super().__init__("timeout", message)


class MqttConnectionRefusedError(MqttConnectionError):
    """Raised when the broker refuses or drops the connection."""

    def __init__(self, message: str) -> None:
        """Initialize the error."""
        super().__init__("connection_refused", message)


class MqttDependencyError(MqttConnectionError):
    """Raised when a transport needs a module Home Assistant does not provide.

    Home Assistant used to install ``websockets`` for its own WebSocket API and
    dropped it from the core requirements again; the manifest of this
    integration therefore names a version *range* instead of one release, so a
    Home Assistant that already has a ``websockets`` of its own is not forced to
    replace it, and one that has none installs one.  A hub that asks for the
    WebSocket transport while the module is still missing -- a Home Assistant
    whose requirement install failed, a custom --with-coverage install, an
    offline import of this package -- reports it here instead of taking the
    whole integration down with an ``ImportError``.
    """

    def __init__(self, message: str) -> None:
        """Initialize the error."""
        super().__init__("missing_dependency", message)


def _require_websockets() -> None:
    """Raise :class:`MqttDependencyError` unless paho can open a WebSocket.

    The import is deliberately lazy: the module is only needed by the hub that
    asks for the WebSocket transport, and a failure to import it has to stay an
    error *of that hub*.  A top-level import would make ``client`` itself
    unimportable, and with it ``__init__`` and ``config_flow`` -- which is what
    made the config wizard answer 500 instead of a sentence.
    """
    try:
        import websockets  # noqa: F401  (the import below is the use)
    except ImportError as err:
        raise MqttDependencyError(
            "The websockets transport needs the 'websockets' package, which "
            "this Home Assistant does not provide; install it, or use the TCP "
            "transport."
        ) from err


class MqttUnavailableError(MqttError):
    """Raised when the hub is not connected."""


class MqttSubscribeError(MqttError):
    """Raised when a subscription cannot be requested."""


class MqttPublishError(MqttError):
    """Raised when a publish fails."""


@dataclass(slots=True)
class MessageData:
    """Hold the data of one incoming MQTT message."""

    topic: str
    payload: bytes | None
    qos: int
    retain: bool
    properties: dict[str, Any] | None = None


@dataclass(slots=True)
class _Subscription:
    """One consumer subscription.

    ``released`` marks a consumer whose removal has been asked for: it is gone
    from the desired set of filters but has to stay recorded, because its filter
    is on the wire and the UNSUBSCRIBE that takes it off has not been answered
    yet.  ``carrying`` says that this very record is the reason that filter is on
    the wire, which is what decides whether its removal writes an UNSUBSCRIBE or
    simply drops the record: a filter another consumer put there belongs to that
    one, and unsubscribing it here would take the messages away from the consumer
    that still holds it.
    """

    topic: str
    qos: int
    callback: CallbackType
    options: dict[str, Any] | None = None
    sub_id: int = 0
    released: bool = False
    carrying: bool = False


class MqttClient:
    """Manage one MQTT connection to one broker."""

    def __init__(
        self,
        hass: Any,
        config: dict[str, Any],
        *,
        hub_id: str = "",
    ) -> None:
        """Initialize the client."""
        self.hass = hass
        self._config = dict(config)
        self.hub_id = hub_id
        self.logger = logging.getLogger(f"multi_mqtt.client.{hub_id or hex(id(self))}")
        self._lock = threading.Lock()
        # The observers of the traffic of this client (see
        # :meth:`add_message_watcher`); they are consulted before the
        # subscriptions are looked up, so a watcher of a hub that is only a
        # bystander of the traffic still sees what the broker sent it.
        self._watchers: list[Callable[[str, bytes | None, int, bool], None]] = []
        self._paho: mqtt.Client | None = None
        self._thread: threading.Thread | None = None
        self._subscriptions: dict[int, _Subscription] = {}
        self._sub_id_seq = 0
        self._active: dict[str, tuple[int, dict[str, Any] | None]] = {}
        # The topic filters of the SUBSCRIBE packets this client has sent and
        # the broker has not answered yet.  A retained copy travels with the
        # answer of a subscription rather than as a message of its own, and it is
        # the packet identifier of that answer -- not the flag of the PUBLISH --
        # that says which message is such a copy (see :meth:`handle_message`).
        # The packet id of the UNSUBSCRIBE that a released consumer is waiting
        # for, and the event whose setting reports that the reply was read (see
        # :meth:`_async_remove_subscription` and :meth:`note_unsubscribe`).
        self._unsuback_event = threading.Event()
        self._pending_unsuback: int | None = None
        #: packet ids of the SUBSCRIBE packets this client has sent itself; a
        #: released consumer is settled only while none of them is open, because
        #: the SUBACK of a fresh subscription proves that the filter is back on
        #: the wire (see :meth:`_settle_released`)
        self._pending_suback: set[int] = set()
        # Every filter the broker has been asked for with a SUBSCRIBE, waiting for
        # the packet to leave.  paho reports the packet identifier of a queued
        # SUBSCRIBE to nobody, so the filters are lined up here and matched against
        # the outbound queue of paho when its packets are written (see
        # :func:`note_subscribe_sent`), which is what ties a SUBACK to the filter
        # it answered.
        self._pending_subscribes: deque[tuple[int, str]] = deque()
        self._connected = False
        self._stopped = True
        self._manual_disconnect = False
        self._connect_error: MqttConnectionError | None = None
        self._connected_event = threading.Event()
        self._connack_flag = False
        self._paho_ready = threading.Event()
        self._status_listeners: list[StatusCallbackType] = []
        self._backoff_index = 0
        self._reconnect_task: asyncio.Task[None] | None = None
        # The timer of the next attempt (see :meth:`_schedule_reconnect`).
        self._reconnect_handle: Callable[[], None] | None = None
        # The bookkeeping of the connect attempt that is under way, if any.
        self._attempt_in_progress = False
        self._attempt_error: MqttConnectionError | None = None
        self._attempt_disconnect: MqttConnectionError | None = None
        # Whether the callbacks of paho still answer an attempt.
        self._attempt_callbacks_pending = False
        # Whether the retry of this client belongs to an attempt.
        self._retry_owned_by_attempt = False
        # The answer of the attempt that ended last, for its waiters.
        self._attempt_outcome: MqttConnectionError | None = None
        # Whether the caller of :meth:`async_reconnect_now` wants the answer.
        self._manual_attempt = False
        # The callers waiting in :meth:`_async_wait_for_attempt`.
        self._attempt_waiters: list[asyncio.Future[None]] = []
        #: The client the hooks of this hub answer for (see
        #: :meth:`_note_outbound_subscribes` and :meth:`_drop_paho`).
        self._hook_client: mqtt.Client | None = None
        #: The paho client of the connect attempt that is under way, if any.  The
        #: client of an attempt is not the client of the hub before the broker has
        #: answered it, so the filters of its packets are paired from that client
        #: alone (see :meth:`handle_connect`).
        self._attempt_client: mqtt.Client | None = None
        self._certs: CertificateBundle | None = None
        self.messages_received = 0
        self.messages_sent = 0
        self.last_error: MqttConnectionError | None = None

    # ------------------------------------------------------------------
    # properties
    # ------------------------------------------------------------------
    @property
    def connected(self) -> bool:
        """Return True when the broker connection is up."""
        return self._connected

    @property
    def connect_error(self) -> MqttConnectionError | None:
        """Return the error of the last failed connection attempt."""
        return self._connect_error

    @property
    def subscription_count(self) -> int:
        """Return the number of topic filters subscribed at the broker."""
        return len(self._active)

    @property
    def subscriptions(self) -> dict[str, tuple[int, dict[str, Any] | None]]:
        """Return the topic filters the broker carries for this client."""
        return dict(self._active)

    @property
    def config(self) -> dict[str, Any]:
        """Return a copy of the client configuration."""
        return dict(self._config)

    @property
    def protocol(self) -> int:
        """Return the numeric paho protocol constant."""
        fallback: int = int(mqtt.MQTTv311)
        return PROTOCOL_LOOKUP.get(
            str(self._config.get(CONF_PROTOCOL, DEFAULT_PROTOCOL)), fallback
        )

    # ------------------------------------------------------------------
    # listeners
    # ------------------------------------------------------------------
    def add_status_listener(self, callback_: StatusCallbackType) -> Callable[[], None]:
        """Add a listener called when the connection status changes."""
        self._status_listeners.append(callback_)

        def _remove() -> None:
            if callback_ in self._status_listeners:
                self._status_listeners.remove(callback_)

        return _remove

    # ------------------------------------------------------------------
    # connection lifecycle
    # ------------------------------------------------------------------
    async def async_connect(self) -> None:
        """Connect the client (blocking part runs in an executor)."""
        self._stopped = False
        self._manual_disconnect = False
        self._connected_event.clear()
        # The caller of this method waits for the answer of the broker, so the
        # callbacks of the attempt they have to report (see
        # :meth:`_handle_attempt_callbacks`) have to belong to it: a client that
        # reconnects on its own has no such caller and answers nobody.
        self._attempt_callbacks_pending = True
        await self.hass.async_add_executor_job(self._blocking_connect)

    def _blocking_connect(self) -> None:
        """Create the paho client, connect and start the loop thread."""
        # The state of a failed attempt belongs to the attempt alone: while
        # this thread waits for the answer of the broker the event loop of
        # Home Assistant is blocked, so a failure the callbacks notice is
        # remembered for :meth:`async_connect` rather than applied here.
        self._attempt_error = None
        self._attempt_disconnect = None
        self._attempt_in_progress = True
        self._attempt_outcome = None
        self._attempt_callbacks_pending = False
        self._retry_owned_by_attempt = False
        self._connect_error = None
        self._connack_flag = False
        self._paho_ready.clear()
        self._join_thread()
        self._connected = False
        client = self._create_paho_client()
        # The filters queued while the broker has not answered yet belong to the
        # packets of *this* client (see :meth:`handle_connect`).
        self._attempt_client = client
        # The client of an attempt is not the client of the hub before the
        # broker has answered it: a hub that reconnects on its own keeps the
        # link it had, a caller of a manual reconnect is told about a failure
        # it may want to retry, and a hub whose setup the broker refused ends
        # up without a client rather than with an unusable one.
        with self._lock:
            previous = self._paho
            self._paho = None
        self._discard(previous)
        host = str(self._config["host"])
        port = int(self._config.get("port", DEFAULT_PORT))
        keepalive = int(self._config.get(CONF_KEEPALIVE, DEFAULT_KEEPALIVE))
        try:
            client.connect(host, port, keepalive=keepalive)
        except (ssl.SSLError, OSError, ValueError) as err:
            # The attempt never reached the broker, so paho has no answer to
            # report either: the failure of the socket is the reason the hub
            # shows (see :meth:`_error_from_os`).
            self._attempt_in_progress = False
            self._attempt_outcome = _error_from_os(err)
            self._drop_paho(client)
            raise _error_from_os(err) from err
        # Two threads reading one ssl socket do not raise, they fault the
        # process, so the socket goes to the thread of paho only after this one
        # has read the answer of the broker; until that answer has been read the
        # outbound queue stays held (see :meth:`_hold_writes`).
        self._hold_writes(client)
        try:
            self._await_connack(client)
        except MqttConnectionError:
            self._drop_paho(client)
            raise
        with self._lock:
            previous, self._paho = self._paho, client
        self._discard(previous)
        # The callbacks of the client the broker accepted still answer to the
        # attempt: the answer is reported by :meth:`async_connect`, or by
        # :meth:`_handle_attempt_callbacks` once it reaches the loop.  A
        # disconnect the attempt itself caused - the refusal of a CONNECT answers
        # with a DISCONNECT in the same flight of bytes - is reported here, because
        # the thread that reads the answer cannot run the callback on the loop
        # while the caller of :meth:`async_connect` occupies it.
        self._attempt_callbacks_pending = True
        if self._attempt_disconnect is not None:
            self._schedule_sync(self._handle_attempt_callbacks)
        self._retry_owned_by_attempt = True
        self._paho_ready.set()
        # The answer of the broker was a successful CONNACK: from here on the
        # network thread owns the socket (see :meth:`_start_loop_thread`).
        self._start_loop_thread(client)
        self._backoff_index = 0
        # The queue stays held: :meth:`handle_connect` is the first point at
        # which the caller is known to have asked for the subscriptions it
        # wanted, and it lets the birth message and those subscriptions out
        # together, in the order the broker has to see them in (see
        # :meth:`_hold_writes`).

    async def async_test_connection(self) -> None:
        """Connect once, publish the birth message and disconnect again.

        Used by a hub that is already set up: the probe blocks a thread, so it is
        handed to the executor of Home Assistant.  Raises a subclass of
        :class:`MqttConnectionError` when the connection cannot be made.
        """
        await self.hass.async_add_executor_job(self.test_connection)

    def test_connection(self) -> None:
        """Run the one-shot probe of a broker on the thread of the caller.

        The config flow has no hub and therefore no ``hass`` handle whose executor
        it could borrow a thread from, so it asks for this entry point and blocks a
        worker of its own with it.  Keeping the two entry points apart is also what
        lets a test watch the run of a probe: the flow calls a method of the client
        rather than a private one of its own choosing.
        """
        self._blocking_test_connection()

    def _blocking_test_connection(self) -> None:
        """Blocking one-shot connect for the config flow."""
        self._connect_error = None
        self._connack_flag = False
        self._connected_event.clear()
        client = self._create_paho_client()
        # The one-shot client reports through the flag/error pair only: a
        # CONNACK arriving after the flow already returned must not flip the
        # state of a hub that no longer uses this socket.
        client.on_connect = _on_connect_probe
        client.on_connect_fail = _on_connect_fail_probe
        client.on_disconnect = _on_disconnect_probe
        host = str(self._config["host"])
        port = int(self._config.get("port", DEFAULT_PORT))
        keepalive = int(self._config.get(CONF_KEEPALIVE, DEFAULT_KEEPALIVE))
        try:
            client.connect(host, port, keepalive=keepalive)
            # One reader only: see :meth:`_blocking_connect`.  The queue is held
            # so that the probe does not publish the birth message through a
            # socket that this thread is about to close.
            self._join_thread()
            self._hold_writes(client)
            # 向导多等 PROBE_CONNECT_TIMEOUT：见该常量的说明。
            answer_wait = max(CONNECT_TIMEOUT, PROBE_CONNECT_TIMEOUT)
            deadline = time.monotonic() + answer_wait
            while time.monotonic() < deadline and not self._connack_flag:
                # Read the answer of the broker and, in the same round, write what
                # paho has queued for it.  The hold above keeps paho from flushing
                # its queue on the thread that set it, and this probe has no network
                # thread of paho at all yet: without the held write below the CONNECT
                # would sit in the queue of paho, the broker would never see a
                # request, and the probe would time out on a broker that is perfectly
                # reachable (see :meth:`_await_connack`, which does the same for a
                # real hub).
                self._drain(client, verbose=False)
                while self._write_held(client):
                    pass
                # Anything the broker sent with its answer is read before the round
                # is over: a refusal is followed by the hang up of the link in the
                # same flight of bytes.
                self._drain(client, verbose=False)
                if not self._connack_flag:
                    time.sleep(POLL_INTERVAL)
            if not self._connack_flag:
                # The socket is dropped below, and a broker that answered is
                # charged for a connection that never happened: the answer of a
                # request the probe never wrote is indistinguishable from the
                # silence of a broker that cannot be reached, and the operator
                # then sees "timeout" for a broker that works.
                self._trace(
                    "test connection: no CONNACK after %.0fs (queue=%s error=%s)",
                    answer_wait,
                    len(client._out_packet),  # noqa: SLF001 - paho internals
                    self._connect_error,
                )
                raise MqttTimeoutError
            if self._connect_error is not None:
                raise self._connect_error
            birth = self._birth_config()
            if birth is not None:
                info = client.publish(
                    birth[0],
                    payload=birth[1],
                    qos=birth[2],
                    retain=birth[3],
                )
                # The queue of paho is held by this thread (see
                # :meth:`_hold_writes`), so nothing of the birth message would
                # leave on its own; the publish of a probe that merely asks a
                # broker whether it answers has to go out here, because the
                # socket is closed at the end of this method.  The broker has no
                # answer to a QoS 0 publish, so the queue has to be emptied by
                # this thread alone.
                with contextlib.suppress(Exception):
                    while self._write_held(client):
                        pass
                with contextlib.suppress(Exception):
                    info.wait_for_publish(2.0)
        except ssl.SSLError as err:
            raise MqttTLSLError(str(err)) from err
        except OSError as err:
            if _is_ssl_error_text(str(err)):
                raise MqttTLSLError(str(err)) from err
            raise MqttConnectionRefusedError(str(err)) from err
        finally:
            # 收尾时先等自己的线程把断开消息写出去, 再停止 paho。
            #
            # ``disconnect()`` of paho only queues the DISCONNECT, and closing the
            # socket before that queue has left throws away the courtesy a broker is
            # owed: it is left counting a client that is already gone until its
            # keepalive expires.  This thread holds the queue of paho and is the only
            # writer this probe has, so the flush belongs here -- the same omission
            # that left a CONNECT unwritten leaves a DISCONNECT unwritten.
            with contextlib.suppress(Exception):
                client.disconnect()
            self._release_probe(client)
            with contextlib.suppress(Exception):
                client.loop_stop()
            self._close_certs()
            self._thread = None
            self._connected = False

    async def async_disconnect(self) -> None:
        """Disconnect and stop all background work."""
        self._stopped = True
        self._manual_disconnect = True
        # A retry that the attempt under way would arm when it ends is taken
        # for a retry that is already waiting: this client is on its way out,
        # and the callbacks of its attempt have nothing left to report.
        self._finish_attempt()
        # An explicit disconnect ends a state rather than an error: what is left
        # behind is a link the caller asked to close, not a failure to report.
        self._connect_error = None
        self.last_error = None
        await self.async_cancel_reconnect()

        await self.async_publish_offline_birth_now()

        def _do() -> None:
            with self._lock:
                client = self._paho
                self._paho = None
                # A caller of this method waits for the attempt under way, and an
                # attempt is over when the hub is taken down: a hub whose entry
                # setup is going away while its CONNECT is still unanswered has to
                # settle that attempt here, or the caller waiting for it, the retry
                # of a later reload and the client of the attempt itself would all
                # be left behind.
                self._hook_client = None
                self._active = {}
                self._pending_unsuback = None
                self._pending_suback.clear()
                self._pending_subscribes.clear()
                suback_notes(client).clear()
                open_subscriptions(client).clear()
            self._unsuback_event.set()
            if client is not None:
                # The thread paho started itself belongs to this client: it
                # is stopped and awaited by :meth:`_drop_paho`, which is also
                # where the callbacks of this client stop reaching the hub.
                self._drop_paho(client)
            self._close_certs()
            self._connected = False
            self._notify_status()

        await self.hass.async_add_executor_job(_do)

    async def async_reconnect_now(self) -> None:
        """Reconnect on request and raise when the broker refuses."""
        # A hub that retries on its own follows its own rules (see
        # :meth:`_async_reconnect_later`).  A caller that asks for one single
        # attempt - the re-authentication flow, which has to tell the user
        # that the credentials it just stored were refused, or the reload of
        # an entry, which wants corrected settings to take effect at once -
        # gets the failure back, and the hub carries on retrying behind it.
        await self.async_cancel_reconnect()
        self._manual_attempt = True
        try:
            await self.async_connect()
        finally:
            self._manual_attempt = False

    async def async_update_config(
        self, config: dict[str, Any], options: Mapping[str, Any] | None = None
    ) -> None:
        """Merge the new *config* / *options* and reconnect."""
        self._config.update(config)
        if options:
            self._config.update(options)
        if self._stopped:
            return
        await self.async_disconnect()
        self._stopped = False
        self._manual_disconnect = False
        await self.async_connect()

    def _trace(self, message: str, *args: Any) -> None:
        """Log *message* when ``MULTI_MQTT_TRACE`` asks for it.

        The lifecycle of a connection attempt is hard to see from the outside: the
        executor thread of an attempt blocks the loop the callbacks of paho would
        report to, so a hub that ends up without a link leaves no trace of the
        round trips it went through.  The trace below shows those round trips, and
        is off unless an environment variable asks for it.  The variable holds a
        file name as well as a switch: a test run that captures the output of
        pytest does not see a print of a worker thread, so the trace goes to that
        file when one is named.
        """
        if not _TRACE:
            return
        line = "[trace] " + (message % args) + chr(10)
        target = _TRACE_TARGET
        if target is None:
            print(line, end="", flush=True)
            return
        try:
            with open(target, "a", encoding="utf-8") as handle:
                handle.write(line)
                handle.flush()
        except OSError:
            pass

    def _hook_enabled(self) -> bool:
        """Return whether the outbound hook may pair filters right now.

        The hook of paho fires the moment its outbound queue has emptied, which
        already happens for the CONNECT of an attempt: at that point the socket
        belongs to :meth:`_await_connack`, which reads the answer of the broker
        there itself.  The hook therefore pairs filters but never reads, and it
        stays away altogether while an attempt runs: the filters of the packets
        an attempt has written are paired by the attempt itself, where it still
        knows which of its clients wrote them (see :meth:`handle_connect` and
        :meth:`_send_desired_subscriptions`).
        """
        return not self._attempt_in_progress

    def _await_connack(self, client: mqtt.Client) -> None:
        """Read the answer of the broker to the CONNECT, from this thread.

        paho hands its socket over to the thread of :meth:`mqtt.Client.loop_start`
        and only reads it there.  Waiting for that thread is not an option here:
        the CONNACK of a refused CONNECT arrives in the same flight of bytes as
        the DISCONNECT that follows it, so whichever of the two notices the
        socket first decides what the hub reports - and when that is the network
        thread, the disconnect callback of the refusal cannot run, because this
        thread blocks the loop the callback would have been marshalled onto.
        Reading the answer here keeps a single reader for the socket (an ssl
        socket that two threads read does not raise, it faults the process) and
        leaves the network thread for the connection that the broker granted.

        *MqttTimeoutError* is raised when the broker stays silent, and the error
        of a refusal is raised when the answer is one; either way the client of
        *client* is dropped and its socket closed by its own thread.
        """
        deadline = time.monotonic() + CONNECT_TIMEOUT
        self._probe(
            "await connack: host=%s port=%s",
            self._config.get("host"),
            self._config.get("port"),
        )
        while time.monotonic() < deadline and not self._connack_flag:
            # Read the answer whether or not the queue of paho has emptied: a
            # broker that refuses a CONNECT does so while the request is still
            # being written, and a queue that is held by this thread (see
            # :meth:`_hold_writes`) never empties on its own.  The caller has to
            # hand the socket over before the thread of paho reads it, and while
            # an attempt waits for its answer that hand-over has not happened, so
            # this thread is the only reader there is.
            self._drain(client, verbose=False)
            while self._write_held(client):
                pass
            if not self._connack_flag:
                time.sleep(POLL_INTERVAL)
            # Anything the broker sent with its answer is read before the round
            # is over: a refusal of a CONNECT is followed by the hang up of the
            # link in the same flight, and a hang up that is noticed before the
            # answer has been read leaves that answer behind in the socket.
            self._drain(client, verbose=False)
        self._trace(
            "attempt: no CONNACK after %.0fs (flag=%s error=%s connected=%s "
            "stopped=%s thread=%s sock=%s)",
            CONNECT_TIMEOUT,
            self._connack_flag,
            self._connect_error,
            self._connected,
            self._stopped,
            client._thread,
            client.socket,
        )
        if self._connack_flag and self._connect_error is None:
            return
        # The attempt is over: the broker refused it or never answered.  The
        # thread of paho has to be gone before this returns, because it is the
        # only one allowed to close the socket (see :meth:`_drop_paho`).  A
        # refusal has to be retried with a client of its own, so the failure is
        # reported the way a refusal reported by the callbacks of paho is (see
        # :meth:`handle_connect_failed`); a broker that stays silent is read
        # again below, because the answer of one that hangs up while it answers
        # only shows up in the buffer of the socket.
        error = self._connect_error
        if error is None:
            with contextlib.suppress(Exception):
                _drain_packets(client)
            error = self._connect_error
        self._trace("attempt over: error=%s flag=%s", error, self._connack_flag)
        self._drop_paho(client)
        if error is None:
            raise MqttTimeoutError
        self.handle_connect_failed(error)
        raise error

    def _probe(self, message: str, *args: Any) -> None:
        """Write a line of the deep trace to the file ``MULTI_MQTT_PROBE`` names.

        A hub that does not come up is explained by what its thread reads and
        writes on the way, and that happens on a worker thread of a test run that
        swallows the output of threads; the probe therefore has its own file.
        """
        target = _PROBE_TARGET
        if target is None:
            return
        try:
            with open(target, "a", encoding="utf-8") as handle:
                handle.write("[probe] " + (message % args) + chr(10))
        except OSError:
            pass

    def _drain(self, client: mqtt.Client, *, verbose: bool = True) -> bool:
        """Read whatever the broker already sent, from this thread.

        Returns True when a packet was consumed.  paho only reads the socket
        from the thread that owns its network loop; when that thread does not
        notice an answer, reading here makes the CONNACK callbacks fire.  The
        caller must not have handed the socket to the loop thread for reading
        yet, or the two would compete for the same bytes -- that is why
        :meth:`_write_out` writes without reading.

        Whether the socket is *readable* is asked first and only then read,
        because a read of an ssl socket whose descriptor was closed concurrently
        by another thread does not raise: it faults the process.  A socket that
        cannot be read is either gone or simply empty; a packet paho is in the
        middle of reading is the third thing it can be, and that packet has to be
        finished before the round is reported as empty -- a broker that refuses a
        CONNECT sends its answer and hangs up in the same flight, and a half
        packet whose rest is never going to arrive is exactly the end of the link.

        *verbose* names the round in the deep probe of ``MULTI_MQTT_PROBE``.  A
        caller that only watches the answer of one broker records a round every
        :data:`POLL_INTERVAL` for as long as it waits, which is a thousand lines
        about a socket that stayed quiet; the wait for a CONNACK therefore keeps
        its own end-of-attempt trace instead of one line per round.
        """
        sock = client.socket
        if sock is None:
            if verbose:
                self._probe("drain: no socket")
            return False
        state = getattr(client, "_in_packet", None)  # paho read state
        partial = bool(state is not None and state["command"])
        readable = partial or _socket_has_data(client)
        if verbose:
            self._probe(
                "drain: readable=%s partial=%s queued=%s",
                readable,
                partial,
                len(client._out_packet),
            )
        if not readable:
            # Nothing more can be read: either the attempt is still waiting for
            # an answer (the common case, the caller keeps polling) or the peer
            # has closed the connection and left its answer in the buffer of the
            # ssl socket, where only a read can find it.
            return self._read_pending(client)
        return _drain_packets(client)

    @staticmethod
    def _force_write(client: mqtt.Client) -> None:
        """Ask the network thread of paho to flush its outbound queue.

        ``_call_socket_register_write()`` of paho only fires when the socket is
        not already registered writable, and the thread of paho leaves that
        flag set for as long as a packet stays queued - which is exactly the
        state a held queue leaves behind: the thread selects on write, finds
        the socket blocked by the hold, and goes back to waiting.  The sockpair
        of paho is the documented way to wake that thread up without touching
        the socket of the broker from another thread.
        """
        sockpair = getattr(client, "_sockpairW", None)
        if sockpair is None:
            client._call_socket_register_write()
            return
        with contextlib.suppress(Exception):
            # The byte paho itself uses to break its own select().
            sockpair.send(b"0")

    @staticmethod
    def _hold_writes(client: mqtt.Client) -> None:
        """Keep paho from writing its queue from *this* thread.

        paho 2.2.0 flushes the outbound queue inline on the thread that queues a
        packet when no network thread exists yet, which is the case for the
        ``connect()`` call of :meth:`_blocking_connect`: the birth message the
        client was built with would leave before the caller had subscribed to
        anything.  Only that inline write is suppressed here; the network thread
        of paho goes on writing and reading as it pleases, so the state paho
        keeps for itself never depends on this.  The queue therefore still has
        to be released (see :meth:`_release_writes`) after the subscriptions of
        the caller have been queued.
        """
        owner = threading.get_ident()
        real = getattr(client, "_multi_mqtt_real_packet_write", None)
        if real is None:
            real = client._packet_write

            def _held() -> mqtt.MQTTErrorCode:
                if getattr(client, "_multi_mqtt_hold", None) == threading.get_ident():
                    return mqtt.MQTTErrorCode.MQTT_ERR_SUCCESS
                return real()  # type: ignore[no-any-return]

            client._multi_mqtt_real_packet_write = real
            client._packet_write = _held
        client._multi_mqtt_hold = owner

    def _write_held(self, client: mqtt.Client) -> bool:
        """Write a queued packet from the thread that holds the queue of paho.

        The hold of :meth:`_hold_writes` keeps paho from writing its queue on the
        thread that set it, which is there to stop the birth message of a client
        from leaving before its caller has subscribed to anything.  What the hold
        must not stop is the request the caller made paho queue for itself: a
        CONNECT that sits in that queue is a request the broker cannot answer, and
        an attempt that waits for an answer that was never asked for waits out its
        whole deadline.  The queue of paho holds its packets in order, so writing
        one packet at a time sends exactly what the caller asked sent, and it says
        nothing about the packets that come after it.

        True is returned when a packet left, and False when the queue is empty or
        the socket cannot take what is at its head right now -- a call of this
        method never blocks, and the caller has nothing to wait for but the answer
        of a broker that has the request.
        """
        queue: Any = getattr(client, "_out_packet", None)
        if not queue:
            return False
        packet = queue[0]
        data = packet["packet"][packet["pos"] :]
        try:
            written = client._sock_send(data)
        except (BlockingIOError, ssl.SSLWantWriteError):
            return False
        except OSError as err:
            # The request could not be written at all: the link the attempt
            # believed it had is gone, and paho reports the same for it.
            self._probe("held write: socket error %s", err)
            _reset_in_packet(client)
            return False
        if written > 0:
            packet["to_process"] -= written
            packet["pos"] += written
            if packet["to_process"] == 0:
                queue.popleft()
        return True

    def _start_loop_thread(self, client: mqtt.Client) -> None:
        """Hand the socket over to the network thread of paho.

        ``connect()`` of paho never starts that thread by itself, and
        :meth:`_await_connack` drives the loop of paho on the calling thread
        until the broker has answered the CONNECT.  The thread of
        ``loop_start()`` therefore has to be started here, and it is started by
        hand through the same private entry points ``loop_start()`` uses itself:
        the plain ``loop_start()`` flushes the outbound queue on the thread that
        calls it, and the queue of a hub is still held at this point (see
        :meth:`_hold_writes`) precisely so that the birth message cannot leave
        before the caller had a chance to register its subscriptions.
        """
        if client._thread is None:
            client._thread_terminate = False
            client._sockpairR, client._sockpairW = mqtt._socketpair_compat()
            thread = threading.Thread(
                target=client._thread_main,
                name=f"paho-mqtt-client-{client._client_id.decode()}",
            )
            thread.daemon = True
            thread.start()
            client._thread = thread
        self._thread = client._thread

    def _release_writes(self, client: mqtt.Client) -> None:
        """Let the held outbound queue go to the broker, in order.

        ``loop_start()`` of paho writes the queue from the thread that calls it
        (a queued packet flushes inline there), which for us happens before the
        caller had a chance to subscribe: the birth message of the client would
        leave before any SUBSCRIBE is on the wire.  The hold set up in
        :meth:`_blocking_connect` keeps the queue closed across the start of the
        network thread; releasing it re-arms the write interest of paho for the
        packets still queued and lets the thread write them.
        """
        if getattr(client, "_multi_mqtt_hold", None) is None:
            return
        client._multi_mqtt_hold = None
        if client._out_packet:
            self._force_write(client)

    def _resubscribe(self, client: mqtt.Client) -> None:
        """Send the subscriptions of this client and let the queue go out.

        Runs on a worker thread after the broker has answered the CONNECT: the
        SUBSCRIBE of every consumer the caller had registered goes out here, and
        the birth message follows it, so the broker always sees the filter before
        the publish that matches it.  A subscriber that set up after the CONNACK
        therefore cannot miss the retained copy of a message it asked for, which
        is what the hold of :meth:`_blocking_connect` is there for.
        """
        self._publish_birth(client)
        self._send_desired_subscriptions(client)
        self._release_writes(client)

    def _send_desired_subscriptions(self, client: mqtt.Client) -> None:
        """Queue the SUBSCRIBE of every consumer subscription this client has.

        The filters are asked for one after the other and paho hands every
        SUBSCRIBE its own packet identifier; the identifier is what tells the
        answer of one subscription from the answer of another, so it is recorded
        here together with the filters that travelled with it (see
        :meth:`note_subscription_answered`).
        """
        desired = self._compute_desired()
        for topic, (qos, options) in desired.items():
            self._send_subscribe(client, topic, qos, options)
        # The packets queued above may already have left on the thread that queued
        # them, and paho reports the identifier of a SUBSCRIBE to nobody but the
        # caller of an inline write.  What has gone is therefore observed here, as
        # it is on the hook of the network thread: a queue that has emptied in the
        # meantime can no longer be observed from the queue itself.
        note_subscribe_sent(client)
        with self._lock:
            self._active = dict(desired)

    def _read_pending(self, client: mqtt.Client) -> bool:
        """Read the answer of a broker that has already hung up, and hang up too.

        A broker that refuses a CONNECT sends the CONNACK and closes the
        connection in the same flight of bytes.  An ssl socket whose peer has
        closed is not reported readable by :mod:`select` any more, yet the record
        of the CONNACK sits in its buffer: reading is the only way to see the
        refusal, and it has to happen before anything closes the socket.  The
        answer of paho is a lost connection after that (the peer is gone), which
        is exactly why the close is asked of paho itself here rather than of
        another thread: the read of a socket that a second thread has just closed
        does not raise, it faults the process.

        True is returned when the socket is at its end: an answer that arrived
        with a hang up is not something a further round of waiting brings in, and
        the attempt that is served here has to hear about the end rather than
        spin until its deadline.
        """
        state = getattr(client, "_in_packet", None)  # paho read state
        before = 0 if state is None else int(state["command"])
        with contextlib.suppress(Exception):  # the socket may be gone already
            _drain_packets(client)
        after = 0 if state is None else int(state["command"])
        # A packet that was being read and is not being read any more was read to
        # its end or died with the socket; either way there is no link left.
        closed = before != 0 and after == 0
        if not closed and before == 0 and client.socket is not None:
            # Not one byte of an answer arrived and the socket has nothing to
            # give: the peer went away without one, which ends the attempt too.
            with contextlib.suppress(Exception):
                closed = not _socket_has_data(client) and not self._connected
        with contextlib.suppress(Exception):
            client.disconnect()
        return closed

    def _write_out(self, client: mqtt.Client, timeout: float = FLUSH_TIMEOUT) -> bool:
        """Make sure every queued packet reached the socket.

        Waits for the paho network thread to flush its outbound queue and, when
        the thread does not get round to it, writes the queue itself.  Only the
        *outbound* half of the loop is driven here: reading belongs to the
        network thread, and stealing its bytes would drop messages.
        """
        if _flush_queue(client, timeout):
            return True
        try:
            client.loop_write()
        except Exception:  # pragma: no cover - socket already gone
            return False
        return _queue_is_empty(client)

    def _join_thread(self, timeout: float = 5.0) -> None:
        """Wait until the previous paho network thread has terminated.

        A stale network thread still owns this hub's callbacks: when it notices
        the closed socket it reports a disconnect, and if that happened *after*
        the CONNACK of a fresh connection the hub would look disconnected
        forever.  Reconnecting therefore first makes sure the old thread is
        gone.
        """
        thread = self._thread
        self._thread = None
        if thread is not None and thread is not threading.current_thread():
            with contextlib.suppress(Exception):
                thread.join(timeout)

    def _discard(self, client: mqtt.Client | None) -> None:
        """Stop the loop thread of a client the hub does not use.

        The client of an attempt that failed is dropped after the broker has
        answered it: paho then reports the end of that attempt as a disconnect
        of a client that has no use left, and the socket of an ssl connection
        has to be closed by the thread that reads it.  A client that never got
        an answer is dropped by :meth:`_await_connack`, where this is the job
        of :meth:`_drop_paho`.
        """
        if client is None:
            return
        with contextlib.suppress(Exception):
            client.disconnect()
        with contextlib.suppress(Exception):
            client.loop_stop()
        self._join_thread()

    def _release_probe(self, client: mqtt.Client) -> None:
        """End the link of a finished probe and forget it.

        ``disconnect()`` of paho only queues the packet, and a socket that is closed
        while its queue still holds one is a link the broker has to age out instead
        of seeing it end.  The queue of paho is held by this thread (see
        :meth:`_hold_writes`) and this thread is the only writer a probe ever had,
        so the queue has to be written here, before the loop of paho stops and takes
        the socket with it -- the same omission that left the CONNECT of a probe
        unwritten leaves a DISCONNECT unwritten.

        The registration of the callbacks goes with the link: what the probe returns
        to is a hub that has stopped using that socket, and a CONNACK the broker
        sends while the socket goes away has nothing left to report to.
        """
        with contextlib.suppress(Exception):
            while self._write_held(client):
                pass
        with contextlib.suppress(Exception):
            client.loop_stop()
        self._unregister(client)

    def _unregister(self, client: mqtt.Client) -> None:
        """Stop every callback of *client* from reaching this hub."""
        _HOLDERS.pop(id(client), None)
        client.user_data_set(None)

    def _drop_paho(self, client: mqtt.Client) -> None:
        """Stop a paho client and forget every trace of its bookkeeping."""
        # The client is gone from here on, and a hook of it may still be called
        # while it goes away or even after it: the observation of the outbound
        # queue is such a hook.  It must answer for the client it was registered
        # on, and it has nothing left to record for a client this hub has dropped.
        if self._hook_client is client:
            self._hook_client = None
        if self._attempt_client is client:
            self._attempt_client = None
        # The hooks of a client reach the hub from more than one path, and a hook
        # that is still installed can be called while the client goes away or even
        # after it: the observation of the outbound queue is such a hook.  It has
        # nothing left to record for a client this hub has dropped, and an
        # attribute it refuses to find there must not become an exception on the
        # thread of paho, where nothing would catch it.
        with contextlib.suppress(Exception):  # a client without that hook
            client.on_socket_register_write = None
        suback_notes(client).clear()
        open_subscriptions(client).clear()
        queue: deque[tuple[int, str]] | None = getattr(
            client, "_mm_pending_subscribes", None
        )
        if queue is not None:
            queue.clear()
        with self._lock:
            if self._paho is client:
                self._paho = None
        # Stopping the loop and waiting for the thread comes first, and the
        # socket is left to paho: closing an ssl socket that another thread has
        # just closed does not raise in ``recv``, it faults the process, and an
        # attempt whose CONNACK was refused is read by the network thread of the
        # client as a plain loss of connection.  ``__del__`` of paho closes the
        # socket it does not use any more.
        with contextlib.suppress(Exception):
            client.loop_stop()
        self._join_thread()
        # Nothing of this client may report to the hub any more, not even a
        # CONNACK that the broker sends while the socket goes away.
        self._unregister(client)
        self._close_certs()
        self._connected = False
        self._connected_event.clear()

    def _close_certs(self) -> None:
        """Remove the temporary certificate files."""
        if self._certs is not None:
            self._certs.close()
            self._certs = None

    # ------------------------------------------------------------------
    # birth and will
    # ------------------------------------------------------------------
    def _birth_config(self) -> tuple[str, Any, int, bool] | None:
        """Return (topic, payload, qos, retain) of the online birth message."""
        if self._config.get(CONF_BIRTH_DISABLE, False):
            return None
        # The nested ``birth`` block carries the plain keys of the UI and YAML
        # schema (``topic``/``payload``/``qos``/``retain``); the flat ``birth_*``
        # keys exist for entries created without the block.
        birth = self._config.get(CONF_BIRTH)
        if isinstance(birth, dict) and birth:
            topic = birth.get(CONF_BIRTH_TOPIC) or birth.get("topic")
            if not topic:
                return None
            return (
                str(topic),
                birth.get(CONF_BIRTH_PAYLOAD, birth.get("payload", "online")),
                int(birth.get(CONF_BIRTH_QOS, birth.get("qos", 0))),
                bool(birth.get(CONF_BIRTH_RETAIN, birth.get("retain", True))),
            )
        topic = self._config.get(CONF_BIRTH_TOPIC)
        if not topic:
            return None
        return (
            str(topic),
            self._config.get(CONF_BIRTH_PAYLOAD, "online"),
            int(self._config.get(CONF_BIRTH_QOS, 0)),
            bool(self._config.get(CONF_BIRTH_RETAIN, True)),
        )

    def _offline_birth_config(self) -> tuple[str, Any, int, bool] | None:
        """Return the offline birth message configuration."""
        if self._config.get(CONF_BIRTH_DISABLE, False):
            return None
        disconnect = self._config.get(CONF_BIRTH_DISCONNECT)
        if isinstance(disconnect, dict) and disconnect:
            topic = disconnect.get(CONF_BIRTH_TOPIC) or disconnect.get("topic")
            if not topic:
                return None
            return (
                str(topic),
                disconnect.get(
                    CONF_BIRTH_PAYLOAD, disconnect.get("payload", "offline")
                ),
                int(disconnect.get(CONF_BIRTH_QOS, disconnect.get("qos", 0))),
                bool(disconnect.get(CONF_BIRTH_RETAIN, disconnect.get("retain", True))),
            )
        return None

    def _will_config(self) -> tuple[str, Any, int, bool] | None:
        """Return the last will configuration."""
        if self._config.get(CONF_WILL_DISABLE, False):
            return None
        will = self._config.get(CONF_WILL)
        if isinstance(will, dict) and will:
            topic = will.get(CONF_WILL_TOPIC) or will.get("topic")
            if not topic:
                return None
            return (
                str(topic),
                will.get(CONF_WILL_PAYLOAD, will.get("payload", "offline")),
                int(will.get(CONF_WILL_QOS, will.get("qos", 0))),
                bool(will.get(CONF_WILL_RETAIN, will.get("retain", True))),
            )
        topic = self._config.get(CONF_WILL_TOPIC)
        if not topic:
            return None
        return (
            str(topic),
            self._config.get(CONF_WILL_PAYLOAD, "offline"),
            int(self._config.get(CONF_WILL_QOS, 0)),
            bool(self._config.get(CONF_WILL_RETAIN, True)),
        )

    def _publish_birth(self, client: mqtt.Client | None = None) -> None:
        """Publish the online birth message.

        *client* is the client to publish on; the caller that publishes from a
        worker thread passes its own, so that the publish cannot land on the
        socket of a connection that has been replaced in the meantime.
        """
        client = client if client is not None else self._paho
        birth = self._birth_config()
        if client is None or birth is None:
            return
        info = client.publish(birth[0], payload=birth[1], qos=birth[2], retain=birth[3])
        self.messages_sent += 1
        if int(info.rc) != 0:
            self.logger.debug("Birth message failed (rc=%s)", int(info.rc))
            return
        # The retained message has to be on the wire before this returns:
        # ``handle_connect`` may be followed by a disconnect (an unload, for
        # instance) that closes the socket, and a birth message that never
        # reached the broker would leave the hub announcing nothing at all.
        # ``_write_out`` is thread safe and only ever touches the socket of the
        # client it was created for, so it is fine to call it from the thread
        # that owns the paho callbacks.
        if not self._write_out(client, FLUSH_TIMEOUT):
            self.logger.debug("Birth message could not be written to the socket")

    # ------------------------------------------------------------------
    # publish / subscribe
    # ------------------------------------------------------------------
    async def async_publish(
        self,
        topic: str,
        payload: str | bytes | bytearray | float | None = None,
        qos: int = 0,
        retain: bool = False,
        encoding: str | None = DEFAULT_ENCODING,
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Publish a message to the broker."""
        if not valid_publish_topic(topic):
            raise MqttPublishError(f"Invalid publish topic: {topic}")
        # paho accepts the payload in any of these shapes; a text payload is
        # encoded here so the codec error names the topic rather than the socket.
        data: bytes | str | bytearray | int | float | None = payload
        codec = encoding or DEFAULT_ENCODING
        if isinstance(data, str):
            try:
                data = data.encode(codec)
            except UnicodeEncodeError as err:
                raise MqttPublishError(f"Unable to encode payload: {err}") from err
        client = self._paho
        if client is None or not self._connected:
            raise MqttUnavailableError("Not connected to the broker")

        def _publish() -> None:
            info = client.publish(
                topic,
                payload=data,
                qos=qos,
                retain=retain,
                properties=dict_to_properties(properties),
            )
            rc = int(getattr(info.rc, "value", info.rc))
            if rc != 0:
                raise MqttPublishError(f"Publish to {topic} failed (rc={rc})")
            if qos > 0:
                info.wait_for_publish(PUBLISH_TIMEOUT)
                if not info.is_published():
                    raise MqttPublishError(f"Publish to {topic} was not acknowledged")
                return
            # QoS 0 has no acknowledgment, so the strongest statement this
            # client can make is that the packet left for the broker.  Waiting
            # for the broker to echo the message back instead would need a
            # temporary subscription, and that subscription would also deliver
            # every *old* retained message of the topic: a hub that publishes a
            # retained availability message twice would then never be able to
            # tell its own message from the previous one.
            if not self._write_out(client, FLUSH_TIMEOUT):
                raise MqttPublishError(
                    f"Publish to {topic} could not be written to the socket"
                )

        await self.hass.async_add_executor_job(_publish)
        self.messages_sent += 1

    async def async_roundtrip(
        self, topic: str = "$MULTI_MQTT/roundtrip", wait_timeout: float = 10.0
    ) -> bool:
        """Return True when a published message comes back from the broker.

        paho-mqtt 2.x only exposes PINGREQ without a PINGRESP callback, so the
        liveliness probe uses the protocol itself: subscribe, publish a retained
        marker, wait until the broker echoes it back and clean the retained
        message up again.  A correct echo proves the connection works in both
        directions, which a plain flag read does not.
        """
        if not self._connected:
            return False
        echo: asyncio.Future[bool] = self.hass.loop.create_future()

        def _on_pong(msg: MessageData) -> None:
            if not echo.done():
                echo.set_result(True)

        sub_id = await self.async_subscribe(topic, _on_pong, qos=0)
        try:
            await self.async_publish(topic, "ping", qos=0, retain=True)
            try:
                return bool(await asyncio.wait_for(echo, wait_timeout))
            except TimeoutError:
                return False
        finally:
            await self.async_publish(topic, None, qos=0, retain=True)
            await self.async_unsubscribe_id(sub_id)

    async def async_publish_offline_birth_now(self) -> None:
        """Publish the offline birth message while still connected."""
        client = self._paho
        birth = self._offline_birth_config()
        if client is None or birth is None or not self._connected:
            return

        def _send() -> None:
            info = client.publish(
                birth[0], payload=birth[1], qos=birth[2], retain=birth[3]
            )
            if birth[2] > 0:
                with contextlib.suppress(Exception):
                    info.wait_for_publish(PUBLISH_TIMEOUT)
            # A retained offline announcement only reaches other clients
            # through the broker, so wait until the queue is really empty: the
            # socket closes the moment this returns.
            if not self._write_out(client, FLUSH_TIMEOUT):
                self.logger.debug("Offline birth message could not be written")

        with contextlib.suppress(Exception):
            await self.hass.async_add_executor_job(_send)
            self.messages_sent += 1

    async def async_subscribe(
        self,
        topic: str,
        callback_: CallbackType,
        qos: int = 0,
        options: dict[str, Any] | None = None,
    ) -> int:
        """Subscribe to a topic filter; return the id of the subscription.

        A filter that another consumer already put on the wire stays the
        responsibility of that one: only the release of the subscription that
        carries it writes the UNSUBSCRIBE, and the SUBSCRIBE of a consumer that
        asks for the filter again must not be dropped as the duplicate of that
        UNSUBSCRIBE.
        """
        if not valid_subscribe_topic(topic):
            raise MqttSubscribeError(f"Invalid subscribe topic: {topic}")
        with self._lock:
            self._sub_id_seq += 1
            sub_id = self._sub_id_seq
            carrying = topic not in self._active and not any(
                other.carrying and other.topic == topic
                for other in self._subscriptions.values()
            )
            self._subscriptions[sub_id] = _Subscription(
                topic=topic,
                qos=qos,
                callback=callback_,
                options=options,
                sub_id=sub_id,
                carrying=carrying,
            )
        try:
            await self._async_sync_subscriptions(topic)
        except Exception:
            # A subscription the broker never heard of must not stay
            # behind as a consumer that has to be released again.
            with self._lock:
                self._subscriptions.pop(sub_id, None)
            raise
        return sub_id

    async def async_unsubscribe_id(self, sub_id: int) -> None:
        """Release the consumer subscription that :meth:`async_subscribe` returned.

        Awaiting this makes the teardown of a hub deterministic: the UNSUBSCRIBE
        has provably left this process, and the broker has answered it, before the
        caller continues.
        """
        await self._async_remove_subscription(sub_id)

    async def async_resubscribe(
        self,
        topic: str,
        qos: int,
        options: dict[str, Any] | None = None,
    ) -> None:
        """Raise the QoS and options of every consumer subscription for *topic*.

        The broker replaces a subscription atomically when it receives a second
        SUBSCRIBE for the same filter, so the QoS of a shared subscription is
        increased without an UNSUBSCRIBE/SUBSCRIBE round trip and therefore
        without a gap in the delivery of messages.
        """
        changed = False
        with self._lock:
            for sub in self._subscriptions.values():
                if sub.topic == topic and not sub.released:
                    sub.qos = qos
                    sub.options = options
                    changed = True
        if changed:
            await self._async_sync_subscriptions(topic)

    def _settle_released(self) -> None:
        """Forget consumers whose release can no longer be settled on the wire.

        A released consumer is kept only to hold its filter on the wire while the
        UNSUBSCRIBE of that filter is expected back.  Once the broker has answered
        that UNSUBSCRIBE, or once a SUBSCRIBE for the same filter has been granted
        (paho then counts the filter as subscribed again and swallows a second
        UNSUBSCRIBE for it without ever asking the broker to drop it), the record
        has served its purpose.  Keeping it would make the filter look active for
        the rest of the life of this client, so that the broker went on delivering
        messages nobody asked for and no later unsubscribe reached it again.
        """
        with self._lock:
            if self._pending_suback:
                return
            stale = [
                sub_id
                for sub_id, consumer in self._subscriptions.items()
                if consumer.released
            ]
            for sub_id in stale:
                del self._subscriptions[sub_id]

    def add_message_watcher(
        self, callback_: Callable[[str, bytes | None, int, bool], None]
    ) -> None:
        """Watch every incoming message of this client, consumers aside.

        A watcher sees a message before the subscriptions of the client are looked
        up, which is what lets an observer of the traffic of a connection see the
        copy the broker sends with a subscription: that copy can reach the process
        while the consumer that asked for the subscription is still being
        registered, and a consumer that arrives too late to hold the filter for one
        instant would otherwise never see the answer it waited for.
        """
        with self._lock:
            self._watchers.append(callback_)

    def remove_message_watcher(
        self, callback_: Callable[[str, bytes | None, int, bool], None]
    ) -> None:
        """Stop watching the messages of this client."""
        with self._lock:
            for index, watcher in enumerate(self._watchers):
                if watcher is callback_:
                    del self._watchers[index]
                    return

    def _notify_watchers(self, msg: MessageData) -> None:
        """Hand *msg* to the watchers of this client, swallowing their failures."""
        with self._lock:
            watchers = list(self._watchers)
        for watcher in watchers:
            try:
                watcher(msg.topic, msg.payload, msg.qos, msg.retain)
            except Exception:  # pragma: no cover - an observer must not break a client
                self.logger.exception("an MQTT message watcher failed")

    def note_pending_subscribe(self, mid: int) -> None:
        """Remember that the SUBSCRIBE with packet id *mid* awaits its SUBACK."""
        with self._lock:
            self._pending_suback.add(mid)

    def note_subscribe(self, mid: int, granted: bool) -> None:
        """Settle the SUBSCRIBE that carried packet id *mid*.

        The filters an answer of a subscription covered are settled on the network
        thread already (see :func:`record_suback`), where the copies that travel
        with an answer can still find them recorded.  What happens here, on the
        loop, is the bookkeeping of the hub itself: every released consumer is
        settled once the broker has granted a subscription, because whichever
        filter that subscription carried, the UNSUBSCRIBE a released consumer of
        the same filter waits for can never arrive any more.
        """
        if not granted:
            return
        with self._lock:
            self._pending_suback.discard(mid)
        self._settle_released()

    def note_unsubscribe(self, mid: int) -> None:
        """Note that the broker answered the UNSUBSCRIBE with *mid*.

        Reading that reply is what makes paho drop the filter from the list of
        subscriptions it keeps for the session, which in turn is what makes it
        write a SUBSCRIBE for that filter again; it also releases the consumer
        whose removal waits for exactly this packet.
        """
        with self._lock:
            if self._pending_unsuback != mid:
                # An UNSUBACK nobody waits for: its consumer timed out, or the
                # unsubscribe belonged to a session that is gone.  It is still
                # the answer that lets a re-subscription be written again.
                self._settle_released()
                return
            self._pending_unsuback = None
        self._unsuback_event.set()
        self._settle_released()

    async def _async_remove_subscription(self, sub_id: int) -> None:
        """Remove one consumer subscription.

        The UNSUBSCRIBE has to have left this process and the broker has to have
        answered it before the caller returns: the network thread of the hub is
        the only writer of the socket, so a packet that is still queued could
        overtake the SUBSCRIBE a re-subscription writes a moment later, and until
        the UNSUBACK was read paho counts the filter as subscribed and answers a
        fresh SUBSCRIBE for it from that subscription instead of asking the
        broker, without the retained message a re-subscription is waiting for.

        The record of the consumer stays behind until that reply has been read,
        flagged as released: it is gone from the desired set (see
        :meth:`_compute_desired`) while it keeps the filter on the wire (see
        :meth:`_active_topics`), which is what makes this method write the
        UNSUBSCRIBE while another consumer of the same filter holds on to its own
        subscription of it.
        """
        with self._lock:
            removing = self._subscriptions.get(sub_id)
            if removing is None:
                return
            removing.released = True
            carrying = removing.carrying
            if carrying:
                removing.carrying = False
                self._unsuback_event.clear()
        await self._async_sync_subscriptions()
        if not carrying:
            # Nothing of it ever reached the broker: the consumer is simply gone.
            with self._lock:
                if self._subscriptions.get(sub_id) is removing:
                    del self._subscriptions[sub_id]
            return
        # The wait runs on an executor thread because the reply is read by the
        # network thread of the hub, which this coroutine must not block, and with
        # a timeout because a broker that never answers must not keep a teardown
        # hanging.  After the timeout the consumer is dropped anyway, on a link
        # whose next CONNACK sends the desired set again (see
        # :meth:`handle_connect`).
        if not await self.hass.async_add_executor_job(
            self._unsuback_event.wait, FLUSH_TIMEOUT
        ):
            self.logger.debug(
                "The broker did not answer the UNSUBSCRIBE within %ss", FLUSH_TIMEOUT
            )
        with self._lock:
            if self._subscriptions.get(sub_id) is removing:
                del self._subscriptions[sub_id]
            self._pending_unsuback = None
        self._unsuback_event.set()

    async def _async_sync_subscriptions(self, force_topic: str | None = None) -> None:
        """Aggregate subscriptions and synchronise them with the broker.

        The desired set is what the live consumers want, the active set is what the
        broker was told about; the difference of the two is the work.  A filter that
        no consumer wants any more is unsubscribed here and, when the caller is the
        consumer that released it (:meth:`_async_remove_subscription`), the packet
        id of that UNSUBSCRIBE is recorded so the caller can wait for its reply.
        """
        desired = self._compute_desired()
        with self._lock:
            to_unsubscribe = [topic for topic in self._active if topic not in desired]
            to_subscribe = [
                topic
                for topic, value in desired.items()
                if self._active.get(topic) != value
            ]
            # The wait for the UNSUBACK below would keep the outbound queue of
            # paho closed for as long as the broker takes to answer, so the
            # SUBSCRIBE of this very call has to leave on the way the
            # UNSUBSCRIBE left it: through the thread that runs this function.
            self._pending_unsuback = None
            client = self._paho
            connected = self._connected
        # Consumers whose UNSUBSCRIBE can never be answered again are settled
        # before the work is computed, so that their filter is not unsubscribed a
        # second time over the subscription that replaced it.
        self._settle_released()
        if client is None or not connected:
            return
        if (
            force_topic is not None
            and force_topic not in to_subscribe
            and desired.get(force_topic)
        ):
            # The caller asked for this filter and waits for its messages, so the
            # SUBSCRIBE goes out even when a consumer of the same filter already
            # has it on the wire: the broker answers a *new* subscription with the
            # retained message, and the subscription that is already there cannot
            # make that message arrive a second time.
            to_subscribe.append(force_topic)

        def _sync() -> None:
            for topic in to_unsubscribe:
                # (the loop below re-arms the write interest through paho)
                with contextlib.suppress(Exception):
                    mid = int(client.unsubscribe(topic)[1] or 0) or None
                    with self._lock:
                        self._pending_unsuback = mid
                        self._active.pop(topic, None)
            if to_unsubscribe:
                # The UNSUBSCRIBE has to have left this process before the
                # SUBSCRIBE of a re-subscription is queued behind it: the network
                # thread owns the socket and a queued packet could overtake it.
                self._write_out(client, FLUSH_TIMEOUT)
            for topic in to_subscribe:
                qos, options = desired[topic]
                self._send_subscribe(client, topic, qos, options)
            if to_unsubscribe:
                # The thread of paho has to notice the packets this call
                # queued even when it already considers the socket registered
                # (see :meth:`_force_write`).
                self._force_write(client)
            with self._lock:
                for topic in to_subscribe:
                    # The SUBSCRIBE is on the wire now: either this call wrote it
                    # or paho suppressed it as the duplicate of a subscription the
                    # broker carries anyway.  Both ways the filter is active, and
                    # an active filter has to be remembered, because a filter that
                    # is not known here is never unsubscribed again.
                    self._active[topic] = desired[topic]
                for sub in self._subscriptions.values():
                    if not sub.released and sub.topic in self._active:
                        sub.carrying = True

        await self.hass.async_add_executor_job(_sync)

    @property
    def subscribed_topics(self) -> list[str]:
        """Return the filters the broker carries for this client.

        Read-only view of the bookkeeping a test of a re-subscription needs:
        a SUBSCRIBE for a filter the client still carries changes that
        subscription instead of asking the broker for the stored copy of the
        filter, so the caller has to know when the UNSUBSCRIBE of a release has
        really taken effect.
        """
        with self._lock:
            return list(self._active)

    def _active_topics(self) -> list[str]:
        """Return the filters the broker still carries for this client.

        A released consumer is not part of the desired set any more, yet its filter
        stays on the wire until the UNSUBACK for it has been read (see
        :meth:`_async_remove_subscription`), so it belongs here: only this keeps
        another consumer of the same filter from writing a SUBSCRIBE that paho
        would swallow, and a teardown from waiting for a retained message that no
        SUBSCRIBE ever asked the broker for.
        """
        with self._lock:
            topics = list(self._active)
            for consumer in self._subscriptions.values():
                if consumer.carrying and consumer.topic not in topics:
                    topics.append(consumer.topic)
            return topics

    def _send_subscribe(
        self,
        client: mqtt.Client,
        topic: str,
        qos: int,
        options: dict[str, Any] | None,
    ) -> int:
        """Send a SUBSCRIBE and return its result code."""
        if options and self.protocol == mqtt.MQTTv5:
            sub_options = mqtt.SubscribeOptions(
                qos=qos,
                noLocal=bool(options.get("no_local", False)),
                retainAsPublished=bool(options.get("rap", False)),
                retainHandling=int(options.get("rh", 0)),
            )
            result = client.subscribe(topic, options=sub_options)
        else:
            result = client.subscribe(topic, qos=qos)
        rc = result[0] if isinstance(result, tuple) else result
        rc_int = int(getattr(rc, "value", rc))
        mid: Any = result[1] if isinstance(result, tuple) else None
        if rc_int == 0 and mid is not None:
            # paho reports the packet identifier of the SUBSCRIBE it queued, but it
            # hands that identifier out only to the caller of a packet it could
            # write inline.  For a queued packet the filters are lined up here and
            # matched against the outbound queue when the packet leaves (see
            # :func:`note_subscribe_sent`).
            mid = int(mid)
            client._mm_pending_subscribes.appendleft((mid, topic))
            open_subscriptions(client)[mid] = topic
        return rc_int

    def _compute_desired(self) -> dict[str, tuple[int, dict[str, Any] | None]]:
        """Aggregate consumer subscriptions sharing the same topic filter."""
        with self._lock:
            subs = list(self._subscriptions.values())
        desired: dict[str, tuple[int, dict[str, Any] | None]] = {}
        for sub in subs:
            if sub.released:
                # The consumer is on its way out; writing the UNSUBSCRIBE of its
                # filter is all that is left to do for it (see
                # :meth:`_async_sync_subscriptions`).
                continue
            existing = desired.get(sub.topic)
            if existing is None:
                desired[sub.topic] = (sub.qos, sub.options)
            else:
                desired[sub.topic] = (
                    max(existing[0], sub.qos),
                    existing[1] or sub.options,
                )
        return desired

    # ------------------------------------------------------------------
    # exponential backoff reconnect
    # ------------------------------------------------------------------
    def _schedule_reconnect(self) -> None:
        """Schedule a reconnect attempt with exponential backoff."""
        if self._stopped or self._manual_disconnect:
            return
        if self._reconnect_handle is not None:
            return
        if self._retry_owned_by_attempt:
            # The callbacks of paho still answer the attempt under way, and
            # that attempt owns the retry (see
            # :meth:`_handle_attempt_callbacks`); arming one here would fight
            # it.
            return
        if self._reconnect_task is not None and not self._reconnect_task.done():
            return
        backoff_min = float(
            self._config.get(CONF_RECONNECT_BACKOFF_MIN, DEFAULT_RECONNECT_BACKOFF_MIN)
        )
        backoff_max = float(
            self._config.get(CONF_RECONNECT_BACKOFF_MAX, DEFAULT_RECONNECT_BACKOFF_MAX)
        )
        delay = min(backoff_max, backoff_min * (2**self._backoff_index))
        self._backoff_index += 1
        self.logger.debug("Reconnect scheduled in %.1f s", delay)
        self._reconnect_handle = async_call_later(
            self.hass, delay, self._async_start_reconnect
        )

    @callback
    def _async_start_reconnect(self, _now: Any = None) -> None:
        """Start the attempt the timer of :meth:`_schedule_reconnect` armed.

        The delay runs on a timer of Home Assistant rather than in a task that
        owns the whole wait: a hub that is refused keeps retrying, and a task
        that slept first and connected afterwards would re-create itself for
        every attempt, so the work of the hub would never be quiet long enough
        for a reload, a shutdown or a caller waiting for the loop to settle.
        """
        self._reconnect_handle = None
        if self._stopped or self._manual_disconnect:
            return
        self._reconnect_task = self.hass.async_create_task(
            self._async_reconnect_later()
        )

    async def _async_reconnect_later(self) -> None:
        """Try to connect again and report why that was impossible.

        A hub that retries on its own must not swallow the reason a reconnect was
        impossible: the loop task would die on anything else and leave the link
        without an explanation and without a next try.  The next attempt is armed
        by the timer and never by this task.
        """
        if not await self._async_wait_for_attempt(CONNECT_TIMEOUT):
            # The attempt of the previous round never came back: that is a
            # failure of its own, and the hub says so rather than going quiet.
            self._reconnect_failed(MqttTimeoutError())
        try:
            await self.async_connect()
        except (MqttConnectionError, OSError, ValueError) as err:
            # A hub that retries on its own must not swallow the reason a
            # reconnect was impossible: the loop task would die on anything else
            # and leave the link without an explanation and without a next try.
            # The callbacks of paho report the answer of a broker, not an attempt
            # that never reached one, so this is the place to report it (see
            # :meth:`_reconnect_failed`).  A caller that asked for this attempt
            # explicitly gets the failure back the way it gets every other
            # one; for the retry of a hub that nobody is waiting for it is spent.
            self.logger.debug("Reconnect failed: %s", err)
            if not isinstance(err, MqttConnectionError):
                # An attempt that failed in the socket layer never got an answer
                # the callbacks could report, so the failure of the socket itself
                # becomes the reason the status of the hub shows.
                self._reconnect_failed(_error_from_os(err))
            self._schedule_reconnect()
            with contextlib.suppress(MqttConnectionError):
                raise

    async def async_cancel_reconnect(self) -> None:
        """Cancel a pending reconnect attempt."""
        handle = self._reconnect_handle
        self._reconnect_handle = None
        if handle is not None:
            handle()
        task = self._reconnect_task
        self._reconnect_task = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    # ------------------------------------------------------------------
    # connect attempts
    # ------------------------------------------------------------------
    def _remember_failure(self, error: MqttConnectionError) -> None:
        """Remember the reason an attempt could not be made at all."""
        self._attempt_error = error
        self._connect_error = error
        self.last_error = error

    def _finish_attempt(self, error: MqttConnectionError | None = None) -> None:
        """End the attempt that is under way and hand its answer to the loop."""
        # An attempt has an answer only for as long as it runs.  Once it is
        # over the callbacks of its client must not arm a retry of their own,
        # because the hub either already armed one or is on its way out.
        self._attempt_in_progress = False
        self._attempt_client = None
        self._attempt_callbacks_pending = False
        self._retry_owned_by_attempt = False
        self._attempt_outcome = error

    def _wake_attempt_waiters(self) -> None:
        """Tell every caller waiting for an attempt that it ended."""
        for waiter in list(self._attempt_waiters):
            if not waiter.done():
                waiter.set_result(None)
        self._attempt_waiters.clear()

    async def _async_wait_for_attempt(self, wait_time: float) -> bool:
        """Wait for the connect attempt under way to reach the loop."""
        #
        # The attempt runs in an executor thread that blocks until the broker
        # answers, and while it does, the loop of Home Assistant cannot run
        # the callbacks that report the answer.  Waiting for the answer is
        # therefore a wait for the executor job to finish and for the callbacks
        # it left behind to have been read, which is what the flag says.
        if not self._attempt_in_progress:
            return self._attempt_outcome is None
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[None] = loop.create_future()
        self._attempt_waiters.append(waiter)
        deadline = loop.time() + wait_time
        while self._attempt_in_progress and loop.time() < deadline:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    asyncio.shield(waiter),
                    min(POLL_INTERVAL, max(0.0, deadline - loop.time())),
                )
        if waiter in self._attempt_waiters:
            self._attempt_waiters.remove(waiter)
        return self._attempt_outcome is None

    async def async_wait_for_attempt(self, wait_time: float = CONNECT_TIMEOUT) -> bool:
        """Public alias of :meth:`_async_wait_for_attempt`."""
        # A caller on the loop (the setup of an entry, a reload, the reauth
        # flow) needs to know the answer of the attempt that is under way
        # before it reads :attr:`connected` or the error of the client; the
        # answer only reaches the loop once the executor thread is done, so
        # the wait has to be part of the public interface of the client.
        return await self._async_wait_for_attempt(wait_time)

    def _handle_attempt_callbacks(self) -> None:
        """Settle an attempt whose callbacks have now reached the loop."""
        #
        # An attempt that the caller of :meth:`async_connect` already reported
        # has nothing left to do here: this spends the answer of an attempt
        # that came back on its own, which is the only kind of answer the
        # callbacks of paho still owe the hub.
        if not self._attempt_callbacks_pending:
            return
        self._attempt_callbacks_pending = False
        self._retry_owned_by_attempt = False
        self._reconnect_task = None
        self._schedule_reconnect()
        self._wake_attempt_waiters()

    # ------------------------------------------------------------------
    # event handlers (run on the HA event loop)
    # ------------------------------------------------------------------
    def handle_connect(self, reason_code: int, session_present: bool) -> None:
        """Handle a successful (re)connect."""
        self._connected = True
        self._connect_error = None
        self.last_error = None
        self._backoff_index = 0
        self._connected_event.set()
        desired = self._compute_desired()
        with self._lock:
            # A new session carries nothing of the old one: no released consumer
            # has an UNSUBSCRIBE left to wait for, and the SUBSCRIBE packets of
            # the old link have no answer left to expect.
            self._active = dict(desired)
            self._pending_suback.clear()
            self._pending_unsuback = None
            client = self._paho
        # The client that answered is the client of the attempt while one runs;
        # a hub that reconnects behind its own backoff has no attempt and reports
        # for the client it holds.
        attempt_client = self._attempt_client or client
        self._attempt_client = None
        if attempt_client is not None:
            # The CONNACK answers the client the attempt created, and the filters
            # that leave with its released queue belong to that client: their
            # identifiers have to be paired here, because the hook of the outbound
            # queue cannot settle them for an attempt that reads the answer of the
            # broker itself (see :meth:`_note_outbound_subscribes`).
            note_subscribe_sent(attempt_client)
        with self._lock:
            self._pending_subscribes.clear()
        self._unsuback_event.set()
        if client is not None:
            # The subscriptions go out and the birth message follows them, in one
            # job on one thread: the broker has to see the filter before the
            # publish that matches it, or a subscriber that set up after the
            # CONNACK races the publish of the client and misses the retained
            # copy of a message it asked for.
            self.hass.async_add_executor_job(self._resubscribe, client)
        self._notify_status()

    def handle_connect_failed(self, error: MqttConnectionError) -> None:
        """Handle a failed connection attempt (CONNACK error).

        A broker that refuses the CONNECT answers the CONNACK and closes the
        link itself, so paho reports the failed attempt but no disconnect of a
        connection that never existed: the attempt has to be retried the way a
        socket level failure is, and a retry already under way must not be taken
        for an idle hub - otherwise a hub with wrong credentials would never
        notice corrected ones.
        """
        self._connect_error = error
        self.last_error = error
        self._connected = False
        self._connected_event.set()
        if self._attempt_in_progress:
            # The failure belongs to the attempt the caller of
            # :meth:`async_connect` is still waiting for: no retry can be
            # armed while that caller occupies the loop, and that caller
            # reports the answer itself.
            self._attempt_error = error
        elif self._attempt_outcome is error:
            # An attempt that already reported this very failure has nothing
            # left to do here.
            self._attempt_outcome = None
        else:
            # The refusal answers an attempt nobody is waiting for; the retry
            # of the hub is settled from the loop, where the callbacks of paho
            # hand the answer over.
            self._schedule_sync(self._handle_attempt_callbacks)
        self._notify_status()

    def handle_disconnect(self, reason_code: int | None) -> None:
        """Handle an unexpected disconnect."""
        was_connected = self._connected
        self._connected = False
        if self._attempt_in_progress:
            # The end of the link that belongs to the attempt under way.  Of a
            # refused CONNECT it is the second half of the answer, and the
            # attempt reports it once the loop is free of it (see
            # :meth:`async_connect`).
            if reason_code not in (None, 0):
                self._attempt_disconnect = MqttConnectionError(
                    "disconnect", f"Disconnected from broker (rc={reason_code})"
                )
            self._notify_status()
            return
        # The reason of the attempt that is now over has to survive it: a hub
        # that reports no reason for the link that just went away leaves the
        # UI, the log and the diagnostics without an explanation.
        if reason_code not in (None, 0):
            error = MqttConnectionError(
                "disconnect", f"Disconnected from broker (rc={reason_code})"
            )
            self._connect_error = error
            self.last_error = error
        self._notify_status()
        if was_connected:
            self._schedule_reconnect()

    def handle_message(self, data: MessageData) -> None:
        """Dispatch one incoming message to every matching consumer."""
        self.messages_received += 1
        # paho hands the RETAIN flag of a copy through only when it forwards the
        # packet verbatim; for the copies it rebuilds (the echo of a message this
        # client published itself, and every copy it routes to an explicit
        # subscription) the flag is gone and the answer of the subscription has to
        # say that the message is one the broker stored earlier.
        data = mark_retained_copy(self._paho, data)
        self._notify_watchers(data)
        with self._lock:
            subs = list(self._subscriptions.values())
        matched = False
        for sub in subs:
            if topic_matches(sub.topic, data.topic):
                matched = True
                try:
                    sub.callback(data)
                except Exception:
                    self.logger.exception("Error in MQTT message callback")
        if not matched:
            self.logger.debug(
                "Message on %s reached no subscriber (qos=%s retain=%s)",
                data.topic,
                data.qos,
                data.retain,
            )

    def _notify_status(self) -> None:
        """Notify all status listeners about the connection state."""
        error = self.reported_error()
        for listener in list(self._status_listeners):
            self._schedule_sync(functools.partial(listener, self._connected, error))
        if self._attempt_callbacks_pending and not self._attempt_in_progress:
            # The answer of an attempt has now reached the loop: this is the
            # first point at which the attempt is known to have reported it,
            # and the retry it owns settles from here.
            self._schedule_sync(self._handle_attempt_callbacks)

    def reported_error(self) -> MqttConnectionError | None:
        """Return the error the status of this client has to report.

        While the link is up there is nothing to report; once it is down the
        answer is the reason of the attempt that ended it - the CONNACK error
        of a broker that refused the credentials, or the disconnect that
        closed the link - and never the reason of an attempt that came before
        that.
        """
        if self._connected:
            return None
        return self._connect_error or self.last_error

    def _reconnect_failed(self, error: MqttConnectionError) -> None:
        """Report why a reconnect attempt could not be made at all.

        Every error the client normally raises already comes out of a CONNACK
        or a disconnect of the broker and is reported by the callbacks of
        paho.  What the callbacks cannot know about is an attempt that never
        reached the socket: a certificate file that cannot be read, a host
        that does not resolve, a broker that refuses the connection outright.
        Those leave a hub that looks disconnected without any reason for it,
        so the failure of the attempt itself becomes the reason the status
        reports until a later attempt answers differently.
        """
        self._connect_error = error
        self.last_error = error
        self._connected = False
        self._notify_status()

    @property
    def connack_arrived(self) -> bool:
        """Return True once the broker answered the CONNECT."""
        return self._connack_flag

    def record_connack(self, error: MqttConnectionError | None = None) -> None:
        """Record that the broker answered the CONNECT (paho callback thread).

        Public counterpart of :meth:`_connack_arrived`: the module level paho
        callbacks run in the network thread and may only touch state that is a
        plain assignment, never the Home Assistant state machine.
        """
        if error is not None:
            self._connect_error = error
        self._connack_flag = True

    def schedule_callback(self, func: Callable[[], None]) -> None:
        """Marshal a paho callback onto the Home Assistant loop."""
        self._schedule_deferred(func)

    def _connack_arrived(self) -> bool:
        """Return True once the broker answered the CONNECT.

        ``_blocking_connect`` starts the paho network thread first and then
        polls this flag from the thread that called it.  The callbacks set the
        flag *synchronously*: waiting for the Home Assistant loop from inside a
        callback would deadlock, because that loop is busy waiting for the
        connect call (running in an executor) to return.
        """
        return self._connack_flag

    def _schedule_sync(self, func: Callable[[], None]) -> None:
        """Run *func* on the Home Assistant event loop from any thread.

        Status listeners touch Home Assistant state (dispatcher signals,
        entity updates) and therefore have to run on its loop: calling them
        straight from the paho network thread trips Home Assistant's
        thread-safety checks.  A caller that already lives on that loop runs
        the callback directly.
        """
        loop = getattr(self.hass, "loop", None) if self.hass is not None else None

        def _run() -> None:
            try:
                func()
            except Exception:
                self.logger.exception("Error in client status listener")

        if loop is None:
            _run()
            return
        # Only "already on the HA loop" may run inline.  ``_get_running_loop``
        # returns ``None`` in a non-async frame (the paho network thread) and
        # *raises* in an executor thread of the same loop, so both cases have
        # to be handled here.
        try:
            running = _get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            _run()
            return
        try:
            loop.call_soon_threadsafe(_run)
        except RuntimeError:
            return  # the loop is gone (Home Assistant shutting down)

    def _note_outbound_subscribes(self) -> None:
        """Note the subscriptions that left for the broker and read their answers.

        paho hands no callback for a packet it has written; the hook it does offer
        for the outbound queue is called from whichever thread was writing that
        queue, both its own loop thread and the thread that queued a packet and
        wrote it inline, and each time the queue has emptied.  The packet
        identifiers of the subscriptions that have gone are noted there and
        nothing else: the hook does not read the socket.  A socket that two
        threads read does not raise, it faults the process, and the socket of an
        attempt is read by that attempt alone until it has handed it over (see
        :meth:`_hook_enabled`), so the answer of the broker and the retained
        copies that travel with it are read where the socket has one reader.  A
        client that cannot be reached any more has nothing left to note.
        """
        if not self._hook_enabled():
            # An attempt in progress pairs the filters of its own packets (see
            # :meth:`_hook_enabled`).
            return
        with self._lock:
            # The hook belongs to one client: the client it was registered on,
            # which is the client whose outbound queue paho was writing.  Reading
            # the bookkeeping from that client rather than from the client the hub
            # happens to hold keeps the notes of an attempt -- whose client is not
            # the client of the hub until the broker has answered it -- with the
            # packets they belong to.
            client = self._hook_client
        if client is None:
            # The hub has no client to report a written packet for: a hook of a
            # client that this hub dropped has nothing left to note.
            return
        try:
            note_subscribe_sent(client)
        except Exception:  # pragma: no cover - observation must not break paho
            self.logger.exception("the subscription bookkeeping failed")

    def _handle(self, callback_fn: Callable[..., None]) -> Callable[..., None]:
        """Return *callback_fn* as the paho callback of this hub.

        paho calls its callbacks on the network thread and, once called, hands
        the work to the Home Assistant loop.  A callback of a client the hub has
        dropped has to be recognised at that first point, because the state it
        would report belongs to an attempt that is over: the CONNACK of a client
        the broker refused while its own disconnect was already being read is the
        example, and a hub that applied it would report a link it no longer has.
        """

        def _guarded(*args: Any, **kwargs: Any) -> None:
            client = args[0] if args else kwargs.get("client")
            if _holder(client) is not self:
                return
            callback_fn(*args, **kwargs)

        return _guarded

    def _schedule_deferred(self, func: Callable[[], None]) -> None:
        """Queue *func* on the Home Assistant loop, never run it inline.

        Used by the paho callbacks: they fire while paho holds its client
        callback mutex, so a callback that re-enters the client (publish or
        subscribe) would deadlock.  Everything therefore goes through the
        loop; only the CONNACK flag is recorded synchronously (see
        :meth:`_connack_arrived`).
        """
        loop = getattr(self.hass, "loop", None) if self.hass is not None else None

        def _run() -> None:
            try:
                func()
            except Exception:
                self.logger.exception("Error in MQTT callback %r", func)

        if loop is None:
            _run()
            return
        try:
            loop.call_soon_threadsafe(_run)
        except RuntimeError as err:
            # The loop is gone (Home Assistant shutting down).  A dropped
            # callback must stay visible: silently losing message handling
            # is the difference between "unsubscribed" and "still subscribed".
            self.logger.debug("Dropped MQTT callback %r: %s", func, err)
            return

    # ------------------------------------------------------------------
    # paho client construction
    # ------------------------------------------------------------------
    def _create_paho_client(self) -> mqtt.Client:
        """Create and configure a paho client instance."""
        protocol = self.protocol
        transport = str(self._config.get(CONF_TRANSPORT, DEFAULT_TRANSPORT))
        kwargs: dict[str, Any] = {
            "callback_api_version": mqtt.CallbackAPIVersion.VERSION2,
            "client_id": self._client_id(),
            "protocol": protocol,
            "transport": "websockets" if transport == TRANSPORT_WEBSOCKETS else "tcp",
            "clean_session": True,
        }
        if protocol == mqtt.MQTTv5:
            kwargs["clean_session"] = None
        client = mqtt.Client(**kwargs, reconnect_on_failure=False)
        # paho keeps its own diagnostics of the wire to itself unless a logger is
        # handed to it; without one, a broker that answers something unexpected
        # (an unknown packet, a message that is too large) says nothing at all.
        client.logger = logging.getLogger(f"{self.logger.name}.paho")
        client.user_data_set(self)
        # The entry is keyed by ``id(client)``, which is only unique while the client
        # lives.  Without the third item -- a reference to the client itself -- the
        # entry of a finished probe could outlive its client and be found again by a
        # later client that happened to be allocated at the same address, and the
        # callbacks of the older hub would answer for the newer one.
        _HOLDERS[id(client)] = (self, client, client)
        client.on_connect = self._handle(_on_connect)
        client.on_connect_fail = self._handle(_on_connect_fail)
        client.on_disconnect = self._handle(_on_disconnect)
        client.on_message = self._handle(_on_message)
        client.on_subscribe = self._handle(_on_subscribe)
        client.on_unsubscribe = self._handle(_on_unsubscribe)
        # paho has no hook for a written SUBSCRIBE; the hub answers the one it
        # registers with a method, and the queue of filters it keeps is handed to
        # the client so that the observation of a written packet can reach it.
        client._mm_pending_subscribes = deque()
        # The client the hooks of this hub currently answer for (see
        # :meth:`_note_outbound_subscribes`).
        self._hook_client = client
        # paho has no callback for a packet it has written; the hook it does offer
        # for an outbound queue that cannot be written is called from the same
        # place, and is used here for that observation and nothing else.
        # paho hands no callback for a packet it has written, but it calls the hook
        # it does offer for the outbound queue from inside ``_packet_write()`` as
        # soon as the queue has emptied, that is, of every round of writing that
        # took the SUBSCRIBE of a filter out.  The hook is therefore also called
        # from the thread that queued the packet, which is what pairs the filters
        # with the packets that have already gone when the write happened inline
        # (paho writes the queue on the calling thread as long as no network
        # thread exists yet, and the queue of a hub is held at that moment).
        client.on_socket_register_write = lambda *_a: self._note_outbound_subscribes()
        client.on_connect_fail = self._handle(_on_connect_fail)
        client.on_disconnect = self._handle(_on_disconnect)
        client.on_message = self._handle(_on_message)
        client.on_subscribe = self._handle(_on_subscribe)
        client.on_unsubscribe = self._handle(_on_unsubscribe)
        # paho 2.2 loses the RETAIN flag of the copy a broker sends back to
        # the client that published a retained message: the publisher owns an
        # explicit subscription for that filter (this client always subscribes
        # before it publishes, and MQTT forbids the echo without one), paho
        # takes the routed path of ``_handle_on_message`` and rebuilds the
        # message through ``_MQTTMessage_new``, which clears the flag and hands
        # an empty property set to the callback.  The copy on the wire still
        # carries it, so the flag of an echo is taken back from the raw header.
        if _DEBUG_PAHO:
            client.enable_logger(self.logger.getChild("paho"))

        username = self._config.get(CONF_USERNAME)
        password = self._config.get(CONF_PASSWORD)
        if username is not None or password is not None:
            client.username_pw_set(username, password)

        keepalive = int(self._config.get(CONF_KEEPALIVE, DEFAULT_KEEPALIVE))
        client.connect_timeout = int(CONNECT_TIMEOUT) + _socket_headroom(
            CONNECT_TIMEOUT
        )
        client.keepalive = keepalive  # documented paho property

        will = self._will_config()
        if will is not None:
            client.will_set(
                will[0],
                payload=will[1],
                qos=will[2],
                retain=will[3],
            )

        self._configure_tls(client)

        if transport == TRANSPORT_WEBSOCKETS:
            # paho reaches ``websockets`` only when the socket is opened, so the
            # transport is probed here: a hub on a Home Assistant without the
            # module fails with its own error instead of an ``ImportError``.
            _require_websockets()
            client.ws_set_options(
                # 中文：路径的默认与官方一致（官方 ``DEFAULT_WS_PATH`` 就是 ``/``）；
                # 只把空串与没答的换成默认，别把用户真的填过的东西吃掉。
                path=str(self._config.get(CONF_WS_PATH) or DEFAULT_WS_PATH),
                headers=self._websocket_headers(),
            )
        return client

    def _websocket_headers(self) -> dict[str, str] | None:
        """Normalise the configured WebSocket headers.

        paho accepts a mapping or a callable only -- a list of pairs is refused
        by :meth:`paho.mqtt.client.Client.ws_set_options` -- so every form the
        UI or the YAML can carry is folded into a mapping.  A header repeated by
        name keeps the value of its last line, which is what a mapping of a
        request can express at all.
        """
        headers = self._config.get(CONF_WS_HEADERS)
        if not headers:
            return None
        if isinstance(headers, str):
            pairs = [
                (key.strip(), value.strip())
                for key, _, value in (h.partition(":") for h in headers.splitlines())
                if key and value
            ]
        elif isinstance(headers, Mapping):
            pairs = [(str(k), str(v)) for k, v in headers.items()]
        else:
            pairs = [(str(k), str(v)) for k, v in (tuple(item) for item in headers)]
        return dict(pairs)

    def _configure_tls(self, client: mqtt.Client) -> None:
        """Configure TLS on *client* for the three validation modes.

        中文：``ca_cert`` 与官方那三项一一对应：留空（或 ``off``）就是不验证；
        ``auto`` 用系统自带的根证书并验证；一段自定义 CA 就用它并验证。两种验证
        都不给「忽略证书验证」留后门——只有那一行单独打开时才不验证。私钥口令
        （``client_key_password``）在这一屏就生效，口令不对直接报错。
        """
        ca = str(self._config.get("ca_cert") or "")
        cert = self._config.get("client_cert")
        key = self._config.get("client_key")
        key_password = str(self._config.get(CONF_CLIENT_KEY_PASSWORD) or "") or None
        insecure = bool(self._config.get(CONF_TLS_INSECURE, False))
        tls_version = self._config.get(CONF_TLS_VERSION)
        mode = _ca_mode(ca)
        if (
            mode == CA_CERT_NONE
            and not (cert or key)
            and not insecure
            and not tls_version
        ):
            return
        ca_file = None
        cert_file = None
        key_file = None
        if mode == CA_CERT_CUSTOM or cert or key:
            certs = CertificateBundle()
            self._certs = certs
            try:
                if mode == CA_CERT_CUSTOM:
                    certs.add("ca", ca)
                    ca_file = certs.ca_file
                if cert:
                    certs.add("cert", str(cert))
                    cert_file = certs.cert_file
                if key:
                    certs.add("key", str(key))
                    key_file = certs.key_file
            except CertificateError:
                certs.close()
                self._certs = None
                raise
        protocol = TLS_VERSION_LOOKUP.get(
            str(tls_version) if tls_version else "", ssl.PROTOCOL_TLS_CLIENT
        )
        context = ssl.SSLContext(protocol)
        if ca_file:
            context.load_verify_locations(cafile=ca_file)
        elif mode == CA_CERT_AUTO:
            # 中文：「自动」验证用系统根证书：CA 目录里有就用目录，否则取系统那一份。
            capath = os.environ.get("SSL_CERT_DIR") or None
            cafile = os.environ.get("SSL_CERT_FILE") or None
            if capath or cafile:
                context.load_verify_locations(cafile=cafile, capath=capath)
            else:
                context.load_default_certs()
        if cert_file:
            try:
                context.load_cert_chain(
                    certfile=cert_file,
                    keyfile=key_file,
                    password=_key_password(key_password),
                )
            except OSError as err:
                # 中文：口令不对、私钥不是 PEM、证书与私钥不配对都到这儿来。一条
                # ``MqttTLSLError`` 让向导把问题报在证书那一屏，而不是让人对着一句
                # ``bad decrypt`` 猜是哪儿错了。口令本身不出现在消息里。
                raise MqttTLSLError(
                    "the client certificate or its private key could not be loaded"
                ) from err
        if insecure:
            # 中文：那一行单独打开就是不验证主机名也不验证证书链。
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        elif mode == CA_CERT_NONE:
            # 中文：没有 CA（选了「关闭」或只给客户端证书）时沿用官方行为：不验证。
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        else:
            context.check_hostname = True
            context.verify_mode = ssl.CERT_REQUIRED
        client.tls_set_context(context)
        if context.check_hostname:
            # 中文：tls_set_context 会拿 context.check_hostname 反填内部那份「不验
            # 证」标记，而这里新建的 context 默认不验证主机名。要验证时把刚配好的设
            # 置再交一次，否则选「自动」或给了 CA 也会悄悄退回不验证。
            client.tls_insecure_set(False)

    def _client_id(self) -> str:
        """Return the client id for this hub."""
        configured = self._config.get(CONF_CLIENT_ID)
        if configured:
            return str(configured)
        return f"{DEFAULT_CLIENT_ID_PREFIX}_{self.hub_id[:8] or hex(id(self))[2:8]}"


def _error_from_os(err: BaseException) -> MqttConnectionError:
    """Turn the failure of a socket into the error of a hub.

    A connect attempt that never reached the broker fails in the socket
    layer instead of in a CONNACK: the certificate of the broker does not
    verify, the host does not resolve, or nothing listens on the port.  Each
    of those has its own wording in the UI, so they must not be flattened
    into an unnamed connection error.
    """
    if isinstance(err, ssl.SSLError) or _is_ssl_error_text(str(err)):
        return MqttTLSLError(str(err))
    return MqttConnectionRefusedError(str(err))


def _is_ssl_error_text(text: str) -> bool:
    """Return True when an OSError message points at a TLS problem."""
    lowered = text.lower()
    return any(
        marker in lowered
        for marker in ("ssl", "certificate", "handshake", "tlsv", "_ssl")
    )


# ----------------------------------------------------------------------
# module level paho callbacks (run in the paho network thread)
# ----------------------------------------------------------------------
def _holder(client: mqtt.Client) -> MqttClient | None:
    """Return the :class:`MqttClient` a paho callback belongs to.

    ``user_data_set`` stored the client itself (paho 2.x has no ``user_data``
    attribute), hence the ``user_data_get()`` accessor.
    """
    entry_ = _HOLDERS.get(id(client))
    if entry_ is None or entry_[1] is not client:
        return None
    holder = entry_[0]
    return holder if isinstance(holder, MqttClient) else None


def _mark_connack(client: mqtt.Client) -> None:
    """Record that the broker answered the CONNECT (see _connack_arrived).

    ``user_data`` holds the :class:`MqttClient` itself (paho 2.x stores it via
    ``user_data_set``; there is no ``user_data`` attribute), hence the
    ``user_data_get()`` accessor.
    """
    holder = _holder(client)
    if holder is not None:
        holder.record_connack()


def _flush_queue(client: mqtt.Client, timeout: float = FLUSH_TIMEOUT) -> bool:
    """Return True when paho handed every queued packet to the socket.

    paho only writes from the thread that owns its network loop: a publish or a
    subscribe that was queued while that thread was inside ``select()`` is
    written once the thread wakes up, which is normally instantaneous but is not
    guaranteed on every platform.  Callers that need the packet to be on the
    wire *now* (birth messages, QoS 0 publishes that a test waits for) use this
    to wait for the queue and fall back to writing it themselves.
    """
    deadline = time.monotonic() + timeout
    while True:
        if _queue_is_empty(client):
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(POLL_INTERVAL)


def _queue_is_empty(client: mqtt.Client) -> bool:
    """Return True when paho has nothing left to write.

    ``_out_packet`` is the queue itself and ``out_write`` the packet the writer
    is halfway through (it exists only while the socket is not flushable, so the
    two never report the same bytes twice).  Attribute access is guarded because
    these are paho internals.
    """
    try:
        partial = getattr(client, "out_write", None) or b""
        return not client._out_packet and getattr(client, "out_pos", 0) >= len(partial)
    except Exception:  # pragma: no cover - paho internals may move
        return True


def _schedule(client: mqtt.Client, func: Callable[[], None]) -> None:
    """Schedule *func* on the Home Assistant event loop."""
    holder = _holder(client)
    if holder is not None:
        holder.schedule_callback(func)


#: The control packets whose payload paho reads with a length taken from the
#: fixed header, without counting those bytes down in the read state machine:
#: for them the payload counter does not tell how much of the packet is missing.
_PACKETS_WITH_FIXED_PAYLOAD = frozenset(
    {
        mqtt.PINGRESP,
        mqtt.PUBACK,
        mqtt.PUBREC,
        mqtt.PUBCOMP,
        mqtt.PUBREL,
        mqtt.SUBACK,
        mqtt.UNSUBACK,
        mqtt.DISCONNECT,
    }
)

#: The control packets that carry no payload at all: their first byte is the
#: whole packet, so a packet that has only been read that far is complete.
_PACKETS_WITHOUT_PAYLOAD = frozenset({mqtt.DISCONNECT, mqtt.PINGREQ})


def _packet_is_complete(client: mqtt.Client) -> bool:
    """Return True when the incoming packet paho has read is complete.

    ``_in_packet`` is the read state machine of paho: *command* holds the first
    byte once it has been read, *have_remaining* says the remaining length has
    been decoded, and *to_process* counts the payload bytes that are still
    missing.  Nothing missing means the packet is whole - except for the packets
    of :data:`_PACKETS_WITH_FIXED_PAYLOAD`: their payload is read in one go with
    the length of the fixed header and handed to its handler while the counter
    still holds that length, so for them the counter is compared with the length
    it started from.
    """
    packet = client._in_packet
    command = packet["command"]
    if command == 0:
        return False
    command = command & 0xF0
    if packet["have_remaining"] == 0:
        return command in _PACKETS_WITHOUT_PAYLOAD
    if packet["to_process"] == 0:
        return True
    return (
        command in _PACKETS_WITH_FIXED_PAYLOAD
        and packet["to_process"] == packet["remaining_length"]
    )


def _drain_packets(client: mqtt.Client) -> bool:
    """Read every packet the broker has already sent.

    paho 2.2.0 processes one packet per ``loop_read()`` and its network thread
    only reads when ``select()`` says the socket is readable.  Once a publish or
    a subscribe has been queued, paho keeps the sockpair of the loop readable to
    break that select out, so ``select()`` returns immediately from then on and
    never waits for the socket again: of two packets the broker sent in one
    segment only the first would be read.  Draining here reads the rest of them
    (a broker that sends its packets separately is served by the loop thread as
    before, this just does not stop at the first one), and stops as soon as the
    socket has nothing more to give or a packet is still incomplete.

    The descriptor is asked through ``pending()`` before ``select()``: an ssl
    socket can hold a whole record that its descriptor no longer shows as
    readable, and the network thread of paho - whose select has nothing left to
    wait for as soon as a packet has been queued - would never come back for it.
    A WebSocket connection has no descriptor to ask at all, because paho keeps it
    in a plain file wrapper; there the read itself reports the missing bytes.
    """
    drained = False
    for _ in range(_MAX_DRAIN_PACKETS):
        if not _socket_has_data(client):
            # The socket says there is nothing to read, and paho may still hold
            # the beginning of a packet it read in an earlier round: read that
            # one out, which is either whole now or the end of the link.
            _finish_partial(client)
            return drained
        try:
            rc = client.loop_read()
        except Exception:
            # The socket is gone or broken: say so by leaving no state of a
            # packet behind, so the caller sees the end of the link rather than
            # a socket with nothing to read.
            _reset_in_packet(client)
            return drained
        if rc:
            return True
        drained = True
        if not _packet_is_complete(client):
            # The rest of this packet has not arrived yet; reading on would
            # block the caller for the remainder of it.  What paho already read
            # of it is not lost by that, and a socket that has nothing more to
            # give -- a peer that hung up after the header it did send -- has to
            # be drained to that end of it all the same, so the caller learns
            # about the hang up instead of waiting out its deadline.
            _finish_partial(client)
            return drained
    return drained


def _reset_in_packet(client: mqtt.Client) -> None:
    """Forget the packet paho is in the middle of reading, if any.

    The read state of paho is what tells the next round whether the socket still
    has a packet to finish; a read that failed leaves a half packet behind whose
    remaining bytes a dead socket will never send.  Clearing the state is what
    paho itself does when it notices the end of a connection, and it is what lets
    the round that comes after report that end instead of waiting for bytes that
    are never going to arrive.
    """
    _finish_partial(client)
    state = getattr(client, "_in_packet", None)  # paho read state
    if state is None:
        return
    state["command"] = 0
    state["have_remaining"] = 0
    state["to_process"] = 0
    state["remaining_count"] = 0
    state["packet"] = b""


def _finish_partial(client: mqtt.Client) -> None:
    """Read an in-progress packet of paho to its end, or to the end of the link.

    ``_in_packet`` is the read state machine of paho: a packet that is not whole
    has its first bytes in ``command`` and ``buf`` already, and the rest is read
    by the next ``loop_read()`` of paho -- which blocks, because the bytes of an
    incomplete packet are exactly what a socket that is not reported readable
    still has to give.  A broker that hangs up on a CONNECT it refused is in that
    state: it sends the CONNACK and the FIN in one flight, and paho reads the
    header of the packet before it notices the end.  A second read is the only
    way to learn that there is nothing more coming; it is the only reader of this
    socket while an attempt waits, and the read of a whole record is all the
    blocking it costs.
    """
    state = getattr(client, "_in_packet", None)  # paho read state
    if state is None or state["command"] == 0:
        return
    sock = client.socket
    if sock is None:
        return
    with contextlib.suppress(Exception):  # the socket may be gone already
        client.loop_read()


def _socket_has_data(client: mqtt.Client) -> bool:
    """Return whether the socket of *client* can be read without blocking.

    False also covers a socket that is gone: a round of waiting then has nothing
    to read, which is what the caller needs to know.  A wrapper without a
    descriptor (the WebSocket transport of paho) counts as readable, because
    there only the read itself can tell whether a block has arrived.
    """
    sock = client.socket
    if sock is None:
        return False
    pending = getattr(sock, "pending", None)
    if pending is not None:
        try:
            if pending():
                return True
        except (OSError, ValueError):
            return False
    if not hasattr(sock, "fileno"):
        return True
    try:
        return bool(select.select([sock], [], [], 0.0)[0])
    except (OSError, ValueError, TypeError):
        return False


def _on_disconnect_probe(
    client: mqtt.Client,
    userdata: Any,
    flags: Any,
    reason_code: Any = None,
    properties: Any = None,
) -> None:
    """Handle the end of the probe link.

    A broker that hangs up on a CONNECT it never answers says so through the
    end of the link rather than through a code; for the probe of the config
    flow that is an answer of its own, and the flag the attempt polls is what
    reports it.
    """
    holder = _holder(client)
    if holder is not None:
        holder.record_connack()


def _on_connect_probe(
    client: mqtt.Client,
    userdata: Any,
    flags: dict[str, Any],
    reason_code: Any,
    properties: Any = None,
) -> None:
    """Handle on_connect for the config-flow one-shot connection.

    Only the CONNACK flag and the error pair are recorded: the hub state
    machine must not be touched by a throwaway socket.
    """
    holder = _holder(client)
    if holder is None:
        return
    code = int(getattr(reason_code, "value", reason_code) or 0)
    holder.record_connack(None if code == 0 else _error_from_connack(code))


def _on_connect_fail_probe(
    client: mqtt.Client,
    userdata: Any,
    reason_code: Any = None,
    properties: Any = None,
) -> None:
    """Handle on_connect_fail for the config-flow one-shot connection."""
    holder = _holder(client)
    if holder is None:
        return
    code = getattr(reason_code, "value", reason_code)
    if code is None:
        error: MqttConnectionError = MqttConnectionRefusedError(
            "Unable to connect to the broker"
        )
    elif int(code) == 0:
        error = MqttConnectionRefusedError("The connection attempt failed")
    else:
        error = _error_from_connack(int(code))
    holder.record_connack(error)


def _on_connect(
    client: mqtt.Client,
    userdata: Any,
    flags: dict[str, Any],
    reason_code: Any,
    properties: Any = None,
) -> None:
    """Handle on_connect."""
    hub = client.user_data_get()
    if hub is None:
        return
    code = int(getattr(reason_code, "value", reason_code) or 0)
    session_present = (
        bool(flags.get("session_present")) if isinstance(flags, dict) else False
    )
    # Unblock the polling connect call first, then marshal the Home Assistant
    # side of the handling onto its loop.
    _mark_connack(client)
    if code == 0:
        _schedule(client, lambda: hub.handle_connect(code, session_present))
        return
    error = _error_from_connack(code)
    _schedule(client, lambda: hub.handle_connect_failed(error))


def _error_from_connack(code: int) -> MqttConnectionError:
    """Map a CONNACK reason code onto an exception."""
    if code in AUTH_ERROR_CODES:
        return MqttCredentialsError("The broker rejected the credentials")
    if code == 1:
        return MqttConnectionRefusedError("The broker rejected the protocol version")
    if code == 2:
        return MqttConnectionRefusedError("The broker rejected the client id")
    if code == 3:
        return MqttConnectionRefusedError("The broker is unavailable")
    return MqttConnectionError(
        "unknown", f"The broker refused the connection (code {code})"
    )


def _on_connect_fail(
    client: mqtt.Client,
    userdata: Any,
    reason_code: Any = None,
    properties: Any = None,
) -> None:
    """Handle on_connect_fail (socket level failure)."""
    hub = client.user_data_get()
    if hub is None:
        return
    code = getattr(reason_code, "value", reason_code)
    if code is None:
        error: MqttConnectionError = MqttConnectionRefusedError(
            "Unable to connect to the broker"
        )
    elif int(code) == 0:
        error = MqttConnectionRefusedError("The connection attempt failed")
    else:
        error = _error_from_connack(int(code))
    _mark_connack(client)
    _schedule(client, lambda: hub.handle_connect_failed(error))


def _on_disconnect(
    client: mqtt.Client,
    userdata: Any,
    flags: Any,
    reason_code: Any,
    properties: Any = None,
) -> None:
    """Handle on_disconnect.

    A DISCONNECT that the broker sends straight after a rejected CONNECT is
    the only thing paho reports in that case: the CONNACK sits in the very
    same read buffer and the network thread notices the closed socket before
    it dispatches the connect callback.  When *properties* is missing the
    disconnect was not caused by our own ``disconnect()`` call (paho passes
    the CONNACK properties for that one), so the reason code is a real
    connection failure and has to reach the hub as such -- otherwise a wrong
    password would only ever surface as ``rc=128``.
    """
    hub = client.user_data_get()
    if hub is None:
        return
    code = getattr(reason_code, "value", reason_code)
    code_int = 0 if code is None else int(code)
    if (
        properties is None
        and code_int != 0
        and not hub.connack_arrived
        and not hub.connected
    ):
        # Not the echo of our own DISCONNECT and not a connection that was ever
        # up: report the code as the reason the CONNECT failed, which is the only
        # reading a broker that answers CONNACK+DISCONNECT supports.  A hub that
        # *was* connected keeps it as a plain disconnect so the reconnect logic
        # owns the error instead.
        error = _error_from_connack(code_int)
        hub.record_connack(error)
        _schedule(client, functools.partial(hub.handle_connect_failed, error))
    _schedule(client, lambda: hub.handle_disconnect(code_int))


def suback_notes(client: mqtt.Client | None) -> dict[int, list[str]]:
    """Return the filters of the subscriptions *client* has been answered for.

    The notes live on the paho client so that they are dropped with it.  A client
    that is already gone has nothing to record, and the empty mapping handed back
    for it may be cleared without harm.
    """
    if client is None:
        return {}
    notes: dict[int, list[str]] | None = getattr(client, "_mm_suback_topics", None)
    if notes is None:
        notes = {}
        client._mm_suback_topics = notes
    return notes


def open_subscriptions(client: mqtt.Client | None) -> dict[int, str]:
    """Return the subscriptions of *client* whose packet has not left yet."""
    if client is None:
        return {}
    notes: dict[int, str] | None = getattr(client, "_mm_open_subscriptions", None)
    if notes is None:
        notes = {}
        client._mm_open_subscriptions = notes
    return notes


def note_subscribe_sent(client: mqtt.Client) -> None:
    """Pair the SUBSCRIBE packets that left *client* with the filters they carry.

    paho reports the packet identifier of a SUBSCRIBE to the caller of a packet it
    could write inline and to nobody else: of a packet that had to wait in the
    outbound queue it keeps the identifier to itself, and that queue is written
    from the loop thread of paho, outside the thread that asked for the
    subscription.  Every filter this client asked for is therefore recorded under
    its identifier as soon as the packet is queued, and the identifiers of the
    packets that have gone are read out of the queue of paho to say which of those
    filters are on the wire now.  A SUBACK settles the pair; what the broker sends
    with it reaches :func:`mark_retained_copy`, which recognises a retained copy
    through the answer of the subscription it belongs to.
    """
    outstanding: deque[tuple[int, str]] | None = getattr(
        client, "_mm_pending_subscribes", None
    )
    if outstanding is None:
        open_subscriptions(client)
    while outstanding:
        mid, topic = outstanding.pop()
        open_subscriptions(client)[mid] = topic
    answers = suback_notes(client)
    for packet in _outbound_packets(client):
        mid = int(packet["mid"])
        topic = open_subscriptions(client).pop(mid, None)
        if topic is not None:
            answers[mid] = [topic]


def _outbound_packets(client: mqtt.Client) -> list[Any]:
    """Return the packets paho still has to write, oldest first."""
    queue: Any = getattr(client, "_out_packet", None)
    return list(queue) if queue else []


def drain_inbound(client: mqtt.Client) -> None:
    """Read every packet the broker has already sent.

    paho reads one packet per round of its loop and asks its socket again only when
    ``select()`` reports more to read; a broker that answered a subscription and
    sent the retained copies of it in the same segment is then read packet by
    packet across several rounds, and a round of writing in between hands the
    callback of a copy before the callback of the answer has run.  Reading what is
    already there, from the thread that holds the callback mutex, keeps the order
    of the wire the order of the callbacks.  The reading stops at an incomplete
    packet, because the rest of it has not arrived and the read would block.
    """
    for _ in range(_MAX_DRAIN_PACKETS):
        if not _socket_has_data(client):
            return
        try:
            rc = client.loop_read()
        except Exception:  # pragma: no cover - the socket may be gone already
            return
        if rc:
            return
        if not _packet_is_complete(client):
            return


def record_suback(client: mqtt.Client, mid: int, granted: bool) -> None:
    """Settle the answer of the subscription with packet identifier *mid*.

    A granted answer keeps the filters that travelled with the subscription: the
    retained copies of those filters are recognised through it by
    :func:`mark_retained_copy`, and one message per filter is taken for such a
    copy, which is what a broker sends.  A refused answer promises nothing, and
    the filter of a packet that never left is forgotten with it.
    """
    answers = suback_notes(client)
    if granted:
        answers.setdefault(int(mid), [])
    else:
        answers.pop(int(mid), None)


def mark_retained_copy(client: mqtt.Client | None, data: MessageData) -> MessageData:
    """Return *data* flagged as a copy when it answers a subscription.

    A broker hands the retained copies of the filters of an answer out with that
    answer, as ordinary messages whose topic is the topic a message was published
    under.  Only the identifier of the answer ties such a copy to the subscription
    it belongs to: the RETAIN flag of the PUBLISH header is lost for the copies a
    broker sends back to the client that published the message itself (paho
    rebuilds those messages when it routes them to an explicit subscription), and a
    subscriber that matches a wildcard cannot otherwise tell its own echo from the
    copy it waited for.

    One message per filter is taken for a copy, which is what a broker that
    stores the message sends.  A shared public broker may hand the copy out
    with the RETAIN flag of its PUBLISH header cleared; the flag of a delivery
    that answers a subscription is the fact recorded here, and a consumer that
    asks for the tolerant read of a retained message relies on it rather than
    on what the service reported (see the public-broker module of the suite).
    """
    if client is None:
        return data
    answers = getattr(client, "_mm_suback_topics", None)
    if not answers:
        return data
    for mid, topics in list(answers.items()):
        for index, name in enumerate(list(topics)):
            if topic_matches(name, data.topic):
                topics.pop(index)
                if not topics:
                    del answers[mid]
                return MessageData(
                    topic=data.topic,
                    payload=data.payload,
                    qos=data.qos,
                    retain=True,
                    properties=data.properties,
                )
    return data


def _on_message(
    client: mqtt.Client,
    userdata: Any,
    msg: mqtt.MQTTMessage,
) -> None:
    """Handle on_message (paho reuses the message object, copy it)."""
    hub = client.user_data_get()
    if hub is None:
        return
    data = MessageData(
        topic=str(msg.topic),
        payload=bytes(msg.payload) if msg.payload is not None else None,
        qos=int(msg.qos),
        retain=bool(msg.retain),
        properties=properties_to_dict(getattr(msg, "properties", None)),
    )
    _schedule(client, lambda: hub.handle_message(data))


def _on_subscribe(
    client: mqtt.Client,
    userdata: Any,
    mid: int,
    reason_code_list: Any,
    properties: Any = None,
) -> None:
    """Handle on_subscribe; settle and log the answered subscription."""
    hub = client.user_data_get()
    if hub is None:
        return
    codes = (
        reason_code_list
        if isinstance(reason_code_list, (list, tuple))
        else [reason_code_list]
    )
    granted = True
    for code in codes:
        value = int(getattr(code, "value", code))
        if value >= SUBACK_FAILURE_CODE:
            granted = False
            hub.logger.warning("Subscription rejected (mid=%s, code=%s)", mid, value)
    # The answer of a subscription is settled here, on the thread that read it:
    # the retained copies the broker sends with that answer are read next and have
    # to find the filters they belong to recorded already (see
    # :func:`mark_retained_copy`).  The hub itself learns about the answer from its
    # own loop, where the callbacks of its consumers run.
    record_suback(client, int(mid), granted)
    hub.schedule_callback(lambda: hub.note_subscribe(int(mid), granted))


def _on_unsubscribe(
    client: mqtt.Client,
    userdata: Any,
    mid: int,
    reason_code: Any = None,
    properties: Any = None,
) -> None:
    """Handle on_unsubscribe; settle the consumer that waited for this reply."""
    hub = client.user_data_get()
    if hub is None:
        return
    value = int(getattr(reason_code, "value", reason_code) or 0)
    if value >= SUBACK_FAILURE_CODE and value != 0x11:
        hub.logger.debug("Unsubscribe failed (mid=%s, code=%s)", mid, value)
    hub.schedule_callback(lambda: hub.note_unsubscribe(int(mid)))
