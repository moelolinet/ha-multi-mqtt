"""Integration tests against a real broker (local Mosquitto or CI service).

The hub under test runs inside a Home Assistant instance whose event loop
lives in a worker thread: paho delivers its callbacks on its own network
thread and marshals them onto the HA loop with ``call_soon_threadsafe``, which
works on any loop, while the pytest loop would otherwise never be run after
the test coroutine returned.  That keeps the tests simple: publish and
subscribe helpers run on the HA loop and the test thread polls the results.

The broker comes from the ``broker_info`` fixture in :mod:`tests.broker`: a
locally started Mosquitto, or - when ``MULTI_MQTT_TEST_HOST`` is set - an
already running one such as the ``eclipse-mosquitto:2`` service container of
the CI job (see ``.github/workflows/validate.yml``).  Cases whose listener the
broker does not provide skip.  CI never talks to a public broker; the opt-in
smoke test against the EMQX public broker lives in ``test_broker_emqx.py``.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from custom_components.multi_mqtt.const import DATA_HUBS, DOMAIN
from custom_components.multi_mqtt.hub import MultiMqttHub

from .conftest import HUB_DATA

POLL_INTERVAL = 0.05
#: how long a hub is given to bring up its first link; a broker that is reached
#: over the loopback interface answers in milliseconds, but the CI runner and a
#: Windows machine with an installed Mosquitto can both need a second look
CONNECT_TIMEOUT = float(os.environ.get("MULTI_MQTT_CONNECT_TIMEOUT", "30"))


def _prefix() -> str:
    """Return a topic prefix unique to this test."""
    return f"mmtest/{uuid4().hex[:16]}"


def _enable_paho_logging() -> None:
    """Show the MQTT packets of the test run when ``MULTI_MQTT_DEBUG`` is set."""
    if not os.environ.get("MULTI_MQTT_DEBUG"):
        return
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
    logging.getLogger("paho").setLevel(logging.DEBUG)
    logging.getLogger("multi_mqtt").setLevel(logging.DEBUG)
    logging.getLogger("custom_components.multi_mqtt").setLevel(logging.DEBUG)


_enable_paho_logging()


class Collector:
    """Collect the messages delivered to a hub callback.

    The callback runs on the event loop of the HA worker thread, so it is reached
    through :func:`run_coroutine_threadsafe` and the test thread only polls the
    length of the list afterwards.  ``topics`` lists the topic filters that were
    subscribed through it, so a test can release exactly those again (see
    :func:`_unsubscribe`).
    """

    def __init__(self) -> None:
        """Initialise an empty message list."""
        self.messages: list[tuple[str, bytes | None, int, bool]] = []
        self.topics: list[str] = []
        self.counts: dict[str, int] = {}
        # The messages that have already satisfied a wait: a delivery is spent
        # once a test has been told about it, so the next wait is answered only
        # by what arrives afterwards.  ``_taken`` counts them all together and
        # ``_taken_per_topic`` counts them per topic, so a test that waits for
        # the next message of one topic is not disturbed by a message that
        # arrives for another one.
        self._taken_per_topic: dict[str, int] = {}
        self._taken = 0
        # how far the reads of a retained copy have come in the list of
        # deliveries; a copy is taken once, like any other message
        self._untouched = 0
        # The deliveries of a topic that a wait has already taken, counted per
        # topic, so that the copy a subscription of a filter brings cannot be
        # taken for a message a test publishes afterwards and the other way round.
        # A retained copy is recognised as such by the client of the hub itself,
        # through the answer of the subscription it travels with, and reaches the
        # collector flagged like any other retained message.

    async def _collect(
        self, topic: str, payload: bytes | None, qos: int, retain: bool
    ) -> None:
        """Append one message (called on the HA loop)."""
        self.messages.append((topic, payload, qos, retain))
        self.counts[topic] = self.counts.get(topic, 0) + 1

    def __call__(
        self, topic: str, payload: bytes | None, qos: int, retain: bool
    ) -> Any:
        """Return the coroutine that appends one message."""
        return self._collect(topic, payload, qos, retain)

    def wait_for(self, count: int = 1, timeout: float = 15.0) -> bool:
        """Block until *count* further messages arrived, and take them.

        The count is relative to the deliveries this collector already agreed
        to hand to a test, which is what lets a test that expects the next
        message of a topic it has seen before wait for exactly that: two calls
        of ``wait_for(1)`` are answered by two messages, however many the
        collector holds already.  A message that satisfied a wait is spent, so
        the copy a subscription of the filter brought cannot be taken for the
        message a test publishes afterwards.
        """
        return self._wait(None, count, timeout)

    def wait_for_topic(self, topic: str, count: int = 1, timeout: float = 15.0) -> bool:
        """Block until *count* further deliveries of *topic* arrived.

        This is :meth:`wait_for` for one topic: the messages of another topic
        neither satisfy it nor are spent by it.
        """
        return self._wait(topic, count, timeout)

    def _wait(self, topic: str | None, count: int, timeout: float) -> bool:
        """Wait for *count* new deliveries of *topic* (or of any topic)."""
        deadline = time.monotonic() + timeout
        enough = False
        while True:
            enough = self._available(topic) >= count
            if enough or time.monotonic() >= deadline:
                break
            time.sleep(POLL_INTERVAL)
        if enough:
            self._take(topic, count)
            # A wait has taken the deliveries it answered; a later read of a
            # retained copy looks for its answer behind them.
            self.skip_taken()
        return enough

    def _available(self, topic: str | None) -> int:
        """Return how many deliveries of *topic* no wait has taken yet."""
        if topic is None:
            return len(self.messages) - self._taken
        return sum(
            1
            for index in range(self._taken, len(self.messages))
            if self.messages[index][0] == topic
        )

    def _take(self, topic: str | None, count: int) -> None:
        """Mark the first *count* untaken deliveries of *topic* as taken."""
        index = self._taken
        while index < len(self.messages):
            if topic is None or self.messages[index][0] == topic:
                if topic is not None:
                    self._taken_per_topic[topic] = (
                        self._taken_per_topic.get(topic, 0) + 1
                    )
                count -= 1
                self._taken = index + 1
                if not count:
                    return
            index += 1

    def clear(self) -> None:
        """Forget every message received so far, waits included."""
        self.messages.clear()
        self.counts.clear()
        self._taken_per_topic.clear()
        self._taken = 0
        self._untouched = 0

    def next_copy(self, topic: str) -> tuple[bytes | None, bool] | None:
        """Return the next retained delivery of *topic*, or None when none came.

        The messages of a collector are the deliveries in the order the broker sent
        them, and a wait takes them from the front; the retained copies that a
        subscription answers are therefore read from the same place, and a delivery
        that answered one wait cannot answer the next.
        """
        for index in range(self._untouched, len(self.messages)):
            name, payload, _qos, retain = self.messages[index]
            if name != topic or not retain:
                continue
            self._untouched = index + 1
            return (payload or None, True)
        return None

    def next_delivery(self, topic: str) -> tuple[bytes | None, bool] | None:
        """Return the next delivery of *topic*, whatever flag it carries.

        The twin of :meth:`next_copy` for a reader that cannot recognise a copy of
        the store by its RETAIN flag, because the broker it reads clears that flag
        on the copy it hands out with a subscription.  Such a reader has the state
        it asked for in hand before the filter goes back up and waits for the
        answer of that reopening alone: the first delivery of the topic behind the
        release is what the broker has to say about the state.
        """
        for index in range(self._untouched, len(self.messages)):
            name, payload, _qos, retain = self.messages[index]
            if name != topic:
                continue
            self._untouched = index + 1
            return (payload or None, retain)
        return None

    def skip_taken(self) -> None:
        """Accept every delivery that a wait has already taken as read."""
        self._untouched = max(self._untouched, self._taken)


def _wait_for_topic(
    collector: Collector,
    topic: str,
    count: int = 1,
    timeout: float = 15.0,
) -> bool:
    """Block until *count* deliveries of *topic* arrived.

    See :meth:`Collector.wait_for_topic`.
    """
    return collector.wait_for_topic(topic, count, timeout)


#: The seconds one round trip to the loop of :class:`HaThread` may take.
#:
#: The body actions of these tests answer in milliseconds when a broker on the
#: local network is healthy, so the number is not there to make a stuck hub look
#: alive.  It is there for ``async_stop`` of a Home Assistant that unloads a hub
#: whose socket crosses the internet: such an unload joins the network thread of
#: a client that is still waiting to write its DISCONNECT, and a service that is
#: slow or has closed the connection already holds that join until the keepalive
#: of the client gives up -- ninety seconds of the default keepalive, measured in
#: a suite that had already passed every one of its assertions.
_CALL_TIMEOUT = float(os.environ.get("MULTI_MQTT_CALL_TIMEOUT", "300"))


class HaThread:
    """Run one HomeAssistant (and its hubs) on a dedicated event loop."""

    def __init__(self) -> None:
        """Prepare an unstarted instance."""
        self.loop: asyncio.AbstractEventLoop | None = None
        self.hass: Any = None
        self.thread: threading.Thread | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        """Start the worker thread with a fresh HomeAssistant."""
        ready = threading.Event()
        box: dict[str, Any] = {}

        async def _main() -> None:
            from pytest_homeassistant_custom_component.common import (
                async_test_home_assistant,
            )

            self.loop = asyncio.get_running_loop()
            async with async_test_home_assistant() as hass:
                # (re-)allow custom integrations (same as the phcc fixture).
                from homeassistant import loader as ha_loader

                hass.data.pop(ha_loader.DATA_CUSTOM_COMPONENTS, None)
                self.hass = hass
                box["hass"] = hass
                ready.set()
                while not self._stop.is_set():
                    await asyncio.sleep(0.05)
                self.hass = None

        self.thread = threading.Thread(target=lambda: asyncio.run(_main()), daemon=True)
        self.thread.start()
        if not ready.wait(30):
            raise RuntimeError("the HA worker thread did not start")

    def call(
        self, coro_factory: Callable[[], Any], timeout: float = _CALL_TIMEOUT
    ) -> Any:
        """Run *coro_factory()* on the HA loop, blocking for the result.

        The round trip has the patience of ``_CALL_TIMEOUT``: an action on that
        loop is done by the event loop of the worker thread, and a Home Assistant
        that unloads a hub over the internet -- the teardown of the whole
        instance below -- has more to wait for than the socket of a broker on the
        local network.
        """
        assert self.loop is not None
        return asyncio.run_coroutine_threadsafe(coro_factory(), self.loop).result(
            timeout=timeout
        )

    def stop(self) -> None:
        """Stop HomeAssistant and the worker thread."""
        hass = self.hass
        if hass is not None:
            # Stopping is allowed longer than a body action: it joins the paho
            # threads of every client the instance opened.
            self.call(hass.async_stop)
        self._stop.set()
        if self.thread is not None:
            self.thread.join(timeout=30)
        self.hass = None


@pytest.fixture(params=[True], ids=["lingering"])
def expected_lingering_tasks(request: pytest.FixtureRequest) -> bool:
    """Allow the worker threads of the fixture to linger.

    Overriding the phcc fixture for this module: the Home Assistant of
    the worker thread owns its paho network threads itself.
    """
    return bool(request.param)


@pytest.fixture
def ha_thread() -> Iterator[HaThread]:
    """Yield a started :class:`HaThread` and tear it down afterwards."""
    runner = HaThread()
    runner.start()
    yield runner
    runner.stop()


@pytest.fixture
def broker_local(broker_info: dict[str, Any]) -> dict[str, Any]:
    """Return the connection data of the broker these tests use.

    ``tests.broker.broker_info`` either starts a local Mosquitto or describes
    an already running one (the CI service container); listeners the broker
    does not provide are None and the matching cases skip.
    """
    return broker_info


def _failure_of(hub: Any) -> str:
    """Describe why *hub* is not connected, for the message of a failed assert.

    The status of a hub that never came up is the only trace of the answer the
    broker gave; without it a failed connection test says nothing more than
    ``assert False``.
    """
    data = _status_data(hub)
    return (
        f"connected={data.get('connected')} error={data.get('error')!r} "
        f"code={data.get('error_code')!r} connects={data.get('connect_count')} "
        f"subscribes={data.get('subscriptions')} "
        f"received={data.get('messages_received')} sent={data.get('messages_sent')}"
    )


def _status_data(hub: Any) -> dict[str, Any]:
    """Return what *hub* knows about itself, asked on the loop of the hub.

    The bookkeeping of a hub - its status, its counters, the entities it creates -
    happens on the event loop of Home Assistant, which for these tests lives in
    the worker thread of :class:`HaThread`.  A test thread that reads an attribute
    of the hub directly reads the copy the hub keeps for itself, and that copy is
    only as fresh as the last round of the loop that maintains it; a test that
    blocks its own loop with a plain sleep is not that loop, but the wait it is
    stuck in and the round the hub needs are answered by each other, so the
    status of a hub is asked across the loop instead.  A test that asserts on a
    status therefore asserts on the values of one round rather than on attributes
    that may change between two of them.
    """
    loop = hub.hass.loop
    return dict(
        asyncio.run_coroutine_threadsafe(_settle_then_status(hub), loop).result(
            timeout=30
        )
    )


async def _settle_then_status(hub: Any) -> dict[str, Any]:
    """Let the loop of *hub* run what it has queued, then report its status."""
    await asyncio.sleep(0)
    return hub.status_data


def _hub_status(hub: Any) -> Any:
    """Return the status of *hub* as an object a test can assert on."""
    data = _status_data(hub)
    return SimpleNamespace(
        connected=bool(data.get("connected")),
        error=data.get("error"),
        error_code=data.get("error_code"),
        reauth_required=bool(data.get("reauth_required")),
    )


def _make_hub(
    runner: HaThread,
    broker: dict[str, Any],
    *,
    overrides: dict[str, Any] | None = None,
    options: dict[str, Any] | None = None,
    title: str = "Mosquitto Hub",
    expect_setup_error: bool = False,
) -> MultiMqttHub:
    """Set up one hub on *runner* pointing at *broker*.

    A reachable broker (the fixtures start Mosquitto first) means the entry setup
    finishes without the retry delay a ``SETUP_RETRY`` would cause; the hub keeps
    reconnecting on its own when the broker disappears.  Pass *expect_setup_error*
    for a hub the broker refuses for configuration reasons: the entry setup
    aborts, yet the hub - whose status is what the reauth flow and the UI show -
    stays registered and is returned.
    """
    from pytest_homeassistant_custom_component.common import MockConfigEntry

    data = {
        **HUB_DATA,
        "host": broker["host"],
        "port": broker["plain_port"],
        "client_id": f"mm-{uuid4().hex[:10]}",
        "name": title,
        **(overrides or {}),
    }

    async def _setup() -> MultiMqttHub:
        entry = MockConfigEntry(
            domain=DOMAIN, data=data, options=options or {}, title=title
        )
        entry.add_to_hass(runner.hass)
        ok = await runner.hass.config_entries.async_setup(entry.entry_id)
        # ``async_setup_entry`` puts the hub into the hub store before it connects and
        # keeps it there when the setup aborts (see the unloader it registers), so the
        # store is the place a test reads the status of a refused CONNECT from.
        hub_obj: Any = runner.hass.data.get(DATA_HUBS, {}).get(entry.entry_id)
        assert hub_obj is not None, (
            f"the hub of the entry is missing (state={entry.state})"
        )
        if not ok and not expect_setup_error:
            detail = getattr(hub_obj.status, "error", "") or ""
            raise AssertionError(f"setup failed, state={entry.state} detail={detail}")
        await runner.hass.async_block_till_done()
        # the broker and the runner behind the hub: a test that needs
        # them (the retained-message reader) reads them from here
        hub_obj._mm_test_broker = broker
        hub_obj._mm_test_runner = runner
        return hub_obj

    return runner.call(_setup)


def _connected_now(hub: MultiMqttHub) -> bool:
    """Return whether *hub* reports a live link (see :func:`_status_data`)."""
    return bool(_status_data(hub).get("connected"))


def _wait_connected(hub: MultiMqttHub, timeout: float = CONNECT_TIMEOUT) -> bool:
    """Poll the hub status from the test thread until connected."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _connected_now(hub):
            return True
        time.sleep(POLL_INTERVAL)
    return _connected_now(hub)


def _publish(hub: MultiMqttHub, topic: str, payload: Any, **kwargs: Any) -> None:
    """Publish from the test thread."""
    hub.hass  # keep reference (same loop)
    loop = hub.hass.loop

    async def _do() -> None:
        await hub.async_publish(topic, payload, **kwargs)

    asyncio.run_coroutine_threadsafe(_do(), loop).result(timeout=30)


def _subscribe(
    hub: MultiMqttHub, topic: str, collector: Collector, qos: int = 1
) -> None:
    """Subscribe from the test thread."""
    loop = hub.hass.loop

    async def _do() -> None:
        await hub.async_subscribe(topic, collector, qos=qos)
        collector.topics.append(topic)

    asyncio.run_coroutine_threadsafe(_do(), loop).result(timeout=30)


def _unsubscribe(hub: MultiMqttHub, *collectors: Collector) -> None:
    """Release every subscription that was added through *collectors*.

    :meth:'MultiMqttHub.async_release_topic' is the hub-side counterpart of
    :func:`_subscribe`: it drops the consumers of the hub for a filter, which
    keeps the reference counting of the merged subscriptions and the subscription
    set of the client consistent.  Reaching into the client internals instead
    would leave the hub convinced that the topic is still subscribed and swallow a
    later re-subscription of it.
    """
    loop = hub.hass.loop
    topics = {topic for collector in collectors for topic in collector.topics}
    collector = collectors[0]

    async def _do() -> None:
        for topic in topics:
            await hub.async_release_topic(topic, collector)

    asyncio.run_coroutine_threadsafe(_do(), loop).result(timeout=30)
    for collector in collectors:
        collector.topics.clear()


def _unload(hub: MultiMqttHub) -> None:
    """Unload the hub config entry from the test thread."""
    loop = hub.hass.loop

    async def _do() -> None:
        assert await hub.hass.config_entries.async_unload(hub.entry.entry_id)

    # Unloading joins the network thread of the client, which writes a DISCONNECT
    # first; the reader of a public broker waits on a socket across the internet,
    # so the call gets the patience of ``_CALL_TIMEOUT`` rather than the thirty
    # seconds a broker on the local network is unloaded in.
    asyncio.run_coroutine_threadsafe(_do(), loop).result(timeout=_CALL_TIMEOUT)


def _wait_publish(hub: MultiMqttHub, topic: str, payload: str, **kwargs: Any) -> None:
    """Publish *payload* until it has been delivered back to *hub*.

    The broker is authoritative: when it refuses a publish (an internal
    hiccup, a socket that was just torn down) the message is simply not
    repeated forever, and the assertions of the caller describe the state of
    the broker, so publishing has to be observable before continuing.
    """
    for attempt in range(3):
        collector = Collector()
        _subscribe(hub, topic, collector)
        try:
            try:
                collector.wait_for(1, timeout=2.0)
            finally:
                collector.clear()
            _publish(hub, topic, payload, **kwargs)
            if collector.wait_for(1, timeout=8.0):
                return
        finally:
            _unsubscribe(hub, collector)
        time.sleep(POLL_INTERVAL * 4 * (attempt + 1))
    raise AssertionError(f"the broker did not deliver a publish on {topic}")


async def test_connect_publish_subscribe_qos(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """A real hub exchanges messages with QoS 0, 1 and 2."""
    prefix = _prefix()
    hub = _make_hub(ha_thread, broker_local)
    assert _wait_connected(hub), _failure_of(hub)
    for qos in (0, 1, 2):
        collector = Collector()
        topic = f"{prefix}/qos{qos}"
        _subscribe(hub, topic, collector, qos=qos)
        _publish(hub, topic, f"hello-{qos}", qos=qos)
        assert collector.wait_for(1), f"no message with qos {qos}"
        assert collector.messages[0][1] == f"hello-{qos}".encode()


async def test_wildcard_subscriptions(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """Single-level and multi-level wildcards deliver the right messages."""
    prefix = _prefix()
    hub = _make_hub(ha_thread, broker_local)
    assert _wait_connected(hub)
    plus = Collector()
    hashc = Collector()
    _subscribe(hub, f"{prefix}/+/leaf", plus)
    _subscribe(hub, f"{prefix}/#", hashc)
    for segment in ("a", "b"):
        _wait_publish(hub, f"{prefix}/{segment}/leaf", segment, qos=1)
    assert plus.wait_for(2), f"single level wildcard got {plus.messages}"
    assert hashc.wait_for(2), f"multi level wildcard got {hashc.messages}"
    assert {m[1] for m in plus.messages} == {b"a", b"b"}
    assert all(m[0].startswith(prefix) for m in hashc.messages)


def _broker_of(hub: MultiMqttHub) -> dict[str, Any]:
    """Return the broker data *hub* was created with."""
    return getattr(hub, "_mm_test_broker", {}) or {}


def _runner_of(hub: MultiMqttHub) -> HaThread:
    """Return the :class:`HaThread` that runs *hub*."""
    return hub._mm_test_runner


def _retain_reader(hub: MultiMqttHub) -> dict[str, Any]:
    """Return a reader of the retained messages on the broker of *hub*.

    A retained copy is stored by the broker and sent out to a subscriber that
    asks for the filter while the copy is stored.  Two properties of a shared
    subscription make the subject hub unable to read one of its own publishes:
    it already carries the filter, so the broker only rewrites that subscription
    instead of answering it again, and a broker does not set the RETAIN flag of a
    copy it sends to the publisher of the message.  The reader therefore is a hub
    of its own on the same broker, with the birth and the will switched off, and
    a collector of its own for every filter it is asked about.

    A read of one copy is a re-subscription of its filter, which a broker that
    follows the specification of MQTT 5 answers with the copy it stores: the
    retained message of a filter travels with every subscription of that filter,
    so nothing a broker is configured to do is asked for here.
    """
    watcher = _make_hub(
        _runner_of(hub),
        _broker_of(hub),
        title="Retained Watcher",
        options={"birth_disable": True, "will_disable": True},
    )
    assert _wait_connected(watcher), "the watcher hub did not connect"
    return {
        "subject": hub,
        "hub": watcher,
        # one collector per filter a read has asked about, holding every delivery
        # the reader hub has received for it, the copies of its subscriptions
        # included (the client of a hub flags those; see ``mark_retained_copy``)
        "seen": {},
    }


def _reader_collector(reader: dict[str, Any], topic: str) -> Collector:
    """Return the collector of *reader* that watches *topic*.

    The subscription of a filter is what makes the broker hand the retained copy
    of it out, and the client of a hub reports the round trip of a subscription
    before it hands the messages of that subscription to its consumers.  The
    collector therefore has to be the consumer of the filter before the broker is
    asked for it again, so that the copy the answer brings reaches the reader.
    """
    collector: Collector = reader["seen"].setdefault(topic, Collector())
    if topic not in collector.topics:
        _subscribe(reader["hub"], topic, collector)
    return collector


def _retained_of(
    reader: dict[str, Any],
    topic: str,
    *,
    timeout: float = 10.0,
    by_flag: bool = True,
) -> tuple[bytes | None, bool]:
    """Return the message the broker stores for *topic*, or None when it stores
    nothing.

    A retained copy arrives with the SUBSCRIBE of the filter, so the read of one
    is a re-subscription: the filter is released, which the broker answers with
    an UNSUBACK, and only a client that has seen that answer forgets the filter
    and asks for it again.  A SUBSCRIBE for a filter the client still carries
    would change that subscription without making the broker repeat the copy.

    A copy the broker sends with a subscription carries the topic the message was
    published under, which is what tells it apart from the traffic of the moment:
    the client of a hub flags it through the answer of the subscription it travels
    with (see ``mark_retained_copy``), and the collector of the filter holds it as
    the next flagged delivery.  A filter whose message was emptied is answered with
    an empty payload, which a broker that stores nothing at all answers with
    silence.

    *by_flag* is how the answer is recognised.  The brokers of the local suite set
    the RETAIN flag of the copy they send with the subscription, and the wait
    below looks for a flagged delivery.  A shared public broker that clears that
    flag leaves nothing to look for by flag: a read of such a broker knows the
    state it asked for before the filter goes back up, so *by_flag* False takes
    the first delivery behind the release of the filter as the answer, whatever
    flag it carries.  Such a read reports the state of the store and not the flag
    of the copy that carried it, and the flag is what the local suite proves.
    """
    collector = _reader_collector(reader, topic)
    _unsubscribe(reader["hub"], collector)
    # Whatever the release of the filter left behind describes a broker that is
    # not the broker this read asks about: the read starts behind those deliveries.
    collector.skip_taken()
    _reader_collector(reader, topic)
    next_of = collector.next_copy if by_flag else collector.next_delivery
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        copy = next_of(topic)
        if copy is not None:
            return copy
        time.sleep(POLL_INTERVAL)
    return (None, False)


def _reopen_filter(reader: dict[str, Any], topic: str, timeout: float) -> None:
    """Ask an absent *topic* of the broker one more time, on the quiet.

    The silence which ends an ask of an absence is not yet the proof of an
    emptiness: the reader carries the filter only while an ask is open, so a
    copy which was on its way through the internet while the filter stood
    closed reached nobody.  The filter goes back up for one more copy of the
    answer and comes down again without a publish of its own; what the broker
    hands the reader now, and only that, is the state it holds.
    """
    _retained_of(reader, topic, timeout=timeout, by_flag=False)


def _read_retained(
    reader: dict[str, Any],
    topic: str,
    payload: bytes | None,
    *,
    attempts: int = 3,
    timeout: float = 10.0,
    require_retain_flag: bool = True,
    live_reads: int = 0,
    absence_reads: int = 1,
) -> Collector:
    """Require that the broker stores *payload*, or nothing, for *topic*.

    The publish that puts a copy into the broker and the publish that takes it
    out again are messages like any other, and a broker that is slow to answer
    one of them has not answered it at all.  *attempts* therefore says how often
    the state is asked for again and *timeout* how long one ask waits for the
    answer.  A shared service needs both wider than a broker on the local
    network: an answer of the former travels a round trip across the internet,
    and a read that gives up while that round trip is still open measures the
    latency of the path rather than the store of the service.

    *require_retain_flag* says whether a copy that reaches the reader without
    the RETAIN flag counts as a stored message.  The brokers of the local suite
    set the flag, and the flag is what tells a copy read from the store apart
    from a live delivery, so there the answer is yes.  A shared public broker has
    been observed to answer the re-subscription with the copy it does hold,
    payload and QoS intact but with that flag cleared, which is a difference of
    the service and not of the client: the caller that asks for a tolerant read
    says so, and the cases of the local broker are what prove the flag itself.

    A shared service is shared in time as well as in topics.  The reader is a
    subscriber of the filter it reads, so the copy of the publish that emptied a
    topic can still be on its way when the filter goes back up, and one copy of a
    state that was put in place a heartbeat ago answers exactly as the copy of a
    store does.  A tolerant read therefore reopens the filter *live_reads* times
    in a row and takes the last answer: a store that holds the state answers with
    it however often the filter goes back up, a store that holds none answers with
    silence, and a copy of the moment is answered once.  An absence is not judged
    by one ask: a slow service hands out one more copy, never an endless supply of
    them, and a store that was emptied keeps the silence it answered with, so
    *absence_reads* says how often the silence of an emptiness has to repeat.  The
    reader carries the filter only while an ask is open, so an ask which ends in
    silence reopens the filter once more behind its own round: a copy which was on
    its way while the filter stood closed is caught by that reopen, and an
    emptiness which a clear never reached would answer like a store.
    """
    # The failure text of a round names the deliveries of that round, so the
    # first ask of it remembers where the round began.
    since = 0
    tolerant = not require_retain_flag
    reads = 1 + (live_reads if tolerant else 0)
    for attempt in range(attempts):
        # The publish of the wanted state belongs to the first ask of a round,
        # and the asks behind it reopen the filter alone: a store that holds the
        # state answers all of them alike, while the copy of a publish is
        # delivered once, to whichever of them meets it on the wire.
        since, stored, retained = _read_once(
            reader, topic, payload, timeout, by_flag=not tolerant
        )
        for _ in range(reads - 1):
            _, stored, retained = _read_once(
                reader,
                topic,
                payload,
                timeout,
                republish=False,
                by_flag=not tolerant,
            )
            if payload is None and stored is not None:
                # The reopen of an absence was answered: whatever the first ask
                # of the round saw, the broker holds a copy of the topic still,
                # and the round has nothing left to prove.  The retry publishes
                # the emptiness again, which is what a shared service owes a
                # clear it has been asked for.
                break
        if payload is None:
            # An emptied topic is answered with silence, which carries no flag at
            # all.  A copy of the emptying that is still on its way answers one of
            # the asks of a round, so an absence is answered for only by the
            # silences behind it: a store that has taken the emptying answers with
            # silence however often the filter goes back up, and a slow service
            # only ever has one more copy left to hand out.  A silence ends with
            # the filter closed, so the reopen of the last absence of a round both
            # catches a copy still on its way and asks the store once more.
            if stored is None:
                if attempt + 1 >= max(absence_reads, 1):
                    _reopen_filter(reader, topic, timeout)
                    return reader["seen"][topic]
                continue
        elif stored == payload and (retained or tolerant):
            return reader["seen"][topic]
        if attempt + 1 < attempts:
            # The publish of the wanted state that follows a retry takes effect
            # only behind the copy the broker has just handed out, so the read
            # lets the traffic it made pass before asking again: without that
            # pause a re-publish would be answered with the copy it replaces,
            # which is the state the caller asked for one step too early.
            time.sleep(0.3 * (attempt + 1))
    reason = ""
    if tolerant:
        reason = " (the copy arrived without the RETAIN flag)"
        if live_reads:
            reason += ", and the state did not repeat as the store of a broker does"
    if payload is None and absence_reads > 1:
        reason = f", and the emptiness did not repeat {absence_reads} times"
    raise AssertionError(
        f"the broker does not hold {payload!r} as a retained message "
        f"for {topic}{reason}: {_seen_since(reader, topic, since)!r}"
    )


def _read_once(
    reader: dict[str, Any],
    topic: str,
    payload: bytes | None,
    timeout: float,
    *,
    republish: bool = True,
    by_flag: bool = True,
) -> tuple[int, bytes | None, bool]:
    """Ask the broker for the state of *topic* once and report what it answered.

    The state is put in place before the ask when one is wanted and *republish*
    allows it: the retained message of a topic is whatever the last publish of it
    left behind, so a hub that overwrote the copy between two reads (the offline
    will and the online birth of a reconnect do exactly that) cannot make the
    assertion depend on a single publish.  An ask that leaves the state where it
    is taken right behind such an ask, and asks the broker what it holds now.

    The number of deliveries the reader held before the ask comes back with the
    answer, which is what lets the report of a failure name the copies the broker
    really sent.  *by_flag* says how the answer of the broker is recognised (see
    :func:`_retained_of`).
    """
    seen: Collector = reader["seen"].setdefault(topic, Collector())
    before = len(seen.messages)
    if payload is not None and republish:
        _publish_retained(reader, topic, payload, timeout=timeout)
    return before, *_retained_of(reader, topic, timeout=timeout, by_flag=by_flag)


def _seen_since(reader: dict[str, Any], topic: str, since: int) -> list[Any]:
    """Return the deliveries of *topic* the reader has taken since *since*.

    The failure text of a read names them, so that the state the broker really
    answers with can be read off the report of a failing case.
    """
    collector = reader["seen"].get(topic)
    return list(collector.messages[since:]) if collector else []


def _publish_retained(
    reader: dict[str, Any], topic: str, payload: Any, *, timeout: float = 10.0
) -> None:
    """Publish *payload* as the retained message of *topic*.

    The publish is made by the subject hub and the read that follows it by the
    reader hub, which is a second client of the same broker: the broker answers a
    subscription with the state the publish left behind, and a test that reads
    before that publish reached the broker reads a state it did not ask for.  The
    reader is subscribed to the topic of the read and sees the message as it is
    delivered, which is what says the broker has taken it.  *timeout* is how long
    the wait for that delivery may run, which a shared service needs wider than a
    broker on the local network.
    """
    subject: MultiMqttHub = reader["subject"]
    collector = _reader_collector(reader, topic)
    _publish(subject, topic, payload, qos=1, retain=True)
    assert collector.wait_for_topic(topic, 1, timeout=timeout), (
        f"the publish on {topic} never reached the reader hub"
    )


def _clear_retained(
    reader: dict[str, Any],
    topic: str,
    *,
    timeout: float = 10.0,
    require_retain_flag: bool = True,
    live_reads: int = 0,
    absence_reads: int = 1,
) -> None:
    """Empty the retained message of *topic* and require that it is gone.

    A broker that has taken an empty retained message stores none at all, so the
    next subscriber of the filter receives nothing for it.  An absence cannot
    carry the RETAIN flag either way, so *require_retain_flag* only travels to the
    read of a stored copy, and *timeout*, *live_reads* and *absence_reads* only
    widen the read of the state for a service that is not on the local network
    (see :func:`_read_retained`)."""
    _publish_retained(reader, topic, b"", timeout=timeout)
    # The emptying of a store is a publish like any other, and a shared service
    # is still handing its copies out when the filter goes back up for the read,
    # so a tolerant clear reads the absence twice over: the first read takes the
    # copy of the emptying if it arrives at all, the second can only be answered
    # by the state the broker holds.
    _read_retained(
        reader,
        topic,
        None,
        timeout=timeout,
        require_retain_flag=require_retain_flag,
        live_reads=live_reads,
        absence_reads=absence_reads,
    )


def _close_retained_reader(reader: dict[str, Any]) -> None:
    """Release every filter of *reader* and unload its watcher hub."""
    _unsubscribe(reader["hub"], *reader["seen"].values())
    reader["seen"].clear()
    _unload(reader["hub"])


async def test_retained_message(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """A retained message reaches a subscriber that connects later."""
    prefix = _prefix()
    topic = f"{prefix}/retained"
    hub = _make_hub(ha_thread, broker_local)
    assert _wait_connected(hub)
    # The publish is confirmed through the echo the broker sends back to the
    # client that published it; the stored copy is read through the reader, a
    # hub that is not that publisher and therefore sees the RETAIN flag.
    _wait_publish(hub, topic, "kept", qos=1, retain=True)
    reader = _retain_reader(hub)
    try:
        _read_retained(reader, topic, b"kept")
        _clear_retained(reader, topic)
    finally:
        _close_retained_reader(reader)


async def test_birth_republished_after_reconnect(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """Reconnecting re-publishes the retained birth message."""
    prefix = _prefix()
    topic = f"{prefix}/birth"
    hub = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            "will_disable": True,
            "birth": {
                "topic": topic,
                "payload": "online",
                "qos": 1,
                "retain": True,
                "disable": False,
            },
        },
    )
    assert _wait_connected(hub)
    reader = _retain_reader(hub)
    try:
        _read_retained(reader, topic, b"online")
        # Force a reconnect through the spare listener.  A broker keeps the will
        # of a session until a new CONNECT of that client id replaces it, so the
        # will of the first session is what its disconnect publishes, and that
        # happens on whichever listener the new session is made on: on the first
        # one the will and the birth of the same message would cancel each other
        # out before the hub could be observed at all.  On the spare listener the
        # offline copy the will leaves behind has to be overwritten by the online
        # birth of the new session, which is the read below asks the broker about.
        loop = hub.hass.loop

        async def _reconnect() -> None:
            await hub.client.async_disconnect()
            await asyncio.sleep(0.3)
            await hub.client.async_update_config(
                {**hub.client.config, "port": broker_local["spare_port"]}
            )
            await hub.client.async_connect()
            # The birth message goes out with the subscriptions of the new
            # session, which the network thread of the hub sends once it owns the
            # socket: the loop has to be given back to that thread before the
            # broker can be asked about the message.
            await hub.hass.async_block_till_done()
            await asyncio.sleep(0.5)

        asyncio.run_coroutine_threadsafe(_reconnect(), loop).result(timeout=60)
        assert _wait_connected(hub)
        _read_retained(reader, topic, b"online")
    finally:
        _clear_retained(reader, topic)
        _close_retained_reader(reader)


async def test_tls_connection(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """A hub connects over TLS verifying the (self-signed) CA certificate."""
    if not broker_local.get("tls_port"):
        pytest.skip("the broker has no TLS listener (see tests/tls)")
    hub = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            # the certificate covers 127.0.0.1; "localhost" would resolve to
            # ::1 first, which the test broker does not listen on
            "host": broker_local["host"],
            "port": broker_local["tls_port"],
            "ca_cert": Path(broker_local["cafile"]).read_text(encoding="utf-8"),
            "tls_insecure": False,
        },
    )
    assert _wait_connected(hub)


async def test_tls_insecure_and_auto_ca(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """TLS with certificate verification disabled also connects."""
    if not broker_local.get("tls_port"):
        pytest.skip("no TLS material available")
    hub = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            "host": "localhost",
            "port": broker_local["tls_port"],
            "tls_insecure": True,
        },
    )
    assert _wait_connected(hub)


async def test_websocket_connection(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """A hub connects through the WebSocket listener."""
    if not broker_local.get("ws_port"):
        pytest.skip("no WebSocket listener configured")
    hub = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            "port": broker_local["ws_port"],
            "transport": "websockets",
            "ws_path": "/mqtt",
        },
    )
    assert _wait_connected(hub)


async def test_websocket_connection_with_headers(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """A hub that carries WebSocket headers connects.

    The headers reach paho as a mapping: a list of pairs is refused by
    ``ws_set_options``, and the refusal used to leave every hub with a header
    configuration unable to connect at all.  Asserting the shape alone would not
    have caught a paho that accepts the shape and drops it on the wire, so this
    drives a real handshake with two headers, one of them named the way a broker
    that needs an authorisation token names it.
    """
    if not broker_local.get("ws_port"):
        pytest.skip("no WebSocket listener configured")
    hub = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            "port": broker_local["ws_port"],
            "transport": "websockets",
            "ws_path": "/mqtt",
            "ws_headers": {
                "Authorization": "Bearer not-checked-by-mosquitto",
                "X-Multi-Mqtt-Probe": "headers-reach-the-wire",
            },
        },
    )
    assert _wait_connected(hub)


async def test_authentication(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    if not broker_local.get("auth_port"):
        pytest.skip("no authenticated listener available for this broker")
    """Correct credentials connect; wrong credentials report auth_failed."""
    good = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            "port": broker_local["auth_port"],
            "username": broker_local["user"],
            "password": broker_local["password"],
        },
    )
    assert _wait_connected(good)
    bad = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            "port": broker_local["auth_port"],
            "username": broker_local["user"],
            "password": "not-the-password",
        },
        expect_setup_error=True,
    )
    # A hub the broker refuses because of the credentials aborts the entry setup:
    # Home Assistant marks the entry for re-authentication, and the status of the
    # hub - which stays registered for exactly that reason - is what the UI shows
    # and the reauth flow keys on.
    deadline = time.monotonic() + 20
    state = _hub_status(bad)
    while time.monotonic() < deadline and state.error_code != "auth":
        time.sleep(POLL_INTERVAL)
        state = _hub_status(bad)
    assert state.error_code == "auth", state.error
    assert "credentials" in (state.error or "").lower()
    assert not state.connected
    assert state.reauth_required


async def test_mqtt5_and_mqtt31(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """MQTT 5 (with user properties) and MQTT 3.1 both work."""
    prefix = _prefix()
    hub5 = _make_hub(ha_thread, broker_local, overrides={"protocol": "5"})
    assert _wait_connected(hub5)
    collector = Collector()
    _subscribe(hub5, f"{prefix}/v5", collector)
    _publish(
        hub5,
        f"{prefix}/v5",
        "prop",
        qos=1,
        properties={"content_type": "text/plain", "user_properties": {"k": "v"}},
    )
    assert collector.wait_for(1)
    assert collector.messages[0][1] == b"prop"

    hub31 = _make_hub(ha_thread, broker_local, overrides={"protocol": "3.1"})
    assert _wait_connected(hub31)
    c31 = Collector()
    _subscribe(hub31, f"{prefix}/v31", c31)
    _publish(hub31, f"{prefix}/v31", "legacy", qos=1)
    assert c31.wait_for(1)


async def test_keepalive_stays_connected(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """A 5-second keepalive survives one ping interval without reconnecting."""
    hub = _make_hub(ha_thread, broker_local, overrides={"keepalive": 5})
    assert _wait_connected(hub)
    time.sleep(7)
    assert hub.status.connected
    assert hub.status.connect_count == 1, "the hub silently reconnected"


async def test_reconnect_backoff_recovers(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """A hub pointed at a dead port retries with backoff and connects later."""
    dead_port = int(broker_local["plain_port"]) + 4096
    hub = _make_hub(
        ha_thread,
        broker_local,
        overrides={
            "port": dead_port,
            "reconnect_backoff_min": 1,
            "reconnect_backoff_max": 2,
        },
    )
    assert not hub.status.connected
    # the broker starts answering only later: simulate by moving the hub to
    # the live port through an options-style config update
    loop = hub.hass.loop

    async def _fix() -> None:
        # ``async_update_config`` already reconnects; a second connect would
        # tear the fresh socket down again.
        await hub.client.async_update_config(
            {**hub.client.config, "port": broker_local["plain_port"]}
        )

    asyncio.run_coroutine_threadsafe(_fix(), loop).result(timeout=60)
    assert _wait_connected(hub)


async def test_two_hubs_are_isolated(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """Two hubs do not leak messages or subscriptions between each other."""
    prefix_a = _prefix()
    prefix_b = _prefix()
    hub_a = _make_hub(
        ha_thread,
        broker_local,
        overrides={"client_id": "mm-hub-a"},
        options={"discovery": False},
    )
    hub_b = _make_hub(
        ha_thread,
        broker_local,
        overrides={"client_id": "mm-hub-b"},
        options={"discovery": False},
    )
    assert _wait_connected(hub_a)
    assert _wait_connected(hub_b)
    only_a = Collector()
    _subscribe(hub_a, f"{prefix_a}/x", only_a)
    _publish(hub_b, f"{prefix_b}/x", "mine", qos=1)
    _publish(hub_a, f"{prefix_a}/x", "mine", qos=1)
    assert only_a.wait_for(1)
    assert not any(m[0].startswith(prefix_b) for m in only_a.messages)
    # identical topic strings work independently per hub
    shared = f"{prefix_a}/shared"
    b_col = Collector()
    _subscribe(hub_b, shared, b_col)
    _publish(hub_a, shared, "a-writes", qos=1)
    assert b_col.wait_for(1)
    assert b_col.messages[0][1] == b"a-writes"
    # hub A's subscription does not see its own message twice
    assert len(only_a.messages) == 1


async def test_unload_disconnects(
    ha_thread: HaThread, broker_local: dict[str, Any]
) -> None:
    """Unloading a hub disconnects the client and clears the hub store."""
    hub = _make_hub(ha_thread, broker_local)
    assert _wait_connected(hub)
    _unload(hub)

    def _gone() -> bool:
        hubs = ha_thread.hass.data.get(DOMAIN)
        if not isinstance(hubs, dict):
            return True
        return hub.entry.entry_id not in hubs.get("hubs", {})

    assert _wait_until(_gone)
    assert not hub.status.connected


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> bool:
    """Poll *predicate* until it is true."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(POLL_INTERVAL)
    return predicate()
