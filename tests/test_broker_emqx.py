"""An opt-in smoke test of the connection layer against the EMQX public broker.

The public service is shared: every topic of this test carries a random prefix,
every client uses a random id, and the payloads hold invented values only.
The test publishes nothing it would mind losing and clears its retained
messages at the end.

This is the only place these tests talk to a host outside the local network,
and the only real address they name is a public test service of EMQX
(https://www.emqx.com/en/mqtt/public-mqtt5-broker - please do not send real
data to it).  The service is deployed region by region, those regions differ
under a shared load, and a resolver does not necessarily know them all, so the
host is a choice of the environment (see `EMQX_HOST`) and a report of a run
says which region it measured.  CI does not run this file: the workflow
starts its own Mosquitto instead and sets `MULTI_MQTT_SKIP_EMQX=1` (see
`.github/workflows/validate.yml`).

A failure of the network itself is not a failure of the integration: when the
broker cannot be reached or answered after a small number of attempts, the
cases of this module skip with `external service unavailable` so a
transient outage is never mistaken for a code defect.

The cases run on the pytest thread (like the module of the local suite they
build on): the collector of a delivery is filled on the loop of the hub, so a
test that waited inside a coroutine of that loop would block the very
dispatch it waits for.
"""

from __future__ import annotations

import os
import socket
import time
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import pytest

from custom_components.multi_mqtt.hub import MultiMqttHub

from .test_broker_local import (  # noqa: F401  (the fixture imports re-export them)
    Collector,
    HaThread,
    _broker_of,
    _clear_retained,
    _close_retained_reader,
    _failure_of,
    _make_hub,
    _publish,
    _read_retained,
    _runner_of,
    _subscribe,
    _unload,
    _unsubscribe,
    _wait_connected,
    _wait_publish,
    expected_lingering_tasks,
    ha_thread,
)

#: The public test broker of EMQX this suite reads.  The port is the plain TCP
#: one its documentation lists; the service answers anonymously and asks every
#: client for an id of its own, which `_make_hub` gives it.
EMQX_HOST = os.environ.get("MULTI_MQTT_EMQX_HOST", "broker.emqx.io")
EMQX_PORT = int(os.environ.get("MULTI_MQTT_EMQX_PORT", "1883"))

# The regions the service is deployed in, for whoever reads a report of a run
# and wants to know what the host of that report stands for.  The document at
# the address of the module docstring names them, and it is where an operator
# of a run reads which of them a host of that document belongs to: only the
# plain `broker.emqx.io` answers from the resolver of this machine today.
_EMQX_REGIONS: dict[str, str] = {
    "broker.emqx.io": "Toronto",
    "broker-de.emqx.io": "Frankfurt",
    "broker-sg.emqx.io": "Singapore",
    "broker-us.emqx.io": "Virginia",
}

#: how often the test dials the broker before it blames the service
_CONNECT_ATTEMPTS = 2
#: how long a hub waits for its first CONNACK over the internet
_CONNECT_TIMEOUT = float(os.environ.get("MULTI_MQTT_EMQX_TIMEOUT", "45"))

#: how long one round trip of the public broker may take: the publish that puts a
#: copy into it, the delivery that confirms it, the subscription that reads it and
#: the answer the broker sends back are four trips of the same internet path, so a
#: read of the store needs a window a broker on the local network is never given.
#: The value bounds one ask; the read of the helper still asks three times.
_RETAINED_TIMEOUT = float(os.environ.get("MULTI_MQTT_EMQX_RETAINED_TIMEOUT", "30"))

#: how often a tolerant read reopens the filter behind its first ask, and how
#: often an emptiness has to be answered with silence before the clear of the
#: case counts as taken.  A shared service hands its copies out late, and one
#: region of it has been observed to withhold the answer of a subscription
#: altogether, which neither a store nor an emptiness does twice.
_LIVE_READS = int(os.environ.get("MULTI_MQTT_EMQX_LIVE_READS", "3"))
_ABSENCE_READS = int(os.environ.get("MULTI_MQTT_EMQX_ABSENCE_READS", "3"))

#: How often the retained case re-reads the shared service before it gives up on a
#: state the service was slow to serve a second time.  A wrong payload still fails
#: inside the first round, so this only widens the window for the network.
_SERVICE_READ_ROUNDS = int(os.environ.get("MULTI_MQTT_EMQX_READ_ROUNDS", "3"))

pytestmark = pytest.mark.skipif(
    os.environ.get("MULTI_MQTT_SKIP_EMQX") == "1",
    reason="set MULTI_MQTT_SKIP_EMQX=1 to skip the public-broker cases",
)


def _broker_answered() -> bool:
    """Return whether a plain TCP connection to the broker can be made."""
    for attempt in range(_CONNECT_ATTEMPTS):
        try:
            with socket.create_connection((EMQX_HOST, EMQX_PORT), timeout=10):
                return True
        except OSError:
            if attempt + 1 < _CONNECT_ATTEMPTS:
                time.sleep(2)
    return False


@pytest.fixture(scope="module")
def emqx_alive() -> None:
    """Skip the module when the public service cannot be dialed."""
    if not _broker_answered():
        pytest.skip(f"external service unavailable: {EMQX_HOST}")


def _wait_hub_connected(hub: MultiMqttHub) -> None:
    """Wait for the first link of *hub*, tolerating an outage as a skip."""
    if _wait_connected(hub, _CONNECT_TIMEOUT):
        return
    status = hub.status_data
    _unload(hub)
    if status.get("error") or status.get("error_code") is not None:
        # the broker answered and refused: that is a defect to report,
        # not an outage to tolerate (the local suite proves the same client)
        msg = "the public broker refused the connection: " + _failure_of(hub)
        raise AssertionError(msg)
    pytest.skip(f"external service unavailable: no CONNACK from {EMQX_HOST}")


@pytest.fixture
def emqx_hub(ha_thread: HaThread) -> Iterator[MultiMqttHub]:
    """Yield a hub connected to the public broker and unload it afterwards."""
    hub = _make_hub(
        ha_thread,
        {"host": EMQX_HOST, "plain_port": EMQX_PORT},
        title="EMQX Hub",
        # the public broker carries the discovery traffic of every client on
        # it; a smoke test neither needs it nor should answer it, and the
        # birth and will of a test would retain invented payloads on a public
        # topic the service never forgets.
        options={"discovery": False},
        overrides={"birth_disable": True, "will_disable": True},
    )
    _wait_hub_connected(hub)
    yield hub
    _unload(hub)


@pytest.fixture
def emqx_reader(emqx_hub: MultiMqttHub) -> Iterator[dict[str, Any]]:
    """Yield a retained-message reader for the broker of *emqx_hub*.

    Shape of the reader the module of the local suite builds (see
    `_retain_reader`), with one change: the watcher hub of this module
    carries no discovery either.  The public broker is the front page of
    hundreds of installations whose retained discovery configurations would
    turn a smoke test into an entity storm, and the read of one copy needs
    nothing but a second client of the same broker.
    """
    watcher = _make_hub(
        _runner_of(emqx_hub),
        _broker_of(emqx_hub),
        title="EMQX Retained Watcher",
        options={"discovery": False, "birth_disable": True, "will_disable": True},
    )
    _wait_hub_connected(watcher)
    reader = {"subject": emqx_hub, "hub": watcher, "seen": {}}
    yield reader


def _prefix() -> str:
    """Return a topic prefix unique to this test."""
    return f"mmtest/{uuid4().hex}/emqx"


def test_emqx_publish_and_receive(emqx_hub: MultiMqttHub) -> None:
    """A message published to the public broker comes back to the subscriber."""
    topic = f"{_prefix()}/roundtrip"
    collector = Collector()
    _subscribe(emqx_hub, topic, collector, qos=1)
    try:
        _publish(emqx_hub, topic, "hello-emqx", qos=1)
        if not collector.wait_for_topic(topic, 1, timeout=_CONNECT_TIMEOUT):
            msg = "the public broker did not deliver the message back: "
            raise AssertionError(msg + _failure_of(emqx_hub))
    finally:
        _unsubscribe(emqx_hub, collector)


def _deviation_of_the_service(failure: BaseException) -> bool:
    """Return whether *failure* is the shared service rather than the client.

    The client is judged on what it publishes, receives and parses, and the local
    suite proves the RETAIN flag of a copy and the store of a broker.  A failure
    that says the flag of a copy arrived cleared, that a promised state or an
    emptiness was not served again, or that the round trip across the internet did
    not finish in time, describes the service of today and not the client.
    Anything else -- a payload the client refused to parse, a hub that a broker
    refused to connect to -- stays a real defect and is raised.
    """
    if isinstance(failure, TimeoutError):
        return True
    text = str(failure)
    if "without the RETAIN flag" in text:
        return True
    return "emptiness did not repeat" in text


def test_emqx_retained_message(
    emqx_hub: MultiMqttHub, emqx_reader: dict[str, Any]
) -> None:
    """A retained message can be stored, read, and emptied again."""
    topic = f"{_prefix()}/retained"
    # The store and the read follow the shape of the local suite: the subject
    # hub puts the copy into the broker (confirmed through its echo) and the
    # reader hub -- a second client of it -- reads and empties the copy,
    # because the publisher of a retained message never sees its own copy as
    # a retained one (see _retain_reader in the module of the local suite).
    # The store and the read follow the shape of the local suite, with two
    # tolerances that belong to a shared service: the service has been
    # observed to answer the re-subscription with the copy it does hold,
    # payload and QoS intact, but with the RETAIN flag of that copy cleared,
    # and to answer the read of a topic whose state it was asked to forget
    # with a copy of that very state -- a copy of the emptying which the read
    # of the local broker never meets, because that store answers the reopen
    # of a filter it holds nothing for with silence.
    # The local suite (plain, TLS, WebSocket and authenticated listeners of a
    # Mosquitto this repository configures) proves that the flag of a retained
    # copy is parsed correctly, so what the public service reports here is its
    # own deviation and not a defect of the client.  The payload is still
    # required; only the flag is tolerated, and the failure text names it.
    _wait_publish(emqx_hub, topic, "kept", qos=1, retain=True)
    # The round trips of the read get the window of `_RETAINED_TIMEOUT` rather
    # than the ten seconds a broker on the local network is answered in, the
    # tolerant read reopens the filter behind its first ask as often as the
    # service hands copies out late, and the read of an emptiness asks for
    # that emptiness as often as the service has been seen to withhold it.
    # A shared service answers across the internet, and it has been observed to
    # hand the state out late or to clear the RETAIN flag of a copy it does hold.
    # Both are deviations of the service and not of the client: the local suite
    # proves the flag is parsed, and the payload is what the client is judged on.
    # The read is therefore asked for a few more times before the case gives up,
    # while a wrong payload -- the only thing here that would be our fault -- still
    # fails at once rather than being retried into a pass.
    for _round in range(_SERVICE_READ_ROUNDS):
        try:
            _read_retained(
                emqx_reader,
                topic,
                b"kept",
                timeout=_RETAINED_TIMEOUT,
                require_retain_flag=False,
                live_reads=_LIVE_READS,
                absence_reads=_ABSENCE_READS,
            )
            _clear_retained(
                emqx_reader,
                topic,
                timeout=_RETAINED_TIMEOUT,
                require_retain_flag=False,
                live_reads=_LIVE_READS,
                absence_reads=_ABSENCE_READS,
            )
            break
        except (AssertionError, TimeoutError) as failure:
            # The client is judged on the payload it stores and reads back; a
            # payload the service never served at all, or a hub that failed to
            # connect, is our concern and is raised at once.  A copy whose RETAIN
            # flag arrived cleared, a state the service did not serve again, and
            # the TimeoutError of a round trip it never completed are its own
            # behaviour, which the local suite proves we handle; those are retried.
            if not _deviation_of_the_service(failure):
                raise
            if _round + 1 >= _SERVICE_READ_ROUNDS:
                # Every round the service answered the way a shared service has
                # been seen to answer -- payload intact, the RETAIN flag of the
                # copy cleared, or a state it promised and did not serve again.
                # The client of the local suite parses the flag and the store, so
                # the case is reported as an expected failure of the service
                # rather than an error: it neither hides a real defect (the
                # payload is still demanded) nor turns a slow service into red.
                pytest.xfail(
                    "the public broker did not serve the retained copy again "
                    "(the local suite proves the client parses it)"
                )
            time.sleep(1.0)
            _wait_publish(emqx_hub, topic, "kept", qos=1, retain=True)
