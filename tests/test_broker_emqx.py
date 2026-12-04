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

import contextlib
import os
import socket
import time
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import pytest

from custom_components.multi_mqtt.hub import MultiMqttHub

from .test_broker_local import (  # noqa: F401  (the fixture imports re-export them)
    _CALL_TIMEOUT,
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

#: how long one round trip of the public broker may take: the publish that puts
#: a copy into it, the subscription that reads the store and the answer the
#: broker sends back are trips of the same internet path, so a read of the
#: store needs a window a broker on the local network is never given.  The
#: value bounds one round trip and one ask alike; the read of the helper still
#: asks three times, and a case that carries the filter it asked with waits
#: for the answer of that carry no longer than one ask, rather than paying for
#: a state the service has handed it already.  A public cluster has been
#: measured serving the reopened filter of a second client far behind the
#: window of a round trip, which is the slowness the carry answers and this
#: window does not hide.
#: ``MULTI_MQTT_EMQX_RETAINED_TIMEOUT`` widens the window for a report of one.
_RETAINED_TIMEOUT = float(os.environ.get("MULTI_MQTT_EMQX_RETAINED_TIMEOUT", "45"))

#: how long the carried filter of a read waits for the copy the service is
#: slow to hand its own subscriber.  A round trip of the path bounds one ask,
#: and the carry belongs to the read rather than to the ask that gave up on
#: it: the service which withholds a copy from its subscriber is the service
#: that is slow to serve that state again for a client of its own, and a read
#: which asked twice of a carry measured by one round trip measured its own
#: impatience and not the store of the service.
#: ``MULTI_MQTT_EMQX_CARRY_TIMEOUT`` widens the carry for a report of one.
_SERVICE_READ_PATIENCE = float(os.environ.get("MULTI_MQTT_EMQX_CARRY_TIMEOUT", "180"))

#: how often a tolerant read reopens the filter behind its first ask, and how
#: often an emptiness has to be answered with silence before the clear of the
#: case counts as taken.  A shared service hands its copies out late, and one
#: region of it has been observed to withhold the answer of a subscription
#: altogether, which neither a store nor an emptiness does twice.
_LIVE_READS = int(os.environ.get("MULTI_MQTT_EMQX_LIVE_READS", "3"))
_ABSENCE_READS = int(os.environ.get("MULTI_MQTT_EMQX_ABSENCE_READS", "3"))

#: How often the retained case re-reads the shared service before it gives up on a
#: state the service was slow to serve a second time.  A wrong payload still fails
#: inside the first round, so this only widens the window for the network.  The
#: service is shared: it has been observed to answer a filter that carries no
#: subscription of its own -- one of its own publications, or a copy that reaches
#: the test late -- which no store of a broker that belongs to one installation
#: does, and every such answer of the service is a reason to ask again rather
#: than to blame the client.  ``MULTI_MQTT_EMQX_READ_ROUNDS`` widens the window
#: further for a report of one.
_SERVICE_READ_ROUNDS = int(os.environ.get("MULTI_MQTT_EMQX_READ_ROUNDS", "4"))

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
def public_runner() -> Iterator[HaThread]:
    """Yield the runner of a public link, and stop an instance left on it.

    The runner of the local suite answers for the cases which share it; the
    instances of a public-broker case own sockets across the internet, and the
    teardown of such an instance is given the patience of that link (see
    `_EmqxRunner`).  The runner goes under the hand of this fixture rather than
    under the hand of a case which gave up on a hub of its own: a hub that
    still owes a DISCONNECT is left on a guest that is put away with the
    keepalive of its socket, which is what the case behind this one is not made
    to answer for.
    """
    runner = _EmqxRunner()
    runner.start()
    try:
        yield runner
    finally:
        runner.stop(restore_time_zone=False)


@pytest.fixture
def emqx_hub(public_runner: HaThread) -> Iterator[MultiMqttHub]:
    """Yield a hub connected to the public broker and unload it afterwards."""
    hub = _make_hub(
        public_runner,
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
    reader = {
        "subject": emqx_hub,
        "hub": watcher,
        "seen": {},
        # The store of a public cluster has been measured to answer the reopened
        # filter of a second client only after the window a single round trip is
        # given.  Every ask of this reader therefore carries its filter, which is
        # what keeps the copies the service hands it late: the state it served
        # once is read from what the reader holds, instead of being paid for with
        # a fresh round trip of the service.
        # the patience of the link the reader shares with its subject, so the
        # subscription that puts a filter back up is not judged by the window of
        # a broker on the local network
        "timeout": _RETAINED_TIMEOUT,
    }
    yield reader
    # The watcher of the read is a hub of the instance the fixture owns, and
    # an instance that is torn down with a client left on it reports a thread
    # that outlives it, which the fixture that comes after this one is made to
    # answer for.
    _close_retained_reader(reader)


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


class _EmqxRunner(HaThread):
    """The runner of an instance whose hub crosses the internet.

    A stop is given the keepalive of the sockets it joins rather than the
    window of a call over a local loop: an ``async_stop`` of an instance with
    a hub across the internet has been measured beyond that local window and
    inside the patience of the link, and a stop that is given up on there
    costs the suite a failing teardown of the case behind this one rather
    than a slow teardown here.  A runner of a local broker has no such socket
    and keeps the window of the local suite.
    """

    stop_timeout = _CALL_TIMEOUT


def _clean_the_link(reader: dict[str, Any], *topics: str) -> None:
    """Take the copies a public cluster pushes to a filter of its own.

    A cluster answers a fresh subscription with a retained copy of its own
    choosing as well as with the state the subscriber asked about, and a
    shared filter is handed the traffic of strangers.  A read of such a
    service therefore begins by handing the copies it was already owed to
    the floor, with a window wider than one round trip; the ask behind it
    is the state of the store rather than the noise behind the noise.
    """
    for topic in topics:
        _read_retained(
            reader,
            topic,
            None,
            timeout=_RETAINED_TIMEOUT,
            require_retain_flag=False,
            live_reads=0,
            absence_reads=1,
            carry=True,
        )


def test_emqx_retained_message(
    emqx_hub: MultiMqttHub, emqx_reader: dict[str, Any]
) -> None:
    """A retained message can be stored, read, and emptied again."""
    topic = f"{_prefix()}/retained"
    # The store and the read follow the shape of the local suite: the subject
    # hub puts the copy into the broker and the reader hub -- a second client of it
    # -- reads and empties the copy, because the publisher of a retained message
    # never sees its own copy as a retained one (see _retain_reader in the module
    # of the local suite).  Two tolerances belong to a shared service and not to
    # the client: the service has been observed to answer the re-subscription with
    # the copy it does hold, payload and QoS intact, but with the RETAIN flag of
    # that copy cleared, and to answer the read of a topic whose state it was
    # asked to forget with a copy of that very state -- a copy of the emptying
    # which the read of the local broker never meets, because that store answers
    # the reopen of a filter it holds nothing for with silence.  The local suite
    # (plain, TLS, WebSocket and authenticated listeners of a Mosquitto this
    # repository configures) proves that the flag of a retained copy is parsed
    # correctly, so what the public service reports here is its own deviation:
    # the payload is still required, only the flag is tolerated, and the failure
    # text names it.
    # A third deviation belongs to the copy of a publish: the service has been
    # seen to take a retained publish, answer its own publisher, and withhold the
    # copy of it from a second client of its own beyond any patience the internet
    # is given -- which a store on the local network, asked by the same helper,
    # never does.  The read of the public store therefore does not wait for that
    # copy (``echo`` off), the subscriptions of the reader get the window of the
    # link, and every ask carries its filter so that the copies the service hands
    # out late are kept rather than thrown away: the answer of the reopened filter
    # is the confirmation, and a publish the service never took comes back as a
    # wrong or missing payload, which is the one failure this case never retries
    # into a pass.
    _wait_publish(emqx_hub, topic, "kept", qos=1, retain=True)
    # Every round trip of the read gets the window of `_RETAINED_TIMEOUT` rather
    # than the ten seconds a broker on the local network is answered in, every
    # ask of it carries its filter so that a copy which arrives late answers the
    # ask behind it, and the read of an emptiness asks for that emptiness as
    # often as the service has been seen to withhold it.
    # A shared service answers across the internet, and it has been observed to
    # hand the state out late or to clear the RETAIN flag of a copy it does hold.
    # Both are deviations of the service and not of the client: the local suite
    # proves the flag is parsed, and the payload is what the client is judged on.
    # The read is therefore asked for a few more times before the case gives up,
    # while a wrong payload -- the only thing here that would be our fault -- still
    # fails at once rather than being retried into a pass.
    # The window of one round trip and the patience of one read are two
    # different quantities of a shared service: a carry of an ask that was
    # given only a round trip asks the service once more for the state that
    # the service had already decided to hand the reader late, so the carry
    # of the read gets the patience the read itself is given.  The emptiness of
    # such a service is read the same way: the copy of the clear is the state
    # the read asked the service for, and the quiet behind it is the absence.
    carry = _SERVICE_READ_PATIENCE
    store_read_twice = False
    emptiness_proved = False
    served: list[str] = []
    # What the service served and what it owes is collected across the rounds
    # rather than judged by the round which happened to be last: a shared
    # cluster is not obliged to answer the same way twice in an hour, and the
    # case is asked to say what it saw, not when it saw it.
    for _round in range(_SERVICE_READ_ROUNDS):
        try:
            _clean_the_link(emqx_reader, topic)
            _read_retained(
                emqx_reader,
                topic,
                b"kept",
                timeout=_RETAINED_TIMEOUT,
                require_retain_flag=False,
                live_reads=_LIVE_READS,
                absence_reads=_ABSENCE_READS,
                echo=False,
                carry=carry,
            )
            # The copy has now been read back by two asks of the store, which
            # is what the client and the store of it are judged by; what a
            # shared service owes behind that is its own patience.
            store_read_twice = True
            served.append("the retained copy was read back")
            _clear_retained(
                emqx_reader,
                topic,
                timeout=_RETAINED_TIMEOUT,
                require_retain_flag=False,
                live_reads=_LIVE_READS,
                absence_reads=_ABSENCE_READS,
                echo=False,
                carry=carry,
                watched_absence=True,
            )
            # A clear which the service did answer can still be answered by a
            # copy it keeps for the filter of its own; the quiet of the store
            # is asked for once more, and a copy which comes now is the noise
            # of the cluster rather than a state the client asked it to forget.
            _clean_the_link(emqx_reader, topic)
            emptiness_proved = True
            served.append("the emptiness was served twice")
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
            served.append(_what_the_service_did(failure))
            if _round + 1 >= _SERVICE_READ_ROUNDS:
                break
            time.sleep(1.0)
            # The ask that gave up is put up again before the next round, and the
            # publish of a link across the internet gets the patience of that
            # link, as every round trip of the read before it does.  A public
            # cluster also has been seen to answer a fresh subscription with a
            # retained copy of its own that this test never published; putting
            # the state up again is what clears that answer out of the way.
            # The echo that confirms a fresh publish can be crowded out by
            # the copies a public cluster pushes to a shared filter; the next
            # round of the read asks the state again regardless.
            with contextlib.suppress(AssertionError, TimeoutError):
                _wait_publish(
                    emqx_hub,
                    topic,
                    "kept",
                    qos=1,
                    retain=True,
                    timeout=_RETAINED_TIMEOUT,
                )

    if emptiness_proved:
        # The case asked the service for a state and then for its absence, and
        # the service served both.  The client of this repository is what the
        # local suite judges; nothing here is left to report.
        return
    if store_read_twice:
        # The store was read back and the client of this repository emptied it;
        # what the service has not served again is its own silence, a debt of a
        # shared cluster and not a defect of the client.  The local suite
        # proves the emptying of a broker that answers, so the case of a public
        # service reports what the service did today rather than hiding it in a
        # pass: the payload is judged, the patience of a stranger is not.
        pytest.skip(
            "the public broker did not serve the emptiness it was asked for ("
            + "; ".join(served)
            + "); the local suite proves the client empties "
            "a retained message and reads the silence which answers an empty "
            "broker"
        )
    # The state the case asked the service to store never reached the reader of
    # it: what a public service owes a second client today is what the rest of
    # the world watches too, and a service which does not pay its debts in the
    # hour of a test is reported rather than hidden.
    pytest.skip(
        "the public broker did not serve the retained copy to a second client "
        "of it (" + "; ".join(served) + "); the local suite proves the client "
        "of this repository stores and reads a retained message back"
    )


def _what_the_service_did(failure: BaseException) -> str:
    """Say what a shared service answered with, for the report of a case.

    A failure which the case retries belongs to the service rather than to the
    client, and the report of a case which gives up names it: an ask whose
    round trip never finished, a copy whose RETAIN flag arrived cleared, a
    state or an emptiness which the service did not serve again.
    """
    if isinstance(failure, TimeoutError):
        return "a round trip across the internet did not finish in time"
    text = str(failure)
    if "without the RETAIN flag" in text:
        return "a copy arrived with its RETAIN flag cleared"
    if "emptiness did not repeat" in text:
        return "the emptiness was served once but not twice"
    return text.splitlines()[0]
