"""Pytest plugin: keep sockets and the event loop usable for the network tests.

The Home Assistant test harness guards sockets and installs a loop policy that
breaks the loopback connections of these tests on Windows;
:mod:`tests.harness` explains and fixes both.  This module only wires those
fixes into the pytest lifecycle: before every test - and as early as
``pytest_configure`` - the real socket class and the selector event loop are
put back in place.  The loop-policy wrapper is *not* removed afterwards:
Home Assistant's own fixtures call ``asyncio.set_event_loop_policy`` again
during setup, and while the wrapper is in place such a request stays on the
selector loop instead of re-entering the proactor.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import paho.mqtt.client as _paho_client
import pytest

from custom_components.multi_mqtt import client as _mm_client

from .harness import (
    paho_getaddrinfo,
    patch_event_loop_policy,
    restore_real_sockets,
)


@pytest.fixture(autouse=True, scope="session")
def _sockets_enabled() -> Iterator[None]:
    """Keep the sockets of the network tests unguarded and on IPv4.

    Undoes pytest-socket's guarding for the whole session and installs the
    resolver hook of the integration together with the socket namespace that
    reaches it, so paho never dials the v6 loopback; :mod:`tests.harness`
    explains why both are needed on this platform.  The hook and the namespace
    stay installed for the whole session: nothing else runs against a broker.
    """
    restore_real_sockets()
    _mm_client.GETADDRINFO_OVERRIDE = paho_getaddrinfo
    _paho_client.socket = _mm_client.PAHO_SOCKET_NAMESPACE
    yield


def _clean_thread_loop() -> None:
    """Replace a closed loop left in this thread by the previous test.

    pytest-asyncio closes the loop it created when the test that owned it ends,
    but the policy of the thread keeps pointing at it.  The next test that asks
    the policy for the current loop then receives a closed one and every
    ``run_coroutine_threadsafe`` of the integration raises.  Home Assistant's
    own teardown clears that pointer only on some paths, so the plugin does it
    unconditionally: after a test the thread gets a fresh loop, which is what a
    loop-less interpreter would hand out anyway.
    """
    policy: Any = asyncio.get_event_loop_policy()
    try:
        loop = policy._local._loop
    except AttributeError:
        loop = None
    if loop is not None and loop.is_closed():
        policy.set_event_loop(policy.new_event_loop())


def _sockets_and_loop() -> None:
    """Put the real socket class and the IPv4 resolver back in place.

    Home Assistant's test harness re-arms the guard of pytest-socket during the
    setup of every test, so both the class and the hook of the integration have
    to be restored before every test and not only once per session.
    """
    restore_real_sockets()
    _mm_client.GETADDRINFO_OVERRIDE = paho_getaddrinfo
    _paho_client.socket = _mm_client.PAHO_SOCKET_NAMESPACE


def pytest_runtest_setup() -> None:
    """Restore real sockets and the selector loop before each test."""
    _sockets_and_loop()
    patch_event_loop_policy()


def pytest_runtest_teardown() -> None:
    """Drop a closed loop so the next test starts from a usable one."""
    _clean_thread_loop()


def pytest_configure(config: Any) -> None:
    """Patch the socket guard and the loop policy as early as possible."""
    _sockets_and_loop()
    patch_event_loop_policy()
