"""Local broker fixture for the integration tests.

:func:`broker_info` yields the connection data the hub under test is pointed
at.  There are two modes:

* ``MULTI_MQTT_TEST_HOST`` set - the broker is already running (the
  ``eclipse-mosquitto:2`` service container of the CI job, or a broker the
  developer started by hand) and only its ports are described here
  (``MULTI_MQTT_PLAIN_PORT``, ``MULTI_MQTT_SPARE_PORT``,
  ``MULTI_MQTT_AUTH_PORT``, ``MULTI_MQTT_TLS_PORT``, ``MULTI_MQTT_WS_PORT``,
  ``MULTI_MQTT_USER``/``MULTI_MQTT_PASSWORD`` and ``MULTI_MQTT_CAFILE``);
* otherwise - Mosquitto from ``tools/mosquitto`` (override with
  ``MULTI_MQTT_MOSQUITTO``) is started per session on free high ports from a
  temporary configuration file.

The configuration always provides

* a plain TCP listener that allows anonymous clients (most of the tests),
* a WebSocket listener on the same terms,
* a TLS listener using the self-signed material in ``tests/tls`` when present,
* a second plain listener that *requires* the password file, because an
  anonymous listener can never reject bad credentials and the authentication
  cases need a broker that does,
* a spare plain listener, so a hub can be moved to another port (and back) to
  observe a reconnect.

Listeners a broker does not provide are reported as ``None`` so the matching
test cases skip instead of failing.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).parent
ROOT = HERE.parent
MOSQUITTO = os.environ.get(
    "MULTI_MQTT_MOSQUITTO", str(ROOT / "tools" / "mosquitto" / "mosquitto.exe")
)
#: directory holding the TLS material (``cafile``/``certfile``/``keyfile``)
TLS_DIR = Path(os.environ.get("MULTI_MQTT_TLS_DIR", str(HERE / "tls")))
#: set when an already running broker should be used
PASSTHRU = os.environ.get("MULTI_MQTT_TEST_HOST") is not None


def _free_port() -> int:
    """Return a port the OS is not using."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_port(host: str, port: int, timeout: float = 20.0) -> bool:
    """Return True once *port* accepts a TCP connection."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def _env_int(name: str) -> int | None:
    """Return an integer environment variable, or None when unset or empty."""
    raw = os.environ.get(name, "")
    return int(raw) if raw else None


def _from_env() -> dict[str, Any]:
    """Describe an already running broker through the ``MULTI_MQTT_*`` vars."""
    host = str(os.environ["MULTI_MQTT_TEST_HOST"])
    plain = (
        _env_int("MULTI_MQTT_PLAIN_PORT") or _env_int("MULTI_MQTT_TEST_PORT") or 1883
    )
    auth = _env_int("MULTI_MQTT_AUTH_PORT")
    tls = _env_int("MULTI_MQTT_TLS_PORT")
    ws = _env_int("MULTI_MQTT_WS_PORT")
    raw_ca = os.environ.get("MULTI_MQTT_CAFILE", "")
    cafile = raw_ca if raw_ca and Path(raw_ca).is_file() else None
    if tls and not cafile:
        # without the CA a hostname-verified TLS connection cannot be tested
        tls = None
    if not _wait_port(host, plain, 60):
        pytest.fail(f"the broker {host}:{plain} does not accept connections")
    return {
        "host": host,
        "plain_port": plain,
        # the spare listener defaults to a second port on the same host; a
        # broker that exposes only one cannot run the reconnect cases
        "spare_port": _env_int("MULTI_MQTT_SPARE_PORT"),
        # an anonymous and an authenticated listener have to be different ports
        "auth_port": auth if auth and auth != plain else None,
        "tls_port": tls,
        "ws_port": ws,
        "user": os.environ.get("MULTI_MQTT_USER", "test-user"),
        "password": os.environ.get("MULTI_MQTT_PASSWORD", "test-pass"),
        "cafile": cafile,
    }


def _mosquitto_config(tmp: Path, ports: tuple[int, ...]) -> tuple[Path, bool]:
    """Write a Mosquitto configuration and return it with the TLS status.

    *ports* are ``(plain, spare, auth, tls, ws)``; ``spare`` is a second
    anonymous listener (see :mod:`tests.test_broker_local`).
    """
    plain, spare, auth, tls, ws = ports
    pwfile = tmp / "pwfile"
    pwfile.write_bytes(b"")
    passwd = Path(MOSQUITTO).with_name("mosquitto_passwd")
    subprocess.run(  # noqa: S603 - fixed command, no shell
        [
            str(passwd.with_suffix(".exe") if os.name == "nt" else passwd),
            "-b",
            str(pwfile),
            "test-user",
            "test-pass",
        ],
        check=True,
        capture_output=True,
    )
    crt, key = TLS_DIR / "server.crt", TLS_DIR / "server.key"
    lines = [
        f"listener {plain} 127.0.0.1",
        "allow_anonymous true",
        # a second anonymous listener: the reconnect cases disconnect a hub by
        # moving it to a port where its client id is unknown, so a hub that
        # reconnects to the first one can be observed doing exactly that
        f"listener {spare} 127.0.0.1",
        "allow_anonymous true",
        # authentication requires a listener that rejects anonymous clients
        f"listener {auth} 127.0.0.1",
        "allow_anonymous false",
        f"password_file {pwfile}",
    ]
    tls_ok = crt.is_file() and key.is_file()
    if tls_ok:
        lines += [
            f"listener {tls} 127.0.0.1",
            f"cafile {crt}",
            f"certfile {crt}",
            f"keyfile {key}",
            "require_certificate false",
            "tls_version tlsv1.2",
            "allow_anonymous true",
        ]
    lines += [
        f"listener {ws} 127.0.0.1",
        "protocol websockets",
        "allow_anonymous true",
    ]
    conf = tmp / "mosquitto.conf"
    conf.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return conf, tls_ok


def _start_mosquitto() -> tuple[subprocess.Popen[bytes], Path, dict[str, Any]]:
    """Start a local Mosquitto and return it with its connection data."""
    if not Path(MOSQUITTO).is_file():
        pytest.skip(
            f"no Mosquitto at {MOSQUITTO}; install one or set MULTI_MQTT_MOSQUITTO"
        )
    ports = tuple(_free_port() for _ in range(5))  # plain, spare, auth, tls, ws
    tmp = Path(tempfile.mkdtemp(prefix="mm-mosq-"))
    conf, tls_ok = _mosquitto_config(tmp, ports)
    proc = subprocess.Popen(  # noqa: S603 - fixed command, no shell
        [MOSQUITTO, "-c", str(conf)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if not all(_wait_port("127.0.0.1", port) for port in ports[:2]):
        proc.terminate()
        shutil.rmtree(tmp, ignore_errors=True)
        pytest.fail("the local Mosquitto did not start")
    info = {
        "host": "127.0.0.1",
        "plain_port": ports[0],
        "spare_port": ports[1],
        "auth_port": ports[2],
        "tls_port": ports[3] if tls_ok else None,
        "ws_port": ports[4],
        "user": "test-user",
        "password": "test-pass",
        "cafile": str(TLS_DIR / "server.crt") if tls_ok else None,
    }
    return proc, tmp, info


@pytest.fixture(scope="session")
def broker_info() -> Iterator[dict[str, Any]]:
    """Yield the connection data of the broker used by the integration tests."""
    if PASSTHRU:
        yield _from_env()
        return
    proc, tmp, info = _start_mosquitto()
    try:
        yield info
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmp, ignore_errors=True)
