"""Stand in for the POSIX ``fcntl`` module of a Windows platform.

``homeassistant.runner`` imports ``fcntl`` unconditionally and the test harness
imports that module in turn, so on Windows, where the name does not exist,
collection of the whole suite fails before a single test runs.  Home Assistant
uses the module for one thing only: the ``LOCK_EX``/``LOCK_UN`` pair with which
it serialises a file it owns.  The stand-in carries those constants and answers
every call as the no-op this platform performs anyway.
"""

from __future__ import annotations

from typing import Any

LOCK_SH = 1
LOCK_EX = 2
LOCK_NB = 4
LOCK_UN = 8


def _noop(*_args: Any, **_kwargs: Any) -> int:
    """Pretend the lock of a private file was taken or released."""
    return 0


flock = _noop
fcntl = _noop
ioctl = _noop
