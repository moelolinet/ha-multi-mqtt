"""Stand in for the POSIX ``resource`` module of a Windows platform.

``homeassistant.runner`` imports ``homeassistant.util.resource``, which imports
``resource`` unconditionally, so on Windows, where the name does not exist,
collection of the whole suite fails before a single test runs.  Home Assistant
uses the module for one thing only: raising the soft limit of ``RLIMIT_NOFILE``
at start-up.  The stand-in reports a limit that needs no raising, which is what
this platform effectively has, so the helper takes its quiet path.
"""

from __future__ import annotations

RLIMIT_NOFILE = 7


def getrlimit(_resource: int = 0) -> tuple[int, int]:
    """Return a descriptor limit that needs no raising."""
    return 1_048_576, 1_048_576


def setrlimit(_resource: int, _limits: tuple[int, int]) -> None:
    """Pretend the descriptor limit changed."""
