"""Give a Windows platform the POSIX modules Home Assistant imports.

Home Assistant imports both modules unconditionally from ``homeassistant.
runner``: ``fcntl``, whose locks it uses only to serialise a file it owns, and,
through ``homeassistant.util.resource``, ``resource``, whose descriptor limit it
raises at start-up.  The test harness of Home Assistant imports that runner
module in turn, so on Windows, where neither name exists, collection of the
whole suite fails before a single test runs.

The two stubs answer exactly what those imports and the two users of them
need: the lock constants and calls of the first, the descriptor limit of the
second, which the stub reports as already high enough.  Nothing else of either
module is reached, on this platform, by Home Assistant.

A stub cannot be installed from a conftest, because pytest imports the harness
- and with it ``homeassistant.runner`` - before it evaluates any conftest.  It
runs instead as a ``-p`` plugin, which pytest imports before every other
plugin; see ``pytest.ini``.  On a POSIX platform the real modules are importable
and nothing is installed, so the file is inert there.
"""
