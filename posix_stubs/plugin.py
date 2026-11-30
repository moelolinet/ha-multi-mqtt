"""Early pytest plugin: give Windows the POSIX modules Home Assistant imports.

The harness of Home Assistant imports ``homeassistant.runner``, which imports
``fcntl`` and, through ``homeassistant.util.resource``, ``resource``; neither
exists on Windows.  The stubs have to answer those imports before the harness
is collected, which is why this lives in a package of its own and runs as an
``-p`` plugin: pytest imports ``-p`` plugins before any other plugin, so the
stubs are in ``sys.modules`` while the harness is still being imported.

On a POSIX platform the real modules win and nothing is installed.  See
:mod:`tests.harness` for what the two stubs cover and why that is enough.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_HERE = Path(__file__).parent

#: The stub of every module the platform might be missing.
_STUBS = {"fcntl": "_fcntl_stub.py", "resource": "_resource_stub.py"}


def _install(name: str, source: Path) -> None:
    """Load *source* under *name* unless the platform already provides it."""
    if name in sys.modules:
        return
    try:
        importlib.import_module(name)
    except ImportError:
        pass
    else:
        return
    spec = importlib.util.spec_from_file_location(f"_{name}", source)
    if spec is None or spec.loader is None:  # pragma: no cover - our own file
        return
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)


if sys.platform == "win32":
    for _name, _file in _STUBS.items():
        _install(_name, _HERE / _file)
