"""Where Home Assistant pins the packages a host may already carry.

The integration declares a lower bound for ``websockets`` rather than a pin, so the
bound is not our invention: it is read back from the cores this suite gates against.
Those cores keep their constraints in two different layouts -- a wheel of 2025.11 or
newer ships them as package data, while the wheel of 2025.1 ships none at all and has
to be asked of its release tag -- so both routes are answered here instead of one of
them being assumed.  Nothing is asserted about Home Assistant in this module; it only
reads, and leaves the claims to the tests.
"""

from __future__ import annotations

import json
import re
import urllib.request
import zipfile
from importlib import metadata
from pathlib import Path
from urllib.error import URLError

import pytest

#: Where a core that ships its constraints as package data keeps them.
_PACKAGE_DATA = "homeassistant/package_constraints.txt"

#: The wheels of the gated cores, newest first.
_CORE_WHEELS = tuple(
    sorted(Path(__file__).parents[1].glob("_hadist/homeassistant-*.whl"), reverse=True)
)

#: The gated releases whose wheel carries no constraints, so their own numbers are
#: asked of the release tag rather than remembered as a literal.
_TAGS_WITHOUT_PACKAGED_CONSTRAINTS = ("2025.1.4",)

#: Where the answer of a tag is kept, so an offline run still states the same fact.
_CACHE = Path(__file__).parents[1] / "_core_constraints_cache.json"

_RAW = "https://raw.githubusercontent.com/home-assistant/core/{tag}/{path}"

_NAME_BEFORE_OPERATOR = re.compile(r"[<>=!~;\[ ]")


def core_wheels() -> tuple[Path, ...]:
    """Return the wheels of the gated cores, newest first."""
    return _CORE_WHEELS


def constraints_of_newest_core() -> dict[str, str]:
    """Return the constraints of the newest gated core.

    That core is the layout an integration installed today has to coexist with, so its
    numbers are the ones worth reusing.
    """
    assert _CORE_WHEELS, "no Home Assistant wheels to read constraints from"
    return constraints_of_wheel(_CORE_WHEELS[0])


def constraint_lines_for(project: str) -> dict[str, str]:
    """Return the constraint of every gated core that names *project*.

    The key says where the line came from, so a claim can name its source: the file of
    a wheel, or the tag of a release whose wheel ships no constraints.  A core with
    nothing to say about *project* is absent rather than reported as an empty line.
    """
    lines: dict[str, str] = {}
    for wheel in _CORE_WHEELS:
        entry = constraints_of_wheel(wheel).get(project)
        if entry:
            lines[wheel.name] = entry
    for tag in _TAGS_WITHOUT_PACKAGED_CONSTRAINTS:
        entry = constraints_of_release(tag).get(project)
        if entry:
            lines[tag] = entry
    return lines


def constraints_of_wheel(wheel: Path) -> dict[str, str]:
    """Return the constraints of one Home Assistant wheel."""
    with zipfile.ZipFile(wheel) as archive:
        entries = [name for name in archive.namelist() if name == _PACKAGE_DATA]
        assert entries, f"{wheel.name} ships no {_PACKAGE_DATA}"
        text = archive.read(entries[0]).decode("utf-8")
    return _parse(text)


def constraints_of_release(tag: str) -> dict[str, str]:
    """Return the constraints a Home Assistant tag declares, from cache or from GitHub.

    A gated release whose wheel carries no constraints is a fact about a release that
    is already out, so the answer is cached as soon as it is read: a later run states it
    whether or not the network is there, and a first run without network skips rather
    than failing a gate for want of a connection.  The URL is not read from anywhere, so
    the audit that S310 raises is answered by the literal below rather than skipped.
    """
    cached = _read_cache().get(tag)
    if cached is not None:
        return _parse(cached)
    url = _RAW.format(tag=tag, path=_PACKAGE_DATA)
    try:
        text = urllib.request.urlopen(url, timeout=30).read().decode("utf-8")  # noqa: S310
    except (URLError, TimeoutError, OSError) as err:
        pytest.skip(f"{url} is neither cached nor reachable ({err})")
    _write_cache(tag, text)
    return _parse(text)


def constraints_of_installed_core() -> dict[str, str] | None:
    """Return the constraints of the running core, or None where it ships none."""
    text = metadata.distribution("homeassistant").read_text(_PACKAGE_DATA) or ""
    if not text:
        return None
    return _parse(text)


def version_of(constraint: str) -> str:
    """Return the version a constraint line points at, operators aside."""
    match = re.search(r"\d+(?:\.\d+)*", constraint)
    assert match is not None, constraint
    return match.group(0)


def _read_cache() -> dict[str, str]:
    if not _CACHE.is_file():
        return {}
    return json.loads(_CACHE.read_text(encoding="utf-8"))


def _write_cache(tag: str, text: str) -> None:
    cache = _read_cache()
    cache[tag] = text
    _CACHE.write_text(json.dumps(cache, indent=1, sort_keys=True), encoding="utf-8")


def _parse(text: str) -> dict[str, str]:
    """Turn a pip constraint file into project name to the line that names it."""
    constraints: dict[str, str] = {}
    for raw in text.splitlines():
        entry = raw.strip()
        if not entry or entry.startswith("#"):
            continue
        name = _NAME_BEFORE_OPERATOR.split(entry, maxsplit=1)[0].strip().lower()
        constraints[name] = entry
    return constraints
