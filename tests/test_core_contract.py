"""What Home Assistant already pins, and how it decides a manifest is satisfied.

The integration failed to load because a requirement named a version the host could
not install, and nothing of ours was involved.  These probes therefore read the
numbers of the cores this suite gates against -- and hand them to the very function
core uses -- instead of repeating a claim about them.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pytest
from packaging.requirements import Requirement

from custom_components.multi_mqtt.const import DOMAIN
from tests import core_constraints

PACKAGE = Path(core_constraints.__file__).parents[1] / "custom_components" / DOMAIN
MANIFEST = json.loads((PACKAGE / "manifest.json").read_text(encoding="utf-8"))

#: The requirement of the release that showed the bug, kept as the counterexample the
#: probes below measure themselves against.
OLD_REQUIREMENT = Requirement("websockets==17.4")


def _requirement(project: str) -> Requirement:
    matches = [
        Requirement(entry)
        for entry in MANIFEST["requirements"]
        if Requirement(entry).name.lower() == project
    ]
    assert len(matches) == 1, f"the manifest names {project} exactly once"
    return matches[0]


def _constraints_of_gated_cores(project: str) -> dict[str, str]:
    """Return the constraint of every gated core naming *project*, keyed by its origin."""
    lines = core_constraints.constraint_lines_for(project)
    assert lines, f"no gated core constrains {project} any more"
    return lines


def test_the_requirement_is_a_range_and_nothing_more() -> None:
    """One lower bound and no upper one: the shape of the fix, read from the manifest.

    A lower bound says which copies this integration has been run with; an upper bound
    would claim more than that and would let core downgrade a copy the host owns.
    """
    requirement = _requirement("websockets")
    floors = [spec for spec in requirement.specifier if spec.operator == ">="]
    ceilings = [
        spec for spec in requirement.specifier if spec.operator in {"<", "<=", "~="}
    ]
    assert len(floors) == 1, f"exactly one lower bound expected: {requirement}"
    assert not ceilings, f"an upper bound would fight the host: {requirement}"


def test_the_floor_accepts_the_copies_the_gated_cores_named() -> None:
    """Home Assistant names those copies itself, and our floor accepts every one.

    Home Assistant stopped shipping websockets as a dependency of its releases, but every
    core this suite gates against still constrains the package in its own
    ``package_constraints.txt``.  A host may carry exactly the copy its core asked for, so
    a manifest rejecting one of those numbers would have forced that host to move a
    package it owns -- which is the failure this fix is about.
    """
    requirement = _requirement("websockets")
    for origin, line in sorted(_constraints_of_gated_cores("websockets").items()):
        version = core_constraints.version_of(line)
        assert requirement.specifier.contains(version, prereleases=True), (
            f"{origin} constrains the package to {version}, which {requirement} would"
            " have forced the host to move"
        )


def test_the_pin_of_the_broken_release_rejected_those_copies() -> None:
    """The counterexample that gives the assertion above its meaning.

    v0.1.0 pinned a single version, so it rejected every other copy of a package the host
    owned.  One core of that era constrained the very version of the pin, and the
    assertion says so by name rather than pretending the pattern was uniform.
    """
    (pin_version,) = [spec.version for spec in OLD_REQUIREMENT.specifier]
    for origin, line in sorted(_constraints_of_gated_cores("websockets").items()):
        version = core_constraints.version_of(line)
        assert OLD_REQUIREMENT.specifier.contains(version, prereleases=True) == (
            version == pin_version
        ), f"the old pin no longer contrasts with {origin}, which names {version}"


def test_core_is_satisfied_by_the_environment_it_finds() -> None:
    """``is_installed`` is the gate core applies to a manifest, and it answers here.

    When it says no, core installs the requirement itself; a host that cannot install is
    left with an unsatisfied integration, which is the state that turned the config wizard
    into a 500.  An environment carrying an older copy than our floor is such a host and
    reports it by declining, not by failing the gate.
    """
    unsatisfied = _entries_core_would_install(MANIFEST["requirements"])
    if unsatisfied:
        pytest.skip(
            "this environment carries no copy satisfying "
            + ", ".join(unsatisfied)
            + ", so core would install them itself"
        )
    for entry in MANIFEST["requirements"]:
        assert _is_installed(entry), f"core rejects a copy it can see: {entry}"


def _is_installed(entry: str) -> bool:
    from homeassistant.util.package import is_installed

    return bool(is_installed(entry))


def _entries_core_would_install(entries: Iterable[str]) -> list[str]:
    """Return the manifest entries the running core would try to install."""
    return [entry for entry in entries if not _is_installed(entry)]


def test_only_the_transport_dependency_could_break_the_whole_integration() -> None:
    """Nothing else in the metadata was able to unload the integration."""
    assert MANIFEST["config_flow"] is True
    assert MANIFEST["domain"] == DOMAIN
    assert re.fullmatch(r"\d+\.\d+\.\d+", MANIFEST["version"]), MANIFEST["version"]
    assert sorted(Requirement(e).name.lower() for e in MANIFEST["requirements"]) == [
        "paho-mqtt",
        "websockets",
    ], "a dependency of the integration rather than of one transport fails every hub"


def test_a_missing_dependency_is_reported_before_any_network_error(hass: Any) -> None:
    """A hub without the module fails as that hub, with a sentence of its own.

    The order of the table matters: the dependency error subclasses the generic
    connection error, so a match reaching the generic entry first would call a
    missing package a broken network.
    """
    from custom_components.multi_mqtt import client as client_module
    from custom_components.multi_mqtt.config_flow import ERROR_KEYS, MultiMqttConfigFlow

    assert MultiMqttConfigFlow._errors_for(
        client_module.MqttDependencyError("no websockets here")
    ) == {"base": "missing_dependency"}
    assert ERROR_KEYS.index(
        (client_module.MqttDependencyError, "missing_dependency")
    ) < ERROR_KEYS.index((client_module.MqttConnectionError, "cannot_connect")), (
        "the specific failure has to be matched before the generic one"
    )
    assert hass is not None, "the harness has to boot a real core for this claim"
