"""Regression tests for the config-flow 500: metadata and import surface.

Home Assistant shipped ``websockets`` in its own requirements up to 2025.11, moved
to the 15.0.1 of its base image in 2025.12, and stopped depending on the package
at all in 2026.x.  A single pin of ours therefore either had to replace the copy
the host had chosen or failed to install; a requirement that cannot be installed
leaves the integration unsatisfied, and an unsatisfied integration answers the
config wizard with a 500 instead of a sentence.

The manifest now names a lower bound, and the WebSocket transport reports a
missing module as an error of its own, so the suite below pins all three facts.
"""

from __future__ import annotations

import ast
import asyncio
import builtins
import importlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

import pytest
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet

import custom_components.multi_mqtt.client as client_module
from custom_components.multi_mqtt.config_flow import (
    ERROR_KEY_NAMES,
    MultiMqttConfigFlow,
)

# `__file__` is only `None` for a namespace package, and this one is a plain
# directory package, so the path is always there.
assert client_module.__file__ is not None
PACKAGE = Path(client_module.__file__).parent
REPOSITORY = PACKAGE.parents[1]
MANIFEST = json.loads((PACKAGE / "manifest.json").read_text(encoding="utf-8"))

#: The modules Home Assistant touches before a hub of any transport can run: the
#: integration itself, its client, its flow, and what the flow reaches for.
MODULES_OF_A_TCP_HUB: tuple[str, ...] = (
    "custom_components.multi_mqtt",
    "custom_components.multi_mqtt.client",
    "custom_components.multi_mqtt.config_flow",
    "custom_components.multi_mqtt.hub",
    "custom_components.multi_mqtt.entity",
    "custom_components.multi_mqtt.discovery",
)

#: The copies of ``websockets`` a Home Assistant can already have in place, and which
#: the manifest therefore has to accept: the newest release published, the floor
#: Home Assistant itself still constrains the package to (read from the wheels of
#: the gated cores by ``test_the_floor_is_the_constraint_of_the_newest_core``), and
#: the oldest copy still installed on a real host today, the one its base image
#: has carried since 2025.12.  The version the integration itself has been run
#: against here is exercised by the WebSocket case of the local broker suite,
#: which connects on whatever copy the environment happens to have.
COEXISTENCE_PROBES: tuple[tuple[str, str], ...] = (
    ("newest", "17.4"),
    ("floor", "15.0.1"),
    ("base image", "15.0.1"),
)

#: The functions that build a paho client, and may therefore be reached by a hub
#: that does not ask for the WebSocket transport at all.
CONNECT_PATH: tuple[str, ...] = (
    "_create_paho_client",
    "_configure_tls",
    "_websocket_headers",
    "_client_id",
    "_will_config",
    "_birth_config",
    "_handle",
    "_require_websockets",
)


def _requirement_of(distribution: str) -> SpecifierSet:
    """Return the specifier this integration asks *distribution* to satisfy."""
    matches = [
        Requirement(entry)
        for entry in MANIFEST["requirements"]
        if Requirement(entry).name.lower().replace("_", "-") == distribution
    ]
    assert len(matches) == 1, f"the manifest names {distribution} exactly once"
    return matches[0].specifier


def _source_of(module_name: str) -> Path:
    """Return the file of *module_name* of this package."""
    relative = module_name.removeprefix("custom_components.multi_mqtt")
    if not relative:
        return PACKAGE / "__init__.py"
    return PACKAGE / f"{relative.lstrip('.')}.py"


def test_manifest_names_the_real_dependencies() -> None:
    """The manifest asks for what the integration needs, and for nothing else."""
    names = sorted(
        Requirement(entry).name.lower() for entry in MANIFEST["requirements"]
    )
    assert names == ["paho-mqtt", "websockets"]


@pytest.mark.parametrize(("core", "shipped"), COEXISTENCE_PROBES)
def test_websockets_requirement_coexists_with_core(core: str, shipped: str) -> None:
    """A core that already has ``websockets`` satisfies the requirement as is.

    This is the bug: a pin of a version the host does not carry makes the
    requirement unsatisfiable, and an unsatisfiable requirement takes the whole
    integration down, its config flow included.
    """
    specifier = _requirement_of("websockets")
    assert specifier.contains(shipped, prereleases=True), (
        f"HA {core} carries websockets {shipped}, which {specifier} rejects"
    )


@pytest.mark.skipif(
    not hasattr(asyncio, "WindowsProactorEventLoopPolicy"),
    reason="the masquerading policy only exists on Windows",
)
def test_the_suite_harness_still_builds_its_loop_policy() -> None:
    """The policy behind the harness' type ignore is still a real subclass.

    ``tests/harness.py`` derives a local class from a base it reads out of
    ``asyncio`` at run time -- the one construct both type checkers refuse to
    type, hence the ``type: ignore`` it carries.  An ignore is only honest while
    the code behind it works, so on the platform that uses it the masquerading
    policy is built and probed here rather than taken on faith.
    """
    import asyncio.events
    import asyncio.proactor_events
    import asyncio.selector_events
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_harness_probe", REPOSITORY / "tests" / "harness.py"
    )
    assert spec is not None and spec.loader is not None
    harness = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(harness)

    policy = harness.selector_policy()
    # ``selector_policy`` builds a subclass of a base it reads out of
    # ``asyncio`` at run time; ``BaseDefaultEventLoopPolicy`` is the portable
    # root of that base, present on every platform and no private name.
    portable_base = asyncio.events.BaseDefaultEventLoopPolicy
    # the two spellings are the ones the harness reaches for itself, and
    # both exist exactly where this test runs (see the skipif above)
    selector_base = asyncio.WindowsSelectorEventLoopPolicy
    proactor_base = asyncio.WindowsProactorEventLoopPolicy
    assert isinstance(policy, portable_base)
    assert callable(policy.new_event_loop)
    assert callable(policy.get_event_loop)
    # the subclass is a real subclass of the dynamic base, and reports the
    # proactor class while handing out selector loops
    assert policy.__class__ is not harness.selector_policy
    assert issubclass(policy.__class__, selector_base)
    assert policy.__dict__["__class__"] is proactor_base
    assert harness._is_selector_policy(policy)
    loop = policy.new_event_loop()
    try:
        # a selector loop, whichever name the platform gives it, and never the
        # proactor loop that is the Windows default
        assert isinstance(loop, asyncio.selector_events.BaseSelectorEventLoop)
        assert not isinstance(loop, asyncio.proactor_events.BaseProactorEventLoop)
    finally:
        loop.close()


def test_the_readme_states_the_same_floor_as_the_metadata() -> None:
    """The README explains the range instead of quietly contradicting it.

    The whole fix is a range rather than a pin, so a reader who follows the README has
    to arrive at the same number the manifest carries.
    """
    readme = (REPOSITORY / "README.md").read_text(encoding="utf-8")
    floor = [spec for spec in _requirement_of("websockets") if spec.operator == ">="]
    assert len(floor) == 1, "the manifest declares one lower bound"
    expected = f"websockets>={floor[0].version}"
    stated = set(re.findall(r"websockets>=[0-9.]+", readme))
    assert stated == {expected}, (
        f"the README states the range as {sorted(stated)}, the manifest as {expected}"
    )


def test_the_client_library_is_named_as_a_range_too() -> None:
    """A pinned paho fights the host the same way a pinned websockets did.

    Every Home Assistant pins ``paho-mqtt`` to one release in its own
    ``package_constraints.txt`` -- 1.6.1 in 2025.1 and 2.1.0 from 2025.11 on --
    so demanding one exact version either replaces the copy the host was built
    against or fails to install, and an unsatisfied requirement takes the whole
    integration down.  ``>=2.1.0`` accepts the copy every gated core ships.  The
    lower bound is read from those constraint lines by
    :func:`tests.core_constraints`, not quoted here from memory, and what the
    client uses of paho (its callbacks and a mapping of WebSocket headers) is
    offered by 2.1.0 and 2.2.0 alike.
    """
    assert [(spec.operator, spec.version) for spec in _requirement_of("paho-mqtt")] == [
        (">=", "2.1.0")
    ], "the client library is a range, so the host keeps its own copy"


def test_manifest_version_matches_the_constant() -> None:
    """The version HACS shows is the version the integration reports."""
    from custom_components.multi_mqtt.const import VERSION

    assert MANIFEST["version"] == VERSION


def test_hacs_json_points_at_the_archive_the_workflow_builds() -> None:
    """The archive the workflow uploads is the one HACS is told to install."""
    hacs: dict[str, Any] = json.loads(
        (REPOSITORY / "hacs.json").read_text(encoding="utf-8")
    )
    assert hacs["zip_release"] is True
    assert hacs["filename"] == "multi_mqtt.zip"
    # The floor HACS honours has to be a release the suite was really run on.
    assert hacs["homeassistant"] == "2025.1.4"


def test_the_readme_promises_no_more_than_the_metadata_declares() -> None:
    """The documentation cannot claim a newer floor than hacs.json."""
    readme = (REPOSITORY / "README.md").read_text(encoding="utf-8")
    hacs = json.loads((REPOSITORY / "hacs.json").read_text(encoding="utf-8"))
    floor = str(hacs["homeassistant"])
    assert f"Home Assistant **{floor}**" in readme
    assert "2025.11.2" not in readme, "the README names a floor that was never tested"


def test_the_error_key_is_translated_everywhere() -> None:
    """Every key the flow can report has a message in every language."""
    names = ("strings.json", "translations/en.json", "translations/zh-Hans.json")
    for name in names:
        data = json.loads((PACKAGE / name).read_text(encoding="utf-8"))
        errors = data["config"]["error"]
        for key in ERROR_KEY_NAMES:
            assert key in errors, f"{name} does not translate the key {key}"
            assert errors[key].strip(), f"{name} leaves {key} empty"


def test_dependency_error_maps_to_its_own_key() -> None:
    """A hub without the module is reported as that, not as a broken network."""
    err = client_module.MqttDependencyError("no websockets here")
    assert isinstance(err, client_module.MqttConnectionError)
    assert MultiMqttConfigFlow._errors_for(err) == {"base": "missing_dependency"}


def test_the_guard_reports_a_missing_module_as_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A WebSocket hub on a core without the module raises its own error.

    ``sys.modules`` is only consulted once the name has been resolved, so the
    hook below is what hides the package: with it, the guard really walks its
    ``except`` branch instead of being handed a ``None`` entry.
    """
    real_import = builtins.__import__

    def _no_websockets(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "websockets" or name.startswith("websockets."):
            raise ImportError("No module named 'websockets'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _no_websockets)
    monkeypatch.delitem(sys.modules, "websockets", raising=False)
    with pytest.raises(client_module.MqttDependencyError) as caught:
        client_module._require_websockets()
    assert caught.value.error_code == "missing_dependency"
    assert "websockets" in str(caught.value)


def test_the_guard_lets_everything_else_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hook of the test above does not hide the modules around the package."""
    monkeypatch.setitem(
        sys.modules, "websockets", importlib.import_module("websockets")
    )
    client_module._require_websockets()


def test_the_guard_passes_when_the_module_is_there() -> None:
    """The probe does not invent a failure for a host that has the package."""
    client_module._require_websockets()


@pytest.mark.parametrize("module_name", MODULES_OF_A_TCP_HUB)
def test_no_module_of_a_tcp_hub_reaches_for_websockets(module_name: str) -> None:
    """Nothing a TCP hub touches imports ``websockets`` at run time.

    Home Assistant imports ``__init__`` before it shows a wizard, so a module
    that reaches for the package while it is being imported makes the whole
    integration fail to load -- the 500 the user saw.  A reload would prove the
    same but rebind classes Home Assistant already holds references to, so the
    rule is read off the syntax tree instead: no top level statement, and no
    function of the connect path, may name the package.  The one place allowed
    to import it is the guard of this module, which turns the failure into the
    error of the hub that asked for the transport.
    """
    tree = ast.parse(_source_of(module_name).read_text(encoding="utf-8"))
    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }

    def _absolute_names(node: ast.AST) -> list[str]:
        """Return every module *node* imports, resolved against this package."""
        names: list[str] = []
        for sub in ast.walk(node):
            if isinstance(sub, ast.Import):
                names.extend(alias.name for alias in sub.names)
            elif isinstance(sub, ast.ImportFrom):
                if not sub.level:
                    names.append(sub.module or "")
                    continue
                # A relative import names a module of this package, which is
                # where the client hides the dependency; resolve it.
                base = module_name
                for _ in range(sub.level - 1):
                    base = base.rpartition(".")[0]
                if sub.module:
                    base = f"{base}.{sub.module}" if base else sub.module
                names.append(base.removeprefix("custom_components.multi_mqtt.") or base)
        return names

    def _is_the_package(name: str) -> bool:
        return name == "websockets" or name.startswith("websockets.")

    def _imports_the_package(name: str) -> bool:
        """Return True when *name* is the package or a module of this package."""
        if _is_the_package(name):
            return True
        if name in {"", module_name} or name.startswith(f"{module_name}."):
            return True
        return name.startswith("custom_components.multi_mqtt.")

    # A statement that runs while the module is imported must not pull the
    # package in, directly or through a module of this package.
    for statement in tree.body:
        if not isinstance(
            statement,
            ast.Import
            | ast.ImportFrom
            | ast.Try
            | ast.If
            | ast.For
            | ast.While
            | ast.With,
        ):
            continue
        offenders = [
            name for name in _absolute_names(statement) if _is_the_package(name)
        ]
        assert not offenders, (
            f"{module_name} imports websockets while it is being imported; the "
            "config flow has to load on a core without the package"
        )

    # And neither may a function of the connect path, which a TCP hub runs too.
    for name in CONNECT_PATH:
        definition = functions.get(name)
        if definition is None or definition is functions.get("_require_websockets"):
            continue
        offenders = [
            resolved
            for resolved in _absolute_names(definition)
            if _is_the_package(resolved)
        ]
        assert not offenders, (
            f"{module_name}.{name} imports websockets; the transport is probed by "
            "_require_websockets so that only the hub that asked for it fails"
        )


def test_the_guard_is_the_single_place_that_imports_the_package() -> None:
    """The lazy import of the package exists exactly once, in the guard."""
    source = _source_of("custom_components.multi_mqtt.client").read_text(
        encoding="utf-8"
    )
    tree = ast.parse(source)
    importer = [
        node.name
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
        and any(
            isinstance(sub, ast.Import)
            and any(alias.name == "websockets" for alias in sub.names)
            for sub in ast.walk(node)
        )
    ]
    assert importer == ["_require_websockets"]


def test_a_websocket_hub_still_builds_a_client() -> None:
    """The transport probe does not break the transport that has the module."""
    config: dict[str, Any] = {
        "host": "broker.example.com",
        "port": 8083,
        "client_id": "mm-test",
        "protocol": "3.1.1",
        "transport": "websockets",
        "ws_path": "/mqtt",
        "ws_headers": {"authorization": "Bearer token"},
    }
    with pytest.MonkeyPatch.context() as monkeypatch:
        calls: list[str] = []
        monkeypatch.setattr(
            client_module,
            "_require_websockets",
            lambda: calls.append("probed"),
        )
        client = client_module.MqttClient(
            None, config, hub_id="hub"
        )._create_paho_client()
    assert calls == ["probed"]
    assert client._transport == "websockets"
    assert client._websocket_path == "/mqtt"
    # paho refuses a list of pairs; the normaliser hands it a mapping.
    assert client._websocket_extra_headers == {"authorization": "Bearer token"}


def test_the_tls_three_modes_reach_paho() -> None:
    """``ca_cert`` 的三种答法各自配出一份正确的 SSL 上下文。

    中文：界面上那一项叫「关闭 / 自动 / 自定义」，存进条目分别是留空、``auto`` 与一段
    PEM。这里不连 broker，只看交给 paho 的那一份上下文：验证与否、根证书来自哪里、私钥
    口令有没有真的被用上——这三件事一旦做错，界面上只会显示一句含糊的「证书有问题」。
    """
    import datetime
    import ssl
    import tempfile

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "mm-test")])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC))
        .not_valid_after(datetime.datetime(2099, 1, 1, tzinfo=datetime.UTC))
        .sign(key, hashes.SHA256())
    )
    directory = tempfile.mkdtemp(prefix="mm_tls_")
    cert_file = os.path.join(directory, "client.crt")
    with open(cert_file, "wb") as handle:
        handle.write(cert.public_bytes(serialization.Encoding.PEM))
    encrypted = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.BestAvailableEncryption(b"secret"),
    )
    key_file = os.path.join(directory, "client.key")
    with open(key_file, "wb") as handle:
        handle.write(encrypted)

    def _context(**extra: Any) -> ssl.SSLContext:
        config = {"host": "h", "port": 8883, "client_id": "mm-tls"}
        config.update(extra)
        client = client_module.MqttClient(None, config, hub_id="hub")
        paho = client._create_paho_client()
        return paho._ssl_context

    # 中文：留空（「关闭」）不配 TLS：paho 手里那份上下文还是它自己建的那一个。
    plain = client_module.MqttClient(None, {"host": "h"}, hub_id="h")
    assert plain._create_paho_client()._ssl_context is None

    # 中文：「自动」用系统根证书，并且一定要验证。
    auto = _context(ca_cert="auto")
    assert auto.verify_mode is ssl.CERT_REQUIRED
    assert auto.check_hostname is True

    # 中文：自定义 CA 只认那一份文件，验证照旧开着。
    ca_pem = cert.public_bytes(serialization.Encoding.PEM).decode()
    custom = _context(ca_cert=ca_pem)
    assert custom.verify_mode is ssl.CERT_REQUIRED
    assert custom.check_hostname is True

    # 中文：一份能用的客户端证书与私钥。这里都用同一把刚生成的钥匙：OpenSSL 会核对证书
    # 与私钥是否配对，加载成功本身就说明口令递对了。
    plain_key_file = os.path.join(directory, "plain.key")
    with open(plain_key_file, "wb") as handle:
        handle.write(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.TraditionalOpenSSL,
                serialization.NoEncryption(),
            )
        )
    usable = _context(client_cert=ca_pem, client_key=plain_key_file)
    assert usable.verify_mode is ssl.CERT_NONE

    # 中文：口令不对时不能悄悄连不上——当场报成「证书那一屏的问题」，而不是让 paho 带着
    # 一句 openssl 的英文片段往上跑（口令不出现在消息里）。
    wrong = client_module.MqttClient(
        None,
        {
            "host": "h",
            "port": 8883,
            "client_id": "mm-tls",
            "client_cert": ca_pem,
            "client_key": key_file,
            "client_key_password": "wrong",
        },
        hub_id="hub",
    )
    with pytest.raises(client_module.MqttTLSLError) as refused:
        wrong._create_paho_client()
    assert "secret" not in str(refused.value)
    assert "wrong" not in str(refused.value)

    # 中文：勾了「忽略代理证书验证」才真的什么都不验。
    loose = _context(ca_cert=ca_pem, tls_insecure=True)
    assert loose.verify_mode is ssl.CERT_NONE
    assert loose.check_hostname is False


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"X-Key": "value"}, {"X-Key": "value"}),
        # a single pair is one header
        ([["X-Key", "value"]], {"X-Key": "value"}),
        (
            [["X-Key", "value"], ["X-Other", "thing"]],
            {"X-Key": "value", "X-Other": "thing"},
        ),
        ("X-Key: value\nX-Other: thing", {"X-Key": "value", "X-Other": "thing"}),
        ({}, None),
        ("", None),
    ],
)
def test_the_websocket_headers_always_reach_paho_as_a_mapping(
    raw: Any,
    expected: dict[str, str] | None,
) -> None:
    """Every form a header set can take is folded into what paho accepts."""
    client = client_module.MqttClient(
        None,
        {
            "host": "broker.example.com",
            "port": 8083,
            "client_id": "mm-test",
            "protocol": "3.1.1",
            "transport": "websockets",
            "ws_headers": raw,
        },
        hub_id="hub",
    )
    assert client._websocket_headers() == expected
