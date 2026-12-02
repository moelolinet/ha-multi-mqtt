"""The forms of the options flow and the entities a hub stores."""

from __future__ import annotations

import datetime
import json
import re
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.helpers import entity_registry as er

from custom_components.multi_mqtt import config_flow as cf
from custom_components.multi_mqtt import ui_schema
from custom_components.multi_mqtt.config_flow import (
    CONF_ENTITY_ACTION,
    CONF_ENTITY_CHOICE,
    ENTITY_ADD,
    ENTITY_MANAGE,
    ENTITY_NONE,
    ENTITY_REMOVE,
    STEP_ENTITY,
    STEP_ENTITY_LIST,
    STEP_ENTITY_TYPE,
    STEP_HUB_SETTINGS,
    MultiMqttOptionsFlow,
)
from custom_components.multi_mqtt.const import CONF_ENTITIES, CONF_ENTITY_HASH, DOMAIN

from .conftest import HUB_DATA, FakeClient

# ---------------------------------------------------------------- ui_schema


def test_every_offered_platform_has_a_form() -> None:
    """Every field of a platform is reachable through one of the two screens.

    The expander of the form is what keeps a light readable, and an expander is easy
    to get wrong: a field that waits behind it must still arrive once the user opens
    it.  A nested block is the one answer a form gives as its own rows rather than as
    a key of its own, so the two containers drop out of the check.
    """
    platforms = ui_schema.ui_platforms()
    assert len(platforms) >= 26
    rows = {
        row
        for members in ui_schema.NESTED_FORM_BLOCKS.values()
        for row in members.values()
    }
    for platform in platforms:
        fields = ui_schema.fields_of(platform)
        assert fields, platform
        offered = {
            str(marker) for marker in ui_schema.form_schema(platform, None).schema
        }
        expanded = {
            str(marker)
            for marker in ui_schema.form_schema(platform, None, advanced=True).schema
        }
        for field in fields:
            if field.key in ui_schema.NESTED_FORM_BLOCKS:
                continue
            assert field.key in expanded, (platform, field.key)
            if ui_schema.is_core(platform, field):
                assert field.key in offered or field.key in rows, (platform, field.key)
        # The expander reveals the rows of the nested blocks as well.
        assert {"device_hw_version", "origin_name"} <= expanded, platform
        assert offered <= expanded, platform


def test_every_message_of_the_options_flow_exists_in_every_language() -> None:
    """No step, error or field of the options flow may render as its own key.

    The flow reports an error by its key, and Home Assistant answers a key that no
    catalogue carries with the key itself.  The guard of the metadata suite covers
    the wizard; the options flow grew its own titles, descriptions and errors after
    that guard was written, so the whole catalogues are compared here.
    """
    loaded = {name: _flatten(_load(name)) for name in _CATALOGUES}
    strings, english, chinese = (loaded[name] for name in _CATALOGUES)
    assert strings == english, "strings.json and the shipped English differ"
    missing = sorted(set(english) - set(chinese))
    extra = sorted(set(chinese) - set(english))
    assert not missing, f"zh-Hans does not translate {missing[:5]}"
    assert not extra, f"zh-Hans carries keys nothing renders: {extra[:5]}"
    han = re.compile(r"[\u4e00-\u9fff]")
    flat = {key.replace("/", "."): value for key, value in chinese.items()}
    # The broker is a broker, TLS is TLS and MQTT never bends: a message that carries
    # one of these proper names is not half English for that reason.  Anything else
    # that holds no single Chinese character has simply never been translated.
    proper = re.compile(r"Broker|MQTT|QoS|TLS|PEM|URL|JSON|API|Ping|ID|Home Assistant")
    untranslated = sorted(
        key
        for key, value in flat.items()
        if not han.search(value) and not proper.search(value)
    )
    assert not untranslated, f"zh-Hans leaves {untranslated[:5]} in English"
    # A batch translation that replaced a *word* rather than a message once spliced
    # Chinese inside an English word ("T**开启**e Command Topic").  Such a row reads as
    # noise in both languages, so a Chinese run with a Latin letter on each side is a
    # defect, wherever it hides.
    spliced = re.compile(r"(?<=[A-Za-z])[\u4e00-\u9fff]+(?=[A-Za-z])")
    corrupted = sorted(key for key, value in flat.items() if spliced.search(value))
    assert not corrupted, f"zh-Hans splices Chinese into English words: {corrupted[:5]}"
    # The entity form is generated from the schema of each platform, so its rows
    # can vanish from the catalogues while the code still renders them.  The rows
    # reach the interface through the ``data`` of the step, so that is where every
    # one of them has to sit, in all three languages.
    generated = {
        str(marker)
        for platform in _ALL
        for advanced in (False, True)
        for marker in ui_schema.form_schema(platform, None, advanced=advanced).schema
    }
    generated |= {
        field.description
        for platform in _ALL
        for field in ui_schema.fields_of(platform)
    }
    generated |= {
        row for block in ui_schema.NESTED_FORM_BLOCKS.values() for row in block.values()
    }
    absent = sorted(
        row
        for row in generated
        if not all(
            f"options/step/entity/data/{row}" in catalogue
            for catalogue in (strings, english, chinese)
        )
    )
    assert not absent, f"the form renders rows no catalogue names: {absent[:10]}"
    # An error the flow reports, the title of every form it shows and the rows of
    # every translated dropdown are named as well: a key no catalogue carries
    # reaches the user as itself.
    declared = set(cf.ERROR_KEY_NAMES) | {
        "unknown_platform",
        "required_field",
        "invalid_ca_certificate",
        "invalid_client_certificate",
        "client_certificate_pair_required",
    }
    # The wizard can also refuse a sheet that answers none of the fields it owns
    # (see :meth:`.config_flow.MultiMqttConfigFlow._async_required`), a complaint
    # the catalogues carry under ``required_field``.
    declared.add("required_field")
    # A required row is a defect of the form itself: the flow shows the schema
    # through its selectors and the selectors carry no complaint of their own.
    for catalogue in (strings, english, chinese):
        for name in sorted(declared):
            assert (
                f"config/error/{name}" in catalogue
                or f"options/error/{name}" in catalogue
            ), name
    for area, steps in (
        (
            "options",
            (STEP_HUB_SETTINGS, STEP_ENTITY_LIST, STEP_ENTITY_TYPE, STEP_ENTITY),
        ),
        ("config", ("broker", "tls", "advanced", "reauth_confirm", "reconfigure")),
    ):
        for step in steps:
            for catalogue in (strings, english, chinese):
                assert f"{area}/step/{step}/title" in catalogue, step
    # The rows of a dropdown that names an action or a platform carry no label of
    # their own; the catalogue of the selector spells each of them out, under the
    # flow that shows it.
    for catalogue in (strings, english, chinese):
        for answer in (ENTITY_NONE, ENTITY_ADD, ENTITY_MANAGE, "edit", "remove"):
            assert f"options/selector/entities/{answer}" in catalogue, answer
        for platform in _ALL:
            assert f"options/selector/platforms/{platform}" in catalogue, platform
    # The catalogue of the platform names is generated from the one table the code
    # carries, so the picker and the interface cannot drift apart.  The Chinese
    # half of that table lives in ui_schema, where the menu of the flow reads it.
    chinese_platforms = {
        key.rsplit("/", 1)[1]: value
        for key, value in chinese.items()
        if key.startswith("options/selector/platforms/")
    }
    assert chinese_platforms == ui_schema.PLATFORM_LABELS


_CATALOGUES = ("strings.json", "translations/en.json", "translations/zh-Hans.json")

# The platforms the options flow can offer, imported once for the catalogue guard.
_ALL: list[str] = ui_schema.ui_platforms()


def _load(name: str) -> Any:
    """Return one shipped catalogue as parsed JSON."""
    path = Path(ui_schema.__file__).parent / name
    return json.loads(path.read_text(encoding="utf-8"))


def _flatten(node: Any, path: str = "") -> dict[str, str]:
    """Return every message of *node*, keyed by its dotted position."""
    found: dict[str, str] = {}
    if isinstance(node, dict):
        for key, member in node.items():
            found.update(_flatten(member, f"{path}/{key}" if path else key))
    elif isinstance(node, str):
        found[path] = node
    return found


def test_the_form_shows_the_device_identity_of_the_official_wizard() -> None:
    """The first screen names the device, the expander adds the hardware."""
    schema = ui_schema.form_schema("sensor", None, advanced=False)
    keys = {str(marker) for marker in schema.schema}
    for expected in (
        "name",
        "state_topic",
        "device_ids",
        "device_name",
        "device_manufacturer",
        "device_model",
        "device_configuration_url",
    ):
        assert expected in keys, expected
    assert "device_hw_version" not in keys  # behind the expander
    expanded = ui_schema.form_schema("sensor", None, advanced=True)
    assert "device_hw_version" in {str(m) for m in expanded.schema}


def test_the_form_is_prefilled_with_what_the_entity_holds() -> None:
    """Editing an entity must show its stored answers, not an empty sheet.

    The rows of the device block are added by :func:`block_rows` while a platform
    can spell a field of the same flat name itself; two markers of one name collide
    in the sheet, and the loser used to arrive without its suggestion, so the form
    offered nothing and saving it dropped the identity of the device.  The merge in
    :func:`form_schema` keeps the answer now.
    """
    stored = {
        "name": "客厅温度",
        "state_topic": "home/sensor/temp",
        "unique_id": "temp-1",
        "device": {
            "identifiers": ["living-room"],
            "name": "客厅",
            "manufacturer": "Cleanmaster Ltd.",
            "model": "123NK2PRO",
        },
    }
    for advanced in (False, True):
        schema = ui_schema.form_schema("sensor", stored, advanced=advanced)
        rows = {
            str(marker): (getattr(marker, "description", None) or {})
            for marker in schema.schema
        }
        for key, value in (
            ("name", "客厅温度"),
            ("state_topic", "home/sensor/temp"),
            ("device_ids", "living-room"),
            ("device_name", "客厅"),
            ("device_manufacturer", "Cleanmaster Ltd."),
            ("device_model", "123NK2PRO"),
        ):
            assert rows[key].get("suggested_value") == value, (key, advanced)


def test_the_prefilled_form_round_trips_through_the_platform() -> None:
    """The values the form suggests are answers the platform accepts again."""
    stored = {
        "name": "客厅温度",
        "state_topic": "home/sensor/temp",
        "device": {"identifiers": ["living-room"], "name": "客厅"},
    }
    schema = ui_schema.form_schema("sensor", stored, advanced=True)
    answers = {
        str(marker): description["suggested_value"]
        for marker, description in (
            (marker, getattr(marker, "description", None) or {})
            for marker in schema.schema
        )
        if "suggested_value" in description
        and description["suggested_value"] is not None
    }
    block, errors = ui_schema.clean_entity_form("sensor", stored, answers)
    assert errors == {}
    assert block["device"]["name"] == "客厅"
    assert block["device"]["identifiers"] == ["living-room"]


def test_the_origin_block_is_editable_behind_the_expander() -> None:
    schema = ui_schema.form_schema("sensor", None, advanced=True)
    keys = {str(marker) for marker in schema.schema}
    assert {"origin_name", "origin_sw_version", "origin_url"} <= keys


def test_a_device_identity_survives_an_untouched_form() -> None:
    """A submission that names no device row keeps the stored device."""
    current = {"name": "a", "state_topic": "b/c", "device": {"identifiers": ["x"]}}
    block, errors = ui_schema.clean_entity_form("sensor", current, {"name": "a"})
    assert errors == {}
    assert block["device"]["identifiers"] == ["x"]
    # The schema of the block defaults the connections; the entity layer treats
    # an empty list as "the payload did not describe that part of the device".
    assert not block["device"].get("connections")


def test_clearing_the_device_rows_drops_the_block() -> None:
    current = {"name": "a", "state_topic": "b/c", "device": {"identifiers": ["x"]}}
    block, errors = ui_schema.clean_entity_form(
        "sensor", current, {"device_ids": "", "device_name": ""}
    )
    assert errors == {}
    assert "device" not in block


def test_a_bad_answer_comes_back_as_a_form_error() -> None:
    _block, errors = ui_schema.clean_entity_form(
        "sensor", None, {"name": "a", "state_topic": "t", "qos": "seven"}
    )
    assert "base" in errors


def test_the_identity_of_an_entity_survives_an_edit() -> None:
    """Editing an entity must not turn it into a new one."""
    current = {"name": "a", "state_topic": "b/c", CONF_ENTITY_HASH: "keepme"}
    block, errors = ui_schema.clean_entity_form("sensor", current, {"name": "b"})
    assert errors == {}
    assert block[CONF_ENTITY_HASH] == "keepme"


def test_a_duration_answer_becomes_a_span_of_time() -> None:
    block, errors = ui_schema.clean_entity_form(
        "sensor",
        None,
        {
            "name": "a",
            "state_topic": "t",
            "device_ids": "x",
            "expire_after": {"hours": 1},
        },
    )
    assert errors == {}
    assert block["expire_after"] == datetime.timedelta(hours=1)


def test_connections_are_pairs_on_one_line() -> None:
    block, errors = ui_schema.clean_entity_form(
        "sensor",
        None,
        {
            "name": "a",
            "state_topic": "t",
            "device_ids": "x",
            "device_connections": "mac,aa:bb:cc",
        },
    )
    assert errors == {}
    assert block["device"]["connections"] == [["mac", "aa:bb:cc"]]


def test_the_summary_line_names_the_entity_and_its_topic() -> None:
    summary = ui_schema.block_summary(
        "sensor", {"name": "Temp", "state_topic": "home/temp"}
    )
    assert summary == "Temp · home/temp"


# ------------------------------------------------------------------ i18n

TRANSLATIONS = ("strings.json", "translations/en.json", "translations/zh-Hans.json")


@pytest.mark.parametrize("name", TRANSLATIONS)
def test_every_generated_field_is_named_in_every_language(name: str) -> None:
    """No platform key may reach the UI without a translation."""
    path = Path(ui_schema.__file__).parent / name
    data = json.loads(path.read_bytes().decode("utf-8"))
    steps = data["options"]["step"]
    for step in ("init", "entity_list", "entity_type", "entity"):
        assert step in steps, f"{name} lacks the step {step}"
        assert steps[step]["title"].strip()
    entity = steps["entity"]["data"]
    descriptions = steps["entity"]["data_description"]
    for platform in ui_schema.ui_platforms():
        for field in ui_schema.fields_of(platform):
            assert field.description in entity, (name, platform, field.description)
            assert field.description in descriptions, (name, field.description)
        for rows in ui_schema.NESTED_FORM_BLOCKS.values():
            for row in rows.values():
                assert row in entity, (name, platform, row)
    assert ui_schema.CONF_ADVANCED_FIELDS in entity
    for option in (ENTITY_NONE, ENTITY_ADD, ENTITY_MANAGE, "edit", "remove"):
        assert option in data["options"]["selector"]["entities"], (name, option)


def test_the_chinese_translation_is_not_english() -> None:
    """The zh file really carries Chinese, not a copy of the English text."""
    path = Path(ui_schema.__file__).parent / "translations/zh-Hans.json"
    data = json.loads(path.read_bytes().decode("utf-8"))
    entity = data["options"]["step"]["entity"]["data"]
    assert entity["name"] == "名称"
    assert entity["qos"].startswith("服务质量")
    assert data["options"]["step"]["entity_type"]["title"] == "添加 MQTT 实体"
    assert data["options"]["selector"]["entities"]["add"] == "添加实体…"


# ------------------------------------------------------------ options flow


async def test_the_options_open_on_the_hub_settings(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> None:
    """The first screen is the settings of the broker, entities included."""
    entry = await _entry(hass)
    result = await hass.config_entries.options.async_init(entry.entry_id)
    assert result["type"] == "form"
    assert result["step_id"] == "init"
    schema = {str(marker) for marker in result["data_schema"].schema}
    assert CONF_ENTITY_CHOICE in schema
    assert "host" not in schema  # the address belongs to the reconfigure flow


async def test_the_settings_form_keeps_the_entities(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> None:
    """Saving the settings form must not empty the hub of its entities."""
    entry = await _entry(hass)
    await _add_sensor(hass, entry, "saved")
    result = await hass.config_entries.options.async_init(entry.entry_id)
    with patch(
        "custom_components.multi_mqtt.config_flow._async_test_config",
        new=AsyncMock(),
    ):
        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            user_input={
                CONF_ENTITY_CHOICE: ENTITY_NONE,
                "discovery": True,
                "discovery_prefix": "changed",
                "entity_namespace": "",
                "reconnect_backoff_min": 5,
                "reconnect_backoff_max": 60,
                "birth_disable": False,
                "will_disable": False,
            },
        )
    await hass.async_block_till_done()
    assert result["type"] == "create_entry"
    assert entry.options[CONF_ENTITIES]["sensor"][0]["name"] == "saved"
    assert entry.options["discovery_prefix"] == "changed"


async def test_the_entity_field_leads_to_the_list(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> None:
    """The manage answer of the settings form opens the list of entities."""
    entry = await _entry(hass)
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={CONF_ENTITY_CHOICE: ENTITY_ADD}
    )
    assert result["type"] == "form"
    assert result["step_id"] == "entity_type"


async def test_a_sensor_is_added_through_the_forms(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> None:
    """Add flows through platform picker and form, and the hub reloads."""
    entry = await _entry(hass)
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={CONF_ENTITY_CHOICE: ENTITY_ADD}
    )
    assert result["step_id"] == "entity_type"
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={"entity_platform": "sensor"}
    )
    assert result["step_id"] == "entity"
    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        user_input={
            "name": "UI Sensor",
            "state_topic": "home/ui",
            "availability_topic": "home/avail",
            "device_ids": "ui-device",
        },
    )
    await hass.async_block_till_done()
    assert result["step_id"] == "entity_list"
    stored = entry.options[CONF_ENTITIES]["sensor"]
    assert len(stored) == 1
    assert stored[0]["name"] == "UI Sensor"
    assert stored[0][CONF_ENTITY_HASH]


async def test_a_refused_answer_renders_the_form_again(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> None:
    """The complaint of the platform reaches the user, not the log."""
    entry = await _entry(hass)
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={CONF_ENTITY_CHOICE: ENTITY_ADD}
    )
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={"entity_platform": "sensor"}
    )
    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        user_input={
            "name": "x",
            "state_topic": "t",
            "availability": '{"topic": "a"}',
            "qos": "seven",
        },
    )
    assert result["type"] == "form"
    assert result["step_id"] == "entity"
    assert "base" in result["errors"]


async def test_an_entity_can_be_edited_and_removed(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> None:
    """The list edits the block it names and removes it on the remove answer."""
    entry = await _entry(hass)
    await _add_sensor(hass, entry, "first")
    entity_id = entry.options[CONF_ENTITIES]["sensor"][0][CONF_ENTITY_HASH]
    result = await _list(hass, entry)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        user_input={
            CONF_ENTITY_CHOICE: entity_id,
            CONF_ENTITY_ACTION: "edit",
        },
    )
    await hass.async_block_till_done()
    assert result["step_id"] == "entity"
    # The edit form must arrive prefilled with what the entity already holds:
    # the suggestion travels with the marker, and a collision of one name would
    # used to drop the stored answer (see form_schema).  The device identity is
    # the row most at risk, because the device block is flattened onto the sheet
    # and can share a flat name with a field of the platform.
    suggestions = {
        str(marker): (getattr(marker, "description", None) or {}).get("suggested_value")
        for marker in result["data_schema"].schema
    }
    assert suggestions["name"] == "first"
    assert suggestions["state_topic"] == "home/ui"
    assert suggestions["availability_topic"] == "home/avail"
    assert suggestions["device_ids"] == "ui-device"
    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        user_input={
            "name": "renamed",
            "state_topic": "home/ui",
            "availability_topic": "home/avail",
            "encoding": "utf-8",
            "command_topic": "",
            "payload_on": "",
            "payload_off": "",
        },
    )
    await hass.async_block_till_done()
    stored = entry.options[CONF_ENTITIES]["sensor"]
    assert stored[0]["name"] == "renamed"
    assert stored[0]["state_topic"] == "home/ui"
    assert stored[0]["availability_topic"] == "home/avail"
    # An edit keeps the identity of the entity it edited, so the platform sees one
    # entity that changed rather than an old one removed and a new one created.
    assert stored[0][CONF_ENTITY_HASH] == entity_id
    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        user_input={
            CONF_ENTITY_CHOICE: entity_id,
            CONF_ENTITY_ACTION: ENTITY_REMOVE,
        },
    )
    await hass.async_block_till_done()
    assert CONF_ENTITIES not in entry.options or not entry.options[CONF_ENTITIES]


def test_a_submission_that_names_another_platform_is_refused() -> None:
    """The platform row of the sheet outranks the caller of the form."""
    merged, errors = ui_schema.clean_entity_form(
        "sensor",
        {},
        {
            "name": "T",
            "state_topic": "home/t",
            ui_schema.CONF_ADVANCED_FIELDS: False,
            "entity_platform": "switch",
        },
    )
    assert errors
    assert "sensor" not in str(merged.get("platform", ""))


def test_a_device_identity_of_nothing_drops_the_block() -> None:
    """A form that names no device row leaves no empty device block behind.

    Clearing the identity of an entity is how its device detaches from it, so an
    answer sheet whose device rows are all empty must not store ``{}`` as a
    device: the platform would create a device with nothing to identify it.
    """
    merged, errors = ui_schema.clean_entity_form(
        "sensor",
        {"name": "old", "state_topic": "home/t", "device": {"name": "d"}},
        {
            "name": "old",
            "state_topic": "home/t",
            ui_schema.CONF_ADVANCED_FIELDS: True,
            "device_ids": "",
            "device_name": "",
        },
    )
    assert errors == {}
    assert "device" not in merged
    assert merged["name"] == "old"


async def test_a_stored_entity_survives_the_platform_validation(
    hass: Any, fake_client_cls: type[FakeClient], enable_custom_integrations: None
) -> None:
    """The block of a UI entity is validated as stored, hash key and all.

    The options of an entry carry the entities a hub must recreate after a
    restart, and the hash that names one for editing travels inside its block.
    Reloading the entry must therefore accept a block that carries the key; an
    integration that only tolerated the key on the way out of the form used to
    drop the entity as soon as the platform schema was consulted again.
    """
    entry = await _entry(hass)
    await _add_sensor(hass, entry, "kept")
    await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()

    registry = er.async_get(hass)
    stored = entry.options[CONF_ENTITIES]["sensor"][0]
    entity_id = registry.async_get_entity_id(
        "sensor", DOMAIN, f"{entry.entry_id}_{stored[CONF_ENTITY_HASH]}"
    )
    assert entity_id is not None
    assert stored["name"] == "kept"


async def _entry(hass: Any) -> Any:
    """Return a set up hub entry with the fake client."""
    from pytest_homeassistant_custom_component.common import MockConfigEntry

    from custom_components.multi_mqtt.const import DEFAULT_DISCOVERY_PREFIX

    entry = MockConfigEntry(
        domain=DOMAIN,
        data=dict(HUB_DATA),
        options={"discovery": True, "discovery_prefix": DEFAULT_DISCOVERY_PREFIX},
        title="Test Hub",
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    return entry


async def _add_sensor(hass: Any, entry: Any, name: str) -> str:
    """Store one sensor block through the flow and return its identity."""

    flow = MultiMqttOptionsFlow(entry)
    flow.hass = hass
    await flow._async_store_block(
        "sensor",
        "id-" + name,
        {
            "name": name,
            "state_topic": "home/ui",
            "availability_topic": "home/avail",
            "device": {"identifiers": ["ui-device"]},
            CONF_ENTITY_HASH: "id-" + name,
        },
    )
    await hass.async_block_till_done()
    return "id-" + name


async def _list(hass: Any, entry: Any) -> Any:
    """Open the options and walk to the list of entities."""
    result = await hass.config_entries.options.async_init(entry.entry_id)
    return await hass.config_entries.options.async_configure(
        result["flow_id"], user_input={CONF_ENTITY_CHOICE: ENTITY_MANAGE}
    )
