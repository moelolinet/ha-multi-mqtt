"""Abbreviation expansion for MQTT discovery payloads.

This mirrors the compact key syntax used by Home Assistant MQTT discovery so
that payloads authored for the official integration are understood here as
well.  Nested dictionaries are expanded recursively, which is required for the
``cmd_t``/``stat_t`` style keys inside sub dictionaries such as
``brightness`` blocks of MQTT lights.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

ABBREVIATIONS: Final[Mapping[str, str]] = {
    "avg_t": "availability_template",
    "avty": "availability",
    "avty_t": "availability_topic",
    "brc_t": "brightness_command_topic",
    "brc_value_template": "brightness_value_template",
    "bri": "brightness",
    "bri_sc": "brightness_scale",
    "bri_stat_t": "brightness_state_topic",
    "bri_tpl": "brightness_value_template",
    "bri_val_tpl": "brightness_value_template",
    "bt_attr_t": "button_state_attribute_template",
    "btn1_cmd_t": "button1_command_topic",
    "btn1_stat_t": "button1_state_topic",
    "btn2_cmd_t": "button2_command_topic",
    "btn2_stat_t": "button2_state_topic",
    "btn3_cmd_t": "button3_command_topic",
    "btn3_stat_t": "button3_state_topic",
    "btn4_cmd_t": "button4_command_topic",
    "btn4_stat_t": "button4_state_topic",
    "btn5_cmd_t": "button5_command_topic",
    "btn5_stat_t": "button5_state_topic",
    "btn6_cmd_t": "button6_command_topic",
    "btn6_stat_t": "button6_state_topic",
    "cat": "entity_category",
    "clr_cmd_t": "color_temp_command_topic",
    "clr_stat_t": "color_temp_state_topic",
    "clr_t": "color_temp_state_topic",
    "cmd_t": "command_topic",
    "cmd_tpl": "command_template",
    "cod_cmd_t": "color_temp_command_topic",
    "comp": "component",
    "comps": "components",
    "conn_by_rach": "connections",
    "conf_mode_cmd_t": "configuration_mode_command_topic",
    "conf_mode_stat_t": "configuration_mode_state_topic",
    "crtn": "created_at",
    "ct": "command_type",
    "cust_cfg": "custom_configuration",
    "cy": "current",
    "cy_cmd_t": "current_command_topic",
    "cy_stat_t": "current_state_topic",
    "dev": "device",
    "dev_cla": "device_class",
    "device_cls": "device_class",
    "diag": "diagnostics",
    "enc": "encoding",
    "en": "enabled_by_default",
    "ent_cat": "entity_category",
    "ent_id": "entity_id",
    "ep": "end_point",
    "err_t": "error_topic",
    "ev_code": "event_code",
    "ev_ty": "event_type",
    "exp_aft": "expire_after",
    "frc_upd": "force_update",
    "frag": "fragment",
    "fr": "friendly_name",
    "h": "hue",
    "ha": "hass_api",
    "h_m_t": "homeassistant_manage_topic",
    "hum": "humidity",
    "ic": "icon",
    "id": "object_id",
    "ids": "identifiers",
    "cu": "configuration_url",
    "conn": "connections",
    "mdl": "model",
    "mf": "manufacturer",
    "hw": "hw_version",
    "via": "via_device",
    "et": "entry_type",
    "sn": "serial_number",
    "at": "areas",
    "ind_t": "indicator_topic",
    "int": "interval",
    "json_attr": "json_attributes",
    "json_attr_t": "json_attributes_topic",
    "json_attr_tpl": "json_attributes_template",
    "l": "level",
    "lvl_stat_t": "level_state_topic",
    "l_cmd_t": "level_command_topic",
    "m": "mode",
    "man": "manufacturer",
    "max": "max",
    "max_dur": "max_duration",
    "max_len": "max_length",
    "max_lr": "max_life_rating",
    "melo_cmd_t": "mode_command_topic",
    "mfg": "manufacturer",
    "mgt": "multi_gateway_topic",
    "mic": "min_ir_k",
    "min": "min",
    "min_lr": "min_life_rating",
    "mod": "model",
    "mode_cmd_t": "mode_command_topic",
    "mode_val_tpl": "mode_value_template",
    "mode_stat_t": "mode_state_topic",
    "name": "name",
    "objs": "objects",
    "onv": "on_volume_available",
    "opt": "options",
    "ord_cmd_t": "order_command_topic",
    "ord_t": "ordering",
    "p": "payload",
    "perf": "performance",
    "payload_avail": "payload_available",
    "pl_avail": "payload_available",
    "pl_not_avail": "payload_not_available",
    "pl_off": "payload_off",
    "pl_on": "payload_on",
    "pl_press": "payload_press",
    "pl_rls": "payload_release",
    "pl_close": "payload_close",
    "pl_open": "payload_open",
    "pl_stop": "payload_stop",
    "pos": "position",
    "pos_closed": "position_closed",
    "pos_open": "position_open",
    "pow_cmd_t": "power_command_topic",
    "preset": "preset_mode",
    "prc": "precision",
    "proj_mode": "projection_mode",
    "q": "qos",
    "r": "retain",
    "range_max": "max",
    "range_min": "min",
    "rel": "release",
    "ret": "retain",
    "rgb_cmd_t": "rgb_command_topic",
    "rgb_stat_t": "rgb_state_topic",
    "rgb_val_tpl": "rgb_value_template",
    "rgbw_cmd_t": "rgbw_command_topic",
    "rgbw_stat_t": "rgbw_state_topic",
    "rgbww_cmd_t": "rgbww_command_topic",
    "rgbww_stat_t": "rgbww_state_topic",
    "rot": "rotation",
    "s_opt": "scan_interval",
    "sa": "supported_actions",
    "sc": "state_class",
    "schema": "schema",
    "sel_opt_t": "options_topic",
    "set_mod_val_tpl": "set_mode_value_template",
    "sh_by": "shard_by",
    "si": "siren",
    "spd": "speed",
    "spd_cmd_t": "speed_command_topic",
    "spd_stat_t": "speed_state_topic",
    "spd_val_tpl": "speed_value_template",
    "spk": "speakers",
    "src": "source",
    "src_ls": "source_list",
    "src_t": "source_topic",
    "src_val_tpl": "source_value_template",
    "stat_cls": "state_class",
    "stat_t": "state_topic",
    "stat_tpl": "value_template",
    "stat_val_tpl": "value_template",
    "st_cmd_t": "state_command_topic",
    "st_opt": "state_off",
    "st_pi": "state_pause",
    "st_pl": "state_play",
    "st_t": "state_topic",
    "st_val_tpl": "state_value_template",
    "sup_cmd": "supported_commands",
    "sup_dev": "supported_devices",
    "sup_dur": "supported_durations",
    "sup_feat": "supported_features",
    "sup_mod": "supported_modes",
    "sup_preset": "supported_presets",
    "sup_src": "supported_sources",
    "sw": "sw_version",
    "sw_vers": "sw_version",
    "sx": "sx",
    "sy": "sy",
    "t": "topic",
    "tag": "tag",
    "tgt_val_tpl": "target_value_template",
    "tilt_cmd_t": "tilt_command_topic",
    "tilt_stat_t": "tilt_state_topic",
    "tilt_val_tpl": "tilt_value_template",
    "tim": "timestamp",
    "tog_cmd_t": "toggle_command_topic",
    "tpt": "trigger_type",
    "tr": "throughput",
    "trig_t": "trigger_topic",
    "tty": "unit",
    "tz": "timezone",
    "u_dsc": "unit_of_measurement",
    "uni": "unique_id",
    "uniq_id": "unique_id",
    "unit_of_meas": "unit_of_measurement",
    "url": "entity_picture",
    "url_t": "entity_picture_topic",
    "usr_btn": "user_button",
    "usrp": "user_properties",
    "uuid": "device_uptime",
    "val_tpl": "value_template",
    "val_t": "value_template",
    "ve": "version",
    "vi": "video",
    "via_dev": "via_device",
    "vl": "volume_level",
    "vol_dwn": "volume_down",
    "vol_lv": "volume_level",
    "vol_mute": "volume_mute",
    "vol_set": "volume_set",
    "vol_stat_t": "volume_state_topic",
    "vol_step": "volume_step",
    "vol_up": "volume_up",
    "w_fc": "with_fan_control",
    "w_h": "with_heater_control",
    "w_p": "with_priority",
    "w_tgt": "with_target_temperature",
    "wh": "with_humidity_control",
    "x": "x",
    "xy": "xy",
    "y": "y",
}


def _expand_dict(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of *payload* with abbreviated keys replaced."""
    result: dict[str, Any] = {}
    for key, value in payload.items():
        new_key = ABBREVIATIONS.get(key, key)
        if new_key in result and new_key != key:
            # Never let an abbreviation overwrite an explicit full key.
            continue
        result[new_key] = _expand(value)
    return result


def _expand(value: Any) -> Any:
    """Recursively expand abbreviations inside *value*."""
    if isinstance(value, Mapping):
        return _expand_dict(value)
    if isinstance(value, list):
        return [_expand(item) for item in value]
    if isinstance(value, tuple):
        return [_expand(item) for item in value]
    return value


def expand_abbreviations(payload: Any) -> Any:
    """Expand abbreviated discovery payload keys.

    A copy is always returned so the caller can keep the original payload for
    diagnostics and for update comparisons.
    """
    return _expand(payload)


def expand_device_identifiers(device: Mapping[str, Any] | Any) -> list[str]:
    """Return the identifier list of a discovery device block."""
    if not isinstance(device, Mapping):
        return []
    identifiers = device.get("ids") or device.get("identifiers") or []
    if isinstance(identifiers, str):
        return [identifiers]
    if isinstance(identifiers, list | tuple | set):
        return [str(item) for item in identifiers]
    return []


def expand_device_connections(device: Mapping[str, Any] | Any) -> list[list[str]]:
    """Return the connection list of a discovery device block."""
    if not isinstance(device, Mapping):
        return []
    connections = device.get("conn_by_rach") or device.get("connections") or []
    if isinstance(connections, Mapping):
        return [[str(k), str(v)] for k, v in connections.items()]
    if isinstance(connections, list | tuple):
        return [[str(part) for part in item] for item in connections]
    return []
