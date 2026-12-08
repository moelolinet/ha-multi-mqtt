"""Constants for the Multi MQTT integration."""

from __future__ import annotations

from typing import Final

DOMAIN: Final = "multi_mqtt"
VERSION: Final = "0.1.5"

#: The entity platforms a hub config entry sets up.  ``device_automation`` and
#: ``tag`` are not entity platforms and are wired up by the integration setup
#: itself, so they are not part of this list.
PLATFORMS: Final = [
    "alarm_control_panel",
    "binary_sensor",
    "button",
    "camera",
    "climate",
    "cover",
    "device_tracker",
    "event",
    "fan",
    "humidifier",
    "image",
    "lawn_mower",
    "light",
    "lock",
    "notify",
    "number",
    "scene",
    "select",
    "sensor",
    "siren",
    "switch",
    "text",
    "update",
    "vacuum",
    "valve",
    "water_heater",
]

# ---------------------------------------------------------------------------
# Config entry keys
# ---------------------------------------------------------------------------
CONF_HOST: Final = "host"
CONF_PORT: Final = "port"
CONF_USERNAME: Final = "username"
CONF_PASSWORD: Final = "password"
CONF_CLIENT_ID: Final = "client_id"
CONF_KEEPALIVE: Final = "keepalive"
CONF_PROTOCOL: Final = "protocol"
CONF_TRANSPORT: Final = "transport"
CONF_WS_PATH: Final = "ws_path"
CONF_WS_HEADERS: Final = "ws_headers"

# 中文：WebSocket 那两行的默认值与官方一致：路径 ``/``、标头一个 JSON 对象。
DEFAULT_WS_PATH: Final = "/"
DEFAULT_WS_HEADERS: Final = "{}"
CONF_NAME: Final = "name"

CONF_TLS_INSECURE: Final = "tls_insecure"
CONF_TLS_VERSION: Final = "tls_version"
CONF_CA_CERT: Final = "ca_cert"
CONF_CLIENT_CERT: Final = "client_cert"
CONF_CLIENT_KEY: Final = "client_key"

# 中文：证书那一段表单行的键名，与官方「设置代理」里那一段一一对应。两个开关同名
# （``set_ca_cert`` / ``set_client_cert``）；CA 的上传框官方就叫 ``certificate``，存起来
# 叫 ``ca_cert``，客户端证书与私钥两处同名。每份材料在界面上给两行：一个上传框和一条
# 「或者写文件路径」的行，两行的答案折进同一个键，上传的那份优先；键里最终存的是一段
# PEM 文本（见 ``certs.certificate_text``），路径读不出来就当场报错，不会悄悄退回
# 「不验证」。``client_key_password`` 是私钥口令（官方 ``keyfile_password``）。
# 中文：证书那一屏上还有一行不放心的余量：它不是配置项，只是同一次提交里两个校验环节
# 之间的一条便签，用来记住「CA 那份材料是从哪一行交上来的」，好让「这不是证书」这句错
# 话报在用户真正填过的那一格上。它和开关、路径行一样只属于表单（见 FORM_ONLY_KEYS）。
CONF_CA_CERT_ROW: Final = "_ca_cert_row"
CONF_SET_CA_CERT: Final = "set_ca_cert"
CONF_SET_CLIENT_CERT: Final = "set_client_cert"
CONF_CA_CERT_UPLOAD: Final = "certificate"
CONF_CA_CERT_PATH: Final = "ca_cert_path"
CONF_CLIENT_CERT_PATH: Final = "client_cert_path"
CONF_CLIENT_KEY_PATH: Final = "client_key_path"
CONF_CLIENT_KEY_PASSWORD: Final = "client_key_password"

# 中文：证书验证的三种方式，与官方集成的下拉框一一对应（关闭 / 自动 / 自定义）。
# ``off`` 是默认值：不验证，等于以前留空的 ``ca_cert``。
CA_CERT_OFF: Final = "off"
CA_CERT_AUTO: Final = "auto"
CA_CERT_CUSTOM: Final = "custom"
CA_CERT_MODES: Final = [CA_CERT_OFF, CA_CERT_AUTO, CA_CERT_CUSTOM]

# 中文：只用于表单自身的行：两个开关、三条路径行与私钥口令。开关决定表单露出哪几行，
# 路径行只是材料的另一种给法，它们都不是条目的内容：重新渲染时由条目里的材料反推（见
# ``config_flow._ca_mode_of`` 与 ``_path_of``），提交之后就停在这儿，不再往下传。
FORM_ONLY_KEYS: frozenset[str] = frozenset(
    {
        CONF_CA_CERT_ROW,
        CONF_SET_CA_CERT,
        CONF_SET_CLIENT_CERT,
        CONF_CA_CERT_PATH,
        CONF_CLIENT_CERT_PATH,
        CONF_CLIENT_KEY_PATH,
        CONF_CLIENT_KEY_PASSWORD,
    }
)

# 中文：证书材料（三段 PEM 与私钥口令）是连接的一部分，和代理地址一起存在条目的
# ``data`` 里：``options`` 装的是「不动地址也能改」的那些开关，而换一份证书必然要重新
# 测一次连接——改证书就是改连接。
CERTIFICATE_KEYS: frozenset[str] = frozenset(
    {
        CONF_CA_CERT,
        CONF_CLIENT_CERT,
        CONF_CLIENT_KEY,
        CONF_CLIENT_KEY_PASSWORD,
    }
)

CONF_BIRTH: Final = "birth"
CONF_BIRTH_DISABLE: Final = "birth_disable"
CONF_BIRTH_TOPIC: Final = "birth_topic"
CONF_BIRTH_PAYLOAD: Final = "birth_payload"
CONF_BIRTH_QOS: Final = "birth_qos"
CONF_BIRTH_RETAIN: Final = "birth_retain"
CONF_BIRTH_CONNECT: Final = "birth_connect"
CONF_BIRTH_DISCONNECT: Final = "birth_disconnect"
CONF_WILL: Final = "will"
CONF_WILL_DISABLE: Final = "will_disable"
CONF_WILL_TOPIC: Final = "will_topic"
CONF_WILL_PAYLOAD: Final = "will_payload"
CONF_WILL_QOS: Final = "will_qos"
CONF_WILL_RETAIN: Final = "will_retain"

CONF_DISCOVERY: Final = "discovery"
CONF_DISCOVERY_PREFIX: Final = "discovery_prefix"

CONF_ENTITY_NAMESPACE: Final = "entity_namespace"
CONF_RECONNECT_BACKOFF_MIN: Final = "reconnect_backoff_min"
CONF_RECONNECT_BACKOFF_MAX: Final = "reconnect_backoff_max"
CONF_DEFAULT_ENCODING: Final = "default_encoding"

#: The entity blocks a hub carries in its options (a dict keyed by platform).
#: Entities can be added
#: through the UI as well (the options flow writes them here), which is why the
#: key lives beside the hub options rather than in the YAML module.
CONF_ENTITIES: Final = "entities"

#: The key identifying one UI-added entity inside those blocks.
#:
#: The identity of an entity doubles as its unique id -- that is what makes it
#: survive a restart of the hub and a rename of its name -- so the key is the
#: ordinary ``unique_id`` of the platform schema rather than a private name.  A
#: block whose unique id the UI did not write is identified by the value itself,
#: which keeps an entity the user gave a unique id editable from the list too.
CONF_ENTITY_HASH: Final = "unique_id"

# ---------------------------------------------------------------------------
# Payload / YAML keys shared with the official integration
# ---------------------------------------------------------------------------
CONF_HUB: Final = "hub"
CONF_TOPIC: Final = "topic"
CONF_PAYLOAD: Final = "payload"
CONF_QOS: Final = "qos"
CONF_RETAIN: Final = "retain"
CONF_ENCODING: Final = "encoding"
CONF_VALUE_TEMPLATE: Final = "value_template"
CONF_COMMAND_TOPIC: Final = "command_topic"
CONF_COMMAND_TEMPLATE: Final = "command_template"
CONF_AVAILABILITY: Final = "availability"
CONF_AVAILABILITY_TOPIC: Final = "availability_topic"
CONF_AVAILABILITY_TEMPLATE: Final = "availability_template"
CONF_AVAILABILITY_MODE: Final = "availability_mode"
CONF_AVAILABILITY_PAYLOAD_ON: Final = "payload_available"
CONF_AVAILABILITY_PAYLOAD_OFF: Final = "payload_not_available"
CONF_JSON_ATTRS_TOPIC: Final = "json_attributes_topic"
CONF_JSON_ATTRS_TEMPLATE: Final = "json_attributes_template"
CONF_UNIQUE_ID: Final = "unique_id"
CONF_OBJECT_ID: Final = "object_id"
CONF_DEVICE: Final = "device"
CONF_ORIGIN: Final = "origin"
CONF_COMPONENT: Final = "component"
CONF_COMPONENTS: Final = "components"
CONF_CHILD_DEVICES: Final = "child_devices"
CONF_PLATFORM: Final = "platform"
CONF_DEFAULT_VALUE: Final = "default_value"
CONF_OPTIONS: Final = "options"
CONF_SCHEMA: Final = "schema"
CONF_DEVICE_CLASS: Final = "device_class"
CONF_ENTITY_CATEGORY: Final = "entity_category"
CONF_ICON: Final = "icon"
CONF_NAME_PREFIX: Final = "name_prefix"
CONF_STATE_TOPIC: Final = "state_topic"
CONF_STATE_VALUE_TEMPLATE: Final = "state_value_template"
CONF_PAYLOAD_ON: Final = "payload_on"
CONF_PAYLOAD_OFF: Final = "payload_off"
CONF_ENABLED_BY_DEFAULT: Final = "enabled_by_default"
CONF_FORCE_UPDATE: Final = "force_update"
CONF_UNIT_OF_MEASUREMENT: Final = "unit_of_measurement"
CONF_STATE_CLASS: Final = "state_class"
CONF_EXPIRE_AFTER: Final = "expire_after"
CONF_ENTITY_PICTURE: Final = "entity_picture"
CONF_ENTITY_ID: Final = "entity_id"

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------
DEFAULT_NAME: Final = "MQTT Hub"
DEFAULT_PORT: Final = 1883
DEFAULT_TLS_PORT: Final = 8883
DEFAULT_KEEPALIVE: Final = 60
# Maximum time to wait for the broker's CONNACK.  The MQTT specification
# requires the server to react "immediately" (MQTT-3.1.4-1), yet a public
# broker measured from a home connection needs one to three seconds for the
# TLS handshake and the round trip of that answer (measured 1.0-2.5 s against
# broker.emqx.io).  A deadline of five seconds therefore reported a broker
# that worked as timed out; a broker slower than ten is treated as failing
# and the reconnect machinery takes over.
DEFAULT_CONNECT_TIMEOUT: Final = 10.0
DEFAULT_QOS: Final = 0
DEFAULT_RETAIN: Final = False
DEFAULT_OPTIMISTIC: Final = False
DEFAULT_TRANSPORT: Final = "tcp"
DEFAULT_PROTOCOL: Final = "3.1.1"
DEFAULT_DISCOVERY_PREFIX: Final = "homeassistant"
DEFAULT_RECONNECT_BACKOFF_MIN: Final = 1
DEFAULT_RECONNECT_BACKOFF_MAX: Final = 60
DEFAULT_CLIENT_ID_PREFIX: Final = "ha-multi-mqtt"

PROTOCOL_31: Final = "3.1"
PROTOCOL_311: Final = "3.1.1"
PROTOCOL_5: Final = "5"

TRANSPORT_TCP: Final = "tcp"
TRANSPORT_WEBSOCKETS: Final = "websockets"

# ---------------------------------------------------------------------------
# Birth / will defaults (mirrors the official integration behaviour)
# ---------------------------------------------------------------------------
DEFAULT_BIRTH_TOPIC: Final = "MQTT LWT/{client_id}/online"
DEFAULT_BIRTH_PAYLOAD: Final = "online"
DEFAULT_BIRTH_DISCONNECT_TOPIC: Final = "MQTT LWT/{client_id}/offline"
DEFAULT_BIRTH_DISCONNECT_PAYLOAD: Final = "offline"
DEFAULT_WILL_TOPIC: Final = "MQTT LWT/{client_id}/offline"
DEFAULT_WILL_PAYLOAD: Final = "offline"

# ---------------------------------------------------------------------------
# Status and signals
# ---------------------------------------------------------------------------
STATUS_ONLINE: Final = "online"
STATUS_OFFLINE: Final = "offline"

SIGNAL_HUB_STATE_CHANGED: Final = DOMAIN + ".hub_state_changed.{hub_id}"
SIGNAL_HUB_STOPPED: Final = DOMAIN + ".hub_stopped.{hub_id}"
SIGNAL_DISCOVERY_UPDATE: Final = DOMAIN + ".discovery_update.{hub_id}"
SIGNAL_DISCOVERY_REMOVE: Final = DOMAIN + ".discovery_remove.{hub_id}"

# ---------------------------------------------------------------------------
# Services
# ---------------------------------------------------------------------------
SERVICE_PUBLISH: Final = "publish"
SERVICE_DUMP: Final = "dump"
SERVICE_RELOAD: Final = "reload"

ATTR_HUB: Final = "hub"
ATTR_PAYLOAD_TEMPLATE: Final = "payload_template"
ATTR_EVALUATE_PAYLOAD: Final = "evaluate_payload"
ATTR_PROPERTIES: Final = "properties"
ATTR_DURATION: Final = "duration"
ATTR_MAX_MESSAGES: Final = "max_messages"
ATTR_FILE: Final = "file"
ATTR_QOS: Final = "qos"
ATTR_RETAIN: Final = "retain"
ATTR_TOPIC: Final = "topic"
ATTR_PAYLOAD: Final = "payload"

HUB_TARGET_ALL: Final = "all"

# ---------------------------------------------------------------------------
# Internal data keys
# ---------------------------------------------------------------------------
DATA_HUBS: Final = DOMAIN + ".hubs"
#: Bookkeeping of the platform objects the YAML configuration created.
DATA_YAML_HANDLES: Final = DOMAIN + ".yaml_handles"
DATA_YAML: Final = DOMAIN + ".yaml"
#: Bookkeeping of the platform objects the entities of a hub created, keyed by
#: hub id and platform.  Both sources share it on purpose: an entity is an
#: entity, and one hub may create the same platform object once for all of them.
DATA_ENTITY_HANDLES: Final = DOMAIN + ".entity_handles"
DATA_LISTENERS: Final = DOMAIN + ".listeners"

# ---------------------------------------------------------------------------
# Availability / encoding / shared entity constants
# ---------------------------------------------------------------------------
AVAILABILITY_ALL: Final = "all"
AVAILABILITY_ANY: Final = "any"
AVAILABILITY_LATEST: Final = "latest"
AVAILABILITY_MODES: Final = (AVAILABILITY_LATEST, AVAILABILITY_ANY, AVAILABILITY_ALL)
DEFAULT_PAYLOAD_AVAILABLE: Final = "online"
DEFAULT_PAYLOAD_NOT_AVAILABLE: Final = "offline"
DEFAULT_AVAILABILITY_MODE: Final = AVAILABILITY_LATEST
DEFAULT_ENTITY_NAMESPACE: Final = True

ENCODING_UTF8: Final = "utf-8"
ENCODING_NONE: Final = None
ENCODING_RAW: Final = "raw"
ENCODINGS: Final = [ENCODING_UTF8, ENCODING_NONE, ENCODING_RAW]
DEFAULT_ENCODING: Final = ENCODING_UTF8

TLS_VERSION_AUTO: Final = "auto"
TLS_VERSION_1_1: Final = "1.1"
TLS_VERSION_1_0: Final = "1.0"
TLS_VERSION_1_2: Final = "1.2"
TLS_VERSION_1_3: Final = "1.3"
TLS_VERSIONS: Final = [
    TLS_VERSION_AUTO,
    TLS_VERSION_1_0,
    TLS_VERSION_1_1,
    TLS_VERSION_1_2,
    TLS_VERSION_1_3,
]

PROTOCOLS: Final = [PROTOCOL_31, PROTOCOL_311, PROTOCOL_5]
TRANSPORTS: Final = [TRANSPORT_TCP, TRANSPORT_WEBSOCKETS]

CONF_ENABLED: Final = "enabled"
DEFAULT_ENABLED: Final = True

SOLUTION_RELOAD: Final = "reload"
SOLUTION_RECONFIGURE: Final = "reconfigure"

DATA_CONFIGS: Final = DOMAIN + ".configs"
DATA_SERVICES: Final = DOMAIN + ".services"
DATA_YAML_PLATFORMS: Final = DOMAIN + ".yaml_platforms"
DATA_UNSUB: Final = DOMAIN + ".unsub"
