"""Config flow, options flow, re-authentication and re-configuration.

The flow tests the broker connection before a step is accepted, so a typo in
the host, a wrong password or a broken certificate is reported in the UI
instead of producing an entry that silently never connects.
"""

from __future__ import annotations

import asyncio
from collections.abc import Collection, Mapping
from typing import Any, ClassVar, Final, cast
from uuid import uuid4

import voluptuous as vol
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlow,
)
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.selector import (
    BooleanSelector,
    BooleanSelectorConfig,
    SelectOptionDict,
    SelectSelector,
    SelectSelectorConfig,
    SelectSelectorMode,
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)
from voluptuous import UNDEFINED, Marker, Optional, default_factory

from .certs import (
    CA_CERT_AUTO,
    CA_CERT_CUSTOM,
    certificate_text,
    is_certificate_marker,
    looks_like_path,
    validate_ca_certificate,
    validate_client_certificate_pair,
)
from .client import (
    MqttClient,
    MqttConnectionError,
    MqttCredentialsError,
    MqttDependencyError,
    MqttTimeoutError,
    MqttTLSLError,
)
from .const import (
    CA_CERT_MODES,
    CA_CERT_OFF,
    CERTIFICATE_KEYS,
    CONF_BIRTH,
    CONF_BIRTH_DISABLE,
    CONF_BIRTH_DISCONNECT,
    CONF_BIRTH_PAYLOAD,
    CONF_BIRTH_QOS,
    CONF_BIRTH_RETAIN,
    CONF_BIRTH_TOPIC,
    CONF_CA_CERT,
    CONF_CA_CERT_PATH,
    CONF_CA_CERT_UPLOAD,
    CONF_CLIENT_CERT,
    CONF_CLIENT_CERT_PATH,
    CONF_CLIENT_ID,
    CONF_CLIENT_KEY,
    CONF_CLIENT_KEY_PASSWORD,
    CONF_CLIENT_KEY_PATH,
    CONF_DISCOVERY,
    CONF_DISCOVERY_PREFIX,
    CONF_ENTITIES,
    CONF_ENTITY_HASH,
    CONF_ENTITY_NAMESPACE,
    CONF_HOST,
    CONF_KEEPALIVE,
    CONF_NAME,
    CONF_PASSWORD,
    CONF_PORT,
    CONF_PROTOCOL,
    CONF_RECONNECT_BACKOFF_MAX,
    CONF_RECONNECT_BACKOFF_MIN,
    CONF_SET_CA_CERT,
    CONF_SET_CLIENT_CERT,
    CONF_TLS_INSECURE,
    CONF_TLS_VERSION,
    CONF_TRANSPORT,
    CONF_UNIQUE_ID,
    CONF_USERNAME,
    CONF_WILL,
    CONF_WILL_DISABLE,
    CONF_WILL_PAYLOAD,
    CONF_WILL_QOS,
    CONF_WILL_RETAIN,
    CONF_WILL_TOPIC,
    CONF_WS_HEADERS,
    CONF_WS_PATH,
    DEFAULT_BIRTH_PAYLOAD,
    DEFAULT_BIRTH_TOPIC,
    DEFAULT_CLIENT_ID_PREFIX,
    DEFAULT_DISCOVERY_PREFIX,
    DEFAULT_KEEPALIVE,
    DEFAULT_NAME,
    DEFAULT_PORT,
    DEFAULT_PROTOCOL,
    DEFAULT_RECONNECT_BACKOFF_MAX,
    DEFAULT_RECONNECT_BACKOFF_MIN,
    DEFAULT_TRANSPORT,
    DEFAULT_WILL_PAYLOAD,
    DEFAULT_WILL_TOPIC,
    DEFAULT_WS_HEADERS,
    DEFAULT_WS_PATH,
    DOMAIN,
    FORM_ONLY_KEYS,
    PROTOCOLS,
    TLS_VERSIONS,
    TRANSPORT_WEBSOCKETS,
    TRANSPORTS,
)
from .ui_schema import (
    CONF_ADVANCED_FIELDS,
    block_summary,
    clean_entity_form,
    form_schema,
    ui_platforms,
)

#: The nested form of one birth/will block: the short keys of the block paired
#: with the flat form keys of the wizard, the options form and the YAML schema.
#: ``disconnect`` is the offline message the client publishes on a clean
#: shutdown; the form of the wizard shows it under its own flat keys.
BIRTH_WILL_BLOCK_KEYS: tuple[tuple[str, str], ...] = (
    ("disable", "disable"),
    ("topic", "topic"),
    ("payload", "payload"),
    ("qos", "qos"),
    ("retain", "retain"),
    (CONF_BIRTH_DISCONNECT, "disconnect"),
)

#: The option keys of one hub: everything the user can change without touching
#: the address, and therefore everything the options of a config entry hold.
#: The wizard, the options form and the reconfigure flow move these keys, so the
#: set lives here once.
HUB_OPTION_KEYS: frozenset[str] = frozenset(
    {
        CONF_NAME,
        CONF_DISCOVERY,
        CONF_DISCOVERY_PREFIX,
        CONF_ENTITY_NAMESPACE,
        CONF_KEEPALIVE,
        CONF_RECONNECT_BACKOFF_MIN,
        CONF_RECONNECT_BACKOFF_MAX,
        CONF_BIRTH,
        CONF_WILL,
        # The entities the UI added are stored with the hub options as well: a
        # reconfigure may not drop them, and the update listener of the entry has
        # to see the write (see :meth:`MultiMqttOptionsFlow._async_write`).
        CONF_ENTITIES,
    }
)

#: The option keys the settings form may answer, before the flat birth/will rows
#: are known.  The marker of the entity dropdown travels with the submission
#: without naming any of them, so the write of the form takes exactly the keys of
#: :data:`OPTION_FORM_KEYS`, which is finished at the bottom of this module from
#: this provisional set (see :data:`BIRTH_WILL_FORM_KEYS`).
_PROVISIONAL_OPTION_FORM_KEYS: frozenset[str] = frozenset(HUB_OPTION_KEYS) - {
    CONF_ENTITIES
}

STEP_BROKER = "broker"
STEP_TLS = "tls"
STEP_BROKER_OPTIONS = "broker_options"
STEP_ADVANCED = "advanced"
STEP_REAUTH_CONFIRM = "reauth_confirm"
STEP_RECONFIGURE = "reconfigure"

#: The steps of the options flow: the hub settings, the menu that leads to the
#: entities, and the two steps that add or edit one entity.  The settings keep
#: the ``init`` id, which is the step the options of an entry always open on.
STEP_HUB_SETTINGS = "init"
#: The answer of the entity list that adds an entity instead of naming one, and
#: the actions the list offers for an entity that exists.
ENTITY_ADD: Final = "add"
ENTITY_EDIT: Final = "edit"
ENTITY_REMOVE: Final = "remove"

#: ``add`` also answers the picker of an empty hub, which is why the field of
#: the settings form and the list of entities carry the same word.
#:
#: The answers of the entity field of the settings form.  ``none`` says
#: "nothing selected" (the field is an action, not a value), ``manage`` leads to
#: the list of entities, and ``add`` leads to the platform picker.  The field
#: itself stores under the ``entities`` key of the options, so a submission that
#: answers nothing leaves the stored entities untouched.
ENTITY_NONE: Final = "none"
ENTITY_MANAGE: Final = "manage"

#: The form key of the entity the user picked in the list of entities, and of
#: the action the user picked for it.  Both name no configuration value, so they
#: travel with the markers of a submission.
CONF_ENTITY_CHOICE: Final = "entity_choice"
CONF_ENTITY_ACTION: Final = "entity_action"


#: The accepted answers of the entity dropdowns, stored per instance.
#:
#: The marker has to carry its own ``__hash__`` as a plain method: voluptuous
#: 0.14 lets a marker declare an attribute called ``__hash__`` and assigns the
#: memoised hash per instance, while voluptuous 0.15 keeps the marker's hash as
#: a slot descriptor that a re-assignment cannot overwrite.  A class that stores
#: the accepted answers in a dict slot (so it stays unhashable by inheritance)
#: and hands out its hash from a method is accepted, and hashable, under both.
class EntityDropdownMarker(Optional):
    """One dropdown of the entity area, whose rows name an action.

    The rows of these dropdowns name an entity of the hub or an action on it
    (the add and the manage of the settings form, the edit and the remove of the
    list), so the field names no configuration value and a plain selector would
    refuse the rows that name an action.  The marker is an
    :class:`voluptuous.Optional` over the key of the field -- the shape every
    form of this integration and of the official MQTT integration uses -- and
    overrides only the question the key answers for its own answer.

    voluptuous compiles the keys of a mapping, and it stores a key in a set, so
    an unhashable marker is no key of a schema at all -- the field would lose its
    name and a submission that answers the dropdown would land in the sheet
    without one.  The selectors of Home Assistant are unhashable (their class
    sets ``__hash__`` to None), so the selector of the field is wrapped into a
    validator instead of hanging off the marker.  The hash of the marker names the
    field alone, which keeps the key usable whichever voluptuous the installation
    carries: 0.14 lets a marker re-assign its own hash per instance, while 0.15
    keeps the hash a read-only slot that a re-assignment refuses outright.
    """

    __slots__ = ("_complaint", "_extra", "_rows")

    def __init__(
        self,
        key: str,
        selector: SelectSelector,
        answers: Collection[str],
        default: Any,
        extra: Collection[str] = (),
        complaint: str = "the entity dropdown does not offer ",
    ) -> None:
        """Mark the key of the field, its answer, and its untouched answer."""
        super().__init__(key, msg=None, description={"selector": selector})
        self._rows = answers
        self._extra = extra
        self._complaint = complaint
        self.default = default_factory(default)

    def __call__(self, value: Any) -> Any:
        """Return the answer *value* when the dropdown admits it.

        voluptuous asks this of exactly the one key the marker names, the way it
        asks ``vol.Required`` whether a submission carries its key.  The rows of
        these dropdowns name an action rather than a stored value, so the field
        admits every row of its dropdown; the key of the field is admitted as
        well, which is what the sheet of a step that shows two dropdowns carries
        for the one the user left alone.
        """
        if value not in self._rows and value not in self._extra:
            raise vol.Invalid(self._complaint + repr(str(value)))
        return value

    def __hash__(self) -> int:
        """Name the marker by the key of its field, as the base class does."""
        return hash(str(self))

    def __eq__(self, other: object) -> bool:
        """Compare the marker with another marker of the same field."""
        return isinstance(other, EntityDropdownMarker) and str(other) == str(self)


def _entity_marker(
    key: str,
    selector: SelectSelector,
    answers: Collection[str],
    default: str,
    extra: Collection[str] = (),
    complaint: str = "the entity dropdown does not offer ",
) -> Marker:
    """Return the form marker of one dropdown whose rows name an action.

    The rows of these dropdowns name the entities a hub stores or an action on
    them (the add and the manage of the settings form, the edit and the remove of
    the list), so the field names no configuration value of the hub and a selector
    alone would refuse the action rows.  ``default`` is the row a form answers when
    the user submits it untouched; a dropdown whose default is not a row of its own
    -- which is how the list of entities spells its neutral row -- stays absent from
    an untouched sheet instead of answering a row it does not offer.

    The field is a :class:`voluptuous.Marker` over its own key, which is how the
    forms of the official MQTT integration hang a selector off a key; see
    :class:`EntityDropdownMarker` for the shape of that marker.
    """
    rows = list(answers)
    # The answer of a field the user did not touch.  A dropdown with a row that
    # changes nothing (the settings form) is pre-filled with it, so a submission the
    # user never read still names the field and reads as that row; a dropdown without
    # such a row -- the list of entities, whose neutral answer is the identity of one
    # of its own rows -- is left undefined, so an untouched sheet does not answer it.
    untouched_row = default if default in rows else UNDEFINED
    # The answer of the field: every row of the dropdown, plus the key of the field,
    # which is what a sheet that carries other keys holds for a dropdown the user
    # left alone while another field of the step answered them.
    return EntityDropdownMarker(
        key, selector, [*list(rows), key], untouched_row, extra, complaint
    )


# 中文：动作行不带 label，界面按 options/selector 中的目录显示它们，
# 于是中文用户看到的就是中文；带 label 的行（某个实体的摘要）由集成自己写出。
def entity_choice_field(labels: list[SelectOptionDict]) -> Marker:
    """Return the entity dropdown of the settings form.

    *labels* names the rows the field shows: the entities of the hub and the
    answers that add to the list or manage it (see
    :meth:`MultiMqttOptionsFlow._entity_labels`).  The answers travel under
    ``entity_choice``, which names no option, so the field writes nothing itself.
    """
    selector = SelectSelector(
        SelectSelectorConfig(
            # A row that names an action answers itself: its label is the key the
            # catalogue of the selector looks the row up after, which is what
            # carries those rows into the language of the user.  The rows that
            # name an entity of the hub keep the summary the integration wrote.
            options=list(labels),
            mode=SelectSelectorMode.DROPDOWN,
            translation_key="entities",
        )
    )
    answers = {ENTITY_NONE, ENTITY_ADD, ENTITY_MANAGE} | {
        str(row["value"]) for row in labels
    }
    # A sheet that carries the settings beside this dropdown marks the fields it
    # has no row for with the key of the field itself (the shape the form helper
    # sends for an unchecked switch), so the key of every other field of that
    # sheet is admitted as well rather than refused.
    settings_keys = {
        CONF_BIRTH_DISABLE,
        CONF_BIRTH_PAYLOAD,
        CONF_BIRTH_QOS,
        CONF_BIRTH_RETAIN,
        CONF_BIRTH_TOPIC,
        CONF_DISCOVERY,
        CONF_DISCOVERY_PREFIX,
        CONF_TLS_INSECURE,
        CONF_WILL_DISABLE,
        CONF_WILL_PAYLOAD,
        CONF_WILL_QOS,
        CONF_WILL_RETAIN,
        CONF_WILL_TOPIC,
    }
    return _entity_marker(
        CONF_ENTITY_CHOICE,
        selector,
        answers,
        default=ENTITY_NONE,
        extra=settings_keys,
    )


def entity_row_field(
    key: str,
    options: list[SelectOptionDict],
    default: str,
    mode: SelectSelectorMode = SelectSelectorMode.DROPDOWN,
) -> Marker:
    """Return one dropdown of the list of entities.

    The *options* name the entities of the hub and the answers of the row; the
    *default* is the answer of a form the user submitted untouched.
    """
    selector = SelectSelector(
        SelectSelectorConfig(
            # The same rule as the dropdown of the settings form: the rows of the
            # list name an entity and travel with their summary, while an action
            # row answers itself and is spelled out by the catalogue.
            options=list(options),
            mode=mode,
            translation_key="entities",
        )
    )
    answers = {default} | {str(row["value"]) for row in options}
    return _entity_marker(key, selector, answers, default=default)


STEP_ENTITY_LIST = "entity_list"
STEP_ENTITY_TYPE = "entity_type"
STEP_ENTITY = "entity"

#: The platform of the entity being edited.  The value is a marker rather than a
#: configuration key: the form of a step shows only the fields of that step, and
#: the platform decides which form that is.
CONF_ENTITY_PLATFORM: Final = "entity_platform"


#: The form key of the expander that reveals the optional fields of the first
#: step, the way the broker form of the official integration grows.  It names no
#: configuration value, so it travels with the markers of a submission.
CONF_ADVANCED_OPTIONS: Final = "advanced_options"

#: The fields the reconfigure step shows.  A reconfigure flow entered through
#: the shared user step hands its payload to that step; the payload is the answer
#: sheet of the reconfigure step when it names one of these fields.
_RECONFIGURE_SHEET: frozenset[str] = frozenset(
    {CONF_HOST, CONF_PORT, CONF_CLIENT_ID, CONF_TRANSPORT, CONF_PROTOCOL}
)

#: The translation keys the config flow can report, in the order the classes
#: are tested (from the most specific failure to the most general one).
#:
#: The client names the reason of a failure through its ``error_code`` as well
#: (a CONNACK that refuses the credentials carries ``auth``, an unanswered
#: CONNECT carries ``timeout``, ...), so a code that has its own translation
#: wins and the specific reasons keep their wording.
ERROR_KEYS: tuple[tuple[type[MqttConnectionError], str], ...] = (
    (MqttCredentialsError, "auth"),
    (MqttTLSLError, "tls_error"),
    (MqttDependencyError, "missing_dependency"),
    (MqttTimeoutError, "timeout"),
    (MqttConnectionError, "cannot_connect"),
)

#: The step whose form collects the fields a failure of the draft is about: a
#: certificate that will not validate is not repaired by the address, and a
#: refused password is not repaired by the certificate.  A failure that is not
#: listed here says nothing about one form, so it is reported where the user is.
ERROR_OWNERS: Mapping[str, str] = {
    "tls_error": STEP_TLS,
    "auth": STEP_BROKER,
}

#: Every error key this integration declares in ``strings.json``.
ERROR_KEY_NAMES: frozenset[str] = frozenset(
    {
        "auth",
        "tls_error",
        "timeout",
        "cannot_connect",
        "connection_refused",
        "missing_dependency",
        "unknown",
        "disconnect",
    }
)


def error_key_for(err: MqttConnectionError) -> str:
    """Return the translation key matching *err*."""
    code = str(getattr(err, "error_code", ""))
    if code in ERROR_KEY_NAMES:
        return code
    for cls, key in ERROR_KEYS:
        if isinstance(err, cls):
            return key
    return "cannot_connect"


def new_client_id() -> str:
    """Return a random client id so hubs never share a session."""
    return f"{DEFAULT_CLIENT_ID_PREFIX}-{uuid4().hex[:12]}"


def _all_sheet_fields() -> dict[Any, Any]:
    """Return every field of the wizard as a plain carrier.

    Home Assistant validates the answers of a submission against the schema of
    the step that is shown, and the payload of a flow that was started again
    while a form was open reaches the first handler of the wizard carrying the
    fields of that form.  Every step therefore accepts every field: the form that
    owns a field renders it with its real selector and suggestions, and a step
    that does not own it still survives the value, which the draft receives from
    the handler of the owning sheet only.
    """
    return {
        vol.Optional(CONF_NAME): text_field(),
        vol.Optional(CONF_HOST): text_field(),
        vol.Optional(CONF_PORT): cv.positive_int,
        vol.Optional(CONF_TRANSPORT): SelectSelector(selector_options(TRANSPORTS)),
        vol.Optional(CONF_PROTOCOL): SelectSelector(selector_options(PROTOCOLS)),
        vol.Optional(CONF_WS_PATH): text_field(),
        vol.Optional(CONF_WS_HEADERS): text_field(),
        vol.Optional(CONF_USERNAME): text_field(),
        vol.Optional(CONF_PASSWORD): text_field(password=True),
        vol.Optional(CONF_CLIENT_ID): text_field(),
        vol.Optional(CONF_CA_CERT): text_field(),
        vol.Optional(CONF_CLIENT_CERT): text_field(),
        vol.Optional(CONF_CLIENT_KEY): text_field(),
        vol.Optional(CONF_TLS_INSECURE): bool_field(),
        vol.Optional(CONF_TLS_VERSION): SelectSelector(selector_options(TLS_VERSIONS)),
        vol.Optional(CONF_BIRTH_DISABLE): bool_field(),
        vol.Optional(CONF_BIRTH_TOPIC): text_field(),
        vol.Optional(CONF_BIRTH_PAYLOAD): text_field(),
        vol.Optional(CONF_BIRTH_QOS): cv.positive_int,
        vol.Optional(CONF_BIRTH_RETAIN): bool_field(),
        vol.Optional(CONF_BIRTH_DISCONNECT): text_field(),
        vol.Optional(CONF_WILL_DISABLE): bool_field(),
        vol.Optional(CONF_WILL_TOPIC): text_field(),
        vol.Optional(CONF_WILL_PAYLOAD): text_field(),
        vol.Optional(CONF_WILL_QOS): cv.positive_int,
        vol.Optional(CONF_WILL_RETAIN): bool_field(),
        vol.Optional(CONF_DISCOVERY): bool_field(),
        vol.Optional(CONF_DISCOVERY_PREFIX): text_field(),
        vol.Optional(CONF_ENTITY_NAMESPACE): text_field(),
        vol.Optional(CONF_KEEPALIVE): cv.positive_int,
        vol.Optional(CONF_RECONNECT_BACKOFF_MIN): cv.positive_int,
        vol.Optional(CONF_RECONNECT_BACKOFF_MAX): cv.positive_int,
        # 中文：证书那几行也是载体：一屏没问到的材料必须能穿过校验，但不能进草稿。
        **{
            vol.Optional(key): text_field()
            for key in (
                CONF_SET_CA_CERT,
                CONF_CA_CERT_UPLOAD,
                CONF_CA_CERT_PATH,
                CONF_CLIENT_CERT_PATH,
                CONF_CLIENT_KEY_PATH,
                CONF_CLIENT_KEY_PASSWORD,
            )
        },
        vol.Optional(CONF_SET_CLIENT_CERT): bool_field(),
    }


#: 中文：第一屏（官方那张「设置代理」）替整个向导收下的载体行。一份从别的屏重放到
#: 第一屏的提交里带着后面几屏答过的行，这些行必须能穿过 Home Assistant 的校验；它们
#: 究竟进不进草稿，由那一屏的处理器说。
CARRIER_BROKER: frozenset[str] = frozenset(
    {
        CONF_NAME,
        CONF_HOST,
        CONF_PORT,
        CONF_USERNAME,
        CONF_PASSWORD,
        CONF_TRANSPORT,
        CONF_PROTOCOL,
        CONF_WS_PATH,
        CONF_WS_HEADERS,
        CONF_KEEPALIVE,
        CONF_BIRTH_DISABLE,
        CONF_BIRTH_TOPIC,
        CONF_BIRTH_PAYLOAD,
        CONF_BIRTH_QOS,
        CONF_BIRTH_RETAIN,
        CONF_BIRTH_DISCONNECT,
        CONF_WILL_DISABLE,
        CONF_WILL_TOPIC,
        CONF_WILL_PAYLOAD,
        CONF_WILL_QOS,
        CONF_WILL_RETAIN,
        CONF_DISCOVERY,
        CONF_DISCOVERY_PREFIX,
        CONF_ENTITY_NAMESPACE,
        CONF_RECONNECT_BACKOFF_MIN,
        CONF_RECONNECT_BACKOFF_MAX,
    }
)

#: 中文：后面几屏只接受第一屏那几行做载体：重放的提交里总带着代理地址那一组。
CARRIER_ADDRESS: frozenset[str] = frozenset(
    {
        CONF_NAME,
        CONF_HOST,
        CONF_PORT,
        CONF_USERNAME,
        CONF_PASSWORD,
        CONF_TRANSPORT,
        CONF_PROTOCOL,
        CONF_WS_PATH,
        CONF_WS_HEADERS,
        CONF_ADVANCED_OPTIONS,
    }
)


def _carriers(*sheets: Collection[str]) -> dict[Any, Any]:
    """Return the wizard fields a step tolerates beside the rows it shows.

    中文：一屏除了自己问的那些行，还接受「自己那一组载体行」（见 :data:`CARRIER_BROKER`
    与 :data:`CARRIER_ADDRESS`）。不在这一组里的键就是「多出来的键」，会被 Home
    Assistant 直接拒掉并报回用户正在填的那一屏——这正是官表单的行为。
    """
    return {
        key: selector
        for key, selector in _all_sheet_fields().items()
        if any(str(key) in sheet for sheet in sheets)
    }


def selector_options(values: list[str]) -> SelectSelectorConfig:
    """Return a select config listing *values*."""
    return SelectSelectorConfig(options=list(values), mode=SelectSelectorMode.DROPDOWN)


def text_field(password: bool = False) -> TextSelector:
    """Return a single or multiline text selector."""
    return TextSelector(
        TextSelectorConfig(
            type=TextSelectorType.PASSWORD if password else TextSelectorType.TEXT,
            multiline=not password,
        )
    )


def bool_field() -> BooleanSelector:
    """Return a toggle selector."""
    return BooleanSelector(BooleanSelectorConfig())


# ``domain`` is the keyword the HA config-flow machinery reads; the type stub
# of the base class spells the hook without it, so the keyword is a finding the
# stubs, not the flow, would have to answer.
class MultiMqttConfigFlow(ConfigFlow, domain=DOMAIN):  # pyright: ignore[reportGeneralTypeIssues, reportCallIssue]
    """Handle config, options, re-auth and re-configuration flows."""

    VERSION = 1

    @staticmethod
    def async_get_options_flow(
        config_entry: ConfigEntry[Any],
    ) -> MultiMqttOptionsFlow:
        """Return the options flow handler of *config_entry*.

        Home Assistant looks the method up on the flow handler class, so the
        options form of a hub does not exist without it.
        """
        return MultiMqttOptionsFlow(config_entry)

    def __init__(self) -> None:
        """Initialise the flow."""
        self._draft: dict[str, Any] = {}
        self._reauth_entry: ConfigEntry[Any] | None = None
        self._reconfigure_entry: ConfigEntry[Any] | None = None
        self._shown_step: str | None = None
        #: 中文：第一屏那个「高级选项」勾选框最近一次被怎么答（见 _draft_after）。
        self._advanced = False
        self._cur_step: str | None = None

    # ------------------------------------------------------------------
    # draft handling
    # ------------------------------------------------------------------
    #: The fields of the first step of the wizard.  A form shows every field of
    #: its step, so a submission that names one of them is the whole sheet of
    #: that step: it replaces the draft, which makes an optional field the user
    #: emptied really gone.
    _BROKER_SHEET: ClassVar[frozenset[str]] = frozenset(
        {
            CONF_NAME,
            CONF_HOST,
            CONF_PORT,
            CONF_USERNAME,
            CONF_PASSWORD,
            # 中文：展开器露出来的那几行全部由这一屏答：客户端标识符、保持活动、协议、
            # 传输与 WebSocket 那两行。它们在后一屏（``broker_options``）上还会摆一遍，
            # 那一屏只是给勾了「高级选项」的人一个整屏核对的地方，认领这些行的仍是这里。
            CONF_CLIENT_ID,
            CONF_TRANSPORT,
            CONF_PROTOCOL,
            CONF_KEEPALIVE,
            CONF_WS_PATH,
            CONF_WS_HEADERS,
            CONF_ADVANCED_OPTIONS,
        }
    )

    #: 中文：证书那一屏的行：验证方式，三份材料各一个上传框（每框旁边还有一条写文件
    #: 路径的行），客户端证书开关，私钥口令，「忽略代理证书验证」与最低 TLS 版本。行名与
    #: 提示都照官方：CA 的上传框就叫 ``certificate``、存起来叫 ``ca_cert``，两份客户端材料
    #: 两处同名（怎么折见 :func:`certificate_answers`）。条目里存文本的那三个键也由本屏认
    #: 领：界面上问的是上传框与路径行，YAML 与重新配置交上来的却可能是那三个键本身。
    _TLS_SHEET: ClassVar[frozenset[str]] = frozenset(
        {
            *CERTIFICATE_KEYS,
            CONF_SET_CA_CERT,
            CONF_CA_CERT_UPLOAD,
            CONF_CA_CERT_PATH,
            CONF_SET_CLIENT_CERT,
            CONF_CLIENT_CERT,
            CONF_CLIENT_CERT_PATH,
            CONF_CLIENT_KEY,
            CONF_CLIENT_KEY_PATH,
            CONF_CLIENT_KEY_PASSWORD,
            CONF_TLS_INSECURE,
            CONF_TLS_VERSION,
        }
    )

    #: 中文：官方把客户端标识符、保持活动、协议、传输与 WebSocket 那几行藏在「设置代理」
    #: 的「高级选项」后面。本向导的第一屏照样带着这一组（勾选框一打开就露出来，答案也由
    #: 第一屏收，见 :attr:`_BROKER_SHEET`），另外再给一屏专门摆它们：只有答过「高级选项」
    #: 的人会走到那里整屏核对一遍。这一屏不另认新行，行名与提示全部沿用官方的那套。
    _BROKER_OPTIONS_SHEET: ClassVar[frozenset[str]] = frozenset(
        {
            CONF_PROTOCOL,
            CONF_TRANSPORT,
            CONF_CLIENT_ID,
            CONF_KEEPALIVE,
            CONF_WS_PATH,
            CONF_WS_HEADERS,
        }
    )

    #: The fields of the last step of the wizard.  The flat ``birth_*`` and
    #: ``will_*`` keys are the form keys of the nested birth/will blocks.
    _ADVANCED_SHEET: ClassVar[frozenset[str]] = frozenset(
        {
            CONF_BIRTH_DISABLE,
            CONF_BIRTH_TOPIC,
            CONF_BIRTH_PAYLOAD,
            CONF_BIRTH_QOS,
            CONF_BIRTH_RETAIN,
            CONF_BIRTH_DISCONNECT,
            CONF_WILL_DISABLE,
            CONF_WILL_TOPIC,
            CONF_WILL_PAYLOAD,
            CONF_WILL_QOS,
            CONF_WILL_RETAIN,
            CONF_DISCOVERY,
            CONF_DISCOVERY_PREFIX,
            CONF_ENTITY_NAMESPACE,
            CONF_RECONNECT_BACKOFF_MIN,
            CONF_RECONNECT_BACKOFF_MAX,
        }
    )

    #: The markers a submission can carry.  ``step`` names the form the answers
    #: came from, ``_complete`` declares which optional fields that form showed.
    #: Neither is a configuration value, and a draft that carried the marker of
    #: the first step would make every later sheet look like a fresh one.
    _MARKERS: ClassVar[frozenset[str]] = frozenset(
        {"step", "_complete", CONF_ADVANCED_OPTIONS, *FORM_ONLY_KEYS}
    )

    #: The steps of the wizard, in the order the user walks through them, and
    #: the fields the form of each step shows.  The wizard assigns one owner per
    #: field, so those fields are what says which sheet a submission answers;
    #: ``_wizards_step_of`` reads the mapping, which is filled in below the class
    #: because the sheets it names are class attributes themselves.
    _WIZARD_STEPS: ClassVar[tuple[str, ...]]
    _WIZARD_SHEETS: ClassVar[Mapping[str, frozenset[str]]]

    @classmethod
    def _wizards_step_of(cls, key: str) -> str | None:
        """Return the step whose form collects *key*, if the wizard has one.

        中文：归属表里只有那三屏真正认领的行（核对屏 ``broker_options`` 不在其中，它的行
        归第一屏，见 :attr:`_BROKER_SHEET`），所以一行的主人永远是那张认领它的屏。
        """
        for step in cls._WIZARD_STEPS:
            if key in cls._WIZARD_SHEETS[step]:
                return step
        return None

    @classmethod
    def _sheet_marker(cls, user_input: Mapping[str, Any]) -> str:
        """Return the step *user_input* declares itself to be the sheet of."""
        marker = str(user_input.get("step") or "")
        return "" if marker == "user" else marker

    @classmethod
    def _strip_markers(cls, user_input: Mapping[str, Any]) -> dict[str, Any]:
        """Return *user_input* without the markers a form submission carries."""
        return {
            key: value
            for key, value in user_input.items()
            if str(key) not in cls._MARKERS
        }

    @classmethod
    def _is_whole_sheet(
        cls, user_input: Mapping[str, Any], sheet: Collection[str]
    ) -> bool:
        """Return whether *user_input* is the whole sheet of one step.

        A submission that names a field the step does not show is a partial
        answer and only merges into the draft; the marker of a foreign step says
        the same.  Otherwise the submission is the answer sheet of the step: an
        optional field it does not name is a field the user emptied, so the sheet
        replaces the draft instead of leaving an old value in place.
        """
        return not cls._foreign_keys(user_input, sheet)

    #: 中文：一条行名在条目里真正存下去的那个键。界面上问的是上传框与路径行，条目存的
    #: 是一段 PEM 文本，而文本存在 ``ca_cert`` 这一个键里；一份提交里出现的那一行指向哪个
    #: 键，那个键就归同一屏——否则一份只带材料的提交会说不出自己是谁的答复，而折叠出来的
    #: 答案会被下一道裁剪当成「别的屏的行」扔掉。客户端那一对的行名与条目键本来就同名，
    #: 所以只有 CA 那一份需要一个别名。
    _ROW_ALIASES: ClassVar[Mapping[str, str]] = {
        CONF_CA_CERT_UPLOAD: CONF_CA_CERT,
        CONF_CA_CERT_PATH: CONF_CA_CERT,
    }

    @classmethod
    def _own_keys(
        cls, user_input: Mapping[str, Any], sheet: Collection[str]
    ) -> set[str]:
        """Return the keys of *user_input* that the step *sheet* owns."""
        owned = cls._rows_of(sheet)
        return {
            str(key)
            for key in user_input
            if str(key) in owned or str(key) in cls._MARKERS
        }

    @classmethod
    def _rows_of(cls, sheet: Collection[str]) -> frozenset[str]:
        """Return the rows *sheet* owns, the keys they fold into included."""
        owned = set(sheet)
        for row in sheet:
            alias = cls._ROW_ALIASES.get(str(row))
            if alias is not None:
                owned.add(alias)
        return frozenset(owned)

    @classmethod
    def _owner_of_certificate_key(cls, key: str) -> str | None:
        """Return the step whose rows stand for the stored certificate *key*."""
        for step in cls._WIZARD_STEPS:
            if key in cls._rows_of(cls._WIZARD_SHEETS[step]):
                return step
        return None

    @classmethod
    def _answers_of(
        cls, user_input: Mapping[str, Any] | None, sheet: Collection[str]
    ) -> Mapping[str, Any] | None:
        """Return the values of *user_input* that the step *sheet* owns.

        A form submits the fields it shows, so the payload of a step owns all of
        them and is stored whole.  The payload of a flow that was started again
        while a later form was open arrives through the handler of the first step
        and owns the fields of that later form, which its own handler stores; what
        is left are the address values the first step shows beside them, and those
        are the values of this submission as well.  An empty submission answers a
        step of optional fields and contributes nothing.
        """
        if user_input is None:
            return None
        owner = cls._sheet_step(user_input)
        if owner is None:
            return dict(user_input)
        owned = cls._rows_of(sheet)
        return {
            str(key): value
            for key, value in user_input.items()
            # 中文：一屏的答案就是它自己那几行，加上它们各自折成的条目键（上传框的答案存
            # 成 ``ca_cert``，折出来的是后者，仍然归本屏）。
            if str(key) in owned or str(key) in cls._MARKERS
        }

    @classmethod
    def _sheet_step(cls, user_input: Mapping[str, Any]) -> str | None:
        """Return the step *user_input* is the answer sheet of, if it is one.

        A form submits the fields it shows and nothing else, so a submission
        whose every key belongs to a single step answers that step.  The wizard
        assigns one owner per field, which makes the keys of a payload enough to
        say where it came from; the schema of a step is not, because the first
        step accepts the fields of the later steps as carriers so that a payload
        replayed onto it survives Home Assistant's schema validation.

        中文：条目里存证书文本的那三个键跟着「问它那一行」的那一屏算：界面上问的是上传
        框与路径行，YAML 与重新配置交上来的却可能是那三个键本身。这样一份只带材料的提交
        也说得出自己是谁的答复（见 :meth:`_rows_of`）。
        """
        if not user_input:
            return None
        owner: str | None = None
        for key in user_input:
            name = str(key)
            if name in cls._MARKERS:
                continue
            step = cls._wizards_step_of(name)
            if step is None:
                step = cls._owner_of_certificate_key(name)
            if step is None or (owner is not None and step != owner):
                return None
            owner = step
        return owner

    @classmethod
    def _foreign_keys(
        cls, user_input: Mapping[str, Any], sheet: Collection[str]
    ) -> set[str]:
        """Return the keys of *user_input* owned by another step of the wizard."""
        return {
            str(key)
            for key in user_input
            if str(key) not in cls._own_keys(user_input, sheet)
        }

    @classmethod
    def _fold_submission(
        cls, sheet: Collection[str], user_input: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Return *user_input* as the answer of the step whose sheet is *sheet*.

        中文：每一屏只改自己被问到的那些行。别屏的行可以穿过校验（一份重放的提交必须
        活下来，见 :data:`CARRIER_BROKER` 与 :data:`CARRIER_ADDRESS`），但不能进草稿，
        否则一个只看证书的人会把用户填过的代理地址清成默认值。三条额外的规矩：

        * 核对屏（高级那六行）只改它自己露出来的那六行；
        * 任何一屏答了「tcp」时，WebSocket 那两行用不上，留下的旧值一起清掉；
        * 答的是「websockets」或压根没答传输那一行时，那两行原样留着。
        """
        answers = {
            key: value
            for key, value in user_input.items()
            if str(key) in cls._rows_of(sheet)
            or str(key) in cls._MARKERS
            # 中文：证书屏的表单上真的带着代理地址那一组（官方那张也一样），交回来的值
            # 归第一屏所有，本屏不清空它们。
            or (sheet is cls._TLS_SHEET and str(key) in cls._BROKER_SHEET)
        }
        if sheet is cls._BROKER_OPTIONS_SHEET:
            sheet = cls._BROKER_SHEET
        transport = str(answers.get(CONF_TRANSPORT) or "")
        if transport and transport != TRANSPORT_WEBSOCKETS:
            # 中文：这一屏答了「tcp」：WebSocket 那两行用不上，本屏没答它们就等于把它们
            # 清空，草稿里那份上一次选输剩下的旧值从此不再冒充设置（表单在下一屏上也就不
            # 会再回填一个用不上的路径）。答了「websockets」或压根没答传输那一行都不清。
            answers.pop(CONF_WS_PATH, None)
            answers.pop(CONF_WS_HEADERS, None)
        return answers

    def _draft_after(
        self,
        user_input: Mapping[str, Any] | None,
        sheet: Collection[str] | None = None,
    ) -> dict[str, Any]:
        """Return the draft as it would look after *user_input* was accepted.

        The wizard never drops what the user has already answered: a form shows
        the values the draft holds and a submission names the fields of its own
        step, so the answers of the steps the user has passed survive the walk to
        the end.  An empty answer clears its own field, which is how a form
        empties an optional value that it came back prefilled with.
        """
        merged = dict(self._draft)
        submitted = dict(user_input or {})
        if CONF_ADVANCED_OPTIONS in submitted:
            # 中文：勾选框只记在流程对象上。它不是配置项（存进条目就多出一个没人认领的
            # 行），但「高级选项」那一屏要不要摆出来得看它，而表单每次提交都会重新答一遍
            # 这一行，所以每次都覆盖。
            self._advanced = bool(submitted[CONF_ADVANCED_OPTIONS])
        answers = self._strip_markers(submitted)
        for key, value in answers.items():
            # 中文：交回来的每一行都是「现在的答案」，空值就是把这一行清空，所以先摘掉
            # 它自己带上过的证书材料——验证方式退回「关闭」或「自动」时，上一份自定义 CA
            # 不能再躺在条目里；客户端那一段材料与口令由它自己的开关管。
            merged.pop(key, None)
            for other in CERTIFICATE_TEXT_KEYS.get(str(key), ()):
                # 中文：但只有在这份提交里没有任何一行认领那件材料时才清。证书屏交回的
                # 就是折好的材料键（``ca_cert``），它自己正是那份材料现在的答案；照着行名
                # 去清会把刚存进去的那一份顺手拔掉——界面上选了「自定义」也给了文件，条目
                # 里却什么也没有。同一份材料自己的那个键（同名的一行）由上面那句处理。
                if other != key and other not in answers:
                    merged.pop(other, None)
            if value not in (None, ""):
                merged[key] = value
        # 中文：出生与遗嘱在表单上是摊平成两栏的那些行，存进草稿时要折回嵌套的两块。
        # 这里不补客户端标识符：那一行留空就是「随机生成」，官方表单上的说明也是这句
        # 话；只在真正要拿去连一次或保存条目时补（见 _connection_config）。
        return apply_flat_birth_will(merged)

    def _merge(
        self,
        user_input: Mapping[str, Any] | None,
        sheet: Collection[str] | None = None,
    ) -> None:
        """Store *user_input* in the draft, dropping empty optional fields."""
        self._draft = self._draft_after(user_input, sheet or self._BROKER_SHEET)

    def _connection_config(self) -> dict[str, Any]:
        """Return the draft as a client configuration.

        The fields the first step always shows are defaulted here so a partial
        answer can be tested: an untouched form submits nothing for a field it
        prefilled, and the step of a later sheet does not show the address at
        all.  ``None`` says the user emptied an optional field, which counts as
        unset and is therefore replaced by the default as well.
        """
        draft = dict(self._draft)
        defaults = {
            CONF_NAME: DEFAULT_NAME,
            CONF_PORT: DEFAULT_PORT,
            CONF_TRANSPORT: DEFAULT_TRANSPORT,
            CONF_PROTOCOL: DEFAULT_PROTOCOL,
            CONF_KEEPALIVE: DEFAULT_KEEPALIVE,
            CONF_WS_PATH: DEFAULT_WS_PATH,
            CONF_WS_HEADERS: DEFAULT_WS_HEADERS,
            CONF_RECONNECT_BACKOFF_MIN: DEFAULT_RECONNECT_BACKOFF_MIN,
            CONF_RECONNECT_BACKOFF_MAX: DEFAULT_RECONNECT_BACKOFF_MAX,
            CONF_DISCOVERY: True,
            CONF_DISCOVERY_PREFIX: DEFAULT_DISCOVERY_PREFIX,
        }
        for key, value in defaults.items():
            if draft.get(key) is None:
                draft[key] = value
        draft.setdefault(CONF_CLIENT_ID, new_client_id())
        return draft

    @staticmethod
    def _errors_for(err: Exception) -> dict[str, str]:
        """Translate an exception raised by the connection test."""
        if isinstance(err, MqttConnectionError):
            return {"base": error_key_for(err)}
        return {"base": "unknown"}

    async def _async_test_errors(self, candidate: Mapping[str, Any]) -> dict[str, str]:
        """Return the form errors produced when testing *candidate*."""
        try:
            await _async_test_config(dict(candidate))
        except MqttConnectionError as err:
            return self._errors_for(err)
        return {}

    def _async_error_step(
        self,
        sheet: Collection[str],
        user_input: Mapping[str, Any] | None,
        fallback: str,
        errors: Mapping[str, str] | None = None,
    ) -> str:
        """Return the step a rejected submission should be reported on.

        A whole sheet is repaired where it was answered.  A partial submission
        that names another step belongs to that step even when its own fields
        were filtered away, because the user pressed Submit on that form and
        only that form can fix what it said.  An empty submission says nothing
        of its own, so its failure belongs to the step whose form collects the
        field it is about -- a form only fails for a draft that already carries
        that field, and the draft is the answer sheet of that form.
        """
        if user_input is None:
            return fallback
        if not user_input and errors:
            owner = ERROR_OWNERS.get(errors.get("base", ""))
            if owner is not None and owner in self._WIZARD_STEPS:
                return owner
            # Nothing of the draft belongs to one form in particular, so the
            # failure is reported where the user is looking.
            return fallback
        marker = self._sheet_marker(user_input)
        if marker and marker != self._sheet_of_sheet(sheet):
            # The submission declares which form answered it, which the keys of a
            # mixed answer cannot say any better than that marker.  A marker that
            # names the sheet of the step belongs to this step, which is also the
            # way a submission names the first form of the wizard.
            return marker
        step = self._sheet_step(user_input)
        if step is None:
            # A mixed submission was filtered before it was tested, so the
            # failure it produced is repaired by the very form that collected
            # the answers -- which is the step whose sheet was tested.
            return fallback
        return step

    @classmethod
    def _sheet_of_sheet(cls, sheet: Collection[str]) -> str:
        """Return the step whose sheet *sheet* is, or an empty string."""
        for step in cls._WIZARD_STEPS:
            if cls._WIZARD_SHEETS[step] == frozenset(sheet):
                return step
        return ""

    async def _async_finish_current_sheet(
        self,
        user_input: Mapping[str, Any] | None,
        sheet: Collection[str],
        next_step: str,
        step_id: str,
    ) -> ConfigFlowResult:
        """Test the answers of one step and show, finish or report them.

        Nothing was submitted yet, so the form of the step is shown.  A
        submission that is the whole sheet of the step replaces the draft; a
        submission that names fields of another step only suggests their values,
        so the answers of a step the user has already passed survive it.  The
        candidate is then tested, and a failure brings the user back to the very
        step that reported it: the address cannot be repaired by the credentials
        step, and a refused password cannot be repaired by the first one.  Only
        a tested submission moves the wizard forward.
        """
        if user_input is None:
            return self._async_report_sheet(step_id, {})
        # 中文：先裁剪（_fold_submission）再归属（_answers_of）：裁剪认得折叠出来的材料
        # 键，先做归属会把那些键当成「没主的行为」整条丢掉，折叠好的证书就在门口丢了。
        answers = self._fold_submission(sheet, dict(user_input))
        answers = self._answers_of(answers, sheet)
        if answers is not None:
            self._merge(answers, sheet)

        errors = await self._async_test_errors(self._connection_config())

        if errors:
            return self._async_report_sheet(
                self._async_error_step(sheet, user_input, step_id, errors), errors
            )
        return await getattr(self, f"async_step_{next_step}")()

    def _async_report_sheet(
        self, step_id: str, errors: Mapping[str, str]
    ) -> ConfigFlowResult:
        """Show one step of the wizard again after a failure.

        The draft carries the answers that were tested, so the form comes back
        with what the user typed instead of an empty one.
        """
        schemas = {
            STEP_BROKER: self._async_broker_schema,
            STEP_TLS: self._async_tls_schema,
            STEP_BROKER_OPTIONS: self._async_broker_options_schema,
            STEP_ADVANCED: self._async_advanced_schema,
        }
        if step_id not in schemas:  # pragma: no cover - the wizard has four steps
            raise KeyError(step_id)
        return self._async_show_sheet(
            step_id,
            schemas[step_id](None),
            errors,
            last_step=step_id == STEP_ADVANCED,
        )

    def _async_show_sheet(
        self,
        step_id: str,
        data_schema: vol.Schema,
        errors: Mapping[str, str] | None = None,
        *,
        last_step: bool = False,
        **kwargs: Any,
    ) -> ConfigFlowResult:
        """Show one form of this flow and remember that it is being shown.

        A flow that is started again while a form is open receives the answers
        of a submission of *that* form, so the handler has to know which sheet the
        user is looking at to decide whether the payload is an answer sheet or
        merely a set of suggested values.
        """
        self._shown_step = step_id
        # 中文：记一下正在显示哪一屏：一份在别的屏上重放的提交要交回它自己的处理器。
        return self.async_show_form(
            step_id=step_id,
            data_schema=data_schema,
            errors=dict(errors or {}),
            last_step=last_step,
            **kwargs,
        )

    async def _async_abort_if_duplicate(self, config: Mapping[str, Any]) -> None:
        """Abort when an identical hub already exists.

        Two entries with the same host, port and client id would fight over one
        broker session, so the duplicate is rejected here; the unique id also
        makes the entry findable for the re-authentication flow.
        """
        self._async_abort_entries_match(
            {
                CONF_HOST: config.get(CONF_HOST),
                CONF_PORT: config.get(CONF_PORT),
                CONF_CLIENT_ID: config.get(CONF_CLIENT_ID),
            }
        )
        await self.async_set_unique_id(
            f"{config.get(CONF_HOST)}:{config.get(CONF_PORT)}:{config.get(CONF_CLIENT_ID)}"
        )

    def _async_finish(self, config: Mapping[str, Any]) -> ConfigFlowResult:
        """Return the create or update result for a finished *config*."""
        if self._reconfigure_entry is not None:
            entry = self._reconfigure_entry
            data, options = split_config(config, {**entry.data, **entry.options})
            # ``name`` is the title of the entry; the reconfigure step has no
            # name field and must not move it out of the title into the data.
            data.pop(CONF_NAME, None)
            options.pop(CONF_NAME, None)
            data.setdefault(CONF_NAME, entry.title)
            return self.async_update_reload_and_abort(
                entry,
                data=data,
                options=options,
                reason="reconfigure_successful",
            )
        data, options = split_config(config)
        title = str(
            data.get(CONF_NAME)
            or config.get(CONF_NAME)
            or data.get(CONF_HOST)
            or DEFAULT_NAME
        )
        return self.async_create_entry(title=title, data=data, options=options)

    # ------------------------------------------------------------------
    # steps
    # ------------------------------------------------------------------
    async def async_step_broker(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Serve the entry point Home Assistant insists on: async_step_user.

        中文：Home Assistant 把 ``async_step_user`` 当成「添加集成」的固定入口，
        ``source=user`` 第一次进来一定调用同名函数，缺了它整个流程立刻以 ``unknown``
        中止，界面上连一张表单都没有。本向导把那一站按官方 MQTT 的样子做成「设置
        代理」，步名是 ``broker``，所以这个同名函数只做一次转发，逻辑仍然只在
        ``async_step_user`` 一处；用户、测试与「重新发起流程」看到的步名始终是
        ``broker``，谁也不会被引导到一张叫 ``user`` 的屏上。
        """
        return await self.async_step_user(dict(user_input or {}))

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Ask for host and port and test the connection right away.

        A flow that is started again while a form is open hands its payload to
        the handler of the step that is shown, so this handler also receives the
        answers of a submission of the first step (Home Assistant replaces the
        payload of a re-initialised flow before it calls the step).  Either way,
        what names a field of this step is tested as the sheet of this step.
        """
        answers = dict(user_input) if user_input is not None else None
        reinitiated = answers is None
        if reinitiated:
            # Nothing was submitted for this step.  The payload of the initiation
            # answers whichever form the flow was showing when it was started
            # again, which a fresh wizard answers with the address; the payload
            # that belongs to a later sheet is delivered to that sheet below.
            # An empty payload answers an untouched form, which has no address to
            # test and is therefore shown again.
            self._cur_step = STEP_BROKER
            answers = dict(self.context.get("data") or {})
        if not answers and not self._draft.get(CONF_HOST):
            # A form that was not filled in and a draft that holds no address
            # have nothing to test, so the form is shown with nothing on it.
            return self._async_report_sheet(STEP_BROKER, {})
        answering = self._sheet_marker(answers) or self._sheet_step(answers)
        if answering is not None and answering != STEP_BROKER:
            # Home Assistant calls the handler of the step the flow was
            # initialised with, which is the first one, while the answers belong
            # to the form the user was looking at.
            return await self._async_show_step(answering, answers)
        if reinitiated and self._shown_step not in (None, STEP_BROKER):
            # The payload names the address, which this step collects, together
            # with the fields of the form the flow is showing.  The values of
            # this step are stored, and the form the user was looking at answers
            # through its own handler: only there can a submission say whether it
            # is the whole sheet of that step, which moves the wizard forward, or
            # merely the address suggested beside it, which leaves the step open
            # with the failure its fields produced.
            # 中文：先裁剪再归属，理由同 :meth:`_async_finish_current_sheet`。
            self._merge(
                self._answers_of(
                    self._fold_submission(self._BROKER_SHEET, dict(answers)),
                    self._BROKER_SHEET,
                ),
                self._BROKER_SHEET,
            )
            return await self._async_show_step(self._shown_step or "", answers)
        if not str(
            answers.get(CONF_HOST)
            or self._draft.get(CONF_HOST)
            or (self.context.get("data") or {}).get(CONF_HOST)
            or ""
        ):
            # Without an address there is nothing to test; the field itself
            # carries the error so the form points at it.
            return self._async_report_sheet(STEP_BROKER, {CONF_HOST: "required_field"})
        return await self._async_finish_current_sheet(
            answers, self._BROKER_SHEET, STEP_TLS, STEP_BROKER
        )

    async def _async_show_step(
        self, step_id: str, user_input: dict[str, Any]
    ) -> ConfigFlowResult:
        """Hand *user_input* to the handler of the step *step_id*."""
        handlers = {
            STEP_BROKER: self.async_step_user,
            STEP_TLS: self.async_step_tls,
            STEP_BROKER_OPTIONS: self.async_step_broker_options,
            STEP_ADVANCED: self.async_step_advanced,
        }
        return await handlers[step_id](user_input)

    async def async_step_tls(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Ask how the certificate of the broker is validated.

        中文：这一屏的答案先折一次（见 certificate_answers）：上传框
        与路径行折成条目要存的那几个文本键，表单上的开关与路径行自
        己留在提交里、不进草稿。折的过程只判断“这一屏自己问到
        的行”，所以错误全部按行名报回这一屏：选了自定义却没给文件、
        证书与私钥只给一半、文件读不出来，都不会被挪去改地址。折完之
        后仍然走通用的“收下、测试、进下一步”：内容不像证书（结构坏
        了）由 certificate_errors 在同一屏报出，连接测试也在这一屏扔出去，失败后
        回到它的归属屏（ERROR_OWNERS）。
        """
        if user_input is not None:
            # 中文：这一屏先折一次（见 certificate_answers）：上传框、路径行与「条目里那
            # 个键原样带回来」三种答案都折成条目要存的那几个文本键。折出来的那份就是本屏
            # 真正的答复：表单上的行名与开关留在提交里回填表单用，不进草稿。校验也只验它
            # ——条目里存着的旧证书不是本屏的答案，一并交给校验器会让一个只想改口令的人被
            # 一条自己没碰过的旧材料挡回去。
            folded, errors, ca_row = certificate_answers(user_input, self._draft)
            for key, value in certificate_errors(folded, submitted=folded).items():
                # 中文：错误一律报回它那一行：CA 的结构问题报在用户真正交材料的那一行
                # （路径行或上传框），三行都空着才报回下拉框；客户端那一对本来就报在缺的
                # 那一半上。折叠阶段报出来的错不会被结构校验的错盖掉。
                if key == CONF_SET_CA_CERT and ca_row != CONF_SET_CA_CERT:
                    errors[ca_row] = value
                else:
                    errors[key] = value
            if errors:
                return self._async_report_sheet(
                    self._async_error_step(
                        self._TLS_SHEET, user_input, STEP_TLS, errors
                    ),
                    errors,
                )
            user_input = folded
        return await self._async_finish_current_sheet(
            user_input, self._TLS_SHEET, STEP_BROKER_OPTIONS, STEP_TLS
        )

    def _needs_broker_options_step(self) -> bool:
        """Return whether the advanced rows of the broker sheet have to be asked.

        中文：和官方一样，展开器是唯一的开关：没勾「高级选项」的人一路只有代理、证书与
        出生/遗嘱三屏，不会在任何地方看见这六行。勾了的人才会走到这里，把刚填的一组值整
        屏核对一遍。
        """
        return bool(self._advanced)

    async def async_step_broker_options(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Re-present the advanced rows of the broker sheet for one look-over.

        中文：这一屏就是官方「设置代理」里藏在「高级选项」后面的那六行：勾过那个勾选框
        的人才会走到这里，把刚填的一组值整屏核对一遍。跳过它不影响任何默认值：这些行的
        默认与官方一致（版本 5、TCP、60 秒、留空的客户端标识符由随机生成的那一个顶着、
        WebSocket 路径 ``/`` 与标头 ``{}``）。
        """
        if user_input is None:
            if not self._needs_broker_options_step():
                return await self.async_step_advanced()
            return self._async_report_sheet(STEP_BROKER_OPTIONS, {})
        return await self._async_finish_current_sheet(
            user_input, self._BROKER_OPTIONS_SHEET, STEP_ADVANCED, STEP_BROKER_OPTIONS
        )

    async def async_step_advanced(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Ask for birth/will, discovery and reconnect options, then finish."""
        if user_input is None:
            # Nothing was submitted for this step yet, so its form is shown.
            # An empty submission is the answer of a form whose every field is
            # prefilled and unchanged, which finishes the wizard with the draft.
            return self._async_report_sheet(STEP_ADVANCED, {})
        if True:
            # The answer sheet of this step carries the flat birth/will fields;
            # they fold into the nested blocks the client, the options form and
            # the YAML schema use before they reach the draft.  A partial answer
            # (the payload of a re-initiated flow that names fields of another
            # step) keeps the blocks the draft already holds.
            self._merge(
                # The sheet of this step owns at least one field, so the answer of
                # a submission is never ``None`` here.
                dict(self._answers_of(user_input, self._ADVANCED_SHEET) or {}),
                self._ADVANCED_SHEET,
            )
        config = self._connection_config()
        errors = certificate_errors(
            config,
            submitted=self._answers_of(user_input, self._ADVANCED_SHEET),
        )
        if not errors:
            errors = await self._async_test_errors(config)
        if errors:
            return self._async_report_sheet(
                self._async_error_step(self._ADVANCED_SHEET, user_input, STEP_ADVANCED),
                errors,
            )
        await self._async_abort_if_duplicate(config)
        return self._async_finish(config)

    # ------------------------------------------------------------------
    # re-auth and re-configure
    # ------------------------------------------------------------------
    async def async_step_reauth(
        self, entry_data: Mapping[str, Any]
    ) -> ConfigFlowResult:
        """Start a re-authentication flow."""
        return await self.async_step_reauth_confirm()

    async def async_step_reauth_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Collect new credentials, verify them and reload the entry."""
        errors: dict[str, str] = {}
        self._reauth_entry = self._get_reauth_entry()
        if user_input is not None:
            entry = cast("ConfigEntry[Any]", self._reauth_entry)
            candidate = {
                **entry.data,
                CONF_USERNAME: user_input.get(CONF_USERNAME, ""),
                CONF_PASSWORD: user_input.get(CONF_PASSWORD, ""),
            }
            errors = await self._async_test_errors(candidate)
            if not errors:
                return self.async_update_reload_and_abort(
                    entry,
                    data_updates={
                        CONF_USERNAME: user_input.get(CONF_USERNAME) or None,
                        CONF_PASSWORD: user_input.get(CONF_PASSWORD) or None,
                    },
                    reason="reauth_successful",
                )
        entry = cast("ConfigEntry[Any]", self._reauth_entry)
        return self.async_show_form(
            step_id=STEP_REAUTH_CONFIRM,
            data_schema=vol.Schema(
                {
                    vol.Optional(
                        CONF_USERNAME,
                        description={"suggested_value": entry.data.get(CONF_USERNAME)},
                    ): text_field(),
                    vol.Optional(
                        CONF_PASSWORD,
                        description={"suggested_value": entry.data.get(CONF_PASSWORD)},
                    ): text_field(password=True),
                }
            ),
            errors=errors,
            last_step=True,
        )

    async def async_step_reconfigure(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Reconfigure host, port and client id of an existing hub."""
        errors: dict[str, str] = {}
        self._reconfigure_entry = self._get_reconfigure_entry()
        entry = cast("ConfigEntry[Any]", self._reconfigure_entry)
        if user_input is None:
            # The reconfigure flow can be entered through the shared user step,
            # which hands the payload of the initiation to the first handler.
            # When that payload names a field of this step it is the answer
            # sheet, so the form shows and tests what the user submitted.
            context_data = dict(self.context.get("data") or {})
            if any(
                str(key) in _RECONFIGURE_SHEET
                for key in context_data
                if str(key) not in self._MARKERS
            ):
                user_input = context_data
        if user_input is not None:
            merged = merge_config({**entry.data, **entry.options}, user_input)
            errors = await self._async_test_errors(merged)
            if not errors:
                self._draft = merged
                return self._async_finish(merged)
        return self.async_show_form(
            step_id=STEP_RECONFIGURE,
            data_schema=vol.Schema(
                {
                    vol.Required(
                        CONF_HOST,
                        description={"suggested_value": entry.data.get(CONF_HOST)},
                    ): text_field(),
                    vol.Required(
                        CONF_PORT,
                        description={"suggested_value": entry.data.get(CONF_PORT)},
                    ): cv.positive_int,
                    vol.Optional(
                        CONF_CLIENT_ID,
                        description={"suggested_value": entry.data.get(CONF_CLIENT_ID)},
                    ): text_field(),
                    vol.Optional(
                        CONF_TRANSPORT,
                        description={"suggested_value": entry.data.get(CONF_TRANSPORT)},
                    ): SelectSelector(selector_options(TRANSPORTS)),
                    vol.Optional(
                        CONF_PROTOCOL,
                        description={"suggested_value": entry.data.get(CONF_PROTOCOL)},
                    ): SelectSelector(selector_options(PROTOCOLS)),
                }
            ),
            errors=errors,
            last_step=True,
        )

    # ------------------------------------------------------------------
    # form schemas
    # ------------------------------------------------------------------
    def _suggest(
        self, key: str, user_input: Mapping[str, Any] | None, default: Any = None
    ) -> Any:
        """Return the suggested value for one form field."""
        source: Mapping[str, Any] = user_input or {}
        if source.get(key) is not None:
            return source[key]
        if self._draft.get(key) is not None:
            return self._draft[key]
        return default

    def _async_broker_schema(self, user_input: Mapping[str, Any] | None) -> vol.Schema:
        """Return the schema of the first step of the wizard.

        Every field is optional: an untouched form submits nothing for the value
        it prefilled, and a flow that is started again while this step is open
        has to accept whatever the submission carries (Home Assistant validates
        the data against the schema of the step that is shown).  The handler
        defaults the fields the step always shows, so an answer that leaves one
        out gets the value the form suggested.  The marker and the fields of the
        later steps travel with a submission that is replayed onto this step; the
        handler strips the marker and hands the values to the draft.
        """
        return vol.Schema(
            {
                vol.Optional("step"): cv.string,
                **_carriers(CARRIER_BROKER, MultiMqttConfigFlow._BROKER_SHEET),
                vol.Optional(
                    CONF_NAME,
                    description={
                        "suggested_value": self._suggest(
                            CONF_NAME, user_input, DEFAULT_NAME
                        )
                    },
                ): text_field(),
                vol.Optional(
                    CONF_HOST,
                    description={
                        "suggested_value": self._suggest(CONF_HOST, user_input)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_PORT,
                    description={
                        "suggested_value": self._suggest(
                            CONF_PORT, user_input, DEFAULT_PORT
                        )
                    },
                ): cv.positive_int,
                # 中文：用户名与密码是官方那一屏上就有的两行；客户端标识符、保持活
                # 动、协议、传输与 WebSocket 那几行藏在「高级选项」后面，由它自己的那一
                # 屏收（见 async_step_broker_options）。它们在这一屏仍然是可选的载体行，
                # 好让一份从别屏重放的提交通过 Home Assistant 的校验。
                vol.Optional(
                    CONF_USERNAME,
                    description={
                        "suggested_value": self._suggest(CONF_USERNAME, user_input)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_PASSWORD,
                    description={
                        "suggested_value": self._suggest(CONF_PASSWORD, user_input)
                    },
                ): text_field(password=True),
                vol.Optional(
                    CONF_ADVANCED_OPTIONS,
                    default=bool(
                        self._suggest(CONF_ADVANCED_OPTIONS, user_input, False)
                    ),
                ): bool_field(),
            }
        )

    def _async_tls_schema(self, user_input: Mapping[str, Any] | None) -> vol.Schema:
        """Return the form of the certificate step.

        中文：行、顺序与提示都由 :func:`certificate_rows` 给出，与设置页共用同一段。
        """
        return vol.Schema(
            {
                vol.Optional("step"): cv.string,
                **_carriers(CARRIER_ADDRESS, MultiMqttConfigFlow._TLS_SHEET),
                **certificate_rows(self._draft, suggested=user_input or {}),
            }
        )

    def _async_broker_options_schema(
        self, user_input: Mapping[str, Any] | None
    ) -> vol.Schema:
        """Return the schema of the advanced rows of the broker sheet.

        中文：行的顺序与官方那一屏一致：客户端标识符、保持活动，再加上协议与传输和
        WebSocket 那两行。提示语也全部来自官方。
        """
        return vol.Schema(
            {
                vol.Optional("step"): cv.string,
                **_carriers(*self._BROKER_OPTIONS_SHEET),
                vol.Optional(
                    CONF_CLIENT_ID,
                    description={
                        "suggested_value": self._suggest(CONF_CLIENT_ID, user_input)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_KEEPALIVE,
                    description={
                        "suggested_value": self._suggest(
                            CONF_KEEPALIVE, user_input, DEFAULT_KEEPALIVE
                        )
                    },
                ): cv.positive_int,
                vol.Optional(
                    CONF_PROTOCOL,
                    description={
                        "suggested_value": self._suggest(
                            CONF_PROTOCOL, user_input, DEFAULT_PROTOCOL
                        )
                    },
                ): SelectSelector(selector_options(PROTOCOLS)),
                vol.Optional(
                    CONF_TRANSPORT,
                    description={
                        "suggested_value": self._suggest(
                            CONF_TRANSPORT, user_input, DEFAULT_TRANSPORT
                        )
                    },
                ): SelectSelector(selector_options(TRANSPORTS)),
                vol.Optional(
                    CONF_WS_PATH,
                    description={
                        "suggested_value": self._suggest(
                            CONF_WS_PATH, user_input, DEFAULT_WS_PATH
                        )
                    },
                ): text_field(),
                vol.Optional(
                    CONF_WS_HEADERS,
                    description={
                        "suggested_value": self._suggest(
                            CONF_WS_HEADERS, user_input, DEFAULT_WS_HEADERS
                        )
                    },
                ): text_field(),
            }
        )

    def _async_advanced_schema(
        self, user_input: Mapping[str, Any] | None
    ) -> vol.Schema:
        """Return the birth/will, discovery and reconnect schema."""
        birth = dict(self._draft.get(CONF_BIRTH) or {})
        will = dict(self._draft.get(CONF_WILL) or {})
        return vol.Schema(
            {
                vol.Optional("step"): cv.string,
                **_carriers(CARRIER_ADDRESS),
                vol.Optional(
                    CONF_BIRTH_DISABLE,
                    description={"default": bool(birth.get("disable", False))},
                ): bool_field(),
                vol.Optional(
                    CONF_BIRTH_TOPIC,
                    description={
                        "suggested_value": birth.get("topic", DEFAULT_BIRTH_TOPIC)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_BIRTH_PAYLOAD,
                    description={
                        "suggested_value": birth.get("payload", DEFAULT_BIRTH_PAYLOAD)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_BIRTH_QOS,
                    description={"suggested_value": birth.get("qos", 0)},
                ): cv.positive_int,
                vol.Optional(
                    CONF_BIRTH_RETAIN,
                    description={"default": bool(birth.get("retain", True))},
                ): bool_field(),
                vol.Optional(
                    CONF_BIRTH_DISCONNECT,
                    description={"suggested_value": birth.get("disconnect", "")},
                ): text_field(),
                vol.Optional(
                    CONF_WILL_DISABLE,
                    description={"default": bool(will.get("disable", False))},
                ): bool_field(),
                vol.Optional(
                    CONF_WILL_TOPIC,
                    description={
                        "suggested_value": will.get("topic", DEFAULT_WILL_TOPIC)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_WILL_PAYLOAD,
                    description={
                        "suggested_value": will.get("payload", DEFAULT_WILL_PAYLOAD)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_WILL_QOS,
                    description={"suggested_value": will.get("qos", 0)},
                ): cv.positive_int,
                vol.Optional(
                    CONF_WILL_RETAIN,
                    description={"default": bool(will.get("retain", True))},
                ): bool_field(),
                vol.Optional(
                    CONF_DISCOVERY,
                    description={
                        "default": bool(self._draft.get(CONF_DISCOVERY, True))
                    },
                ): bool_field(),
                vol.Optional(
                    CONF_DISCOVERY_PREFIX,
                    description={
                        "suggested_value": self._suggest(
                            CONF_DISCOVERY_PREFIX, user_input, DEFAULT_DISCOVERY_PREFIX
                        )
                    },
                ): text_field(),
                vol.Optional(
                    CONF_ENTITY_NAMESPACE,
                    description={
                        "suggested_value": self._suggest(
                            CONF_ENTITY_NAMESPACE, user_input
                        )
                    },
                ): text_field(),
                vol.Optional(
                    CONF_KEEPALIVE,
                    description={
                        "suggested_value": self._suggest(
                            CONF_KEEPALIVE, user_input, DEFAULT_KEEPALIVE
                        )
                    },
                ): cv.positive_int,
                vol.Optional(
                    CONF_RECONNECT_BACKOFF_MIN,
                    description={
                        "suggested_value": self._suggest(
                            CONF_RECONNECT_BACKOFF_MIN,
                            user_input,
                            DEFAULT_RECONNECT_BACKOFF_MIN,
                        )
                    },
                ): cv.positive_int,
                vol.Optional(
                    CONF_RECONNECT_BACKOFF_MAX,
                    description={
                        "suggested_value": self._suggest(
                            CONF_RECONNECT_BACKOFF_MAX,
                            user_input,
                            DEFAULT_RECONNECT_BACKOFF_MAX,
                        )
                    },
                ): cv.positive_int,
            }
        )


# The tables the wizard reads, filled in here because they name the sheets,
# which are attributes of the class itself.  The assignment reaches into the class
# on purpose: the sheets cannot be built at the head of the module, because their
# rows name the keys and the selectors this module only finishes further down.
MultiMqttConfigFlow._WIZARD_STEPS = (  # noqa: SLF001
    STEP_BROKER,
    STEP_TLS,
    STEP_ADVANCED,
)
MultiMqttConfigFlow._WIZARD_SHEETS = {  # noqa: SLF001
    STEP_BROKER: MultiMqttConfigFlow._BROKER_SHEET,  # noqa: SLF001
    STEP_TLS: MultiMqttConfigFlow._TLS_SHEET,  # noqa: SLF001
    STEP_ADVANCED: MultiMqttConfigFlow._ADVANCED_SHEET,  # noqa: SLF001
}


# 中文：一个中枢（= 一台 MQTT 服务器）的设置与它承载的实体。
# 入口只有一张表单：先改 Broker 的设置，页面底部的那个下拉框负责实体——
# “添加实体…”进平台选择，“管理实体…”进列表。这样添加集成的向导只问
# 服务器信息，实体的事情全部留到中枢里再做，与官方 MQTT 集成的分工一致。
class MultiMqttOptionsFlow(OptionsFlow):
    """Handle the options of one hub: its settings and the entities it carries.

    The flow opens on the settings of the broker alone, the way the options of
    the official MQTT integration open on their own form: the entities the user
    adds live at the bottom of that form, in one dropdown that lists them and
    offers the answers that add or manage the list.  The entities are stored in the
    options of the hub under the ``entities`` key, in the same shape the YAML
    configuration uses, so a hub driven entirely by the UI and a hub driven
    entirely by YAML are the same thing to the integration.
    """

    def __init__(self, config_entry: ConfigEntry[Any]) -> None:
        """Remember the hub whose options are being edited."""
        self._hub_entry = config_entry

    @property
    def _current(self) -> dict[str, Any]:
        """Return the live config of the hub, options over data."""
        return {**self._hub_entry.data, **self._hub_entry.options}

    # 中文：设置页底部那个与实体有关的下拉框（动作项的名字由翻译目录给出）。
    def _entity_field(self) -> Marker:
        """Return the entity dropdown of the settings form.

        The answers of the field name an action rather than a value (see
        :meth:`MultiMqttOptionsFlow._entity_labels`), and the field stores under
        its own key rather than under an option, so the answer ``none`` -- the
        default of the field -- leaves the stored entities exactly as they are.
        """
        return entity_choice_field(self._entity_labels())

    def _entity_labels(self) -> list[SelectOptionDict]:
        """Return the rows the entity field offers for the hub as it stands.

        The field always opens with the answer that says "no change", so a
        submission that touches none of the entities reads as one that changes
        none.  The rows name an action rather than an entity: the answers that
        add to the list or manage it, because a hub can carry hundreds of
        entities and the answers of the field must stay reachable; the list of
        entities (see :meth:`async_step_entity_list`) is where one of them is
        picked by name.  A hub without entities has nothing to manage, so its
        field offers the answer that adds one.  The labels are translated
        through ``selector``/``entities`` in the strings of the integration, so
        a Chinese UI sees Chinese rows.
        """
        labels: list[SelectOptionDict] = [
            SelectOptionDict(value=ENTITY_NONE, label=ENTITY_NONE),
            SelectOptionDict(value=ENTITY_ADD, label=ENTITY_ADD),
        ]
        if self._blocks():
            labels.append(SelectOptionDict(value=ENTITY_MANAGE, label=ENTITY_MANAGE))
        return labels

    # 中文：中枢设置。TLS、发现、Birth/Will、重连都在这里，实体的增删改由页面
    # 底部的下拉框引到别的步骤。提交里若只带着下拉框的答案，就不去拨 Broker。
    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Show one form covering TLS, discovery, birth, will and reconnect.

        The entities the UI added travel with the submission: the form does not
        show them, and an options write that dropped them would silently empty
        the hub of every entity the user had added.
        """
        errors: dict[str, str] = {}
        current: dict[str, Any] = self._current
        if user_input is not None and user_input.get(CONF_ENTITY_CHOICE) not in (
            None,
            ENTITY_NONE,
        ):
            # The entity field answers an action rather than a value.  Both of
            # its action answers lead to the entities of the hub; the settings
            # travel with the submission and are written first, so the entities
            # the user then sees reflect what was just changed.
            answer = user_input.get(CONF_ENTITY_CHOICE)
            if answer == ENTITY_ADD:
                return await self.async_step_entity_type()
            return await self.async_step_entity_list()
        if user_input is not None:
            # The submission answered the settings, either alone or beside the
            # answer that says "no entity".  The settings are tested and written as
            # a whole; the entity dropdown travels with the sheet without naming an
            # option, so it drops out of the candidate (see :meth:`_candidate`).
            # A submission that answers no setting at all only carries the answer
            # of the entity field, which is not a reason to dial the broker.
            candidate = self._candidate(user_input)
            # A malformed certificate is a defect of the answer itself, so the
            # material the submission names is judged however little else the
            # sheet carries; a stored certificate the submission does not name
            # stays out of the judgement (see :func:`certificate_errors`).
            errors = certificate_errors(candidate, submitted=user_input)
            # Dialling the broker is reserved for a sheet that really answered
            # an option of the hub.  A sheet that names no option carries the
            # answer of the entity field alone, which says nothing about the
            # connection; the birth and the will are options the form shows as
            # flat rows, so they count through those rows rather than through
            # the blocks the rows fold into.
            sheet_keys = (
                frozenset(OPTION_FORM_KEYS) - {CONF_BIRTH, CONF_WILL}
            ) | BIRTH_WILL_FORM_KEYS
            if not errors and any(key in user_input for key in sheet_keys):
                errors = await test_errors(candidate)
            if not errors:
                saved = await self._async_save(user_input)
                return self._settings_result(saved)
            return self._show_hub_settings(user_input, errors)
        return self._show_hub_settings(current, errors)

    # 中文：重新渲染设置表单，用提交的内容预填，用户输入不会因为一次报错而丢失。
    def _show_hub_settings(
        self, current: Mapping[str, Any], errors: Mapping[str, str]
    ) -> ConfigFlowResult:
        """Return the settings form, prefilled with *current* and *errors*.

        The form is re-rendered from the submission that failed its test, so the
        answers the user typed survive the complaint; a fresh form is prefilled
        from the hub as it stands.
        """
        entity_field = self._entity_field()
        return self.async_show_form(
            step_id=STEP_HUB_SETTINGS,
            data_schema=vol.Schema(
                {**options_schema(current), entity_field: entity_field}
            ),
            errors=dict(errors),
            last_step=True,
        )

    def _candidate(self, user_input: Mapping[str, Any]) -> dict[str, Any]:
        """Return the configuration the submission of the settings form describes.

        The entity dropdown travels with every submission of the form without
        naming an option, so its marker drops out first; the birth and will
        answers arrive flat and are folded back into their blocks.  The rest of
        the answer sheet is the set of options the form shows, so what is empty
        empties its option and what is absent keeps the stored value the form
        re-suggested.
        """
        answers = {
            key: value for key, value in user_input.items() if key in OPTION_FORM_KEYS
        }
        # 中文：证书那几行先折成要存的文本再合并：上传框与它旁边的路径行只是把材料带
        # 进来的两副面孔，条目里存的一直是 PEM 文本本身。
        folded, _, _ = certificate_answers(user_input, self._current)
        return apply_options(self._current, {**answers, **folded})

    async def _async_save(self, user_input: Mapping[str, Any]) -> dict[str, Any]:
        """Write the settings the form answered, rebuild the hub, return them.

        The entity dropdown travels with every submission without naming an
        option, so the write takes the candidate the submission describes and
        nothing else.  The entities of the hub are carried over as they are: the
        settings form does not show them, and a form that dropped them would
        silently empty the hub of every entity the user had added.
        """
        answers = {
            key: value for key, value in user_input.items() if key in OPTION_FORM_KEYS
        }
        folded, _, _ = certificate_answers(user_input, self._current)
        answers.update(folded)
        if not answers:
            # The submission answered the entity field and nothing else, so the
            # settings keep their stored shape and only the entities travel.
            options = options_from_config(self._current)
        else:
            options = options_from_config(apply_options(self._current, answers))
        entities = {
            platform: [dict(block) for block in blocks.values()]
            for platform, blocks in self._blocks().items()
            if blocks
        }
        if entities:
            options[CONF_ENTITIES] = entities
        await self._async_write(options)
        return options

    def _settings_result(self, options: Mapping[str, Any]) -> ConfigFlowResult:
        """Return what the wizard answers when it leaves the settings form.

        The form of the hub covers an entry that exists, so the wizard closes
        with the options it has just written; Home Assistant stores them as the
        options of the entry and lets the update listener of the integration
        restart the hub, which is what the settings of a broker call for.
        """
        return self.async_create_entry(title="", data=dict(options))

    # 中文：列出中枢已有的实体，并在这个列表里编辑或删除一个。
    async def async_step_entity_list(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """List the entities of the hub and let the user add, edit or remove one.

        Every stored block is offered by a dropdown whose answers carry the
        identity of the entity; the add answer of the same form leads to the
        platform picker.  A hub without entities shows that answer alone.
        """
        if user_input is not None:
            chosen = str(user_input.get(CONF_ENTITY_CHOICE, ""))
            if chosen == ENTITY_ADD:
                return await self.async_step_entity_type()
            if chosen == ENTITY_MANAGE or self._locate(chosen)[0] is None:
                # The neutral row of the list and a row that names no entity of the
                # hub both say "no entity", which is the settings the list opens from.
                return await self.async_step_init()
            platform, entity_id = self._locate(chosen)
            if platform is None or entity_id is None:
                return self._show_entity_list()
            if user_input.get(CONF_ENTITY_ACTION) == ENTITY_REMOVE:
                return await self._async_remove(platform, entity_id)
            self._edit_platform = platform
            self._edit_id: str | None = entity_id
            # An edit opens with the stored block as the starting point of its
            # form (see :meth:`async_step_entity`); the answers of this sheet
            # must not leak into that form.
            return await self.async_step_entity(None)
        return self._show_entity_list()

    def _show_entity_list(self) -> ConfigFlowResult:
        """Return the form that lists the entities of the hub."""
        options = [
            SelectOptionDict(
                value=entity_id,
                label=platform + ": " + block_summary(platform, block),
            )
            for platform, blocks in sorted(self._blocks().items())
            for entity_id, block in sorted(blocks.items())
        ]
        options.append(SelectOptionDict(value=ENTITY_ADD, label=ENTITY_ADD))
        options.append(SelectOptionDict(value=ENTITY_MANAGE, label=ENTITY_MANAGE))
        field = entity_row_field(
            CONF_ENTITY_CHOICE, options, ENTITY_ADD, SelectSelectorMode.LIST
        )
        schema: dict[Any, Any] = {field: field}
        if len(options) > 2:
            actions = [
                SelectOptionDict(value=ENTITY_EDIT, label=ENTITY_EDIT),
                SelectOptionDict(value=ENTITY_REMOVE, label=ENTITY_REMOVE),
            ]
            action_field = entity_row_field(CONF_ENTITY_ACTION, actions, ENTITY_EDIT)
            schema[action_field] = action_field
        return self.async_show_form(
            step_id=STEP_ENTITY_LIST, data_schema=vol.Schema(schema)
        )

    # 中文：选择新实体的平台。下拉框里的名字来自 options/selector/platforms，
    # 所以中文界面看到的是“传感器”“开关”这样的词，而不是平台的英文键名。
    async def async_step_entity_type(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Pick the platform of the entity to add.

        The picker is a dropdown of the platforms the integration can drive,
        translated through ``selector``/``platforms`` in the strings of the
        integration; a platform added later needs its own row in that catalogue
        (the catalogue guard of the tests suite fails otherwise).  The dropdown
        admits its own rows and nothing else, so an answer that names no platform
        never reaches the handler; a payload that carries no platform at all is
        the one sheet the handler reads for itself.
        """
        platforms = ui_platforms()
        errors: dict[str, str] = {}
        if user_input is not None:
            platform = str(user_input.get(CONF_ENTITY_PLATFORM, ""))
            if platform in platforms:
                self._new_platform = platform
                self._edit_platform = platform
                self._edit_id = None
                return await self.async_step_entity(None)
            errors = {CONF_ENTITY_PLATFORM: "unknown_platform"}
        return self.async_show_form(
            step_id=STEP_ENTITY_TYPE,
            data_schema=vol.Schema(
                {
                    vol.Required(
                        CONF_ENTITY_PLATFORM,
                        description={
                            "selector": SelectSelector(
                                SelectSelectorConfig(
                                    # A plain row answers itself: its label is
                                    # the key the catalogue of the selector
                                    # spells out in the language of the user.
                                    options=list(platforms),
                                    mode=SelectSelectorMode.DROPDOWN,
                                    translation_key="platforms",
                                )
                            )
                        },
                    ): vol.All(cv.string, vol.In(platforms))
                }
            ),
            errors=errors,
        )

    # 中文：一个实体的表单（仿官方 MQTT 的“配置 MQTT 设备详细信息”）：先填设备
    # 身份，再填接线（主题、QoS、消息过期间隔），其余字段藏在进阶开关后面。
    async def async_step_entity(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Show the form of one entity, prefilled when the entity already exists.

        The form is generated from the schema the platform registered (see
        :mod:`.ui_schema`), so the UI offers exactly the keys the platform
        validates; the submission is validated by the same schema again, so a
        wrong answer re-renders the form with the complaint of the platform
        instead of storing a block that could never become an entity.
        """
        platform = getattr(self, "_edit_platform", None)
        if platform is None:
            return await self.async_step_entity_type()
        editing = getattr(self, "_edit_id", None)
        current: Mapping[str, Any] | None = None
        if editing is not None:
            current = self._blocks().get(platform, {}).get(editing)
            if current is None:
                editing = None
        if user_input is not None and current is not None:
            # The sheet of a re-rendered form carries what the user answered plus
            # what the form showed as the suggestions; the answers win, and the
            # fields the sheet dropped keep the value the entity has (see
            # :meth:`.ui_schema.clean_entity_form`).
            user_input = {**current, **user_input}
        if user_input is not None:
            advanced = bool(user_input.get(CONF_ADVANCED_FIELDS))
            block, errors = clean_entity_form(platform, current, user_input)
            if not errors:
                entity_id = editing or uuid4().hex[:16]
                block[CONF_ENTITY_HASH] = entity_id
                block[CONF_UNIQUE_ID] = entity_id
                await self._async_store_block(platform, entity_id, block)
                return self._show_entity_list()
            return self._show_entity_form(platform, user_input, errors, advanced)
        return self._show_entity_form(platform, current, {}, False)

    def _show_entity_form(
        self,
        platform: str,
        values: Mapping[str, Any] | None,
        errors: Mapping[str, str],
        advanced: bool,
    ) -> ConfigFlowResult:
        """Re-render the form of one entity with *values* as the suggestions.

        The suggestions of an existing entity travel with the sheet even when
        the form does not show the field: an entity edited from its first screen
        keeps the tuning it got behind the expander, and the answers of the
        sheet are merged into the stored block rather than replace it (see
        :meth:`.ui_schema.clean_entity_form`).
        """
        return self.async_show_form(
            step_id=STEP_ENTITY,
            data_schema=form_schema(platform, values, advanced=advanced),
            errors=dict(errors),
            last_step=True,
        )

    # ------------------------------------------------------------------
    # the stored entities of the hub
    # ------------------------------------------------------------------
    def _blocks(self) -> dict[str, dict[str, dict[str, Any]]]:
        """Return the stored blocks of the hub, keyed by platform then identity."""
        stored = self._hub_entry.options.get(CONF_ENTITIES) or {}
        blocks: dict[str, dict[str, dict[str, Any]]] = {}
        if not isinstance(stored, Mapping):
            return blocks
        for platform, items in stored.items():
            if not isinstance(items, list):
                continue
            per: dict[str, dict[str, Any]] = {}
            for block in items:
                if not isinstance(block, Mapping):
                    continue
                entity_id = block.get(CONF_ENTITY_HASH)
                if isinstance(entity_id, str) and entity_id:
                    per[entity_id] = dict(block)
            if per:
                blocks[str(platform)] = per
        return blocks

    def _locate(self, entity_id: str) -> tuple[str | None, str | None]:
        """Return the platform and the identity of one entity of the hub."""
        for platform, blocks in self._blocks().items():
            if entity_id in blocks:
                return platform, entity_id
        return None, None

    async def _async_remove(self, platform: str, entity_id: str) -> ConfigFlowResult:
        """Drop one entity from the hub and rebuild the hub without it."""
        blocks = {plat: dict(items) for plat, items in self._blocks().items()}
        blocks.get(platform, {}).pop(entity_id, None)
        await self._async_write_blocks(blocks)
        return self._show_entity_list()

    async def _async_store_block(
        self, platform: str, entity_id: str, block: Mapping[str, Any]
    ) -> None:
        """Add or replace one entity of the hub and rebuild the hub with it."""
        blocks = {plat: dict(items) for plat, items in self._blocks().items()}
        blocks.setdefault(platform, {})[entity_id] = dict(block)
        await self._async_write_blocks(blocks)

    async def _async_write_blocks(
        self, blocks: Mapping[str, Mapping[str, Mapping[str, Any]]]
    ) -> None:
        """Write every block of the hub to its options and rebuild the hub."""
        entities = {
            platform: [dict(block) for block in items.values()]
            for platform, items in blocks.items()
            if items
        }
        options = dict(self._hub_entry.options)
        if entities:
            options[CONF_ENTITIES] = entities
        else:
            options.pop(CONF_ENTITIES, None)
        await self._async_write(options)

    async def _async_write(self, options: Mapping[str, Any]) -> None:
        """Store the options of the hub and let the hub apply them.

        The options of an entry are a frozen mapping, so the whole of them is
        rewritten.  The hub reloads itself afterwards: unlike the settings of the
        broker, the entities of a hub cannot be applied to a live client, because
        creating or dropping an entity means (re)setting up the platform of the
        hub, which is exactly what a reload does.  The reload reaches
        :func:`.yaml._ui_blocks`, which reads the blocks back out of the options
        and hands them to the platform modules.
        """
        self.hass.config_entries.async_update_entry(
            self._hub_entry, options=dict(options)
        )
        self.hass.config_entries.async_schedule_reload(self._hub_entry.entry_id)


async def test_errors(candidate: Mapping[str, Any]) -> dict[str, str]:
    """Return the form errors produced when testing *candidate*."""
    try:
        await _async_test_config(dict(candidate))
    except MqttConnectionError as err:
        return {"base": error_key_for(err)}
    return {}


#: The flat form keys of the two nested blocks, paired with the short key the
#: stored block uses for them (``disable``, ``topic``, ...).
FLAT_BIRTH_WILL_KEYS: tuple[tuple[str, str], ...] = (
    (CONF_BIRTH_DISABLE, "disable"),
    (CONF_BIRTH_TOPIC, "topic"),
    (CONF_BIRTH_PAYLOAD, "payload"),
    (CONF_BIRTH_QOS, "qos"),
    (CONF_BIRTH_RETAIN, "retain"),
    (CONF_BIRTH_DISCONNECT, "disconnect"),
    (CONF_WILL_DISABLE, "disable"),
    (CONF_WILL_TOPIC, "topic"),
    (CONF_WILL_PAYLOAD, "payload"),
    (CONF_WILL_QOS, "qos"),
    (CONF_WILL_RETAIN, "retain"),
)


#: The flat birth/will keys the settings form shows.  The form offers the birth
#: and will of the hub as its own rows and folds them into the nested blocks
#: (see :func:`apply_flat_birth_will`), so the answer sheet of the form carries
#: these keys rather than ``birth`` / ``will`` themselves.
BIRTH_WILL_FORM_KEYS: Final[frozenset[str]] = frozenset(
    flat for flat, _short in FLAT_BIRTH_WILL_KEYS
)


#: The options the settings form may answer, finished here because the flat rows
#: of the birth and will are named below.  The blocks the form shows as flat rows
#: travel under their flat keys rather than as ``birth`` / ``will``, so the write
#: of the form takes the options of the hub and the rows of the two blocks.
#: 中文：设置页可以答的那些键：中枢的开关（出生与遗嘱摊平成两栏的那些行），再加上
#: 证书那一段的表单行。行交回来的答案由 :func:`certificate_answers` 折进材料键，行本
#: 身不进条目；证书材料也不是「不动地址也能改」的开关，它跟着 ``data`` 走。
CERTIFICATE_FORM_KEYS: frozenset[str] = frozenset(FORM_ONLY_KEYS)
OPTION_FORM_KEYS: frozenset[str] = (
    (frozenset(_PROVISIONAL_OPTION_FORM_KEYS) - {CONF_BIRTH, CONF_WILL})
    | BIRTH_WILL_FORM_KEYS
    | CERTIFICATE_FORM_KEYS
)


def _flat_keys(prefix: str) -> tuple[tuple[str, str], ...]:
    """Return the flat/block pairs of the birth or will form fields."""
    return tuple(
        (flat, short)
        for flat, short in FLAT_BIRTH_WILL_KEYS
        if flat.startswith(f"{prefix}_")
    )


def apply_flat_birth_will(
    user_input: Mapping[str, Any], *, current: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """Fold the flat birth/will form fields of *user_input* into nested blocks.

    The wizard and the options form show the prefixed flat keys, the stored
    blocks and the YAML schema use the short keys of one block, so the prefix
    drops while the fields move into their ``birth`` / ``will`` block.

    A submission is the whole answer sheet of the form that carries the fields,
    so a block is replaced instead of merged: an optional field the user emptied
    must not silently keep its old value.  ``current`` supplies the blocks a form
    does not show at all; without it, a submission that names no field of a block
    leaves the block of the draft untouched.
    """
    merged = dict(user_input)
    for prefix, block_key in (("birth", CONF_BIRTH), ("will", CONF_WILL)):
        pairs = _flat_keys(prefix)
        named = [pair for pair in pairs if pair[0] in merged]
        if not named:
            if current is not None and block_key in current:
                merged[block_key] = current[block_key]
            continue
        block: dict[str, Any] = {}
        for flat_key, short_key in pairs:
            value = merged.pop(flat_key, None)
            if value not in (None, ""):
                block[short_key] = value
        merged[block_key] = block
    return merged


# 中文：中枢设置表单的字段表。这里只放 Broker 的连接与公告信息，实体不在其中，
# 所以向导的第一步（_BROKER_SHEET）才能只问服务器相关的几项。
def options_schema(current: Mapping[str, Any]) -> dict[Any, Any]:
    """Return the schema entries of the options form for *current*."""
    birth = dict(current.get(CONF_BIRTH) or {})
    will = dict(current.get(CONF_WILL) or {})
    return {
        vol.Optional(
            CONF_NAME, description={"suggested_value": current.get(CONF_NAME)}
        ): text_field(),
        vol.Optional(
            CONF_USERNAME,
            description={"suggested_value": current.get(CONF_USERNAME)},
        ): text_field(),
        vol.Optional(
            CONF_PASSWORD,
            description={"suggested_value": current.get(CONF_PASSWORD)},
        ): text_field(password=True),
        vol.Optional(
            CONF_KEEPALIVE,
            description={
                "suggested_value": current.get(CONF_KEEPALIVE, DEFAULT_KEEPALIVE)
            },
        ): cv.positive_int,
        vol.Optional(
            CONF_PROTOCOL,
            description={
                "suggested_value": current.get(CONF_PROTOCOL, DEFAULT_PROTOCOL)
            },
        ): SelectSelector(selector_options(PROTOCOLS)),
        vol.Optional(
            CONF_TRANSPORT,
            description={
                "suggested_value": current.get(CONF_TRANSPORT, DEFAULT_TRANSPORT)
            },
        ): SelectSelector(selector_options(TRANSPORTS)),
        vol.Optional(
            CONF_WS_PATH,
            description={"suggested_value": current.get(CONF_WS_PATH)},
        ): text_field(),
        vol.Optional(
            CONF_WS_HEADERS,
            description={"suggested_value": current.get(CONF_WS_HEADERS)},
        ): text_field(),
        # 中文：证书那一段的行与向导那一屏共用一段（见 certificate_rows）：验证方式、
        # 三份材料各一个上传框与一条路径行、客户端证书开关、私钥口令、「忽略代理证书
        # 验证」与最低 TLS 版本。回填从条目里的材料反推，条目里存的仍然只是文本。
        **certificate_rows(current),
        vol.Optional(
            CONF_BIRTH_DISABLE,
            description={"default": bool(birth.get("disable", False))},
        ): bool_field(),
        vol.Optional(
            CONF_BIRTH_TOPIC,
            description={"suggested_value": birth.get("topic", DEFAULT_BIRTH_TOPIC)},
        ): text_field(),
        vol.Optional(
            CONF_BIRTH_PAYLOAD,
            description={
                "suggested_value": birth.get("payload", DEFAULT_BIRTH_PAYLOAD)
            },
        ): text_field(),
        vol.Optional(
            CONF_BIRTH_QOS,
            description={"suggested_value": birth.get("qos", 0)},
        ): cv.positive_int,
        vol.Optional(
            CONF_BIRTH_RETAIN,
            description={"default": bool(birth.get("retain", True))},
        ): bool_field(),
        vol.Optional(
            CONF_BIRTH_DISCONNECT,
            description={"suggested_value": birth.get("disconnect", "")},
        ): text_field(),
        vol.Optional(
            CONF_WILL_DISABLE,
            description={"default": bool(will.get("disable", False))},
        ): bool_field(),
        vol.Optional(
            CONF_WILL_TOPIC,
            description={"suggested_value": will.get("topic", DEFAULT_WILL_TOPIC)},
        ): text_field(),
        vol.Optional(
            CONF_WILL_PAYLOAD,
            description={"suggested_value": will.get("payload", DEFAULT_WILL_PAYLOAD)},
        ): text_field(),
        vol.Optional(
            CONF_WILL_QOS,
            description={"suggested_value": will.get("qos", 0)},
        ): cv.positive_int,
        vol.Optional(
            CONF_WILL_RETAIN,
            description={"default": bool(will.get("retain", True))},
        ): bool_field(),
        vol.Optional(
            CONF_DISCOVERY, default=bool(current.get(CONF_DISCOVERY, True))
        ): bool_field(),
        vol.Optional(
            CONF_DISCOVERY_PREFIX,
            description={
                "suggested_value": current.get(
                    CONF_DISCOVERY_PREFIX, DEFAULT_DISCOVERY_PREFIX
                )
            },
        ): text_field(),
        vol.Optional(
            CONF_ENTITY_NAMESPACE,
            description={"suggested_value": current.get(CONF_ENTITY_NAMESPACE)},
        ): text_field(),
        vol.Optional(
            CONF_RECONNECT_BACKOFF_MIN,
            description={
                "suggested_value": current.get(
                    CONF_RECONNECT_BACKOFF_MIN, DEFAULT_RECONNECT_BACKOFF_MIN
                )
            },
        ): cv.positive_int,
        vol.Optional(
            CONF_RECONNECT_BACKOFF_MAX,
            description={
                "suggested_value": current.get(
                    CONF_RECONNECT_BACKOFF_MAX, DEFAULT_RECONNECT_BACKOFF_MAX
                )
            },
        ): cv.positive_int,
    }


def apply_options(
    current: Mapping[str, Any], user_input: Mapping[str, Any]
) -> dict[str, Any]:
    """Return *current* with the options form answers merged in.

    The birth and will answers arrive as flat keys and are folded back into the
    nested blocks so the stored shape stays identical to the one the config flow
    creates.
    """
    merged = dict(current)
    for key, value in user_input.items():
        merged.pop(key, None)
        # 中文：与向导一样，一行清空就把它带上过的材料一起清空；折出来的文本随后会把
        # 还在用的材料补回来，所以先清后填不会误删。
        for other in CERTIFICATE_TEXT_KEYS.get(str(key), ()):
            merged.pop(other, None)
        if value not in (None, ""):
            merged[key] = value
    return apply_flat_birth_will(merged)


def options_from_config(config: Mapping[str, Any]) -> dict[str, Any]:
    """Return the options part stored for *config*.

    The address, credentials and certificates live in ``data``; everything the
    user can change without touching the address (discovery, namespace,
    birth/will, backoff, name) lives in ``options`` so the reconfigure flow
    cannot lose it.
    """
    return {
        key: value
        for key, value in config.items()
        if key in HUB_OPTION_KEYS and key not in CERTIFICATE_KEYS
    }


def merge_config(
    current: Mapping[str, Any], user_input: Mapping[str, Any]
) -> dict[str, Any]:
    """Return *current* with *user_input* merged the way a form submission works.

    An empty answer clears the stored value, which is how a form empties an
    optional field: reconfiguring a hub must not leave a stale client id or a
    stale birth topic behind.
    """
    merged = dict(current)
    for key, value in user_input.items():
        if value in (None, ""):
            merged.pop(key, None)
        else:
            merged[key] = value
    return {key: value for key, value in merged.items() if value not in (None, "")}


def split_config(
    config: Mapping[str, Any],
    current: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return the ``data`` / ``options`` split of one finished *config*.

    *current* carries the stored ``data`` + ``options`` of an existing entry.  A
    reconfigure submission answers a handful of fields only, so a key the
    submission did not name keeps its stored value and the split of an untouched
    entry stays byte for byte identical.  The options form is the complete answer
    sheet of every option and passes no *current*.

    A key that belongs to neither half of a hub (the platform configuration of an
    entity names topics and templates that are not hub options) is never moved
    into the options of an entry by a reconfigure that merged it in.
    """
    options = options_from_config(config)
    if current is not None:
        for key in options_from_config(current):
            if key not in config:
                options[key] = current[key]
    data = {
        key: value
        for key, value in config.items()
        if key not in options and (current is None or key in current)
    }
    if current is not None:
        data.update(
            {
                key: value
                for key, value in current.items()
                if key not in options and key not in config
            }
        )
    return data, options


async def _async_test_config(config: dict[str, Any]) -> None:
    """Try one broker connection with *config* (used before saving a step).

    The client owns the paho details; building a throwaway instance keeps
    the flow independent of any live hub.  The blocking test runs in the
    default executor because a config flow has no hub (and therefore no
    ``hass`` handle on the client) while it is running.
    """
    client = MqttClient(None, config, hub_id=str(config.get(CONF_CLIENT_ID, "")))
    loop = asyncio.get_running_loop()
    # The method belongs to the class the flow imported, so a test that replaces
    # that name replaces the probe of this flow as well.
    await loop.run_in_executor(None, client.test_connection)


#: 中文：表单上的每一行管着条目里的哪些键：一行被清空，随它存下去的材料也一起作废。
#: 上传框与路径行是同一份材料的两副面孔，所以它们指向同一个键；客户端证书那一段的开
#: 关管着两份材料与口令，CA 那一行不该顺手把客户端证书清掉。
CERTIFICATE_TEXT_KEYS: dict[str, tuple[str, ...]] = {
    CONF_SET_CA_CERT: (CONF_CA_CERT,),
    CONF_CA_CERT_UPLOAD: (CONF_CA_CERT,),
    CONF_CA_CERT_PATH: (CONF_CA_CERT,),
    CONF_SET_CLIENT_CERT: (
        CONF_CLIENT_CERT,
        CONF_CLIENT_KEY,
        CONF_CLIENT_KEY_PASSWORD,
    ),
    CONF_CLIENT_CERT: (CONF_CLIENT_CERT,),
    CONF_CLIENT_CERT_PATH: (CONF_CLIENT_CERT,),
    CONF_CLIENT_KEY: (CONF_CLIENT_KEY,),
    CONF_CLIENT_KEY_PATH: (CONF_CLIENT_KEY,),
    CONF_CLIENT_KEY_PASSWORD: (CONF_CLIENT_KEY_PASSWORD,),
}


def _uploaded_text(value: Any) -> str:
    """Return the certificate text one answer carries, or an empty string.

    中文：一个证书行可能装三样东西：直接粘进来的一段 PEM（YAML 与旧条目就这么写）、
    一个 {"uploaded_file": "..."} 引用（前端刚上传的文件），或者一条文件路径。引用只认
    临时上传目录里的 .tmp 文件，目录外的东西一律当没填，路径穿越不可能；认不出来的答案
    （列表、别的字典）也当没填，不会把一个 dict 当证书存进配置里。
    """
    if value is None:
        return ""
    if isinstance(value, Mapping):
        reference = str(value.get("uploaded_file") or "")
        return _read_upload(reference) if reference else ""
    if isinstance(value, (list, tuple, set)):
        return ""
    text = str(value)
    if not looks_like_path(text):
        return text
    try:
        return certificate_text(text)
    except ValueError:
        # 中文：读不出来的路径原样交回去，让校验环节报「不是证书」而不是瞎猜。
        return text


def _read_upload(reference: str) -> str:
    """Read one uploaded file, refusing anything outside the upload directory."""
    import os
    from tempfile import gettempdir

    root = os.path.realpath(gettempdir())
    candidate = os.path.realpath(os.path.join(root, reference))
    if not candidate.startswith(root + os.sep) or not candidate.endswith(".tmp"):
        return ""
    try:
        with open(candidate, encoding="utf-8") as handle:
            return handle.read()
    except OSError:
        return ""


def _row_material(*values: Any) -> str:
    """Return the first of *values* that carries material, in the order given.

    中文：同一份材料有三副面孔——上传框、它旁边的路径行、条目里真正存文本的键。三处都
    认，先有内容的先用；一份都没有就是「没填」，不是「读不出」。
    """
    for value in values:
        given = _uploaded_text(value)
        if given:
            return given
    return ""


def _material_text(given: str) -> str | None:
    """Return the PEM text *given* stands for, or None when it reads as none.

    中文：一条读不出来的路径与一段不像证书的文本都是「读不出」：宁可当场报错，也不把
    一个不存在的路径当证书存下去，更不要悄悄退回「不验证」。
    """
    try:
        text = certificate_text(given)
    except ValueError:
        return None
    return text if text.strip() else None


def _ca_material_row(user_input: Mapping[str, Any]) -> str:
    """Return the certificate row a rejected CA answer came from.

    中文：同一份材料有三行，哪一行交上来一份读不出的东西就报在哪一行上；三行都是空的
    （只有下拉框答了「自定义」）才报回下拉框，那才是用户做这个决定的那一行。折叠时把
    这个行名一并交出去（见 :func:`certificate_answers` 的第三个返回值），结构校验（
    OpenSSL 说这不是证书）用同一个行名报错，用户看到的红字始终落在自己刚填过的那一格。
    """
    for row in (CONF_CA_CERT_PATH, CONF_CA_CERT_UPLOAD, CONF_CA_CERT):
        if _raw_text(user_input.get(row)):
            return str(row)
    return CONF_SET_CA_CERT


def _raw_text(value: Any) -> str:
    """Return the text one answer carries without reading a file (see _uploaded_text)."""
    if value is None or isinstance(value, (list, tuple, set)):
        return ""
    if isinstance(value, Mapping):
        return str(value.get("uploaded_file") or "")
    return str(value)


def certificate_answers(
    user_input: Mapping[str, Any],
    draft: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, str], str]:
    """Fold the certificate rows of one submission into stored PEM text.

    中文：每份材料都可以从三行里的任意一行带进来——上传框、它旁边的路径行、以及条目里
    真正存文本的那个键（YAML 与旧条目直接往里写一段 PEM 或一条路径）——三者折成
    ``ca_cert`` / ``client_cert`` / ``client_key`` 三个文本键，口令另存一键。条目里存的
    就是文本，运行时不必再回磁盘。

    只有表单真的问到的行才会改写条目：答案里没有 ``set_ca_cert``，就替用户把它设成
    ``off``，等于悄悄清掉一份现成的 CA（重新认证、重新配置、一次只答半屏的提交都会撞上
    这一条）。同理，客户端证书的开关没答，那两份材料和口令就原样不动。

    返回 ``(要存的答案, 表单错误, CA 材料所在的行)``：错误按出错那一行的名字报（选了
    自定义却没给文件、证书与私钥只给一半、文件读不出），一次报全，用户不必来回猜。第
    三个值告诉调用方那一份 CA 是从哪一行交上来的，好让结构校验报在同一个地方。
    """
    answers: dict[str, Any] = {}
    errors: dict[str, str] = {}
    ca_row = _ca_material_row(user_input)
    given = _row_material(
        user_input.get(CONF_CA_CERT_UPLOAD),
        user_input.get(CONF_CA_CERT_PATH),
        user_input.get(CONF_CA_CERT),
    )
    if CONF_SET_CA_CERT in user_input:
        mode = str(user_input.get(CONF_SET_CA_CERT) or CA_CERT_OFF)
        if mode == CA_CERT_OFF:
            # 中文：退回「关闭」就是真的不要 CA 了：清掉，别让旧的一份继续躺在条目里。
            ca_row = CONF_SET_CA_CERT
            answers[CONF_CA_CERT] = ""
        elif mode == CA_CERT_AUTO:
            ca_row = CONF_SET_CA_CERT
            answers[CONF_CA_CERT] = CA_CERT_AUTO
        elif not given:
            errors[CONF_CA_CERT_PATH] = "missing_ca_certificate"
        else:
            text = _material_text(given)
            if text is None:
                # 中文：读不出的那份材料报在它自己那一行上：路径行里那条不存在的路径
                # 报在路径行，上传框或粘贴进来的一段不像证书的东西报在它自己的行上，
                # 三行都没有（下拉框单独答了「自定义」）才报回下拉框。
                errors[ca_row] = "unreadable_certificate_file"
            else:
                answers[CONF_CA_CERT] = text
    elif given:
        # 中文：没答下拉框却给了材料：照材料办（一段 PEM 或一条路径都算「自定义」）。
        text = _material_text(given)
        if text is None:
            errors[CONF_CA_CERT_PATH] = "unreadable_certificate_file"
        else:
            answers[CONF_CA_CERT] = text
    if CONF_SET_CLIENT_CERT in user_input:
        # 中文：证书与私钥是一对，两半各由上传框、路径行或条目里的键带进来；只给一半
        # 就报缺的那一半，不会被另一半蒙混过去。
        for label, partner in (
            (CONF_CLIENT_CERT, CONF_CLIENT_KEY),
            (CONF_CLIENT_KEY, CONF_CLIENT_CERT),
        ):
            own = _row_material(
                user_input.get(label), user_input.get(CERTIFICATE_PATH_ROWS[label])
            )
            partner_own = _row_material(
                user_input.get(partner),
                user_input.get(CERTIFICATE_PATH_ROWS[partner]),
            )
            # 中文：另一半可以来自本屏（上传框、路径行，或者条目里那个同名键原样带回来），
            # 也可以本来就存在草稿里。三处都认，否则一个只改了口令的人会被一句「证书没给」
            # 挡回去，而他自己那条现成的证书就躺在条目里。
            partner_stored = partner_own or (draft or {}).get(partner)
            if not own:
                # 中文：本屏这一半空着。另一半也空着（草稿里没有）就是整段没用：本屏答了
                # 这一行，条目里那份旧的跟着清掉。另一半还在就是只缺这一半：那一半留在原地
                # （报错时不能连它一起消失，否则红字旁边是一张空格外），只缺私钥而证书是条
                # 目里那份现成的除外——这一对本来没被动过，后面的结构校验会去判它能不能用。
                if not partner_stored:
                    if label in user_input:
                        answers[label] = ""
                    continue
                answers[label] = partner_stored
                if label == CONF_CLIENT_CERT or partner_own:
                    errors[label] = "missing_client_certificate"
            else:
                text = _material_text(own)
                if text is None:
                    errors[label] = "unreadable_certificate_file"
                else:
                    answers[label] = text
        password = str(user_input.get(CONF_CLIENT_KEY_PASSWORD) or "")
        if password or CONF_CLIENT_KEY_PASSWORD in user_input:
            # 中文：口令清空了就是清空，不让条目里旧的口令继续顶着新私钥。
            answers[CONF_CLIENT_KEY_PASSWORD] = password
    return answers, errors, ca_row


#: 中文：两份客户端材料的行名与条目里存文本的键同名，它们那条「写文件路径」的行只能
#: 另起名字；这张表把两行连到同一个键上。
CERTIFICATE_PATH_ROWS: dict[str, str] = {
    CONF_CLIENT_CERT: CONF_CLIENT_CERT_PATH,
    CONF_CLIENT_KEY: CONF_CLIENT_KEY_PATH,
}


def _ca_mode_of(value: Any) -> str:
    """Return the answer of the validation dropdown that shows *value*.

    中文：条目里只存材料，不存「用哪种验证」这个问题：空是「关闭」，auto 是「自动」，
    一段 PEM 或一条路径就是「自定义」。重新渲染时这样反推，用户上一次选的那一项就还在
    原地。
    """
    text = str(value or "")
    if not text:
        return CA_CERT_OFF
    if text == CA_CERT_AUTO:
        return CA_CERT_AUTO
    return CA_CERT_CUSTOM


def _path_of(value: Any) -> str:
    """Return the file-path answer that shows *value*, when it names a path.

    中文：粘贴或上传进来的文本不回填到路径框（那会把一整段 PEM 塞进行里），只有条目里
    真存了一条路径才回填：YAML 写 ca_cert: /ssl/mqtt/ca.crt 的中枢在界面上仍然看得见那
    一条路径。
    """
    text = str(value or "")
    return text if looks_like_path(text) else ""


def certificate_rows(
    current: Mapping[str, Any],
    *,
    suggested: Mapping[str, Any] | None = None,
) -> dict[Any, Any]:
    """Return the certificate rows one form shows, prefilled from *current*.

    中文：向导的证书屏与设置页共用这一段，两边的行、顺序、提示与回填从此一致，不会再各
    画一张脸。每份材料两行：一个上传框和一条文件路径行；路径行同时接受直接粘进来的一段
    PEM（YAML 与旧条目就是这么写的），所以校验器认字符串与 {"uploaded_file": ...} 两种
    答案，其余都拒——只认文件的选择器会让条目里那份现成的证书变成「多余的一行」，整张
    表单被 voluptuous 直接拒掉，用户连错误说明都看不到。suggested 是刚交上来的那份答案：
    报错重新渲染时它排在条目里的值之前，用户刚打的那一行不会被换掉。
    """
    live = {**current, **(suggested or {})}
    ca = str(live.get(CONF_CA_CERT) or "")
    cert = str(live.get(CONF_CLIENT_CERT) or "")
    key = str(live.get(CONF_CLIENT_KEY) or "")

    def accepts_certificate(value: Any) -> Any:
        """Accept an upload reference or pasted text, and nothing else.

        中文：每份材料有两行，两行都收这两种答案：前端刚上传的文件（一个
        ``{"uploaded_file": "..."}`` 引用）与直接粘进来的一段 PEM 或一条文件路径（YAML
        与旧条目就是这么写的）。校验器只挡住真正的怪答案（列表、别的字典），免得一个
        ``dict`` 被当成证书存进配置；怎么折成文本、哪一行缺了什么，都交给
        :func:`certificate_answers` 去判、去报在正确的行上。
        """
        if value is None or isinstance(value, (str, Mapping)):
            return value
        raise vol.Invalid("a certificate is text or an uploaded file")

    rows: dict[Any, Any] = {
        vol.Optional(
            CONF_SET_CA_CERT, description={"suggested_value": _ca_mode_of(ca)}
        ): SelectSelector(selector_options(CA_CERT_MODES)),
    }
    # 中文：三份材料各一个键（CA 那一行用官方的行名 ``certificate``，存起来叫
    # ``ca_cert``；两份客户端材料的行名与条目里的键同名）。每个键旁边再配一条路径行：
    # 那是同一个答案的另一种写法——官方表单里「或将您的文件拖放到此处」下面就是
    # 这么排的——两条行折进同一个键，先答的那条为准。
    for row, path_row, material in (
        (CONF_CA_CERT_UPLOAD, CONF_CA_CERT_PATH, ca),
        (CONF_CLIENT_CERT, CONF_CLIENT_CERT_PATH, cert),
        (CONF_CLIENT_KEY, CONF_CLIENT_KEY_PATH, key),
    ):
        for key_row in (row, path_row):
            rows[
                vol.Optional(
                    key_row, description={"suggested_value": _path_of(material)}
                )
            ] = accepts_certificate
    rows[
        vol.Optional(CONF_SET_CLIENT_CERT, description={"default": bool(cert or key)})
    ] = bool_field()
    rows[
        vol.Optional(
            CONF_CLIENT_KEY_PASSWORD,
            description={"suggested_value": live.get(CONF_CLIENT_KEY_PASSWORD)},
        )
    ] = text_field(password=True)
    rows[
        vol.Optional(
            CONF_TLS_INSECURE, default=bool(live.get(CONF_TLS_INSECURE, False))
        )
    ] = bool_field()
    rows[
        vol.Optional(
            CONF_TLS_VERSION,
            description={
                "suggested_value": live.get(CONF_TLS_VERSION, TLS_VERSIONS[0])
            },
        )
    ] = SelectSelector(selector_options(TLS_VERSIONS))
    return rows


def _is_material(value: Any) -> bool:
    """Return True when *value* is a piece of certificate material to judge.

    中文：CA 那一行允许三个答案：空（不验证）、``off``（同样不验证）、``auto``（用系
    统根证书）。后两个不是要拿去给 OpenSSL 验的证书，结构校验必须把它们放过去，否则
    选「自动」的人会被一句「证书无效」挡回去。
    """
    return bool(value) and not is_certificate_marker(str(value))


def certificate_errors(
    config: Mapping[str, Any], *, submitted: Mapping[str, Any] | None = None
) -> dict[str, str]:
    """Return field errors for malformed certificates in *config*.

    Only the material *submitted* by the step that is being answered is validated:
    the wizard has a dedicated TLS step, and the options form shows the certificate
    fields on every submission.  A stored certificate that the submission does not
    name is therefore not judged by a step that never showed it; without
    *submitted* the whole *config* is judged, which is what the options form and
    the last step of the wizard (whose schema carries no certificates) want.
    """
    source: Mapping[str, Any] = config if submitted is None else submitted
    errors: dict[str, str] = {}
    ca = source.get(CONF_CA_CERT)
    if _is_material(ca):
        try:
            validate_ca_certificate(str(ca))
        except (ValueError, HomeAssistantError):
            errors[CONF_SET_CA_CERT] = "invalid_ca_certificate"
    cert, key = source.get(CONF_CLIENT_CERT), source.get(CONF_CLIENT_KEY)
    if bool(cert) != bool(key):
        errors[CONF_CLIENT_CERT if not cert else CONF_CLIENT_KEY] = (
            "client_certificate_pair_required"
        )
    elif cert and key:
        try:
            validate_client_certificate_pair(str(cert), str(key))
        except (ValueError, HomeAssistantError):
            errors[CONF_CLIENT_CERT] = "invalid_client_certificate"
    return errors


async def async_get_options_flow(
    config_entry: ConfigEntry[Any],
) -> MultiMqttOptionsFlow:
    """Return the options flow handler of *config_entry*."""
    return MultiMqttOptionsFlow(config_entry)
