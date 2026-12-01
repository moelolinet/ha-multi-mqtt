"""Config flow, options flow, re-authentication and re-configuration.

The flow tests the broker connection before a step is accepted, so a typo in
the host, a wrong password or a broken certificate is reported in the UI
instead of producing an entry that silently never connects.
"""

from __future__ import annotations

import asyncio
from collections.abc import Collection, Mapping
from typing import Any, ClassVar, cast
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
    SelectSelector,
    SelectSelectorConfig,
    SelectSelectorMode,
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)

from .certs import validate_ca_certificate, validate_client_certificate_pair
from .client import (
    MqttClient,
    MqttConnectionError,
    MqttCredentialsError,
    MqttDependencyError,
    MqttTimeoutError,
    MqttTLSLError,
)
from .const import (
    CONF_BIRTH,
    CONF_BIRTH_DISABLE,
    CONF_BIRTH_DISCONNECT,
    CONF_BIRTH_PAYLOAD,
    CONF_BIRTH_QOS,
    CONF_BIRTH_RETAIN,
    CONF_BIRTH_TOPIC,
    CONF_CA_CERT,
    CONF_CLIENT_CERT,
    CONF_CLIENT_ID,
    CONF_CLIENT_KEY,
    CONF_DISCOVERY,
    CONF_DISCOVERY_PREFIX,
    CONF_ENTITY_NAMESPACE,
    CONF_HOST,
    CONF_KEEPALIVE,
    CONF_NAME,
    CONF_PASSWORD,
    CONF_PORT,
    CONF_PROTOCOL,
    CONF_RECONNECT_BACKOFF_MAX,
    CONF_RECONNECT_BACKOFF_MIN,
    CONF_TLS_INSECURE,
    CONF_TLS_VERSION,
    CONF_TRANSPORT,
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
    DOMAIN,
    PROTOCOLS,
    TLS_VERSIONS,
    TRANSPORTS,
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
    }
)

STEP_BROKER = "broker"
STEP_CREDENTIALS = "credentials"
STEP_TLS = "tls"
STEP_ADVANCED = "advanced"
STEP_REAUTH_CONFIRM = "reauth_confirm"
STEP_RECONFIGURE = "reconfigure"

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
    "auth": STEP_CREDENTIALS,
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
    }


def _carriers(*owned: str) -> dict[Any, Any]:
    """Return the wizard fields that the step not showing *owned* tolerates."""
    return {
        key: selector
        for key, selector in _all_sheet_fields().items()
        if str(key) not in owned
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
            CONF_TRANSPORT,
            CONF_PROTOCOL,
            CONF_WS_PATH,
            CONF_WS_HEADERS,
        }
    )

    #: The fields of the step that collects the credentials.
    _CREDENTIALS_SHEET: ClassVar[frozenset[str]] = frozenset(
        {CONF_USERNAME, CONF_PASSWORD, CONF_CLIENT_ID}
    )

    #: The fields of the TLS step.
    _TLS_SHEET: ClassVar[frozenset[str]] = frozenset(
        {
            CONF_CA_CERT,
            CONF_CLIENT_CERT,
            CONF_CLIENT_KEY,
            CONF_TLS_INSECURE,
            CONF_TLS_VERSION,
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
            CONF_KEEPALIVE,
            CONF_RECONNECT_BACKOFF_MIN,
            CONF_RECONNECT_BACKOFF_MAX,
        }
    )

    #: The markers a submission can carry.  ``step`` names the form the answers
    #: came from, ``_complete`` declares which optional fields that form showed.
    #: Neither is a configuration value, and a draft that carried the marker of
    #: the first step would make every later sheet look like a fresh one.
    _MARKERS: ClassVar[frozenset[str]] = frozenset({"step", "_complete"})

    #: The steps of the wizard, in the order the user walks through them, and
    #: the fields the form of each step shows.  The wizard assigns one owner per
    #: field, so those fields are what says which sheet a submission answers;
    #: ``_wizards_step_of`` reads the mapping, which is filled in below the class
    #: because the sheets it names are class attributes themselves.
    _WIZARD_STEPS: ClassVar[tuple[str, ...]]
    _WIZARD_SHEETS: ClassVar[Mapping[str, frozenset[str]]]

    @classmethod
    def _wizards_step_of(cls, key: str) -> str | None:
        """Return the step whose form collects *key*, if the wizard has one."""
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

    @classmethod
    def _own_keys(
        cls, user_input: Mapping[str, Any], sheet: Collection[str]
    ) -> set[str]:
        """Return the keys of *user_input* that the step *sheet* owns."""
        return {
            str(key)
            for key in user_input
            if str(key) in sheet or str(key) in cls._MARKERS
        }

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
        return {
            str(key): value
            for key, value in user_input.items()
            if str(key) in sheet or str(key) in cls._MARKERS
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
        """
        if not user_input:
            return None
        owner: str | None = None
        for key in user_input:
            if str(key) in cls._MARKERS:
                continue
            step = cls._wizards_step_of(str(key))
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

    def _draft_after(self, user_input: Mapping[str, Any] | None) -> dict[str, Any]:
        """Return the draft as it would look after *user_input* was accepted.

        The wizard never drops what the user has already answered: a form shows
        the values the draft holds and a submission names the fields of its own
        step, so the answers of the steps the user has passed survive the walk to
        the end.  An empty answer clears its own field, which is how a form
        empties an optional value that it came back prefilled with.
        """
        merged = dict(self._draft)
        for key, value in self._strip_markers(user_input or {}).items():
            if value in (None, ""):
                merged.pop(key, None)
            else:
                merged[key] = value
        # The nested birth/will blocks live beside the flat keys of the sheet
        # that created them, so the block follows those keys whenever they are
        # part of a submission and an emptied field does not hide in a stale one.
        merged = apply_flat_birth_will(merged)
        merged.setdefault(CONF_CLIENT_ID, new_client_id())
        return merged

    def _merge(self, user_input: Mapping[str, Any] | None) -> None:
        """Store *user_input* in the draft, dropping empty optional fields."""
        self._draft = self._draft_after(user_input)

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
        answers = self._answers_of(user_input, sheet)
        if answers is not None:
            self._merge(answers)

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
            STEP_CREDENTIALS: self._async_credentials_schema,
            STEP_TLS: self._async_tls_schema,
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
        """Ask for host and port (the first step of the wizard)."""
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
            self._merge(self._answers_of(answers, self._BROKER_SHEET))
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
            answers, self._BROKER_SHEET, STEP_CREDENTIALS, STEP_BROKER
        )

    async def _async_show_step(
        self, step_id: str, user_input: dict[str, Any]
    ) -> ConfigFlowResult:
        """Hand *user_input* to the handler of the step *step_id*."""
        handlers = {
            STEP_BROKER: self.async_step_user,
            STEP_CREDENTIALS: self.async_step_credentials,
            STEP_TLS: self.async_step_tls,
            STEP_ADVANCED: self.async_step_advanced,
        }
        return await handlers[step_id](user_input)

    async def _async_continue_after_broker(self) -> ConfigFlowResult:
        """Move past the address without asking for it again."""
        return await self.async_step_credentials()

    async def async_step_credentials(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Ask for the username, password and client id."""
        return await self._async_finish_current_sheet(
            user_input, self._CREDENTIALS_SHEET, STEP_TLS, STEP_CREDENTIALS
        )

    async def async_step_tls(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Ask for the TLS options and certificates."""
        if user_input is not None:
            errors = certificate_errors(
                {**self._draft, **self._strip_markers(user_input)},
                submitted=user_input,
            )
            if errors:
                # A broken certificate is reported on the sheet that collected
                # it; the broker cannot tell a malformed PEM from an unreachable
                # address, so the user does not have to hunt for the cause.
                return self._async_report_sheet(
                    self._async_error_step(self._TLS_SHEET, user_input, STEP_TLS),
                    errors,
                )
        return await self._async_finish_current_sheet(
            user_input, self._TLS_SHEET, STEP_ADVANCED, STEP_TLS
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
                apply_flat_birth_will(
                    # The sheet of this step owns at least one field, so the
                    # answer of a submission is never ``None`` here.
                    dict(self._answers_of(user_input, self._ADVANCED_SHEET) or {})
                )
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
                **_carriers(*MultiMqttConfigFlow._BROKER_SHEET),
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
                vol.Optional(
                    CONF_TRANSPORT,
                    description={
                        "suggested_value": self._suggest(
                            CONF_TRANSPORT, user_input, DEFAULT_TRANSPORT
                        )
                    },
                ): SelectSelector(selector_options(TRANSPORTS)),
                vol.Optional(
                    CONF_PROTOCOL,
                    description={
                        "suggested_value": self._suggest(
                            CONF_PROTOCOL, user_input, DEFAULT_PROTOCOL
                        )
                    },
                ): SelectSelector(selector_options(PROTOCOLS)),
                vol.Optional(
                    CONF_WS_PATH,
                    description={
                        "suggested_value": self._suggest(CONF_WS_PATH, user_input)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_WS_HEADERS,
                    description={
                        "suggested_value": self._suggest(CONF_WS_HEADERS, user_input)
                    },
                ): text_field(),
            }
        )

    def _async_credentials_schema(
        self, user_input: Mapping[str, Any] | None
    ) -> vol.Schema:
        """Return the username/password/client id schema."""
        return vol.Schema(
            {
                vol.Optional("step"): cv.string,
                **_carriers(*self._CREDENTIALS_SHEET),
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
                    CONF_CLIENT_ID,
                    description={
                        "suggested_value": self._suggest(CONF_CLIENT_ID, user_input)
                    },
                ): text_field(),
            }
        )

    def _async_tls_schema(self, user_input: Mapping[str, Any] | None) -> vol.Schema:
        """Return the TLS schema."""
        return vol.Schema(
            {
                vol.Optional("step"): cv.string,
                **_carriers(*self._TLS_SHEET),
                vol.Optional(
                    CONF_CA_CERT,
                    description={
                        "suggested_value": self._suggest(CONF_CA_CERT, user_input)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_CLIENT_CERT,
                    description={
                        "suggested_value": self._suggest(CONF_CLIENT_CERT, user_input)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_CLIENT_KEY,
                    description={
                        "suggested_value": self._suggest(CONF_CLIENT_KEY, user_input)
                    },
                ): text_field(),
                vol.Optional(
                    CONF_TLS_INSECURE,
                    description={
                        "default": bool(
                            self._suggest(CONF_TLS_INSECURE, user_input, False)
                        )
                    },
                ): bool_field(),
                vol.Optional(
                    CONF_TLS_VERSION,
                    description={
                        "suggested_value": self._suggest(
                            CONF_TLS_VERSION, user_input, TLS_VERSIONS[0]
                        )
                    },
                ): SelectSelector(selector_options(TLS_VERSIONS)),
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
                **_carriers(*self._ADVANCED_SHEET),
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
# which are attributes of the class itself.
MultiMqttConfigFlow._WIZARD_STEPS = (  # noqa: SLF001
    STEP_BROKER,
    STEP_CREDENTIALS,
    STEP_TLS,
    STEP_ADVANCED,
)
MultiMqttConfigFlow._WIZARD_SHEETS = {  # noqa: SLF001
    STEP_BROKER: MultiMqttConfigFlow._BROKER_SHEET,  # noqa: SLF001
    STEP_CREDENTIALS: MultiMqttConfigFlow._CREDENTIALS_SHEET,  # noqa: SLF001
    STEP_TLS: MultiMqttConfigFlow._TLS_SHEET,  # noqa: SLF001
    STEP_ADVANCED: MultiMqttConfigFlow._ADVANCED_SHEET,  # noqa: SLF001
}


class MultiMqttOptionsFlow(OptionsFlow):
    """Handle the options of one hub (everything but the address itself)."""

    def __init__(self, config_entry: ConfigEntry[Any]) -> None:
        """Remember the hub whose options are being edited."""
        self._hub_entry = config_entry

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Show one form covering credentials, TLS, discovery, birth and will."""
        errors: dict[str, str] = {}
        current: dict[str, Any] = {
            **self._hub_entry.data,
            **self._hub_entry.options,
        }
        if user_input is not None:
            candidate = apply_options(current, user_input)
            errors = certificate_errors(candidate)
            if not errors:
                errors = await test_errors(candidate)
            if not errors:
                return self.async_create_entry(
                    title="", data=options_from_config(candidate)
                )
        return self.async_show_form(
            step_id="init",
            data_schema=vol.Schema(options_schema(current)),
            errors=errors,
            last_step=True,
        )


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
        vol.Optional(
            CONF_CA_CERT, description={"suggested_value": current.get(CONF_CA_CERT)}
        ): text_field(),
        vol.Optional(
            CONF_CLIENT_CERT,
            description={"suggested_value": current.get(CONF_CLIENT_CERT)},
        ): text_field(),
        vol.Optional(
            CONF_CLIENT_KEY,
            description={"suggested_value": current.get(CONF_CLIENT_KEY)},
        ): text_field(),
        vol.Optional(
            CONF_TLS_INSECURE, default=bool(current.get(CONF_TLS_INSECURE, False))
        ): bool_field(),
        vol.Optional(
            CONF_TLS_VERSION,
            description={
                "suggested_value": current.get(CONF_TLS_VERSION, TLS_VERSIONS[0])
            },
        ): SelectSelector(selector_options(TLS_VERSIONS)),
        vol.Optional(
            CONF_BIRTH_DISABLE, default=bool(birth.get(CONF_BIRTH_DISABLE, False))
        ): bool_field(),
        vol.Optional(
            CONF_BIRTH_TOPIC,
            description={
                "suggested_value": birth.get(CONF_BIRTH_TOPIC, DEFAULT_BIRTH_TOPIC)
            },
        ): text_field(),
        vol.Optional(
            CONF_BIRTH_PAYLOAD,
            description={
                "suggested_value": birth.get(CONF_BIRTH_PAYLOAD, DEFAULT_BIRTH_PAYLOAD)
            },
        ): text_field(),
        vol.Optional(
            CONF_WILL_DISABLE, default=bool(will.get(CONF_WILL_DISABLE, False))
        ): bool_field(),
        vol.Optional(
            CONF_WILL_TOPIC,
            description={
                "suggested_value": will.get(CONF_WILL_TOPIC, DEFAULT_WILL_TOPIC)
            },
        ): text_field(),
        vol.Optional(
            CONF_WILL_PAYLOAD,
            description={
                "suggested_value": will.get(CONF_WILL_PAYLOAD, DEFAULT_WILL_PAYLOAD)
            },
        ): text_field(),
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
        if value in (None, ""):
            merged.pop(key, None)
        else:
            merged[key] = value
    return apply_flat_birth_will(merged)


def options_from_config(config: Mapping[str, Any]) -> dict[str, Any]:
    """Return the options part stored for *config*.

    The address, credentials and certificates live in ``data``; everything the
    user can change without touching the address (discovery, namespace,
    birth/will, backoff, name) lives in ``options`` so the reconfigure flow
    cannot lose it.
    """
    return {key: value for key, value in config.items() if key in HUB_OPTION_KEYS}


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
    await loop.run_in_executor(None, client._blocking_test_connection)  # noqa: SLF001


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
    if ca:
        try:
            validate_ca_certificate(str(ca))
        except (ValueError, HomeAssistantError):
            errors[CONF_CA_CERT] = "invalid_ca_certificate"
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
