# multi_mqtt internal architecture contract

This file is the **interface contract** between the modules of the custom
integration `custom_components/multi_mqtt`. It is an internal design document;
it is published in the repository and must not contain any private host paths,
addresses or credentials.

The integration connects Home Assistant to any number of MQTT brokers. One
config entry == one broker connection == one **hub**. Nothing is imported from
`homeassistant.components.mqtt`; the connection layer is built directly on
`paho-mqtt` 2.2.0.

## 1. Module map

| module | responsibility |
| --- | --- |
| `const.py` | domain, platform list, all config keys, defaults, signal names |
| `config_schema.py` | shared voluptuous building blocks (availability, device info, origin, base/entity-common schema) |
| `util.py` | topic matching/validation, template helpers, JSON helpers |
| `abbreviations.py` | discovery abbreviation table (static data, no HA import) |
| `certs.py` | write PEM text to 0600 temp files, remove on close |
| `properties.py` | dict <-> `paho.mqtt.client.Properties` conversion (MQTT 5) |
| `client.py` | `MqttClient`: one paho connection, TLS, birth/will, backoff reconnect, subscription merge, thread-safe dispatch |
| `hub.py` | `MultiMqttHub`: per-entry runtime object (client + discovery + listeners + status) |
| `entity.py` | shared entity machinery: `MessageData`, value/command templates, availability mixin, `MultiMqttEntity` base, common config helpers, `namespaced_unique_id`, `discovery_service_existing_entities` |
| `discovery.py` | per-hub discovery engine (config/avail topics, `components` payloads, abbreviation expansion, in-place updates, removal) |
| `<platform>.py` | one file per entity platform (26 entity platforms + `device_automation`/`device_trigger`/`tag`) |
| `device_trigger.py`, `tag.py` | device automation triggers and tag scanner |
| `services.py`, `services.yaml` | `publish`, `dump`, `reload` |
| `yaml.py` | `multi_mqtt:` YAML config -> entities |
| `websocket_api.py` | `multi_mqtt/subscribe` + `multi_mqtt/hubs` debug API |
| `diagnostics.py` | redacted diagnostics |
| `config_flow.py` | UI add/edit/reauth/reconfigure: the broker wizard, the options sheets and the entity screens |
| `ui_schema.py` | the entity forms of those screens: which platform fields the UI offers, which selector renders each one, and how a submission folds back into the platform schema |
| `__init__.py` | entry setup, platform forwarding, services, HA-stop hook |

## 2. Runtime object

`entry.runtime_data` holds a `MultiMqttHub`. Helpers:

```python
hub = get_hub(hass, entry)  # raises MqttUnavailableError when not set up
```

`MultiMqttHub` public surface (already implemented in `hub.py`):

```python
hub.hub_id: str                     # == config entry id
hub.name: str                       # display name
hub.config: dict[str, Any]          # merged data + options
hub.connected: bool
hub.status: HubStatus               # .connected/.error/.error_code/.connect_count/...
hub.status_data: dict[str, Any]     # JSON-friendly, used by diagnostics
hub.client: MqttClient
hub.discovery: MultiMqttDiscovery | None
hub.discovery_enabled: bool
hub.discovery_prefix: str
hub.entity_namespace: str | None    # optional entity name prefix (from options)

await hub.async_publish(topic, payload=None, qos=0, retain=False,
                        encoding="utf-8", properties=None) -> None
await hub.async_subscribe(topic, callback, qos=0, options=None) -> Callable[[], None]
hub.add_status_listener(cb) -> Callable[[], None]     # cb() on every status change
await hub.async_update_config(config)                 # options applied, reconnects
await hub.async_cleanup()                             # full teardown (unload)
await hub.async_shutdown()                            # HA stop: offline birth + disconnect
```

`async_subscribe` callback signature (must stay synchronous and cheap):

```python
def cb(topic: str, payload: bytes | None, qos: int, retain: bool) -> None
```

`MqttClient` raises `MqttUnavailableError` (subclass of `MqttError`) when the hub
is not connected; `MqttPublishError` / `MqttSubscribeError` for protocol level
errors; `MqttConnectionError` subclasses (`MqttCredentialsError`,
`MqttTLSLError`, `MqttTimeoutError`, `MqttConnectionRefusedError`, each with an
`error_code: str`) for connection failures.

## 3. Entity config keys

`config_schema.py` re-exports/defines every key used by entity configs. Modules
must import keys from `homeassistant.const` first, then from `.const` /
`.config_schema`. Never invent a key name that differs from the official
integration; the payload of a discovery config for the official integration must
be accepted verbatim.

Shared schema blocks available in `config_schema.py`:
`BASE_SCHEMA`, `ENTITY_COMMON_SCHEMA`, `AVAILABILITY_SCHEMA`,
`AVAILABILITY_SINGLE_SCHEMA`, `AVAILABILITY_LIST_SCHEMA`, `DEVICE_INFO_SCHEMA`,
`ORIGIN_INFO_SCHEMA`, `PAYLOAD_ON_OFF_SCHEMA`, `QOS_SCHEMA`, `ENCODING_SCHEMA`,
`AVAILABILITY_MODE_SCHEMA`, `ENTITY_CATEGORIES_SCHEMA`,
`valid_publish_topic_strict`, `valid_subscribe_topic_strict`,
`validate_device_has_at_least_one_identifier`, `HUB_TARGET_SCHEMA`.

Every platform schema is built as
`BASE_SCHEMA.extend({...}).extend(ENTITY_COMMON_SCHEMA.schema).extend(AVAILABILITY_SCHEMA.schema)`
(or the equivalent for the platforms that define their own availability block).

## 4. Core entity machinery (`entity.py`)

`MessageData` is defined in `client.py` (see there) and re-exported by
`entity.py`; the entity machinery consumes it unchanged.

```python
class MqttValueTemplate:                 # renders a value_template or returns payload
    def __init__(self, template_str: str | None, *, entity=None) -> None
    def async_range_to_native_type(self, msg, *, render_on_missing=None) -> Any
    async def async_render_with_possible_json_value(self, msg, *, error_log_fn=None) -> Any

class MqttCommandTemplate:               # renders a command_template
    def __init__(self, template_str: str | None, *, entity=None) -> None
    async def async_render(self, value: Any, variables: dict[str, Any] | None = None) -> Any

# Optional renderers: a platform that can live without a feature may keep no
# renderer at all for it; these helpers answer "what is the value then" once,
# instead of a None-check at every call site.
def render_command_or_none(renderer, value=None, variables=None) -> Any
def render_value_or_none(renderer, payload, default=UNSET, variables=None) -> Any

class MultiMqttEntity(entity.Entity)     # availability, attributes, device, origin
```

Template preparation is a walk, not a table: `refresh_template_owners(entity)`
reaches every renderer through `_walk` (containers, object attributes, and the
template/owner pair of a renderer itself) and binds each renderer it finds to
the entity, so a platform that hands over a fresh renderer instead of
rebinding the old one keeps the hass instance and the `this` variable of its
templates. `async_prepare_config_templates` compiles the collected templates
off the event loop before the entity subscribes.

`MultiMqttEntity.__init__(hass, hub, config, discovery_data=None)`. It handles:
`availability`, `availability_mode`, `availability_topic`, `qos`, `encoding`,
`name`/`friendly_name` (with `hub.entity_namespace` prefix), `icon` (may be a
template), `entity_category`, `entity_picture`, `json_attributes_topic` +
`json_attributes_template`, `device` (device registry info), `origin` (stored as
`config["discovery_hash"]`-adjacent origin info), `unique_id` namespacing,
`enabled_by_default` (and the deprecated `disabled_by_default`), and the
attribute block-list for `json_attributes`.

`self._availability_parsed()` returns `None` (no availability configured),
`True`/`False`. Entities call `self._process_availability_state(payload, config)`
indirectly through the mixin.

Helper used by every platform setup:

```python
namespaced_unique_id(hub, config) -> str | None
# -> f"{hub.hub_id}_{config[CONF_UNIQUE_ID]}" (plus entity namespace when set)

discovery_service_existing_entities(hub, platform_domain, entity_type) -> None
# re-creates registry entities for a hub when the platform is (re)loaded
```

Both live in ``entity.py``; platform modules import them from
`.entity`.

## 5. Discovery signals

Per hub, two dispatcher signals (already in `const.py`):

```python
SIGNAL_DISCOVERY_UPDATE.format(hub_id=hub.hub_id)  # payload: (platform, config)
SIGNAL_DISCOVERY_REMOVE.format(hub_id=hub.hub_id)  # payload: (platform, discovery_hash)
SIGNAL_HUB_STATE_CHANGED.format(hub_id=hub.hub_id)  # payload: (connected, error)
```

Platform modules subscribe with `async_dispatcher_connect` inside
`async_setup_entry` and create/remove entities when their own platform name
appears. `discovery_hash` is computed by `discovery.py` and stored on the entity
as `_attr_discovery_hash`; removal only happens when the hash matches.

Entity unique IDs are always namespaced by the hub id so two brokers can expose
the same `unique_id` without colliding.

## 6. YAML config

`multi_mqtt:` in `configuration.yaml` holds a list of hub sections:

```yaml
multi_mqtt:
  - hub: my-broker-name-or-entry-id
    sensor:
      - name: "Outside temperature"
        state_topic: "home/outside/temperature"
        unit_of_measurement: "°C"
```

`yaml.py` validates each platform section with the platform's
`PLATFORM_SCHEMA` (which is extended with a required `hub` key), resolves the
target hub (by entry id or by the entry title, case-insensitive), and calls the
platform's `async_setup_yaml(hass, entry, config, platform, discovery_hash)`.

Platform signature (mandatory for every platform module):

```python
async def async_setup_yaml(
    hass: HomeAssistant,
    entry: ConfigEntry,
    config: ConfigType,
    platform: EntityPlatform,
    discovery_hash: str | None = None,
) -> None: ...
```

## 7. Cleanup rules

- Every subscription created by an entity goes through `hub.async_subscribe`,
  which returns an unsubscribe callable; entities call it in
  `async_will_remove_from_hass`.
- `async_cleanup` on the hub cancels the reconnect task, stops the paho loop
  thread, clears subscriptions, stops discovery and removes all listeners.
- Unloading a config entry must leave no tasks, no threads, no subscriptions and
  no entities behind (`EntityPlatform.async_reset` is used for that).

## 8. Config wizard

The flow asks for the broker and nothing else first, the way the official MQTT
integration does.  Three sheets own the connection -- `broker` (name, host, port,
credentials, and the client id, keep-alive, protocol, transport and WebSocket rows
the official form reveals with its *Advanced options* switch), `tls` (the
validation mode, one upload row and one path row per piece of material, the client
certificate switch with its password, "ignore validation", minimum TLS version),
and `advanced` (birth, will, discovery, namespace, backoff).  A fourth sheet,
`broker_options`, re-presents the six advanced rows for one look-over, and it is
walked only when that switch was answered yes; the rows themselves stay owned by
`broker`, so the extra sheet cannot clear what another sheet collected.

Every submission is folded against the sheet that answers it
(`_fold_submission`): a form tolerates the rows of the other sheets as carriers so
a payload replayed onto it survives validation, but only the rows it owns reach the
draft.  The certificate rows of one submission are folded into the stored PEM text
by `certificate_answers`, which also decides which row a refusal belongs to;
`certificate_errors` then judges the structure of what that fold produced.
Saving the entry lands on `entity_list`, the manage screen of the hub: one row per
entity the hub already carries plus *Add an entity*, and the answer picks the next
step.  Adding goes through `entity_type` (a platform picker over the platforms of
`ui_platforms()`) and then `entity`, the form of that platform.  Editing reuses
`entity` with the stored block prefilled, and a remove answer drops the block.

The form of a platform is generated, not hand-listed: `ui_schema.py` takes the
platform's own `PLATFORM_SCHEMA`, keeps every key it can render, and drops the
ones a hub fixes for its entities.  `form_schema()` returns the voluptuous schema
of the sheet -- required fields first, the rest behind the
`advanced_fields` switch -- and `selector_for()` picks the selector from the
validators, so a topic gets a text row with the MQTT validator, a QoS a dropdown,
a duration a duration box.  `clean_entity_form()` folds the nested answers of the
device and origin blocks back into the shape the platform schema accepts and
rejects what the schema rejects, which is what the sheet reports as a form error
rather than a stack trace.  `block_summary()` writes the one-line description of a
stored entity for the manage screen.

The nested keys of the device and origin blocks are flattened with a prefix
(`device_model`, `origin_friendly_name`) because a config-entry form is a flat
mapping; the mapping lives in `NESTED_FORM_BLOCKS`, and `CORE_DEVICE_KEYS` is the
part of the device identity the first screen shows.  Everything the wizard does not
ask for keeps its place under **Configure**, which offers the same groups the
wizard has plus the `entity` row that opens this half of the flow.

## 9. Status entity

Every hub creates a `binary_sensor` "connected" diagnostic entity in
`__init__.py` (not via discovery) with `unique_id = f"{hub.hub_id}_connected"`,
`entity_category=DIAGNOSTIC`, device = the hub device (identifiers
`("multi_mqtt", hub.hub_id)`).

## 10. Packaging metadata

- `hacs.json` is the HACS gate: it declares `homeassistant` **2025.1.4** as the
  minimum supported release (the version `requirements-test.txt` pins and the
  version the whole suite is proven against on every platform) and builds the
  per-release zip (`zip_release`, `filename: multi_mqtt.zip`).
- `manifest.json` uses the keys the official hassfest action tolerates for a
  custom integration (`domain`, `name`, `version`, `codeowners`,
  `documentation`, `issue_tracker`, `integration_type`, `config_flow`,
  `dependencies`, `iot_class`, `requirements`).  The minimum supported core
  release is declared once, in `hacs.json`, because that is the file HACS
  reads.
- `codeowners` carries the `@`-prefixed GitHub handle.  That is the spelling the
  `codeowners` plugin of a Core checkout demands (it composes Core's own
  CODEOWNERS file, where the prefix is mandatory) and the one the official
  hassfest action and HACS both accept, so a local hassfest run against a Core
  clone exits 0.  The manifest keys are sorted the way the `manifest` plugin
  wants them: `domain`, `name`, then alphabetical order.
- `.github/workflows/validate.yml` is the gate that runs on every push: HACS
  validation, the official hassfest action, and the lint/test matrix (ruff,
  pyright, mypy, bandit, pytest against a Mosquitto service container, with
  `MULTI_MQTT_SKIP_EMQX=1` so CI never depends on an internet broker, which a
  developer runs instead and which tolerates the two deviations the service is
  known for: the cleared RETAIN flag of a retained copy and the copy of a
  state it hands out after it was asked to forget that state).  The
  matrix has one leg today, against the pinned `2025.1.4`; a second leg for
  the newest release is the point at which this file would gain the
  HA_VERSION note the requirements file already points at.
