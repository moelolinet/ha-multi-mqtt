# Multi MQTT

Multi-broker MQTT hub integration for Home Assistant — built directly on
`paho-mqtt`, independent of the official `mqtt` integration.

简体中文见 [下文](#简体中文)。

---

## English

### What it does

**One hub = one broker connection = one config entry.** Add as many hubs as you
have brokers. Every hub owns its own socket, its own subscriptions, its own
reconnect backoff and its own discovery run, so a flaky broker only disturbs
its own hub.

The integration can coexist with the official `mqtt` integration: nothing is
imported from `homeassistant.components.mqtt`, the official entry keeps its own
single broker and the two never share a connection.

### Features

- **Multiple brokers at once.** Each hub connects, authenticates, retries and
  reloads on its own.
- **Full discovery engine.** `homeassistant/<component>/<node>/config` payloads
  (and the `components` bulk format of MQTT 5) are consumed per hub and produce
  the same entities as the official integration would — including in-place
  updates and removal.
- **All entity platforms authored in YAML or via discovery**: sensor, binary
  sensor, switch, light, climate, cover, fan, lock, siren, number, select,
  text, button, scene, camera, notify, device trackers, device automations,
  tag scanners and more (27 platforms; see `ARCHITECTURE.md`).
- **MQTT 3.1 / 3.1.1 / 5**, TCP or WebSocket transport, TLS (PEM texts are
  pasted into the UI and never written to user-readable paths), username and
  password, client birth/will messages, configurable reconnect backoff.
- **Services** `multi_mqtt.publish`, `multi_mqtt.dump`, `multi_mqtt.reload`
  that address one hub, a list of hubs or `all`.
- **Diagnostics** with redacted passwords and certificate bodies (fingerprint
  only).
- **WebSocket debug API** (`multi_mqtt/hubs`, `multi_mqtt/subscribe`,
  `multi_mqtt/unsubscribe`) mirroring the topic listener of the official
  integration.

### Requirements

- Home Assistant **2025.1.4** or newer. That is the minimum declared in
  `hacs.json`, and the test suite runs against that release as well as against
  2025.11.x, 2025.12.x and 2026.2.x, so the gate tests what the metadata
  promises instead of promising more than it measures.
- Python 3.12+ (HA 2025.x requirement).
- `paho-mqtt>=2.1.0` and `websockets>=13.1` are installed by HA from the
  manifest requirements, and both name a lower bound with no upper bound on
  purpose. Home Assistant pins both packages itself -- `paho-mqtt` to 1.6.1 in
  2025.1 and to 2.1.0 from 2025.11 on, `websockets` to `>=13.1` in 2025.1 and
  `>=15.0.1` from 2025.11 on, and it no longer depends on the latter at all from
  2026.x -- so a manifest demanding one exact release either replaces the copy
  the host was built and tested against or fails to install, and an unsatisfied
  requirement takes the whole integration down, its config wizard included: that
  is the 500 the wizard answered before this release. The lower bounds are the
  floors every Home Assistant this suite gates against carries in its own
  `package_constraints.txt`, read off the wheels and the release tags by
  `tests/core_constraints.py`, so a host neither has to move a copy downwards for
  us nor is forced to replace it. What the integration uses of paho (its
  callbacks and the WebSocket headers of `ws_set_options`, which both 2.1.0 and
  2.2.0 accept as a mapping) is offered by every release in the range.

### Install with HACS

1. Make sure [HACS](https://hacs.xyz/) is installed.
2. HACS → **Integrations** → three-dot menu → **Custom repositories**.
3. Repository: `https://github.com/moelolinet/ha-multi-mqtt`,
   category: **Integration**.
4. Add, then install **Multi MQTT** from the list.
5. Restart Home Assistant.

### Install manually

Download `multi_mqtt.zip` from the latest [release](https://github.com/moelolinet/ha-multi-mqtt/releases),
unpack it into `custom_components/multi_mqtt/` of your Home Assistant
configuration directory and restart Home Assistant.

### Adding a hub (UI)

Settings → Devices & Services → Add Integration → **Multi MQTT**. The first
form asks for the broker and nothing else, the way the official MQTT
integration does:

1. **Broker** — hub name, host, port and the username / password, exactly the
   rows the official **Configure MQTT broker** form shows in the open. The rows
   officially hidden behind **Advanced options** (client id, keep-alive, protocol
   version, transport and the two WebSocket rows) sit on the same form, revealed
   by that same switch; plain TCP needs no second look.
2. **Broker certificate** — how the certificate of the broker is validated
   (off / auto / custom), a custom CA as an uploaded file, a pasted PEM or a file
   path, an optional client certificate and key with its password, "ignore
   validation" and the minimum TLS version. The labels and the order follow the
   official form.
3. **Advanced broker options** *(only after **Advanced options** was checked)* —
   the same six rows again, so what was typed on the first form can be looked
   over on a screen of its own. Skipping it changes nothing: every row has the
   default the official integration uses (protocol 5, TCP, 60 s, ``/``, ``{}``).
4. **Birth, Will and discovery** — birth/will messages, discovery on/off and
   prefix, entity namespace, reconnect backoff limits.

A connection problem on submit returns you to the sheet that owns the faulty
field. Saving the hub lands on **Manage entities**, where a new entity is added
through a platform picker and a form laid out like the official one: the device
identity first (identifiers, name, manufacturer, model, configuration url) and
the state/command topics of the platform, with everything optional behind a
**Show optional settings** switch. The wizard never asks for a field the YAML
schema does not know.

Every certificate row is validated where it was answered: an unreadable path is
reported on the path row, a text that is not a certificate on the row that
carried it, and a client pair that is missing its half on the missing half —
none of them moved to another sheet. ``ca_cert: auto`` really verifies against the system roots, a
custom CA only against that file, and the private-key password is handed to
OpenSSL on the same sheet.

Everything the wizard did not ask for stays editable under **Configure** on the
hub's entry, where the same groups reappear, certificate rows included, along
with **Entity settings**.

The hub entry offers **Configure** (options: the same fields as the Advanced
sheet), **Reconfigure** (broker/address changes) and a **Re-authenticate**
flow that appears when the broker refuses the credentials
(`config_entry_reauth` repairs). When a broker is simply down, the entry still
loads, the hub shows as *offline* and retries with exponential backoff; the
integration does not mark the entry as failed.

### YAML entities

The `multi_mqtt:` block binds entity definitions to hubs by hub name (the
entry title) or config entry id:

```yaml
multi_mqtt:
  - hub: living-room
    sensor:
      - name: Temperature
        state_topic: home/temperature
        unit_of_measurement: "°C"
        value_template: "{{ value_json.temp }}"
    switch:
      - name: Lamp
        state_topic: home/lamp/state
        command_topic: home/lamp/set
        payload_on: "ON"
        payload_off: "OFF"
```

Each platform section takes the same options as the official integration.
After changing the YAML, use **Settings → Devices & Services → Multi MQTT →
⋯ → Reload**, or call the service below.

### Services

```yaml
action: multi_mqtt.publish
data:
  hub: living-room          # name, entry id, list of either, or "all"
  topic: home/lamp/set
  payload: "ON"
  qos: 1
  retain: false
```

`payload_template` renders a Jinja template to the payload; `properties`
carries MQTT 5 user properties (`content_type`, `user_properties`, …);
`evaluate_payload: true` parses string payloads as JSON.

```yaml
action: multi_mqtt.dump
data:
  hub: all
  topic: "#"
  duration: 30
```

Captures matching messages into a JSON-lines file
(`mm_dump-<timestamp>.jsonl`) in the Home Assistant configuration directory —
useful to learn which topics a device really uses.

```yaml
action: multi_mqtt.reload
data:
  hub: living-room
```

Reloads the YAML configuration (and reconnects the hub after option changes).

### Troubleshooting

- **Hub stays offline.** Open Settings → Devices & Services → Multi MQTT →
  the hub → **Download diagnostics**; the `status` section contains the last
  error code (`connection_refused`, `timeout`, `auth`, `tls_error`, …) and the
  reconnect counters. Passwords and certificates are redacted.
- **Live topic view.** The Lovelace card of the official integration can be
  replaced by the `multi_mqtt/subscribe` WebSocket command (same message
  shape, an extra required `hub` field).
- **Broker logs.** Each hub uses a client id derived from the hub name
  (prefix `ha-multi-mqtt`), so you can recognise it on the broker side.

### Development and tests

The gates are `ruff check`, `ruff format --check`, `mypy`, `pyright`,
`bandit -lll`, `hassfest` and `pytest`. `requirements-test.txt` installs every
one of them together with the integration dependencies and the test harness.
Run hassfest the way Home Assistant ships it, from a Core checkout of the
pinned release:

```bash
python3 -m script.hassfest --integration-path custom_components/multi_mqtt
```

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-test.txt
docker run -d --name mm-mosquitto -p 1883:1883 -p 1884:1884 -p 1885:1885 \
  -p 8883:8883 -p 8083:8083 \
  -v "$PWD/tests/ci/mosquitto:/mosquitto/config" \
  -v "$PWD/tests/tls:/mosquitto/tls" eclipse-mosquitto:2
MULTI_MQTT_TEST_HOST=127.0.0.1 MULTI_MQTT_USER=ci MULTI_MQTT_PASSWORD=ci-password \
  pytest
```

On Windows, use `.venv\Scripts\` and `set`/`$env:` for the variables, or run
the suite under WSL. `tests/broker.py` starts a local Mosquitto when none of
the ports above answers, and reuses a broker you already have otherwise.

Two platform notes, both recorded honestly rather than hidden:

- The newest cores (2025.11 up to 2026.2) need their pytest plugin to import
  `turbojpeg`, which Home Assistant has started to require for the `camera`
  platform; on Windows the suite therefore installs `PyTurboJPEG` as well.  A
  real Home Assistant brings that dependency itself, and a Home Assistant that
  cannot load the native library only logs a warning, so this affects the test
  harness and not the integration.
- On Windows the test harness pins the selector event loop through
  `tests/harness.py` + `tests/socketfix_plugin.py`, because the proactor loop
  behaves differently under the threaded timeout of pytest.

The public broker test (`tests/test_broker_emqx.py`) is opt-out via
`MULTI_MQTT_SKIP_EMQX=1`. CI sets it: the CI run is hermetic and never depends
on the internet, while the public broker case is exercised on a developer
machine. The host is `broker.emqx.io` by default and `MULTI_MQTT_EMQX_HOST`
picks one of the regional services of the vendor when a resolver knows them.
Two known deviations of that shared service are tolerated, and nothing else:
it does not echo the retain flag back to the publisher the way the
specification and Mosquitto do, and it can hand a copy of a state to a reader
after it has been asked to forget that state, which the read of a retained
message now answers only when the state repeats.

### Privacy and security notes

- The integration talks only to the brokers you configure. The only external
  address contacted by the test suite is a public EMQX test broker
  (`broker.emqx.io` by default, see `MULTI_MQTT_EMQX_HOST`; test payloads only
  — never send real data there).
- TLS material for the tests (`tests/tls/`) is a throwaway self-signed
  certificate checked in on purpose; the generator is `tests/gen_cert.py`.
- Passwords and certificate bodies are stored in the config entry, are never
  logged, and are reduced to a length + SHA-256 prefix in diagnostics.

### License

MIT — see [LICENSE](LICENSE).

---

## 简体中文

### 它做什么

**一个 hub = 一条 broker 连接 = 一个配置条目（config entry）。** 有几个 broker 就添加几个 hub。每个 hub 独立持有自己的连接、订阅、重连退避和发现流程，一个不稳定的 broker 只会影响它自己。

本集成与官方 `mqtt` 集成可以共存：不 import `homeassistant.components.mqtt` 的任何内容，官方条目保留自己的单 broker 连接，两者互不干扰。

### 功能特性

- **多 broker 并发**：每个 hub 独立连接、认证、重试、重载。
- **完整发现引擎**：按 hub 消费 `homeassistant/<component>/<node>/config` 载荷（以及 MQTT 5 的 `components` 批量格式），产出与官方集成一致的实体，支持原位更新与移除。
- **全部实体平台**可由 YAML 或发现配置：sensor、binary_sensor、switch、light、climate、cover、fan、lock、siren、number、select、text、button、scene、camera、notify、设备追踪、设备自动化、tag 扫描器等 27 个平台（见 `ARCHITECTURE.md`）。
- **MQTT 3.1 / 3.1.1 / 5**，TCP 或 WebSocket 传输，TLS（PEM 文本直接在界面粘贴，不落盘到用户可读路径），用户名/密码，客户端 birth/will 消息，可配置重连退避。
- **服务** `multi_mqtt.publish` / `multi_mqtt.dump` / `multi_mqtt.reload`，可指向单个 hub、hub 列表或 `all`。
- **诊断信息**自动脱敏：密码与证书正文只保留长度 + SHA-256 前缀指纹。
- **WebSocket 调试 API**（`multi_mqtt/hubs`、`multi_mqtt/subscribe`、`multi_mqtt/unsubscribe`），与官方集成的主题监听器用法一致。

### 运行要求

- Home Assistant **2025.1.4** 及以上：这是 `hacs.json` 声明的最低版本，测试套件也确实在该版本上跑通，另外还在 2025.11.x、2025.12.x、2026.2.x 上各跑过一遍。
- Python 3.12+。
- 依赖 `paho-mqtt>=2.1.0`、`websockets>=13.1` 由 HA 按 manifest 自动安装。两个都只写
  下限、不写上限：HA 自己也在约束这两个包——2025.1 把 paho 钉在 1.6.1、2025.11 起钉在
  2.1.0；websockets 在 2025.1 约束为 `>=13.1`、2025.11 起为 `>=15.0.1`，2026.x 起更是
  不再依赖它。所以钉死某一款要么替换掉宿主验证过的那份，要么根本装不上；而 requirements
  一旦不满足，整个集成（含配置向导）都会加载失败——这正是本版本修掉的 500。这两个下限
  取自每个被门控的 HA 在自己的 `package_constraints.txt` 里写着的那条（由
  `tests/core_constraints.py` 从 wheel 与官方 tag 读取，不是凭记忆抄的），宿主既不必为
  我们降级，也不会被迫替换自己那一份。集成用到的 paho 能力（回调，以及 `ws_set_options`
  的 WebSocket 请求头——2.1.0 与 2.2.0 都接受 dict）在区间内每一版都有。

### HACS 安装

1. 先安装 [HACS](https://hacs.xyz/)。
2. HACS → **集成（Integrations）** → 右上角三点菜单 → **自定义仓库（Custom repositories）**。
3. 仓库地址填 `https://github.com/moelolinet/ha-multi-mqtt`，类别选 **集成（Integration）**。
4. 添加后在列表中找到 **Multi MQTT** 并安装。
5. 重启 Home Assistant。

### 手动安装

从最新 [Release](https://github.com/moelolinet/ha-multi-mqtt/releases) 下载 `multi_mqtt.zip`，解压到配置目录的 `custom_components/multi_mqtt/`，重启 Home Assistant。

### 添加 hub（界面）

设置 → 设备与服务 → 添加集成 → **Multi MQTT**。第一个表单只问 Broker，与官方 MQTT 集成一样：

1. **Broker**——中枢名称、主机、端口，以及（作为 Broker 设置）用户名、密码、客户端 ID。
   传输方式、协议版本与 WebSocket 选项在同一个表单的“高级选项”里，纯 TCP 的 Broker 不用再翻页。
2. **TLS**——CA 证书、客户端证书与私钥（PEM 文本）、TLS 版本、可选“忽略证书校验”。
3. **高级**——keepalive、在线/遗嘱消息、发现开关与前缀、实体命名空间、重连退避上下限。

提交时的连接问题会把你带回拥有该问题字段的那一张表单。保存中枢之后进入**管理实体**：可以在这里添加实体，也可以选中已有实体做编辑或移除。添加时先选实体类型（sensor、switch、light、climate 等 27 个平台），再进入该平台的表单——表单照官方「配置 MQTT 设备详细信息」那屏排：先是设备身份（设备标识、设备名称、制造商、型号、配置网址）与本平台的核心字段（状态主题、名称、QoS、消息过期时间、可用性），其余字段收在“显示可选设置”开关后面；向导不会问 YAML 架构不认识的东西。

向导没问的选项都还能在中枢条目上的**配置**里改，那边按同样的分组重新出现，另有**实体设置**一屏。

条目支持 **配置（options）**（与高级页字段一致）、**重新配置**（改 broker 地址）以及凭据被拒时出现的 **重新认证** 流程。broker 暂时不可达时条目照常加载，hub 显示为"离线"并按指数退避持续重试，不会把条目标记为失败。

### YAML 实体

`multi_mqtt:` 块按 hub 名称（条目标题）或配置条目 id 绑定实体定义：

```yaml
multi_mqtt:
  - hub: living-room
    sensor:
      - name: Temperature
        state_topic: home/temperature
        unit_of_measurement: "°C"
        value_template: "{{ value_json.temp }}"
    switch:
      - name: Lamp
        state_topic: home/lamp/state
        command_topic: home/lamp/set
```

各平台的可用选项与官方集成一致。修改 YAML 后，使用 设置 → 设备与服务 → Multi MQTT → ⋯ → 重新加载，或调用下面的服务。

### 服务

```yaml
action: multi_mqtt.publish
data:
  hub: living-room          # 名称、条目 id、二者组成的列表，或 "all"
  topic: home/lamp/set
  payload: "ON"
  qos: 1
  retain: false
```

`payload_template` 可用 Jinja 模板生成 payload；`properties` 携带 MQTT 5 属性；`evaluate_payload: true` 时字符串 payload 先按 JSON 解析。

```yaml
action: multi_mqtt.dump
data:
  hub: all
  topic: "#"
  duration: 30
```

把匹配到的消息写入配置目录下的 JSON lines 文件（`mm_dump-<时间戳>.jsonl`），适合摸清设备真实使用的主题。

```yaml
action: multi_mqtt.reload
data:
  hub: living-room
```

重新加载 YAML 配置（options 变更后也会重连对应 hub）。

### 故障排查

- **hub 一直离线**：设置 → 设备与服务 → Multi MQTT → 该 hub → 下载诊断信息，`status` 段含最后一次错误码（`connection_refused`、`timeout`、`auth`、`tls_error` 等）与重连计数，密码证书已脱敏。
- **实时主题面板**：官方集成的 Lovelace 卡片可用 `multi_mqtt/subscribe` 命令替代（消息格式相同，多一个必填的 `hub` 字段）。
- **broker 侧识别**：每个 hub 的 client id 由 hub 名派生（前缀 `ha-multi-mqtt`）。

### 开发与测试

见上文 English 一节。测试套件在本地无 broker 时会自动拉起 Mosquitto（`tests/broker.py`，仓库默认忽略 `tools/`）。公网 broker 冒烟测试可通过环境变量 `MULTI_MQTT_SKIP_EMQX=1` 跳过，CI 默认跳过，不依赖外网。默认地址为 `broker.emqx.io`，可用 `MULTI_MQTT_EMQX_HOST` 选择厂商的其他区域节点。该共享服务有两处已知偏差被测试明确容忍：回投保留消息时不清空 RETAIN 标志之外的字段、但会把 RETAIN 标志抹掉；以及被要求忘记某个状态后仍可能再交出一份该状态的副本（因此读取只有在状态重复时才成立）。

### 隐私与安全说明

- 集成只与你配置的 broker 通信。测试套件唯一访问的外部地址是 EMQX 公共测试 broker（默认 `broker.emqx.io`，可用 `MULTI_MQTT_EMQX_HOST` 选择区域；只发测试 payload——请勿向其发送真实数据）。
- 测试用 TLS 材料（`tests/tls/`）是故意入库的一次性自签名证书，生成器为 `tests/gen_cert.py`。
- 密码与证书正文保存在配置条目中，不写日志，在诊断信息中仅保留长度 + SHA-256 前缀指纹。

### 许可证

MIT — 见 [LICENSE](LICENSE)。
