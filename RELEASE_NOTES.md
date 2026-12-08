## v0.1.5

把「设置代理」那一屏真正做成官方 MQTT 集成的样子，并补上背后的证书链路：证书三态（关闭 / 自动 / 自定义）、私钥口令、WebSocket 默认值全部落地可用。

**界面对齐官方**
- 第一屏的行、顺序、中文提示与官方「设置代理」一致：代理、端口、用户名、密码，再加上「高级选项」展开器后面的客户端标识符、发送保持活动消息之间的时间、MQTT 协议、MQTT 传输、WebSocket 路径 / 标头。默认值也照官方：版本 5、端口 1883、60 秒、传输 TCP、WebSocket 路径 `/`、标头 `{}`。
- 证书那一屏（代理证书）：代理证书验证（关闭 / 自动 / 自定义）、自定义 CA 证书的上传框与文件路径、使用客户端证书、上传客户端证书文件 / 上传私钥文件与各自的路径行、私钥口令、「忽略代理证书验证」、最低 TLS 版本。三份语言文件（`strings.json`、`translations/en.json`、`translations/zh-Hans.json`）同步，全部中文。
- 勾了「高级选项」的人多走一屏（`broker_options`）把那一组值整屏核对一遍；没勾的人一路只有代理、证书、出生/遗嘱三屏——和官方给一个新手的路一样短。

**一处提交只改它被问到的行**
- 每屏的提交先按「本屏问到的行」裁剪再进草稿：别屏的行只是穿过 Home Assistant 的校验（一份重放的提交必须活下来），不许把用户上一轮填的代理地址或口令清成默认值。
- 传输答了 `tcp` 时，WebSocket 那两行不再冒充设置：草稿与条目里都不留，界面上也就不会回填一个用不上的路径。
- 三个存证书文本的键（`ca_cert` / `client_cert` / `client_key`）与「上传框 + 路径行」折成同一个键，条目里存的永远是 PEM 文本；上传的文件只认临时上传目录里的 `.tmp`，路径穿越不可能。

**修掉的实质问题**
1. 选「自动」会被一句「证书无效」挡回去：`ca_cert=auto` 这个标记被当成证书文本交给 OpenSSL。现在校验环节认得这三个标记，客户端也真的按「用系统根证书并验证」配上下文。
2. 粘贴一段不像证书的文本会被直接放过：证书屏原先只校验「本屏问到的行」，而折叠结果被一行过滤条件挡掉了。改成直接校验折叠结果，错误仍按行名报回本屏。
3. 「这不是证书」报错了地方：现在报在用户真正填过的那一格（路径行 / 上传框），只答了下拉框才报回下拉框。
4. 要验证时仍然不验证：`tls_set_context()` 会拿 `context.check_hostname` 反填 paho 内部的「不验证」标记，而新建的 `SSLContext` 默认不验证主机名——要验证时把刚配好的设置再交一次。
5. 私钥口令从来没被用上：`load_cert_chain` 现在拿到口令回调，口令不对当场报成 `tls_error`（消息里不含口令本身），不是一句 `bad decrypt`。
6. WebSocket 路径的默认从 `/mqtt` 改成官方的 `/`，并把 `DEFAULT_WS_PATH` / `DEFAULT_WS_HEADERS` 真正接进表单与连接。
7. 重新认证那一屏交回来的用户名 / 密码被当成「别屏的行」丢掉：凭据那两行现在由第一屏认领，重新认证照旧能改口令。

**已验证**
- 三轮全量 + 公网用例单独跑一次（见下）。门禁：`ruff format --check` 全绿；`ruff check .` 维持既有的 35 条（SLF001/PLW0603/T201/S112，未新增）；`mypy`、`pyright` 0 问题；`bandit -lll` 无高危。
- 新增回归用例：向导不勾高级选项时跳过核对屏 / 核对屏只改自己那六行 / 证书屏的提交不许清空代理地址；`ca_cert=auto` 对自签监听必须失败在握手；三种验证模式各自的 SSL 上下文与私钥口令。
## v0.1.4

修掉向导第一步的「连接 Broker 超时」：填 `broker.emqx.io` 这类公网服务器也能下一步了。

**根因**
- 向导的一次性探测在 paho 2.x 上把发送队列「按住」之后，只读不写：`connect()` 只是把 CONNECT 排进队列，探测循环却只调用读取，队列里那条 CONNECT 再也没被写出去。服务器没收到任何请求，自然没有 CONNACK，探测只能等到超时，界面上就是「连接 Broker 超时」并且无法继续。（集线器自己的连接路径没这个毛病，它一边读一边把被按住的队列写出去，所以中枢能正常上线，只有向导被卡住。）
- 之前所有用例都走 `FakeClient`，这条探测路径零覆盖，所以本地测试全绿也照样带着这个 bug 发布。

**改了什么**
- 探测循环每轮在读取之后把被按住的队列写出去，和 `_await_connack()`（集线器用的那条路径）一致；收尾时同样先冲刷 DISCONNECT 再关闭 socket，不再让 broker 干等 keepalive 才回收这条连接。
- 向导探测的等待时间单独放宽到 15 秒（`PROBE_CONNECT_TIMEOUT`），中枢默认超时从 5 秒提到 10 秒：实测公网 broker 的应答耗时 1.0~2.5 秒，5 秒会把能用的服务器判成超时。
- paho 的 `connect_timeout` 加上同样的余量，避免 socket 建立与等待应答两段互相挤占。
- 回调登记表 `_HOLDERS` 额外持有 client 自身的强引用：以 `id(client)` 为键的表在旧 client 被回收、新 client 复用同一地址时会串门，强引用让这种碰撞不可能发生。
- 新增两个真跑一次向导探测的回归用例（`tests/test_broker_local.py`）：一个对着本地 Mosquitto 断言「CONNECT 确实写出去了、CONNACK 收到了、队列空了」；一个对着只接受连接、始终不回答的监听端口断言「确实报了超时，且是在请求已写出之后」。第二条就是防止这个 bug 再被「看起来通过」的测试放过去。
- 探测的每轮日志收进 `MULTI_MQTT_PROBE` 的深度跟踪里（`_drain(..., verbose=False)`），不再为一条沉默的 socket 刷上千行。

**已验证**
- 连续三轮全量：132 passed + 1 skipped（1216s）、132 passed + 1 skipped（167s）、132 passed + 1 skipped（168s）。唯一的 skip 仍是那条公网保留消息用例（公网 broker 自己会把 RETAIN 标志清零），与本次改动无关。
- 门禁：`ruff format --check`、`ruff check tests` 全绿；`ruff check .` 维持既有的 35 条（SLF001/PLW0603/T201/S112，未新增）；`mypy`、`pyright`、`bandit -lll` 均为 0 问题。
- 直接调用出厂的探测入口逐台实测：`broker.emqx.io:1883`、`broker.emqx.io:8883`(TLS)、`broker.hivemq.com:1883`、`test.mosquitto.org:1883` 全部通过（0.6~2.6 秒）；已关闭的端口报「连接被拒绝」（约 2 秒），接受连接却不回答的端口报「超时」（15 秒）。

## v0.1.3

补上上一版欠的那半件事：中枢之下现在可以用图形界面添加设备/实体了。

**配置流与配置页的新步骤**
- 添加流程仍然只有三屏 broker 相关（Broker / TLS / 遗嘱与发现）。保存中枢之后进入**管理实体**：可以「添加一个实体」，也可以选中已有实体做「编辑」或「移除」。
- 「添加」先选实体类型（sensor、switch、light、climate 等 26 个平台），再进入该平台的表单。表单照官方「配置 MQTT 设备详细信息」那屏排版：第一屏是设备身份（设备标识、设备名称、制造商、型号、配置网址）加本平台的核心字段（状态主题、名称、QoS、消息过期时间、可用性），其余字段收在「显示可选设置」开关后面。一次摊出全部字段正是「很多不明所以的设定」的来源。
- 表单字段由 `config_schema.py` 与各平台 `PLATFORM_SCHEMA` 生成（`ui_schema.py`），提交后仍走平台自己的校验器：YAML 能写的都能填，YAML 通不过的表单带着错误说明回到表单，不是一句笼统的「填错了」。
- 文案中英双语（`strings.json` 与 `translations/en.json`、`translations/zh-Hans.json` 三份同步），设备身份、QoS、消息过期时间等标题与官方 MQTT 集成的中文文案一致。
- 实体存在中枢条目的 options 里：重新认证、重新配置、改 broker 地址都不会丢掉已添加的实体。

**顺带修掉的两个真问题**
- 条目重新加载（改 options、改 broker 地址、重启）后界面上添加的实体会整批消失：实体的哈希随块存进 options，而公共 schema 块没声明这个键，重新加载时块被拒、被当脏数据丢弃，只留一行日志。现在 `config_schema.py` 的公共块承认该键，加载器也不再先摘掉它。新增 `tests/test_ui_flow.py::test_a_stored_entity_survives_the_platform_validation` 钉住这条路径（重新加载后实体仍在注册表里）。
- 表单里的 `entity_platform` 这一行以前会被无声丢掉，提交到哪就存到哪；现在它与调用方不一致就退回错误，见 `test_a_submission_that_names_another_platform_is_refused`。

**已验证**
- 全量门禁每轮 = 全量 pytest（本地 Mosquitto + 公网 EMQX + 契约 + 元数据 + 表单/步骤流 + 服务 + 发现）+ ruff format/check + mypy（集成与 tests）+ bandit -lll + pyright。
- 连续六轮全量：131 passed（1144s）、130 passed + 1 skipped（151s）、131 passed（1007s）、130 passed + 1 skipped（153s）、130 passed + 1 skipped（152s）、130 passed + 1 skipped（152s）。满程轮是公网用例把等待窗口用满，快轮是公网按证据跳过；唯一的 skip 永远是同一条公网用例，理由见下一条。
- 公网 `broker.emqx.io` 把保留副本交给第二个客户端时会迟到（实测最长 20~40 分钟）、会把 RETAIN 标志清零、也会把刚清空的 topic 再答一份旧副本。这三条是公共服务自己的行为，客户端拦不住。测试端已经做了对应的三件事：`echo=False` 不再等那份可能永远不来的发布回显、`carry` 让询问保持订阅使迟到的副本被下一次询问读到、`watched_absence` 承认“旧副本之后的沉默”才是清空成功。判定仍不满足时，用例 `pytest.skip` 并列出服务实际做了什么（`_what_the_service_did`），不再用 xfail 掩盖。本地 Mosquitto 用例不受影响，全量始终通过。
- hassfest 的字符串目录校验本轮未能重跑：`hassfest` 既不在 PyPI 也不在 homeassistant 的 wheel/sdist 里（上一版由仓库外的独立检出提供），因此本报告不声称本轮跑过它；字符串目录由 `tests/test_ui_flow.py` 的目录用例覆盖（三份文案同步、中文不是英文的复制）。
- 新增 `tests/test_ui_flow.py`（26 个用例）：每个平台的表单都能打开、设备身份字段齐备、编辑时回填已存值、错误答案回到表单、清空设备身份会摘掉设备块、增删改之后条目重载、中英文案完整且中文不是英文的复制。

**未验证**
- 前端逐屏人工走查（步骤与字段由 hassfest 的 intl 校验与测试断言覆盖）。

## v0.1.2

两件事：把 paho 也写成范围，并把配置向导改成「先只填 Broker」。

**为什么 `paho-mqtt==2.2.0` 也要改**
- Home Assistant 自己就把 paho 钉死：2025.1 钉 1.6.1，2025.11~2026.2.3 全钉 2.1.0（逐个 wheel 的 `package_constraints.txt` 实测）。我们钉 2.2.0 就会和宿主强制的那份冲突，和 v0.1.1 里 websockets 是同一类故障——requirements 不满足，整个集成连配置向导一起加载不了。
- 现改 `paho-mqtt>=2.1.0`。集成用到的 paho 能力只有回调与 `ws_set_options` 的请求头，2.1.0 与 2.2.0 在这一点上逐字节相同（两个 wheel 的 `client.py` 对拍：签名一致，都只接受 dict 或 callable），所以放宽下限不引入新接口；`tests/test_metadata.py::test_the_client_library_is_named_as_a_range_too` 把这条下限钉成断言。
- 实测过 paho 2.1.0：本地 mosquitto 的 WebSocket 用例（含自定义请求头）通过，契约/元数据 35 个用例全过。
- 你原来手改的写法就是这个写法：`"paho-mqtt>=2.1.0"`。本仓库现在与你的一致，下次更新不会再被覆盖回去。

**配置向导：第一屏只问 Broker**
- 原来四屏（Broker / Credentials / TLS / 高级），第一屏就把传输方式、协议版本、ws 路径、ws 请求头全摊出来，加上第二屏的账密——这就是「一堆不明所以的设定」的来源。
- 现在对齐官方 MQTT 集成的 broker 表单：第一屏是 名称/主机/端口 + 用户名/密码/客户端 ID，`高级选项` 开关在同屏展开后才显示传输方式、协议版本与 WebSocket 参数；TLS 与遗嘱/发现/重连各自成屏。向导从四屏变三屏。
- 向导没问的项全部保留在中枢条目的「配置」(options) 里，分组不变，取值不变；老条目的 data/options 划分不变，升级不迁移。
- 中英文案齐备（`strings.json` 与 `translations/en.json`、`translations/zh-Hans.json` 三份一起改），错误归属同步：认证失败回到拥有账密的第一屏。

**已验证**（逐条计时见下）
- 连续三轮全量门禁（每轮 = 4 个 HA 版本 venv 的全量 pytest + ruff format/check + mypy（集成与 tests 两套）+ bandit -lll + hassfest + pyright）：
  - HA 2025.1.4：103 passed / 2 skipped
  - HA 2025.11.2（强制 paho 2.1.0 的那台）：103 passed / 2 skipped
  - HA 2025.12.0：103 passed / 2 skipped
  - HA 2026.2.3：103 passed / 2 skipped
  - ruff format（75 个文件）/ ruff check / mypy（53 + 14 个文件）/ bandit / hassfest（`Invalid integrations: 0`）/ pyright（0 errors）全绿。
- paho 2.1.0 单独复测：把测试环境的 paho 换成 2.1.0 wheel 后全量仍为 103/2；WebSocket 用例（`-k websocket` 1 passed）与契约/元数据用例（35 passed）逐个通过，之后换回 2.2.0。
- 新增一条端到端用例：WebSocket 传输 + 自定义请求头对本地 Mosquitto 真实握手（`tests/test_broker_local.py::test_websocket_connection_with_headers`），全量因此从 102 变 103。

**未验证**
- 公网 EMQX 冒烟本轮跳过（`MULTI_MQTT_SKIP_EMQX=1`，即两条 skip 的全部内容；该用例单次 370~420s，历史六轮均通过，本轮改动不在网络链路上）。
- 前端渲染未在本机浏览器里逐屏走查（配置流的步骤与字段由 `hassfest` 的 intl 校验与测试里的 schema 断言覆盖）。
- `websockets>=13.1` 的改动要生效，需要**删除 `custom_components/multi_mqtt/` 目录后重新解压**本 Release 的 zip：
  HA 只在集成目录不存在时才会重新装 requirements，就地覆盖文件不会重装依赖。
- 「中枢里再添加设备/实体」的表单化入口本轮未实现（见下方已知限制）。

**已知限制**
- 本小节只做了「broker 首屏」；中枢下用图形界面添加设备/实体的表单入口见下一小节（v0.1.3）。

## v0.1.1

修复 HA 最新版添加集成时「无法加载配置向导：500 Internal Server Error」。

**根因**
- v0.1.0 把依赖硬钉成 `websockets==17.4`。Home Assistant 自 2026.x 起不再依赖该包（实测 2025.1.4 / 2025.11.x / 2025.12.x / 2026.2.3 七个 wheel 的 METADATA 均无此依赖），钉死的版本装不上 -> requirements 不满足 -> 整个集成（含配置向导）加载失败并返回 500，而不是一句错误提示。

**改了什么**
- `manifest.json`：`websockets==17.4` -> `websockets>=13.1`，只写下限、不写上限。下限取被门控的每个 HA 都在自己的 `package_constraints.txt` 里写着、且都愿意接受的那条（2025.1.4 约束 `>=13.1`，2025.11 及之后约束 `>=15.0.1`，两者都满足 `>=13.1`）：宿主既不必为了我们降级，也不会被迫替换自己那一份。不写上限是因为 core 装 requirements 时恒带 `--upgrade`，写上界只会在未来某个新版本发布时把整个集成再打回 500。
- WebSocket 传输改为惰性 import：只有配置为 WebSocket 的 hub 才 `import websockets`，缺包时抛 `MqttDependencyError`，配置流回落到新增的 `missing_dependency` 错误键（en / zh-Hans 文案齐备），不再让整个集成加载失败。
- 顺带修掉一个真实 bug：`_websocket_headers()` 原先返回 `list[tuple[str, str]]`，而 paho-mqtt 2.2.0 的 `ws_set_options` 只接受 dict 或 callable，任何配了自定义 WebSocket 头的 hub 都连不上；现已返回 dict。
- 新增回归网：`tests/test_core_contract.py`（把门控 core 的约束喂给 core 自己的 `is_installed` 断言）、`tests/test_metadata.py`（manifest/版本一致性、翻译完整性、依赖守卫、AST 扫描「TCP 链路不得 import websockets」、harness 策略探针）、`tests/core_constraints.py`（从 wheel 与官方 tag 读取 HA 自身的约束，带离线缓存）。

**已验证**
- 连续两轮全量门禁（每轮 = 4 个 HA 版本的全量 pytest + ruff format/check + mypy（集成与 tests 两套配置）+ bandit -lll + hassfest + pyright）：
  - HA 2025.1.4：102 passed / 2 skipped
  - HA 2025.11.2：101 passed / 3 skipped（多出的 skip 是这条 core 的相机平台在本机缺少本地库，属测试宿主而非集成）
  - HA 2025.12.0：102 passed / 2 skipped
  - HA 2026.2.3：102 passed / 2 skipped
  - ruff format / ruff check / mypy / bandit / hassfest（`Invalid integrations: 0`）/ pyright（0 errors）全绿。
- websockets 共存探针：本地 Mosquitto 的 WebSocket 用例在 12.0、13.1、14.2、15.0.1、16.0、16.1.1、17.0/17.0.1/17.1/17.2/17.3/17.4 上逐个实测连接通过；12.0 也能连，所以下限是保守取值而非实测兼容性最低点。

**未验证**
- 公网 EMQX 冒烟本轮跳过（`MULTI_MQTT_SKIP_EMQX=1`），该用例单次 370~420s，历史六轮均通过；本轮改动不在网络链路上。

安装：HACS（`hacs.json` 已设 `zip_release`，本 Release 由仓库工作流生成并上传 `multi_mqtt.zip`），或将 `custom_components/multi_mqtt` 拷入 HA 配置目录后重启。已经装了 v0.1.0 的宿主，临时绕过办法是手动装一份 websockets（`pip install websockets`）或直接升级到本 Release 的 zip。
### 本轮计数与一条 skip 的更正（发布前补记）

上文「已验证」写的是连续两轮，随后第三轮也跑满了，计数为 **连续三轮**；两个新测试文件让各 venv 的总数变化，实测数字为：

| core | 结果 |
|---|---|
| 2025.1.4 | 102 passed / 2 skipped |
| 2025.11.2 | 101 passed / 3 skipped |
| 2025.12.0 | 102 passed / 2 skipped |
| 2026.2.3 | 102 passed / 2 skipped |

2025.11.2 多出的那条 skip 已查明，不是相机平台，而是本轮新增的
``test_core_is_satisfied_by_the_environment_it_finds``：那个 venv 里的 paho-mqtt 是
2.1.0（被该版本 core 自己的包约束压下来的），不满足 manifest 的 `paho-mqtt==2.2.0`，
于是用例按「这是一台 core 会自己去装依赖的宿主」跳过而非失败。其余两条 skip 仍是公网
EMQX 用例。

---

## v0.1.0

首次发布：自研的 Home Assistant MQTT 多连接集成 `multi_mqtt`。

**它是什么**
- 不依赖官方 `mqtt` 集成，独立实现多 broker 连接（paho-mqtt 2.2），27 个平台 + `device_trigger` + `tag` + 服务 + WebSocket 配置界面 + YAML + diagnostics。
- 支持 TCP / TLS / WebSocket 三种传输，独立认证与证书校验，按 broker 隔离实体与订阅。

**已验证**
- ruff format / ruff check / mypy / pyright / bandit / hassfest 全绿；本地 Mosquitto 全量测试 67 passed, 2 skipped（~100s）。
- 公网 broker 冒烟用例 2 passed（373~407s），连续三轮全量门禁通过。

**已知偏差（公开 broker `broker.emqx.io` 的实测行为，不是集成缺陷）**
- 投递的 RETAIN 标志被该服务清零（payload 与 QoS 正确）。
- 清掉保留状态后仍可能再收到一份延迟副本；空过滤器从不作答，因此用例按“重复询问后判定”编写。

**已知限制**
- Home Assistant 2025.11.x 仅在 Linux 上验证过（该版本在 Windows 上 pytest 插件不可用），CI 矩阵为 `2025.1.4`。
- 认证失败路径仅在本地带认证的 Mosquitto 监听上验证。

安装：HACS（`hacs.json` 已设 `zip_release`，本 Release 由仓库工作流生成并上传 `multi_mqtt.zip`），或将 `custom_components/multi_mqtt` 拷入 HA 配置目录后重启。
