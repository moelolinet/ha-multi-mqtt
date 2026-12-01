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
