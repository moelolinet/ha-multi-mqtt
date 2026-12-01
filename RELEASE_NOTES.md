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
