# Azimuthd v0.2.0

## English

- **Claude Code:** use `azimuthctl init --harness claude` for local Claude Code, with native session resume, tool events, and Anthropic-compatible endpoint configuration. See the [Claude Code guide](claude-code-harness.md).
- **OneBot v11:** `azimuth-qq-gateway` adds a loopback-first gateway with a durable SQLite inbox and acknowledged consumption. It connects to a OneBot bridge you provide. Existing external gateways need no configuration change. See the [QQ guide](qq-adapter.md).
- **Local tools and Dreaming:** eight local CLI tools ship with the wheel. Tool reuse remains silent by default; background records and workspace discovery still work. Dreaming starter presets are opt-in and do not activate a schedule by themselves.
- **Audience calibration:** optional guided calibration stores preferences after the user confirms them. New configurations select the `general` policy pack; opt into `developer` for engineering workflows. Existing `default` and `all` selections keep their previous meaning.

**Upgrade:** Back up your state and configuration before upgrading. Core automatically migrates SQLite schema 9 → 10 on startup; existing sessions and delivery receipts are preserved. Install the wheel from this Release (and the DSH plugin tarball if used); no automatic updater is included. Verify the source archive, wheel and DSH tarball against the attached `SHA256SUMS` with `sha256sum -c SHA256SUMS`.

## 简体中文

- **Claude Code**：可用 `azimuthctl init --harness claude` 接入本地 Claude Code，支持原生会话续接、工具事件及 Anthropic 兼容端点。见[接入指南](claude-code-harness.zh.md)。
- **OneBot v11**：`azimuth-qq-gateway` 提供默认监听回环地址的轻量网关，以 SQLite 持久保存入站消息和消费确认。需自备 OneBot 桥；原有外接 Gateway 无需改配置。见 [QQ 指南](qq-adapter.zh.md)。
- **本地工具与 Dreaming**：wheel 内置八个命令行工具。工具沉淀默认不打扰用户，后台记录和工作区工具发现照常运行。Dreaming 提供可选预设，不会自行启用定时任务。
- **受众校准**：可选校准在用户确认后才保存偏好。新配置默认用 `general` 策略包，工程场景可显式选 `developer`；旧配置中的 `default` 与 `all` 含义不变。

**升级**：先备份状态与配置。Core 首次启动时会自动将 SQLite schema 从 9 迁至 10，保留现有会话和交付回执。从本 Release 安装 wheel；使用 DSH 插件的用户可另装其 tarball。本版不含自动更新。下载源码包、wheel 和 DSH tarball 后，可用随附的 `SHA256SUMS` 执行 `sha256sum -c SHA256SUMS` 校验。
