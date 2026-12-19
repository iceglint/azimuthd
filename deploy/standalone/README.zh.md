# Slack 独立部署

[English](README.md) · [中文文档目录](../../docs/README.zh.md)

先用 [应用清单](slack-app-manifest.yaml) 创建并安装 Slack 应用，启用 Socket Mode，
邀请机器人加入目标频道。在服务账号下运行以下命令，把示例 ID 换成你的实际 ID。
运行诊断和启动命令**之前**，将 `SLACK_APP_TOKEN` 和 `SLACK_BOT_TOKEN` 分别以
`KEY=value` 形式保存到 `./cortex-data/slack.env`（权限 `0600`）。不要把令牌作为命令行参数。

```sh
python -m pip install 'azimuthd[slack]'
azimuthctl init --platform slack --data-dir ./cortex-data \
  --team-id T_YOUR_TEAM --owner-user-id U_YOUR_USER \
  --slack-bot-user-id U_YOUR_BOT --slack-channel-id C_YOUR_CHANNEL
azimuthctl doctor --config ./cortex-data/config.json
azimuthctl up --config ./cortex-data/config.json
```

`doctor` 核对本地输入和运行状态；`up` 托管 Core、Worker、独立监听及 Slack 宿主。
监听启动时会向 Slack 验证机器人身份。配置由 `init` 生成，
不需要 Git 检出或手写 JSON。也可通过 `--slack-credential-file` 选用已有凭据文件。
示例 JSON 仅供手工迁移参考；它们的相对路径以进程工作目录为基准。

`workspace-template` 复制到工作区。使用其他配置位置时，设置 `AZIMUTH_CONFIG`。示例只启用选定的频道，不会启用全部已加入频道；确保仅服务用户能读取运行配置和凭据文件。

`workspace-template` 提供状态命令和无界面登录说明。使用已认证的执行后端前，先在选定频道用 `!help` 验证。

## 路径与可选集成

- Core 配置用参数或 `AZIMUTH_CONFIG` 指定；状态目录用 `AZIMUTH_DATA_DIR` 指定。不指定时优先使用已存在的 `/srv/cortex`，否则使用 XDG 状态目录。用户级配置位于 XDG 配置目录。
- 执行后端按显式配置、`CORTEX_CODEX_EXECUTABLE` / `CORTEX_AGY_EXECUTABLE` / `CORTEX_DSH_EXECUTABLE`、PATH 的顺序查找。自定义 OpenAI 兼容端点见[接入指南](../../docs/custom-providers.zh.md)。
- 私域基础设施指导可用 `CORTEX_INFRASTRUCTURE_CONTEXT` 指向 Markdown 文件；为私域会话配置 `infrastructure_guide` 时，可指向部署的工具索引。`CORTEX_SHARED_TOOLS_DIR` 可指定外部工具集。
- 可选路由目标不预填。`CORTEX_FEED_CHANNEL` 用于偏好通知，`CORTEX_INCIDENT_REPAIR_CHANNELS` 用于故障优先路由，`CORTEX_NON_COORDINATOR_CHANNELS` 用于上游会话解析；后两项接受逗号分隔的频道 ID。
- 本地公式渲染配置可使用 `CORTEX_RENDER_SERVICE_ROOT`（Markdown/KaTeX 模块）、`CORTEX_PLAYWRIGHT_RUNTIME`（Node、Chromium 和 Playwright）及 `CORTEX_RENDER_TIMEOUT`（秒，默认 30）。

## 平台路由

Slack 和 QQ 沿用现有频道／群组配置结构。本地平台也使用同一声明式文件：

```json
{"platforms":{"cli":{"routes":{"local":{"workspace":"/srv/cortex/workspace"}}}},
 "defaults":{"policy_packs":"all"}}
```

适配器可直接注册 `PlatformAdapter` 对象，也可通过 Python 入口点组 `azimuthd.core.platforms` 暴露。Core 按需启用平台扩展；`RouteTable.session_policy(platform, channel)` 按路由、平台、全局的顺序查找策略。显式空列表不等于未设置。

Slack 频道路由可设置 `turn_timeout_seconds`，优先于
`defaults.slack.turn_timeout_seconds` 和 Slack 适配器顶层设置。正数表示回合期限（秒）；
JSON `null` 取消回合墙钟期限，由 Worker 在运行时续期 Task API 租约。
设置从下一轮生效，包括已有线程的定时／作业唤醒；不改变已经开始的回合，也不改变取消和传输恢复机制。

### 可选 Dreaming 定时示例

`dreaming.cron.example` 和 `dreaming-preview.{service,timer}.example` 仅展示
本地定时**干跑**。安装前需改成实际路径；初始化不会复制或启用它们。
真实派发需要配置任务并满足执行器授权（Task API 还需有效租约），不要在
cron 或 unit 中写入 task token。

## 富排版

wheel 自带渲染源码，不捆绑 Node 依赖、Chromium 或 Emoji 字体。

```sh
pip install 'azimuthd[rendering]'
azimuthctl init --data-dir ./demo
export AZIMUTH_DATA_DIR="$PWD/demo"
azimuthctl render setup
azimuthctl render status --json
azimuthctl serve
# 在使用相同数据目录的另一个终端中：
md-render render report.md --layout landscape -o ./images
```

安装需要 Node.js 22.12+、npm 和 Chromium 的[系统依赖](https://playwright.dev/docs/browsers)。
最小 Linux 镜像还需安装 CJK 字体（如 Noto Sans CJK）。浏览器会按系统查找字体，
也可用 `RENDER_SERVICE_SANS_FONT`、`RENDER_SERVICE_CJK_FONT`、
`RENDER_SERVICE_MONO_FONT` 指定本机字体族。安装器下载并校验
[Noto Emoji COLRv1](https://github.com/googlefonts/noto-emoji/tree/v2.051/fonts)，
按 [OFL 1.1](../../src/azimuthd/core/capabilities/media/rendering/service_assets/Noto-Emoji-OFL.txt) 授权；
实际渲染不访问 Mermaid CDN。

离线时用 `render setup --chromium PATH --emoji-font PATH` 复用现有文件，并
预填锁定依赖对应的 npm 缓存后设置 `npm_config_offline=true`。仅字体下载失败时
会明确报告回退到系统 Emoji。默认运行时位于 `<data_dir>/render-runtime`，
用 `CORTEX_RENDER_RUNTIME_DIR` 或 `--runtime-dir` 可覆盖。

`azimuthctl serve` 在可用时自动启动本机渲染器、退出时回收；未安装仍能正常
处理文本。端口默认由系统选取，也可用 `renderer_port` 固定。显式
`renderer_url` 优先，`renderer_enabled: false` 则关闭自动启动。
独立部署可用 `azimuthctl render serve --port 18187` 并为各 Slack/QQ
进程配置 `renderer_url`；Slack 局部公式默认发现同一份源码和运行时。

默认 Compose 镜像仍不安装浏览器。可通过 `renderer_url` 接入私网渲染器，
或在自定义镜像中安装 Node/Chromium 依赖后，以服务用户运行 setup。
不要把无认证的渲染端口暴露到公网。
