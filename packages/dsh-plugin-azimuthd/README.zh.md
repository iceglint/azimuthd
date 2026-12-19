# DSH 原生 Azimuthd 插件

在当前 DSH profile 中调用独立的 Azimuthd 控制面。插件本身不启动服务，也不会在安装时执行构建脚本。[English](README.md)

## 安装与第一次使用

使用 Node ≥24.9、DSH 0.2.2-rc.5 或兼容的 0.2.x 和 pnpm。把示例的 `tui` 换成你实际使用的 profile：

```sh
dsh plugin --profile tui add dsh-plugin-azimuthd
```

若 npm 不可用，可从 v0.4.0 起的稳定版 [GitHub Releases](https://github.com/iceglint/azimuthd/releases) 下载插件 tarball，将绝对路径传给 `dsh plugin --profile tui add`。

打开同一 profile，说「帮我安装 Azimuthd，把当前工作区接到 DSH」。如果该 profile 已启用 DSH 插件管理工具，也可以先让它按包名安装插件。

1. **azimuth_status** 检查 CLI、API 健康状况、适配器、工作区和当前会话是否受 Azimuthd 托管；未启动与未安装会分别报告。
2. **azimuth_setup** 默认只预览。使用 Python ≥3.11，在目标环境执行返回的 pip 命令；未发布时请安装本次发布的 wheel。可指定 `dataDir`、`workspace`、`platforms`（mock/slack/qq）、`policyPacks` 和 `enableDreaming`。明确给出绝对目标目录和 `apply: true` 后才会调用 `azimuthctl init`，不传强制覆盖参数，随后检查 0700/0600 权限并运行 doctor。将 `CORTEX_CONFIG` 指向生成的配置再启动下次会话；Slack、QQ 凭据单独配置。
3. **azimuth_control** 支持 `packs`（可传策略包 id 查看正文）、`dream_status`、`dream_plan`（必传任务 id）、`plugins_list`、`events_list`、`events_publish`。事件发布需具备服务身份；传入含 `event_id/type/subject/payload` 的 event 对象。一次发布结果不确定时不会再次发送。

在 profile 的 `cordis.patch.yml` 可配置：

```yaml
- id: azimuthd
  config:
    apiUrl: http://127.0.0.1:18184
    enableTurnCritic: false
```

任务地址优先使用 `AZIMUTH_TASK_API_URL`，其次为插件配置、`AZIMUTH_API_URL`、本机默认地址。远端认证请用 HTTPS；凭据由宿主注入（`AZIMUTH_TASK_TOKEN` 或 `AZIMUTH_SERVICE_TOKEN`）。受管插件目录使用当轮租约查询。独立 CLI 在 DSH 本机运行，支持 `pluginsDir` 和 `dreamConfig`。

非完全访问模式遵守 DSH 单次调用审批。不要在不受信任的 profile 中启用此宿主管理插件；Azimuthd 公开／桥接环境不注册。可选 critic 只对当前轮的空答复提醒一次，不判断答案真假；卸载后不再监听。源码测试和隔离实装命令见英文说明。

## 原生会话融合

在 Core 配置本地 Surface 后，可在 DSH profile 中启用：

```yaml
- id: azimuthd
  config:
    attachSurface: true
    attachMode: auto
    surfaceName: dsh-web
    injectContext: true
```

`attachSurface` 默认 `false`，`attachMode` 默认 `auto`，`injectContext` 默认 `true`。设为 `manual` 后可用 `azimuth_attach` 按会话挂载，`azimuth_detach` 在当前原生轮次持久结束后释放写锁。`surfaceTokenFile` 可指定权限为 `0600` 的 Surface 凭据文件。Surface API 必须位于本机回环地址。Owner 操作还需要 Core 信任该 Surface 上报的 owner 主体。

融合会话在首步提示词组装时获取 Core 的当前上下文，同时保留 DSH 原有 persona 和文档。模型可凭本轮权限使用 `azimuth_send`、`azimuth_history`、`azimuth_preferences` 和 `azimuth_watch`。Core 历史包括已接纳输入、已结算回复和已确认展示，本地独有历史仍可通过 DSH 查看。同一条提醒在 `azimuth_watch` 与 DSH `dsh-tool-schedule` 中选一个。Core 断连时本地对话继续，协作工具需恢复本轮权限后使用。

Web 就绪后，插件在 `CORTEX_DATA_DIR` 下以 `0600` 写入 `dsh-web-<profile>.runtime.json`，退出时清理自己的记录。Web 认证 URL 和浏览器 Cookie 属于 owner 个人凭据，请勿分享或写入消息与日志。将 Web 配置为 `printUrl: false`，避免服务日志记录认证 URL。公开、半公开和桥接环境不挂载插件。

旧自动化仍调用 `cortex_*` 时，请在**首次加载新版插件前**设置 `legacyToolAliases: true`；默认是 `false`。新自动化应直接使用 `azimuth_*`，以便后续移除旧别名。

## 可选 npm 自动更新

在 `cordis.patch.yml` 已有 `azimuthd` 插件的 `config` 下加
`autoUpdate: true`（默认关）。可选 `autoUpdateIntervalHours`（1–168，默认
24）、`autoUpdateScope`（`stable`、`minor`、`patch`）、
`autoUpdateProfile`（通常自动推断）和 `npmRegistryUrl`（HTTP(S) origin）。
更新通过 `dsh plugin --profile <name> add` 安装固定正式版，并使用 Linux
`flock`；不重启当前会话。跳过 `desktop`、公开／半公开和托管任务。
`AZIMUTHD_NO_AUTO_UPDATE=1` 停安装，`AZIMUTHD_NO_UPDATE_CHECK=1` 停注册表探测。
用 `azimuth_status` 或 `azimuth_control update_status` 查看本地、远端版本及漂移。
