# 子系统参考

[English](unified-subsystems.md) · [中文文档目录](README.zh.md)

本页示例均在本地运行。启用策略包、索引插件或声明任务不会授予权限，也不会启动调度器。

## 策略包

`azimuthctl packs list --json` 列出六个内置策略包（`general`、`developer` 与四个模块化策略包）；`packs render execution-closure` 展示原文。会话配置可指定有序列表、`"default"`、`"all"`、`"none"`，也可相对默认集做调整，如 `{"enable":[],"disable":["delivery-readability"]}`。未设置选择器时不会注入新的策略内容；已启用的旧工程方法论保留原有提示块及适用条件。显式选择器覆盖旧配置，隔离上下文不注入策略指导。

## Dreaming

示例 `jobs.yaml`；路径以配置文件为基准：

```yaml
event_db: state/core.sqlite3
jobs:
  - id: docs
    template: project
    path: repo
    cooldown_seconds: 3600
  - id: preferences
    template: preference
    path: candidates.sqlite3
    table: preference_materials
  - id: group
    template: group_memory
    path: group/messages.jsonl
```

项目模板比较提交，列出变更的跟踪文件以及工作树中当前文件距上次修改的时间；文件不存在时为 null。偏好模板要求带 rowid 和 `status` 列、以追加为主的 SQLite 表，新出现的待处理行作为候选。群历史支持只追加的 SQLite rowid 表（默认 `messages`）或每个完整行一个 JSON 对象；请指向目标群自己的数据源。要处理已完成的回合，使用 `probe: session`，将 `path` 指向 Core 库，并可通过 `session_id` 过滤。不论模板，可设置 `session_id` 和 `core_db` 来避免打断目标正在运行的回合；用 `instruction` 覆盖工作进程提示。

```sh
azimuthctl dream list --config jobs.yaml
azimuthctl dream plan docs --config jobs.yaml
azimuthctl dream run docs --config jobs.yaml --dry-run
azimuthctl dream status docs --config jobs.yaml
azimuthctl dream rollback docs --config jobs.yaml
```

用 Task API 实际运行任务时，指定已授权的 `target`、`api_url`，以及用于只读核对结算的本地 `core_db`。凭有效任务凭据，`run` 向新线程发送一次 C2C 请求，初始状态为 **pending**。等工作进程完成通知后再次调用同一个任务，或者等下一次定时运行，结算这一轮。单有投递回执不会推进来源游标。若同步集成本地逻辑，可向 `DreamEngine` 传入 `runner=CallableRunner(fn)`；回调接收本轮请求，返回可序列化为 JSON 的结果，失败时抛出异常。回滚来源游标不能撤销回调的外部副作用。

用 `--state-dir` 选择状态根目录。报告含 JSON 和简短 Markdown 摘要。成功才推进游标，失败或跳过不移动。`--force` 可跳过冷却和按 UTC 计算的日额度，但不会跳过目标仍在运行或无增量的判断。回滚恢复最近一次成功运行前的游标，也可用 `--run-id` 追溯到指定的成功祖先；不会退还日用量。生命周期事件发布到配置的事件库；没有配置时发布到状态目录中的独立总线。

## 插件注册表

将每个宿主管理的清单放到 `PLUGINS_DIR/<directory>/plugin.json`：

```json
{"name":"notes","command":"notes","access":"public","category":"notes","keywords":["search"],
 "operations":{"read":{"subcommand":"find","access":"public","summary":"Search notes"},
               "write":{"subcommand":"edit","access":"private","summary":"Edit a note"}}}
```

宿主从插件清单和可信绑定编译当轮授权，启动前同时核对 `plugin.invoke` 和实际调用形式对应的插件选择器。便携清单对应的 SDK 方法是 `Registry.authorize(command, argv, grant=grant)`。以上面清单为例，`notes find` 对应 `notes:read`，`notes edit` 对应 `notes:write`；首个参数必须是已声明的子命令。

```sh
azimuthctl plugins list --plugins-dir plugins --json
azimuthctl plugins sync --plugins-dir plugins --workspace workspace
azimuthctl plugins verify --plugins-dir plugins --workspace workspace
```

生成目录专供工具卡，只显示工作区各授权共同允许的调用形式。未绑定目录使用安全共享基线（上例只投影 `notes find`，不投影 `notes edit`）。用相同输入运行 `verify` 可发现过期或多余卡片；本机 `list` 只读，能看到未纳入共享投影的调用形式。

如果工作区已绑定到现有安装而当前未选中该安装，运行 `sync` 和 `verify` 时
传入与 `azimuthctl doctor` 相同的 `--config PATH`。宿主根据配置中可读该
工作区的绑定计算共同目录，不用手填授权文件。

## 事件

`azimuthctl events schemas --json` 展示事件信封与标准生命周期类型。以下示例使用可信的本地 Core 存储，且接收会话已存在：

```sh
azimuthctl events subscribe --db state/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
azimuthctl events subscriptions --db state/core.sqlite3 --session-id worker
azimuthctl events publish --db state/core.sqlite3 --source preferences --type preference.revision.committed --subject example --payload '{"revision":2}' --event-id revision-2
azimuthctl events cancel SUBSCRIPTION_ID --db state/core.sqlite3 --session-id worker
```

用 HTTP 时以 `--api-url` 代替 `--db`。发布用 `AZIMUTH_SERVICE_TOKEN`，并遵守服务器的生产者策略；订阅操作用当前任务租约。本地发布使用已有事件总线事务，按订阅匹配并交付到 Inbox。重试时沿用相同来源及事件 ID。

## 已有宿主调度和插件安装

Python 入口改名不迁移宿主状态格式。现有 Dreaming 定时器可以保留命令、状态路径与 C2C 请求键；升级前先更新启动器及其站点扩展。路由、来源及凭据仍由宿主配置掌管。CLI 预览不提交 C2C；正式任务继续使用现有 Core Outbox，并在推进完成游标前写报告。

新插件请查[插件指南](plugins.zh.md)和[入口过渡说明](v090-compatibility.md)。目录投影不授予权限；调用时由宿主检查当前签发的授权。若要回滚到不提供新入口的 Core，先还原自定义启动器。
