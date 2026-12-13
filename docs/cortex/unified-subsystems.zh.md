# 子系统参考

[English](unified-subsystems.md) · [中文文档目录](../README.zh.md)

本页示例均在本地运行。启用策略包、索引插件或声明任务不会授予权限，也不会启动调度器。

## 策略包

`cortexctl packs list --json` 列出六个内置策略包（`general`、`developer` 与四个模块化策略包）；`packs render execution-closure` 展示原文。会话配置可指定有序列表、`"default"`、`"all"`、`"none"`，也可相对默认集做调整，如 `{"enable":[],"disable":["delivery-readability"]}`。未设置选择器时不会注入新的策略内容；已启用的旧工程方法论保留原有提示块及适用条件。显式选择器覆盖旧配置，隔离上下文不注入策略指导。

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
cortexctl dream list --config jobs.yaml
cortexctl dream plan docs --config jobs.yaml
cortexctl dream run docs --config jobs.yaml --dry-run
cortexctl dream status docs --config jobs.yaml
cortexctl dream rollback docs --config jobs.yaml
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

可选策略示例：`{"controllers":{"editor":{"allow":["notes"],"deny":["notes:write"]}}}`。向指定身份的授权可允许它使用 `scoped` 插件，但操作的最低访问等级仍适用，且拒绝规则优先。宿主在选择或启动受信任的执行入口**之前**调用 `Registry.authorize(command, argv, controller_id=..., access_tier=...)`。调用者身份和等级由宿主提供，不从工作区中的目录读取。按操作授权的命令要求第一个参数是已声明的子命令，不能通过别名调用。

```sh
cortexctl plugins sync --plugins-dir plugins --workspace workspace --policy policy.json \
  --controller-id editor --access-tier private --controller-id reader --access-tier public
```

按对应顺序传入工作区的所有身份和等级。生成目录会整体替换，只用于存放编译出的工具卡；只显示所有身份共同可用的调用形式，不复制未经筛选的宿主说明。用相同参数执行 `verify` 检查过期或多余的卡片，或执行 `list` 只查看计算出的目录而不写入。

## 事件

`cortexctl events schemas --json` 展示事件信封与标准生命周期类型。以下示例使用可信的本地 Core 存储，且接收会话已存在：

```sh
cortexctl events subscribe --db state/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
cortexctl events subscriptions --db state/core.sqlite3 --session-id worker
cortexctl events publish --db state/core.sqlite3 --source preferences --type preference.revision.committed --subject example --payload '{"revision":2}' --event-id revision-2
cortexctl events cancel SUBSCRIPTION_ID --db state/core.sqlite3 --session-id worker
```

用 HTTP 时以 `--api-url` 代替 `--db`。发布用 `CORTEX_SERVICE_TOKEN`，并遵守服务器的生产者策略；订阅操作用当前任务租约。本地发布使用已有事件总线事务，按订阅匹配并交付到 Inbox。重试时沿用相同来源及事件 ID。

## 已有宿主调度和插件安装

以上可移植命令不会迁移已有宿主状态格式。现有 Dreaming 定时器可以保留命令名、状态路径和 C2C 请求键。启动器先用宿主管理的 v1 JSON 配置调用 `cortex.dreaming.deployment.configure(path)`，再调用 `project_cli`、`preference_cli`、`document_cli` 或 `link_audit` 的 `main()`。配置掌管路径、路由身份、模型、项目声明和维护提示；代码未嵌入生产配置。文档任务先运行确定性检查，再做语义处理。CLI 预览不会提交 C2C。正式定时流程通过已有 Core Outbox 投递展示消息或 C2C，并在推进完成游标前落报告，不额外合成可移植任务的生命周期事件。

已经采用 v1 宿主插件清单（`schema_version`、可执行 `commands` 及 oneshot 或 daemon `runtime`）的部署，用 `cortex.plugins.host_registry` 判断准入，用 `cortex.plugins.workspace_index` 生成已有格式的 Markdown 卡。`cortex.plugins.admin_cli.cli` 显式接收宿主工具、状态、网关与启动器路径；同步时先计算工作区所有绑定身份的共同操作，再生成卡片和启动器。生成动作本身不会授予权限。两种清单共用授权原语，但各自保留等级语义：现役 v1 对非公开调用者采用同一默认访问门槛，可移植格式则区分 `semi_public` 与 `private`。两者均是拒绝优先，显式授权不能绕过操作的最低访问等级。

宿主服务客户端通过 `cortex.plugins.client.configure_client` 接入已有网关和受管理的 HTTP 传输，并用 `cortex.plugins.service_cli`、`cortex.plugins.client` 中共用的参数、派发及工作区文件处理。服务专属的命令 schema 和凭据仍由部署掌管。迁移时先发布 Core，再将已有启动器切到这些入口；回滚时先撤回启动器变更，再回退 Core。
