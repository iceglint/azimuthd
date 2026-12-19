# 声明式 Dreaming

[English](dreaming.md) · [中文文档目录](README.zh.md)

Dreaming 将增量证据交给任务处理，分五步：

1. **探查：**从上次游标之后收集增量。
2. **准入：**没有增量、目标仍在运行、处于冷却期或日额度耗尽时，在调用模型前停止。
3. **派发：**通过 Task API 或配置的回调运行隔离的工作进程。
4. **报告并提交：**保存 JSON 和 Markdown；成功后才推进游标，并保留此前游标供回滚。
5. **摘要：**产生简短摘要和结构化生命周期事件。

`project` 模板读取 Git 工作树，`preference` 读取 SQLite 中待处理的行，`group_memory` 读取指定群的只追加数据源。先运行 `azimuthctl init --enable-dreaming`，再编辑生成的 `dreaming.json`：

```json
{
  "jobs": [
    {"id": "docs", "template": "project", "path": "workspace", "cooldown_seconds": 3600}
  ]
}
```

路径以配置文件为基准；此例要求 `workspace` 是 Git 工作树。可用 `azimuthctl dream list --config dreaming.json` 和 `azimuthctl dream plan docs --config dreaming.json` 查看；`azimuthctl dream run docs --config dreaming.json --dry-run` 同样只读。

运行器设置、状态、结算与回滚见[子系统参考](unified-subsystems.zh.md#dreaming)。初始化和生成计划不会自动调度任务；回滚游标也无法撤销外部副作用。

## 开箱参考预设

`azimuthctl dream presets` 列出五项模板。 `starter` 包含会话摘要
（`session-digest`）、工作区整理（`workspace-tidy`）、偏好归并
（`preference-grooming`）和群记忆（`group-memory`）；工具复用巡检
（`tool-reuse-harvest`）可单独选用。

```sh
azimuthctl init --enable-dreaming --dream-preset starter
azimuthctl dream plan --config cortex-data/dreaming.json session-digest
azimuthctl dream run --config cortex-data/dreaming.json session-digest --dry-run
```

省略 `--dream-preset` 仍生成空任务。也可用
`azimuthctl dream init --preset starter --output dreaming.json` 另存参考配置；
默认相对输出文件查找 `core.sqlite3`、`workspace` 和 `group-history.jsonl`。
可传 `--core-db`、`--workspace`、`--group-history` 自定义。会话类模板
只读取已完成的私有轮次，偏好归并也可另配 `buffer`。参考源尚不存在
（或 Git 无提交）时没有增量；源存在但损坏会报错。Git 只比较配置工作区（可为仓库子目录）的已提交变更，路径相对于工作区，
mtime 仅作线索；群记忆应指向唯一对应的群历史。

生成和干跑不会派发模型或安装定时任务，预设不填 API 派发目标。
正式运行前请核对来源与目标，再配置已授权的执行器。可参考
[`deploy/standalone`](../deploy/standalone/README.zh.md) 的 cron/systemd user timer，
示例默认不启用。

### 可选的 QQ 成员偏好归并

半公开 QQ 群或启用成员上下文的公开 QQ 群，可在成员交互回合当场写入本人偏好，不依赖 Dreaming。
使用 `group-profiles-v1`（含旧格式声明）的部署，可让宿主侧任务调用
`azimuthd.surfaces.qq.gateway.protocol.preference_dreaming.consolidate`。先读取该成员及修订号，
再按交付形态／解释深度／遇阻呈现提交经证据核对的同义键；目标轴已有
待合并试行项时，把轴键也加入该组。两条不同的成员消息相互印证时可升档；
任务可传入相矛盾的键和可选的陈旧截止时间。归并不覆盖已确认条目和本人撤销，
修订冲突须重读重判。软件不默认设过期天数、不新增定时器，也不猜测语义等价。
仅使用旧 `AGENTS.md` 的工作区仍可当场写入，不运行此批处理。

## 用命令行管理偏好

`azimuthctl pref` 管理本机磁盘上的偏好，不占用会话内存配额命令
`azimuthctl memory`。不指定 `--root` 时搜索当前状态目录；同时发现多个库时，
用 `--format domain|legacy` 或直接用 `--root` 指向目标库。

```sh
azimuthctl pref list --root ./state --source legacy
azimuthctl pref show output-style --root ./state/memory --scope common --json
azimuthctl pref set --root ./state/memory --scope common --key output-style \
  --text '先说结论' --why '统一输出顺序'
azimuthctl pref history --root ./state/memory --limit 5
azimuthctl pref rollback --root ./state/memory --to 1 --scope common --key output-style
```

- 写入默认标记为 `backend`，可用 `--source immediate|dreaming|backend` 覆盖。
  `--actor` 默认是本机运行账号，可显式记录操作者；来源和操作者是溯源字段，不授予权限。
  不明来源的旧记录显示为 `legacy`，不自动改写。回滚生成新修订，并保留恢复内容的原始来源。
- 事务库用 `--scope` 选条目所在作用域，或用 `--scopes` 限定发现范围；
  多个同名条目需明确指定。已有 member 库使用原始地址（JSON 元组字符串）；
  布尔、数值等类型的偏好用 `--value-json`，不应转成字符串。
- 旧单源库用 `--scope global|tag:NAME|channel:ID`，亦可用
  `--layer global|tag|channel --target NAME`。不新增标签或频道注册。热卡仍是
  `id/text/sources` 三键；冷卡、修订备份、变更日志另存。若写入意外中断，
  下一次写操作会先完成已准备的修订；若另一旧客户端已经抢先改到新的修订，
  命令会报告冲突，不覆盖该客户端的内容。
- `rollback --to REVISION` 恢复整库；只恢复一个条目时还要给 `--key`，有重名时
  也要给 `--scope`。旧库只能回到已有备份的修订。标准输出默认给人阅读，
  加 `--json` 可供脚本消费。
