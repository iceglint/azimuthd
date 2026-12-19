# Codex 目录  →  QQ 通知和共用降级排序

`model_catalog_watch` 读取一次目录，在同一 watcher 锁下分别推进两条链：
QQ 收到原生回执才更新通知快照；`model_order` 另在策略锁下更新能力和存活顺序，
把待排位版本提交到 Cortex C2C。任一支失败不阻止另一支尝试；健康记录列出
`notify` 与 `observe`，并在任一确定失败时保留失败退出。排位由目录变更触发，
不随定时探针例行唤醒模型。

排位以目录 revision 和尝试号作请求键。API 超时记为 `receipt_pending`，不把
一次未知回执判为探针失败；下次按同一个键查原回执，未知交付由 Core Outbox 续接。
已送达且 Inbox 实际失败或中断，才沿用退避在原 Slack 线程续办。Inbox 正常完成而
策略仍待更新时，`health.json` 的 `observe.delivery.state` 显示 `awaiting_order`；
此时应查看候选并由已有权限的操作者应用，不再重发同一排位任务。只有匹配版本、含
每个当前模型且不重复的 `set-order` 才会清除 `ranking_pending`；最终文本、
HTTP 202 和探针 `ok=true` 都不代表共用顺序已生效。

迁移保留 `policy.json` 和 incident intake；退役 outbox 的 ID 与
`management_source` 在首次观察时退出策略。新的定时入口直接调用同仓管理模块。
`python -m azimuthd.surfaces.slack.product.models.model_order` 是正式入口；原部署 `order_cli.py` 和 Slack
`model-order-entry.py` 由宿主配置为该入口的兼容别名，不再装载旧适配器。
旧队列仅作历史核对。

## 注册并核验

在服务用户下用任务确认的专用 Slack 频道注册独立服务。该身份只可向配置的
Slack 频道发 C2C，并查询自己的投递；不是任务租约，不继承其他服务权限。

- `python -m azimuthd.surfaces.slack.product.models.model_order enroll --config CONFIG --channel CHANNEL` 查看计划；首次迁移先加
  `--apply --prepare-only` 声明服务但不签发凭据。
- 通过集中集成部署，核对 message backend 实际加载含 scope 限制的提交，再在
  已部署版本执行同一命令加 `--apply`（不加 `--prepare-only`）创建专用凭据。
- 运行正常的 `cortex-model-catalog-watch.service`。检查 oneshot 退出、当轮
  `health.json` 与探针；按 `python -m azimuthd.surfaces.slack.product.models.model_order status` 回执核对 Slack
  线程、Inbox 消费和 `ranking_pending=false`，并通过 QQ 原生消息 ID 回读文案。
