# 事件 API 与 CLI

[English](events.md) · [中文文档目录](README.zh.md)

生产者发布一条事实，包含来源、类型、主题、JSON 载荷和稳定的事件 ID。Azimuthd 保存事件，并可为匹配且有权的订阅方将输入入队。订阅归属于一个已有会话，不会授予访问新来源的权限。重试时沿用同一来源和 ID。

```sh
azimuthctl events schemas --json
azimuthctl events subscribe --db ./demo/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
azimuthctl events publish --db ./demo/core.sqlite3 --source sample --type dream.run.completed --subject docs --payload '{"result":"example"}' --event-id run-example
```

后两个例子要求可信的本地数据库和已有的 `worker` 会话。Python 集成可以实例化 `cortex.events.EventClient(store=store, source="sample", session_id="worker")`，然后调用 `publish`、`subscribe`、`subscriptions` 或 `cancel`。远程访问时，让 CLI 指向有权访问的 `--api-url`；生产者用服务凭据，订阅方用当前任务租约。另见[子系统参考](cortex/unified-subsystems.zh.md#事件)。
