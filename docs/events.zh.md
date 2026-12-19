# 事件 API 与 CLI

[English](events.md) · [中文文档目录](README.zh.md)

生产者发布一条事实，包含来源、类型、主题、JSON 载荷和稳定的事件 ID。Azimuthd 保存事件，并可为匹配且有权的订阅方将输入入队。会话决定投递位置，不代表管理权。在任务 API 中，只有创建者或 Owner 可以管理普通订阅和定时器，主帖接棒不改变归属。订阅不会授予访问新来源的权限。重试时沿用同一来源和 ID。

```sh
azimuthctl events schemas --json
azimuthctl events subscribe --db ./demo/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
azimuthctl events publish --db ./demo/core.sqlite3 --source sample --type dream.run.completed --subject docs --payload '{"result":"example"}' --event-id run-example
```

后两个例子要求可信的本地数据库和已有的 `worker` 会话。Python 集成可以实例化 `azimuthd.core.events.bus.sdk.EventClient(store=store, source="sample", session_id="worker")`，然后调用 `publish`、`subscribe`、`subscriptions` 或 `cancel`。远程访问时，让 CLI 指向有权访问的 `--api-url`；生产者用服务凭据，订阅方用当前任务租约。另见[子系统参考](unified-subsystems.zh.md#事件)。

## 阻塞等待与拍板

终态默认保留 24 小时，未领取结果继续固定引用。普通广播默认不阻塞。
单次等待支持 one、any、all、fail_fast；timeout_at 为 Unix 绝对时间，只报告已完成与待完成成员。
不同作业实例用不同 subject，监视子帖用 run_id 区分返修波次。Linux 示例：

```sh
python -m azimuthd.core.host.lifecycle.job_runner ./demo/core.sqlite3 worker task1 -- echo done
azimuthctl events wait --db ./demo/core.sqlite3 --session-id worker --spec '{"wait_key":"join","subject":"task1","types":["job.completed","job.failed"]}'
azimuthctl events ack --db ./demo/core.sqlite3 --session-id worker --spec '{"subscription_id":"上一步返回的ID","claim_generation":1}'
azimuthctl events health --db ./demo/core.sqlite3 --session-id worker
azimuthctl wakeups audit-zombies --db ./demo/core.sqlite3
```

收到 ready 并消费后，以实际返回的 ID 和代际确认；断线重用原参数领取。yielded 表示对话优先，原订阅改为异步投递，无需重建。
Harness 失败后用原键重连。若已开始新波次，恢复旧等待时须带上 events health 所列旧波次的 resume_run_id（值取 run_id）；选择器里的 run_id 仍表示被监视的子帖波次。
创建等待点使用 POST /v1/waitpoints；回调凭证仅创建时返回，须保密。
拍板卡用 kind=decision 自动阻塞，卡片端核实 Owner 后回调 decision.resolved，copy_parent=true 可向同权限私域父帖静默抄送。
job.publisher_lost 只表示本机观察者已退出，不能据此判断远端失败。详见[回调契约](events.md#blocking-waits-and-callbacks)。
