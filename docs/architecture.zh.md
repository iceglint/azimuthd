# 架构

[English](architecture.md) · [中文文档目录](README.zh.md)

Azimuthd 是公开发行名。源码和 wheel 仅提供 `azimuthd` 命名空间。新集成使用
`azimuthctl`、`azimuth-task`、`/v1/*` 和 `AZIMUTH_*`；仍可用的旧协议与命令见
[过渡指南](v090-compatibility.md)。

```text
azimuthd.tools   内置本地 CLI 工具；不导入 Core、驱动或适配器
azimuthd.router    稳定监听、后端排空和连接级重连；不导入平台适配器
azimuthd.im     持久收件；不依赖适配器或 Core
azimuthd.core    路由、存储、提示组装、工作进程、事件及插件 API
azimuthd.harnesses   按 Core 契约接入原生执行后端
azimuthd.surfaces.slack     Slack 接收、绑定和交付；依赖 Core 与驱动
azimuthd.surfaces.qq        OneBot 传输、绑定和交付；依赖方向同上
dsh-plugin       独立 ESM 包，通过 CLI 和 HTTP 调用，不访问 Python 内部实现
```

代理在旧后端排空时暂挂新请求，后端就绪后重连 SSE。它不重建事件，
也不通过 `Last-Event-ID` 补发事件；任务持久状态和平台交付回执由 Core 维护。

Core 不导入 Slack 或 QQ 的实现。适配器通过 `azimuthd.platforms` 入口点向 Core 声明平台扩展。`PlatformAdapter` 可以提供路由校验、消息根绑定、原生会话续接、集成绑定和调度回调。传输层各自实现发送与查询，返回检查点或原生确认回执。平台协议和呈现逻辑留在适配器。

## 消息保管、执行与交付

监听器可以独立于可重启的业务工作进程运行。上游队列保管输入，直到下游确认已持久接收；传输 ACK 不等于模型已看到输入。SQLite Inbox 按来源身份去重，只有拿到执行后端的消费证据才将暂存输入标为已消费。路由决定工作区、执行后端和策略包；PromptPlan 让最终组装的提示上下文可查。

回合终态和 Outbox 入队在同一个事务内提交。交付进程逐段记录检查点；传输支持读回时，可据此核实结果不确定的操作。终端回执只证明本地已呈现，不能当作远端消息回执。

## 资源与任务唤醒

工作进程可以声明内存预算并向共享池申请调整。额度分配和进程限制由部署的资源后端决定；本地 Mock CLI 不启动共享内存管理器。Core 会持久保存定时器、服务状态或子会话条件，当前回合可先结束，不必轮询等待其他进程。唤醒需要托管的工作进程和调度器，仅运行本地对话不会启动它们。

另见[子系统参考](unified-subsystems.zh.md)和[发布规范（英文）](RELEASE-SPEC.md)。

## 场景模板、启动与职责

五种场景模板共用一份由路由生成的启动计划，`init`、`doctor` 和 `up`
读取同一结构。Slack 源监听独立于业务宿主；QQ 网关可以在下游暂停时继续保管输入。
进程存活、平台连接、原生交付回执互不代替。可选渲染器失败时降级为文本，不联动重启 Core。

Azimuthd 专注 L3/L4 多 IM 持久控制面：收发托管、
[活体分层沙箱](qq-public-sandbox.md)、记忆和授权，不自研第一方 L2 Harness。
只接模型 API 可优先选 OpenCode、Claude Code、Codex CLI 或 DSH。
参见[新 IM 适配器契约](writing-im-adapters.md)。
