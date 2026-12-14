# Cortex 当前架构合同：逻辑归属与运行生命周期分开

## 适用范围与依据

适用于Cortex源码的开发、集成、维护及部署，跨Slack频道和执行harness。不是新全局角色设定，也不是偏好学习的保存目标。当前owner要求、项目任务书和适用授权优先；原始偏好继续由偏好系统维护。

## 已确认行为与责任边界

- 低变化的上游监听和可靠入队具有稳定、独立的进程与部署生命周期。Core、harness、业务逻辑或IM呈现更新，不连带关闭未变更的监听连接。
- 下游暂停、更新或不可用时，监听端继续可靠保存新输入；恢复后按原生身份交接、继续消费。确认消费之前由队列持有责任，不能把连接成功、HTTP入口稳定或后继消息成功视为先前输入已经保存。
- 代码可以归同一仓库和平台分包管理，但同包/统一管理不意味着同进程、同状态职责或同更新频率。进程、消息与队列也不因“独立”而重复复制。
- Core持有会话、执行及交付状态；harness适配具体执行后端；IM适配平台协议与呈现。上游监听的稳定生命期不与这些可更新实现绑在一起。
- 保留在途执行、媒体处理、后台评审、控制能力及尚未完成的交付责任。具体接口兼容与原生身份由原任务约定，不能为了迁移更换任务身份或批量重跑旧业务。

## 当前对应实现

- QQ：QQ 监听进程拥有OneBot连接；现有Gateway拥有可靠消息与消费者游标；QQ业务宿主在Core持久接收后确认消费。监听不导入Core Store或Core运行时。
- Slack：Slack 监听进程拥有Socket Mode连接，原生事件先提交临时待消费队列再ACK；业务宿主经本地UDS接收，确认持久接收或按规则忽略后退出暂存。队列不等模型执行完才删除，不长期归档已消费原文。
- Slack模态交互保持其原有即时响应/表单验证通路，经本地转发返回真实ACK payload；不能用普通消息的延迟消费承诺冒充平台短时效交互能力。

## 变更时如何核对

沿真实输入检查谁在接收、谁已可靠保存、谁尚欠消费确认，分别核对上游和下游停止/更新时的行为。部署影响分析依据实际启动依赖，而非包名或功能表象。

修改共享状态、harness或业务呈现后，监听的依赖闭包和实际PID应保持不变；测试下游停止时产生新输入、恢复后消费，以及必要的重交身份与退出暂存。单次双接交接、单测通过、健康200或connected仅证明各自覆盖的部分，验收继续检查用户最终获得的结果。

该合同不把某个固定拓扑、并发阈值或特定中间件当成通用要求。实际需要修改稳定监听/队列本身时，另按其真实依赖与交接责任设计换代。

## Local activity and outgoing retry settings

The Core service creates an owner-only activity credential in its state
directory (`activity.token`, or the configured `activity_token_file`).
The local platform adapters use it for activity snapshots, SSE and group
idle/busy reads. Neither a task lease nor a loopback connection alone gives
access to the cross-session stream. Do not put this credential in agent
workspaces or environments. Upgrade Core and the activity readers together.

`outbox_max_attempts` defaults to 20. Set a positive integer globally or a
map such as `{"default": 20, "qq": 40}`. This controls ordinary retryable
failures; ambiguous native writes retain the separate reconciliation window
and readback-only behavior. Exhaustion is terminal and retains the underlying
failure code and original request identity for diagnosis.

For public media, native reads stay beneath the session's workspace. For
semi-public media, an operator can also set the Core host's
`workspace_data_root` (`qq_work_data_root` is accepted for existing hosts).
A workspace's `data-workspace` alias may name only the directory with that
workspace's name under the configured root. Both the alias and that directory's
direct path work; symlinks below either permitted root are not followed.

An already shared media directory can also be registered in the host setting
`semi_public_media_roots`, keyed by `platform:channel`. Each entry names the
exact source `workspace` and an `aliases` map from workspace-relative symlink
names to their exact absolute directory targets:

```json
{"semi_public_media_roots":{"qq:123":{"workspace":"/work/group",
  "aliases":{"reference/pictures":"/srv/shared/pictures"}}}}
```

This is an outbound read grant for that semi-public binding only. It applies
to the registered alias and its direct target spelling while the configured
link is present. Neither the request nor a renamed or replaced link can grant
another directory; descendant symlinks are not followed. Both `finish`
operations validate all attachments before writing any Outbox parts or
claiming the final request key, and transport rechecks authority when opening.

## Worker spin guard

The optional LivePolicy field `worker_spin_guard` is a whole object at
defaults, platform or target scope (most specific wins). Example merge patch:

```json
{"groups":{"example:room":{"worker_spin_guard":{"mode":"observe","errors":6,"context_percent":85}}}}
```

Use `azimuthctl policy schema`, `explain`, `patch` and `rollback` for CAS edits.
Each sample reads the hot policy; no restart is needed. Modes: off, observe
(metrics only), steer (default), steer_and_interrupt. Missing configuration
never enables interruption. An inherited steer_and_interrupt acts as steer:
only a current explicit target setting can enable interruption. Inspect active sessions with `azimuthctl inspect`
or the authorized context status API. No command or result text is stored
in the turn's spin metrics. Drivers without native samples need no changes.

A repeated failure streak of 4 or consecutive failures of 8 qualify. The
density alternative needs at least 25% errors overall, 6 failures in the
last 16 calls and a recent peak context ratio of 85% (or 8 failures at
50%). Mixed batches count once for advisory purposes. One nudge per turn
is the cooldown. Persistent errors after the nudge warn an armed child
watch once without consuming it. Without steer support, qualifying
telemetry can warn immediately. Interruption requires a native steer
receipt and 12 further consecutive identical command failures with exact
results and matching native starts after that receipt. Missing start evidence
is advisory only. No clock, usage or step threshold interrupts a turn. The adapter
requests native cancellation; only a terminal interrupted response closes
custody, with the normal consumed/unconfirmed input reconciliation.

## Core authority ledger (schema 18)

An incoming managed input publishes provenance when its turn or steer binds.
Outbound C2C reads the source's persisted session and turn authority, never
walks earlier deliveries. Workers receive a task grant by reference. They
can decline to exercise it or relay it with `narrow: "readonly"`; they cannot
change its reference, lift that narrowing, or edit the issuer's grant.
An authorized formal lead handoff moves the writer, not the original issuer.

Use `GET /cortex/v1/grants/current` with the current task credential to read
the live task and standing projections. An issuer uses `POST` on the same
path with `{"summary":"…","scope":{"operations":[…],"targets":[…]}}`
or `{"revoke":true}`. A native Owner in a private binding can explicitly
send `!grant standing {"service":"registered-name","summary":"…","scope":{"targets":["platform:channel"],"operations":["integration"]}}`
or `!grant standing {"grant_id":"sg_…","revoke":true}`. An installed service
registration grants no worker authority by itself. The default standing
table is empty.

A semi-public input outsourced by the router keeps its original target and
audience in the host ledger, across grants, C2C and handoffs. Services making
source-based ACL decisions must read `grants.source_scope` (or the host's
current task projection), not infer authority from the worker's route.
The original group receives a host-authored receipt rather than private
model output; forwarding to other targets requires a verified private
same-owner binding.

An approval requires a native challenge. The broker never wraps arbitrary
host commands in an approval gate. The native transport receives a single
allow/reject decision even if the Owner also chooses to remember the exact
request in the task grant or a standing grant. Grant changes publish a
standard `standing_grant.changed` event; no Surface rendering change is needed.
