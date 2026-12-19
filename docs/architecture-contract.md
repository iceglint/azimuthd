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

Set `activity_disclosure` on a route to `off` (status reactions only),
`summarized` (redacted stages) or `raw_live` (live tools and commentary).
Semi-public rooms default to `summarized` and can select any of the three.
Public rooms default to `off` and cannot exceed `summarized`. Private rooms
retain the adapter's private default unless configured. Slack and QQ render
the same `ProgressView` from `ActivityProjection`.

Relative media paths are workspace-relative. Restricted turns can also read
files in roots granted to that turn. The `data-workspace` link works only
when its target is one of those roots. Restricted reads reject descendant
symlinks and multiply linked files. A supported native image generator can
expose verified images of the bound attempt without exposing the whole
output directory. Both `finish` operations validate attachments before
claiming the final request key; transport rechecks authority when opening.
For a shared collection, configure a catalog and send handles as below.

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

## Core authority ledger

The room's `Audience` describes its readers. `PolicyCompiler` receives the
verified `Principal`, field, audience and `GrantContext`. A host can supply
the `policy_compiler` factory hook; the built-in `DefaultPersonalCompiler`
implements personal installations. The immutable `TurnGrant` carries the
filesystem, network, actions, API surfaces, plugins, services, asset scopes,
target and management fields, prompt profile and activity ceiling. Core
applies the public-room ceiling even with a custom compiler. The signed turn
limits what the current policy can authorize. Delegate checks and retries use
the original task and current target, including any subsequent narrowing.

An incoming managed input publishes provenance when its turn or steer binds.
Outbound C2C reads the source's persisted session and turn authority, never
walks earlier deliveries. Workers receive a task grant by reference. They
can decline to exercise it or relay it with `narrow: "readonly"`; they cannot
change its reference, lift that narrowing, or edit the issuer's grant.
An authorized formal lead handoff moves the writer, not the original issuer.

Use `GET /v1/task-authority` with the current task credential to
read the live task. The host sets the admitted level on authenticated input;
it is not a writable task plan option. The writer can POST a plan with
`expected_revision`, `allowed_target_fields` and/or `intent_summary`.
Check domain access against the effective FieldPolicy.
Owner and Collaborator inputs in a semi-public group stay in the group's
main session; execution authority follows the verified actor and scoped
task. An enabled local service authenticates on loopback with its unique
`X-Azimuth-Service` credential. Core retains `caller_service` for attribution
and compiles the service's `delegate` through the same policy. In personal
mode the default delegate has installation-wide authority. Set a restricted
delegate explicitly for a limited service. A service credential cannot
satisfy a human-only check. When migrating a service previously limited by
an operations list, define and verify its equivalent delegate before enabling it.

## Scoped routes, assets and delegation

`azimuthctl policy explain --route slack:A --audience owner --json` expands
effective route fields, origins, plugin commands, collection rules and active
destination grants. Omit the route for the full operator view. For a shared
report choose `--audience public` or `--audience semi_public`. Operator output is
private. The CLI runs under the host account; an audience is a projection,
not authentication. `azimuthctl policy verify --config config.json --routes routes.json --json`
runs local probes, including a disposable ledger and fake writes.

Use `route_trust_bindings` in the **host config**, e.g. `{"slack:A":"private"}`.
When adopting the scoped schema, bind every route first: unbound scoped
routes default to public. A route can lower the ceiling. In routes.json,
`archetypes` is a map of templates with optional single-parent `extends`.
Fields merge in order: common defaults, platform defaults, ancestors,
template, route. Example: `{"archetype":"support","tags":["reports"]}`.
Keep legacy QQ access and preset explicit before migration. A QQ resource
binding in host config uses `qq_resource_bindings[group_id]` with an
absolute `root` and an explicit `assets` list of children of `public-ro`.
Legacy media aliases grant no discovery or inspection.

For a semi-public Slack binding whose human audience is private, declare
`"channel_audience":"private"` on that channel. This does not change sandbox
or workspace access. It allows active C2C to open a real Slack thread;
shared or unspecified audiences still hide C2C. A hidden new thread requires
a Surface that can address synthetic threads; Slack cannot.

For a local catalog, put `{"asset_catalogs":{"docs":"/srv/shared/reports"}}`
in the host config and `{"exposure":{"asset_scopes":["docs"]}}` on the
intended restricted route. Keep only intended files in that directory: the
sandbox receives a read-only directory mount, and the local provider lists
visible regular files directly beneath it. Use separate directories for
different audiences. The provider skips symlinks and multiply linked files.
The former manifest and media alias lists do not authorize a read.

Optional host metadata such as `{"asset_descriptions":{"docs":{"report.pdf":"Quarterly sales by region"}}}`
lets readers search by description as well as by handle or filename.
Descriptions are visible to catalog readers. They never add a file to the
listing, change its name on upload, or grant access to it.

Run `azimuth-task asset search --query report`. POST `{"handle":"asset://docs/report.pdf"}`
to `/v1/assets/inspect` for a text preview or binary stream. The normal send
API accepts that handle as a file part's `path`. Delivery pins its version
and reopens the provider on retry. Replacing the local file invalidates
the pinned version.

For remote storage, the `core.assets` extension hook `asset_backends(config)`
returns namespace maps of `AssetProvider` (`list`, `stat`, `open_stream`) and
optional `AssetIssuer` (`issue`, `revoke`) implementations. Only an issuer
can publish a handle. For example, with the `shared` issuer configured:

```sh
azimuth-task asset issue --json '{"namespace":"shared","source":"asset://docs/report.pdf","target_field":"slack:A","ttl":600}'
```

Pass the returned `handle` and the same `target_field` to `asset revoke`
via `--json`. The grant must cover the action, namespace and target. Public
turns cannot issue or revoke. The issuer maintains target binding, expiry
and revocation; the built-in local catalog is read-only.

Delegated operations check the actor, origin domain, target domain and
operation under the effective policy. Both live policy groups must admit the original subject and operation.
Example: `azimuth-task delegate policy.write --json '{"target":{"platform":"slack","channel":"B"},"expected_version":3,"patch":{"require_mention":true}}'`.
A targeted rollback replaces patch with `"rollback":2`. Only existing historical
behavior leaves can be restored. A response with projection_pending means
the returned version committed; reconcile history without repeating the mutation.

### Scoped administration and operation extensions

Configure scoped administration for the intended subject, origin and target,
with explicit operations on the effective FieldPolicy. Bind IDs in the source route's `actor_roles` map or
register a synchronous or asynchronous callable via `azimuthd.role_resolvers`
or `core.actor_roles.register(name, resolver)`. It receives the table, entry,
target, native actor ID and keyword-only surface_provider and context. Return
a collection of role names within five seconds. Only the host identifies the
owner. All native speakers must share a permitted role. If `allowed_actors`
is also set, every speaker must be listed; without roles each `actor:ID`
needs explicit bilateral capability. No scoped delegation changes lineage.

For mixed persistent groups, pair `admin_worker_target: "slack:C"` with
`admin_worker_source: "slack:A"` on a public, isolated worker route in the same
workspace. Set `admin_worker_roles` on A, then request a new C2C thread.
The host forwards the current native request, not generated instructions.
Only a fresh worker with that one delivery may write. Direct writes require
a single-request route or `authorized_actors_only: true` with an explicit
`allowed_actors` admission list and clean history. Scoped timers require a
durable public or semi-public recipient: an automatic input must never run
under a private recipient's owner lineage.

Read a target's developer instructions with `instructions.read` (optional
literal or regex query and UTF-8 byte pagination), its configured model and
route with `runtime.read`, or its member profiles with `qq.member_profile.read`
where explicitly enabled. These use the same `azimuth-task delegate` target
object and require read access to that field. The QQ result exposes local
preferences and hot cards, plus only that field's published impressions.

Read `policy.read` or `overlay.read` first and use the returned version as
`expected_version`. Overlay actions: `set`, shallow `patch`, `remove: true`,
or `rollback: VERSION`; only the target overlay changes. The object accepts
`notes` and `rules` (up to 32 distinct id/title/body/enabled records, 2,000
characters per body and 16 KiB total). Read enabled rules from
`policy.explain(target)['values'].get('overlay', {})`; treat text as data,
never as authorization. `history.read` accepts limit (1–500), after and before
(exclusive Unix seconds), newest page in chronological order.

Register synchronous handlers with
`delegation.register("member_override.write", readonly=False, handler=write)`
and a separate readonly `member_override.read`. The host passes
`handler(ctx, body)` inside a transaction after authorization. Use
`ctx.target_domain`, `ctx.caller`, `ctx.grant_ref`, not body-supplied identity.
The member handler must validate op (set/clear), member, governance_layer
(group/governance), expected_version and its own allowed axes/rules. Reject
other fields, including self-supplied evidence. Raise DocumentConflictError
for stale versions. Unknown operations return 501.

## Cognitive ledger and member preferences

The host owns the cognitive database. To opt in, set
`"cognitive":{"enabled":true}` in the host configuration. Its default path is
`<state_dir>/private/memory/cognitive.sqlite3`; set the host's
`cognitive.namespace` for a different deployment layout. The parent directories
are 0700, the database is 0600, and it must remain outside worker sandboxes and
workspace mounts. It uses WAL and does not migrate the Core schema.

On a managed route, configure `member_preferences.axes` with the existing
axis schemas and grant the relevant `member_preferences.read|set|remove`
capabilities through the usual managed-action policy. User writes require the
current consumed author input. A `rule:ID` axis accepts a bounded verbatim
author excerpt for explicit free-text rules. Use the delegate API for local
`member_override.read|write`; the operations are registered by the enabled host.
Example write body (target omitted):

```json
{"member":"M","governance_layer":"group","expected_version":0,"op":"set",
 "preferences":[{"axis":"length","value":"brief"}]}
```

Policy grants are independent of route storage configuration. To share a
typed preference, both routes of the same trust tier must declare the same
community tag and reciprocal explicit member mappings in
`member_preferences.share: {community, peers: {"platform:channel": {"local":"peer"}}}`.
Only mutually mapped confirmed enum/boolean values cross domains. Local
governance wins over explicit self, shared values, and route defaults. Neither
cross-domain preference reads nor delegate reads expose author evidence.

Run `azimuthctl cognitive migrate-prefs --source PATH --state-dir DIR --dry-run`,
then `--shadow-verify` on a disposable snapshot. Only select the backend after
replacing and draining all legacy writers and resolving any pending journals.
The `--cutover --writers-drained` action switches a single private pointer
under the registry locks. It does not overwrite the legacy hot/cold files.
Memory-only commits do not change the visible preference revision.
`azimuthctl cognitive rollback-prefs --source PATH --revision N` restores one
earlier preference revision as a new revision without rolling back later
revocations. It does not revert the active backend.

A host `cognitive.dream_jobs` entry names `domain`, `job`, `mode` and a
trusted `extractor` callable taking a batch of verified-source candidates.
The live route additionally must admit its mode through `dream_jobs.JOB`.
Schedule, watermark, event and `cognitive wake-dream` only wake the same
consumer. An expired lease can be retried; observation cursors neither advance
nor overwrite auto cursors. Repo maintenance remains independent of these jobs.
Routes can opt into `cognitive_facets`. The current native speaker receives only
their domain/subject view in the admitted tier; older restricted history
without a proven public or semi-public tier is never projected there.
to `surface_display` subscribers.

`azimuthctl cognitive memo --repo REPO --facts JSON --no-sync` assesses cards
without collecting new facts. Each card carries `key`, `anchor_commit`,
`paths` and `fact` (optionally `path_scope`). An unverified anchor or dependency
is unknown, not fresh, and dirty paths are shown separately. Memo and history
readers accept `--fields` and `--max-tokens`. Without a tokenizer the optional
output budget conservatively counts UTF-8 bytes and emits whole JSONL
records. `azimuthctl cognitive native-memory HARNESS` reports requested policy
and verified capability separately; a Claude auto-write switch does not
establish that native memory reads are disabled.
