# Architecture

[简体中文](architecture.zh.md)

Azimuthd is the public distribution. The six Python packages under
`src/cortex*`, the `/cortex/v1` API and existing `CORTEX_*` settings keep their
names for deployment compatibility. `azimuthctl` and `azimuth-task` are the
public commands; `cortexctl` and `cortex-task` remain compatibility aliases.

```text
azimuthd_tools   bundled local CLI tools; no Core, driver or adapter imports
cortex_router    stable listener, backend drain and connection-level reconnect; no adapter imports
cortex_input     durable intake; no adapter or Core import required
cortex           routes, stores, prompt plans, workers, event and plugin APIs
cortex_harness   native execution drivers built against Core contracts
cortex_slack     Slack ingress, bindings and delivery (depends on Core + drivers)
cortex_qq        OneBot transport, bindings and delivery (same dependency direction)
dsh-plugin       independent ESM bundle; calls CLI and HTTP, not Python internals
```

The router holds new requests while a backend drains and reconnects SSE to a
ready backend. It does not reconstruct events or provide event-level replay
via `Last-Event-ID`. Durable task state and platform delivery receipts belong
to Core.

Core does not import Slack or QQ implementations. Adapter-specific hooks are
declared through `cortex.platforms` entry points. A `PlatformAdapter` can provide
route validation, root binding, native continuation, integration bindings and
scheduler ticks. Transport providers independently implement send/inspect and
return checkpoints or confirmed native receipts. Keep platform mechanics and
presentation in the adapter.

## Custody and execution

Listeners can run independently of restartable business workers. The upstream
queue retains the input until durable downstream admission; a transport ACK
does not prove a model saw the input. The SQLite Inbox deduplicates by source
identity; staged input becomes consumed only on harness evidence. Route data
resolves workspace, harness and Policy Packs; the PromptPlan makes assembled
context inspectable. Final turn state and Outbox admission are committed together.
The delivery worker records per-part checkpoints; recover uncertain operations
by readback when the transport supports it. A terminal receipt confirms local
presentation, not a remote message.

## Resource and time boundaries

Workers can declare a memory budget and ask for an adjustment against a shared
pool. Allocation and process enforcement depend on the deployment's resource
backend; the local Mock CLI starts no shared memory manager. Durable wakeups
store a future timer, service state or child-session condition in Core, so a
turn can end without polling until another process makes progress. They require
the managed workers/scheduler; starting a local chat does not start them.

See [portable subsystems](cortex/unified-subsystems.md) and the
[release contract](RELEASE-SPEC.md).


## Scenario setup and ownership

The five presets in the [quickstart](quickstart.md#3-add-a-real-im-adapter)
supply route policy and compile into one component plan. `init`, `doctor` and
`up` use the same compiler. The supervisor starts existing services with
their own lifecycles: Slack's source listener does not depend on the business
host, and QQ's gateway may retain inputs while the adapters or workers are
unavailable. A process heartbeat, a live platform socket, and a confirmed
native message ID represent different facts. The optional renderer has a
separate lifecycle; it is not a dependency of Core or a delivery gate.

Azimuthd owns L3/L4: persistent multi-IM execution control, durable custody
and [live layered sandbox](qq-public-sandbox.md), memory and authorization.
It does not build a first-party L2 harness. API-only users can select
OpenCode, Claude Code, Codex CLI or DSH. See the
[adapter contract](writing-im-adapters.md) to implement another IM transport.
