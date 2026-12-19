# Cortex Harness adapters

`create_harness(session)` returns one turn-control owner per session. Call
`await harness.run(session, box, emit)`, `steer(turn_id, items)`,
`interrupt(turn_id)`, then `close()` when retiring the worker. The runtime must
keep the interrupt decision authoritative if native completion races it.

### Register an external harness

Install a trusted Python distribution that declares a `azimuthd.core.harnesses`
entry point. The name is the
harness ID used in a model role, e.g. `example_agent/default`.

```toml
[project.entry-points."azimuthd.core.harnesses"]
example_agent = "example_agent.adapter:ADAPTER"
```

The object implements `azimuthd.core.edge.ports.harness_registry.HarnessAdapter`; for example,
`ADAPTER = HarnessRegistration(ExampleOwner)`. The factory accepts
`transcriber=None` and constructs one `HarnessRun` owner. A run receives
the selected session (including sandbox settings and any native resume
ID), input box, and async event sink. The owner reports actual native
identity and consumption and returns a `TurnResult`. On interruption it
returns the confirmed consumed IDs, or unknown when it cannot reconcile
consumption. Report failures as `CortexError` with
an accurate `retryable` / `uncertain` distinction. Mark an operation
uncertain when a submitted request may have taken effect and no terminal
evidence is available.

Provide `fork(session, point, *, request_key, lease_values)` if the native
backend supports a history fork. It must return a distinct native ID and
must not carry over parent lease credentials. Without a fork hook, this
operation returns `fork_native_backend_unavailable`. Provide
`prepare_local(session)` to opt into terminal `azimuthctl chat`.

Claude Code is an opt-in Linux harness (`claude`). See the
[setup and permission modes](../../docs/claude-code-harness.md).

Native input-consumption evidence is separate from submission:

- Claude Code starts one headless stream per Core turn, retaining native history
  with `--resume`. Provider output or a successful result acknowledges the
  submitted input; initialization alone does not.

- Codex v2 `clientUserMessageId` maps to native user-message `clientId` items,
  including terminal items; start/steer RPC success is not consumption.
- AGY uses its shared ACP/stream-json core, native user-input echoes, and
  fully settled ACP prompt processing. Stream-json steers still in the local
  hook queue can be returned after native process stop. An injected message
  without echo remains unknown.
- DSH uses the installed official `@deepseek-ai/dsh-hooks-codex` plugin for
  PostToolUse/Stop injection. A small `llm/stream` observer confirms IDs in the
  actual request; a `tools/pre-execute` observer records side-effect risk
  before delegation. Hook success alone is not consumption.

Images use native Codex localImage parts; text-only paths receive a local
image path and viewing prompt. Audio is prepared before model submission:
AGY messages use `AgyVoiceTranscriber`, other paths use their selected native
recognizer. Input identity survives preparation. Cancelling preparation
cancels its owned ASR subprocess without submitting a prompt.

## Interactive routing and shared availability

Turns use one same-account, same-model retry loop owned by
`FallbackHarness`. The default is up to three retries with roughly 2/5/10s
backoff, short provider hints bounded by the single-delay and remaining
turn budgets (60s default single-wait cap), and interruptible waits. `transient_retry` configures
`max_retries`, `initial_delay_seconds`, `max_delay_seconds` and `enabled`;
older `model_capacity_recovery` overrides are supported for AGY. The
interactive loop owns MCP preload retries as well. A standalone ACP
client can still retry its own pre-prompt preload failure once.

Interactive DSH keeps the native provider's `TRANSPORT` handling. When it
declines `STREAM_CLOSED` (the stream ended without its terminating frame),
Cortex can retry that request once **inside the same native step**. It
requires confirmed input consumption, no answer text or side effects, and
enough time left for the existing `transient_retry` backoff. It does not
submit another ACP prompt or affect another turn.

Confirmed hard quota, authentication and gateway model-forbidden errors can
allow ordered fallback in the current turn if replay is safe. No failure
updates shared routing state. Plain 429/502/503 and disconnects are transient
and use same-route backoff first. Local model/parameter errors
stop. After output or side effects, only a confirmed transient failure can
continue the same native conversation using references to the original inputs.
Cross-candidate switching stops. An uncertain submitted outcome stops both retry
and switching.

The candidate list comes from [explicit model routing](../../docs/model-router.md).
Its exclusive branches are local prohibition, local list or isolated provider
pool, matching global rule or default list, then primary-only. Explicit legacy
`fallback_harnesses` remains a local ordered list. Each AGY model candidate uses
the primary account and configured signed-in secondary accounts for that exact
model. Same-model credential changes are silent. A different family requires an
explicit model candidate. `agy_family_fallback_model` has no routing effect.
Secondary `HOME` and native conversation keys (`agy@acct:<id>`) are
separate; the current account binding is not a preferred account setting.
Return to primary resumes its own conversation with access to evidence
from the secondary account (scoped projection for isolated callers).

Shared state v1 uses `agy:<family>[@acct:<id>]` for quota and
`agy:auth[@acct:<id>]` for auth. The primary has no suffix. Gemini API
credentials use the independent `@acct:gemini-api` scope. An entry
includes kind, source, account, family, and a short credential-free
projection of recognized error evidence. Quota resets use the provider's
stated horizon, otherwise 900s; auth uses 900s. Legacy bare AGY entries and
ambiguous historical transient entries do not block any account. An
interactive route can lease expired entries, and clears its own lease on
the first upstream activity without touching concurrent newer failures.
If all routes are currently cooled, no still-exhausted route is forced.

Structured helpers and voice consult the same state **read-only**. They
do not claim probes, clear entries, or record failures. They use local
attempt budgets and independently selected native sessions. For state-only diagnosis,
`azimuthctl inspect target <surface>:<target> --config <config.json> --json`
inspects a configured target's resolved candidates and availability state. It
does not call the upstream or verify credentials by making a real model request.

## Source-generation closure

All Cortex/legacy Python imports are served by the worker's generation image.
DSH helper bytes are obtained through `importlib.resources`, so the memory
resource loader pins them even for imports after checkout switch. Only a tiny
standalone stdlib `hook.py` and `observer.mjs` are materialized in the native
DSH task's temporary directory. They do not import mutable checkout modules.
That directory stays alive throughout the native process and is deleted by
`close()`; it is not a copied framework release. Hook settings and patch files
are generated task configuration. Native CLI installations, credentials,
user workspace contents, and selected native session stores remain their
existing external resources; the code-generation image does not snapshot
those business/operational resources.
