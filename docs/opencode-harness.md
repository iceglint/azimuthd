# OpenCode harness

Azimuthd supports OpenCode v2.5.1 through the `opencode` Harness SPI. Install
OpenCode separately and make `opencode` available on PATH, or set
`harnesses.opencode.executable`, `opencode_executable`, or `OPENCODE_EXECUTABLE`.

## Managed Profile and login

Azimuthd uses a dedicated Profile under `<state_dir>/opencode-profile` with
mode `0700`. The Profile contains its own HOME and XDG data, configuration,
state and cache directories. Set `harnesses.opencode.profile_dir` or
`opencode_profile_dir` to select another dedicated Profile.

Initialization marks the dedicated directory with `.azimuthd-opencode-profile`.
Existing nonempty directories require that marker. Root and XDG child symlinks,
the host home, and host OpenCode directories are rejected before filesystem
changes. Status and model queries return an uninitialized result for a missing
Profile. Login or execution initializes a new or empty dedicated directory.

```sh
azimuthctl opencode login --config ./azimuth/config.json
azimuthctl opencode status --config ./azimuth/config.json
azimuthctl opencode models --config ./azimuth/config.json
```

Login runs the native `opencode --standalone auth login` interactively in that
Profile, using a private temporary server. Optional native login arguments are
forwarded, for example `azimuthctl opencode login google-ai-plan`.
Status and models read the native server's directory and never make an LLM
request. A native config can be placed inside the managed XDG configuration
directory. An inline `harnesses.opencode.config` object is also supported.
Use OpenCode's native credential handling for authentication.

`harnesses.opencode.environment` supplies process variables such as `HTTP_PROXY`
and `HTTPS_PROXY` to login and native server commands. Managed HOME/XDG paths,
OpenCode configuration and server authentication remain controlled by Azimuthd.
ALL_PROXY is removed and NO_PROXY always includes `127.0.0.1,localhost`.
Private Slack and QQ bindings inherit OpenCode settings from the root config.
Slack runtime settings override matching root OpenCode keys. Refresh removes
these settings from public, semi-public and isolated-context sessions.

When connecting Google AI Plan, reconnect OAuth every 7 days. The pilot uses
Gemini API Unpaid Services terms. Prompts, code, tool calls and replies may be
used to improve Google products and models. Google AI Plan requires explicit
selection and is excluded from automatic fallback targets. Current terms and
pilot availability are documented by Google. [Google AI Plan pilot](https://aistudio.google.com/docs/google-ai-plan-in-other-apps) · [Gemini API terms](https://ai.google.dev/gemini-api/terms)

## Select models from IM

Configure `"harnesses": {"opencode": {}}` to include the managed Profile in
the private model directory. `!m list` includes connected or configured
Providers and one row per Provider/model pair.
An uninitialized Profile without inline Providers returns an empty directory
without creating directories or starting OpenCode.

```text
!m oc/4n
!m oc/3.5fl
!m oc/4nxh
```

These examples select Gemini Neon, Flash Lite and Neon with xhigh reasoning,
respectively, when those models and variants appear in the live directory.
`oc/4c`, `oc/4h`, `oc/fl-latest`, `oc/fll` and `oc/6.2s` follow the same alias
rules. `oc:`, `opencode/` and `opencode:` are equivalent prefixes.

A unique model appears as `oc/<model>`. When two Providers expose the same
model ID, the directory shows `oc/<provider>/<model>` and selection requires
the Provider qualifier. Explicit qualifiers also work with a unique model,
including `oc/google-ai-plan/4n`. Bare `oc` requires a model explicitly
configured under `harnesses.opencode` or a matching role.

Effort suffixes `l`, `m`, `h` and `xh` are accepted only when the live model
metadata declares the corresponding variant. The selected Provider, model
and effort survive session persistence and are sent on every native prompt.
OpenCode entries are hidden from public and semi-public directories. Execution
also rejects public, semi-public and isolated-context sessions.

## Runtime and input custody

Each session owns a loopback `opencode serve` process protected by a random
Basic Auth password. Every Core input maps to a stable native `msg_` ID.
Consumption is confirmed by `session.inbox.delivered` or a persistent user
message. An HTTP acknowledgement records submission. SSE gaps are reconciled
against messages and inbox, including paginated history.

After an SSE gap, text continues from authoritative persistent message prefixes
for the rest of that turn. This preserves ordering when reconnected deltas lack
offsets. Interrupted inbox entries remain uncertain because OpenCode consumes
them when the same native session resumes. Core must retain that uncertainty
to avoid submitting the input twice.

Steer queues another native input. Native execution may finish the active
response before consuming the correction. Interrupt requests a native stop,
reconciles consumed inputs and falls back to process-group cleanup when the
native stop fails to settle. Close terminates the process group, including
MCP children. Reopening the same Profile and native session ID resumes history.
Native fork remains explicitly unsupported by the SPI.

Creating a session with a fixed title eliminates the separate title-generation
LLM call. Assistant deltas, tool activity and token usage are projected into
Core events. The adapter checks the actual response model. Provider errors
retain their classification in the independent `opencode:<provider>`
availability domain.

In `workspace-write`, the Core approval broker can relay native permission
requests to the verified Owner. OpenCode receives only a one-time decision.
Without an approved relay the request is declined with feedback to the model
and a Core status event. `opencode_permissions` accepts native ordered
`{action, resource, effect}` rules. For files inside the working directory,
resources use relative paths such as `secret.txt`. `danger-full-access`
allows native actions by default. `workspace-write` uses the native agent's
permissions plus configured rules. `read-only` additionally denies native
edit, write and shell actions. These settings govern native tool permission
checks. Use the private trusted workspace scope required by this adapter.
On resume, changed rules are applied through the native session update endpoint
and read back before submitting input. OpenCode's file-writing tool uses the
`edit` permission action. A whole-action deny can remove the tool from the
advertised model tool list.

`native_http_context` injects the task MCP with its current lease. Other
`native_mcp_servers` are translated into OpenCode's `mcp.servers` configuration.
The child environment blanks model transport credentials and the server
password. HTTP(S) proxies are preserved and loopback is added to NO_PROXY.
Project OpenCode config and Claude config import are disabled.

`opencode_max_retries` defaults to 3 native retries. Retry events remain
observable and interruptible. Startup, catalog and task MCP waits can be
configured through `opencode_startup_timeout`, `opencode_catalog_timeout` and
`opencode_mcp_timeout`. The normal Core `turn_timeout` applies to the full turn.
Catalog discovery and selected-model validation wait up to 20 seconds by default.
Discovery includes connected OAuth Providers and returns as soon as expected
Providers are ready. An initialized Profile with no configured or connected
Providers returns immediately. On timeout, discovery retains enabled models from
healthy allowed Providers, or reports the timeout when none are available.
`opencode_catalog_timeout` overrides both windows and the initialization request
timeouts. `harnesses.opencode.catalog_timeout` provides the same setting when the
top-level override is absent. Catalog queries skip task MCP injection.

During a turn the adapter streams text, tool activity and consumption over SSE.
Execution-end and permission events prompt immediate reconciliation; a small
message-page and permission check about every two seconds cover missing events.
The adapter expands history only when needed to recover stream content or match
receipts and the terminal record. Message reads allow 30 seconds of read
inactivity per attempt. The existing turn deadline and continuous-outage guard
still apply. Local timeout recovery retries only reads, not prompts or
permission decisions.

## Deterministic verification

From a source checkout, supply a supported binary and run the native tests
against a credential-free loopback Mock LLM.

```sh
OPENCODE_TEST_EXECUTABLE=/path/to/opencode python -m pytest \
  tests/harnesses/test_opencode_preflight.py tests/harnesses/test_opencode_harness.py
python -m pytest tests/harnesses/test_opencode_models.py \
  tests/harnesses/test_harness_conformance.py
```

`bin/azimuth-opencode-mock-probe --help` provides a reusable protocol inspection
entrypoint. `--suite native`, `--suite regression`, `--suite release`, or
`--suite all` with `--output <evidence-dir>` runs the corresponding checks and
records stage commands, timings and exit status. All native test Profiles are
created in temporary directories.
Regression verification includes Slack and QQ binding creation, refresh,
public/private audience handling and source-model propagation.
The tests cover permissions, one-request turns, variants, resume, task MCP,
retry limits, SSE gaps, crash receipts and concurrent SQLite WAL use.

`--suite ux` verifies prompt deduplication, tool semantics, commentary, Slack
delivery and the shared prompt/reuse contracts. Base and developer instructions
use the native-history-scoped prompt consumption receipt. They enter user history
on the first input and whenever their content changes. A new native session
receives them again. Receipts become durable after confirmed native consumption.
OpenCode's own system prompt and provider plugins continue to load normally.

Tool input fragments remain silent. Calls and terminal results carry the native
tool name, complete arguments, command, working directory and result metadata
through the shared activity normalizer. Persistent tool parts recover these facts
after SSE gaps. Tool parameters and assistant text use the adapter's credential
filter before entering activity. Assistant text before tools becomes commentary
on Slack's activity card. Pure final text stays in the final reply.

Protocol details follow the v2.5.1 implementation. [Prompt](https://github.com/anomalyco/opencode/blob/v2.5.1/packages/core/src/plugin/skill/opencode/api/session/prompt.md) · [Messages](https://github.com/anomalyco/opencode/blob/v2.5.1/packages/core/src/plugin/skill/opencode/api/session/message.md) · [Permission reply](https://github.com/anomalyco/opencode/blob/v2.5.1/packages/protocol/src/groups/permission.ts)
