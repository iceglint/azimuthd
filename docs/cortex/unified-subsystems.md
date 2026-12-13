# Portable subsystems

[简体中文](unified-subsystems.zh.md)

All examples are local. Enabling packs, indexing a plugin or declaring a job does not grant permissions or start a scheduler.

## Policy packs

`cortexctl packs list --json` lists the six built-in packs (`general`, `developer`, and the four modular packs). `packs render execution-closure` shows the exact text. In session configuration, use an ordered list, `"default"`, `"all"`, `"none"`, or an adjustment to the default set such as `{"enable":[],"disable":["delivery-readability"]}`. With no selector, no new text is injected. A legacy enabled engineering methodology keeps its original prompt block and original eligibility rules. An explicit selector supersedes that setting. Isolated contexts omit policy guidance.

## Dreaming

Example `jobs.yaml` (paths resolve relative to the configuration file):

```yaml
event_db: state/core.sqlite3
jobs:
  - id: docs
    template: project
    path: repo
    cooldown_seconds: 3600
  - id: preferences
    template: preference
    path: candidates.sqlite3
    table: preference_materials
  - id: group
    template: group_memory
    path: group/messages.jsonl
```

The project template compares commits and lists changed tracked files and current working-tree ages (null for absent files). The preference template expects an append-oriented SQLite table with rowids and a `status` column; new pending rows are candidates. Group history accepts an append-only SQLite rowid table (default `messages`) or one JSON object per terminated line. Point it at the intended group's own source. For finished Cortex turns use `probe: session`, the Core database as `path`, and an optional `session_id` filter. Set `session_id` and `core_db` to avoid the target's active turns for any template. Override the worker prompt with `instruction`.

```sh
cortexctl dream list --config jobs.yaml
cortexctl dream plan docs --config jobs.yaml
cortexctl dream run docs --config jobs.yaml --dry-run
cortexctl dream status docs --config jobs.yaml
cortexctl dream rollback docs --config jobs.yaml
```

For a live Task API job, specify its authorized `target` object, `api_url`, and local `core_db` for read-only settlement. With an active task credential, `run` sends one new-thread C2C request. The initial result is **pending**. Invoke the same job after the worker completion notification (or at its next scheduled invocation) to settle that run. A delivery receipt alone does not advance the source cursor. For a synchronous local integration, pass `runner=CallableRunner(fn)` to `DreamEngine`; the callable receives a run-specific request and returns a JSON-serializable result or raises on failure. Local callback side effects cannot be reversed by rolling back a source cursor.

Pass `--state-dir` to choose the state root. Reports contain JSON plus a short Markdown digest. A success advances the cursor; failed/skipped runs leave it unchanged. `--force` bypasses cooldown and daily quota (UTC), not active-turn or no-delta gates. Rollback restores the pre-run cursor of the latest success, or the specified successful ancestor with `--run-id`; daily usage is not refunded. Dream lifecycle events are emitted to the configured event database, or to an isolated bus inside the state directory when none is supplied.

## Plugin registry

Place each host-owned manifest at `PLUGINS_DIR/<directory>/plugin.json`:

```json
{"name":"notes","command":"notes","access":"public","category":"notes","keywords":["search"],
 "operations":{"read":{"subcommand":"find","access":"public","summary":"Search notes"},
               "write":{"subcommand":"edit","access":"private","summary":"Edit a note"}}}
```

Optional policy: `{"controllers":{"editor":{"allow":["notes"],"deny":["notes:write"]}}}`. A named grant can admit a scoped plugin. An operation's minimum access still applies; deny wins. The host calls `Registry.authorize(command, argv, controller_id=..., access_tier=...)` **before** choosing or invoking its trusted launcher. Caller identity and tier come from the host, never the workspace catalog. Operation-gated commands require a declared subcommand as the first argument and cannot be invoked through an alias.

```sh
cortexctl plugins sync --plugins-dir plugins --workspace workspace --policy policy.json \
  --controller-id editor --access-tier private --controller-id reader --access-tier public
```

Supply all workspace identities in corresponding order. The generated directory is replaced as a unit of content; it is reserved for compiled cards. Only common invocation forms appear. The projection does not copy unfiltered host documentation. Use `verify` with the same arguments to detect stale or extra cards, or `list` to inspect the calculated catalog without writing it.

## Events

`cortexctl events schemas --json` reports the fact envelope and standard lifecycle types. For a trusted local Core store with an existing recipient session:

```sh
cortexctl events subscribe --db state/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
cortexctl events subscriptions --db state/core.sqlite3 --session-id worker
cortexctl events publish --db state/core.sqlite3 --source preferences --type preference.revision.committed --subject example --payload '{"revision":2}' --event-id revision-2
cortexctl events cancel SUBSCRIPTION_ID --db state/core.sqlite3 --session-id worker
```

Use `--api-url` instead of `--db` for HTTP: publication uses `CORTEX_SERVICE_TOKEN` and the server's producer policy; subscription operations use the current task lease. Local publication uses the existing bus transaction, matching and inbox delivery. Reuse the same source/event ID when retrying a fact.

## Existing host schedules and plugin installations

The portable commands above are not a migration of a host's existing state
format. An installation with existing Dreaming timers can retain its command
names, state paths and C2C keys. Its launcher calls
`cortex.dreaming.deployment.configure(path)` with the host-owned version-1
JSON settings, then calls `main()` in `project_cli`, `preference_cli`,
`document_cli` or `link_audit`. The settings own paths, routing identities,
model choices, project declarations and maintenance prompts; there is no
embedded production configuration. The document lane calls the project's
deterministic hygiene implementation before its semantic run. CLI previews
never admit a C2C request. The live scheduled lanes use the existing Core
outbox for display/C2C and write their report before advancing the completion
cursor; they do not synthesize new portable-job lifecycle events.

For deployments that already use version-1 host plugin manifests
(`schema_version`, executable `commands` and oneshot or daemon `runtime`),
use `cortex.plugins.host_registry` for admission and
`cortex.plugins.workspace_index` for the existing Markdown cards.
`cortex.plugins.admin_cli.cli` takes the host tools, state, gateway and launcher
paths explicitly. Its sync computes one workspace intersection across every
bound identity before emitting a card or launcher. A projection cannot grant
an operation. The two manifest formats share authorization primitives, but
keep their declared tier semantics: the deployed v1 format uses the same
default access floor for non-public callers; the portable format distinguishes
`semi_public` from `private`. In both cases a deny wins and an operation
minimum cannot be bypassed with an explicit grant.

Host service clients bind their existing gateway and managed HTTP transport
through `cortex.plugins.client.configure_client`, and use the shared argument,
dispatch and workspace file handling in `cortex.plugins.service_cli` and
`cortex.plugins.client`. Service-specific command schemas and credentials stay
deployment-owned. Publish the Core code first, then switch existing launchers
to these callables; reverse the launcher changes before reverting the Core.
