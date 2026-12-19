# Portable subsystems

[简体中文](unified-subsystems.zh.md)

All examples are local. Enabling packs, indexing a plugin or declaring a job does not grant permissions or start a scheduler.

## Policy packs

`azimuthctl packs list --json` lists the six built-in packs (`general`, `developer`, and the four modular packs). `packs render execution-closure` shows the exact text. In session configuration, use an ordered list, `"default"`, `"all"`, `"none"`, or an adjustment to the default set such as `{"enable":[],"disable":["delivery-readability"]}`. With no selector, no new text is injected. A legacy enabled engineering methodology keeps its original prompt block and original eligibility rules. An explicit selector supersedes that setting. Isolated contexts omit policy guidance.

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
azimuthctl dream list --config jobs.yaml
azimuthctl dream plan docs --config jobs.yaml
azimuthctl dream run docs --config jobs.yaml --dry-run
azimuthctl dream status docs --config jobs.yaml
azimuthctl dream rollback docs --config jobs.yaml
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

The host compiles the manifest inventory and the trusted binding into a turn grant.
It checks both `plugin.invoke` and the selector for the exact invocation form
before launching code. For portable manifests, the SDK check is
`Registry.authorize(command, argv, grant=grant)`. With the manifest above,
`notes find` matches `notes:read` and `notes edit` matches `notes:write`;
the first argument must be the declared subcommand.

```sh
azimuthctl plugins list --plugins-dir plugins --json
azimuthctl plugins sync --plugins-dir plugins --workspace workspace
azimuthctl plugins verify --plugins-dir plugins --workspace workspace
```

The generated directory is reserved for compiled cards. Only invocation forms
common to the workspace's grants appear; unbound directories use the safe
shared baseline (`notes find`, not `notes edit`, in this example). `verify`
with the same inputs detects stale or extra cards. Standalone `list` is
read-only and can see forms excluded from a shared projection.

For a workspace bound to an existing installation, pass the same
`--config PATH` as `azimuthctl doctor` to both `sync` and `verify` if the
installation is not already selected. The host computes the common catalog
from the configured workspace readers. No manual grant file is required.

## Events

`azimuthctl events schemas --json` reports the fact envelope and standard lifecycle types. For a trusted local Core store with an existing recipient session:

```sh
azimuthctl events subscribe --db state/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
azimuthctl events subscriptions --db state/core.sqlite3 --session-id worker
azimuthctl events publish --db state/core.sqlite3 --source preferences --type preference.revision.committed --subject example --payload '{"revision":2}' --event-id revision-2
azimuthctl events cancel SUBSCRIPTION_ID --db state/core.sqlite3 --session-id worker
```

Use `--api-url` instead of `--db` for HTTP: publication uses `AZIMUTH_SERVICE_TOKEN` and the server's producer policy; subscription operations use the current task lease. Local publication uses the existing bus transaction, matching and inbox delivery. Reuse the same source/event ID when retrying a fact.

## Existing host schedules and plugin installations

Changing Python entrypoints does not migrate a host's existing state format.
Dreaming timers can retain their commands, state paths, and C2C keys as long as
their launchers and site extension are updated before the upgrade. The
host-owned configuration still controls routing, sources and credentials.
CLI previews never admit C2C; live jobs continue to use the Core outbox and
write their report before advancing their completion cursor.

For new plugins see the [plugin guide](plugins.md) and
[transition guide](v090-compatibility.md). A projected catalog does not grant
an operation; the host checks the current signed grant at invocation.
Roll back custom launchers before reverting to a Core version
that does not implement their new entrypoints.
