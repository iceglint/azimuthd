# Declarative Dreaming

[简体中文](dreaming.zh.md)

Dreaming processes incremental evidence in jobs, using five steps:

1. **Probe:** collect the delta after the prior cursor.
2. **Gate:** stop before a model call for no delta, an active target, cooldown,
   or exhausted daily quota.
3. **Dispatch:** invoke an isolated worker via Task API or a configured callback.
4. **Report and commit:** save JSON/Markdown, advance the cursor only after
   success, and keep the prior cursor for rollback.
5. **Digest:** emit a short summary and structured lifecycle event.

Templates: `project` reads a Git checkout, `preference` reads pending rows from
SQLite, and `group_memory` reads a group-specific append-only source. Start
with `azimuthctl init --enable-dreaming`, then edit the generated `dreaming.json`:

```json
{
  "jobs": [
    {"id": "docs", "template": "project", "path": "workspace", "cooldown_seconds": 3600}
  ]
}
```

Paths are relative to the config file. The example expects a Git checkout at
`workspace`. Inspect with `azimuthctl dream list --config dreaming.json` and
`azimuthctl dream plan docs --config dreaming.json`; `run docs --dry-run` is also
read-only. See [the subsystem reference](unified-subsystems.md#dreaming)
for runner setup, status, settlement and rollback. A planned job is not scheduled
by initialization. Rolling back a cursor cannot undo external side effects.

## Reference presets

Run `azimuthctl dream presets` to see the five recipes. `starter` selects
`session-digest`, `workspace-tidy`, `preference-grooming`, and `group-memory`.
Select `tool-reuse-harvest` separately if wanted.

```sh
azimuthctl init --enable-dreaming --dream-preset starter
azimuthctl dream plan --config cortex-data/dreaming.json session-digest
azimuthctl dream run --config cortex-data/dreaming.json session-digest --dry-run
```

Without `--dream-preset`, onboarding still generates an empty job list.
Generate another file with `azimuthctl dream init --preset starter --output
dreaming.json`. Its default sources are relative to the output file: `core.sqlite3`,
`workspace`, and `group-history.jsonl`. Use `--core-db`, `--workspace` and
`--group-history` to set them. The session-based presets use completed private
turns; preference grooming can instead use a configured `buffer` source.
Missing reference sources (including a workspace with no Git commits) have no
delta; an existing malformed source is an error. Git checks committed changes only within the configured workspace (which can be
a subdirectory), reports workspace-relative paths, and treats mtime as advisory. Configure group history for exactly the intended group.

Neither initialization nor dry runs dispatch a model or install cron/systemd
jobs. The generated jobs have no API target or runner. Before opting in to
real execution, verify the source and target, configure a runner with authorized
access, and simulate a run. See the inactive cron/user-timer examples in
[`deploy/standalone`](../deploy/standalone/README.md).

### Optional QQ member-preference consolidation

An interactive semi-public QQ binding or public QQ binding with member context
uses task-bound writes immediately; it
does not need an enabled Dreaming job. A site with `group-profiles-v1` (or its
legacy format declaration) can separately invoke
`azimuthd.surfaces.qq.gateway.protocol.preference_dreaming.consolidate` from a host-side job.
Read one member and its revision first. Supply only evidence-reviewed equivalent
keys for each applicable axis (delivery format, explanation depth, blocker
presentation); include the axis key in the group if it is already occupied by a
trial that should be merged. Two different member messages corroborating a
preference can confirm it. The job can pass contradicted keys and an optional
cutoff for stale trials. Confirmed preferences and requested removals are not
overwritten by this maintenance pass. A revision conflict means re-read and
reconsider; there is no default expiry, schedule, or automatic inference of
equivalence. Legacy AGENTS.md workspaces can use the foreground path as-is; the
batch primitive only operates on opted-in profiles.

## Manage local preferences

Use `azimuthctl pref --help` to inspect, edit or roll back a local preference store.
`azimuthctl memory` still manages session memory resources. For example:

```sh
azimuthctl pref list --root ./state/memory --scope common
azimuthctl pref set --root ./state/memory --scope common --key output-style \
  --text 'Lead with the result' --why 'Make changes easier to scan'
azimuthctl pref history --root ./state/memory --json
azimuthctl pref rollback --root ./state/memory --to 1 --scope common --key output-style
```

The CLI recognizes a transaction domain or the legacy three-file profile store.
If discovery finds multiple stores, select one using `--format` or `--root`.
Legacy scopes are `global`, `tag:NAME` and `channel:ID`; edits preserve the
existing hot-card shape and write cold metadata and a revision backup. Member
domain scopes and keys are their original JSON tuple strings. Use
`--value-json` for typed domain values.

Writes default to `--source backend` and accept `immediate` or `dreaming` for
entries from those sources. `--actor` and `--why` record attribution and
motivation, not permission. Historical entries without evidence remain
`legacy`. A rollback creates a new revision and keeps the restored content's
original provenance. Omit the key and scope to restore the whole store.
