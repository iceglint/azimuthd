# Writing plugins

[简体中文](writing-plugins.zh.md)

A portable CLI plugin has a host-owned manifest, a tool card, and a command
installed on the host's PATH:

```text
plugins/
  my-plugin/
    plugin.json
    PLUGIN.md
    my-command
    README.md
```

Set `name`, `command`, `access`, `doc` (a path within the plugin), `category`
and search `keywords` in `plugin.json`. Give each operation its own
`subcommand`, `access` and short `summary`. Use distinct subcommands and
document their input, output, state and side effects in `PLUGIN.md`. See
[the registry and SDK](plugins.md) for the access model and manifest example.

## Mount the official examples

From an Azimuthd source checkout or extracted source distribution, with
Azimuthd installed in your environment:

```sh
plugins="$PWD/examples/plugins"
export PATH="$plugins/reading-reuse:$plugins/independent-review:$plugins/deferred-revisit:$PATH"
workspace="$(mktemp -d)"

azimuthctl plugins list --plugins-dir "$plugins" --controller-id local --access-tier private
azimuthctl plugins sync --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
azimuthctl plugins verify --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"

azimuth-reading-reuse stats --workspace "$workspace"
azimuth-independent-review dispatch --dry-run --title "Example" --draft "Review this change."
azimuth-revisit schedule --workspace "$workspace" --dry-run --in 48h --title "Follow up" --goal "Verify the result"
```

`list` shows the eligible manifest operations, `sync` projects the catalog
into the selected workspace, and `verify` checks the projection. Inspect
`.cortex/plugins/INDEX.md` and the generated cards for invocation details.
Run these examples in a scratch workspace or use the host's combined plugin
registry for a real workspace: `sync` manages the generated cards, and an
examples-only sync can replace cards from a previous projection. Projection
does not install binaries or grant permission. Use the PATH configured for
the actual runner when installing its commands.

## Three patterns to copy

- [Reading reuse](../examples/plugins/reading-reuse/): store only completed
  reading in SQLite. Filter by workspace even in a shared database. Validate
  resolved source and note paths before reading, and use explicit revision
  checks before reusing notes. See [SQLite FTS5](https://www.sqlite.org/fts5.html)
  for the full-text index used here.
- [Independent review](../examples/plugins/independent-review/): preview Task
  API payloads locally, send the lease only to the host-configured API base, and let the control plane authorize the lease and
  destination. A local SQLite slot prevents repeated dispatches; a stable
  request key lets the API deduplicate an uncertain admission. Use
  `display` for a verdict that should not wake the requester and `c2c` when
  the requester must handle findings. A delivery ID is not a delivery receipt.

- [Deferred revisit](../examples/plugins/deferred-revisit/): use a durable
  timer to open a fresh thread with a startup document. Keep the round limit
  and workflow state in the local ledger, not in Core.

All three examples use only Python's standard library. They ship with the source
tree (including the source archive), and are not installed into the wheel or
enabled by `azimuthctl init`. Treat generated prompts as documentation, not
permission checks. For managed invocation, the host authorizes the actual
controller, access tier and command arguments. Install only trusted commands.
Keep catalogs, ledgers, credentials and deployment-specific configuration
out of publicly served directories and out of source control; restrict their
filesystem access separately.
