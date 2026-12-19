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

## Discover and try the official examples

From an Azimuthd source checkout or extracted source distribution, with
Azimuthd installed in your environment:

```sh
plugins="$PWD/examples/plugins"
export PATH="$plugins/reading-reuse:$plugins/independent-review:$plugins/deferred-revisit:$PATH"
workspace="$(mktemp -d)"

azimuthctl plugins list --plugins-dir "$plugins" --json

azimuth-reading-reuse stats --workspace "$workspace"
azimuth-independent-review dispatch --dry-run --title "Example" --draft "Review this change."
azimuth-revisit schedule --workspace "$workspace" --dry-run --in 48h --title "Follow up" --goal "Verify the result"
```

Standalone `list` shows local manifest operations without a grant file.
The examples are private CLI tools, so the shared baseline for an unbound
scratch workspace does not include them on disk. To generate cards for a
real workspace, use its [host-owned registry and workspace projection](unified-subsystems.md#plugin-registry),
not an examples-only sync that would replace existing cards. Projection does
not install binaries or grant permission. Install trusted commands on the
actual runner's PATH.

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
permission checks. For hosted invocation, the host checks the actual command
and arguments against the current signed grant. Install only trusted commands.
Keep catalogs, ledgers, credentials and deployment-specific configuration
out of publicly served directories and out of source control; restrict their
filesystem access separately.
