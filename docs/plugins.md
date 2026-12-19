# Plugin registry and SDK

[简体中文](plugins.zh.md)

See the [official examples](../examples/plugins/) and [plugin developer guide](writing-plugins.md) for runnable plugins.

A host-owned directory contains one `plugin.json` per plugin, for example
`plugins/notes/plugin.json`:

```json
{
  "name": "notes",
  "command": "notes",
  "access": "public",
  "operations": {
    "lookup": {"subcommand": "find", "access": "public"},
    "edit": {"subcommand": "edit", "access": "private"}
  }
}
```

`access` declares eligibility, not permission. Only a `public` plugin's
`public` forms enter the default public catalog. Other forms require the
host's policy to include them in the current grant (for example, in a private
installation). Use the plugin name for a command without subcommands and
`name:operation` for a declared operation (`notes:edit` for `notes edit`).
Before launching a command, the host checks the actual arguments against the
declared invocation form and the signed turn grant. The grant must allow both
`plugin.invoke` and the matching selector; a tool card is not authorization.

```sh
azimuthctl plugins list --plugins-dir plugins --json
azimuthctl plugins sync --plugins-dir plugins --workspace workspace
azimuthctl plugins verify --plugins-dir plugins --workspace workspace
```

Standalone `list` works without a grant file. In a task, use `GET /v1/grant`
for the current catalog. On an adapter-managed conversation, discover adapter
operations with `POST /v1/operation` and
`{"operation":"catalog","payload":{}}`; MCP `plugin(command, args)` forwards
to the corresponding `plugin.<command>` operation with the current task
lease.

`sync` writes `.cortex/plugins/INDEX.md` and tool cards for the workspace's
common invocation forms. Reserve that directory for generated output.
Unbound scratch workspaces get a safe projection, which can be narrower than
the local `list`. See [workspace projection](unified-subsystems.md#plugin-registry).

## Service-backed example: Markdown images

The built-in `markdown-images` manifest gives public eligibility to
`md-render health` and `md-render render`. `md-render send` is scoped and
requires `markdown-images:send` in the current plugin grant, plus authority to
send to the task's actual destination.

The tool has no reverse import into Core. A hosted invocation needs a
host-provisioned `markdown-images` published route and a current task lease.
It cannot override the service URL or read files outside its workspace.
`send` submits one image per page to the current task's delivery API; it
waits for confirmation and reports the page's delivery ID. An incomplete
receipt preserves the current output for a retry with the same prefix and
input. Registering the plugin does not publish the renderer or grant Task API
access. See [runtime setup](../deploy/standalone/README.md#rich-rendering).
