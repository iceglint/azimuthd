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

`public` means eligible in public contexts subject to host authorization.
`private` restricts eligibility to private controllers. `scoped` requires a
grant for the named controller. A host policy file can grant named access or
deny a plugin/operation; a deny wins over a grant. Host tools must call
`cortex.plugins.registry.Registry.authorize()` against trusted caller identity
and command arguments before invocation. A prompt catalog is not authorization.

```sh
azimuthctl plugins list --plugins-dir plugins --controller-id local --access-tier private --json
azimuthctl plugins sync --plugins-dir plugins --controller-id local --access-tier private --workspace workspace
azimuthctl plugins verify --plugins-dir plugins --controller-id local --access-tier private --workspace workspace
```

The projection creates `.cortex/plugins/INDEX.md` and tool cards for eligible
operations. Reserve that directory for generated output. For shared workspaces,
pass all relevant identities to compute the common catalog. See
[manifest and ACL examples](cortex/unified-subsystems.md#plugin-registry).

## Service-backed example: Markdown images

The built-in `markdown-images` manifest gives public eligibility to
`md-render health` and `md-render render`. `md-render send` is scoped: grant
`markdown-images:send` to a named controller, and deny that same selector to
override a grant. The tool's installed alias is for local CLI use; portable
registry operations are checked against the canonical `md-render` command.

The tool has no reverse import into Core. A public/managed invocation needs a
host-provisioned `markdown-images` published route and a current task lease.
It cannot override the service URL or read files outside its workspace.
`send` submits one image per page to the current task's delivery API; it
waits for confirmation and reports the page's delivery ID. An incomplete
receipt preserves the current output for a retry with the same prefix and
input. Registering the plugin does not publish the renderer or grant Task API
access. See [runtime setup](../deploy/standalone/README.md#rich-rendering).
