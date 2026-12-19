# Policy Packs

[简体中文](policy-packs.zh.md)

Packs add guidance to the user prefix. They never replace a harness's native
template or grant tool, workspace, data, or delivery permissions. A Codex
installation's own base file stays with that harness.

| ID | Automatic activation |
| --- | --- |
| `general` | All ordinary audiences |
| `developer` | Bound engineering workspace |
| `role-lead`, `role-worker`, `role-review` | Multi-agent workflow, by verified session role; solo selects lead and worker |
| `public-group-runtime` | Shared frontend when an active shared-group integration has an eligible destination |
| `public-group-ops` | Verified private owner management of such destinations |

Independent review adds only the local general and review texts (plus developer
for an engineering binding), and a separate description of review authority.
Do not route an isolated review through a native profile with its own business
prompt or tool configuration. No business preference registry is loaded by the
review planner.

```sh
azimuthctl packs list --json
azimuthctl packs render general developer --locale zh
azimuthctl inspect prompt SESSION_ID --config ./demo/config.json --json
azimuthctl inspect session SESSION_ID --config ./demo/config.json --json
```

Inspect is a local operator command. Task-bound and shared destinations return
the same unavailable result as an unknown session. Predicted packs, payload
sizes, and the actual native consumption receipt are separate. Unknown wire
delivery is not reported as success.

Routes accept `default`, `all`, `none`, explicit ID lists, or dictionaries with
`enable`/`disable`. Empty lists and `none` continue to disable packs. The four
legacy IDs remain selectable through a capability-gated compatibility mapping;
the complete old set maps to the automatic set. A partial legacy selection can
overlap several new packs; inspect the preview and choose explicit new IDs for
precise selection. The independent legacy engineering playbook is not one of
those four aliases. Use `policy_pack_locale` with `en` or `zh`.

In an operator-controlled session binding, `prompt_capabilities` declares
verified facilities such as `dev`, `cloud-gpu`, and `host`. Route definitions
merge these flags by key (common defaults, platform defaults, then route),
so a specific `false` overrides an inherited `true`.
Do not infer them from model names, directory names, or message text. Shared
group availability comes from the live group routes; `shared_management` marks a
private management binding and still needs verified owner authority.

On platforms with native threads, `multi-agent` comes from a mission,
recorded C2C ancestry, or a lead/worker role. For private sessions, a route
may set `default_session_role` to `lead` or `solo`, below the persisted role
and C2C worker ancestry in precedence. These are prompt facts, not grants.

## Reading a projected preference

The profile registry still stores the full current `text`. A hot rule can add
`summary`; an index carries only a single-line, descriptive `trigger`; cold
rules are absent from the model projection. Roles and capability gates filter
the projection, not the registry or the underlying host permissions.

```sh
azimuth-pref-read global/example-rule --revision 7
pref-read channel:CEXAMPLE/example-rule --revision 7 --json
```

Use the revision and key shown by the task's current projection. A bare ID
works only if unambiguous. Both commands read the current task lease, fail with
an empty stdout and diagnostics on stderr, and by default print just the
original text. A native client can call `preference_read` with the same two
arguments. The task endpoint is `POST /v1/preferences/read` (legacy
`/v1/preferences/read`) with `{"key":"global/example-rule","revision":7}`.
The response includes `key`, `revision`, `text`, and `complete`. Refresh the
projection on a version conflict; private data is never returned to a shared
or unverified caller. Only migrate to index where the read path is available.

An isolated review can receive explicit `hot` rules for its own channel
with role `review` or `any`, subject to their feature gates. It cannot read
preferences via the task endpoint or inherit the author's preference layers.

For operator-side migrations, use
`ProfileLedger.apply_projections(updates, provenance, expected_revision=revision)`
with keys from `rule_key(scope, target, id)`. Each value replaces that rule's
projection fields only; `{}` clears those fields. The update uses the same
backups, journal and audit log as ordinary ledger edits. The previous
revision is restorable; use inverse projections with a fresh revision when
you need to preserve unrelated intervening edits.
