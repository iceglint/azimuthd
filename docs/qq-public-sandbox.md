# QQ public workspaces and shared services

A QQ route names four separate things: the chat and its intake identity, the
project workspace, the group-owned runtime data (including native session
storage), and the provider login profile. Two private routes may name the same
trusted project using `project_dir`; this does not merge their conversations. Updating
the attached project changes the additional native access roots for the next
turn; it does not retarget the underlying native session working directory.

Public groups keep independent writable workspaces. The default `public_kind`
is `stateful`. A group with `service_pack` selects the `shared_service` kind:
the service directory is projected read-only and stays in one place regardless
of how many groups use it. Each group retains its own state, including its
local workspace and managed instructions. Example excerpt from `routes.json`:

```json
{
  "defaults": {
    "qq": {
      "public_credential_profile": "public",
      "shared_resources": {
        "skills": "/opt/example/shared/skills",
        "plugins": "/opt/example/shared/plugins",
        "rendering": "/opt/example/shared/rendering"
      },
      "service_packs": {
        "helpdesk": "/opt/example/services/helpdesk-v1"
      }
    }
  },
  "platforms": {
    "qq": {
      "groups": {
        "101": { "access": "public", "service_pack": "helpdesk" },
        "102": { "access": "public", "service_pack": "helpdesk" },
        "103": { "access": "public", "credential_profile": "community" }
      }
    }
  }
}
```

Use canonical, trusted resource directories. Resources inside the deployment
data root must be below its `shared` directory. Workspaces cannot contain
private data or raw history that would need to be hidden by a mask. Move that
data into a separate unmounted runtime directory first. Existing
`AGENTS.md`, `.cortex`, and `.agents` at the workspace root are managed
read-only views for the agent; the operator can still publish updates.
The shared plugin view is a read-only resource, not an extra grant to execute
tools. Platform tool permissions remain separate.

In the strict workspace tool, current AGY images are projected read-only at
`.session-generated/`. Send the original generated image path directly, or
save edits under `.qq-derived/`. Only top-level regular images of the bound
account and conversation are included, never the native home or history.
Keep reusable scripts in your own `tools/` or `bin/` directory.

To provide Python packages, set `workspace_python_roots` in the host config,
for example `{"qq:101": "/opt/example/public-python"}`. Supply a dedicated
credential-free Python tree built for the host system Python and the sandbox
prefix `/opt/sandbox-python` (including console-script shebangs). Never use
the host agent environment. The tree is mounted read-only for this target,
its bin directory precedes system tools, and Matplotlib caches go to sandbox
tmpfs. Omit the target to keep the system interpreter.

Provider login is sourced from `credentials/<profile>` under the data root.
A profile can contain Codex's file-backed `auth.json` or AGY's
`.gemini/antigravity-cli/antigravity-oauth-token` at their normal relative
paths. Native homes stay separate and link only these explicitly named login
files (including Codex's shared refresh lock). Existing independent logins are
not overwritten. Cold bootstrap publishes valid MCP JSON before the native
process starts; existing nonempty configuration is preserved and validated.

To prefer an explicit AGY OAuth account, set `"preferred_agy_account":
"account-2"` on that QQ group or Slack channel in `routes.json`. The
account ID is from the AGY accounts registry. The same model on the primary
account remains the next choice; this does not enable other models or change
the existing model fallback policy. If the preferred account is disabled or
unavailable in the registry, the turn uses the default order. Remove the
field to restore the default order on the next turn.

Public QQ routes only rotate accounts when explicitly opted in with a
group-local AGY home. The secondary native home is a sibling of the primary
home at `agy-accounts/<account-id>` under the group's state directory. It is
seeded from group configuration and links only the selected OAuth artifact
from the registry. Native histories and cooldowns are separate per account.
The secondary native home is outside the workspace and hidden from public
Codex tools just like the primary native home.

DSH uses the same compiled layout for shell and native filesystem I/O. Shell
bootstrapping exposes a read-only system runtime, a private temporary directory,
and no host network. A startup self-check exercises read/write, read-only
mounts, cross-domain links and network separation. DSH `web_search` is a
separate managed tool (`public_web_search`, default on); its host HTTP fetch
tool is always disabled. To use a wrapper around a nonstandard Codex
installation, set `codex_sandbox_executable` (or
`AZIMUTH_CODEX_SANDBOX_EXECUTABLE`) to the actual native executable so Codex can
re-execute it inside its own positive permission profile without reopening a
host installation directory.

In a private QQ route, the authenticated owner can ask to add a group by its
exact display name. This looks up groups the bot already sees; it does not
join arbitrary groups. Confirm on a separate native message using the
displayed phrase or four digits. Typed and current-message voice
transcriptions both work. A successful config commit is separate from the
native host reporting the route mounted and healthy. No test post is sent.

## Target-scoped cross-group memory and public assets

These are explicit QQ **group** route options; not inherited from platform
defaults. The host's `workspace_data_root` (legacy alias `qq_work_data_root`)
contains a canonical `qq-shared` directory. Provision the selected directories
before admitting the route; creating a previously absent mount source requires a
route reload. Example for a workspace whose basename is `community`:

```json
{
  "cross_group_impressions_dir": "/srv/example/work-data/qq-shared/impressions/for-community",
  "subjects_identity_map_path": "/srv/example/work-data/qq-shared/private-ledgers/subjects-identity-map.json",
  "shared_preferences_path": "/srv/example/work-data/qq-shared/private-ledgers/personal-preferences",
  "shared_readonly_assets": ["stickers", "memes", "topics", "media-hash-index.jsonl"]
}
```

Only individually selected entries under `public-ro/` and this workspace's
`impressions/for-<workspace basename>/` enter the public sandbox, read-only.
The asset producer publishes source-stripped projections. The route does not
mount `qq-shared`, `impressions`, `private-ledgers`, or other workspaces.
For `memory/topics` and other existing workspace aliases, point links at the
canonical permitted target. The existing public outbound attachment policy is
unchanged: stage the approved file in the task workspace when sending it.

The host reads the identity map as a flat JSON object mapping QQ account ID
strings directly to primary QQ ID strings (e.g. `{"1234":"1230"}`); no chains,
names or origin group fields. Each impression is UTF-8 `<primary_qq>.md`,
an atomic-published source-free card from the Dreaming distiller. It is
independent of the local profile and its latest hot card. Keep the raw
identity map and managed preference JSON out of the public data view.

For an existing group, seed the prepared shared preference store before
enabling shared writes. Under the migration write barrier, call
`profile_store.seed_shared_preferences(workspace, shared_preferences_path,
subjects_identity_map_path, source_group_id)`. Only managed records and
tombstones are imported; existing authoritative records and tombstones win.
Do not run legacy and shared preference writers against separate authorities
after cutover. Dreaming must not write the shared preference ledger from a
profile snapshot. An unconfigured route continues to use its local store.

For optional host-managed content-cache plugins, register each migrated
workspace in host `deployment-defaults.json` with its bound `group_id` and
shared ledger path pointing under `qq-shared/private-ledgers/content-cache`.
Provision this root before switching writes, and migrate any legacy `index.jsonl`,
`items/`, and `media-captions.jsonl` into that root under the migration write
barrier. New public content visits live under `visited/`; per-group state lives
under `groups/<group_id>/`. Do not link the complete cache root into a public
workspace; the task-bound plugin is the access point. The visited projection
never publishes visit sources or delivery IDs. An unconfigured workspace
retains its existing local cache.

During offline or scheduled host maintenance, the same workspace registration
governs host maintenance jobs. Any host-only `--share-public-content` maintenance
option is strictly for already source-free public content payloads; keep private
research notes in the group ledger. A scoped workspace plugin cannot select a
workspace, group ID, or host-only maintenance options.

Publish `deployment-defaults.json` by atomic replacement. Workspace lookups
reload on file replacement/edit (or removal) on the next tool request, without
restarting the process. A single request uses its resolved workspace binding.

### Repost reminder state

Configure the group's `repost_image_enabled` and either `repost_upstream_db` or
its matching workspace registration's `gateway_db`. The source query and chat
context are scoped to that QQ group. The primary group keeps its existing
`<state_dir>/repost-image/index.sqlite3`, cursor, OCR, cooldown, SQLite WAL
and activation marker in place. Each additional group opens its own
`<state_dir>/repost-image/groups/<group_id>/index.sqlite3` and its own
activation marker. For maintenance, select the target group's state directory
explicitly; use an isolated directory for staging.

New group consumers can index without an existing database, but only send for
rows after their explicit activation watermark. Until activation they can
prepare history silently. Keep the existing activation/pause workflow, now
group-specific. Bind `media-hash-index.jsonl` under `shared_readonly_assets`
to select the projected sticker index: updates are detected on the next scan
and known stickers are excluded by SHA-256 without any source coordinates.
