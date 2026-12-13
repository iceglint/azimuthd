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
`CORTEX_CODEX_SANDBOX_EXECUTABLE`) to the actual native executable so Codex can
re-execute it inside its own positive permission profile without reopening a
host installation directory.

In a private QQ route, the authenticated owner can ask to add a group by its
exact display name. This looks up groups the bot already sees; it does not
join arbitrary groups. Confirm on a separate native message using the
displayed phrase or four digits. Typed and current-message voice
transcriptions both work. A successful config commit is separate from the
native host reporting the route mounted and healthy. No test post is sent.
