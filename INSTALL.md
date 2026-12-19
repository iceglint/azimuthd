# Install Azimuthd

[中文快速开始](docs/quickstart.zh.md) · [Offline smoke test and IM setup](docs/quickstart.md)

## Install with your AI agent

Give your agent this instruction: **“Read this INSTALL.md, install Azimuthd
in a fresh local directory, and help me carry over only the history and
preferences I choose.”**

Follow the states below. Show the user the actual confirmation card and
final receipt, not the machine manifest. Never reinitialize an existing
deployment, upload credentials, or connect IM as part of onboarding.

| State | Installer Agent action |
| --- | --- |
| Discover | Install the package using the commands below if needed. Pick a fresh private state directory. Run `azimuthctl onboard probe --state-dir ./azimuth-demo --json`. This reports local readiness, not successful inference. |
| Align | Check where the software should run and which available model the user wants. Ask what is not already known about communication style and which sources/workspaces the user wants. Skipping import still allows installation. |
| Import (optional) | Run `azimuthctl onboard import --state-dir ./azimuth-demo --archive ./history.zip --owned --candidates-out ./hypotheses.json --json` for an explicitly selected single-user export; capture the JSON as a private receipt. For AGY supply `--agy-root` instead; for multi-person exports use verified `--owner-speaker` bindings. Missing roles or terminal content are not guessed. Independent files have independent source IDs; pass the same non-secret `--namespace` only for volumes from one export. For plain portable Markdown, use standalone speaker headings such as `## User:`; unstructured notes remain hypotheses. |
| Distill (optional) | Run `azimuthctl onboard distill --state-dir ./azimuth-demo --receipt ./receipt.json --candidates ./hypotheses.json --output ./preferences-draft.json --relay-program ./installer-model-relay`. The Agent supplies the relay executable (machine JSON stdin/stdout) or an explicitly selected `--model-config`. Share only selected evidence with a destination the user permits. The importer and distiller create new output files; choose new paths when revising drafts. |
| Review | Generate the structured manifest in a private file and run `azimuthctl onboard plan --state-dir ./azimuth-demo --manifest ./onboard-manifest.json`. Show the card, and use the same `plan` with `--details` for the full conditions and proposed changes. If the user edits it, revise the file and show the new card. If the user cancels, stop here. |
| Apply | After the user agrees in natural language, run `azimuthctl onboard apply --state-dir ./azimuth-demo --manifest ./onboard-manifest.json --confirmed --json`. This is an Installer Agent action, not a command the user must type. |
| Verify / hand off | Run `azimuthctl onboard verify --state-dir ./azimuth-demo --json`. Show the local Mock receipt, history coverage and the next real-model step. Default verification does not call an external model or attach Slack/QQ. |
| Resume / undo | Use `onboard resume --state-dir ./azimuth-demo --manifest ./onboard-manifest.json --json` after interruption; it does not invent a confirmation. `onboard rollback --state-dir ./azimuth-demo --json` undoes the preference batch without deleting imported history or overwriting later edits. |

Minimal manifest (the Agent resolves the directory locally; no secrets):

```json
{
  "schema_version": 1,
  "draft_id": "first-install",
  "target": {"state_dir": "./azimuth-demo", "expected_pref_revision": 1},
  "install": {"preset": "personal", "route": "cli:local", "harness": "mock"},
  "audience_profile": {},
  "pref_candidates": [],
  "source_receipts": [],
  "workspace_choices": []
}
```

For a **local Coding Agent**, run the commands locally and keep the artifacts private.
For a **remote SSH Agent**, first agree which host owns the install; discover
credentials and history on that host and use the appropriate login path below.
A **chat-only assistant** should give its user one short instruction to pass
to an agent with a terminal, not claim that it has executed anything. For all
three, external writes, scheduled scans, automatic updates and old permissions
are not enabled by onboarding.

## Install manually with the CLI

Use Python 3.11+ on Linux or WSL2. Choose one installation command:

```sh
uv tool install azimuthd
pipx install 'azimuthd[qq]'
python -m pip install 'azimuthd[slack]'
```

Use plain `azimuthd` for the terminal; add `[qq]`, `[slack]` or `[qq,slack]`
with any installer when you need those adapters. Install the model's CLI
separately and make it available on PATH. Use a fresh state directory for the
examples; do not reinitialize an existing deployment.

## 1. Initialize a terminal route

```sh
azimuthctl init --platform cli --harness codex --data-dir ./azimuth-demo
export AZIMUTH_CONFIG="$PWD/azimuth-demo/config.json"
```

Use `--harness claude`, `agy`, `opencode` or `dsh` if that is your native
CLI. OpenCode needs an explicit provider/model (for example,
`--model openai/gpt-5` if that model is available to the account). If you
only want an offline test, use `--harness mock` and skip step 2.

## 2. Choose one model source

**A. Already logged in on this machine.** Run `azimuthctl auth discover`.
Existing native login or standard service environment variables can be used
directly on a private local route. No account file or new login is required.
For OpenCode, the default managed Profile seeds a compatible local auth file
once if it has none; an explicitly configured Profile is never overwritten.

**B. Subscription on a headless host.** Codex uses device authorization
(enable it on your account if prompted):

```sh
azimuthctl auth login codex --account work
azimuthctl auth bind work --target cli:local
```

Use `agy`, `claude` or `opencode` in place of `codex` to run that CLI's
native login. If an OAuth flow needs a browser or callback on another
machine, log in there, move the native credential file over a trusted
private channel, and import it on the host:

```sh
azimuthctl auth import codex --account work --from ./auth.json
azimuthctl auth bind work --target cli:local
```

Use `auth discover` on the login machine for the correct native file and
import command. Do not upload a credential file to a chat or include its
contents in a bug report. Delete the transport copy when no longer needed.

**C. Company or self-hosted gateway.** For a local OpenAI-compatible server
with an installed model named `local-model` (replace the port and model with
the server's actual values):

```sh
azimuthctl provider add local --base-url http://127.0.0.1:11434/v1 \
  --protocol openai-completions --auth none --direct-no-proxy --model local-model
azimuthctl route set-model cli:local '{"harness":"dsh","provider":"local","model":"local-model"}'
azimuthctl provider test local
```

A service supporting multiple protocols can repeat `--protocol`; use
`openai-responses` for Codex, `openai-completions` for DSH/OpenCode, or
`anthropic-messages` for Claude Code. For a private gateway, load
`GATEWAY_TOKEN` and `ORG_ID` into the service environment by your normal
secrets mechanism, then register the references:

```sh
azimuthctl provider add company --base-url https://gateway.example.com \
  --protocol openai-responses --protocol anthropic-messages \
  --auth bearer --api-key-env GATEWAY_TOKEN --header 'X-Organization={env:ORG_ID}'
azimuthctl route set-model cli:local '{"harness":"codex","provider":"company","model":"gpt-5"}'
azimuthctl provider test company --protocol openai-responses
```

Use `--auth api_key` for `x-api-key`, `--account ID` to use a managed API-key
account (an explicitly bound route key takes precedence over the gateway default),
`--direct-no-proxy` for direct access, and `--ca-bundle /absolute/path.pem`
for a private CA. Replace gateway examples with your real endpoint and model.
A 2xx probe checks the model-list endpoint, not completion or quota.

**D. Official API key.** Load the standard key into the service environment
and use the corresponding native CLI without a gateway. To select a
particular key explicitly:

```sh
azimuthctl auth set-key work-api --harness codex --env OPENAI_API_KEY
azimuthctl auth bind work-api --target cli:local
```

For Claude Code use `--harness claude --env ANTHROPIC_API_KEY`; for DSH use
`--harness dsh --env DEEPSEEK_API_KEY`. Use `--stdin` or `--file PATH`
(private 0600 file) to store a managed key rather than an environment
reference. Never pass the key as a command argument.

`accounts.json` stores references only. Managed credential directories are
0700 and files 0600. A single account needs no switching rules. On a fresh
local installation `init` can discover and bind a login in one step; for
scripted installation use `init --import-login native` or
`init --import-login DEEPSEEK_API_KEY` with the matching Harness.
For Slack/QQ, bind the account to the actual `surface:route-id`.
`azimuthctl auth bind --pool primary backup --target cli:local` declares an
ordered pool without editing JSON; use `--archetype NAME` or
`--defaults global|PLATFORM` for a wider scope. An explicit
binding never falls back to an unbound host account. Older
`preferred_agy_account`, `custom_providers` and `harnesses.claude.base_url`
remain accepted. Credential selection does not change a Harness's
supported isolation modes.

### Optional local switching policy

Native logins that write refresh credentials directly share an account lease.
By default, `contention: queue` waits for the shorter of the attempt deadline
and `wait_timeout_seconds` (30 seconds by default). A busy account can fall
through the existing fallback plan. `skip_busy` attempts acquisition once;
`exclusive` rejects sharing a file-writing account across routes.
API-key connections do not need the native writer lease.

For a multi-account route, `switch_strategy: ordered` uses the stated order
and returns to the primary when its cooldown ends; `sticky_until_error` keeps
the last healthy member in the current worker's memory. `switch_order:
account_first` tries the rest of a compatible account pool before switching the
model; `model_first` tries the next allowed model first. These are optional
fields under `account_policy`. For example, set
`purpose_overrides.fast_role.contention: skip_busy` to keep fast classification
from waiting behind a long request. Purpose overrides do not grant access to
an account or authorize sending data to another endpoint.

Use `azimuthctl auth migrate-legacy` to preview legacy AGY bindings. Apply
only during a controlled cutover after stopping the original credential
writers; do not run imported and original OAuth grants concurrently.

## 3. Verify a turn

```sh
azimuthctl auth status
azimuthctl doctor
azimuthctl chat --once 'Reply with pong' --json
```

Check that the intended Harness ran, it returned the expected reply and
the receipt is confirmed. A real Harness may use your model quota.
`auth status` is local and read-only unless you pass `--probe`, which sends
the key only to a gateway explicitly associated with that account or its
effective route. An account without a verified gateway association reports
local readiness only.

## 4. Start the service

```sh
azimuthctl up --plan
azimuthctl up
```

For Slack or QQ, follow the relevant [adapter instructions](docs/quickstart.md#3-add-a-real-im-adapter)
first. Local health and a terminal receipt do not prove delivery to an IM
group. Check the intended platform and a confirmed receipt after adding it.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Gateway 401 / 403 | Verify the environment variable is present in the launching process and the gateway expects bearer vs. `x-api-key`. |
| Gateway 404 | Verify the protocol and base URL. Pass the API root, not `/chat/completions` or `/messages`. Claude's trailing `/v1` is normalized. Some gateways implement inference but no model-list endpoint. |
| Proxy or TLS failure | Check proxy variables or use `--direct-no-proxy` for a private endpoint; install the private CA via `--ca-bundle` rather than disabling verification. |
| WSL2 startup | Put state and sockets on the Linux filesystem; see the [WSL2 setup notes](docs/quickstart.md#2-use-dsh-instead-of-mock) for a Windows-hosted bridge. |
| Credential scope or permissions | Use the service OS account, 0700 private directories and 0600 credential files. Bind the intended account; do not expose the host credential home to the route. |
