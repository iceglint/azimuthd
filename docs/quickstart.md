# Quickstart

For one account, use `azimuthctl init` to discover a local native login or
an environment key; the local install can bind it without editing JSON.
Use `azimuthctl auth bind --pool primary backup --target cli:local` only if
you want backup accounts. The optional [switching policy](../INSTALL.md#optional-local-switching-policy)
covers queueing, failover order and separate defaults for fast or audio calls.

[Install and choose a model source](../INSTALL.md)

[简体中文](quickstart.zh.md)

[Ask an AI agent to install](../INSTALL.md#install-with-your-ai-agent)

## 1. Run an offline turn

Install Python 3.11+ and run the commands below from a writable directory. You can also install the wheel from [GitHub Releases](https://github.com/iceglint/azimuthd/releases), or clone the repository and run `python -m pip install .` in the checkout.

```sh
python -m pip install azimuthd
azimuthctl init --data-dir ./demo --dry-run --json
azimuthctl init --data-dir ./demo
azimuthctl doctor --config ./demo/config.json
azimuthctl chat --config ./demo/config.json --once "ping" --json
```

The JSON result contains text, a turn ID, a delivery ID and a confirmed terminal
receipt. Initialization makes the data directory private (0700) and writes
configuration files at 0600. Defaults: `$AZIMUTH_DATA_DIR` or `./cortex-data`,
a workspace under that directory, a Mock route and the default Policy Packs.
An API that is offline is a doctor warning; an API that responds but reports a
failure is an error. Set `AZIMUTH_CONFIG` when reusing a non-default location.
`--force` replaces the generated routes and config, so review or back up any
local edits first. `--enable-dreaming` creates an empty job list; nothing runs
until you configure and invoke a job.

Container: `docker compose run --build --rm chat` runs the same turn. To run
the local Core API (Mock only; no IM listeners), use `docker compose up --build -d --wait cortex`.
The API binds to container loopback by default, with no published port.
This entrypoint does not run the managed router, workers or incident bridge.
The API and demo use separate stores, since each has its own Outbox consumer.

## 2. Use DSH instead of Mock

Install the terminal plugin with `dsh plugin --profile tui add dsh-plugin-azimuthd`; see the [plugin guide](dsh-plugin.md) for a release tarball alternative.

Install DSH in your own terminal. The default headless DSH backend requires
`DEEPSEEK_API_KEY`; web login alone is not sufficient. Set the variable in the
environment that runs Azimuthd. For a service, use a private `deepseek.env`
(mode 0600; set `deepseek_api_key_file` in `config.json` to specify its path).
Create a separate state directory and select the native DSH driver:

```sh
azimuthctl init --data-dir ./dsh-demo --dsh-executable "$(command -v dsh)"
azimuthctl doctor --config ./dsh-demo/config.json
azimuthctl chat --config ./dsh-demo/config.json --harness dsh --once "Say hello"
```

The last command actually calls DSH using its configured provider; it is not
an offline mock and may incur model usage. The local owner terminal is trusted.
Use a workspace you intend DSH to access. See also [the DSH plugin](dsh-plugin.md).

Managed IM deployments can use DSH, OpenAI Codex, AGY or Claude Code. See
[custom endpoints](custom-providers.md) and [voice setup](voice.md).

**WSL2:** Keep state (SQLite and Unix sockets) on the Linux filesystem (e.g.
`~/azimuthd-data`), not under `/mnt/*`. For a Windows-hosted OneBot bridge,
Windows 11 22H2+ supports `networkingMode=mirrored` under `[wsl2]` in
`%USERPROFILE%/.wslconfig` to reach it via `127.0.0.1`; with NAT use the Windows
host IP. See [Microsoft's networking guide](https://learn.microsoft.com/windows/wsl/networking).

## 3. Add a real IM adapter

Choose one of the five presets at setup:

| `--preset` | Intended use | Available setups |
|---|---|---|
| `personal` | Owner-run workbench, optional project folder | QQ, Slack, local |
| `collaboration` | Verified owner and collaborators; quiet progress and private tools | QQ, Slack |
| `community` | Public audience with independent persistent group state and a layered sandbox | QQ public groups |
| `fleet` | One shared read-only service directory; separate execution and history for each group | QQ public groups; repeat `--qq-group-id` and supply `--shared-service` |
| `frontback` | Private back office and separately sandboxed public front desks, with separate audience guidance | QQ front desks; private QQ or Slack back office |

The public presets depend on a hard execution sandbox, not just a visibility
label. The built-in Slack adapter supports private/collaborative channels and
can host the back office; the built-in public execution sandbox is integrated
with QQ. Other IM adapters can implement the [same Core contract](writing-im-adapters.md).
The front/back preset separates the routes and audience memory: common guidance is the default,
and each front desk can override it without changing the private preferences. Deployments
can opt into reviewed observation and narrow outbound actions separately;
startup never grants those permissions or schedules a message.

Install the adapter extras and configure your authenticated execution harness
under the same service account. Example, after provisioning a local OneBot v11
bridge:

```sh
python -m pip install 'azimuthd[qq]'
azimuthctl init --platform qq --preset personal --data-dir ./qq-state \
  --qq-owner-id 100000002 --qq-bot-id 100000001 --qq-group-id 100000011 \
  --onebot-http-url http://127.0.0.1:3000 --onebot-ws-url ws://127.0.0.1:3001/
azimuthctl doctor --config ./qq-state/config.json
azimuthctl up --config ./qq-state/config.json
```

Add `--onebot-token-file /path/to/onebot.token` when the bridge requires an
access token. See [the QQ guide](qq-adapter.md) for an existing gateway and
[Slack setup](../deploy/standalone/README.md) for Socket Mode. With
`--preset frontback --platform qq`, add a separate
`--qq-backoffice-group-id`, or select both QQ and Slack and supply the Slack
app and channel IDs. Use `--workspace` for the private project's directory.
For QQ collaboration, repeat `--qq-collaborator-id`; these accounts can use
the room but do not become the owner.

Verify the first live reply in three steps:

1. **Configuration ready:** run `doctor`. Offline `ok: true` means the
   configuration checks passed; it does not mean the stack is running. If
   `ready_for_live: false`, follow `setup_issues` and `live_next_step`.
2. **Platform connected:** run `up` and check that the OneBot forward socket or Slack Socket Mode is
  currently connected. A stale listener heartbeat does not count.
3. **Delivery verified:** every selected channel or group has a confirmed
  native message receipt for this managed run. Send `!help` (mention the bot
  in a public QQ group), check that its reply appears in the intended place,
  then try an ordinary task. Startup does not send test messages or confirm
  business handoffs for you.

Use `up --plan` or `doctor --json` to inspect the same plan. `up` is for
foreground integration testing; it does not restart exited children.
Use systemd units with `Restart=on-failure` for long-running production.
Ctrl-C stops only its own children. Failed components and next
steps appear in the operator's terminal, and logs stay in the state
directory. The optional local renderer uses 18187 by default; without it,
replies remain readable text. Use a separate state directory for offline
`chat` while a managed service is running. Existing external service
managers retain ownership; do not start the same listeners twice.

## Package updates

`azimuthctl init --auto-update` opts in for a new configuration. For an
existing configuration use `azimuthctl update --enable` or add the top-level
field `"auto_update": true`. Missing, `false` and `"notify"` all default to
read-only notifications; set `{"enabled": false, "notify": false}` to turn
notifications off as well. For example:

```json
{
  "auto_update": {
    "enabled": true,
    "scope": "minor",
    "check_interval_hours": 6,
    "restart_policy": "idle",
    "sync_dsh_plugin": true
  }
}
```

`stable` follows any newer stable release; `minor` stays on the same major
version; `patch` stays on the same major and minor. Pre-releases and yanked
Python releases are skipped. Auto-check cadence is 1–168 hours (default 6);
doctor's notification cache defaults to 24 hours with a two-second registry
deadline. `azimuthctl update --status` only reads state; `--check` refreshes
it; `--dry-run` previews without changing anything; bare `azimuthctl update`
requests an immediate installation. `--version <version> --force` retries a
previously failed stable version within your scope. `--disable` turns off both
automatic installs and notifications; `--notify` restores notifications only.

Supported environments are `uv tool`, `pipx`, and writable virtualenvs.
Git/editable installs, containers, externally managed Python and non-writable
environments are skipped. Installation waits for live turns and sends to
finish, backs up SQLite, and verifies the new package in a separate process.
Failed releases are rolled back and not retried automatically. With
`restart_policy: "idle"`, a recognizable systemd service or an explicitly
configured local restart action can restart after verification; a foreground
process needs a manual restart. A venv update first stages the new wheels and
the previous wheels for every dependency it would replace. If they are not
available, it does not mutate the environment.

For mirrors, use `pypi_index_url` (`AZIMUTHD_PYPI_URL` override) for the PyPI
base or its `/simple` URL; the mirror must also serve `/pypi/azimuthd/json`.
Use `npm_registry_url` (`AZIMUTHD_NPM_REGISTRY_URL` override) for the npm
registry origin. `restart_command` (an argument array), `systemd_units`,
`dsh_profiles` and registry URLs are local configuration only.
`AZIMUTHD_NO_AUTO_UPDATE=1` or `CI=true` disables installation and restart;
`AZIMUTHD_NO_UPDATE_CHECK=1` additionally stops network version checks.

In Slack or QQ, send `!update status` or `!update check`. Owners can use
`on`, `off`, `notify`, `every 6h` (or `every 3d`), `scope stable|minor|patch`,
`restart idle|manual`, `dsh on|off`, or `now`. For example, send
`!update now` to request one update; execution waits for the receipt to be
delivered. Public channels expose no update state; semi-public channels omit
installation details. QQ accepts `/update` and `！update` as well. To use
native Slack `/update`, install the supplied manifest with the `commands` scope
(reauthorize an existing app); it posts the result to the invoking channel.
The task-lease interface `azimuth-task update-status --json` is read-only.

### Discover features from chat

Once connected, send !help (or !h) for a short guide without needing model
login. Topics: !help commands, !help models, and !help integrate. In ordinary
chat, you can also ask which models can be selected or how to bring your own
script or workflow. The assistant checks this instance and returns commands
you can copy; it does not perform model changes on your behalf.

Use !m for current model information and !m list where the directory is
available. Where you may change defaults, !m HARNESS/MODEL (for example
!m dsh/deepseek-v4-pro if listed) selects the specified harness and model.
Slack changes the default for **new** threads. An unquoted QQ command changes
the group default and updates persistent conversations that follow it from
their next turn. Individually pinned conversations are unchanged. Quoting a
previous private conversation switches only that conversation. Start
optional communication calibration with !calibrate. See
[calibration](audience-calibration.md) and the [QQ guide](qq-adapter.md).

## Model and route configuration

`routes.json` declares the model used for a new Slack thread or QQ conversation.
An explicit turn/thread choice takes precedence; editing the route file directly
does not rebind an existing native session. A role can update an unpinned binding only within its
existing harness and provider. The `default` model ID asks the harness to select
its own native default.

- `azimuthctl init --harness codex --model MODEL --effort medium` initializes the default role.
- `azimuthctl models status` shows declared roles, concrete specs and local availability evidence.
  `azimuthctl models list --live` queries the harness/provider catalogs.
- `azimuthctl models set-role worker codex/MODEL` changes a role.
- `azimuthctl route show slack:CHANNEL` shows the declaration layers and winning source.
  `azimuthctl route set-model slack:CHANNEL role:worker` selects a role; use `reset`
  to inherit the platform/global default.
- `azimuthctl qq groups` queries the configured gateway.
  `azimuthctl qq add-group 123456 --access private --authorized-sender 234567` registers a group.
  Private workbenches use a coordinator by default; ask in QQ for a progress
  summary or process card. Set the QQ owner in config to preview and confirm
  new groups or mode changes by chat. For a community use
  `--access public --preset az_like`. See the [QQ guide](qq-adapter.md).
  Configure `providers.qq.bot_user_id` and, if not using the local default, `providers.qq.base_url`.
  Public routes get distinct workspace and harness homes under `data_dir/public/GROUP/`
  unless explicit isolated paths are supplied.
- A model argument may be `role:NAME`, `HARNESS/MODEL`, or a quoted JSON
  object with `harness`, `model` and optional `effort`, `provider` and `fallbacks`.

Pass `--config PATH` on any of these subcommands to target a specific instance.
For existing installations, preview the migration using
`azimuthctl route migrate-legacy --config PATH --output candidate.json --audit-report audit.json`.
Inspect model differences and public workspace/home moves before any rollout.
Without `--apply`, the command writes only the candidate and reports, never the
live route table or model-default database. Keep the candidate private: its
existing deployment-specific routing settings are copied into it.
