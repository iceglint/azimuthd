# Standalone Slack configuration

[简体中文](README.zh.md)

Create and install the Slack app using the [manifest](slack-app-manifest.yaml),
enable Socket Mode, and invite the bot to the selected channel. Run as the
service account, replacing the example IDs. **Before preflight**, save
`SLACK_APP_TOKEN` and `SLACK_BOT_TOKEN` as separate `KEY=value` lines in
`./cortex-data/slack.env` with mode `0600`. Do not pass tokens on the command line.

```sh
python -m pip install 'azimuthd[slack]'
azimuthctl init --platform slack --data-dir ./cortex-data \
  --team-id T_YOUR_TEAM --owner-user-id U_YOUR_USER \
  --slack-bot-user-id U_YOUR_BOT --slack-channel-id C_YOUR_CHANNEL
azimuthctl doctor --config ./cortex-data/config.json
azimuthctl up --config ./cortex-data/config.json
```

Doctor checks local configuration and reports the observed state. The
managed command starts Core, workers, an independent listener and a Slack host.
The listener verifies the bot's identity with
Slack at connection time. No checkout or handwritten JSON is required.
Use `--slack-credential-file` to point to an existing credential file.
The example JSON files are for manual migrations; their relative paths are
resolved from the processes' working directory.

The workspace-template directory provides a status command and headless login
instructions. Test the selected channel with !help before
using an authenticated backend.

## Paths and optional integrations

- Core config: pass a path explicitly, or set `AZIMUTH_CONFIG`. For state, set
  `AZIMUTH_DATA_DIR`; otherwise an existing `/srv/cortex` is used, then the
  XDG state directory. A user-level config lives in the XDG config directory.
- Harness binaries are resolved from explicit configuration, the corresponding
  `CORTEX_CODEX_EXECUTABLE`, `CORTEX_AGY_EXECUTABLE` or `CORTEX_DSH_EXECUTABLE`,
  and then PATH. See [custom providers](../../docs/custom-providers.md) for OpenAI-compatible endpoints.
- Set `CORTEX_INFRASTRUCTURE_CONTEXT` to a Markdown file for private infrastructure
  guidance. For private session prompts, configure `infrastructure_guide` to
  point to the deployment's tools index. An optional
  external tool collection may be selected with `CORTEX_SHARED_TOOLS_DIR`.
- Optional routing targets are not prepopulated: use `CORTEX_FEED_CHANNEL`
  for preference notifications, `CORTEX_INCIDENT_REPAIR_CHANNELS` for
  incident priority and `CORTEX_NON_COORDINATOR_CHANNELS` for parent resolution
  (the last two accept comma-separated channel IDs).
- Local formula rendering accepts `CORTEX_RENDER_SERVICE_ROOT` (Markdown/KaTeX
  modules), `CORTEX_PLAYWRIGHT_RUNTIME` (node, Chromium and Playwright) and
  `CORTEX_RENDER_TIMEOUT` in seconds. The default timeout is 30 seconds.

## Platform routes

Slack and QQ retain their existing channels/groups schema. Local platforms
use the same declarative file, for example:

```json
{"platforms":{"cli":{"routes":{"local":{"workspace":"/srv/cortex/workspace"}}}},
 "defaults":{"policy_packs":"all"}}
```

Adapters can register a `PlatformAdapter` object directly or expose it through
the Python entry point group `azimuthd.core.platforms`. Core services activate hooks
only when needed. `RouteTable.session_policy(platform, channel)` checks the
route, the platform's defaults, then global defaults. An explicit empty list
is not treated as a missing setting.

Set `turn_timeout_seconds` on a Slack channel route to override
`defaults.slack.turn_timeout_seconds` and the Slack adapter's top-level
setting. A positive number sets the turn deadline in seconds; JSON `null`
removes it and the worker renews the Task API lease while the turn runs.
The setting applies to the next turn (including timer/job wakeups in existing
threads), not to turns already in flight. Cancellation and transport recovery
are unchanged.

### Optional Dreaming schedule

The `dreaming.cron.example` and `dreaming-preview.{service,timer}.example`
files show how to schedule a local **dry run**. Edit paths before installing
anything. Nothing in onboarding copies or enables these files. Real runs
also require a configured job and an authorized runner/Task API lease; do not
write a task token into a cron table or unit.

## Rich rendering

Markdown, KaTeX, Mermaid and Emoji images are optional. The wheel contains
the renderer code, not the Node dependencies, Chromium or the Emoji font.

```sh
pip install 'azimuthd[rendering]'
azimuthctl init --data-dir ./demo
export AZIMUTH_DATA_DIR="$PWD/demo"
azimuthctl render setup
azimuthctl render status --json
azimuthctl serve
# In another terminal with the same data directory:
md-render render report.md --layout landscape -o ./images
```

Setup needs Node.js 22.12+, npm and a supported Chromium host. Install the
OS packages required by [Playwright](https://playwright.dev/docs/browsers)
and a CJK font (e.g. Noto Sans CJK on a minimal Linux system) for Chinese
text. The renderer uses browser font discovery on Linux/macOS; override local
font family names with `RENDER_SERVICE_SANS_FONT`, `RENDER_SERVICE_CJK_FONT`
or `RENDER_SERVICE_MONO_FONT`. Setup downloads the [pinned Noto Emoji
COLRv1 font](https://github.com/googlefonts/noto-emoji/tree/v2.051/fonts) and
verifies the bytes. The font is under the SIL Open Font License 1.1;
the [license](../../src/azimuthd/core/capabilities/media/rendering/service_assets/Noto-Emoji-OFL.txt)
ships alongside the renderer. The service uses local or embedded fonts and
scripts; Mermaid rendering does not fetch scripts from the network.

Reuse an existing browser and compatible font with
`azimuthctl render setup --chromium PATH --emoji-font PATH`
(or `RENDER_SERVICE_CHROMIUM` and `RENDER_SERVICE_EMOJI_FONT`).
For offline setup, supply these files and prepopulate the npm cache for the
shipped lockfile; use `npm_config_offline=true`. If only the Emoji download
fails, setup reports system-font fallback. The runtime lives in
`<data_dir>/render-runtime` by default; use `CORTEX_RENDER_RUNTIME_DIR` or
`--runtime-dir` (use the same location for serve/status).

`azimuthctl serve` uses a ready local runtime on a free loopback port and
stops it at shutdown. Set `renderer_port` to select a fixed port, e.g. for
another process. An explicit `renderer_url` wins; `renderer_enabled: false`
disables local autostart. If setup is absent, Core still accepts text.
`azimuthctl render serve --port 18187` runs the renderer separately; set
`renderer_url` in separately launched Slack/QQ adapter configurations when
using that deployment mode. Slack's local formula fallback discovers this
same source and runtime unless explicitly overridden.

The default Compose image stays lightweight; it does not provision Chromium.
Use a private external renderer with `renderer_url`, or prepare a custom
image with Node/Chromium dependencies and run setup under the container's
service user. Do not expose the unauthenticated render port to the Internet.
# DSH Web behind HTTPS

Set the optional `dsh_web` object in the Azimuthd configuration. It accepts
`enabled`, `profile`, `dsh_executable`, `dsh_home`, `host`, `port`,
`public_url`, and `trusted_hosts`. `azimuthctl doctor` validates these values.
Run `azimuthctl service render --config /path/to/config.json` to inspect the
Linux user units, then use `service install`, `service status`, or `service
uninstall` with the same `--config`. Install and status report whether systemd
user linger is enabled. `azimuthctl up --with-web` is a foreground integration
runner. Use `azimuthctl web-url --config /path/to/config.json` to retrieve the
current authenticated URL after the Web plugin has written its runtime file.

Run DSH Web on the host loopback address and set `dsh_web.public_url` to the
HTTPS origin and `dsh_web.trusted_hosts` to its authority. The templates use
Linux host networking so the proxy reaches `127.0.0.1:3080`. Select one proxy
with `docker compose -f docker-compose.dsh-web.yml --profile caddy up -d` or
`--profile nginx up -d`. Set `DSH_WEB_DOMAIN` for Caddy. For Nginx, edit the
server name and provide `DSH_TLS_CERT_DIR` containing `fullchain.pem` and
`privkey.pem`. Both templates disable access logging of the query string.

DSH exchanges the initial authenticated URL for a signed browser cookie.
The default cookie has a 30-day absolute lifetime and persists across browser
restarts. Treat the URL and the browser session as credentials.

The Web plugin writes `dsh-web-<profile>.runtime.json` atomically in the data
directory with owner-only mode `0600`. It contains `pid` (integer),
`process_start_time` (Linux `/proc/<pid>/stat` field 22 in clock ticks, encoded
as a decimal string), `instance_id` (string), `profile` (string),
`advertised_url` (string), and `authenticated_url` (string). The process removes
its own record on exit. `web-url` checks the file owner and permissions, profile,
PID and process start time before returning the URL.
