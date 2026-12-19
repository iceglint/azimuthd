# QQ via OneBot v11

[简体中文](qq-adapter.zh.md)

Install `azimuthd[qq]` and run a **OneBot v11 bridge you provision yourself** (such as NapCat,
LLOneBot, or Lagrange). Azimuthd does not install or operate a QQ client. Choose one gateway
for the bridge account:

- **Built-in gateway (recommended for a new local setup):** run
  `azimuth-qq-gateway --config ./qq-state/config.json`. It connects to the bridge's forward
  WebSocket, stores messages and ACK positions in local SQLite, and uses standard OneBot HTTP
  actions to send messages and fetch media.
- **Existing external gateway:** leave it running and keep `providers.qq.base_url` (or
  `AZIMUTH_QQ_GATEWAY_URL`), the independent QQ listener, and existing credentials unchanged.
  Do not start the built-in gateway or run both listeners for the same account/routes.

## Built-in setup

For a new install, use the [managed quickstart](quickstart.md#3-add-a-real-im-adapter): pass
the QQ IDs and OneBot endpoints to `azimuthctl init`, then run `azimuthctl doctor` and
`azimuthctl up`. No manual route JSON is required. The following manual sequence is for
operators composing individual services themselves. Do not run it alongside `up` for the same
instance.

### Manual component setup

1. Install in a Linux virtualenv and initialize. This example uses an authenticated Codex CLI;
   for another harness first check that it runs under the same service account.

   ```sh
   python3 -m venv .venv
   . .venv/bin/activate
   python -m pip install 'azimuthd[qq]'
   azimuthctl init --data-dir ./qq-state --platform qq --harness codex
   ```

2. Add the following `providers.qq` entry in the generated `config.json`. Set the two endpoints
   to your bridge's HTTP and forward WS addresses. Put the bridge's access token in `onebot.token`
   beside the config, outside agent workspaces (owner-only permissions); omit `onebot_token_file`
   if your bridge has no access token. File paths here are relative to `config.json`.

```json
{
  "providers": {
    "qq": {
      "base_url": "http://127.0.0.1:9088",
      "bot_user_id": "100000001",
      "owner_user_id": "100000002",
      "factory": "azimuthd.surfaces.qq.product.provider:create_provider",
      "binding_factory": "azimuthd.surfaces.qq.product.bindings:create_bindings",
      "onebot_token_file": "onebot.token",
      "local_gateway": {
        "onebot_http_url": "http://127.0.0.1:3000",
        "onebot_ws_url": "ws://127.0.0.1:3001/",
        "media_roots": [],
        "media_origins": []
      }
    }
  }
}
```

   In NapCat, enable a OneBot 11 **WebSocket server (forward WS)** and an **HTTP server**, not a
   WebSocket client (reverse WS). Prefer loopback binds when both programs run on the same
   machine. Use your configured ports.

   | Setting | Connection | Example |
   | --- | --- | --- |
   | `providers.qq.base_url` | Core and QQ host → Azimuthd Gateway | `http://127.0.0.1:9088` |
   | `local_gateway.onebot_http_url` | Gateway → NapCat HTTP actions (send and lookup) | `http://127.0.0.1:3000` |
   | `local_gateway.onebot_ws_url` | Gateway → NapCat forward WS (events) | `ws://127.0.0.1:3001/` |

3. In schema v3 `routes.json`, add a group under `platforms.qq.groups`. The group ID is the
   object key; the bot must already be a member of the group. A private workbench:

```json
{"100000011": {
  "name": "research",
  "access": "private",
  "authorized_senders": ["100000002"]
}}
```

   A public community (az-like):

```json
{"100000022": {
  "access": "public",
  "preset": "az_like"
}}
```

   Set `providers.qq.bot_user_id` and `providers.qq.owner_user_id` in `config.json`. Authorized
   private senders do not gain owner privileges. Models inherit `defaults.qq.model` then
   `model_roles.default`. By default each private group gets its own workspace under
   `defaults.workspace_root` (or `<data_dir>/workspaces`), and each public group has its own
   `<data_dir>/public/<group_id>/{workspace,codex-home,agy-home}`.

4. In separate terminals, activate the same virtualenv and start these commands in order from
   the same directory:

   ```sh
   azimuth-qq-gateway --config ./qq-state/config.json
   azimuthctl service --config ./qq-state/config.json
   azimuthctl workers --config ./qq-state/config.json
   azimuthctl qq-private --config ./qq-state/config.json
   ```

   Check `http://127.0.0.1:9088/health` for `onebot_ws_connected: true` and `/api/groups` for
   your group. Check Core at `http://127.0.0.1:18184/health`, a fresh heartbeat in
   `qq-state/workers-health.json`, and the private group at `http://127.0.0.1:18185/health`. For
   public groups start `azimuthctl qq-public --config ./qq-state/config.json` (health port 18186).
   No checkout or existing history database is required. If the Unix socket path is too long,
   choose a shorter data-directory path.

5. From the authorized QQ account, send `!help` in the private group (or `@bot !help` in a
   public group). After the reply appears, check the latest records with SQLite on the host:

   ```sh
   sqlite3 -readonly ./qq-state/core.sqlite3      'SELECT d.target,d.state,p.state,p.receipt FROM deliveries d JOIN delivery_parts p USING (delivery_id) ORDER BY d.created DESC,p.ordinal LIMIT 5;'
   ```

   The delivery is `delivered`, its parts are `delivered` with a `confirmed` receipt containing
   the native QQ message ID. Send a simple task next to verify your selected harness replies. A
   private workbench is a private group; the built-in gateway does not handle QQ friend DMs.

### Multiple groups, separate workbenches; one group, parallel work

Private groups default to one coordinator. Ask it to take on work, ask "what is running?", or
request a merged card of the steps. Background workers use `model_roles.worker`, falling back to
the default role if undeclared. Routing and progress cards use deterministic rules without a
separate `fast` role or when its call fails. Explicit `routed` (route each message to a work
thread) and `direct` (no coordinator policy) remain available.

From a private coordinator, the owner can ask to add a group or change an existing group's
execution mode. The assistant displays the route, workspace and model before asking for a
separate confirmation; reply with the short confirmation sentence shown (an "okay" from another
user, an earlier turn, or a different preview does not write configuration). Terminal equivalents:
`azimuthctl qq groups`, `azimuthctl qq add-group 100000011 --access private`, and
`azimuthctl qq set-mode 100000011 --mode direct`. In-place mode changes do not change a group's
access tier.

The public preset responds to @mentions, uses independent request sessions with same-sender
reply/short-window continuation (900s for quoted replies, 180s for explicit unquoted
continuation, six turns), and uses compact group context and native mentions. It forwards text
over 450 characters as a merged card when the bridge supports native forwarding. Model listing
and member calibration/configuration are unavailable in public; the configured QQ owner can
switch the public group's model. Optional top-level switches: `status_reactions`,
`active_participation`, `group_schedules`. The built-in gateway uses the configured bridge's
merged-forward actions; a bridge without those extensions cannot deliver a native process card.

### Data, media and network

- Default bind is `127.0.0.1:9088`, and the default database is
  `<data_dir>/qq-gateway/gateway.sqlite3` on a local filesystem. Override `local_gateway.host`,
  `port`, or `data_dir` explicitly and match the URL in provider and route config. Non-loopback
  binds require explicit client-facing `providers.qq.base_url` and `local_gateway.token_file`,
  matching bearer credentials on provider/host, and firewall + TLS restrictions. This is a
  trusted adapter API, not an agent-facing or multi-tenant service.
- For a local bridge, list only dedicated media cache directories in `media_roots` (same paths
  seen by the bridge). For a bridge returning media URLs, list exact approved
  `scheme://host[:port]` origins in `media_origins`. Both default to empty to prevent untrusted
  messages from reading local files or requesting internal services (SSRF). Enable only the
  needed source, e.g. `"media_roots": ["/var/lib/onebot/media"]` (an existing dedicated
  directory) or `"media_origins": ["http://127.0.0.1:3000"]` only if it serves trusted media.
  Redirects and arbitrary URLs/paths are rejected; DNS origins must resolve to public addresses
  (use an explicit IP origin for a private-network bridge).
- Image and voice can be fetched by message and media index (16 MiB and 15 seconds per read).
  The gateway requests WAV from OneBot; if the bridge returns SILK, optional `pilk` in the
  gateway environment decodes it and wraps the PCM as WAV (no gateway-side FFmpeg required). A
  missing decoder reports `silk_decoder_unavailable`.
- Built-in mode covers standard group messaging, reliable intake, history, and image/voice
  retrieval. Bridges offering `set_msg_emoji_like` support reactions; mobile presence,
  bridge-specific voice send-back workflows, and nonstandard file/sticker actions need the
  corresponding external gateway. Standard OneBot `record` segments work on the canonical send API.
- SQLite preserves records and independent consumer positions across restarts until matching
  ID and position are ACKed. On a subscription change, keep the same consumer ID and chat/channel
  to update the filter without dropping pending events or replaying scanned history; a new ID
  creates a new consumer. OneBot v11 does not guarantee WS replay while the gateway itself is
  disconnected, so run it independently of Core updates.

## Reply presentation and status reactions

Normal replies are sent as text. Structured Markdown replies use the optional renderer
(default loopback port `18187`, overridable via `renderer_port`, `AZIMUTH_RENDER_PORT`, or
`azimuthctl render serve --port PORT`) when configured and reachable; otherwise QQ receives
the original readable text, including code and lists.

Version 3 QQ routes show best-effort turn status reactions by default in private and public
groups: 👀 (accepted input), 🛠 (tool activity), ⏳ (active native background work), and ✅
(confirmed completion), plus a short text notice on terminal turn timeouts. Set
`"status_reactions": false` on a group to disable the built-in sequence; routes with custom
working or completion emoji keep their custom behavior unless they explicitly opt in. The
built-in gateway uses OneBot's `set_msg_emoji_like` extension only for configured chats (never
archive-only groups); if the bridge lacks the extension, replies still deliver normally.

## Route isolation and turn timeouts

**Private:** bind only authorized owners/collaborators to the intended workspace for remote
control and in-flight interaction. **Public:** give the group a separate sandboxed workspace,
backend state and tool policy without private host access. A route scope is classification, not
a sandbox implementation: configure and validate the public execution policy before enabling the
listener. Never fall back to the private owner's workspace or credentials, and verify actual
receipt of an allowed message on each authorized route before putting a deployment in service.

Set `turn_timeout_seconds` on a QQ group route (alongside `agent` and `configuration`) to
override its turn budget: JSON `null` disables the deadline (including retry/fallback), while a
positive number sets seconds. The runtime still checks native startup/transport, renews the
worker's expiring task credential lease, and preserves user interrupts and lost-worker recovery.

Without a group-level override, `configuration.agy.turn_timeout_seconds` sets the optional AGY
turn budget for persistent and per-request sessions; when omitted, AGY inherits the group's
effective `configuration.codex.turn_timeout_seconds`. Legacy AGY `print_timeout_seconds` and
`process_timeout_seconds` are accepted for compatibility only and do not set ACP turn deadlines;
migrate deliberate per-request deadlines explicitly to `agy.turn_timeout_seconds`.

See [Voice transcription](voice.md) for ASR setup and QQ SILK conversion.

### Help and personal calibration

Send `!help`, `!h`, or `/help` (optionally with `commands`, `models`, or `integrate`; full-width
`！` is accepted). Where subscription is at-only, mention the bot on the command **and on each
questionnaire reply**; this does not change gateway admission. Quote a previous bot message to
continue that conversation where the route permits it.

`!m` and `!m list` show the current model and enabled directory. When permitted to switch, copy
an exact `!m HARNESS/MODEL` command from help (`/model` is also accepted). A group with
`model_list_enabled: false` still supports checking the current model.

Use `!calibrate` or `/calibrate` (`start`, `status`, `reset`, `cancel`) to manage your own draft
in that group. A public group must set `allow_member_calibration: true` on the binding. Answers
and cards are ordinary visible group messages; use a restricted group to avoid exposing them.


## Public QQ fast authorization

Set fast_provider_access on an individual public group route in trusted deployment
configuration. DSH uses the grant for its selected provider only. Supply an
absolute path to a group-only credential file and an HTTP(S) endpoint; host key
files, environment credentials, and discovered provider endpoints are not used.

```json
{
  "fast_provider_access": {
    "deepseek-official": {
      "api_key_file": "/path/to/group-only.env",
      "base_url": "https://api.example.org"
    }
  }
}
```

For built-in DeepSeek the file supplies DEEPSEEK_API_KEY. Custom DSH providers
use DSH_API_KEY by default; api_key_env can be set in the same grant. The direct
deepseek_http helper also uses the deepseek-official grant, with the full JSON
completion URL as base_url. Keep key files outside the group workspace under
operator control. A candidate without a grant is skipped; the rest of the
permitted chain or local rules still apply. Private defaults are unchanged.
