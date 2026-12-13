# Operational security

- `azimuthctl init` creates an owner-only `admin.token` and sets
  `admin_token_file`. Existing installs without that setting retain legacy
  loopback-only management. Before enabling it, configure the operations
  clients to read the same file and send it as `X-Cortex-Admin`. Never pass it to
  a harness. Set Core `admin_port` to move the writes to a dedicated loopback
  port; keep that port out of public proxies. The optional
  `observation_service` must name an existing service principal with permission
  for `POST /cortex/v1/observations/admit`.
- Router uses its own `admin_token_file`. Optionally add a loopback listener
  under `routes` with `"protocol": "management"` and `"listen": ["127.0.0.1", 18190]`.
  Then set Core's `router_admin_url` to that listener. Do not forward
  `/_router/` through public proxies. Other Router routes cannot mutate its
  state when a dedicated management route is present.
- A half-public session reads and discovers only itself by default. Add exact
  cross-session permissions in Core's `session_target_edges`: key by source
  session ID, value a list of entries of the form
  `{"session_id":"destination-session","target":{"platform":"slack","channel":"C00000000","thread":null},"operations":["read","discover"]}`.
  Assign only the operations and targets needed. For authorized collaboration
  from rotating threads, the same entries can be placed in
  `channel_target_edges`, keyed by `platform:channel` of the **source**.
  For example, an edge with only `operations: ["c2c"]` permits that
  collaboration without unlocking destination history, media or discovery.
- For restricted C2C producers, set
  `services.<name>.restricted_c2c = {"channels":["C00000000"],"request_key_prefix":"notice:"}`.
  This allows text-only C2C with no model/harness override or message replacement.
  `revisioned_wakeups: true` independently opts into source revisions.
- Media API callers select a platform message/attachment or a Slack file ID.
  Slack verifies that a file is shared to the selected conversation. QQ verifies
  the gateway history or expanded forwarded message for the selected group.
  For existing local QQ archives outside the configured legacy database parent
  or managed cache, set adapter `existing_media_dirs` to the archive roots.
  `media_gateway_urls` declares additional exact trusted OneBot HTTP(S)
  origins. Ordinary QQ media uses public IP addresses only; when fallback proxy
  routing is needed for this media, use a SOCKS proxy that accepts pinned IPs.
- Provider media defaults to 64 MiB, 180 seconds total, and 60 seconds without
  download progress. Tune `download_max_bytes`, `download_timeout_seconds` and
  `download_stall_timeout_seconds` in the media adapter configuration (and any
  per-turn transfer budget independently). MCP images use a 16 MiB bound before
  Base64; set `mcp_image_max_bytes` in the session defaults. Local Whisper
  refuses input above `voice.local_max_audio_seconds` (default 300 seconds,
  19.2 MB of decoded mono PCM at 16 kHz). Increase it for longer trusted inputs.


After exporting and building release artifacts, audit them against the same
exported tree:

```sh
python scripts/release_audit.py --candidate /path/to/public   --wheel /path/to/release.whl --tarball /path/to/source.tar.gz   --npm /path/to/plugin.tgz --json
```
