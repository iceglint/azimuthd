# Changelog

## v0.9.5

- Consolidated the Python distribution under `src/azimuthd/` and removed nine legacy `cortex*` forwarding packages. Standardized `/v1/*` routes, `X-Azimuth-*` headers, `AZIMUTH_*` environment variables, and deployment templates with temporary rolling-upgrade shims. The DSH plugin now exposes `azimuth_status`, `azimuth_setup`, and `azimuth_control`. See the [v0.9 compatibility guide](docs/v090-compatibility.md).
- Unified account and provider authentication, and streamlined first-run setup with `azimuthctl onboard`. See the [installation guide](INSTALL.md).
- Moved wakeups to event-bus timers and retired legacy polling. Added inbound `transfer-input` and thin-foreground session coordination through `alignment_guard`, `run_progress`, and `/v1/sessions/related`.
- Redesigned authority around task lineage, scoped administration, field policies, and signed `TurnGrant` capabilities, advancing Core storage to schema v26 with idempotent legacy `qq_route_previews` upgrade migration.
- Added the optional Rust infrastructure sidecar `azimuth-rt` and build/runtime documentation for low-RSS router, MCP, and egress hosting.
- Added eager asynchronous native voice archiving and searchability.
- Added QQ content-refusal recovery and a three-day default retention period for managed native harness caches, with custody and usage checks.
- Added protocol-loopback black-box intent tests, improved public test-suite speed, and fixed Debian clean-install compatibility.

## v0.8.0

- Reorganized the runtime into seven modules (`core`, `router`, `im`, `surfaces`, `harnesses`, `plugins`, and `tools`) with enforced one-way dependencies and compatibility shims for the 0.8.0 transition.
- Added a dedicated zero-LLM conversation history store (`qa.sqlite3` and `azimuth-history`), lazy voice transcription, external harness I/O importers, configurable retention for managed tool traces and queue records (30 days by default), and a `surface_display` event stream.
- Made trust lineage forward-monotonic, added the Core read-only `Grant` and `standing_grants` protocol, and defined a passive `ApprovalBroker` boundary for Surfaces.
- Added five semantic model roles in `routes.json`, domain-scoped `LivePolicy` enforcement, and native audio input negotiation for AGY and Codex.
- Replaced cross-driver `base.md` passthrough with seven additive bilingual policy packs. Added four-axis preference projection, authorized on-demand `pref-read`, and `azimuthctl inspect prompt`.

## v0.7.5

- Added explicit model fallback rules with zero implicit switching, including `fallback_rules`, per-route and per-model `no_fallback`, isolated custom-provider pools, same-model credential rotation, and unified `azimuthctl inspect` visibility.
- Added atomic `LivePolicy` runtime patch and rollback with crash-safe pre-write history staging and reconciliation.
- Removed legacy LLM context distillation (`thread_briefs` and `distill`) in favor of deterministic zero-LLM context rebuild and the extensible `context_idle_policy` hook.
- Hardened package manifest completeness, clean first-install parity for Core-only and extras installations, and verified `0.7.0` in-place upgrade and rollback recovery.
- Added subscription-aligned QQ `fast` role selection with isolated credential-home propagation, singleflight model catalog probing, bounded HTTP drain, and service-authorized C2C scope handling.

## v0.7.0

- Added authenticated local HTTP/SSE Surface attachment with native-session writer locks, instance fencing, durable inbox reconciliation, and queued delivery while a Surface is offline.
- Integrated DSH Web sessions with fresh first-step policy context, collaboration tools, persistent display delivery, and automatic or manual attachment.
- Added Linux user-service rendering and installation, foreground `up --with-web`, live-process `web-url` discovery, and reverse-proxy examples that omit authentication queries from logs.
- Exposed outgoing C2C provenance in private-session status, context hints, and accepted delivery receipts. Included Provider Stream Guard and the private-session OpenCode harness.

## v0.6.0

- Reduced the Core to shared runtime and extension contracts. Preferences, calibration, and the compact Dreaming engine now load as official plugins, while host-specific operations live in the site extension.
- Added a shared IM package and moved QQ and Slack lifecycle behavior behind the Surface SPI. Route reloads compile a read-only view, and unsupported cross-Surface send options retain their HTTP 422 validation.
- Added the `HarnessAdapter` SPI for Codex, Claude Code, DSH, AGY, and Mock, with one public conformance matrix and a real `bubblewrap` sandbox gate.
- Recovered archived Codex context before continuation when native session history is unavailable, preventing a blank new conversation from consuming the pending input.

## v0.4.2

- Added the platform adapter SPI for managed media, bound actions, policy hot reload, typed notices, scheduled jobs, dynamic web authorization, and native DSH capabilities.
- Added `azimuthctl pref` for local preference transactions with source provenance.
- Added durable timer follow-up in a new conversation and the official `azimuth-revisit` example plugin.

## v0.4.1

- Hardened authorization for integration, delivery status and retries, wakeups, and event subscriptions.
- Preserved Outbox write custody across retries and readback failures. Restricted attachments retain their workspace boundary through delivery.
- Fixed router drain timing and kept already-started SSE responses valid during upstream recovery.
- Improved `azimuthctl doctor` setup guidance and documented `azimuthctl up` as a foreground development command.
- Added a bilingual architecture overview, a comparison guide, and a runnable local demo of durable input and confirmed delivery.
