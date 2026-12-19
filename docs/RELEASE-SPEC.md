# Azimuthd v0.2.0 Release Specification & Architecture Charter

> Historical v0.2.0 record, not the current release or install specification.
> The module paths below use the current single-package layout. The v0.2.0
> acceptance gate remains historical.
> See [Quickstart](quickstart.md) for current setup and
> [Architecture](architecture.md) for current component boundaries.

> **Product Positioning**: *Azimuthd* is a self-hosted, reliable control plane for coding agents (DeepSeek Harness / DSH, Codex, AGY, and extensible harnesses) across multiple IM surfaces (Slack, OneBot v11 QQ, and zero-credential Local CLI / Mock).
>
> **Distribution Architecture (Route C — Standalone Control Plane + Thin DSH Plugin)**:
> - **Azimuthd (`azimuthd`)** owns the persistent control plane: durable SQLite state & Outbox delivery, multi-harness execution & failover, adaptive memory budgets, durable post-turn wakeups, unified event bus, declarative Dreaming engine, hot/cold preference compilation, modular Policy Packs, and scope-isolated Plugin SDK.
> - **Thin DSH Plugin (`dsh-plugin-azimuthd`)** ships simultaneously as a native DeepSeek Harness (DSH >= 0.2.2) Cordis 4.1 plugin bundle. Although Azimuthd drives DSH at runtime, DSH users can install `dsh-plugin-azimuthd` directly inside DSH (`dsh plugin add`) to inspect, bootstrap, configure, and bridge to Azimuthd seamlessly from DSH terminal/chat, plus optionally enable thin in-process lifecycle hooks.

---

## 1. Strict Package Boundary & Dependency DAG

```text
azimuthd (single Python distribution under src/azimuthd/)
  core       shared runtime, authority, storage, event and HTTP contracts
  harnesses  adapters for Codex, AGY, DSH, Claude Code and Mock
  surfaces   local CLI, Slack and OneBot v11 QQ adapters
  plugins    optional first-party capabilities

extensions/site-operations (optional host-managed extension)
packages/dsh-plugin-azimuthd (standalone ESM DSH plugin bundle)
```

### Hard Invariants (Enforced by `scripts/release_audit.py` & CI)
1. **Core and surface boundary**: Core modules use shared ports and contracts. Platform transports stay in `azimuthd.surfaces` and are selected through the adapter interfaces.
2. **Independent surfaces**: Slack and QQ adapters remain in `azimuthd.surfaces.slack` and `azimuthd.surfaces.qq`. Shared activity and disclosure behavior lives in `azimuthd.im.presentation`.
3. **Pluggable platform contract (`azimuthd.core.edge.ports.platform_registry`)**:
   - `routes.py` validates built-in (`mock`, `cli`, `slack`, `qq`) and dynamically registered platforms through `PlatformAdapter` hooks.
   - Core services invoke hooks registered by loaded adapters for delivery binding, scheduler ticks, native continuation discovery and integration bindings.
4. **Zero Private Environment Coupling**:
   - No hardcoded personal host paths (host-specific home and state directories), real workspace/team/channel/user/group IDs, or private operational runbooks in shipped `src/`, `deploy/`, `docs/`, or `packages/`.
   - Runtime paths resolve through `azimuthd.core.edge.ports.paths`, `AZIMUTH_CONFIG`, `AZIMUTH_DATA_DIR`, configured data directories and XDG user paths.
5. **Modular Packaging (`pyproject.toml`)**:
   - Core install (`pip install azimuthd`) runs cleanly with Mock/CLI adapter and zero Slack/QQ-only dependencies required at import time.
   - Optional extras: `[slack]`, `[qq]`, `[voice]`, `[all]`, `[dev]`.
   - License: **Apache-2.0**.

---

## 2. Unified Core Subsystems (M2)

### 2.1 Modular Built-in Policy Packs

The distribution includes seven bilingual packs. The host assembles the user
prefix from effective capabilities, audience and verified session role without
replacing a harness template. See [Policy Packs](policy-packs.md) for the
selection matrix, legacy mapping, local inspection and projected preference
read contract.

### 2.2 Unified Declarative Dreaming Engine (`src/azimuthd/plugins/dreaming/`)
A single core engine replacing fragmented ad-hoc scripts, structured around 5 composable primitives:
1. **`DeltaProbe`**: detects incremental changes (Git commits/diff neighborhood, session transcripts, preference learning buffer, group chat history).
2. **`IdleQuotaGate`**: zero-LLM short-circuit when no delta exists, active turns are running, cooldown has not elapsed, or daily quota is reached.
3. **`IsolatedPerRunDispatcher`**: dispatches each run into a fresh isolated session (via Azimuthd Task API or pluggable local runner) to prevent single-thread context bloat.
4. **`AtomicReportAndCursor`**: atomically writes Markdown/JSON run reports, advances cursors, and stores reversible rollback snapshots.
5. **`DigestPublisher`**: renders zero-LLM digests and publishes structured lifecycle events (`dream.run.completed`, `dream.run.failed`, `dream.run.skipped`) to `azimuthd.core.events.bus`.

Built-in Templates: `preference`, `project`, `group_memory`.
CLI: `azimuthctl dream list|plan|run|status|rollback`.

### 2.3 Unified Event Bus & Portable Plugin SDK (`src/azimuthd/core/events/bus/`, `src/azimuthd/core/capabilities/plugins/`)
- **`azimuthd.core.events.bus`**: clean public Producer/Subscriber SDK, typed event constants (including Dreaming & Preference lifecycle events), and `azimuthctl events` CLI.
- **`azimuthd.core.capabilities.plugins.plugins`**: host-owned `plugin.json` manifest registry with declared command forms and public/private/scoped eligibility. Invocation checks the signed turn grant for `plugin.invoke` and the matching plugin selector. `azimuthctl plugins list|sync|verify` projects the authorized catalog into `.cortex/plugins/INDEX.md` and tool cards. Discovery files do not grant authority. Zero private host plugins are bundled.

---

## 3. Clean Optional Platform Adapters

### 3.1 Slack Adapter (`azimuthd.surfaces.slack`)
- Socket Mode durable ingress, thread-per-task routing, localized formula rendering, interactive `!login` / `!model` controls, and a sanitized standalone manifest. See [Slack setup](../deploy/standalone/README.md).

### 3.2 OneBot v11 Dual-Domain QQ Adapter (`azimuthd.surfaces.qq`)
- Generic OneBot v11 WebSocket/HTTP transport compatible with NapCat, LLOneBot, and Lagrange.
- Configurable dual-domain isolation: **Private** (private QQ work group (not QQ friend DMs) with full workspace control, live mid-turn steer, voice, merged-forward delivery) vs. **Public** (sandboxed group mode, tool isolation, non-existence confidentiality guard).
- Zero hardcoded personal QQ UIDs, private group IDs, host paths, or private PR/community names; custom behaviors load purely from declarative configuration.

### 3.3 Local CLI / Mock Adapter (`azimuthd.surfaces.mock_cli`)
- Zero-credential interactive CLI & deterministic Mock Harness adapter enabling 30-second local first-run onboarding and reproducible offline E2E tests.

---

## 4. Thin DSH Plugin (`packages/dsh-plugin-azimuthd`)

- Native ESM Cordis 4.1 plugin bundle for DeepSeek Harness (`>=0.2.2`), zero build-script requirement (`pnpm` safe, Node `>=24.9.0`), declaring `dsh.bundle.patch: "./cordis.patch.yml"`.
- Provides DSH agent tools:
  - `azimuth_status`: inspect `azimuthctl`, Azimuthd Task API health, connected adapters, active sessions, Dreaming, and Policy Packs.
  - `azimuth_setup`: dry-run plan by default; with explicit `apply: true`, bootstraps Azimuthd configuration (`azimuthctl init` + `azimuthctl doctor`) automatically wired to the active DSH executable.
  - `azimuth_control`: interact with Azimuthd events, Dreaming plans/status, Policy Packs, and Plugin catalog.
- Fixed-prefix agent instructions (zero KV-cache churn) + optional opt-in in-process lifecycle hook (`enableTurnCritic: false` by default).

---

## 5. `v0.2.0` Release Acceptance Gate (M3)

1. `python scripts/release_audit.py` passes with **0 reverse/cross-adapter imports** and **0 private-leak findings**.
2. The full public `pytest` suite passes across Core, harness adapters and optional messaging surfaces.
3. Clean wheel build (`pip wheel`) installs and passes smoke tests in a fresh virtualenv (`azimuthctl init`, `azimuthctl doctor`, Mock CLI/Harness E2E, Policy Packs, Dreaming, Events, Plugins).
4. `packages/dsh-plugin-azimuthd` passes `node --test`, packs cleanly, and installs & loads cleanly via `dsh plugin --profile <clean> add <tarball>` on real DSH 0.2.2.
5. Real clean-machine E2E verification passes on an isolated Ubuntu host with live DSH 0.2.2 + Azimuthd control plane + `dsh-plugin-azimuthd`.
