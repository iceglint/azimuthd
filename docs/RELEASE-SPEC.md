# Azimuthd v0.2.0 Release Specification & Architecture Charter

> Historical v0.2.0 record, not the current release or install specification.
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
cortex_router  (standalone continuity router; zero adapter imports)
cortex_input   (standalone durable intake queue; zero adapter imports)
cortex         (core control plane: store, outbox, routes, platform_registry,
                rendering, paths, events, dreaming, plugins, instructions,
                preferences, adapters.mock_cli)
cortex_harness (codex / agy / dsh / mock native drivers; depends on cortex)
cortex_slack   (optional Slack Socket Mode adapter; depends on cortex & cortex_harness)
cortex_qq      (optional OneBot v11 dual-domain QQ adapter; depends on cortex & cortex_harness)

packages/dsh-plugin-azimuthd (standalone ESM Cordis 4.1 DSH plugin bundle)
```

### Hard Invariants (Enforced by `scripts/release_audit.py` & CI)
1. **Zero Reverse Dependencies**: `src/cortex/**` MUST NOT import `cortex_slack` or `cortex_qq`.
2. **Zero Cross-Adapter Dependencies**: `src/cortex_qq/**` MUST NOT import `cortex_slack`, and `src/cortex_slack/**` MUST NOT import `cortex_qq`. Shared markdown/fence/math utilities live in `src/cortex/rendering/`.
3. **Pluggable Platform Contract (`cortex.platform_registry`)**:
   - `routes.py` validates built-in (`mock`, `cli`, `slack`, `qq`) and dynamically registered platforms via `PlatformAdapter` hooks instead of hardcoding Slack/QQ internals.
   - Core services (delivery root-binding, unified scheduler ticks, native continuation discovery, integration bindings) invoke hooks registered by loaded adapters rather than importing adapter modules directly.
4. **Zero Private Environment Coupling**:
   - No hardcoded personal host paths (host-specific home and state directories), real workspace/team/channel/user/group IDs, or private operational runbooks in shipped `src/`, `deploy/`, `docs/`, or `packages/`.
   - All runtime paths resolve via `cortex.paths` (`CORTEX_CONFIG`, `CORTEX_DATA_DIR`, standard `/srv/cortex` or XDG/user paths, and explicit config keys).
5. **Modular Packaging (`pyproject.toml`)**:
   - Core install (`pip install azimuthd`) runs cleanly with Mock/CLI adapter and zero Slack/QQ-only dependencies required at import time.
   - Optional extras: `[slack]`, `[qq]`, `[voice]`, `[all]`, `[dev]`.
   - License: **Apache-2.0**.

---

## 2. Unified Core Subsystems (M2)

### 2.1 Modular Built-in Policy Packs (`src/cortex/instructions/packs/`)
Generic, cross-user operational guidance lives as opt-in/route-configurable built-in Policy Packs (separate from user personal preferences):
- `execution-closure`: end-user outcome as completion criterion, concern-first framing, substantive stop predicate, async wakeups instead of short-interval polling.
- `epistemic-probing`: upfront L0 pipeline visibility, deterministic pre-flight self-checks, `VoI <= 0` silent self-resolution, L1/L2 structured disambiguation.
- `constraint-hierarchy`: Tier 1–4 constraint stratification (anti-constraint-inversion), non-existence confidentiality guard for public domains, threat-model-matched verification without ceremonial proof overhead.
- `delivery-readability`: platform-readable delivery formatting (localized rich rendering vs. inline text, clean threading, coordinator parent/worker handoff discipline).

Configuration: routes/profiles accept `"policy_packs": ["execution-closure", ...]` or `"policy_packs": "all"`; legacy `"engineering_methodology": true` remains backward-compatible and maps cleanly to the default pack set.

### 2.2 Unified Declarative Dreaming Engine (`src/cortex/dreaming/`)
A single core engine replacing fragmented ad-hoc scripts, structured around 5 composable primitives:
1. **`DeltaProbe`**: detects incremental changes (Git commits/diff neighborhood, session transcripts, preference learning buffer, group chat history).
2. **`IdleQuotaGate`**: zero-LLM short-circuit when no delta exists, active turns are running, cooldown has not elapsed, or daily quota is reached.
3. **`IsolatedPerRunDispatcher`**: dispatches each run into a fresh isolated session (via Azimuthd Task API or pluggable local runner) to prevent single-thread context bloat.
4. **`AtomicReportAndCursor`**: atomically writes Markdown/JSON run reports, advances cursors, and stores reversible rollback snapshots.
5. **`DigestPublisher`**: renders zero-LLM digests and publishes structured lifecycle events (`dream.run.completed`, `dream.run.failed`, `dream.run.skipped`) to `cortex.events`.

Built-in Templates: `preference`, `project`, `group_memory`.
CLI: `azimuthctl dream list|plan|run|status|rollback`.

### 2.3 Unified Event Bus & Portable Plugin SDK (`src/cortex/events/`, `src/cortex/plugins/`)
- **`cortex.events`**: clean public Producer/Subscriber SDK, typed event constants (including Dreaming & Preference lifecycle events), and `azimuthctl events` CLI.
- **`cortex.plugins`**: host-owned `plugin.json` manifest registry, access tiers (`public`, `private`, `scoped`) with per-operation subcommand ACL (`plugin-policy.json`), shared `is_public_or_bridge_context()` isolation predicate, uniform opaque unauthorized/unknown errors, `.cortex/plugins/INDEX.md` + card compiler, and `azimuthctl plugins list|sync|verify`. Zero private host plugins bundled.

---

## 3. Clean Optional Platform Adapters

### 3.1 Slack Adapter (`cortex_slack`)
- Socket Mode durable ingress, thread-per-task routing, localized formula rendering, interactive `!login` / `!model` controls, sanitized standalone manifest and `cortex-setup-slack` bootstrapper.

### 3.2 OneBot v11 Dual-Domain QQ Adapter (`cortex_qq`)
- Generic OneBot v11 WebSocket/HTTP transport compatible with NapCat, LLOneBot, and Lagrange.
- Configurable dual-domain isolation: **Private** (private QQ work group (not QQ friend DMs) with full workspace control, live mid-turn steer, voice, merged-forward delivery) vs. **Public** (sandboxed group mode, tool isolation, non-existence confidentiality guard).
- Zero hardcoded personal QQ UIDs, private group IDs, host paths, or private PR/community names; custom behaviors load purely from declarative configuration.

### 3.3 Local CLI / Mock Adapter (`cortex.adapters.mock_cli`)
- Zero-credential interactive CLI & deterministic Mock Harness adapter enabling 30-second local first-run onboarding and reproducible offline E2E tests.

---

## 4. Thin DSH Plugin (`packages/dsh-plugin-azimuthd`)

- Native ESM Cordis 4.1 plugin bundle for DeepSeek Harness (`>=0.2.2`), zero build-script requirement (`pnpm` safe, Node `>=24.9.0`), declaring `dsh.bundle.patch: "./cordis.patch.yml"`.
- Provides DSH agent tools:
  - `cortex_status`: inspect `azimuthctl`, Azimuthd Task API health, connected adapters, active sessions, Dreaming, and Policy Packs.
  - `cortex_setup`: dry-run plan by default; with explicit `apply: true`, bootstraps Azimuthd configuration (`azimuthctl init` + `azimuthctl doctor`) automatically wired to the active DSH executable.
  - `cortex_control`: interact with Azimuthd events, Dreaming plans/status, Policy Packs, and Plugin catalog.
- Fixed-prefix agent instructions (zero KV-cache churn) + optional opt-in in-process lifecycle hook (`enableTurnCritic: false` by default).

---

## 5. `v0.2.0` Release Acceptance Gate (M3)

1. `python scripts/release_audit.py` passes with **0 reverse/cross-adapter imports** and **0 private-leak findings**.
2. Full `pytest` suite passes across `cortex`, `cortex_harness`, `cortex_slack`, and `cortex_qq`.
3. Clean wheel build (`pip wheel`) installs and passes smoke tests in a fresh virtualenv (`azimuthctl init`, `azimuthctl doctor`, Mock CLI/Harness E2E, Policy Packs, Dreaming, Events, Plugins).
4. `packages/dsh-plugin-azimuthd` passes `node --test`, packs cleanly, and installs & loads cleanly via `dsh plugin --profile <clean> add <tarball>` on real DSH 0.2.2.
5. Real clean-machine E2E verification passes on an isolated Ubuntu host with live DSH 0.2.2 + Azimuthd control plane + `dsh-plugin-azimuthd`.
