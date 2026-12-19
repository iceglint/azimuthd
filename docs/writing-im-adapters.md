# Connecting another IM to Azimuthd

An adapter owns authentication, native message IDs, event normalization, media
download and transport. Azimuthd owns durable turn admission, policy checks,
the Outbox and receipts. An adapter can run without patching the harness or Core.
No third-party IM client or service account is bundled by this contract.

## 1. Register and bind explicitly

`SurfaceAdapter` is the northbound contract. `PlatformAdapter` remains an alias
with its v0.4.2 positional constructor order. The `azimuthd.platforms` entry point
group is unchanged. A Surface can represent a CLI, document panel or Web UI.
The public `test_surface_custom_e2e.py` demonstrates admission through `Ingress`,
a Turn and a confirmed delivery without importing `cortex_im`.

The optional lifecycle callbacks are `onboarding(action, *args)`, `doctor(...)`
and `up(action, *args)`. QQ and Slack use them for initialization, command-line
options, startup plans, services, health checks and deployment contributions.
Declare `capabilities`, `target_guard`, `control_plane` and `context_policy`
for supported behavior. Core discovers names before loading implementations.

`compile_routes(section, defaults)` runs once per successful configuration
reload and returns immutable `SurfaceRoutes`. It must preserve disabled entries,
missing-entry fallback and explicit field presence. Core queries `RouteView`
for routes, session policy and context policy. Invalid reloads retain the prior
view. Live leases and native-write authorization remain outside the view.

Declare option validators in `platform_options`, owned names in
`owned_send_options` and historical top-level keys in `legacy_send_fields`.
`send_options` normalizes the request. Active options owned by another Surface
are rejected before delivery admission. Use `validate_part_options` for
Surface-specific part source options. Unrelated legacy extension fields retain
their previous behavior.

Declare your package's adapter in the `azimuthd.platforms` entry-point group.
Set the provider factory under `providers.<name>.factory` in the host config.
The entry point declares optional routing and task hooks; it does not start a
listener or install itself into any group.

```toml
[project.entry-points."azimuthd.platforms"]
example = "example_im.adapter:ADAPTER"
```

```python
from azimuthd.core.edge.ports.platform_registry import SurfaceAdapter

ADAPTER = SurfaceAdapter(
    "example",
    task_operations=operations_for_bound_session,
    commentary_sink=make_commentary_sink,   # omit if not supported
)
```

Bind each authenticated event to a canonical `Target(platform, channel, thread)`.
Choose a separate archive database, native history and workspace for each
isolated group. Resolve these from host bindings, never from chat text or tool
arguments. Adapter callbacks are **trusted host code**, not a plugin sandbox.
Enable a managed binding by setting `managed_capabilities` on its Session and
`live_policy_file` on Core. Existing QQ/Slack bindings retain their old
transport until explicitly enrolled with their own managed bindings.

## 2. Inbound, silent archive and delivery

The shared IM helpers live in `azimuthd.im.interaction.inbound`, `archive`, `audience`,
`presentation`, `indicators`, `commands` and `triggers`. `ManagedTransport`
remains in `azimuthd.core.edge.ports.managed_transport` as a Core custody contract. A non-IM
Surface uses Core `Ingress` and `Delivery` directly.

QQ and Slack use `Inbound.for_store(ingress, store)`. The raw `ArchiveEvent`
is independent of the normalized text/parts sent to `Ingress.submit`.
`Inbound.existing` and Core's unique source key debounce transport replays
durably, including process restarts. Distinct message identities retain the
existing admission timing. `reply_trigger` combines all-message, mention and
direct-message triggers without interpreting native protocols.

Use `Inbound(MessageIntake(...), archive_for=..., should_reply=...)`. Supply
verified speaker metadata and a stable event key. For example,
`Inbound.receive(target, ArchiveEvent(event_id, native_id, "message_new", text),
actor=principal, admission=verified_metadata)` first archives, then evaluates the
trigger. An unmentioned message can be searchable even though no turn is opened.
Deduplicate by native **event** identity, not by text. Supply a distinct event
key for each real edit or resource completion. The adapter reconciles out-of-order
upstream revisions before passing canonical changes into Core.

- `message_new`, `message_edit`, `message_withdrawn` update the message and its
  search projection. A withdrawal retains a tombstone, not a search hit.
- `asset_ready` is a host-only update after the original file is durably staged.
  This applies to any attachment, not just images. Use `caption_ready` later
  if you add a derived description. If inserting the change fails, neither the
  DB ready state nor the index commits; retry can reuse the staged file.
- `Archive.reader()` exposes content anchors and reads, not the host change
  ledger or file paths. Never give a frontend SQL or a caller-selected archive.
  Queries of at least three Unicode characters use SQLite FTS5 trigram. Short
  queries use a bound literal match and exact aliases: these are not wildcard
  patterns. Match an anchor before returning the underlying evidence.
- Use `DeliveryProvider.inspect` to reconcile known or uncertain native writes.
  Return a confirmed receipt only on reliable native evidence. Implement
  `ManagedTransport.send_managed(..., authorize_commit)` for managed writes.
  Call the guard **after** preparation and immediately before every native
  write, including auxiliary media uploads. Use the stable Outbox key for
  native idempotency where available; preserve the native receipt via
  `checkpoint` before starting readback. Do not fall back to a raw send on denial.

The SQLite transaction covers archive state, search and local change sequence
together ([transaction semantics](https://www.sqlite.org/lang_transaction.html)).
Short exact matching is deliberate: [FTS5 trigram](https://www.sqlite.org/fts5.html#the_trigram_tokenizer)
does not return full-text hits for fewer than three Unicode characters.

## 3. Policy, origin leases and MCP

Declare a per-route capability ceiling, for example:

```python
session_options = {
    "managed_capabilities": {
        "owner": ["archive.search", "reply.final", "reply.commentary", "message.display"],
        "collaborator": ["archive.search", "reply.final"],
        "public_frontend": ["archive.search", "reply.final"],
    },
    "input_parts_retention": "source",
}
```

The worker admission socket determines `turn_origin` and the speaker from
durable admitted input. For owner admission, the authenticated actor must
match the route's owner ID and the adapter must record its verified
`actor_role="owner"`. A forwarded quote, unverified speaker, or mixed turn is
not owner authority. For observers/scheduled executions, use separate host
bindings and the observation/automatic Inbox kinds. These origins do not borrow
the authority of a previous interactive turn.

Publish authorized policy through `PolicyWriter(LivePolicy(path), store.db)` on
the host. `publish(groups, expected_version=...)` validates and atomically replaces
the authority file. Use canonical `platform:channel` keys:

```python
writer.publish({
    "example:room": {
        "require_mention": True, "commentary_projection": True,
        "capabilities": {
            "owner": {"authenticated-user-id": [
                "archive.search", "message.display", "reply.final", "reply.commentary"
            ]},
            "public_frontend": {"*": ["archive.search", "reply.final"]},
        },
    },
}, expected_version=0)
```

A subject-specific list overrides `*` for that origin. Immutable fields such as
owner, sandbox, layout and report binding cannot be written here. Adapters may
read behavior fields (`require_mention`, `bare_media_policy`, `debounce_ms`,
`commentary_projection`, `reply_mode`, `ack_reaction`, model/effort and
`observe.*`) at their handling boundary via `policy.behavior(target)`.
The DB stores versioned projections, never an alternate source of grants. If a
projection fails after commit, `PolicyProjectionPending.version` identifies the
already committed authority version; fix the DB and call `reconcile()`, not
another publish. Invalid or unreadable current policy pauses affected capability
checks; only non-authorizing presentation settings can use last-known-good values.
Do not edit the policy around the writer or infer a successful policy write from
the DB projection alone.

Register operations with `ManagedOperation(capability, handler, readonly=...)`.
Discovery uses `POST /v1/operation` with operation `catalog`. A handler
receives an `OperationContext` containing the trusted identity and target.
Validate its payload without accepting replacement route, subject, or archive
bindings. Synchronous writes run under the policy commit guard; slow external
writes belong in Outbox through `ctx.enqueue(stable_key, parts)`. Read-only
handlers cannot enqueue. For named plug-ins register `plugin.<command>`; managed
MCP dispatches there instead of spawning arbitrary command-line plugins. Built-in
managed final replies use `reply.final`, attached to the same bound delivery.
The current committed grant is checked at the provider write even if the turn
has finished. A permission to read back a receipt is not permission to resend.

`azimuthd.core.edge.http.task_mcp.server(None)` exposes only generic schemas and cannot execute.
A bound server narrows its catalog; actual HTTP execution and capability checks
stay server-side. This follows the MCP separation of [listing and calling tools](https://modelcontextprotocol.io/specification/2025-06-18/server/tools);
tool disclosure by itself does not grant authority. Do not pass the managed
lease in the model prompt or shell environment.

## 4. Memory and observation as independent extensions

- **Memory:** Give each security domain a different `PreferenceTransaction` root,
  outside model-writable mounts. Each edit/rollback of an individual item must
  name its `Address(scope, key)`. A proposal is one `Plan` including *all* of its
  reads and edits: flatten the target, consolidation donors and retirements into
  explicit addresses. `LocalDreamingRunner` diverts the entire plan to local
  review if any of those writes belong to a non-writable scope. The committed
  audit includes those drafts; no network or send callback runs. Seed scope names
  and render the values in your extension. Core neither assigns meaning to keys
  nor elevates old private content to shared content on migration.
- **Commit and context:** All readers go through `snapshot` or `section`, not
  staged files. An interrupted prepared journal completes once, and the prior
  immutable image remains available for rollback. Use a stable source event key
  to replay a run. `section(scope, key=..., render=...)` supplies a content
  version for the existing per-native-session receipt path; an unrelated scope
  edit doesn't re-inject, a changed or emptied section replaces the prior one.
  A source-retained Inbox input keeps its body even if a later route changes
  retention. Neither behavior edit rebinds the native conversation.
- **Observer:** Give each trusted consumer a stable ID and one fixed report
  target. `Observer.pending` returns ordered domain-local changes; the preset
  chooses batching, busy-backoff and whether to start a turn. Bind a dedicated
  `managed_origin="observer"` session, a read-only executor and a configured
  `observer_result_consumer`. That host callback calls `Observer.record` with
  the exact persisted batch and the result or no-reply marker. The report and
  cursor commit together. `Observer.flush` admits reports through one fixed
  Outbox destination with stable keys. Its admission callback must acknowledge
  durable, idempotent Outbox admission; it must not send directly to IM.
- **Commentary:** A registered `commentary_sink(target, authorize_commit)`
  receives proven assistant activity with `(session, turn, sequence)` keys.
  Use the callback at the native write, under the separate `reply.commentary`
  grant. Editable/retractable sinks can show progress immediately and remove a
  part fully repeated in the final; partial overlap does not discard distinct
  information. Append-only sinks defer until final coverage is known. Omit the
  hook if the same adapter already projects the activity stream, to avoid
  duplicate projection.

## 5. Verify before enabling a real transport

Start with a fake IM and temporary state. Replay an unmentioned message, an
edit, a withdrawal and a late attachment. Verify searchable evidence without
output for the unmentioned event. Exercise a real worker lease, a managed MCP
operation, durable Outbox admission and native receipt. Pause a prepared native
write, revoke its capability and prove the wire saw no new effect. Restart while
a memory journal or an observation result is pending; repeat the source key and
confirm no duplicate visible output. The public tests
`test_stage2b_probe.py` and `test_stage2b_managed.py` are an executable example.

The mount layout and web-tool fence are separate: a host action grant cannot
change a running sandbox's filesystem view. Integrators can consume
`ActionAuthorizer.require` at layout-authorized action commits without moving
the policy store into the sandbox.
