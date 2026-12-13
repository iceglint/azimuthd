# Live policy and runtime inspection

Configure `live_policy_file` with an absolute path and list contributing adapter
names in `live_policy_platforms`, for example `["slack", "qq"]`. Start with
`{"version":1,"groups":{}}`. Keep this shape while any running reader uses an
older release. Once all active readers have upgraded, adapter fields explicitly
declared inheritable can use optional `defaults` and `platforms` blocks.

```sh
azimuthctl policy schema --config config.json
azimuthctl policy explain slack:YOUR_CHANNEL --config config.json
azimuthctl inspect target slack:YOUR_CHANNEL --config config.json --json
azimuthctl inspect capabilities --json
```

Fields resolve from target, platform, global and then code defaults. The explain
command shows the source of each value. Authorization and observation remain
target-local. Model and effort use `route set-model` and the IM model selector.

Policy updates use RFC 7396 JSON merge patches. A null value removes an override.
The expected version detects concurrent writes. Run a dry-run against the same
version before applying a patch when a preview is wanted.

```sh
azimuthctl policy patch '{"groups":{"slack:YOUR_CHANNEL":{"slack.card_char_budget":2400}}}' --expected-version 1 --dry-run --config config.json
azimuthctl policy patch '{"groups":{"slack:YOUR_CHANNEL":{"slack.card_char_budget":2400}}}' --expected-version 1 --config config.json
azimuthctl policy rollback 1 --expected-version 2 --config config.json
```

Each successful publication increments the version and records both the preceding
document and the new document in SQLite after releasing the file lock. This
includes the initial version loaded from disk. Rollback restores historical behavior in a
new version while preserving current capability and observation grants. If the
database projection fails after publication, the file remains authoritative and
`PolicyWriter.reconcile()` repairs its history projection.

Inspection opens SQLite read-only and keeps saved configuration, predicted
resolution and actual consumer evidence separate. Actual describes the latest
document selected at each consumer boundary. Missing, expired, exited-process or
unverified-generation evidence appears as `unknown`. Different saved digests or
failed consumers appear as mixed evidence. Active sessions also show their bound
models and generations. A receipt reports selection at its named boundary.
Consumer construction registers each expected process and boundary before first
use. Inspection aggregates live registered consumers, retaining retired receipts
as history. A live boundary with no receipt keeps the aggregate unknown.
Presentation readers register only their own platform and mounted target set.
Conditional notice, delivery,
supervision and dispatch readers register a target when they first select its
policy, so idle authorization paths do not create unrelated expectations.
Process birth identifies the live writer. Existing health snapshots and worker
rows additionally cross-check its generation when available. Hosts without a
health sidecar still report their own pinned generation in consumption receipts.

Slack status reactions and card budgets, QQ reactions, Core authorization,
delivery policy and commentary produce best-effort consumption receipts. Failure
to write a receipt leaves the business operation running.

External writers should publish atomically under the document's historical lock.
`HotDocument.publish()` always reads fresh bytes for CAS. Consumers doing short
commit-time revalidation can call `read_state(bypass_cache=True)` when an external
writer may overwrite a file in place.

Before replacing an authority document, `PolicyWriter` durably retains its old
version in a same-directory pending snapshot. SQLite history projection happens
after releasing the document lock. If projection fails, the new authority remains
effective and `reconcile()` restores pending history plus the current document
after restart. Successfully committed pending snapshots are removed. Rollback
can then select earlier versions through the ordinary CLI.

## Natural-language edits and verification

In an authorized private management conversation, ask “Set this channel's running
icon to rocket and shorten its status card to 120 characters.” The agent reads
`policy schema` and `policy explain`, maps the request to the current platform's
declared fields, and applies the patch with the current expected version. This
uses the ordinary agent tool path. `!help integrate` exposes the workflow.

For a Slack target the patch is the following document.

```json
{"groups":{"slack:YOUR_CHANNEL":{"slack.card_char_budget":120,"slack.status_emoji":{"running":"rocket"}}}}
```

The next presentation boundary on a retained consumer selects the new values.
Check its rendered card and reaction together with `inspect target` reporting
`actual.state == "applied"` and the published `applied_version`. Rollback to the
original version publishes a new version and restores those presentation values
at the next boundary.

Run the isolated regression with
`python -m pytest tests/cortex/contracts/test_live_policy_e2e.py`.
It drives the normal CLI parser, a retained
Slack presentation consumer and a local wire recorder through explain, patch,
rendered payload, applied receipt and rollback. It uses temporary configuration
and a temporary database.
