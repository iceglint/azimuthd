# Azimuthd extension boundaries

## Before changing a boundary

Ask these four questions before editing.

1. Which user-visible behavior changes, and which existing callers depend on it?
2. Which component owns the decision and its durable state?
3. Which actual submission or consumption boundary enforces the contract?
4. How will a real input and its delivered result demonstrate compatibility?

## Core

Core owns durable input custody, sessions, turns, authorization and Outbox delivery.
The Store holds task identity and transaction state.
An accepted input remains accountable until consumed or explicitly settled.
Platform-native connection ownership lives outside the execution worker.
See [the custody contract](docs/cortex/architecture-contract.md).

## Surfaces

`cortex.platform_registry.SurfaceAdapter` is the optional platform contract.
New slots follow existing positional constructor fields.
An adapter owns native IDs, route compilation and presentation.
Core calls registered hooks without branching on platform names.
Surface diagnostic hooks receive immutable, selected facts.
They receive neither the mutable Store nor the host configuration.
Read-only inspection never constructs a Store or binds one to RouteTable.

## Harnesses

`cortex.harness_registry.HarnessRegistration` declares an execution backend.
Factories own native execution and preserve its input-consumption evidence.
Optional capabilities describe facts for the selected specification.
The shared decision returns support, deny or unknown with a reason.
Entry-point checks improve feedback before a durable model edit.
The execution boundary repeats the check before submitting to each candidate.
That includes fallback, reused sessions and old adapters.
Required features travel with the session across fallback candidates.
Availability, permission to select and capability support are separate facts.

## Access modes

Public execution requires evidence of a hard sandbox and secret isolation.
Semi-public execution preserves the established persistent-session contract.
Its context, API, C2C and outgoing-content boundaries remain Surface-owned.
Private execution checks explicitly requested backend capabilities.
Unknown declarations cannot establish a required capability.
Legacy private adapters without declarations remain constructible.
Existing in-flight executions keep their native identities.

## Hot documents

`cortex.hot_document.HotDocument` owns atomic document I/O and cooperative CAS.
Its four-part stat signature accelerates unchanged polling.
Publication always reads current bytes under the shared lock.
Explicit cache bypass supports commit-time validation of external writers.
Snapshots freeze JSON containers and carry version, digest and load identity.
Documents retain their historical append or suffix lock filename.
Locks verify descriptor type, owner and path identity without following links.
Readers expose both last-good state and whether disk is currently valid.

## Live policy

`cortex.live_policy.LivePolicy` composes a HotDocument.
Its `commit()` remains the short authorization context manager.
OriginLease and current target grants intersect at the protected action.
Capabilities and observation never inherit global or platform values.
Invalid disk policy closes authorization and observation activation.
Behavior can retain last-good values for presentation continuity.
Only explicitly inheritable adapter fields admit broad defaults.
Resolution uses target, platform, global, then code defaults.
Model and effort selection remain owned by the route/model resolver.
Policy publication releases its file lock before projecting to SQLite.
Behavior rollback publishes a higher version and preserves current grants.

## Consumption evidence

Receipts describe the consumer instance, code generation and applied boundary.
Receipt writes are best effort and cannot break business liveness.
Inspect reports saved, predicted and actual facts side by side.
Missing, expired or unverifiable-generation evidence remains unknown.
A successful new reader cannot certify other consumers.
The actual view reports last-used evidence for each consumer boundary.

## Verification and rollout

Shared contract probes live in `tests/cortex/contracts/`.
They cover competing CAS writers, revoked grants, access modes and presentation.
Architecture tests guard constructor compatibility and dependency direction.
The first rollout keeps the legacy version/groups policy document shape.
Broad defaults are enabled only after all active readers support them.
Use [central integration](docs/development-workflow.md) for authorized rollout.
Preserve listener custody and active sessions during incremental activation.
