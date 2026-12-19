# Azimuthd architecture and extension boundaries

See [the optional native runtime](azimuth-rt/README.md) for process boundaries, backend selection and static builds.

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
See [the custody contract](docs/architecture-contract.md).

### Core design contracts

1. **Thin SQLite foundation.** Own connections, WAL, retries, migrations and `tx()`; use native SQL, not a heavy ORM. Never add business-action or notification callbacks to Store. Existing hooks are debt, not extension points.
2. **One writing domain per table.** Reads are unrestricted by this ownership rule. Coordinators compose cross-domain writes atomically by passing the same transaction explicitly to the owning domains.
3. **Optional operations policy.** OS resource and memory governance belongs in optional built-in plugins mounted through narrow ports. The Core flow should not own alert copy or reverse routing lookups. Moving the existing resource manager out of Core is future work.
4. **Stepdown.** Give a module one responsibility. Lead with its purpose and public flow, then unfold the execution stages, then local helpers. Aim to understand the flow within the first two screens; necessary declarations are not stages.
5. **Fix obsolete test doubles.** Update the stub to match the real interface instead of bending a production signature just to accommodate it.
6. **Keep the design readable over time.** Use the live examples, architecture tests, this navigation and lightweight review together. Tests enforce boundaries and report structural drift against measured baselines. Neither line counts nor positions are CI limits.

Start with [Dispatcher](src/azimuthd/core/custody/inbox/dispatch.py) for scheduling, [Delivery](src/azimuthd/core/custody/outbox/delivery.py) for outbox settlement, and [HTTP assembly](src/azimuthd/core/edge/http/api.py) for the control plane.
Then follow [WorkerPool](src/azimuthd/core/runtime/sessions/pool.py), [turn execution](src/azimuthd/core/runtime/turns/turn_pipeline.py), or [wakeups](src/azimuthd/core/events/scheduling/wakeups.py).
Review the actual write path for cross-owner writes or Store hooks, and read the first screen of a new or rewritten flow before following its side effects.

### Worker input handover

[Dispatch](src/azimuthd/core/custody/inbox/dispatch.py) obtains worker capacity,
then calls [WorkerInputs](src/azimuthd/core/host/composition/worker_inputs.py)
injected by the host. The use case opens the turn in one Store transaction:
recheck pause and lease, revoke invalid events as the FIFO is examined, bind
the chosen trigger prefix's reply target and task authority, reserve the native
session, then stage the prompt. [Batching](src/azimuthd/core/custody/inbox/batching.py)
owns the FIFO and steer boundaries; [passive C2C](src/azimuthd/core/custody/inbox/passive_c2c.py)
selects compatible background context. FYI joins the execution payload in its
original order without choosing who triggered the turn or where to reply.
InputBox exposes trigger offsets without changing the wire payload, so Goal
and receipt-only turns confirm handled triggers and leave unread FYI buffered.

[Inbox custody writes](src/azimuthd/core/storage/inbox.py) own the staged,
consumed and return transitions. The worker composition supplies the consumption
use case directly to the turn pipeline. A steer receipt or RPC failure is not proof
of consumption. Each caller supplies its own evidence for a return; uncertainty
is not a retry. The same transaction owns Turn, Inbox, authority and native lease
writes, plus the existing pre-commit event settlement.

## Surfaces

[`azimuthd.core.edge.ports.platform_registry.SurfaceAdapter`](src/azimuthd/core/edge/ports/platform_registry.py) is the optional platform contract.
New slots follow existing positional constructor fields.
An adapter owns native IDs, route compilation and presentation.
Core calls registered hooks without branching on platform names.
Surface diagnostic hooks receive immutable, selected facts.
They receive neither the mutable Store nor the host configuration.
Read-only inspection never constructs a Store or binds one to RouteTable.

## Harnesses

[`azimuthd.core.edge.ports.harness_registry.HarnessRegistration`](src/azimuthd/core/edge/ports/harness_registry.py) declares an execution backend.
Factories own native execution and preserve its input-consumption evidence.
Optional capabilities describe facts for the selected specification.
The shared decision returns support, deny or unknown with a reason.
Entry-point checks improve feedback before a durable model edit.
The execution boundary repeats the check before submitting to each candidate.
That includes fallback, reused sessions and old adapters.
Required features travel with the session across fallback candidates.
Availability, permission to select and capability support are separate facts.

## Access modes

The room audience sets the disclosure boundary. The host verifies the
principal, then a `PolicyCompiler` maps that identity, field, audience and
context to a `TurnGrant`. Core enforces physical ceilings, signs the result
with the task binding and checks current authority before protected actions.
See [authority and assets](docs/architecture-contract.md#core-authority-ledger).
Public execution requires a hard sandbox and secret isolation. A semi-public
room keeps its persistent session while each speaker receives a separate
grant. Surfaces supply verified native facts and render shared projections;
the same grant governs HTTP, C2C, tools, media and harness execution.
Private execution checks explicitly requested backend capabilities.
Unknown declarations cannot establish a required capability.
Legacy private adapters without declarations remain constructible.
Existing in-flight executions keep their native identities.

## Hot documents

[`azimuthd.core.policy.routes.hot_document.HotDocument`](src/azimuthd/core/policy/routes/hot_document.py) owns atomic document I/O and cooperative CAS.
Its four-part stat signature accelerates unchanged polling.
Publication always reads current bytes under the shared lock.
Explicit cache bypass supports commit-time validation of external writers.
Snapshots freeze JSON containers and carry version, digest and load identity.
Documents retain their historical append or suffix lock filename.
Locks verify descriptor type, owner and path identity without following links.
Readers expose both last-good state and whether disk is currently valid.

## Live policy

[`azimuthd.core.policy.routes.live_policy.LivePolicy`](src/azimuthd/core/policy/routes/live_policy.py) composes a HotDocument.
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

Shared contract probes live in `tests/contracts/`.
They cover competing CAS writers, revoked grants, access modes and presentation.
Architecture tests guard constructor compatibility and dependency direction.
Run `python -m pytest -q tests/contracts/test_architecture.py` for the guards and advisory structure report.
They cold-start non-Web consumers without the Web stack. When adding a Core module, check the public member list and its parent entrypoint's role projections, especially the worker's HTTP exclusions.
The first rollout keeps the legacy version/groups policy document shape.
Broad defaults are enabled only after all active readers support them.
Use [central integration](docs/development-workflow.md) for authorized rollout.
Preserve listener custody and active sessions during incremental activation.
