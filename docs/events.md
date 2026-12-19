# Events API and CLI

[简体中文](events.zh.md)

A producer publishes a fact with a source, type, subject, JSON payload and
stable event ID. Azimuthd stores the event and can enqueue matching input for
authorized subscribers. A session identifies where to deliver, not who can
manage the resource. Through the task API, only the creator or the Owner can
manage an ordinary subscription or timer. A lead handoff preserves ownership.
Subscribing does not confer access to new sources. Use the same source and ID on a retry.

```sh
azimuthctl events schemas --json
azimuthctl events subscribe --db ./demo/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
azimuthctl events publish --db ./demo/core.sqlite3 --source sample --type dream.run.completed --subject docs --payload '{"result":"example"}' --event-id run-example
```

The last two examples assume a trusted local database and an existing
`worker` session. Python integrations can instantiate
`azimuthd.core.events.bus.sdk.EventClient(store=store, source="sample", session_id="worker")`
and use `publish`, `subscribe`, `subscriptions` and `cancel`. For remote
access, point the CLI at an authorized `--api-url`; a producer uses a service
credential and a subscriber uses its task lease. See [the subsystem reference](unified-subsystems.md#events).

## Blocking waits and callbacks

A terminal job, decision or session fact is retained for 24 hours by default.
An outstanding result pins its facts until consumption. Broadcast subscriptions
are standing by default. Blocking waits use a single head with one, any or all
selectors. Use distinct job subjects per execution, and bind child selectors
to their run_id. A timeout_at is an absolute Unix timestamp, not job failure.

```sh
python -m azimuthd.core.host.lifecycle.job_runner ./demo/core.sqlite3 worker task1 -- echo done
azimuthctl events wait --db ./demo/core.sqlite3 --session-id worker --spec '{"wait_key":"join","combinator":"any","members":[{"subject":"task1","types":["job.completed","job.failed"]},{"subject":"task2","type":"job.completed"}]}'
azimuthctl events ack --db ./demo/core.sqlite3 --session-id worker --spec '{"subscription_id":"ID_FROM_WAIT","claim_generation":1}'
azimuthctl events health --db ./demo/core.sqlite3 --session-id worker
azimuthctl wakeups audit-zombies --db ./demo/core.sqlite3
```

On Linux, wait registers a WAL listener before reading durable state. A ready
response is not an acknowledgement. Use its exact ID and generation after
consuming the result; reconnect with the same spec to replace a lost claim.
After a failed harness the same key recovers the unacknowledged wait. If a new
dispatch has already begun, pass resume_run_id from events health to select
the old wait explicitly. The run_id selector still describes the watched child.
A yielded response leaves the **same** subscription on asynchronous delivery.
Use POST /v1/events/wait and /v1/events/ack with a task lease
for remote use. GET /v1/events/read_ref takes source and event_id.

POST /v1/waitpoints with a task lease and
`{"kind":"job","subject":"task1","allowed_publisher":"runner"}` returns a
waitpoint_id and a callback_token once. Keep the token secret. Select that ID
with waitpoint_id. POST an envelope (event_id, subject, type, payload) to
/v1/waitpoints/{id}/resolve with X-Callback-Token, or include waitpoint_id
in POST /v1/events from the named, type-authorized service. Echo the
bound monitor_instance if set. A changed terminal retry conflicts.
Job types are job.completed, job.failed, job.cancelled and confirmed job.anomaly;
job.publisher_lost is reserved for a verified local observer exit, **not**
a remote failure. Use exit_code, elapsed_seconds, summary, stdout_tail,
stderr_tail (1500 bytes each), artifacts and log_path. Never include activity.log.

Decision cards use kind=decision and may set copy_parent=true. Creation
arms a blocking subscription. Configure the card service to submit
decision.resolved only after verifying the owner's choice. Parent copies
require matching private owner authority and are buffered for the next turn.
