# Events API and CLI

[简体中文](events.zh.md)

A producer publishes a fact with a source, type, subject, JSON payload and
stable event ID. Azimuthd stores the event and can enqueue matching input for
authorized subscribers. A subscription belongs to an existing session; it
does not confer access to new sources. Use the same source and ID on a retry.

```sh
azimuthctl events schemas --json
azimuthctl events subscribe --db ./demo/core.sqlite3 --session-id worker --spec '{"type":"dream.run.completed"}'
azimuthctl events publish --db ./demo/core.sqlite3 --source sample --type dream.run.completed --subject docs --payload '{"result":"example"}' --event-id run-example
```

The last two examples assume a trusted local database and an existing
`worker` session. Python integrations can instantiate
`cortex.events.EventClient(store=store, source="sample", session_id="worker")`
and use `publish`, `subscribe`, `subscriptions` and `cancel`. For remote
access, point the CLI at an authorized `--api-url`; a producer uses a service
credential and a subscriber uses its task lease. See [the subsystem reference](cortex/unified-subsystems.md#events).
