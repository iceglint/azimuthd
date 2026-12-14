# Azimuthd 0.8 compatibility

Use `azimuthd.core` for the Core Python interfaces, and
`azimuthd.surfaces`, `azimuthd.harnesses` or `azimuthd.plugins` for the
corresponding extensions. The metadata groups are `azimuthd.platforms`,
`azimuthd.harnesses` and `azimuthd.plugins`. The Core still discovers
extensions using the corresponding `cortex.*` groups; an extension that
publishes both spellings in the same distribution is found only once.

The task/control API accepts `/v1/*` and `/cortex/v1/*`. Existing service
operation grants retain their stored route identifiers in 0.8; the two
URL spellings enter the same permission checks. For supported host and
task settings, `AZIMUTH_*` takes precedence over `CORTEX_*` even when
the canonical value is empty. An unset canonical value falls back to
the old name. Runtime-managed leases are not inherited into persistent
harness environments under either spelling.

The bundled local commands have the prefix `azimuth-`: `azimuth-code-view`,
`azimuth-data-peek`, `azimuth-run-compact`, `azimuth-ro-sql`,
`azimuth-safe-rm`, `azimuth-doc-view`, `azimuth-trace-view`,
`azimuth-trace-search`, and `azimuth-md-render`. The previous names,
`cortexctl`, `cortex-task` and the old Python package paths still work in
0.8. Enable Python `DeprecationWarning` to see transition warnings on
stderr. JSON output remains on stdout.

## Session topology

`GET /v1/sessions/related?mission_id=...` or
`GET /v1/sessions/related?parent_session_id=...` requires a current task
lease (`X-Cortex-Task`) and exactly one filter. It returns `{"sessions":[...]}`
with identifiers, the three optional text metadata fields, the direct parent,
the active turn (or null), and linked armed wakeups. Wakeups include ID, kind,
state and due timestamp, not their message or execution arguments. Only
sessions visible to the caller are included; wakeups also require the existing
wakeup status permission.

`Session` and `Store.put_session` round-trip the nullable text fields
`session_role`, `mission_id` and `execution_phase`. Core assigns no meaning
to their values. Schema revision 17 adds these columns to an existing ledger
without repacking its session JSON or changing the existing state machine.
