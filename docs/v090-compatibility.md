# v0.9 transition: use the Azimuthd contract

Start new integrations with `azimuthctl`, `azimuth-task`, `azimuthd.*` imports,
`AZIMUTH_*` settings, the `/v1/*` Task API, and `X-Azimuth-*` credentials.

| Surface | Use now | Temporary fallback |
| --- | --- | --- |
| Python source and wheel | `azimuthd.*` | None: 580 forwarding files in nine top-level packages were removed. Migrate imports and `python -m` commands before upgrading. |
| CLI | `azimuthctl`, `azimuth-task`, `azimuth-<tool>` | `cortexctl`, `cortex-task` and the nine unprefixed portable tool names. |
| HTTP | `/v1/*` and the `X-Azimuth-{Task,Service,Surface,Admin,Activity,Scheduler}` headers | `/cortex/v1/*` and same-suffix `X-Cortex-*` headers. If both headers are supplied, the Azimuth value wins, even if empty or invalid. |
| Environment | `AZIMUTH_*` | Existing `CORTEX_*` fallback names. Product-specific `AZIMUTHD_*` update settings are unchanged. |
| DSH | `azimuth_status`, `azimuth_setup`, `azimuth_control` and, with Surface attachment, `azimuth_attach`, `azimuth_detach`, `azimuth_send`, `azimuth_history`, `azimuth_preferences`, `azimuth_watch` | Only for old automation that calls the old names, set `legacyToolAliases: true` in the plugin configuration. Legacy tool names are not registered by default. |

Reusing existing service credentials, authorization scopes and delivery keys
does not require configuration or database changes. For example:

```bash
azimuth-task help overview
curl --noproxy '*' -H "X-Azimuth-Task: $AZIMUTH_TASK_TOKEN" \
  "$AZIMUTH_API_BASE_URL/v1/history?limit=3"
```

## Rolling upgrade

Back up the Core database before upgrading to schema 26. Drain old writers
before starting the new Core. For rollback, restore the matching backup
rather than opening the upgraded database with an older writer. Reconcile
work delivered since the backup before resuming consumption.

First switch deployment entrypoints and any external Python imports to
Azimuthd modules while still on a version shipping both layouts. Update the
independent recovery bootstrap too, if your deployment uses one. Bring the
Core HTTP listeners (including the message and activity processes) and any
Surface or Router credential receivers up with dual-read support before
reloading consumers that send only the new headers. Old clients continue to
work against upgraded listeners; an old listener is not required to understand
a new header. This is a server-first ordering, not an automatic retry: clients
must not repeat a mutation under a different contract after an ambiguous error.
Use the original idempotency key when recovering a receipt.

The compatibility code and CLI aliases will be retired in a subsequent
release near 1.0. Persisted configuration selectors still resolve their
old names independently of Python imports. No new integration should depend
on these fallbacks.
