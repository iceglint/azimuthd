# Deferred revisit example

Schedule a follow-up that opens a fresh work thread at a future time. The
CLI maintains a local SQLite ledger and startup documents; Azimuthd runs the
durable timer, checks task authority, and opens the work thread through C2C.

## Mount and preview

From a trusted source checkout (or extracted sdist), with Azimuthd installed:

~~~sh
plugins="$PWD/examples/plugins"
export PATH="$plugins/deferred-revisit:$PATH"
workspace="$(mktemp -d)"
azimuthctl plugins sync --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
azimuthctl plugins verify --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
azimuth-revisit schedule --workspace "$workspace" --dry-run --in 48h \
  --title "Check the migration" --goal "Verify the retry and cleanup logs" \
  --criteria "All pending records settled and no duplicate writes"
~~~

The preview prints the payload and document without writing files or making
requests. In an authorized task shell, omit --dry-run to schedule. Use --doc
for an existing readable file (relative to the workspace, or absolute inside
it). Use --at with a future ISO-8601 timestamp; no offset means UTC. See
[the timer API and platform matrix](../../../docs/durable-timers.md).
Originating and new threads must share exactly the same workspace root.
From a subdirectory, pass --workspace with that root. Within the receiving
thread, show --with-doc reads the delivered snapshot; before delivery it
reads the workspace document without following replacement symlinks. The new thread needs
this command on its PATH and access to the same ledger.

~~~sh
azimuth-revisit list
azimuth-revisit show ID --with-doc
azimuth-revisit defer ID --in 24h --reason "Wait for updated results"
azimuth-revisit done ID --summary "Acceptance criteria verified"
# To withdraw an open revisit before it fires:
azimuth-revisit cancel ID --reason "No longer needed"
~~~

An armed timer can be deferred by its current owning thread (including a
lead successor). After it has started a new thread, defer there without
needing permission to write to the original thread. Deferring an unrelated
thread's armed timer is rejected without withdrawing it.

--max-rounds counts the initial round and defaults to three. --key gives one
schedule a stable identity for retries; generate a distinct key for a new
revisit. On an unknown API result, retry the same command from the originating
thread to reconcile its saved operation. Without --key, look up the pending
record with list and reissue the same schedule with its displayed retry key. Done and cancel disarm a pending timer but do not retract a thread
already admitted into the Outbox. list shows ledger workflow status, not
transport delivery; --all includes done and cancelled records.

| Setting | Resolution |
| --- | --- |
| Workspace | --workspace, otherwise current working directory |
| Ledger | --db, AZIMUTHD_REVISIT_DB, CORTEX_DATA_DIR/plugins/deferred-revisit/state.sqlite3, or the workspace's .cortex/revisits/state.sqlite3 |
| Task API | CORTEX_API_BASE_URL, CORTEX_API_URL, or http://127.0.0.1:18184 |
| Active task | CORTEX_SESSION_ID (used to infer the platform for a bare --channel ID and to bind arm retries) |
| Lease | --token or CORTEX_TASK_TOKEN; never stored in the ledger |

An explicit --api-url must match the host-configured base. The client does
not follow redirects or ambient proxies. Projection publishes command
documentation; it neither installs binaries nor grants leases. Use a private
ledger and run live commands in an authorized task shell.
