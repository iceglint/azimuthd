# Independent review example

A standard-library client of the Azimuthd Task API. It sends a review to an
isolated reviewer thread, then routes one verdict back to the requester. The
target needs the command on its PATH to use the supplied reply shortcut.

## Install and preview

From the trusted Azimuthd source tree:

```sh
plugins="$PWD/examples/plugins"
export PATH="$plugins/independent-review:$PATH"
workspace="$(mktemp -d)"
azimuthctl plugins sync --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
azimuthctl plugins verify --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
azimuth-independent-review dispatch --dry-run --title "Check the parser" --draft "The new parser retains line numbers."
```

Dry-run prints the payload and can use example routing IDs when none are
supplied. It does not contact the API or allocate a slot. Inspect attached
excerpts before finally sending.

## Configure and run

Optional local JSON (keep it outside the repository; use actual destination
IDs instead of placeholders):

```json
{
  "platform": "slack",
  "channel": "YOUR_REVIEW_CHANNEL",
  "api_url": "http://127.0.0.1:18184"
}
```

| Setting | Flag / JSON key | Environment / default |
|---|---|---|
| Config file | `--config` | `AZIMUTHD_REVIEW_CONFIG` |
| Review platform | `--platform` / `platform` | `AZIMUTHD_REVIEW_PLATFORM`, default `slack`; also supports `qq` |
| Review destination ID | `--channel` / `channel` | `AZIMUTHD_REVIEW_CHANNEL`, required on a real dispatch |
| Reviewer selection | `--harness`, `--model` / `harness`, `model` | `AZIMUTHD_REVIEW_HARNESS`, `AZIMUTHD_REVIEW_MODEL`; omitted fields let Azimuthd select |
| Task API base | `--api-url` / `api_url` | `AZIMUTHD_REVIEW_API_URL`, then config, then `CORTEX_API_URL`, then `http://127.0.0.1:18184` |
| Local ledger | `--db` / `db` | `AZIMUTHD_REVIEW_DB`, otherwise `$CORTEX_DATA_DIR/plugins/independent-review/state.sqlite3` or `<workspace>/.cortex/plugins/independent-review/state.sqlite3` |
| Active task | `--session` | `CORTEX_SESSION_ID`; must describe the actual active session when sending |
| Active lease | not in config or CLI | `CORTEX_TASK_TOKEN`; supply the current task lease securely (sender and reviewer each use their own) |

Flags override environment overrides, then config and defaults. Relative
config and ledger overrides use the current directory. For live sends the
configured base must exactly match the host-provided `CORTEX_API_URL` (or
the loopback default), ignoring trailing slashes. A flag or plugin config
cannot redirect the task lease. Set a custom base in the trusted runner
environment, and use HTTPS for remote Task APIs. The client follows neither
redirects nor ambient proxies. Keep the same private ledger and API for a given
origin/controller. The ledger is a local workflow guard, not authorization:
the host authorizes plugin invocations, and the Task API authorizes the lease
and routing.
Run the live send in an authorized task shell. A projected catalog entry is
not a way to pass a lease into an isolated plugin process.

Run from the originating work thread with authorized config and lease:

```sh
azimuth-independent-review dispatch --config "$REVIEW_CONFIG" \
  --stage pre-commit --title "Check the parser" --draft "The new parser retains line numbers." \
  --invariants "Output keeps the existing line numbering." --attach-slice src/parser.py:10-20
azimuth-independent-review status --config "$REVIEW_CONFIG" --stage pre-commit
```

Slice ranges are one-based and inclusive and files must resolve inside
`--workspace` (default: current directory). Dispatch starts a new private
C2C review thread. It includes the fully formed return command. The return
address defaults to the originating Slack/QQ session coordinates; otherwise,
pass `--return-platform`, `--return-channel` and any `--return-thread` explicitly.
For a Slack review workflow, use an originating thread: the API interprets
channel-only C2C as a new thread.

The reviewer, from the review thread and with its own active lease, runs the
generated command with one verdict and report. For example:

```sh
azimuth-independent-review reply-back --stage pre-commit \
  --origin-session "$ORIGIN_SESSION" --verdict PASS --report "The line-number regression test passes."
```

Stages are `skeleton-probing`, `pre-commit` (default), `frontier` and
`blind-redteam`. `PASS` and frontier's `NO_DOMINATING_ALTERNATIVE` return via
`display` (no requester wakeup). `REVISE` and the frontier verdicts
`PROBE_WORTHY` and `REFORMULATION_TRADEOFF` return via `c2c`. The requester
addresses actionable findings locally; no second round is dispatched.
When workspaces have separate ledgers, use `status --origin-session ...` in
the respective workspace to inspect its side of the review.

A `202` with a delivery ID records admission, not delivery. Inspect the
Task API receipt (for example, `azimuth-task status DELIVERY_ID`) to check
delivery. For an uncertain admission with a pending local slot, an explicit
`--retry-pending` resubmits only the identical payload from the same
session to the same API, using the original request key. This does not
retry or replace a delivery already recorded as admitted.

See the [plugin developer guide](../../../docs/writing-plugins.md).
