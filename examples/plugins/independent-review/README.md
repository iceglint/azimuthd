# Independent review example

A standard-library client of the Azimuthd Task API. It sends a review to an
isolated reviewer thread, then routes one verdict back to the requester. The
target needs the command on its PATH to use the supplied reply shortcut.

## Install and preview

From the trusted Azimuthd source tree:

```sh
plugins="$PWD/examples/plugins"
export PATH="$plugins/independent-review:$PATH"
azimuthctl plugins list --plugins-dir "$plugins" --json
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
| Task API base | `--api-url` / `api_url` | Defaults to `AZIMUTH_TASK_API_URL` (older shells: `AZIMUTH_API_URL`). Explicit values must match the host binding. |
| Local ledger | `--db` / `db` | `AZIMUTHD_REVIEW_DB`, otherwise `$AZIMUTH_DATA_DIR/plugins/independent-review/state.sqlite3` or `<workspace>/.cortex/plugins/independent-review/state.sqlite3` |
| Active task | `--session` | `AZIMUTH_SESSION_ID`; must describe the actual active session when sending |
| Active lease | not in config or CLI | `AZIMUTH_TASK_TOKEN`; supply the current task lease securely (sender and reviewer each use their own) |

Flags override environment overrides, then config and defaults. Relative
config and ledger overrides use the current directory. For live sends the
configured base must match the host-provided `AZIMUTH_TASK_API_URL`, ignoring
trailing slashes. Older task shells may supply `AZIMUTH_API_URL` instead;
without a host binding, the standalone default is `http://127.0.0.1:18184`.
A flag or plugin config cannot redirect the task lease. Use HTTPS for remote
Task APIs. The client follows neither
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
