# Private memory, history search and context rebuilding

Azimuthd's local history ledger and retained Core I/O are the durable
conversation record. A harness's native session is a disposable execution
cache. Context rebuilding projects the logical session's clean I/O locally
without model calls or a read of the old native transcript.

## Private recall and history search

Private-session continuity combines recent owner conversations, topic matches
and overlapping repository/file activity. Source trust metadata controls which
records are eligible. Public and semi-public conversations do not receive
private cross-session recall. Historical text does not grant action authority.

Continuity reads the durable ledger for recent owner conversations and topic
matches. Tool and capability recall searches workspace and, in private
sessions, shared documentation. Live repository overlap uses Core session
bindings and local worktree activity.

```sh
trace-search threads "search terms" --expand
trace-search query "search terms"
trace-view SESSION --preset io --turns
trace-view SESSION --preset io --turn 3
trace-view SESSION --brief
```

Queries read `<data_dir>/history/qa.sqlite3`; `--sync` explicitly projects Core
history first. `--brief` provides a deterministic turn outline. Tool process
details are not indexed: `trace-view SESSION --preset cli` reads still-retained
managed local traces. Expired managed caches are retired locally, never uploaded.
Only Core-owned sessions are candidates. Current use, active attach leases,
unconfirmed human I/O or outstanding configured metering keep the files in place.
Direct CLI sessions are preserved. See the [bundled tools guide](bundled-tools.md).

## Zero-model projection

The most recent three completed turns retain their clean I/O verbatim. Older
clean I/O also stays verbatim up to 80,000 UTF-8 bytes. The session's
`context_rebuild` options tune the projection.

| Rule | Behavior | Execution |
| --- | --- | --- |
| Historical wrappers | Remove nested rebuilt blocks, runtime guidance and turn-local hints | Local CPU |
| Completed turns | Retain user inputs, final responses, modified-file paths and source coordinates | Local CPU |
| Completed tool output and progress | Omit tool-call bodies and assistant commentary | Local CPU |
| Repeated scheduled taskbooks | Retain one complete copy and use turn pointers for identical repeats | Local CPU |
| Open final turn | Preserve unfinished input and execution evidence | Local CPU |
| `short_history_bytes` | Default 80,000 bytes of older clean I/O before deterministic compaction | Local CPU |
| `fallback_budget_bytes` | Default 16,000-byte older-turn budget, retaining the newest fitting turns and omission pointers | Local CPU |
| `fallback_input_chars` | Default 3,200 characters per oversized older input, retaining both ends and a source pointer | Local CPU |
| Older final excerpts | Retain up to 360 characters and an original-history pointer during compaction | Local CPU |
| Current input | Supplied separately and preserved in full | Local CPU |
| AGY request fit | Fit guidance, rebuilt history and current input within its request transport budget, default 95,000 characters | Local CPU |

The byte threshold applies to older I/O, so it is not a whole-request limit.
Deterministic compaction can omit older text. The projection marks omissions
and provides source references for retrieving the full original records.

## Triggers, reset and cold recovery

Automatic rebuilding retains the configured idle and context-watermark
policies. Idle rebuilding checks the expected token saving before replacing a
native binding. Watermark rebuilding and explicit resets preserve their
existing policy precedence. Unsupported native-history readers retain their
existing native binding.

Portable idle defaults are 21,600 seconds for OpenAI routes, 86,400 seconds for
DeepSeek models and 300 seconds for Gemini Flash models. Other models have no
automatic idle trigger. Configure `context_rebuild.idle_seconds` by family to
override these defaults. Installed plugins may supply a `context_idle_policy`
hook for deployment-specific families and thresholds. Explicit family settings
and `context_rebuild.enabled` retain precedence over that hook.

Use the task-bound CLI to inspect or queue a reset for the next turn.

```sh
azimuthctl context status
azimuthctl context preview --session SESSION
azimuthctl context preview --session SESSION --assume-native-unavailable --summary-only --json
azimuthctl context reset --mode task_close --completed "Export delivered"
azimuthctl context reset --mode phase_cut --deliverables report.md --next-step "Run the next stage"
azimuthctl context reset --mode epoch --goal "Start a new topic"
```

`task_close` keeps a compact history tail with completed and active work.
`phase_cut` starts a new phase using the explicit checkpoint and its artifact
references. `epoch` intentionally starts a new topic. Armed watches survive
these resets. A reset is acknowledged only after the replacement native turn
starts, so a failed preparation remains retryable.

Missing, retired or expired native sessions are replaced using retained
same-session I/O, including all available Core rows ahead of the history
projector. The replacement starts with an explicit notice when earlier I/O
may be missing, including when no readable events remain. The expiry clock
uses the last finished turn on that native binding and the same
`retention.tool_trace_days` horizon as native file retention (3 days by
default); it neither deletes native files nor waits for them to be restored.
For Codex, AGY and DSH, a known unreadable native binding reported before
prompt submission also takes this recovery path. Auth/transport failures and
uncertain submitted work do not authorize replay. An optimization-only
projection error leaves the usable binding in place and backs off; explicit
requests, a newly loaded generation or progress on the affected history can
reopen the attempt.

Old inferred snapshot fields and derived summary tables are ignored. Existing
route documents may still contain a user-defined `model_roles.distill` entry
and load normally. It has no built-in consumer. Old distillation settings have
no effect and can be removed from local configuration.
