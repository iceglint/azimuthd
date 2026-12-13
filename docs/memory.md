# Private memory, Trace v5 and context rebuilding

Azimuthd stores the conversation in the local state directory and the selected
harness's native history. Context rebuilding reads those records locally and
projects clean conversation I/O. The projection uses zero model calls.

## Private recall and Trace v5

Private-session continuity combines recent owner conversations, topic matches
and overlapping repository/file activity. Source trust metadata controls which
records are eligible. Public and semi-public conversations do not receive
private cross-session recall. Historical text does not grant action authority.

The bundled readers support local Codex, AGY, DSH, Claude Code and OpenCode
histories. Trace v5 stores source pointers, I/O previews, Chinese adjacent
bigrams, word tokens and file references. Search uses BM25 with recency decay.
Thread search also checks stored source titles. A title-only hit has zero
content relevance and follows content hits. It never generates a summary.

```sh
trace-search sync --all
trace-search threads "search terms" --expand
trace-search by-file src/example.py --repo /path/to/repo
trace-view SESSION --preset io --turns
trace-view SESSION --preset io --turn 3
trace-view SESSION --brief
```

Queries are read-only unless `--sync` is supplied. `--brief` shows the indexed
title, file references and a deterministic turn outline. The default index is
`<data_dir>/local-retrieval/trace.sqlite3`. Protect it like the original private
conversation history. See the [bundled tools guide](bundled-tools.md).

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
azimuthctl context reset --mode task_close --completed "Export delivered"
azimuthctl context reset --mode phase_cut --deliverables report.md --next-step "Run the next stage"
azimuthctl context reset --mode epoch --goal "Start a new topic"
```

`task_close` keeps a compact history tail with completed and active work.
`phase_cut` starts a new phase using the explicit checkpoint and its artifact
references. `epoch` intentionally starts a new topic. Armed watches survive
these resets. A reset is acknowledged only after the replacement native turn
starts, so a failed preparation remains retryable.

Cold recovery reads the original native history and configured archives. If
the bound history cannot be recovered, it reports the failure before submitting
the input to an empty native session.

Old inferred snapshot fields and derived summary tables are ignored. Existing
route documents may still contain a user-defined `model_roles.distill` entry
and load normally. It has no built-in consumer. Old distillation settings have
no effect and can be removed from local configuration.
