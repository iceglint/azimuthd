# Local conversation history

Azimuthd stores completed user and assistant messages in
`<state_dir>/history/qa.sqlite3`, separate from the Core queue. The file is
local-only, mode 0600. It does not contain tool output, reasoning or raw
harness logs. History uses SQLite 3.43 or newer with FTS5.

## Operate

- After upgrading an existing installation, run
  `azimuth-history project --backfill`. The command copies retained IO out of
  Core; re-running it does not duplicate events. The normal maintenance cycle
  incrementally projects new rows. Neither command migrates Core.
- Use `azimuth-history query 'topic' --channel channel-name --human-only` or
  `azimuth-history show SESSION`. The `trace-view` IO/turns/outline and
  `trace-search` query/threads/show commands also read this database. IO calls
  ignore the old `--include-archived` option. They never retrieve native logs.
- To copy external personal sessions, run
  `azimuth-history import --source codex --path /path/to/harness-home`.
  Supported sources are Codex, Claude Code, OpenCode, AGY and DSH. Use
  `--dry-run` to inspect the import without writing. The import skips managed
  native sessions; the source need not remain accessible after import.
- For a periodic Dreaming import, configure a `history-import` job with the
  source `path`, optional `history_source` and optional `core_db`, and run it
  from the existing Dreaming schedule. This is an opt-in local job, not a
  model turn or an automatic scan of external homes.
- Use `azimuthctl history backup /path/to/snapshot.sqlite3` for a consistent
  SQLite snapshot. Restore into an empty history location with
  `azimuthctl history restore /path/to/snapshot.sqlite3`. Set `--db` before the
  subcommand to select a nondefault history file. These commands do not
  replace a live database or back up native audio files.
- Raw audio remains a separate media reference. After an actual request for
  transcription, pass the transcript to `azimuth-history fill-voice ITEM_ID
  PART_INDEX` on stdin. It updates the same event and its search index;
  successful transcripts are not overwritten. No automatic ASR is started.

## Read incrementally

Use `export --since-seq N --since-text-revision R --scope owner_private
--human-only`. Retain both cursors from each successful batch. `event_id`
tracks insertion order, while `event_ts` retains the original source time.
Use `(conv_id, turn_no)` to pair messages; consume corrections by
`text_revision`, without treating them as new events. For direct SQLite
reads use `mode=ro` and `PRAGMA query_only=ON`.

## Event displays

An event subscription configured with `sink: surface_display` sends to the
target's configured surface without starting an agent. The existing source,
target and public-payload checks still apply. Supply structured fields:
`title`, `summary`, `before`, `after`, `action`, `scope`, `lifecycle`,
`significance`, `trigger`, `reason`, `review_condition`, `provenance`
(`quote`, `label`, optional `url`) and optional `actions` (rollback,
narrow, promote handles). For a shared audience only the independent
public projection's display fields are used; private provenance and action
handles are not forwarded. Display subscriptions default to `coalesce: merge` to combine events while
the display is queued. Low-significance entries are counted on the next material card.
