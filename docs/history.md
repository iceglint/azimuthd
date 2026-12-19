# Local conversation history

Azimuthd stores completed user and assistant messages in
`<state_dir>/history/qa.sqlite3`, separate from the Core queue. The file is
local-only, mode 0600. The Core projection includes only conversations with
human input (including audio or images without captions). It excludes pure
agent handoffs, standalone notices, tool output, reasoning and raw harness
logs. Recent pure handoffs remain available by session ID from retained Core
history; a later human message promotes the retained interaction.
History uses SQLite 3.43 or newer with FTS5.

## Operate

- After upgrading an existing installation, run
  `azimuth-history rebuild /path/to/new/qa.sqlite3` to rehearse a clean rebuild
  from retained Core and the existing QA ledger. The rebuild preserves event
  IDs and eligible history already compacted out of Core. To rebuild and
  install a fresh candidate, add `--install`; this publishes with SQLite
  Online Backup while normal QA writes wait, without renaming live WAL files.
  `project --backfill` alone rechecks retained Core rows, but does not prune
  old index contents. Neither command migrates Core.
- Use `azimuth-history query 'topic' --channel channel-name --human-only` or
  `azimuth-history show SESSION`. The `trace-view` IO/turns/outline and
  `trace-search` query/threads/show commands also read this database. IO calls
  ignore the old `--include-archived` option. They never retrieve native logs.
- In `trace-search threads 'qa.sqlite3' --profile channel-name --expand 2`,
  `--profile` and `--channel` accept IDs, names and configured aliases.
  Exact terms rank before prefix and partial-term results; previews center
  on a match. `--sync` projects pending Core I/O before reading.
  `--include-classifiers` is not applicable to the QA reader.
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
  successful transcripts are not overwritten. This command writes only to QA
  and does not start ASR.

## Voice archive

If the host has a Core voice result for an eligible user event, History
includes it on that event, at the corresponding audio part rather than as a
new message. Existing prepared transcripts and manual corrections take
precedence. For older pointer-only inputs no position among the text parts is
known, so the recovered transcript follows the available message text.
Attachment metadata distinguishes successful ASR or platform transcription
from `no_speech` and `failed`, and retains the original audio reference.
Failed and silent results add no placeholder text to search.

Early results appear in the initial event; late results update the same
`event_id`, its attachment metadata, and its FTS index in one QA transaction.
Changes advance `text_revision`, including status-only changes. Use
`trace-search query ... --sync` to project before searching. Normal projection
and rebuild both read Core outcomes without starting ASR. Rebuild preserves
already published IDs and reconciles live corrections made during the build.

For a recording whose **input** remains `failed` or `unknown`, use
`azimuthctl history audit-voice 'mountain'` (optionally `--conversation SESSION`).
This trusted local command searches successful transcripts by case-insensitive
substring directly in retained Core data. Each JSON line identifies the original
input state, session, source key, item, zero-based attachment index, audio
reference and transcript. It does not start ASR. These are audit records, not
turns or authorizations. They never enter normal search, context rebuild or
Dreaming through this command. If the input later completes, use normal
history search instead.

## Read incrementally

Use `export --since-seq N --since-text-revision R --scope owner_private
--human-only`. Retain both cursors from each successful batch. `event_id`
tracks insertion order, while `event_ts` retains the original source time.
Use `(conv_id, turn_no)` to pair messages; consume corrections by
`text_revision`, without treating them as new events. For direct SQLite
reads use `mode=ro` and `PRAGMA query_only=ON`.
Dreaming reads these same revisions; a derived transcript is not a new
speaker identity, input authorization, or typed-author evidence.

## Context reads and projection custody

Rebuilds merge the selected conversation's QA events with retained Core I/O
by source event ID. The reader pins the Core snapshot first so concurrent
projection and release cannot hide the only copy. There is no turn-count
cutoff on the Core fallback. Missing I/O and truly pending or uncertain
turns are counted separately; found text can still be used.

The projector distinguishes a final event, a quiet/non-text final, an
irrecoverable gap, and still-live work. Gaps get a separate QA marker
(`core_gap_turns`) and do not grant permission to release a Core result or
delivery. Core's `unknown` and terminal `delivery_failed` rows are checked
in a separate hourly queue so manual reconciliation or delivery retry can
still publish them. A retained final recovered from a failed delivery is
marked as such; projection does not resend it. The usual maintenance cycle
reclassifies existing pending rows in bounded QA transactions. No backfill
or Core deletion is needed to clear the backlog.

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
