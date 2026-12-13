# Reading reuse

Look up previous reading before opening a document again. Use
`azimuth-reading-reuse find QUERY`, `find --file PATH`, `find --source SOURCE` or
`find --arxiv ID`. Use `check --file PATH` (or `check --source SOURCE --revision REV`)
to distinguish a version match from stale or unversioned notes.
Positional queries search catalog text; use `--file` for an exact path lookup.

Only record completed reading: `remember --file PATH --scope 'sections 2–4' --notes '…'`.
Use `show ID` and optionally `--read-note`, `stats` to count workspace records, and
`forget ID` to remove a record without deleting its source or note. Add `--json`
for structured output. Run from the workspace root or specify `--workspace`.
Do not put catalog databases or private notes in a published tree.
