# Reading reuse example

A standard-library CLI for keeping track of what you have read, at which
revision, and where your notes live. It does not scan directories, fetch URLs or
call a model. It complements `doc-view`, which opens the actual source.

From the trusted Azimuthd source tree (requires Python 3.11+ with SQLite FTS5):

```sh
plugins="$PWD/examples/plugins"
export PATH="$plugins/reading-reuse:$PATH"
workspace="$(mktemp -d)"
azimuthctl plugins sync --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
azimuthctl plugins verify --plugins-dir "$plugins" --controller-id local --access-tier private --workspace "$workspace"
cd "$workspace"
printf '# Field notes\n\nVersion one.\n' > paper.md
azimuth-reading-reuse remember --file paper.md --scope Introduction --notes 'Compares two baselines'
azimuth-reading-reuse check --file paper.md --json
azimuth-reading-reuse find baselines
azimuth-reading-reuse stats
# Use the ID returned by remember/find:
azimuth-reading-reuse show 1
azimuth-reading-reuse forget 1
```

Positional `find` queries match catalog text without probing the filesystem. Use
`find --file PATH` for an exact path lookup.

Use `--source` for an opaque source label or URL, or `--arxiv` for an arXiv
ID/paper URL. Give explicit remote revisions with `--revision`; for arXiv,
a version suffix such as `v2` is also recognized. The catalog retains the latest
*recorded* reading for each workspace/file or source, and never fetches a remote
version. A check without a known version reports `unversioned` rather than
assuming a match. For files, the default version is a streamed SHA-256; select
`--mtime` on both remember and check for a cheaper size and mtime comparison.
Use `--link` (repeatable) for related references. Use `--note-path` to associate
an existing UTF-8 note, and `show ID --read-note` to open it explicitly.

The catalog path is, in order, `--db`, `AZIMUTHD_READING_REUSE_DB`,
`$CORTEX_DATA_DIR/plugins/reading-reuse/catalog.sqlite3`, or
`<workspace>/.cortex/reading-reuse.sqlite3`. Relative overrides resolve within
the workspace; absolute overrides and the data directory are host choices.
Run in the workspace root or pass `--workspace`. Source and note paths must
resolve inside that root. Each workspace sees only its own records through
the CLI, even with a shared catalog. SQLite itself is not a tenant boundary:
use separate data paths and OS permissions for mutually untrusted users.
Do not check the catalog or private notes into source control.

See the [plugin developer guide](../../../docs/writing-plugins.md).
