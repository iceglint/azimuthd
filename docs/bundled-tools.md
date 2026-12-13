# Bundled local tools

Installing `azimuthd` installs nine CLI tools and an `azimuth-` alias
for each. They do not use Core Python libraries or call a model.

| Tool | Example |
| --- | --- |
| `code-view` | `code-view sym example.py example_function` |
| `data-peek` | `data-peek schema records.jsonl` |
| `run-compact` | `run-compact --log run.log -- python -V` |
| `ro-sql` | `ro-sql state.sqlite3 --schema` |
| `safe-rm` | `safe-rm --dry-run --workspace . ./data-workspace/scratch.log` |
| `doc-view` | `doc-view read README.md --section Setup` |
| `trace-view` | `trace-view --channel CHANNEL --latest --preset io --turn -1` |
| `trace-search` | `trace-search threads "search text" --expand --sync` |
| `md-render` | `md-render render report.md --layout landscape -o ./images` |

PDF operations need `pip install 'azimuthd[docs]'`. DSH compressed trace
reading uses the system `zstd` executable. Traces use local Core
configuration (`CORTEX_CONFIG`, `CORTEX_DATA_DIR`, or standard local defaults)
plus configured native homes and `CODEX_HOME`, `DSH_HOME`, `AGY_HOME` and
`CLAUDE_CONFIG_DIR`. To inspect one file use `trace-view --path FILE`.
`trace-search sync --all` builds the default local index under
`<data_dir>/local-retrieval/trace.sqlite3`; queries read that index unless
explicitly given `--sync`. Local traces contain conversation data: protect the
state directory and never publish its index or point a less trusted workspace
at it.

Trace v5 indexes source I/O and file references without model calls.
`trace-view SESSION --brief` provides a deterministic turn outline.
See [private memory and context rebuilding](memory.md) for retrieval, reset
and cold-recovery behavior.

`safe-rm` accepts descendants of workspace scratch directories
(`data-workspace`, `__pycache__`, `.pytest_cache`, `.mypy_cache`),
`tmp/` inside the resolved data directory, and the system temporary directory
(`$TMPDIR` or `/tmp`). It protects the rest of the data directory even under
`$TMPDIR`, and refuses to run if its selected configuration is invalid.
It refuses Git metadata and worktrees, SQLite databases (including by file
signature), and paths that traverse symlinks. Recursive cleanup unlinks
descendant symlinks without following them. Before deleting, it atomically
moves an entry into a private same-filesystem staging directory and validates it
there. A rejected replacement is retained there, with its location reported;
the original name is not overwritten. `--dry-run` does not stage anything.

## Discovery and permissions

`azimuthctl init` writes the private local workspace index and cards under
`.cortex/plugins/`; `azimuthctl doctor` checks the initial projection.
Use `azimuthctl plugins list|sync|verify --controller-id local --access-tier
private` (add `--workspace PATH` for sync/verify). Bundled plugins can be
excluded using `--no-bundled`. Add an administrator-owned registry with
`--plugins-dir PATH` and a controller policy with `--policy PATH`; duplicate
names or aliases are rejected. The cards do not grant execution authority.
The eight non-rendering commands are private local CLI tools, not automatically published remote
or sandbox bridge operations, and the SDK excludes them from non-private
catalogs. The policy governs registry authorization/projection; local shell
access is governed separately.

`markdown-images` is the service-backed example. See [operation permissions](plugins.md#service-backed-example-markdown-images) and the [runtime setup](../deploy/standalone/README.md#rich-rendering).

## Reuse notices

Non-public work sessions can retain repeatable local operations in
workspace `bin/`. Set `tool_reuse_guard: false` to disable retention.
By default `announce_tool_reuse` is false: users get the task result
without an automatic tool note. Configure a boolean in the private route or
profile to override it. A per-user setting, then an audience calibration,
can supply the default if neither is configured. Public sessions never run
the guard, and semi-public sessions never announce it. Completed reuse
continues to be recorded in `operational-audit.sqlite3`.
