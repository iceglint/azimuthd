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

PDF operations need `pip install 'azimuthd[docs]'`. Search and `--preset io`
read the durable ledger at `<data_dir>/history/qa.sqlite3`; `--sync` explicitly
projects retained Core history first. Use `azimuth-history --help` for import
and backfill. Protect the state directory as private conversation data.

`trace-view SESSION --brief` provides a deterministic turn outline.
`trace-view SESSION --preset cli` reads still-present local managed tool
traces (default 3-day window) through Core's native bindings. DSH compressed
trace reading uses the system `zstd` executable. See [private memory and context
rebuilding](memory.md) for retrieval and reset behavior.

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
Run `azimuthctl plugins list --json` for local discovery without a grant file.
Use `azimuthctl plugins sync --workspace PATH` to project workspace cards and
`azimuthctl plugins verify --workspace PATH` to check them. Use
`--no-bundled` to exclude built-ins or `--plugins-dir PATH` to add an
administrator-owned registry; duplicate names or command aliases are
rejected. In hosted tasks, `GET /v1/grant` describes the current catalog.
The eight non-rendering commands are private local CLI tools, not
automatically published remote or sandbox bridge operations. Cards describe
invocations but do not grant authority, and local shell access is governed separately.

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
