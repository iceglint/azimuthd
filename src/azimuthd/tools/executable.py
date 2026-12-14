from __future__ import annotations

from pathlib import Path


def executable_prefix(executable: str | Path) -> list[str]:
    """Preserve a shell launcher's public symlink basename under subprocess APIs.

    Linux shebang handling may expose the resolved script path as `$0` when a
    subprocess API executes a symlink. The installed shell launcher selects
    AGY versus Codex from the public symlink basename, so invoke bash with that
    public path when the resolved target is a bash script.
    """
    path = Path(executable)
    try:
        with path.resolve().open("rb") as stream:
            first_line = stream.readline(160).decode("utf-8", errors="replace")
    except OSError:
        return [str(path)]
    if first_line.startswith("#!") and "bash" in first_line:
        return [
            "/usr/bin/env",
            "bash",
            "-c",
            'launcher="$1"; shift; source "$launcher"',
            path.name,
            str(path),
        ]
    return [str(path)]
