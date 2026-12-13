"""Project only filtered metadata, never a host doc containing unfiltered operations."""

import os
from pathlib import Path
from tempfile import TemporaryDirectory


def cards(catalog):
    output = {}
    lines = ["# Plugin index", "", "This index grants no execution authority.", ""]
    for name, entry in sorted(catalog.items()):
        lines.append(f'- [{name}]({name}.md) — {entry["category"]}')
        body = [f"# {name}", "", "Keywords: " + ", ".join(entry["keywords"]), ""]
        body.extend(
            f'- `{c["invocation"]}` {c["summary"]}'.rstrip() for c in entry["commands"]
        )
        output[name + ".md"] = "\n".join(body) + "\n"
    output["INDEX.md"] = "\n".join(lines) + "\n"
    return output


def directory(workspace):
    root = Path(workspace).resolve(strict=True)
    directory = root / ".cortex" / "plugins"
    if directory.parent.is_symlink() or directory.is_symlink():
        raise ValueError("projection cannot be a symlink")
    return directory


def sync(workspace, catalog):
    destination = directory(workspace)
    destination.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as tmp:
        staging = Path(tmp) / "new"
        staging.mkdir(mode=0o755)
        for name, content in cards(catalog).items():
            (staging / name).write_text(content, encoding="utf-8")
        backup = Path(tmp) / "previous"
        if destination.exists():
            os.replace(destination, backup)
        try:
            os.replace(staging, destination)
        except OSError:
            if backup.exists():
                os.replace(backup, destination)
            raise
    return sorted(cards(catalog))


def verify(workspace, catalog):
    dest, expected = directory(workspace), cards(catalog)
    return (
        dest.is_dir()
        and {f.name for f in dest.iterdir()} == expected.keys()
        and all(
            not (dest / k).is_symlink()
            and (dest / k).is_file()
            and (dest / k).read_text() == v
            for k, v in expected.items()
        )
    )
