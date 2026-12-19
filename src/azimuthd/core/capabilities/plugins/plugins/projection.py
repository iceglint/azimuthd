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
    files = cards(catalog)
    if _matches(destination, files):
        return sorted(files)
    # Moving a directory across parents requires writing its ".." entry.
    # Keep both renames local so even the old tree stays sealed until retired.
    with TemporaryDirectory(dir=destination.parent) as tmp:
        staging = Path(tmp)
        for name, content in files.items():
            card = staging / name
            card.write_text(content, encoding="utf-8")
            card.chmod(0o444)
        staging.chmod(0o555)
        try:
            if not destination.exists():
                os.replace(staging, destination)
            else:
                with TemporaryDirectory(dir=destination.parent) as previous:
                    backup = Path(previous)
                    os.replace(destination, backup)
                    try:
                        os.replace(staging, destination)
                    except OSError:
                        os.replace(backup, destination)
                        raise
                    backup.chmod(0o700)
        finally:
            if staging.exists():
                staging.chmod(0o700)
    return sorted(files)


def verify(workspace, catalog):
    return _matches(directory(workspace), cards(catalog))


def _matches(dest, expected):
    try:
        return (
            dest.is_dir()
            and {f.name for f in dest.iterdir()} == expected.keys()
            and all(
                not (dest / k).is_symlink()
                and (dest / k).is_file()
                and (dest / k).read_bytes() == v.encode("utf-8")
                for k, v in expected.items()
            )
        )
    except FileNotFoundError:
        return False
