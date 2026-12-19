"""Read-only loader for workspace multi-participant group topic radar and profiles."""
from __future__ import annotations

import json
from pathlib import Path
import re
from typing import Any

from azimuthd.surfaces.qq.gateway.protocol._managed_markdown import split_block

START = "<!-- GROUP TOPIC DATA START -->"
END = "<!-- GROUP TOPIC DATA END -->"
TOPIC_SCHEMA = "group-topic-profile-v1"
_LEGACY_MARKERS = ("<!-- AZ TOPIC DATA START -->", "<!-- AZ TOPIC DATA END -->")
_LEGACY_TOPIC_SCHEMA = "az-topic-profile-v1"
ACTIVE_RADAR_STATUSES = {"active", "watching"}
SLUG_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$")


def topics_root(workspace: Path) -> Path:
    return Path(workspace) / "memory" / "topics"


def _safe_utf8(path: Path, allowed_root: Path) -> str:
    try:
        resolved = path.resolve(strict=True)
        resolved.relative_to(allowed_root.resolve(strict=True))
        return resolved.read_text(encoding="utf-8")
    except (OSError, ValueError, UnicodeError):
        return ""


def load_topic_radar(workspace: Path, *, shared_topics_dir: Path | None = None) -> tuple[str, list[dict[str, Any]]]:
    """Return (active_radar_markdown, active_topic_metadata_records) if memory/topics exists."""
    directory = topics_root(workspace)
    # Do not let a writable workspace symlink turn the host prompt builder into
    # a reader of another group's topics or the private ledger. The only
    # permitted external topic root comes from the host route's read-only view.
    try:
        resolved = directory.resolve()
    except (OSError, RuntimeError):
        return '', []
    local = workspace.resolve() / 'memory' / 'topics'
    if resolved != local:
        if shared_topics_dir is None or resolved != Path(shared_topics_dir):
            return '', []
        directory = resolved
    if not directory.is_dir():
        return "", []
    radar_text = _safe_utf8(directory / "active-radar.md", directory).strip()
    records: list[dict[str, Any]] = []
    for path in sorted(directory.glob("*.md")):
        if path.name in {"active-radar.md", "README.md", "index.md"}:
            continue
        slug = path.stem
        if not SLUG_RE.match(slug):
            continue
        text = _safe_utf8(path, directory)
        try:
            block = split_block(text, (START, END), _LEGACY_MARKERS)
            if block is None:
                continue
            data = json.loads(block[1])
        except ValueError:
            continue
        if not isinstance(data, dict) or data.get("schema") not in (TOPIC_SCHEMA, _LEGACY_TOPIC_SCHEMA):
            continue
        status = str(data.get("status") or "").strip()
        if status not in ACTIVE_RADAR_STATUSES:
            continue
        raw_aliases = data.get("aliases")
        aliases = [
            a.strip()
            for a in (raw_aliases if isinstance(raw_aliases, list) else ())
            if isinstance(a, str) and a.strip()
        ]
        records.append(
            {
                "slug": slug,
                "title": str(data.get("title") or slug).strip(),
                "status": status,
                "aliases": aliases,
                "path": f"memory/topics/{slug}.md",
            }
        )
    return radar_text, records
