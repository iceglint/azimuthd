"""Pure-stdlib Markdown math detection, delimiter normalization, and service URL resolution."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from azimuthd.core.markdown_math import (
    Formula,
    detect_formulas,
    escaped,
    formula_at,
    inline_literal_end,
    normalize_markdown_math,
    stdlib_literal_mask as literal_mask,
)

AUTO_MATH_FORMULA_THRESHOLD = 15
_inline_literal_end = inline_literal_end


def should_auto_render_math(
    text: str,
    *,
    threshold: int = AUTO_MATH_FORMULA_THRESHOLD,
) -> tuple[bool, str, int]:
    formulas = detect_formulas(text)
    count = len(formulas)
    if count < threshold:
        return False, text, count
    return True, normalize_markdown_math(text, formulas), count


def _normalize_host_service_url(raw_url: str | None) -> str | None:
    text = str(raw_url or "").strip().rstrip("/")
    if not text:
        return None
    if text.startswith(("http://", "https://")):
        return text
    return None


def resolve_markdown_service_url(
    explicit_url: str | None,
    workspace: Path | None,
) -> str | None:
    resolved = _normalize_host_service_url(explicit_url)
    if resolved is not None:
        return resolved
    if workspace is None:
        return None
    for rel in (
        Path(".agents/skills/markdown-images/config.json"),
        Path(".codex/skills/markdown-images/config.json"),
    ):
        cfg_path = workspace / rel
        if not cfg_path.is_file():
            continue
        try:
            loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(loaded, dict):
            candidate = _normalize_host_service_url(loaded.get("url"))
            if candidate is not None:
                return candidate
    return None


def has_delivered_markdown_images(store: Any, task_id: str) -> bool:
    try:
        with store._connect() as connection:
            row = connection.execute(
                "SELECT 1 FROM deliveries WHERE task_id=? AND kind='markdown_images' AND status='delivered' LIMIT 1",
                (task_id,),
            ).fetchone()
            return row is not None
    except Exception:
        return False
