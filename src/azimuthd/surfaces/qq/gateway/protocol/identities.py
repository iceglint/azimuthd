from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from azimuthd.core.edge.ports.contracts import signed_message_id


def extract_receipt_message_ids(
    receipt: Mapping[str, Any] | None,
    *,
    fallback_item: Any = None,
    normalize: bool = True,
    include_all_keys: bool = False,
) -> list[str]:
    """Extract ordered, deduplicated QQ message IDs from one delivery receipt."""
    def _clean(val: Any) -> str:
        if val is None:
            return ""
        if normalize:
            return signed_message_id(val)
        raw = str(val).strip()
        return "" if raw == "0" else raw

    if not isinstance(receipt, Mapping):
        raw_fb = _clean(fallback_item)
        return [raw_fb] if raw_fb else []

    found: list[str] = []
    messages = receipt.get("messages")
    if isinstance(messages, list):
        for seg in messages:
            if not isinstance(seg, Mapping):
                continue
            for seg_key in ("message_id", "original_message_id"):
                mid = _clean(seg.get(seg_key))
                if mid:
                    if mid not in found:
                        found.append(mid)
                    if not include_all_keys:
                        break
    for top_key in ("message_id", "original_message_id"):
        mid = _clean(receipt.get(top_key))
        if mid and mid not in found:
            found.append(mid)
    if not found and fallback_item is not None:
        fb = _clean(fallback_item)
        if fb:
            found.append(fb)
    return found


__all__ = ["extract_receipt_message_ids", "signed_message_id"]
