"""Small QQ history wire boundary; no storage, task or transport ownership.

Keep these rules aligned with gateway services/onebot.py. This is deliberately
not a backend plugin framework or a second HTTP client.
"""
from __future__ import annotations

import json
from azimuthd.core.edge.ports.paths import setting
from typing import Any


ID_CURSOR = 'message_id'
SEQ_CURSOR = 'message_seq'
LEGACY_NAME = setting('QQ_ONEBOT_LEGACY_NAME')
LEGACY_NAMESPACE = setting('QQ_ONEBOT_HISTORY_NAMESPACE', f'qq:{LEGACY_NAME}' if LEGACY_NAME else 'qq:message_id')


def provider_mode(name):
    if name == ID_CURSOR or (LEGACY_NAME and name == LEGACY_NAME):
        return ID_CURSOR
    if name in {SEQ_CURSOR, 'napcat', 'onebot'}:
        return SEQ_CURSOR
    raise ValueError('unsupported QQ history provider')


def history_provider(message: dict[str, Any]) -> str:
    namespace = message.get("message_namespace")
    if namespace is not None:
        if namespace not in {"", LEGACY_NAMESPACE}:
            raise ValueError("unsupported QQ message namespace")
        return ID_CURSOR if namespace else SEQ_CURSOR
    metadata = message.get("metadata", {})
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    provider = metadata.get("qq_onebot_implementation", "napcat") if isinstance(metadata, dict) else "napcat"
    return provider_mode(provider)


def history_payload(provider: str, group_id: str, cursor: str | None, count: int) -> dict[str, Any]:
    mode = provider_mode(provider)
    payload: dict[str, Any] = {
        "group_id": group_id, "count": count,
        "reverse_order": cursor is not None, "disable_get_url": True,
    }
    if cursor is not None:
        payload[mode] = cursor
    return payload
