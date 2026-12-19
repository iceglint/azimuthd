"""Native managed writes behind Core custody and commit-time authorization."""
from __future__ import annotations

from typing import Protocol

from azimuthd.core.edge.ports.contracts import Checkpoint, Part, Target


class ManagedTransport(Protocol):
    async def send_managed(self, target: Target, part: Part, key: str, receipt: dict,
                           checkpoint: Checkpoint, authorize_commit) -> dict:
        """Recheck immediately before every native write, after any preparation.

        Checkpoint the native receipt before readback. A committed write whose
        readback is pending uses inspect; inspect never writes or needs a grant.
        """
        ...

    async def inspect(self, target: Target, part: Part, key: str, receipt: dict) -> dict | None: ...

from contextvars import ContextVar

_guard = ContextVar('managed_commit', default=None)


def before_write():
    if guard := _guard.get():
        guard()


async def send_managed(self, target, part, key, receipt, checkpoint, authorize_commit):
    token = _guard.set(authorize_commit)
    try:
        authorize_commit()
        return await self.send(target, part, key, receipt, checkpoint)
    finally:
        _guard.reset(token)


def has_native_receipt(receipt):
    return (any(receipt.get(k) for k in (
        'message_id', 'original_message_id', 'share_ts', 'platform_accepted', 'confirmed'))
        or any(isinstance(r, dict) and (r.get('ts') or r.get('message_id') or r.get('original_message_id'))
               for key in ('messages', 'image_pages') for r in (receipt.get(key) or ())))
