"""Native managed writes behind Core custody and commit-time authorization."""
from __future__ import annotations

from typing import Protocol

from .contracts import Checkpoint, Part, Target


class ManagedTransport(Protocol):
    async def send_managed(self, target: Target, part: Part, key: str, receipt: dict,
                           checkpoint: Checkpoint, authorize_commit) -> dict:
        """Recheck immediately before every native write, after any preparation.

        Checkpoint the native receipt before readback. A committed write whose
        readback is pending uses inspect; inspect never writes or needs a grant.
        """
        ...

    async def inspect(self, target: Target, part: Part, key: str, receipt: dict) -> dict | None: ...
