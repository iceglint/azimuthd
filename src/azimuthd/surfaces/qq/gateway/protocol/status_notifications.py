"""Presentation of existing task-status events, independent of event detection."""
from __future__ import annotations

from typing import Any, TYPE_CHECKING

from azimuthd.surfaces.qq.gateway.protocol.c2c import task_controller_actor

if TYPE_CHECKING:
    from azimuthd.surfaces.qq.gateway.protocol.client import QQClient


def is_controller_task(task: dict[str, Any]) -> bool:
    return task.get("origin") == "source:controller" or task_controller_actor(task) is not None


async def notify_task_status(
    qq: QQClient, task: dict[str, Any], *, emoji_id: int, set_reaction: bool
) -> dict[str, Any]:
    if is_controller_task(task):
        if not set_reaction:
            # Already-sent faces are history, not reactions to remove or repeat.
            return {"status": "ok", "notification": "face_cleanup_noop"}
        return await qq.send_status_face(task, emoji_id=emoji_id)
    return await qq.message_reaction(task, emoji_id=emoji_id, set_reaction=set_reaction)
