"""Read already admitted controller metadata without importing wire validators."""
import json
from typing import Any


def controller_actor(inbound: Any) -> dict[str, Any] | None:
    if not isinstance(inbound, dict) or inbound.get("message_type") != "controller":
        return None
    metadata = inbound.get("metadata")
    if not isinstance(metadata, dict) or metadata.get("actor_kind") != "controller":
        return None
    source = metadata.get("source_controller")
    return source if isinstance(source, dict) else None


def task_controller_actor(task: dict[str, Any]) -> dict[str, Any] | None:
    try:
        inbound = json.loads(str(task.get("inbound_json") or "{}"))
    except (TypeError, ValueError):
        return None
    return controller_actor(inbound)


def task_controller_work_context(task: dict[str, Any]) -> dict[str, Any] | None:
    try:
        inbound = json.loads(str(task.get("inbound_json") or "{}"))
    except (TypeError, ValueError):
        return None
    metadata = inbound.get("metadata") if isinstance(inbound, dict) else None
    value = metadata.get("work_context") if isinstance(metadata, dict) else None
    if isinstance(value, dict):
        return value
    assignment_id = str(task.get("assignment_id") or "")
    section_id = str(task.get("section_id") or "")
    worker_group_id = str(task.get("group_id") or "")
    if assignment_id and section_id and worker_group_id:
        return {
            "worker_group_id": worker_group_id,
            "assignment_id": assignment_id,
            "section_id": section_id,
        }
    return None


def controller_presentation(inbound: Any) -> str | None:
    if controller_actor(inbound) is None:
        return None
    metadata = inbound.get("metadata") if isinstance(inbound, dict) else None
    value = metadata.get("presentation") if isinstance(metadata, dict) else None
    return value if value in {"visible_echo", "final_only"} else None


def task_controller_presentation(task: dict[str, Any]) -> str | None:
    try:
        inbound = json.loads(str(task.get("inbound_json") or "{}"))
    except (TypeError, ValueError):
        return None
    return controller_presentation(inbound)
