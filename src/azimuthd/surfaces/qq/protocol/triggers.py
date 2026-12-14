from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class TriggerEvent:
    """A target-bound request to admit one ordinary Controller task.

    Adapters resolve the target and taskbook before constructing this value;
    producers do not receive a free-form routing surface here.
    """

    provider: str
    event_id: str
    taskbook_ref: str
    source_ref: str
    scope_id: str
    principal_id: str
    executor: str
    body: str
    context: Mapping[str, Any]


@dataclass(frozen=True)
class TriggerAdmission:
    task_id: str
    duplicate: bool
