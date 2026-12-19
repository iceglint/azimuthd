from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx


@dataclass(frozen=True)
class TaskTrigger:
    target_group: str
    source: str
    event_id: str
    message: str
    metadata: dict[str, Any] = field(default_factory=dict)


class TaskTriggerClient:
    """Thin client for the ordinary task port; it owns no execution state."""

    def __init__(
        self, base_url: str, *, timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._transport = transport

    async def fire(self, trigger: TaskTrigger) -> dict[str, Any]:
        async with httpx.AsyncClient(
            timeout=self._timeout,
            trust_env=False,
            follow_redirects=False,
            transport=self._transport,
        ) as client:
            response = await client.post(
                f"{self._base_url}/internal/tasks",
                json={
                    "group_id": trigger.target_group,
                    "source": trigger.source,
                    "source_event_id": trigger.event_id,
                    "message": trigger.message,
                    "metadata": trigger.metadata,
                },
            )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise RuntimeError("ordinary task ingress returned invalid JSON")
        return payload


def taskbook_message(taskbook: str, *, source_description: str) -> str:
    return (
        f"这是一条普通任务，来源：{source_description}。\n\n"
        "请读取并执行以下任务书：\n\n"
        f"{taskbook.strip()}"
    )


def read_taskbook(path: str | Path) -> str:
    return Path(path).read_text(encoding="utf-8")
