from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

import httpx


@dataclass(frozen=True)
class SchedulePortCaller:
    target_group_id: str
    principal_id: str
    source_task_id: str
    source_ref: str


class SchedulePortClient:
    """Thin convenience wrapper over a Controller's existing internal port."""

    def __init__(
        self, base_url: str, *, timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._transport = transport

    async def _post(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        async with httpx.AsyncClient(
            timeout=self._timeout, trust_env=False, transport=self._transport
        ) as client:
            response = await client.post(
                f"{self._base_url}/internal/schedules/{action}", json=payload
            )
        response.raise_for_status()
        result = response.json()
        if not isinstance(result, dict):
            raise RuntimeError("schedule port returned invalid JSON")
        return result

    @staticmethod
    def _caller(caller: SchedulePortCaller) -> dict[str, str]:
        return {
            "target_group_id": caller.target_group_id,
            "principal_id": caller.principal_id,
            "source_task_id": caller.source_task_id,
            "source_ref": caller.source_ref,
        }

    async def create_draft(self, caller: SchedulePortCaller, **taskbook: Any) -> dict[str, Any]:
        return await self._post("draft", {**self._caller(caller), **taskbook})

    async def activate(
        self, caller: SchedulePortCaller, plan_id: str, version: int | None = None
    ) -> dict[str, Any]:
        return await self._post(
            "activate", {**self._caller(caller), "plan_id": plan_id, "version": version}
        )

    async def list(
        self, caller: SchedulePortCaller, *, include_inactive: bool = False
    ) -> dict[str, Any]:
        return await self._post(
            "list", {**self._caller(caller), "include_inactive": include_inactive}
        )

    async def change_state(
        self,
        caller: SchedulePortCaller,
        plan_id: str,
        action: Literal["pause", "resume", "cancel"],
    ) -> dict[str, Any]:
        return await self._post(
            "state", {**self._caller(caller), "plan_id": plan_id, "action": action}
        )
