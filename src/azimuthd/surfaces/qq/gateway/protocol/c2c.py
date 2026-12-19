from __future__ import annotations

from typing import Literal
import uuid

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator

# Keep existing imports for consumers of the C2C wire protocol.
from azimuthd.surfaces.qq.gateway.protocol.controller_metadata import controller_actor, controller_presentation, task_controller_actor, task_controller_presentation, task_controller_work_context


CONTROLLER_LOOPBACK_SCHEMA = "controller-loopback-input.v1"


class _StrictWireModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class ControllerTargetsRequest(_StrictWireModel):
    task_id: str = Field(min_length=1)


class ControllerMessageToolRequest(_StrictWireModel):
    task_id: str = Field(min_length=1)
    target_group_id: str = Field(pattern=r"^[1-9][0-9]*$")
    message: str = Field(min_length=1)
    work_assignment_id: str = Field(default="", max_length=256)
    work_section_id: str = Field(default="", max_length=256)

    @model_validator(mode="after")
    def complete_work_identity(self) -> "ControllerMessageToolRequest":
        if bool(self.work_assignment_id) != bool(self.work_section_id):
            raise ValueError("work assignment and section must be supplied together")
        return self


class ControllerWorkContext(_StrictWireModel):
    worker_group_id: str = Field(pattern=r"^[1-9][0-9]*$")
    assignment_id: str = Field(min_length=1, max_length=256)
    section_id: str = Field(min_length=1, max_length=256)


class ControllerLoopbackRequest(_StrictWireModel):
    # Identity and authority are derived from the target projection. Extra
    # sender-supplied claims are deliberately discarded rather than consumed.
    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    wire_schema: Literal["controller-loopback-input.v1"] = Field(alias="schema")
    source_group_id: str = Field(pattern=r"^[1-9][0-9]*$")
    target_group_id: str = Field(pattern=r"^[1-9][0-9]*$")
    source_event_id: str = ""
    message: str = Field(min_length=1)
    work_context: ControllerWorkContext | None = None


class ControllerMessageError(RuntimeError):
    outcome = "rejected"

    def __init__(self, detail: str, *, error_kind: str | None = None) -> None:
        super().__init__(detail)
        self.detail = detail
        self.error_kind = error_kind or type(self).__name__


class ControllerMessageRejected(ControllerMessageError):
    outcome = "rejected"


class ControllerMessageUnknown(ControllerMessageError):
    outcome = "unknown"


def render_controller_echo(
    *,
    source_group_id: str,
    alias: str | None,
    message: str,
) -> str:
    identity = f"{alias} / {source_group_id}" if alias else source_group_id
    return f"[Controller {identity}]\n{message}"


def new_controller_source_anchor() -> str:
    """Return a positive opaque task anchor that is never sent to QQ."""

    return str(uuid.uuid4().int)


class ControllerMessageClient:
    """One-shot, credential-free client for a configured target loopback."""

    def __init__(
        self,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 30.0,
    ) -> None:
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout, connect=min(timeout, 10.0)),
            follow_redirects=False,
            trust_env=False,
            headers={},
            cookies={},
            transport=transport,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def send(
        self,
        loopback_url: str,
        request: ControllerLoopbackRequest,
    ) -> dict[str, str]:
        try:
            response = await self._client.post(
                loopback_url,
                json=request.model_dump(mode="json", by_alias=True),
            )
        except httpx.RequestError as exc:
            raise ControllerMessageUnknown(
                "target delivery outcome is unknown",
                error_kind=type(exc).__name__,
            ) from exc
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        if (
            response.is_success
            and isinstance(payload, dict)
            and payload.get("status") == "sent"
        ):
            return {
                "status": "sent",
                "target_group_id": request.target_group_id,
            }
        outcome = payload.get("outcome") if isinstance(payload, dict) else None
        error_kind = payload.get("error_kind") if isinstance(payload, dict) else None
        detail = payload.get("detail") if isinstance(payload, dict) else None
        error_type = (
            ControllerMessageUnknown
            if outcome == "unknown" or response.status_code >= 500
            else ControllerMessageRejected
        )
        raise error_type(
            str(detail or "target rejected the controller message"),
            error_kind=str(error_kind or f"HTTP{response.status_code}"),
        )
