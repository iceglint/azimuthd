"""Opted-in task-bound native QQ messages; transport stays gateway-owned."""
from __future__ import annotations

import asyncio
from contextlib import nullcontext
from typing import Annotated, Any, Literal

from fastapi import Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class TextPart(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: Literal["text"]
    text: str


class MentionPart(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: Literal["mention"]
    user_id: str

    @field_validator("user_id", mode="before")
    @classmethod
    def account(cls, value: Any) -> str:
        text = str(value)
        if not text.isascii() or not text.isdigit() or int(text) <= 0:
            raise ValueError("mention requires a positive numeric member account")
        return str(int(text))


NativePart = Annotated[TextPart | MentionPart, Field(discriminator="type")]


class NativeMessageRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_id: str = Field(min_length=1)
    output_id: str = Field(min_length=1, max_length=200)
    parts: list[NativePart] = Field(min_length=1)
    delivery: Literal["message", "result"]
    reply_to_source: bool = False

    @model_validator(mode="after")
    def has_mention(self):
        if not any(isinstance(part, MentionPart) for part in self.parts):
            raise ValueError("at least one native mention is required")
        return self


class MemberSearchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_id: str = Field(min_length=1)
    query: str
    limit: int = Field(default=20, ge=1, le=100)
    cursor: int = Field(default=0, ge=0)


def visible_parts(parts: list[dict[str, str]]) -> str:
    return "".join(p["text"] if p["type"] == "text" else f'@{p["user_id"]}' for p in parts)


class NativeMentionService:
    def __init__(self, store, qq, *, group_ids, schedules=None,
                 reserve_delivery=None, release_delivery=None, mark_delivery_sent=None, is_active_task=None):
        self.store, self.qq, self.group_ids = store, qq, group_ids
        self.schedules = schedules
        self.reserve_delivery = reserve_delivery
        self.release_delivery = release_delivery
        self.mark_delivery_sent = mark_delivery_sent
        self.is_active_task = is_active_task

    def task(self, task_id, bound_group):
        task = self.store.get_task(task_id)
        if not task or bound_group != str(task["group_id"]):
            raise ValueError("bound_task_required")
        if str(task["group_id"]) not in self.group_ids:
            raise ValueError("native_mentions_disabled")
        if task["state"] not in {"running", "steered"} or task["agent"] != "codex":
            raise ValueError("active_task_required")
        if self.is_active_task is not None and not self.is_active_task(task):
            raise ValueError("active_task_required")
        if task.get("origin") == "scheduled":
            run = self.schedules.get_run(task_id) if self.schedules else None
            if not run or run.state not in {"running", "completed"}:
                raise ValueError("active_scheduled_run_required")
        return task

    async def search(self, req, bound_group):
        task = self.task(req.task_id, bound_group)
        return await self.qq.native_gateway("/api/native-mentions/search", {
            "group_id": str(task["group_id"]), "query": req.query,
            "limit": req.limit, "cursor": req.cursor,
        })

    def _complete(self, task, body, result):
        task_id = str(task["task_id"])
        if body["delivery"] != "result":
            return result
        run = self.schedules.get_run(task_id) if task.get("origin") == "scheduled" and self.schedules else None
        self.store.record_task_final(task_id, final_text=result["delivered_message"],
                                     final_message_id=result["message_id"])
        if run and run.execution_model != "ordinary_visible":
            if run.state != "completed":
                if not self.schedules.finish(task_id, outcome="delivered", final_message_id=result["message_id"]):
                    raise RuntimeError("scheduled run is no longer finishable")
            # Existing lane reservation may already have been marked in a prior
            # bookkeeping attempt. Stored final/run truth makes replay safe.
            if self.mark_delivery_sent and not self.mark_delivery_sent(task):
                # A failed prior bookkeeping attempt released its lane claim;
                # reacquire that existing owner on replay, never resend the effect.
                if self.reserve_delivery and self.reserve_delivery(task):
                    if not self.mark_delivery_sent(task):
                        raise RuntimeError("scheduled final lost delivery ownership")
        return {**result, "already_delivered": True, "completion": "result_recorded"}

    async def send(self, req, bound_group):
        task = self.task(req.task_id, bound_group)
        body = req.model_dump(exclude={"output_id"})
        body["group_id"] = str(task["group_id"])
        body["source_message_id"] = str(task["source_message_id"]) if req.reply_to_source else None
        key = f"native:{req.task_id}:{req.output_id}"
        lock = self.qq.native_final_lock(req.task_id) if req.delivery == "result" else nullcontext()
        async with lock:
            claim = self.store.claim_native_operation(task_id=req.task_id, output_id=req.output_id, request=body)
            if claim.action == "delivered":
                try:
                    if req.delivery == "result":
                        self.store.finish_native_final(req.task_id, key, "delivered", {**claim.response, "status": "delivered"})
                    return self._complete(task, body, claim.response)
                except Exception:
                    return {**claim.response, "completion": "pending", "already_delivered": True}
            if claim.action != "send":
                return claim.response or {"status": {"sending": "unknown", "ambiguous": "unknown", "failed": "rejected"}.get(claim.action, claim.action)}
            reserved = False
            run = self.schedules.get_run(req.task_id) if task.get("origin") == "scheduled" and self.schedules else None
            if req.delivery == "result" and run and run.execution_model != "ordinary_visible":
                reserved = bool(self.reserve_delivery and self.reserve_delivery(task))
                if not reserved:
                    result = {"status": "rejected", "reason": "scheduled_finish_already_reserved"}
                    self.store.finish_delivery(key, "failed", result)
                    self.store.finish_native_final(req.task_id, key, "failed", result)
                    return result
            try:
                result = await self.qq.native_gateway("/api/native-mentions/send", body)
                target = result.get("target")
                valid = (result.get("status") == "confirmed" and
                         isinstance(result.get("message_id"), str) and bool(result["message_id"].strip()) and
                         isinstance(target, dict) and target.get("type") == "group" and
                         str(target.get("id")) == body["group_id"])
                if not valid and result.get("status") != "rejected":
                    result = {"status": "unknown", "reason": "unconfirmed_or_wrong_target_ack"}
                state = "delivered" if valid else "failed" if result.get("status") == "rejected" else "ambiguous"
                if valid:
                    result = {**result, "delivered_message": visible_parts(body["parts"]),
                              "delivery": req.delivery, "already_delivered": True}
                self.store.finish_delivery(key, state, result)
                if req.delivery == "result":
                    self.store.finish_native_final(req.task_id, key, state, {
                        **result, "status": "delivered" if valid else result["status"]})
                if valid:
                    try:
                        return self._complete(task, body, result)
                    except Exception:
                        return {**result, "completion": "pending", "already_delivered": True}
                return result
            except BaseException as exc:
                saved = self.store.claim_native_operation(task_id=req.task_id, output_id=req.output_id, request=body)
                if saved.action == "delivered":
                    if isinstance(exc, asyncio.CancelledError):
                        raise
                    return {**saved.response, "completion": "pending", "already_delivered": True}
                result = {"status": "unknown", "reason": "transport_or_recording_uncertain"}
                self.store.finish_delivery(key, "ambiguous", result)
                if req.delivery == "result":
                    self.store.finish_native_final(req.task_id, key, "ambiguous", result)
                if isinstance(exc, asyncio.CancelledError):
                    raise
                return result
            finally:
                # Failed/unknown effects leave ordinary error reporting possible.
                # A confirmed legacy result has been marked by _complete.
                if reserved and self.release_delivery:
                    self.release_delivery(task)


def register_native_routes(app, service):
    @app.post("/internal/mcp/native-mentions/search")
    async def search_group_members(req: MemberSearchRequest, bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group")):
        try:
            return await service.search(req, bound_group)
        except ValueError as exc:
            return JSONResponse(status_code=403, content={"status": str(exc)})
        except Exception:
            return JSONResponse(status_code=502, content={"status": "member_query_unknown"})

    @app.post("/internal/mcp/native-mentions/send")
    async def send_native_message(req: NativeMessageRequest, bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group")):
        try:
            return await service.send(req, bound_group)
        except ValueError as exc:
            return JSONResponse(status_code=403, content={"status": str(exc)})
