from __future__ import annotations

import asyncio
import base64
from collections.abc import Callable
from collections import deque
import json
import mimetypes
from pathlib import Path
import secrets
from weakref import WeakValueDictionary
from typing import Any

import httpx

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore
from azimuthd.surfaces.qq.gateway.protocol.status_notifications import notify_task_status
from azimuthd.surfaces.qq.gateway.protocol.c2c import ControllerMessageRejected, ControllerMessageUnknown


class QQClientError(RuntimeError):
    def __init__(self, message: str, *, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.details = details or {}


def delivery_error_report(message: str, outcome: str, verification: dict[str, Any], **identity: Any) -> dict[str, Any]:
    return {
        **identity, "delivery_outcome": outcome, "verification": verification,
        "original_message": message,
        "advice": ("使用 markdown-images 将原文渲染为图片后重新发送。"
                   if outcome == "failed" and message.strip() else
                   "媒体投递失败；请依据核验证据处理原媒体。" if outcome == "failed" else
                   "投递核验未完成；先核对送达状态，不要盲目重复发送。"),
    }



class QQDeliveryRejected(QQClientError):
    """The delivery endpoint rejected a request with a known outcome."""


class QQDeliveryUnknown(QQClientError):
    """A request may have reached QQ but no confirmed outcome is available."""


RECEIPT_REACTION_EMOJI_ID = 326
IMAGE_CHUNK_BYTES = 4608
GATEWAY_BODY_LIMIT_BYTES = 10240


def _image_mime_type(path: Path) -> str:
    from azimuthd.core.authority.grants.files import sniff_image_mime_path
    return sniff_image_mime_path(path, allow_missing=False)


def _audit_body(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: (
                f"<base64:{len(str(item))}>"
                if key == "chunk_data"
                or (key == "data" and value.get("type") == "image_base64")
                else _audit_body(item)
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_audit_body(item) for item in value]
    return value


class _RequestLimiter:
    def __init__(
        self,
        requests_per_minute: int | None,
        *,
        clock=None,
        sleeper=asyncio.sleep,
    ) -> None:
        self.limit = requests_per_minute
        self._starts: deque[float] = deque()
        self._lock = asyncio.Lock()
        self._clock = clock
        self._sleeper = sleeper

    async def acquire(self) -> None:
        if self.limit is None:
            return
        loop = asyncio.get_running_loop()
        while True:
            async with self._lock:
                now = self._clock() if self._clock is not None else loop.time()
                while self._starts and self._starts[0] <= now - 60:
                    self._starts.popleft()
                if len(self._starts) < self.limit:
                    self._starts.append(now)
                    return
                wait_for = max(0.01, 60 - (now - self._starts[0]))
            await self._sleeper(wait_for)


class QQClient:
    def __init__(
        self,
        base_url: str,
        store: BusinessStore,
        *,
        client: httpx.AsyncClient | None = None,
        headers: dict[str, str] | None = None,
        requests_per_minute: int | None = None,
        stall_seconds: float = 600,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.store = store
        self.native_mention_group_ids: frozenset[str] = frozenset()
        self._native_final_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._owned_client = client is None
        self.client = client or httpx.AsyncClient(timeout=httpx.Timeout(30, connect=10))
        self._headers = dict(headers or {})
        self._limiter = _RequestLimiter(requests_per_minute)
        self._stall_seconds = float(stall_seconds)

    async def close(self) -> None:
        if self._owned_client:
            await self.client.aclose()

    async def _json(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        query: dict[str, Any] | None = None,
        timeout: float | None = None,
        success_audit: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
        audit_group_id: str | None = None,
        audit: bool = True,
    ) -> dict[str, Any]:
        # Durable background outboxes own their failure aggregate. They can opt
        # out of per-attempt transport projections without changing HTTP/ACKs.
        record_event = self.store.event if audit else (lambda *args, **kwargs: 0)
        request_record = {
            "method": method,
            "path": path,
            "body": _audit_body(body),
            "encoded_body_bytes": (
                len(json.dumps(body, separators=(",", ":")).encode("utf-8"))
                if body is not None
                else 0
            ),
            "query": query,
            "timeout_seconds": timeout,
        }
        request_event_id = record_event(
            "qq.http.request",
            request_record,
            group_id=audit_group_id,
        )
        try:
            request_kwargs: dict[str, Any] = {}
            if body is not None:
                request_kwargs["json"] = body
            if query is not None:
                request_kwargs["params"] = query
            if timeout is not None:
                request_kwargs["timeout"] = timeout
            await self._limiter.acquire()
            response = await self.client.request(
                method,
                f"{self.base_url}{path}",
                headers=self._headers or None,
                **request_kwargs,
            )
        except Exception as exc:
            record_event(
                "qq.http.error",
                {
                    **request_record,
                    "request_event_id": request_event_id,
                    "error_kind": type(exc).__name__,
                    "error": str(exc),
                },
                group_id=audit_group_id,
            )
            raise
        def detailed_response() -> dict[str, Any]:
            return {
                "method": method,
                "path": path,
                "request_event_id": request_event_id,
                "status_code": response.status_code,
                "headers": dict(response.headers),
                "body": response.text,
            }

        if success_audit is None:
            record_event(
                "qq.http.response",
                detailed_response(),
                group_id=audit_group_id,
            )
            try:
                response.raise_for_status()
                payload = response.json()
                if not isinstance(payload, dict):
                    raise QQClientError(f"{path} returned a non-object response")
            except Exception as exc:
                record_event(
                    "qq.http.error",
                    {
                        "method": method, "path": path,
                        "request_event_id": request_event_id,
                        "status_code": response.status_code,
                        "error_kind": type(exc).__name__,
                        "error": response.text or str(exc),
                    },
                    group_id=audit_group_id,
                )
                raise
            return payload
        try:
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise QQClientError(f"{path} returned a non-object response")
            summary = success_audit(payload)
            if not isinstance(summary, dict):
                raise TypeError("success audit classifier must return an object")
        except Exception as exc:
            record_event(
                "qq.http.error",
                {
                    "method": method, "path": path,
                    "request_event_id": request_event_id,
                    "status_code": response.status_code,
                    "error_kind": type(exc).__name__,
                    "error": response.text or str(exc),
                },
                group_id=audit_group_id,
            )
            raise
        record_event(
            "qq.http.response",
            {
                "method": method,
                "path": path,
                "request_event_id": request_event_id,
                "status_code": response.status_code,
                "content_type": response.headers.get("content-type", "")[:200],
                "body_policy": "semantic_summary",
                "body_bytes": len(response.content),
                "summary": summary,
            },
            group_id=audit_group_id,
        )
        return payload

    async def _json_retry(
        self,
        method: str,
        path: str,
        body: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        started = loop.time()
        delay = 2.0
        while True:
            try:
                return await self._json(method, path, body, timeout=timeout)
            except asyncio.CancelledError:
                raise
            except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                retryable = isinstance(exc, httpx.RequestError)
                retry_after: float | None = None
                if isinstance(exc, httpx.HTTPStatusError):
                    retryable = exc.response.status_code == 429 or exc.response.status_code >= 500
                    raw_retry = exc.response.headers.get("retry-after")
                    if raw_retry:
                        try:
                            retry_after = max(0.0, float(raw_retry))
                        except ValueError:
                            retry_after = None
                elapsed = loop.time() - started
                if not retryable or elapsed >= self._stall_seconds:
                    raise QQClientError(
                        f"gateway operation stalled at {path}: {type(exc).__name__}"
                    ) from exc
                sleep_for = retry_after if retry_after is not None else delay
                self.store.event(
                    "qq.http.retry",
                    {
                        "method": method,
                        "path": path,
                        "error_kind": type(exc).__name__,
                        "retry_seconds": sleep_for,
                        "elapsed_seconds": elapsed,
                    },
                )
                await asyncio.sleep(min(30.0, sleep_for))
                delay = min(30.0, delay * 2)

    async def send_canonical_group(
        self,
        group_id: str,
        message: str | list[dict[str, str]],
    ) -> dict[str, Any]:
        """Send once through qqbot's canonical receipt endpoint."""
        request = {
            "target": {"type": "group", "id": int(group_id)},
            "message": message,
        }
        self.store.event(
            "qq.canonical_outbound.request",
            _audit_body(request),
            group_id=str(group_id),
        )
        try:
            await self._limiter.acquire()
            response = await self.client.post(
                f"{self.base_url}/api/outbound/send",
                json=request,
                headers=self._headers or None,
                timeout=30,
            )
        except httpx.RequestError as exc:
            self.store.event(
                "qq.canonical_outbound.unknown",
                {"error_kind": type(exc).__name__},
                group_id=str(group_id),
            )
            raise ControllerMessageUnknown(
                "QQ delivery outcome is unknown",
                error_kind=type(exc).__name__,
            ) from exc
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        if isinstance(payload, dict) and payload.get("delivery_outcome") in {"failed", "unknown"}:
            original = message if isinstance(message, str) else "".join(
                part.get("text", "") for part in message if part.get("type") == "text")
            detail = delivery_error_report(original, payload["delivery_outcome"], payload.get("verification") or {})
            self.store.record_delivery_feedback_failure({**detail,
                "original_payload": message, "target_id": str(group_id),
                "output_id": "canonical:" + secrets.token_hex(12), "parent_task_id": ""})
            error_type = QQDeliveryRejected if payload["delivery_outcome"] == "failed" else QQDeliveryUnknown
            self.store.event("qq.delivery." + ("failed" if payload["delivery_outcome"] == "failed" else "ambiguous"), detail, group_id=str(group_id))
            raise error_type(json.dumps(detail, ensure_ascii=False), details=detail)
        if (
            response.is_success
            and isinstance(payload, dict)
            and payload.get("status") == "ok"
            and payload.get("outcome") == "confirmed"
            and str(payload.get("message_id") or "").strip()
        ):
            self.store.event(
                "qq.canonical_outbound.confirmed",
                {"message_id": str(payload["message_id"])},
                group_id=str(group_id),
            )
            return payload
        outcome = payload.get("outcome") if isinstance(payload, dict) else None
        error_kind = payload.get("error_kind") if isinstance(payload, dict) else None
        detail = payload.get("detail") if isinstance(payload, dict) else None
        error_type = (
            ControllerMessageRejected
            if outcome == "rejected" or 400 <= response.status_code < 500
            else ControllerMessageUnknown
        )
        self.store.event(
            f"qq.canonical_outbound.{error_type.outcome}",
            {
                "status_code": response.status_code,
                "error_kind": str(error_kind or f"HTTP{response.status_code}"),
            },
            group_id=str(group_id),
        )
        raise error_type(
            str(detail or "QQ delivery was not confirmed"),
            error_kind=str(error_kind or f"HTTP{response.status_code}"),
        )

    async def controller_echo(self, group_id: str, message: str) -> str:
        result = await self.send_canonical_group(group_id, message)
        return str(result["message_id"])

    async def _binary(
        self,
        method: str,
        path: str,
        body: dict[str, Any],
        *,
        timeout: float = 60,
    ) -> tuple[bytes, str]:
        """Fetch a binary bridge result without placing its body in audit JSON."""
        request_record = {
            "method": method,
            "path": path,
            "body": _audit_body(body),
            "timeout_seconds": timeout,
            "response_body_policy": "binary_redacted",
        }
        self.store.event("qq.http.request", request_record)
        try:
            await self._limiter.acquire()
            response = await self.client.request(
                method,
                f"{self.base_url}{path}",
                headers=self._headers or None,
                json=body,
                timeout=timeout,
            )
            response.raise_for_status()
        except Exception as exc:
            self.store.event(
                "qq.http.error",
                {**request_record, "error_kind": type(exc).__name__, "error": str(exc)},
            )
            raise
        self.store.event(
            "qq.http.response",
            {
                "method": method,
                "path": path,
                "status_code": response.status_code,
                "headers": {
                    key: value
                    for key, value in response.headers.items()
                    if key.lower() not in {"set-cookie", "authorization"}
                },
                "body": "<binary-redacted>",
                "bytes": len(response.content),
            },
        )
        media_type = response.headers.get("content-type", "application/octet-stream")
        return response.content, media_type.split(";", 1)[0].strip().lower()

    async def reliable_subscribe(self, consumer_id: str, group_id: str, channel: str,
                                 *, modes=None, actors=None, admin_ids=None) -> dict[str, Any]:
        result = await self._json("POST", "/api/reliable/subscribe", {
            "consumer_id": consumer_id, "chat_id": group_id, "channel": channel,
            "modes": list(modes or ["all"]), "actors": list(actors or []),
            "admin_ids": list(admin_ids or []),
        })
        if result.get("status") != "ok" or result.get("consumer_id") != consumer_id:
            raise QQClientError(f"reliable subscribe failed: {result!r}")
        return result

    async def reliable_poll(self, consumer_id: str, timeout: int) -> dict[str, Any]:
        result = await self._json("POST", "/api/reliable/poll",
                                 {"consumer_id": consumer_id, "timeout": timeout},
                                 timeout=max(30.0, float(timeout) + 15.0))
        if result.get("consumer_id") != consumer_id or result.get("status") not in {"event", "timeout"}:
            raise QQClientError(f"invalid reliable poll: {result!r}")
        if result["status"] == "event" and (
            not isinstance(result.get("message"), dict)
            or type(result.get("position")) is not int or result["position"] <= 0
        ):
            raise QQClientError("invalid reliable event")
        return result

    async def reliable_ack(self, consumer_id: str, position: int, message_id: str) -> dict[str, Any]:
        result = await self._json("POST", "/api/reliable/ack", {
            "consumer_id": consumer_id, "position": position, "message_id": message_id,
        })
        if (result.get("status") != "acknowledged" or result.get("consumer_id") != consumer_id
                or result.get("acknowledged_position") != position):
            raise QQClientError(f"reliable ack not confirmed: {result!r}")
        return result

    async def reliable_checkpoint(self, consumer_ids: list[str], expected_positions=None) -> dict[str, Any]:
        body = {"consumer_ids": consumer_ids}
        if expected_positions is not None:
            body["expected_positions"] = expected_positions
        result = await self._json("POST", "/api/reliable/checkpoint", body)
        if result.get("status") != "ok" or set(result.get("positions", {})) != set(consumer_ids):
            raise QQClientError(f"invalid reliable checkpoint: {result!r}")
        return result

    async def subscribe(
        self,
        group_id: str,
        channel: str,
        *,
        modes: list[str] | tuple[str, ...] | None = None,
        actors: list[str] | tuple[str, ...] | None = None,
    ) -> str:
        body: dict[str, Any] = {
            "channel": channel,
            "chat_id": group_id,
            "modes": list(modes or ["all"]),
        }
        if actors:
            body["actors"] = [str(actor) for actor in actors]
        result = await self._json(
            "POST",
            "/api/subscribe",
            body,
        )
        subscription_id = str(result.get("subscription_id") or "")
        if result.get("status") != "subscribed" or not subscription_id:
            raise QQClientError(f"subscribe failed: {result!r}")
        return subscription_id

    async def unsubscribe(self, subscription_id: str) -> bool:
        result = await self._json(
            "POST",
            "/api/unsubscribe",
            {"subscription_id": subscription_id},
        )
        status = str(result.get("status") or "")
        if status not in {"released", "not_found"}:
            raise QQClientError(f"unsubscribe failed: {result!r}")
        return status == "released"

    async def poll(self, subscription_id: str, timeout: int) -> tuple[str, list[dict[str, Any]]]:
        result = await self._json(
            "POST",
            "/api/subscription/poll",
            {"subscription_id": subscription_id, "timeout": timeout},
            timeout=max(30.0, float(timeout) + 15.0),
        )
        status = str(result.get("status") or "")
        messages = result.get("messages") or []
        if not isinstance(messages, list):
            raise QQClientError("poll messages must be a list")
        return status, [message for message in messages if isinstance(message, dict)]

    async def ack(self, subscription_id: str, message_id: str) -> None:
        try:
            await self._json(
                "POST",
                "/api/subscription/ack",
                {"subscription_id": subscription_id, "message_id": message_id},
            )
        except Exception as exc:
            self.store.event(
                "qq.ack_failed",
                {"subscription_id": subscription_id, "message_id": message_id, "error": repr(exc)},
            )

    async def controller_register(
        self,
        *,
        group_id: str,
        controller_id: str,
        instance_id: str,
        channel: str,
    ) -> dict[str, str]:
        result = await self._json(
            "POST",
            "/api/controller-presence/register",
            {
                "group_id": group_id,
                "controller_id": controller_id,
                "instance_id": instance_id,
                "channel": channel,
            },
            timeout=10,
        )
        subscription_id = str(result.get("subscription_id") or "")
        generation = str(result.get("generation") or "")
        if (
            result.get("status") != "registered"
            or not subscription_id
            or not generation
        ):
            raise QQClientError(f"controller register failed: {result!r}")
        return {
            "group_id": group_id,
            "controller_id": controller_id,
            "instance_id": instance_id,
            "generation": generation,
            "subscription_id": subscription_id,
        }

    async def _controller_presence_post(
        self,
        action: str,
        identity: dict[str, str],
        *,
        ok_status: str,
        false_status: str,
        timeout: int,
        **extra: str,
    ) -> bool:
        payload = {
            **{
                key: identity[key]
                for key in ("group_id", "controller_id", "instance_id", "generation")
            },
            **extra,
        }
        result = await self._json(
            "POST",
            f"/api/controller-presence/{action}",
            payload,
            timeout=timeout,
        )
        status = str(result.get("status") or "")
        if status == ok_status:
            return True
        if status == false_status:
            return False
        raise QQClientError(f"controller {action} failed: {result!r}")

    async def controller_heartbeat(self, identity: dict[str, str]) -> bool:
        return await self._controller_presence_post(
            "heartbeat", identity, ok_status="ok", false_status="lost", timeout=5
        )

    async def controller_claim(
        self,
        identity: dict[str, str],
        dispatch_id: str,
    ) -> bool:
        return await self._controller_presence_post(
            "claim",
            identity,
            ok_status="claimed",
            false_status="rejected",
            timeout=8,
            dispatch_id=dispatch_id,
        )

    async def controller_accept(
        self,
        identity: dict[str, str],
        dispatch_id: str,
        task_id: str,
    ) -> bool:
        return await self._controller_presence_post(
            "accept",
            identity,
            ok_status="accepted",
            false_status="rejected",
            timeout=8,
            dispatch_id=dispatch_id,
            task_id=task_id,
        )

    async def controller_terminal(
        self,
        *,
        group_id: str,
        controller_id: str,
        task_id: str,
        status: str,
        source_message_id: str,
        sender_id: str,
    ) -> bool:
        try:
            result = await self._json(
                "POST",
                "/api/controller-presence/terminal",
                {
                    "group_id": group_id,
                    "controller_id": controller_id,
                    "task_id": task_id,
                    "status": status,
                    "source_message_id": source_message_id,
                    "sender_id": sender_id,
                },
                timeout=8,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.store.event(
                "qq.controller_terminal_failed",
                {
                    "task_id": task_id,
                    "status": status,
                    "error_kind": type(exc).__name__,
                    "error": str(exc),
                },
                task_id=task_id,
                group_id=group_id,
            )
            return False
        return str(result.get("status") or "") == "recorded"

    async def controller_unregister(self, identity: dict[str, str]) -> bool:
        try:
            result = await self._json(
                "POST",
                "/api/controller-presence/unregister",
                {key: identity[key] for key in (
                    "group_id", "controller_id", "instance_id", "generation"
                )},
                timeout=8,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.store.event(
                "qq.controller_unregister_failed",
                {"error_kind": type(exc).__name__, "error": str(exc)},
                group_id=identity.get("group_id"),
            )
            return False
        return str(result.get("status") or "") in {"released", "not_found"}

    def native_final_lock(self, task_id: str) -> asyncio.Lock:
        return self._native_final_locks.setdefault(task_id, asyncio.Lock())

    async def native_gateway(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        # Gateway owns member validation, canonical encoding and classified ack.
        await self._limiter.acquire()
        response = await self.client.post(
            f"{self.base_url}{path}", json=body, headers=self._headers or None,
            timeout=45.0,
        )
        payload = response.json()
        if not isinstance(payload, dict):
            raise QQDeliveryUnknown("invalid native gateway response")
        if not response.is_success and payload.get("status") not in {"rejected", "unknown"}:
            raise QQDeliveryUnknown("unclassified native gateway response")
        return payload

    async def resolve_attachment(
        self,
        task: dict[str, Any],
        reference: dict[str, Any],
        *,
        source_group_id: str | None = None,
        source_message_id: str | None = None,
        history_media: bool = False,
    ) -> str:
        result = await self._json_retry(
            "POST",
            "/api/controller-bridge/attachments/resolve",
            {
                "task_id": str(task["task_id"]),
                "group_id": int(source_group_id or task["group_id"]),
                "source_message_id": int(
                    source_message_id or task["source_message_id"]
                ),
                "attachment_index": int(reference["index"]),
                "kind": str(reference["kind"]),
                "include_images": bool(history_media),
                "file_id": reference.get("file_id"),
                "busid": reference.get("busid"),
                "url": reference.get("url"),
            },
        )
        url = str(result.get("url") or "")
        if result.get("status") != "ok" or not url.startswith(("http://", "https://")):
            raise QQClientError("qqbot did not resolve an attachment URL")
        return url

    async def controller_context(
        self,
        *,
        group_id: str,
        current_message_id: str,
        before: int = 10,
    ) -> dict[str, Any]:
        result = await self._json(
            "GET",
            "/api/controller-bridge/context",
            query={
                "group_id": int(group_id),
                "current_message_id": int(current_message_id),
                "before": min(10, max(0, int(before))),
            },
            timeout=30,
        )
        if result.get("schema") != "qq-controller-context.v1":
            raise QQClientError("qqbot returned an invalid Controller context schema")
        if str(result.get("group_id") or "") != str(group_id):
            raise QQClientError("qqbot returned Controller context for the wrong group")
        if str(result.get("current_message_id") or "") != str(current_message_id):
            raise QQClientError("qqbot returned Controller context for the wrong current message")
        if result.get("context_status") not in {"complete", "partial", "unavailable"}:
            raise QQClientError("qqbot returned an invalid Controller context status")
        return result

    async def download_voice(
        self,
        task: dict[str, Any],
        *,
        source_group_id: str,
        source_message_id: str,
        media_index: int,
    ) -> tuple[bytes, str]:
        return await self._binary(
            "POST",
            "/api/controller-bridge/voice",
            {
                "task_id": str(task["task_id"]),
                "group_id": int(source_group_id),
                "source_message_id": int(source_message_id),
                "media_index": int(media_index),
            },
            timeout=60,
        )

    async def message_by_id(
        self, group_id: str, message_id: str
    ) -> dict[str, Any] | None:
        result = await self._json(
            "GET",
            "/api/messages/get",
            query={"chat_id": group_id, "message_id": message_id},
            timeout=30,
        )
        status = str(result.get("status") or "")
        if status == "not_found":
            return None
        message = result.get("message")
        if status != "ok" or not isinstance(message, dict):
            raise QQClientError("/api/messages/get returned an invalid response")
        if str(message.get("chat_id") or "") != str(group_id):
            raise QQClientError("/api/messages/get returned the wrong group")
        if str(message.get("message_id") or "") != str(message_id):
            raise QQClientError("/api/messages/get returned the wrong message")
        return message

    async def assistant_trace_output(
        self,
        task: dict[str, Any],
        *,
        output_id: str,
        image_path: Path,
    ) -> dict[str, Any]:
        resolved = image_path.resolve(strict=True)
        mime_type = _image_mime_type(resolved)
        if not mime_type:
            raise QQDeliveryRejected("tool trace output is not a supported image")
        message = [
            {
                "type": "image_base64",
                "data": base64.b64encode(resolved.read_bytes()).decode("ascii"),
            }
        ]
        try:
            receipt = await self.send_canonical_group(str(task["group_id"]), message)
        except ControllerMessageRejected as exc:
            raise QQDeliveryRejected(str(exc)) from exc
        except ControllerMessageUnknown as exc:
            raise QQDeliveryUnknown(str(exc)) from exc
        return {
            "status": "delivered",
            "message_id": str(receipt["message_id"]),
            "delivered_message": "",
            "output_id": output_id,
        }

    async def receipt_reaction(
        self,
        task: dict[str, Any],
        *,
        emoji_id: int = RECEIPT_REACTION_EMOJI_ID,
    ) -> dict[str, Any]:
        return await notify_task_status(self, task, emoji_id=emoji_id, set_reaction=True)

    async def send_status_face(self, task: dict[str, Any], *, emoji_id: int) -> dict[str, Any]:
        """Send one native face without a reply/mention; ambiguous sends are not retried."""
        result = await self._json(
            "POST",
            "/api/send_group",
            {
                "group_id": int(task["group_id"]),
                "message": [{"type": "qq_face", "id": str(emoji_id)}],
            },
            timeout=10,
        )
        if result.get("status") != "ok" or not result.get("message_id"):
            raise QQClientError(f"status face send unconfirmed: {result!r}")
        return result

    async def message_reaction(
        self,
        task: dict[str, Any],
        *,
        emoji_id: int,
        set_reaction: bool,
    ) -> dict[str, Any]:
        return await self.message_reaction_by_id(
            str(task["source_message_id"]),
            emoji_id=emoji_id,
            set_reaction=set_reaction,
        )

    async def message_reaction_by_id(
        self,
        message_id: str,
        *,
        emoji_id: int,
        set_reaction: bool,
    ) -> dict[str, Any]:
        result = await self._json(
            "POST",
            "/api/delivery/reaction",
            {
                "source_message_id": int(message_id),
                "emoji_id": int(emoji_id),
                "set_reaction": bool(set_reaction),
            },
        )
        if result.get("status") != "ok":
            raise QQClientError(f"message reaction failed: {result!r}")
        return result

    async def message_history(
        self,
        group_id: str,
        *,
        query: str = "",
        limit: int | None = 100,
        since: float | None = None,
        until: float | None = None,
    ) -> list[dict[str, Any]]:
        """Return QQ-visible rows through qqbot's deployed query surface."""
        search = query.strip()
        path = "/api/messages/query"
        page_cap = 500
        # The deployed qqbot does not expose /api/messages/search. Explicit
        # searches therefore read all pages and are filtered after real/legacy
        # merging in history.py.
        remaining = None if search or limit is None else max(1, int(limit))
        offset = 0
        messages: list[dict[str, Any]] = []

        def history_success_audit(payload: dict[str, Any]) -> dict[str, Any]:
            rows = payload.get("messages")
            if payload.get("status") != "ok" or not isinstance(rows, list):
                raise QQClientError(f"{path} returned an invalid history response")
            accepted = [row for row in rows if isinstance(row, dict)]
            message_ids = [
                str(value)[:128]
                for row in accepted
                if isinstance((value := row.get("message_id")), (str, int))
                and str(value)
            ]
            reported_count = payload.get("count")
            return {
                "status": "ok",
                "reported_count": (
                    reported_count if isinstance(reported_count, int) else None
                ),
                "returned_count": len(rows),
                "accepted_count": len(accepted),
                "first_message_id": message_ids[0] if message_ids else None,
                "last_message_id": message_ids[-1] if message_ids else None,
            }

        while remaining is None or remaining > 0:
            page_size = page_cap if remaining is None else min(page_cap, remaining)
            params: dict[str, Any] = {
                "chat_id": group_id,
                "limit": page_size,
                "offset": offset,
            }
            if since is not None:
                params["since"] = float(since)
            if until is not None:
                # qqbot's query surface treats this bound as inclusive. The
                # merge layer applies the public end-exclusive contract.
                params["until"] = float(until)
            payload = await self._json(
                "GET",
                path,
                query=params,
                timeout=30,
                success_audit=history_success_audit,
                audit_group_id=group_id,
            )
            rows = payload.get("messages")
            if payload.get("status") != "ok" or not isinstance(rows, list):
                raise QQClientError(f"{path} returned an invalid history response")
            page = [row for row in rows if isinstance(row, dict)]
            messages.extend(page)
            if remaining is not None:
                remaining -= len(page)
            if len(page) < page_size:
                break
            offset += len(page)
        return messages

    async def resilient_poll(
        self,
        *,
        group_id: str,
        channel: str,
        timeout: int,
        modes: list[str] | tuple[str, ...] | None = None,
        actors: list[str] | tuple[str, ...] | None = None,
        on_subscription_state=None,
    ):
        """Yield `(subscription_id, message)` and recreate ephemeral subscriptions."""
        subscription_id: str | None = None
        delay = 1.0

        async def release_current(reason: str) -> bool:
            nonlocal subscription_id
            if subscription_id is None:
                return True
            released_id = subscription_id
            release_task = asyncio.create_task(self.unsubscribe(released_id))
            cancelled = False
            while True:
                try:
                    released = await asyncio.shield(release_task)
                    break
                except asyncio.CancelledError:
                    cancelled = True
                    if not release_task.done():
                        continue
                    try:
                        released = release_task.result()
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        self.store.event(
                            "qq.subscription.release_failed",
                            {
                                "subscription_id": released_id,
                                "reason": reason,
                                "error_kind": type(exc).__name__,
                                "error": str(exc),
                                "recreation_blocked": True,
                            },
                            group_id=group_id,
                        )
                        raise asyncio.CancelledError from None
                    break
                except Exception as exc:
                    self.store.event(
                        "qq.subscription.release_failed",
                        {
                            "subscription_id": released_id,
                            "reason": reason,
                            "error_kind": type(exc).__name__,
                            "error": str(exc),
                            "recreation_blocked": True,
                        },
                        group_id=group_id,
                    )
                    return False
            self.store.event(
                "qq.subscription.released",
                {
                    "subscription_id": released_id,
                    "reason": reason,
                    "released": released,
                    "completed_after_cancellation": cancelled,
                },
                group_id=group_id,
            )
            subscription_id = None
            if cancelled:
                raise asyncio.CancelledError
            return True

        try:
            while True:
                try:
                    if subscription_id is None:
                        subscription_id = await self.subscribe(
                            group_id,
                            channel,
                            modes=modes,
                            actors=actors,
                        )
                        if on_subscription_state is not None:
                            on_subscription_state(subscription_id)
                        self.store.event(
                            "qq.subscription.created",
                            {
                                "subscription_id": subscription_id,
                                "channel": channel,
                                "modes": list(modes or ["all"]),
                                "actors": [str(actor) for actor in (actors or [])],
                            },
                            group_id=group_id,
                        )
                    status, messages = await self.poll(subscription_id, timeout)
                    if status == "not_found":
                        if on_subscription_state is not None:
                            on_subscription_state(None)
                        self.store.event(
                            "qq.subscription.lost",
                            {"subscription_id": subscription_id},
                            group_id=group_id,
                        )
                        subscription_id = None
                        continue
                    if status not in {"timeout", "event"}:
                        raise QQClientError(f"unexpected poll status {status!r}")
                    delay = 1.0
                    for message in messages:
                        yield subscription_id, message
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if on_subscription_state is not None:
                        on_subscription_state(None)
                    self.store.event(
                        "qq.subscription.error",
                        {"error_kind": type(exc).__name__, "error": str(exc), "retry_seconds": delay},
                        group_id=group_id,
                    )
                    released = await release_current("poll_error")
                    if not released:
                        self.store.event(
                            "qq.subscription.recreation_blocked",
                            {"subscription_id": subscription_id, "reason": "release_failed"},
                            group_id=group_id,
                        )
                    await asyncio.sleep(delay)
                    delay = min(30.0, delay * 2)
        finally:
            for attempt in range(3):
                if await release_current("poller_stopped"):
                    break
                if attempt < 2:
                    await asyncio.sleep(0.25 * (2**attempt))
