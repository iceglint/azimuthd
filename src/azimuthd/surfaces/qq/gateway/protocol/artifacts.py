from __future__ import annotations

import asyncio
import base64
from pathlib import Path
import re
import secrets
from typing import Any

import httpx

from azimuthd.surfaces.qq.product.configs import ControllerConfig, GroupBinding
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore


class ArtifactError(RuntimeError):
    pass


class ArtifactNotAllowed(ArtifactError):
    pass


class ArtifactTransferLimit(ArtifactError):
    pass


class ArtifactDeliveryError(ArtifactError):
    pass


STREAM_CHUNK_BYTES = 64 * 1024
STREAM_RETENTION_MS = 10 * 60 * 1000


def _display_name(value: str, fallback: str) -> str:
    name = str(value or fallback).replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(char for char in name if ord(char) >= 32 and char != "\x7f").strip()
    name = re.sub(r"\s+", " ", name)
    if not name or name in {".", ".."}:
        name = fallback
    return name[:180]


class ArtifactService:
    def __init__(
        self,
        config: ControllerConfig,
        store: BusinessStore,
        *,
        client_factory=httpx.AsyncClient,
    ) -> None:
        self.config = config
        self.store = store
        self.client_factory = client_factory
        self._upload_lock = asyncio.Lock()

    def _binding(self, task: dict[str, Any]) -> GroupBinding:
        binding = self.config.bindings.get(str(task.get("group_id") or ""))
        if binding is None or not binding.is_public:
            raise ArtifactNotAllowed("artifact return is available only to a public task")
        return binding

    @staticmethod
    def _source_file(binding: GroupBinding, relative_path: str) -> tuple[Path, str]:
        raw = Path(str(relative_path or ""))
        if not str(relative_path or "").strip() or raw.is_absolute():
            raise ArtifactNotAllowed("artifact path must be relative to the public workspace")
        workspace = binding.workspace.resolve()
        candidate = workspace / raw
        current = candidate
        while current != workspace:
            if current.is_symlink():
                raise ArtifactNotAllowed("artifact path must not contain symlinks")
            if workspace not in current.parents:
                break
            current = current.parent
        resolved = candidate.resolve()
        try:
            normalized = resolved.relative_to(workspace)
        except ValueError as exc:
            raise ArtifactNotAllowed("artifact resolves outside the public workspace") from exc
        if resolved.is_symlink() or not resolved.is_file():
            raise ArtifactNotAllowed("artifact must be an existing regular file")
        return resolved, normalized.as_posix()

    @staticmethod
    def _body(response: httpx.Response) -> dict[str, Any]:
        try:
            body = response.json()
        except ValueError as exc:
            raise ArtifactDeliveryError("NapCat returned a non-JSON response") from exc
        if not isinstance(body, dict):
            raise ArtifactDeliveryError("NapCat returned a malformed response")
        return body

    @staticmethod
    def _is_ok(response: httpx.Response, body: dict[str, Any]) -> bool:
        try:
            retcode = int(body.get("retcode") or 0)
        except (TypeError, ValueError):
            return False
        return bool(response.is_success and body.get("status") == "ok" and retcode == 0)

    @staticmethod
    def _int_equal(value: Any, expected: int) -> bool:
        try:
            return int(value) == expected
        except (TypeError, ValueError):
            return False

    async def _stream_resource(
        self,
        client: httpx.AsyncClient,
        source: Path,
        *,
        size: int,
        transport_name: str,
    ) -> str:
        if size == 0:
            return "base64://"

        stream_id = secrets.token_hex(16)
        total_chunks = (size + STREAM_CHUNK_BYTES - 1) // STREAM_CHUNK_BYTES
        with source.open("rb") as handle:
            for chunk_index in range(total_chunks):
                chunk = handle.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    raise ArtifactDeliveryError("artifact changed while streaming")
                from azimuthd.core.edge.ports.managed_transport import before_write
                before_write()
                response = await client.post(
                    f"{self.config.napcat_base_url}/upload_file_stream",
                    json={
                        "stream_id": stream_id,
                        "chunk_data": base64.b64encode(chunk).decode("ascii"),
                        "chunk_index": chunk_index,
                        "total_chunks": total_chunks,
                        "file_size": size,
                        "filename": transport_name,
                        "file_retention": STREAM_RETENTION_MS,
                    },
                )
                body = self._body(response)
                data = body.get("data")
                if not (
                    self._is_ok(response, body)
                    and isinstance(data, dict)
                    and data.get("status") == "chunk_received"
                    and str(data.get("stream_id") or "") == stream_id
                    and self._int_equal(data.get("received_chunks"), chunk_index + 1)
                    and self._int_equal(data.get("total_chunks"), total_chunks)
                ):
                    raise ArtifactDeliveryError("NapCat rejected an artifact stream chunk")

        if source.stat().st_size != size:
            raise ArtifactDeliveryError("artifact changed while streaming")
        from azimuthd.core.edge.ports.managed_transport import before_write
        before_write()
        response = await client.post(
            f"{self.config.napcat_base_url}/upload_file_stream",
            json={
                "stream_id": stream_id,
                "is_complete": True,
                "file_retention": STREAM_RETENTION_MS,
            },
        )
        body = self._body(response)
        data = body.get("data")
        if not (
            self._is_ok(response, body)
            and isinstance(data, dict)
            and data.get("status") == "file_complete"
            and str(data.get("stream_id") or "") == stream_id
            and self._int_equal(data.get("file_size"), size)
            and isinstance(data.get("file_path"), str)
            and data["file_path"].strip()
        ):
            raise ArtifactDeliveryError("NapCat returned an invalid completed artifact stream")
        return data["file_path"]

    async def upload(
        self,
        task: dict[str, Any],
        relative_path: str,
        display_name: str,
    ) -> dict[str, Any]:
        async with self._upload_lock:
            return await self._upload_locked(task, relative_path, display_name)

    async def _upload_locked(
        self,
        task: dict[str, Any],
        relative_path: str,
        display_name: str,
    ) -> dict[str, Any]:
        binding = self._binding(task)
        source, normalized = self._source_file(binding, relative_path)
        size = int(source.stat().st_size)
        name = _display_name(display_name, source.name)
        delivery_key = f"artifact:{task['task_id']}:{normalized}"
        request_record = {
            "group_id": int(str(task["group_id"])),
            "relative_path": normalized,
            "display_name": name,
            "bytes": size,
        }
        claim = self.store.claim_delivery(
            delivery_key=delivery_key,
            task_id=str(task["task_id"]),
            kind="artifact",
            request=request_record,
        )
        if claim.action != "send":
            return {
                "status": claim.action,
                "response": claim.response,
                "idempotent": True,
            }

        usage = self.store.task_transfer_usage(str(task["task_id"]))
        remaining = int(self.config.public_task_transfer_limit_bytes) - int(
            usage["total_bytes"]
        )
        if size > remaining:
            result = {
                "status": "task_transfer_limit",
                "limit_bytes": int(self.config.public_task_transfer_limit_bytes),
                "used_bytes": int(usage["total_bytes"]),
                "requested_bytes": size,
            }
            self.store.finish_delivery(delivery_key, "failed", result)
            raise ArtifactTransferLimit(
                "public task attachment/artifact transfer limit is 100 MiB"
            )

        temp_name = f"{task['task_id']}-{secrets.token_hex(8)}-{name}"
        self.store.event(
            "artifact.upload.request",
            request_record,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        async with self.client_factory(timeout=60) as client:
            try:
                resource = await self._stream_resource(
                    client,
                    source,
                    size=size,
                    transport_name=temp_name,
                )
            except httpx.RequestError as exc:
                result = {
                    "stage": "stream",
                    "error_kind": type(exc).__name__,
                    "error": str(exc),
                }
                self.store.finish_delivery(delivery_key, "failed", result)
                raise ArtifactDeliveryError(
                    "artifact stream failed before group delivery"
                ) from exc
            except ArtifactDeliveryError as exc:
                result = {
                    "stage": "stream",
                    "error_kind": type(exc).__name__,
                    "error": str(exc),
                }
                self.store.finish_delivery(delivery_key, "failed", result)
                raise

            payload = {
                "group_id": int(str(task["group_id"])),
                "file": resource,
                "name": name,
            }
            try:
                from azimuthd.core.edge.ports.managed_transport import before_write
                before_write()
                response = await client.post(
                    f"{self.config.napcat_base_url}/upload_group_file",
                    json=payload,
                )
            except httpx.RequestError as exc:
                result = {
                    "stage": "group_upload",
                    "error_kind": type(exc).__name__,
                    "error": str(exc),
                }
                self.store.finish_delivery(delivery_key, "ambiguous", result)
                raise ArtifactDeliveryError("group-file upload outcome is ambiguous") from exc
            try:
                body = response.json()
            except ValueError:
                body = {"body": response.text}
            result = {
                "stage": "group_upload",
                "status_code": response.status_code,
                "payload": body,
            }
            if not (
                isinstance(body, dict) and self._is_ok(response, body)
            ):
                self.store.finish_delivery(delivery_key, "failed", result)
                raise ArtifactDeliveryError("NapCat rejected the group-file upload")
            self.store.finish_delivery(delivery_key, "delivered", result)
            delivered = {
                "status": "delivered",
                "name": name,
                "bytes": size,
                "idempotent": False,
            }
            data = body.get("data")
            if isinstance(data, dict) and data.get("file_id") is not None:
                delivered["file_id"] = str(data["file_id"])
            self.store.event(
                "artifact.upload.completed",
                delivered,
                task_id=str(task["task_id"]),
                group_id=str(task["group_id"]),
                agent=str(task["agent"]),
            )
            return delivered
