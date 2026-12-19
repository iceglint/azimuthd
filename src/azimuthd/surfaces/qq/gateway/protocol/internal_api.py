from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Literal

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, model_validator

from azimuthd.surfaces.qq.product.operation_models import ExternalTaskRequest, OrdinaryTaskRequest, PROperationRequest
from azimuthd.surfaces.qq.gateway.protocol.attachments import AttachmentError, AttachmentNotFound, AttachmentService, AttachmentStorageFull, AttachmentTransferLimit, AttachmentUnavailable
from azimuthd.surfaces.qq.gateway.protocol.c2c import task_controller_actor
from azimuthd.surfaces.qq.gateway.protocol.client import QQClient
from azimuthd.surfaces.qq.gateway.protocol.history import load_history
from azimuthd.surfaces.qq.gateway.protocol.history_images import HistoryImageArchive
from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
from azimuthd.surfaces.qq.gateway.protocol.public_pdf import PublicPdfError, PublicPdfNotAllowed, PublicPdfService, PublicPdfTransferLimit, PublicPdfUnavailable
from azimuthd.surfaces.qq.gateway.protocol.social_replies import SocialReaction, reaction_emoji_id

if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.business_store import BusinessStore


VOICE_TRANSCRIPTION_ERROR_KINDS = frozenset(
    {
        "voice_audio_track_missing",
        "voice_connection_failed",
        "voice_dependencies_missing",
        "voice_login_unavailable",
        "voice_no_speech",
        "voice_session_ended",
        "voice_timeout",
        "voice_transcription_unavailable",
    }
)


class GroupFilesRequest(BaseModel):
    model_config = {"extra": "forbid"}
    task_id: str = Field(min_length=1)
    folder_id: str | None = Field(default=None, max_length=512)


class GroupFileDownloadRequest(GroupFilesRequest):
    file_id: str = Field(min_length=1, max_length=512)


class HistoryRequest(BaseModel):
    task_id: str = Field(min_length=1)
    group_id: str | None = None
    source: str = ""
    query: str = ""
    limit: int | None = Field(default=100, ge=1)
    since: float | None = Field(default=None, allow_inf_nan=False)
    until: float | None = Field(default=None, allow_inf_nan=False)
    sender_id: str = ""
    message_id: str = ""

    @model_validator(mode="after")
    def require_forward_time_window(self) -> "HistoryRequest":
        if (
            self.since is not None
            and self.until is not None
            and self.since >= self.until
        ):
            raise ValueError("since must be earlier than until")
        return self


class AttachmentDownloadRequest(BaseModel):
    task_id: str = Field(min_length=1)
    attachment_index: int = Field(ge=1)


class HistoryMediaDownloadRequest(BaseModel):
    task_id: str = Field(min_length=1)
    group_id: str | None = None
    source: str = ""
    message_id: str = Field(min_length=1)
    media_index: int = Field(default=1, ge=1)


class HistoryVoiceTranscribeRequest(HistoryMediaDownloadRequest):
    pass


class ReactionRequest(BaseModel):
    task_id: str = Field(min_length=1)
    reaction: SocialReaction | None = None
    emoji_id: int | None = Field(default=None, ge=1, le=2_147_483_647)
    message_id: str | None = None

    @model_validator(mode="after")
    def validate_reaction_selector(self) -> "ReactionRequest":
        if (self.reaction is None) == (self.emoji_id is None):
            raise ValueError("exactly one of reaction or emoji_id is required")
        return self


class PublicPdfDownloadRequest(BaseModel):
    task_id: str = Field(min_length=1)
    url: str = Field(min_length=1)


def create_internal_app(
    store: BusinessStore,
    qq: QQClient,
    *,
    bot_qq_id: str,
    attachments: AttachmentService | None = None,
    public_pdfs: PublicPdfService | None = None,
    history_images: HistoryImageArchive | None = None,
    public_group_ids: frozenset[str] = frozenset(),
    public_history_sources: dict[str, dict[str, str]] | None = None,
    public_workspaces: dict[str, Path] | None = None,
    social_reply_group_ids: frozenset[str] = frozenset(),
    controller_owned_group_ids: frozenset[str] = frozenset(),
    controller_owned_workspaces: dict[str, Path] | None = None,
    working_reaction_ids: dict[str, int] | None = None,
    completion_reaction_ids: dict[str, int] | None = None,
    is_native_task_active: Callable[[dict[str, Any]], bool] | None = None,
    is_delivery_owner: Callable[[dict[str, Any]], bool] | None = None,
    transcribe_history_voice: Callable[
        [dict[str, Any], str, str, int], Awaitable[dict[str, Any]]
    ] | None = None,
    mount_extension: Callable | None = None,
    authorized_task: Callable | None = None,
    **_unused: Any,
) -> FastAPI:
    app = FastAPI(title="QQ Agent Controller internal capability API")
    working_reactions = dict(working_reaction_ids or {})
    completion_reactions = dict(completion_reactions_or_empty := (completion_reaction_ids or {}))
    allowed_history_sources = {
        str(group_id): {
            str(alias).strip().casefold(): str(source_group_id)
            for alias, source_group_id in aliases.items()
        }
        for group_id, aliases in (public_history_sources or {}).items()
    }

    def bound_task(
        task_id: str,
        bound_group: str | None,
        *,
        public_only: bool = False,
    ) -> tuple[dict[str, Any] | None, JSONResponse | None]:
        task = authorized_task(task_id) if authorized_task else None
        if task is None:
            return None, JSONResponse(status_code=403, content={"status": "qq_task_grant_required"})
        if bound_group is not None:
            normalized = bound_group.strip()
            if (
                not normalized.isdigit()
                or int(normalized) <= 0
                or normalized != str(task["group_id"])
            ):
                return None, JSONResponse(
                    status_code=403,
                    content={"status": "bound_group_mismatch"},
                )
        if public_only and (
            bound_group is None or str(task["group_id"]) not in public_group_ids
        ):
            return None, JSONResponse(
                status_code=403,
                content={"status": "public_task_required"},
            )
        return task, None

    def history_media_target(
        task: dict[str, Any],
        *,
        bound_group: str | None,
        group_id: str | None,
        source: str,
        message_id: str,
    ) -> tuple[str, str, JSONResponse | None]:
        source_alias = source.strip().casefold()
        task_group = str(task["group_id"])
        catalog_group = str(bound_group or task_group)
        if source_alias and group_id is not None:
            return "", source_alias, JSONResponse(
                status_code=422,
                content={"status": "conflicting_history_source"},
            )
        if source_alias:
            target_group = allowed_history_sources.get(catalog_group, {}).get(
                source_alias, ""
            )
            if not target_group:
                return "", source_alias, JSONResponse(
                    status_code=403,
                    content={"status": "history_source_not_allowed"},
                )
        else:
            target_group = str(group_id or task_group).strip()
        if (
            not target_group.isdigit()
            or int(target_group) <= 0
            or not signed_message_id(message_id)
        ):
            return "", source_alias, JSONResponse(
                status_code=422,
                content={"status": "invalid_group_or_message_id"},
            )
        from azimuthd.surfaces.qq.product.task_grant import permits_history
        if not permits_history(task['_grant'], task_group, target_group, source_alias):
            return "", source_alias, JSONResponse(status_code=403, content={"status": "history_source_not_allowed"})
        return target_group, source_alias, None

    if mount_extension is not None:
        mount_extension(app, bound_task, read_task=store.get_task)

    @app.post("/internal/mcp/reaction")
    async def add_reaction(
        req: ReactionRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group"),
    ):
        task, rejected = bound_task(req.task_id, bound_group)
        if rejected is not None:
            return rejected
        assert task is not None
        group_id = str(task["group_id"])
        is_controller_actor = task_controller_actor(task) is not None
        if bound_group is None or group_id not in social_reply_group_ids:
            return JSONResponse(
                status_code=403,
                content={"status": "social_replies_not_enabled"},
            )
        if is_controller_actor:
            return JSONResponse(
                status_code=422,
                content={"status": "controller_output_part_not_supported"},
            )
        target_message_id = signed_message_id(
            req.message_id or task["source_message_id"]
        )
        if not target_message_id:
            return JSONResponse(
                status_code=422,
                content={"status": "invalid_message_id"},
            )
        request_record = {
            "task_id": req.task_id,
            "reaction": req.reaction,
            "emoji_id": req.emoji_id,
            "message_id": target_message_id,
        }
        store.event(
            "mcp.reaction.request",
            request_record,
            task_id=req.task_id,
            group_id=group_id,
            agent=str(task["agent"]),
        )
        try:
            if target_message_id != str(task["source_message_id"]):
                target = await qq.message_by_id(group_id, target_message_id)
                if target is None:
                    result = {"status": "message_not_found"}
                    store.event(
                        "mcp.reaction.response",
                        result,
                        task_id=req.task_id,
                        group_id=group_id,
                        agent=str(task["agent"]),
                    )
                    return JSONResponse(status_code=404, content=result)
            emoji_id = (
                reaction_emoji_id(req.reaction)
                if req.reaction is not None
                else int(req.emoji_id)
            )
            lifecycle_reaction_ids = {
                476,
                *working_reactions.values(),
                *completion_reactions.values(),
            }
            if req.emoji_id is not None and emoji_id in lifecycle_reaction_ids:
                result = {"status": "lifecycle_reaction_not_allowed"}
                store.event(
                    "mcp.reaction.response",
                    result,
                    task_id=req.task_id,
                    group_id=group_id,
                    agent=str(task["agent"]),
                )
                return JSONResponse(status_code=403, content=result)
            gateway_action = await qq.message_reaction_by_id(
                target_message_id,
                emoji_id=emoji_id,
                set_reaction=True,
            )
            result = {
                "status": "ok",
                "reaction": req.reaction,
                "emoji_id": emoji_id,
                "message_id": target_message_id,
                "gateway_action": gateway_action,
            }
            status_code = 200
        except Exception as exc:
            result = {
                "status": "error",
                "error_kind": type(exc).__name__,
            }
            status_code = 502
        store.event(
            "mcp.reaction.response",
            result,
            task_id=req.task_id,
            group_id=group_id,
            agent=str(task["agent"]),
        )
        if status_code != 200:
            return JSONResponse(status_code=status_code, content=result)
        return result

    @app.post("/internal/mcp/history")
    async def query_history(
        req: HistoryRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group"),
    ):
        task, rejected = bound_task(req.task_id, bound_group)
        if rejected is not None:
            store.event(
                "mcp.history.rejected",
                {"reason": "unknown_task", **req.model_dump()},
            )
            return rejected
        assert task is not None
        source_alias = req.source.strip().casefold()
        task_group = str(task["group_id"])
        catalog_group = str(bound_group or task_group)
        if source_alias and req.group_id is not None:
            return JSONResponse(
                status_code=422,
                content={"status": "conflicting_history_source"},
            )
        if source_alias:
            target_group = allowed_history_sources.get(catalog_group, {}).get(source_alias, "")
            if not target_group:
                return JSONResponse(
                    status_code=403,
                    content={"status": "history_source_not_allowed"},
                )
        else:
            target_group = str(req.group_id or task_group).strip()
        if not target_group.isdigit() or int(target_group) <= 0:
            return JSONResponse(status_code=422, content={"status": "invalid_group_id"})
        from azimuthd.surfaces.qq.product.task_grant import permits_history
        if not permits_history(task['_grant'], task_group, target_group, source_alias):
            return JSONResponse(status_code=403, content={"status": "history_source_not_allowed"})
        request_record = {
            "task_id": req.task_id,
            "group_id": target_group,
            "source": source_alias,
            "query": req.query,
            "limit": req.limit,
            "since": req.since,
            "until": req.until,
            "sender_id": req.sender_id,
            "message_id": req.message_id,
        }
        store.event(
            "mcp.history.request",
            request_record,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        try:
            messages = await load_history(
                qq,
                store,
                bot_qq_id=bot_qq_id,
                group_id=target_group,
                query=req.query,
                limit=req.limit,
                since=req.since,
                until=req.until,
                sender_id=req.sender_id,
                message_id=req.message_id,
            )
            if history_images is not None and str(task.get("agent") or "") != "codex":
                messages = history_images.enrich_messages(target_group, messages)
        except Exception as exc:
            result = {
                "status": "error",
                "group_id": target_group,
                "error_kind": type(exc).__name__,
                "error": str(exc),
            }
            store.event(
                "mcp.history.response",
                result,
                task_id=str(task["task_id"]),
                group_id=str(task["group_id"]),
                agent=str(task["agent"]),
            )
            return JSONResponse(status_code=502, content=result)
        result = {
            "status": "ok",
            "group_id": target_group,
            "source": source_alias,
            "count": len(messages),
            "messages": messages,
        }
        store.event(
            "mcp.history.response",
            result,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        return result

    @app.post("/internal/mcp/attachments/download")
    async def download_attachment(
        req: AttachmentDownloadRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group"),
    ):
        task, rejected = bound_task(req.task_id, bound_group)
        if rejected is not None:
            store.event(
                "mcp.attachment.rejected",
                {"reason": "unknown_task", **req.model_dump()},
            )
            return rejected
        assert task is not None
        if attachments is None:
            return JSONResponse(
                status_code=503, content={"status": "attachment_service_unavailable"}
            )
        request_record = {
            "task_id": req.task_id,
            "attachment_index": req.attachment_index,
        }
        store.event(
            "mcp.attachment.request",
            request_record,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        try:
            result = await attachments.download(task, req.attachment_index)
        except AttachmentNotFound as exc:
            status_code = 404
            result = {"status": "not_found", "error": str(exc)}
        except AttachmentStorageFull as exc:
            status_code = 507
            result = {"status": "insufficient_storage", "error": str(exc)}
        except AttachmentTransferLimit as exc:
            status_code = 413
            result = {"status": "task_transfer_limit", "error": str(exc)}
        except AttachmentUnavailable as exc:
            status_code = 502
            result = {"status": "source_unavailable", "error": str(exc)}
        except AttachmentError as exc:
            status_code = 500
            result = {"status": "error", "error_kind": type(exc).__name__, "error": str(exc)}
        except Exception as exc:
            status_code = 502
            result = {"status": "error", "error_kind": type(exc).__name__, "error": str(exc)}
        else:
            status_code = 200
        store.event(
            "mcp.attachment.response",
            result,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        if status_code != 200:
            return JSONResponse(status_code=status_code, content=result)
        return result

    async def group_file_operation(req, bound_group, download=False):
        task, rejected = bound_task(req.task_id, bound_group)
        if rejected is not None:
            return rejected
        if attachments is None:
            return JSONResponse(status_code=503, content={"status": "attachment_service_unavailable"})
        try:
            if download:
                result = await attachments.download_group_file(task, req.file_id, req.folder_id)
            else:
                result = await attachments.list_group_files(task, req.folder_id)
        except AttachmentNotFound:
            return JSONResponse(status_code=404, content={"status": "file_not_found"})
        except AttachmentTransferLimit:
            return JSONResponse(status_code=413, content={"status": "task_transfer_limit"})
        except AttachmentStorageFull:
            return JSONResponse(status_code=507, content={"status": "insufficient_storage"})
        except Exception as exc:
            return JSONResponse(status_code=502, content={"status": "group_file_operation_failed", "error_kind": type(exc).__name__})
        store.event("mcp.group_file.download" if download else "mcp.group_file.list",
            {"folder_id": req.folder_id, "file_id": getattr(req, "file_id", None), "status": result["status"]},
            task_id=str(task["task_id"]), group_id=str(task["group_id"]), agent=str(task["agent"]))
        return result

    @app.post("/internal/mcp/group-files/list")
    async def list_group_files(req: GroupFilesRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group")):
        return await group_file_operation(req, bound_group)

    @app.post("/internal/mcp/group-files/download")
    async def download_group_file(req: GroupFileDownloadRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group")):
        return await group_file_operation(req, bound_group, download=True)

    @app.post("/internal/mcp/history-media/download")
    async def download_history_media(
        req: HistoryMediaDownloadRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group"),
    ):
        task, rejected = bound_task(req.task_id, bound_group)
        if rejected is not None:
            store.event(
                "mcp.history_media.rejected",
                {"reason": "unknown_task", **req.model_dump()},
            )
            return rejected
        assert task is not None
        message_id = signed_message_id(req.message_id)
        target_group, source_alias, rejected = history_media_target(
            task,
            bound_group=bound_group,
            group_id=req.group_id,
            source=req.source,
            message_id=message_id,
        )
        if rejected is not None:
            return rejected
        if attachments is None:
            return JSONResponse(
                status_code=503, content={"status": "attachment_service_unavailable"}
            )
        request_record = {
            "task_id": req.task_id,
            "source_group_id": target_group,
            "source": source_alias,
            "source_message_id": message_id,
            "media_index": req.media_index,
        }
        store.event(
            "mcp.history_media.request",
            request_record,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        try:
            result = await attachments.download_history(
                task,
                source_group_id=target_group,
                source_message_id=message_id,
                media_index=req.media_index,
            )
        except AttachmentNotFound as exc:
            status_code = 404
            result = {"status": "not_found", "error": str(exc)}
        except AttachmentStorageFull as exc:
            status_code = 507
            result = {"status": "insufficient_storage", "error": str(exc)}
        except AttachmentTransferLimit as exc:
            status_code = 413
            result = {"status": "task_transfer_limit", "error": str(exc)}
        except AttachmentUnavailable as exc:
            status_code = 502
            result = {"status": "source_unavailable", "error": str(exc)}
        except AttachmentError as exc:
            status_code = 500
            result = {
                "status": "error",
                "error_kind": type(exc).__name__,
                "error": str(exc),
            }
        except Exception as exc:
            status_code = 502
            result = {
                "status": "error",
                "error_kind": type(exc).__name__,
                "error": str(exc),
            }
        else:
            status_code = 200
            result = {
                **result,
                "source": source_alias,
                "source_group_id": target_group,
            }
        store.event(
            "mcp.history_media.response",
            result,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        if status_code != 200:
            return JSONResponse(status_code=status_code, content=result)
        return result

    @app.post("/internal/mcp/history-voice/transcribe")
    async def transcribe_history_voice_route(
        req: HistoryVoiceTranscribeRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group"),
    ):
        task, rejected = bound_task(req.task_id, bound_group)
        if rejected is not None:
            return rejected
        assert task is not None
        message_id = signed_message_id(req.message_id)
        target_group, source_alias, rejected = history_media_target(
            task,
            bound_group=bound_group,
            group_id=req.group_id,
            source=req.source,
            message_id=message_id,
        )
        if rejected is not None:
            return rejected
        if transcribe_history_voice is None:
            return JSONResponse(
                status_code=503,
                content={"status": "voice_transcription_unavailable"},
            )
        request_record = {
            "source_group_id": target_group,
            "source": source_alias,
            "source_message_id": message_id,
            "media_index": req.media_index,
        }
        store.event(
            "mcp.history_voice.request",
            request_record,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        try:
            result = await transcribe_history_voice(
                task, target_group, message_id, req.media_index
            )
            if task.get('agent') == 'agy' and result.get('status') == 'native_audio':
                response = {**result, 'source_group_id': target_group,
                            'source_message_id': message_id, 'media_index': req.media_index}
                store.event('mcp.history_voice.response', response,
                    task_id=str(task['task_id']), group_id=str(task['group_id']), agent='agy')
                return response
            text = str(result.get("text") or "").strip()
            if result.get("status") != "ok" or not text:
                raise RuntimeError("voice_no_speech")
            response = {
                "status": "ok",
                "source": "Codex实时语音",
                "text": text,
                "source_group_id": target_group,
                "source_message_id": message_id,
                "media_index": req.media_index,
                "idempotent": bool(result.get("idempotent")),
            }
            status_code = 200
        except AttachmentNotFound:
            status_code = 404
            response = {"status": "not_found"}
        except AttachmentStorageFull:
            status_code = 507
            response = {"status": "insufficient_storage"}
        except AttachmentTransferLimit:
            status_code = 413
            response = {"status": "task_transfer_limit"}
        except AttachmentUnavailable:
            status_code = 502
            response = {"status": "source_unavailable"}
        except Exception as exc:
            error_kind = str(exc)
            if error_kind not in VOICE_TRANSCRIPTION_ERROR_KINDS:
                error_kind = type(exc).__name__
            status_code = 502
            response = {
                "status": "transcription_unavailable",
                "error_kind": error_kind,
            }
        store.event(
            "mcp.history_voice.response",
            response,
            task_id=str(task["task_id"]),
            group_id=str(task["group_id"]),
            agent=str(task["agent"]),
        )
        if status_code != 200:
            return JSONResponse(status_code=status_code, content=response)
        return response

    @app.post("/internal/mcp/public-pdf/download")
    async def download_public_pdf(
        req: PublicPdfDownloadRequest,
        bound_group: str | None = Header(default=None, alias="X-QQ-Agent-Bound-Group"),
    ):
        task, rejected = bound_task(req.task_id, bound_group, public_only=True)
        if rejected is not None:
            return rejected
        if public_pdfs is None:
            return JSONResponse(status_code=503, content={"status": "public_pdf_service_unavailable"})
        assert task is not None
        try:
            return await public_pdfs.download(task, req.url)
        except PublicPdfNotAllowed as exc:
            return JSONResponse(status_code=403, content={"status": "not_allowed", "error": str(exc)})
        except PublicPdfTransferLimit as exc:
            return JSONResponse(status_code=413, content={"status": "task_transfer_limit", "error": str(exc)})
        except PublicPdfUnavailable as exc:
            return JSONResponse(status_code=502, content={"status": "source_unavailable", "error": str(exc)})
        except PublicPdfError as exc:
            return JSONResponse(status_code=500, content={"status": "error", "error": str(exc)})

    return app
