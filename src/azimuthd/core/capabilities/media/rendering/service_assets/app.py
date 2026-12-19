from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from io import BytesIO
import json
import logging
import os
from pathlib import Path
import re
import shutil
import stat
import tempfile
import time
from typing import Any
from uuid import uuid4
import warnings
import zipfile

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from PIL import Image, UnidentifiedImageError
from starlette.datastructures import UploadFile

from azimuthd.core.capabilities.media.rendering.service_assets.daily_report import DailyReportError, prepare_daily_report, prepare_markdown


SERVICE = "render-service"
RENDERER = "tool-trace"
SUPPORTED_VERSIONS = (1, 2)
DAILY_REPORT_RENDERER = "daily-report"
DAILY_REPORT_VERSION = 1
MAX_TOOL_TRACE_ITEMS = 512
MAX_TOOL_TRACE_PAGES = 128
MAX_TOOL_TRACE_PAYLOAD = 2 * 1024 * 1024
MAX_PAYLOAD = 512 * 1024
MAX_PREVIEWS = 16
MAX_PREVIEW = 8 * 1024 * 1024
MAX_PREVIEWS_TOTAL = 32 * 1024 * 1024
MAX_ARCHIVE = 32 * 1024 * 1024
MAX_REQUEST = MAX_PAYLOAD + MAX_PREVIEWS_TOTAL + 256 * 1024
MAX_TOOL_TRACE_REQUEST = MAX_TOOL_TRACE_PAYLOAD + MAX_PREVIEWS_TOTAL + 256 * 1024
MAX_PAGE_BYTES = 16 * 1024 * 1024
MAX_OUTPUT_BYTES = 32 * 1024 * 1024
MAX_PREVIEW_WIDTH = 4096
MAX_PREVIEW_HEIGHT = 4096
MAX_PREVIEW_PIXELS = 16 * 1024 * 1024
MAX_DEPTH = 16
# Daily reports retain their existing independent page bound. Tool traces allow
# up to 128 pages and landscape Markdown allows up to 256 pages within the same
# output/archive byte ceilings.
MAX_PAGES = 20
MAX_MARKDOWN_PAGES = 256
MIN_MARKDOWN_PAGE_WIDTH = 1200
MAX_MARKDOWN_PAGE_WIDTH = 2400
BASE_MARKDOWN_PAGE_HEIGHT = 900
MIN_V2_PAGE_HEIGHT = 128
BASE_V2_PAGE_HEIGHT = 720
MAX_V2_PAGE_HEIGHT = 2040
MIN_DAILY_REPORT_PAGE_HEIGHT = 128
MAX_DAILY_REPORT_PAGE_HEIGHT = 2000
RENDER_TIMEOUT = 45.0
PREVIEW_REF = re.compile(r"[A-Za-z0-9_-]{1,40}\Z")
TEMP_ROOT = Path(os.environ.get("RENDER_SERVICE_TEMP_ROOT", str(Path(tempfile.gettempdir()) / f"azimuth-render-{os.getuid()}")))
WORKER_PATH = Path(__file__).with_name("worker.js")
NODE = Path(os.environ.get("RENDER_SERVICE_NODE") or shutil.which("node") or "node")
PLAYWRIGHT_ENTRYPOINT = os.environ.get("RENDER_SERVICE_PLAYWRIGHT_ENTRYPOINT", "")
CHROMIUM = Path(os.environ.get("RENDER_SERVICE_CHROMIUM") or shutil.which("chromium") or "chromium")
LOGGER = logging.getLogger("shared-render-service")

_PRIVATE_KEY = re.compile(
    r"-----BEGIN [^-]*PRIVATE KEY-----.*?-----END [^-]*PRIVATE KEY-----",
    re.IGNORECASE | re.DOTALL,
)
_AUTHORIZATION = re.compile(
    r"(?i)(\bauthorization\b\s*[\"']?\s*(?::|=)\s*)"
    r"(?:\"[^\"]*\"|'[^']*'|[^,;\r\n}]+)"
)
_LABELED_SECRET = re.compile(
    r"(?i)(\b(?:api[_-]?key|apikey|access[_-]?token|refresh[_-]?token|"
    r"password|passwd|cookie|secret)\b\s*[\"']?\s*(?::|=)\s*[\"']?)"
    r"([^\"'\s,;&}]+)"
)
_LABELED_DIGEST = re.compile(
    r"(?i)(\b(?:hash|checksum|digest|md5|sha1|sha256|sha512)\b\s*"
    r"[\"']?\s*(?::|=)\s*[\"']?)([^\"'\s,;&}]+)"
)
_LONG_HEX = re.compile(r"(?<![0-9A-Za-z])[0-9a-fA-F]{32,}(?![0-9A-Za-z])")
_DATA_URI = re.compile(r"data:[^;,\s]+;base64,[A-Za-z0-9+/=]{64,}")
_LONG_BASE64 = re.compile(r"(?<![0-9A-Za-z+/])[A-Za-z0-9+/]{256,}={0,2}(?![0-9A-Za-z+/])")


class ServiceError(RuntimeError):
    def __init__(self, code: str, status: int, *, retryable: bool = False, details: dict[str, Any] | None = None):
        super().__init__(code)
        self.code = code
        self.status = status
        self.retryable = retryable
        self.details = details


def error_response(
    exc: ServiceError,
    *,
    renderer: str | None = RENDERER,
    version: int | None = None,
) -> JSONResponse:
    return JSONResponse(
        {
            "service": SERVICE,
            "renderer": renderer,
            "version": version,
            "error": exc.code,
            "retryable": exc.retryable,
            **({"details": exc.details} if exc.details is not None else {}),
        },
        status_code=exc.status,
        headers={"Cache-Control": "no-store"},
    )


def png_header_dimensions(body: bytes) -> tuple[int, int]:
    """Read the fixed PNG signature and IHDR dimensions without decoding pixels."""
    if (
        len(body) < 24
        or body[:8] != b"\x89PNG\r\n\x1a\n"
        or body[8:12] != b"\x00\x00\x00\r"
        or body[12:16] != b"IHDR"
    ):
        raise ValueError("invalid PNG header")
    width = int.from_bytes(body[16:20], "big")
    height = int.from_bytes(body[20:24], "big")
    if width < 1 or height < 1:
        raise ValueError("invalid PNG dimensions")
    return width, height


def validate_uploaded_image(data: bytes) -> tuple[str, str]:
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            image = Image.open(BytesIO(data))
        with image:
            width, height = image.size
            frames = int(getattr(image, "n_frames", 1))
            if (
                width <= 0
                or height <= 0
                or width > MAX_PREVIEW_WIDTH
                or height > MAX_PREVIEW_HEIGHT
                or width * height > MAX_PREVIEW_PIXELS
                or frames != 1
            ):
                raise ServiceError("invalid_preview", 422)
            image.verify()
            format_name = str(image.format or "").upper()
    except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError, Image.DecompressionBombWarning):
        raise ServiceError("invalid_preview", 422) from None
    formats = {
        "PNG": ("png", "image/png"),
        "JPEG": ("jpg", "image/jpeg"),
        "WEBP": ("webp", "image/webp"),
        "GIF": ("gif", "image/gif"),
    }
    if format_name not in formats:
        raise ServiceError("invalid_preview", 422)
    return formats[format_name]


def filter_text(value: object) -> str:
    text = str(value or "")
    text = _PRIVATE_KEY.sub("[PRIVATE KEY FILTERED]", text)
    text = _AUTHORIZATION.sub(lambda match: match.group(1) + "[FILTERED]", text)
    text = _LABELED_SECRET.sub(lambda match: match.group(1) + "[FILTERED]", text)
    text = _LABELED_DIGEST.sub(lambda match: match.group(1) + "[FILTERED]", text)
    text = _LONG_HEX.sub("[DIGEST FILTERED]", text)
    text = _DATA_URI.sub(lambda match: f"[BINARY PAYLOAD OMITTED: {len(match.group(0))} chars]", text)
    return _LONG_BASE64.sub(
        lambda match: f"[BINARY PAYLOAD OMITTED: {len(match.group(0))} chars]", text
    )


def first_line(value: object, limit: int) -> str:
    line = filter_text(value).replace("\r\n", "\n").replace("\r", "\n").split("\n", 1)[0].strip()
    if not line:
        return "（空）"
    return line if len(line) <= limit else line[:limit].rstrip() + "…"


def compact_json(value: object, limit: int) -> str:
    return first_line(json.dumps(value if value is not None else {}, ensure_ascii=False, separators=(",", ":")), limit)


def check_json(value: Any, *, depth: int = 0, max_string_bytes: int = 16 * 1024) -> None:
    if depth > MAX_DEPTH:
        raise ServiceError("payload_too_deep", 413)
    if isinstance(value, str):
        if len(value.encode("utf-8")) > max_string_bytes:
            raise ServiceError("string_too_large", 413)
    elif value is None or isinstance(value, (bool, int)):
        return
    elif isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise ServiceError("invalid_payload", 422)
    elif isinstance(value, list):
        for item in value:
            check_json(item, depth=depth + 1, max_string_bytes=max_string_bytes)
    elif isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ServiceError("invalid_payload", 422)
            check_json(key, depth=depth + 1)
            check_json(item, depth=depth + 1, max_string_bytes=max_string_bytes)
    else:
        raise ServiceError("invalid_payload", 422)


def check_report_payload_json(payload: Any) -> None:
    """Validate JSON structure without applying the 16 KiB tool-trace item cap to Markdown body text."""
    if not isinstance(payload, dict):
        check_json(payload)
        return
    for key, item in payload.items():
        if not isinstance(key, str):
            raise ServiceError("invalid_payload", 422)
        check_json(key, depth=1)
        if key == "markdown":
            check_json(item, depth=1, max_string_bytes=MAX_PAYLOAD)
        else:
            check_json(item, depth=1)


COMMON = {"type", "outcome", "duration_ms"}
VARIANTS: dict[str, tuple[set[str], set[str]]] = {
    "command": ({"command"}, {"cwd", "output"}),
    "file_change": ({"changes"}, set()),
    "mcp_call": ({"server", "tool"}, {"arguments", "result", "error"}),
    "dynamic_tool_call": ({"tool"}, {"server", "arguments", "result", "error"}),
    "collab_agent_call": ({"details"}, set()),
    "subagent_activity": ({"details"}, set()),
    "web_search": ({"query", "result_count"}, set()),
    "image_view": ({"display_path"}, set()),
    "sleep": ({"details"}, set()),
    "image_generation": ({"prompt"}, {"result", "output"}),
}


def require_string(
    item: dict[str, Any],
    key: str,
    *,
    maximum_bytes: int = 16 * 1024,
    maximum_chars: int | None = None,
) -> str:
    value = item.get(key)
    if not isinstance(value, str) or not value:
        raise ServiceError("invalid_payload", 422)
    if len(value.encode("utf-8")) > maximum_bytes:
        raise ServiceError("string_too_large", 413)
    if maximum_chars is not None and len(value) > maximum_chars:
        raise ServiceError("invalid_payload", 422)
    return value


def validate_item(item: Any) -> dict[str, Any]:
    if not isinstance(item, dict):
        raise ServiceError("invalid_payload", 422)
    kind = item.get("type")
    if kind not in VARIANTS:
        raise ServiceError("unknown_item_type", 422)
    required, optional = VARIANTS[kind]
    if set(item) != COMMON.intersection(item) | required | optional.intersection(item):
        raise ServiceError("unknown_field", 422)
    if not required.issubset(item):
        raise ServiceError("invalid_payload", 422)
    if item.get("outcome") not in {"success", "failure"}:
        raise ServiceError("invalid_payload", 422)
    duration = item.get("duration_ms")
    if duration is not None and (type(duration) is not int or not 0 <= duration <= 86_400_000):
        raise ServiceError("invalid_payload", 422)
    if kind == "file_change":
        changes = item["changes"]
        if not isinstance(changes, list) or not 1 <= len(changes) <= 64:
            raise ServiceError("invalid_payload", 422)
        for change in changes:
            if not isinstance(change, dict) or set(change) != {"path", "kind"}:
                raise ServiceError("invalid_payload", 422)
            require_string(change, "path")
            require_string(change, "kind", maximum_chars=64)
    elif kind in {"collab_agent_call", "subagent_activity", "sleep"}:
        if not isinstance(item["details"], dict):
            raise ServiceError("invalid_payload", 422)
    elif kind == "web_search":
        require_string(item, "query")
        count = item["result_count"]
        if type(count) is not int or not 0 <= count <= 1_000_000:
            raise ServiceError("invalid_payload", 422)
    else:
        bounded_chars = {"server": 256, "tool": 256}
        for key in (
            "server",
            "tool",
            "command",
            "cwd",
            "output",
            "display_path",
            "prompt",
        ):
            if key in item:
                require_string(item, key, maximum_chars=bounded_chars.get(key))
    check_json(item)
    return item


def normalize_item(envelope: dict[str, Any], previews: dict[str, tuple[Path, str]]) -> dict[str, Any]:
    index = envelope["index"]
    item = envelope["item"]
    kind = item["type"]
    row: dict[str, Any] = {
        "index": index,
        "outcome": item["outcome"],
    }
    if kind == "command":
        cwd = first_line(item.get("cwd"), 90)
        command = first_line(item["command"], 300)
        row["command"] = f"{cwd} $ {command}" if cwd != "（空）" else f"$ {command}"
        if item.get("output"):
            row["output"] = first_line(item["output"], 360)
    elif kind == "file_change":
        row["command"] = "file_change " + " ".join(
            f"[{filter_text(change['path'])}]({filter_text(change['kind'])})"
            for change in item["changes"]
        )
    elif kind == "image_view":
        row["command"] = f"view_image [{filter_text(item['display_path'])}]"
    elif kind in {"mcp_call", "dynamic_tool_call"}:
        server = item.get("server") or ("mcp" if kind == "mcp_call" else "tool")
        row["command"] = f"{filter_text(server)}.{filter_text(item['tool'])} {compact_json(item.get('arguments'), 300)}"
        returned = item.get("error") if item.get("error") not in (None, "", [], {}) else item.get("result")
        if returned not in (None, "", [], {}):
            row["output"] = compact_json(returned, 360)
    elif kind == "web_search":
        row["command"] = f"web_search [{first_line(item['query'], 300)}]"
        row["output"] = f"{item['result_count']} results"
    elif kind == "image_generation":
        row["command"] = f"image_generation [{first_line(item['prompt'], 300)}]"
        returned = item.get("result") if item.get("result") not in (None, "", [], {}) else item.get("output")
        if returned not in (None, "", [], {}):
            row["output"] = compact_json(returned, 360)
    else:
        label = {
            "collab_agent_call": "collab_agent_call",
            "subagent_activity": "subagent_activity",
            "sleep": "sleep",
        }[kind]
        row["command"] = f"{label} {compact_json(item['details'], 300)}"
    preview_ref = envelope.get("preview_ref")
    if preview_ref is not None:
        preview_path, mime = previews[preview_ref]
        row["image"] = str(preview_path)
        row["image_mime"] = mime
    return row


def validate_payload(raw: bytes) -> tuple[list[dict[str, Any]], set[str]]:
    if not raw or len(raw) > MAX_TOOL_TRACE_PAYLOAD:
        raise ServiceError("payload_too_large" if raw else "invalid_payload", 413 if raw else 422)
    try:
        body = json.loads(raw)
    except (ValueError, UnicodeError):
        raise ServiceError("invalid_payload", 422) from None
    if not isinstance(body, dict) or set(body) != {"items"}:
        raise ServiceError("unknown_field", 422)
    items = body["items"]
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_TOOL_TRACE_ITEMS:
        raise ServiceError("invalid_payload", 422)
    seen: set[int] = set()
    refs: set[str] = set()
    validated: list[dict[str, Any]] = []
    for envelope in items:
        if not isinstance(envelope, dict) or set(envelope) != {"index", "item", "preview_ref"}:
            raise ServiceError("unknown_field", 422)
        index = envelope["index"]
        if type(index) is not int or index <= 0 or index in seen:
            raise ServiceError("invalid_payload", 422)
        seen.add(index)
        validate_item(envelope["item"])
        ref = envelope["preview_ref"]
        if ref is not None:
            if envelope["item"]["type"] != "image_view" or not isinstance(ref, str) or not PREVIEW_REF.fullmatch(ref) or ref in refs:
                raise ServiceError("invalid_preview_reference", 422)
            refs.add(ref)
        validated.append(envelope)
    validated.sort(key=lambda value: value["index"])
    return validated, refs


class WorkerClient:
    def __init__(self) -> None:
        self.process: asyncio.subprocess.Process | None = None
        self.reader_task: asyncio.Task[None] | None = None
        self.stderr_task: asyncio.Task[None] | None = None
        self.pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self.ready = False
        self.generation = 0
        self.lock = asyncio.Lock()
        self.busy = False

    async def start(self) -> None:
        await self.stop()
        self.process = await asyncio.create_subprocess_exec(
            str(NODE), str(WORKER_PATH),
            env={**os.environ, "RENDER_CHROMIUM": str(CHROMIUM), "RENDER_PLAYWRIGHT_ENTRYPOINT": str(PLAYWRIGHT_ENTRYPOINT)},
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=2 * 1024 * 1024,
        )
        self.reader_task = asyncio.create_task(self._read())
        self.stderr_task = asyncio.create_task(self._read_stderr())
        for _ in range(400):
            if self.ready:
                return
            if self.process.returncode is not None:
                break
            await asyncio.sleep(0.05)
        await self.stop()
        raise ServiceError("worker_unavailable", 503, retryable=True)

    async def _read(self) -> None:
        assert self.process and self.process.stdout
        while line := await self.process.stdout.readline():
            try:
                message = json.loads(line)
            except ValueError:
                continue
            if message.get("type") == "ready":
                self.ready = True
                self.generation = int(message.get("generation") or 0)
                continue
            if message.get("type") == "browser_state":
                self.ready = bool(message.get("ready"))
                self.generation = int(message.get("generation") or self.generation)
                continue
            future = self.pending.pop(str(message.get("id") or ""), None)
            if future and not future.done():
                future.set_result(message)
        self.ready = False
        for future in self.pending.values():
            if not future.done():
                future.set_exception(ServiceError("worker_unavailable", 503, retryable=True))
        self.pending.clear()

    async def _read_stderr(self) -> None:
        assert self.process and self.process.stderr
        while line := await self.process.stderr.readline():
            LOGGER.warning("render worker stderr: %s", line.decode(errors="replace")[:2000].rstrip())

    async def render(
        self,
        input_path: Path,
        output_dir: Path,
        *,
        version: int,
        renderer: str = RENDERER,
        max_pages: int = MAX_TOOL_TRACE_PAGES,
    ) -> dict[str, Any]:
        if not self.process or self.process.returncode is not None or not self.process.stdin:
            await self.start()
        request_id = uuid4().hex
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        frame = {
            "id": request_id,
            "renderer": renderer,
            "version": version,
            "input_path": str(input_path),
            "output_dir": str(output_dir),
            "max_pages": max_pages,
        }
        self.pending[request_id] = future
        try:
            self.process.stdin.write((json.dumps(frame, separators=(",", ":")) + "\n").encode())
            await self.process.stdin.drain()
            result = await asyncio.wait_for(future, timeout=RENDER_TIMEOUT)
        except TimeoutError:
            await self.start()
            raise ServiceError("render_timeout", 504, retryable=True) from None
        except (BrokenPipeError, ConnectionError, OSError, ServiceError):
            await self.start()
            raise ServiceError("worker_unavailable", 503, retryable=True) from None
        finally:
            abandoned = self.pending.pop(request_id, None)
            if abandoned is not None and not abandoned.done():
                abandoned.cancel()
        if result.get("status") != "ok":
            if result.get("restart"):
                await self.start()
                raise ServiceError("worker_unavailable", 503, retryable=True)
            if renderer == "markdown" and result.get("error") in {
                "formula_invalid", "formula_too_wide", "formula_too_tall",
                "unsupported_image_reference", "invalid_resource_reference", "unused_resource",
                "markdown_page_limit", "markdown_block_cannot_fit",
            }:
                raise ServiceError(result["error"], 422, details=result.get("details"))
            raise ServiceError(str(result.get("error") or "render_failed"), 500)
        self.ready = True
        self.generation = int(result.get("generation") or self.generation)
        return result

    async def stop(self) -> None:
        process, task, stderr_task = self.process, self.reader_task, self.stderr_task
        self.process = None
        self.reader_task = None
        self.stderr_task = None
        self.ready = False
        if process and process.returncode is None:
            if process.stdin:
                process.stdin.close()
            try:
                await asyncio.wait_for(process.wait(), 3)
            except TimeoutError:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), 3)
                except TimeoutError:
                    if process.returncode is None:
                        process.kill()
                await process.wait()
        if task:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        if stderr_task:
            stderr_task.cancel()
            try:
                await stderr_task
            except (asyncio.CancelledError, Exception):
                pass


worker = WorkerClient()


def ensure_private_temp_root() -> None:
    try:
        TEMP_ROOT.mkdir(parents=True, mode=0o700)
    except FileExistsError:
        pass
    info = TEMP_ROOT.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or TEMP_ROOT.is_symlink()
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) & 0o077
    ):
        raise RuntimeError("render service temp root must be a private owned directory")


def bound_request_receive(request: Request, maximum: int) -> None:
    original_receive = request._receive
    received = 0

    async def receive() -> dict[str, Any]:
        nonlocal received
        message = await original_receive()
        if message.get("type") == "http.request":
            received += len(message.get("body", b""))
            if received > maximum:
                raise ServiceError("request_too_large", 413)
        return message

    request._receive = receive


@asynccontextmanager
async def lifespan(_app: FastAPI):
    ensure_private_temp_root()
    cutoff = time.time() - 3600
    for child in TEMP_ROOT.glob("request-*"):
        try:
            if child.is_dir() and child.stat().st_mtime < cutoff:
                shutil.rmtree(child)
        except OSError:
            pass
    try:
        await worker.start()
    except ServiceError:
        pass
    try:
        yield
    finally:
        stop_task = asyncio.create_task(worker.stop())
        try:
            await asyncio.shield(stop_task)
        except asyncio.CancelledError:
            await stop_task
            raise


app = FastAPI(title="Shared render service", docs_url=None, redoc_url=None, lifespan=lifespan)


@app.get("/health")
async def health() -> JSONResponse:
    ready = worker.ready and worker.process is not None and worker.process.returncode is None
    return JSONResponse(
        {"status": "ready" if ready else "not_ready", "worker_ready": ready, "browser_generation": worker.generation if ready else None},
        status_code=200 if ready else 503,
        headers={"Cache-Control": "no-store"},
    )


@app.get("/v1/renderers")
async def renderers() -> dict[str, Any]:
    return {
        "renderers": [
            {
                "name": RENDERER,
                "version": version,
                "request": "multipart/form-data",
                "response": "application/zip",
            }
            for version in SUPPORTED_VERSIONS
        ] + [
            {
                "name": name,
                "version": 1,
                "request": "multipart/form-data",
                "response": "application/zip",
            }
            for name in (DAILY_REPORT_RENDERER, "markdown")
        ]
    }


@app.post("/v1/renderers/tool-trace/v1/render")
async def render_tool_trace_v1(request: Request) -> Response:
    return await render_tool_trace(request, version=1)


@app.post("/v1/renderers/tool-trace/v2/render")
async def render_tool_trace_v2(request: Request) -> Response:
    return await render_tool_trace(request, version=2)


@app.post("/v1/renderers/daily-report/v1/render")
async def render_daily_report_v1(request: Request) -> Response:
    return await render_daily_report(request)


@app.post("/v1/renderers/markdown/v1/render")
async def render_markdown_v1(request: Request) -> Response:
    return await render_daily_report(request, renderer="markdown")


async def render_tool_trace(request: Request, *, version: int) -> Response:
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "multipart/form-data":
        return error_response(ServiceError("multipart_required", 415), version=version)
    if worker.busy:
        return error_response(ServiceError("busy", 429, retryable=True), version=version)
    request_root: Path | None = None
    item_count: int | None = None
    worker.busy = True
    try:
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                declared_length = int(content_length)
            except ValueError:
                raise ServiceError("invalid_content_length", 400) from None
            if declared_length < 0 or declared_length > MAX_TOOL_TRACE_REQUEST:
                raise ServiceError("request_too_large", 413)
        bound_request_receive(request, MAX_TOOL_TRACE_REQUEST)
        async with request.form(max_files=MAX_PREVIEWS + 1, max_fields=1, max_part_size=MAX_PREVIEW) as form:
            entries = list(form.multi_items())
            payload_parts = [value for key, value in entries if key == "payload"]
            preview_parts = [(key[8:], value) for key, value in entries if key.startswith("preview.")]
            if len(payload_parts) != 1 or len(entries) != 1 + len(preview_parts):
                raise ServiceError("invalid_multipart", 422)
            payload_part = payload_parts[0]
            if not isinstance(payload_part, UploadFile) or payload_part.content_type != "application/json":
                raise ServiceError("invalid_payload_part", 422)
            raw = await payload_part.read(MAX_TOOL_TRACE_PAYLOAD + 1)
            envelopes, expected_refs = validate_payload(raw)
            item_count = len(envelopes)
            if len(preview_parts) > MAX_PREVIEWS:
                raise ServiceError("too_many_previews", 413)
            supplied_refs = [ref for ref, _value in preview_parts]
            if set(supplied_refs) != expected_refs or len(supplied_refs) != len(set(supplied_refs)):
                raise ServiceError("invalid_preview_reference", 422)
            request_root = Path(tempfile.mkdtemp(prefix="request-", dir=TEMP_ROOT)).resolve()
            preview_root = request_root / "previews"
            output_root = request_root / "output"
            preview_root.mkdir()
            output_root.mkdir()
            previews: dict[str, tuple[Path, str]] = {}
            total = 0
            for ref, part in preview_parts:
                if not isinstance(part, UploadFile) or not PREVIEW_REF.fullmatch(ref):
                    raise ServiceError("invalid_preview", 422)
                data = await part.read(MAX_PREVIEW + 1)
                total += len(data)
                if len(data) > MAX_PREVIEW or total > MAX_PREVIEWS_TOTAL:
                    raise ServiceError("preview_too_large", 413)
                suffix, mime = validate_uploaded_image(data)
                target = preview_root / f"preview-{len(previews) + 1:03d}.{suffix}"
                target.write_bytes(data)
                previews[ref] = (target, mime)
            normalized = {"title": "codex tool trace", "subtitle": "original order · first-line commands · file paths only", "items": [normalize_item(item, previews) for item in envelopes]}
            input_path = request_root / "payload.json"
            input_path.write_text(json.dumps(normalized, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            async with worker.lock:
                result = await worker.render(input_path, output_root, version=version)
            pages = result.get("pages")
            if (
                not isinstance(pages, list)
                or not 1 <= len(pages) <= MAX_TOOL_TRACE_PAGES
            ):
                raise ServiceError("invalid_worker_output", 500)
            expected_indexes = [envelope["index"] for envelope in envelopes]
            rendered_indexes: list[int] = []
            archive = BytesIO()
            manifest_pages: list[dict[str, Any]] = []
            page_bodies: list[tuple[str, bytes]] = []
            output_bytes = 0
            for number, page_info in enumerate(pages, start=1):
                if not isinstance(page_info, dict):
                    raise ServiceError("invalid_worker_output", 500)
                name = page_info.get("name")
                if name != f"page-{number:03d}.png":
                    raise ServiceError("invalid_worker_output", 500)
                indexes = page_info.get("indexes")
                if (
                    not isinstance(indexes, list)
                    or not indexes
                    or any(type(index) is not int for index in indexes)
                ):
                    raise ServiceError("invalid_worker_output", 500)
                rendered_indexes.extend(indexes)
                page = (output_root / name).resolve()
                try:
                    page_info_stat = page.lstat()
                except OSError:
                    raise ServiceError("invalid_worker_output", 500) from None
                if (
                    page.parent != output_root
                    or not stat.S_ISREG(page_info_stat.st_mode)
                    or page_info_stat.st_size > MAX_PAGE_BYTES
                    or output_bytes + page_info_stat.st_size > MAX_OUTPUT_BYTES
                ):
                    raise ServiceError("invalid_worker_output", 500)
                member = f"page-{number:03d}.png"
                with page.open("rb") as page_file:
                    body = page_file.read(MAX_PAGE_BYTES + 1)
                if len(body) != page_info_stat.st_size:
                    raise ServiceError("invalid_worker_output", 500)
                output_bytes += len(body)
                try:
                    width, height = png_header_dimensions(body)
                    if page_info.get("width") != width or page_info.get("height") != height:
                        raise ValueError("worker dimensions do not match PNG header")
                    if version == 1:
                        if (width, height) != (1320, 2040):
                            raise ValueError("invalid v1 page dimensions")
                    elif (
                        width != 1280
                        or not MIN_V2_PAGE_HEIGHT <= height <= MAX_V2_PAGE_HEIGHT
                        or (height > BASE_V2_PAGE_HEIGHT and len(indexes) != 1)
                    ):
                        raise ValueError("invalid v2 page dimensions")
                    with warnings.catch_warnings():
                        warnings.simplefilter("error", Image.DecompressionBombWarning)
                        with Image.open(BytesIO(body)) as image:
                            image.load()
                            decoded_size = image.size
                            image_format = image.format
                except (
                    UnidentifiedImageError,
                    OSError,
                    ValueError,
                    Image.DecompressionBombError,
                    Image.DecompressionBombWarning,
                ):
                    raise ServiceError("invalid_worker_output", 500) from None
                if image_format != "PNG" or decoded_size != (width, height):
                    raise ServiceError("invalid_worker_output", 500)
                page_bodies.append((member, body))
                manifest_page = {
                    "number": number,
                    "name": member,
                    "media_type": "image/png",
                }
                if version == 2:
                    manifest_page.update({"width": width, "height": height})
                manifest_pages.append(manifest_page)
            if rendered_indexes != expected_indexes:
                raise ServiceError("invalid_worker_output", 500)
            manifest: dict[str, Any] = {
                "renderer": RENDERER,
                "version": version,
                "page_count": len(pages),
                "pages": manifest_pages,
            }
            if version == 1:
                manifest.update({"page_width": 1320, "page_height": 2040})
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
                bundle.writestr("manifest.json", json.dumps(manifest, separators=(",", ":")))
                for member, body in page_bodies:
                    bundle.writestr(member, body)
            body = archive.getvalue()
            if len(body) > MAX_ARCHIVE:
                raise ServiceError("archive_too_large", 413)
            return Response(body, media_type="application/zip", headers={"Cache-Control": "no-store", "X-Render-Browser-Generation": str(result.get("generation") or 0)})
    except ServiceError as exc:
        return error_response(exc, version=version)
    except Exception:
        LOGGER.exception(
            "tool-trace request failed unexpectedly version=%s item_count=%s",
            version,
            item_count,
        )
        return error_response(ServiceError("render_failed", 500), version=version)
    finally:
        worker.busy = False
        if request_root is not None:
            shutil.rmtree(request_root, ignore_errors=True)


async def render_daily_report(request: Request, *, renderer: str = DAILY_REPORT_RENDERER) -> Response:
    version = DAILY_REPORT_VERSION
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "multipart/form-data":
        return error_response(ServiceError("multipart_required", 415), renderer=renderer, version=version)
    if worker.busy:
        return error_response(ServiceError("busy", 429, retryable=True), renderer=renderer, version=version)
    request_root: Path | None = None
    worker.busy = True
    try:
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                declared_length = int(content_length)
            except ValueError:
                raise ServiceError("invalid_content_length", 400) from None
            if declared_length < 0 or declared_length > MAX_REQUEST:
                raise ServiceError("request_too_large", 413)
        bound_request_receive(request, MAX_REQUEST)
        async with request.form(max_files=MAX_PREVIEWS + 1, max_fields=1, max_part_size=MAX_PREVIEW) as form:
            entries = list(form.multi_items())
            payload_parts = [value for key, value in entries if key == "payload"]
            resource_parts = [(key[9:], value) for key, value in entries if key.startswith("resource.")]
            if len(payload_parts) != 1 or len(entries) != 1 + len(resource_parts):
                raise ServiceError("invalid_multipart", 422)
            if len(resource_parts) > MAX_PREVIEWS:
                raise ServiceError("too_many_resources", 413)
            refs = [ref for ref, _part in resource_parts]
            if len(refs) != len(set(refs)) or any(not PREVIEW_REF.fullmatch(ref) for ref in refs):
                raise ServiceError("invalid_resource_reference", 422)
            payload_part = payload_parts[0]
            if not isinstance(payload_part, UploadFile) or payload_part.content_type != "application/json":
                raise ServiceError("invalid_payload_part", 422)
            raw = await payload_part.read(MAX_PAYLOAD + 1)
            if not raw or len(raw) > MAX_PAYLOAD:
                raise ServiceError("payload_too_large" if raw else "invalid_payload", 413 if raw else 422)
            try:
                payload = json.loads(raw)
            except (ValueError, UnicodeError):
                raise ServiceError("invalid_payload", 422) from None
            check_report_payload_json(payload)
            request_root = Path(tempfile.mkdtemp(prefix="request-", dir=TEMP_ROOT)).resolve()
            resource_root = request_root / "resources"
            output_root = request_root / "output"
            resource_root.mkdir()
            output_root.mkdir()
            resources: dict[str, tuple[str, str]] = {}
            total = 0
            for ref, part in resource_parts:
                if not isinstance(part, UploadFile):
                    raise ServiceError("invalid_resource", 422)
                data = await part.read(MAX_PREVIEW + 1)
                total += len(data)
                if len(data) > MAX_PREVIEW or total > MAX_PREVIEWS_TOTAL:
                    raise ServiceError("resource_too_large", 413)
                try:
                    suffix, mime = validate_uploaded_image(data)
                except ServiceError:
                    raise ServiceError("invalid_resource", 422) from None
                target = resource_root / f"resource-{len(resources) + 1:03d}.{suffix}"
                target.write_bytes(data)
                resources[ref] = (str(target), mime)
            try:
                normalized = (prepare_markdown if renderer == "markdown" else prepare_daily_report)(payload, resources)
            except DailyReportError as exc:
                raise ServiceError(exc.code, 422) from None
            input_path = request_root / "payload.json"
            input_path.write_text(json.dumps(normalized, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            page_limit = MAX_MARKDOWN_PAGES if renderer == "markdown" else MAX_PAGES
            async with worker.lock:
                result = await worker.render(
                    input_path,
                    output_root,
                    renderer=renderer,
                    version=version,
                    max_pages=page_limit,
                )
            pages = result.get("pages")
            evidence = result.get("evidence")
            if renderer == "markdown" and (
                not isinstance(evidence, dict) or evidence.get("math_preserved") is not True
                or type(evidence.get("math_count")) is not int or evidence["math_count"] < 0
            ):
                raise ServiceError("invalid_worker_output", 500)
            if (
                not isinstance(pages, list)
                or not 1 <= len(pages) <= page_limit
                or not isinstance(evidence, dict)
                or evidence.get("text_preserved") is not True
                or evidence.get("overflow_checked") is not True
                or evidence.get("orphan_headings_checked") is not True
                or evidence.get("page_count") != len(pages)
                or type(evidence.get("characters")) is not int
            ):
                raise ServiceError("invalid_worker_output", 500)
            archive = BytesIO()
            manifest_pages: list[dict[str, Any]] = []
            page_bodies: list[tuple[str, bytes]] = []
            output_bytes = 0
            expected_width: int | None = None
            for number, page_info in enumerate(pages, start=1):
                if not isinstance(page_info, dict):
                    raise ServiceError("invalid_worker_output", 500)
                name = page_info.get("name")
                if name != f"page-{number:03d}.png":
                    raise ServiceError("invalid_worker_output", 500)
                page_path = (output_root / name).resolve()
                try:
                    page_stat = page_path.lstat()
                except OSError:
                    raise ServiceError("invalid_worker_output", 500) from None
                if (
                    page_path.parent != output_root
                    or not stat.S_ISREG(page_stat.st_mode)
                    or page_stat.st_size > MAX_PAGE_BYTES
                    or output_bytes + page_stat.st_size > MAX_OUTPUT_BYTES
                ):
                    raise ServiceError("invalid_worker_output", 500)
                body = page_path.read_bytes()
                output_bytes += len(body)
                try:
                    width, height = png_header_dimensions(body)
                    valid_width = (
                        MIN_MARKDOWN_PAGE_WIDTH <= width <= MAX_MARKDOWN_PAGE_WIDTH
                        if renderer == "markdown"
                        else width == 1200
                    )
                    if expected_width is None:
                        expected_width = width
                    if (
                        page_info.get("width") != width
                        or page_info.get("height") != height
                        or not valid_width
                        or width != expected_width
                        or not MIN_DAILY_REPORT_PAGE_HEIGHT <= height <= MAX_DAILY_REPORT_PAGE_HEIGHT
                    ):
                        raise ValueError("invalid daily-report page dimensions")
                    with warnings.catch_warnings():
                        warnings.simplefilter("error", Image.DecompressionBombWarning)
                        with Image.open(BytesIO(body)) as image:
                            image.load()
                            decoded_size = image.size
                            image_format = image.format
                except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError, Image.DecompressionBombWarning):
                    raise ServiceError("invalid_worker_output", 500) from None
                if image_format != "PNG" or decoded_size != (width, height):
                    raise ServiceError("invalid_worker_output", 500)
                member = f"page-{number:03d}.png"
                page_bodies.append((member, body))
                manifest_pages.append({"number": number, "name": member, "media_type": "image/png", "width": width, "height": height})
            manifest = {
                "renderer": renderer,
                "version": version,
                "page_count": len(pages),
                "pages": manifest_pages,
                "evidence": evidence,
            }
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
                bundle.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, separators=(",", ":")))
                for member, body in page_bodies:
                    bundle.writestr(member, body)
            body = archive.getvalue()
            if len(body) > MAX_ARCHIVE:
                raise ServiceError("archive_too_large", 413)
            return Response(
                body,
                media_type="application/zip",
                headers={"Cache-Control": "no-store", "X-Render-Browser-Generation": str(result.get("generation") or 0)},
            )
    except ServiceError as exc:
        return error_response(exc, renderer=renderer, version=version)
    except Exception:
        return error_response(ServiceError("render_failed", 500), renderer=renderer, version=version)
    finally:
        worker.busy = False
        if request_root is not None:
            shutil.rmtree(request_root, ignore_errors=True)
