from __future__ import annotations

import asyncio
from io import BytesIO
import json
import os
from pathlib import Path
import signal
import time
from starlette.requests import Request
import zipfile

import httpx
import pytest
from PIL import Image

from azimuthd.core.capabilities.media.rendering.service_assets import app as service


REAL_BROWSER = os.environ.get("RENDER_SERVICE_REAL_BROWSER_TEST") == "1"


async def wait_until(predicate, *, attempts: int = 100) -> None:
    for _ in range(attempts):
        if predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition did not become true")


def direct_children(pid: int) -> list[int]:
    children = Path(f"/proc/{pid}/task/{pid}/children")
    return [int(value) for value in children.read_text(encoding="utf-8").split()]


def command_payload(extra_item=None):
    item = {
        "type": "command",
        "outcome": "success",
        "duration_ms": 12,
        "cwd": "/srv/project",
        "command": "printf hello",
        "output": "hello",
    }
    if extra_item:
        item.update(extra_item)
    return {"items": [{"index": 1, "item": item, "preview_ref": None}]}


def representative_payload(count):
    return {"items": [dict(index=i, preview_ref=None, item={
        "type": "command", "outcome": "success", "command": f"render {i} 中文",
        "output": f"output for {i}", "cwd": "/project",
    }) for i in range(1, count + 1)]}

def extract_pages(raw, directory):
    with zipfile.ZipFile(BytesIO(raw)) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        names = [f"page-{index:03d}.png" for index in range(1, manifest["page_count"] + 1)]
        assert archive.namelist() == ["manifest.json", *names]
        for name in names:
            (directory / name).write_bytes(archive.read(name))
    return [directory / name for name in names]

def write_png(path: Path, *, width: int, height: int) -> None:
    Image.new("RGB", (width, height), "#10161d").save(path, format="PNG")


def test_payload_rejects_raw_and_unknown_fields():
    with pytest.raises(service.ServiceError, match="unknown_field"):
        service.validate_payload(json.dumps({"items": [], "raw": []}).encode())
    with pytest.raises(service.ServiceError, match="unknown_field"):
        service.validate_payload(json.dumps(command_payload({"future": True})).encode())


def test_smaller_string_bounds_are_char_counts():
    payload = {
        "items": [
            {
                "index": 1,
                "item": {
                    "type": "mcp_call",
                    "outcome": "success",
                    "server": "服" * 256,
                    "tool": "工" * 256,
                },
                "preview_ref": None,
            }
        ]
    }
    service.validate_payload(json.dumps(payload, ensure_ascii=False).encode())
    payload["items"][0]["item"]["tool"] += "具"
    with pytest.raises(service.ServiceError, match="invalid_payload"):
        service.validate_payload(json.dumps(payload, ensure_ascii=False).encode())


def test_normalized_status_is_outcome_only():
    envelopes, refs = service.validate_payload(json.dumps(command_payload()).encode())
    assert refs == set()
    row = service.normalize_item(envelopes[0], {})
    assert row["outcome"] == "success"
    assert "status" not in row
    assert "duration" not in row


@pytest.mark.asyncio
async def test_receive_limit_rejects_chunked_body_before_parser():
    chunks = iter(
        [
            {"type": "http.request", "body": b"1234", "more_body": True},
            {"type": "http.request", "body": b"5678", "more_body": False},
        ]
    )

    async def receive():
        return next(chunks)

    request = Request({"type": "http", "method": "POST", "path": "/"}, receive)
    service.bound_request_receive(request, 6)
    assert (await request.receive())["body"] == b"1234"
    with pytest.raises(service.ServiceError, match="request_too_large"):
        await request.receive()


@pytest.mark.asyncio
async def test_declared_oversized_request_rejects_before_form(monkeypatch):
    monkeypatch.setattr(service.worker, "busy", False)
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v1/render",
            content=b"ignored",
            headers={
                "content-type": "multipart/form-data; boundary=x",
                "content-length": str(service.MAX_TOOL_TRACE_REQUEST + 1),
            },
        )
    assert response.status_code == 413
    assert response.json()["error"] == "request_too_large"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["large", "animated"])
async def test_preview_decode_limits_reject_before_worker(tmp_path, monkeypatch, kind):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    monkeypatch.setattr(service.worker, "busy", False)
    image = BytesIO()
    if kind == "large":
        Image.new("1", (5000, 1)).save(image, format="PNG")
    else:
        frames = [Image.new("RGB", (2, 2), color) for color in ("red", "blue")]
        frames[0].save(image, format="GIF", save_all=True, append_images=frames[1:])
    payload = {
        "items": [{
            "index": 1,
            "item": {"type": "image_view", "outcome": "success", "display_path": "x"},
            "preview_ref": "sample",
        }]
    }
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v2/render",
            files=[
                ("payload", ("payload.json", json.dumps(payload), "application/json")),
                ("preview.sample", ("sample", image.getvalue(), "application/octet-stream")),
            ],
        )
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_preview"
    assert list(tmp_path.iterdir()) == []


def test_temp_root_must_be_private_owned_directory(tmp_path, monkeypatch):
    shared = tmp_path / "shared"
    shared.mkdir(mode=0o755)
    shared.chmod(0o755)  # Deliberately shared even with a restrictive test umask.
    monkeypatch.setattr(service, "TEMP_ROOT", shared)
    with pytest.raises(RuntimeError, match="private owned"):
        service.ensure_private_temp_root()

    shared.chmod(0o700)
    service.ensure_private_temp_root()

    link = tmp_path / "link"
    link.symlink_to(shared, target_is_directory=True)
    monkeypatch.setattr(service, "TEMP_ROOT", link)
    with pytest.raises(RuntimeError, match="private owned"):
        service.ensure_private_temp_root()


@pytest.mark.asyncio
async def test_render_contract_archive_order_and_temp_cleanup(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    service.worker.ready = True

    async def fake_render(_input_path: Path, output_dir: Path, *, version: int):
        assert version == 1
        write_png(output_dir / "page-001.png", width=1320, height=2040)
        return {
            "status": "ok",
            "pages": [{"name": "page-001.png", "width": 1320, "height": 2040, "indexes": [1]}],
            "generation": 7,
        }

    monkeypatch.setattr(service.worker, "render", fake_render)
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v1/render",
            files={"payload": ("payload.json", json.dumps(command_payload()), "application/json")},
        )
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/zip"
    with zipfile.ZipFile(BytesIO(response.content)) as archive:
        assert archive.namelist() == ["manifest.json", "page-001.png"]
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest["pages"] == [{"number": 1, "name": "page-001.png", "media_type": "image/png"}]
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("height", [180, 720, 1110])
async def test_v2_render_contract_declares_each_page_size(
    tmp_path, monkeypatch, height
):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    service.worker.ready = True

    async def fake_render(_input_path: Path, output_dir: Path, *, version: int):
        assert version == 2
        write_png(output_dir / "page-001.png", width=1280, height=height)
        return {
            "status": "ok",
            "pages": [
                {"name": "page-001.png", "width": 1280, "height": height, "indexes": [1]},
            ],
            "generation": 8,
        }

    monkeypatch.setattr(service.worker, "render", fake_render)
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v2/render",
            files={"payload": ("payload.json", json.dumps(command_payload()), "application/json")},
        )
    assert response.status_code == 200
    with zipfile.ZipFile(BytesIO(response.content)) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest == {
            "renderer": "tool-trace",
            "version": 2,
            "page_count": 1,
            "pages": [
                {
                    "number": 1,
                    "name": "page-001.png",
                    "media_type": "image/png",
                    "width": 1280,
                    "height": height,
                },
            ],
        }
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pages",
    [
        [{"name": "page-001.png", "width": 1280, "height": 127, "indexes": [1]}],
        [{"name": "page-001.png", "width": 1280, "height": 720, "indexes": [2]}],
        [{"name": "page-001.png", "width": 1280, "height": 721, "indexes": [1, 2]}],
    ],
)
async def test_v2_rejects_invalid_index_coverage_and_multi_entry_growth(
    tmp_path, monkeypatch, pages
):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    monkeypatch.setattr(service.worker, "busy", False)

    async def fake_render(_input_path: Path, output_dir: Path, *, version: int):
        for page in pages:
            write_png(output_dir / page["name"], width=page["width"], height=page["height"])
        return {"status": "ok", "pages": pages, "generation": 1}

    monkeypatch.setattr(service.worker, "render", fake_render)
    payload = command_payload()
    if pages[0]["indexes"] == [1, 2]:
        payload["items"].append({**payload["items"][0], "index": 2})
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v2/render",
            files={"payload": ("payload.json", json.dumps(payload), "application/json")},
        )
    assert response.status_code == 500
    assert response.json()["error"] == "invalid_worker_output"


@pytest.mark.asyncio
async def test_output_byte_limit_applies_before_image_decode(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    monkeypatch.setattr(service.worker, "busy", False)
    monkeypatch.setattr(service, "MAX_PAGE_BYTES", 8)

    async def fake_render(_input_path: Path, output_dir: Path, *, version: int):
        (output_dir / "page-001.png").write_bytes(b"not-a-png")
        return {
            "status": "ok",
            "pages": [{"name": "page-001.png", "width": 1280, "height": 720, "indexes": [1]}],
            "generation": 1,
        }

    monkeypatch.setattr(service.worker, "render", fake_render)
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v2/render",
            files={"payload": ("payload.json", json.dumps(command_payload()), "application/json")},
        )
    assert response.status_code == 500
    assert response.json()["error"] == "invalid_worker_output"


@pytest.mark.asyncio
async def test_worker_png_dimensions_are_bounded_before_image_decode(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    monkeypatch.setattr(service.worker, "busy", False)
    huge_header = (
        b"\x89PNG\r\n\x1a\n"
        + b"\x00\x00\x00\rIHDR"
        + (100_000).to_bytes(4, "big")
        + (100_000).to_bytes(4, "big")
        + b"\x08\x06\x00\x00\x00"
    )

    async def fake_render(_input_path: Path, output_dir: Path, *, version: int):
        (output_dir / "page-001.png").write_bytes(huge_header)
        return {
            "status": "ok",
            "pages": [{"name": "page-001.png", "width": 100_000, "height": 100_000, "indexes": [1]}],
            "generation": 1,
        }

    monkeypatch.setattr(service.worker, "render", fake_render)
    monkeypatch.setattr(service.Image, "open", lambda *_args, **_kwargs: pytest.fail("decoded before dimension validation"))
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v2/render",
            files={"payload": ("payload.json", json.dumps(command_payload()), "application/json")},
        )
    assert response.status_code == 500
    assert response.json()["error"] == "invalid_worker_output"


@pytest.mark.asyncio
async def test_preview_is_service_owned_and_cleaned(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    service.worker.ready = True
    observed = {}

    async def fake_render(input_path: Path, output_dir: Path, *, version: int):
        assert version == 1
        payload = json.loads(input_path.read_text(encoding="utf-8"))
        preview = Path(payload["items"][0]["image"])
        observed["preview"] = preview
        assert preview.parent.name == "previews"
        assert preview.name == "preview-001.png"
        assert preview.is_file()
        write_png(output_dir / "page-001.png", width=1320, height=2040)
        return {
            "status": "ok",
            "pages": [{"name": "page-001.png", "width": 1320, "height": 2040, "indexes": [1]}],
            "generation": 3,
        }

    monkeypatch.setattr(service.worker, "render", fake_render)
    image = BytesIO()
    Image.new("RGB", (2, 2), "red").save(image, format="PNG")
    payload = {
        "items": [
            {
                "index": 1,
                "item": {
                    "type": "image_view",
                    "outcome": "success",
                    "display_path": "/caller/path/ignored.png",
                },
                "preview_ref": "sample",
            }
        ]
    }
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v1/render",
            files=[
                ("payload", ("payload.json", json.dumps(payload), "application/json")),
                ("preview.sample", ("caller-name.png", image.getvalue(), "image/png")),
            ],
        )
    assert response.status_code == 200
    assert not observed["preview"].exists()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
async def test_busy_and_media_errors_are_stable(monkeypatch):
    transport = httpx.ASGITransport(app=service.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v1/render",
            content=b"{}",
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 415
    assert response.json()["error"] == "multipart_required"

    monkeypatch.setattr(service.worker, "busy", True)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/v1/renderers/tool-trace/v1/render",
            files={"payload": ("payload.json", json.dumps(command_payload()), "application/json")},
        )
    assert response.status_code == 429
    assert response.json() == {
        "service": "render-service",
        "renderer": "tool-trace",
        "version": 1,
        "error": "busy",
        "retryable": True,
    }


@pytest.mark.asyncio
async def test_worker_timeout_recycles_before_returning_error(tmp_path, monkeypatch):
    class StalledInput:
        def write(self, _data):
            return None

        async def drain(self):
            return None

    class RunningProcess:
        returncode = None
        stdin = StalledInput()

    client = service.WorkerClient()
    client.process = RunningProcess()
    starts = 0

    async def fake_start():
        nonlocal starts
        starts += 1

    monkeypatch.setattr(client, "start", fake_start)
    monkeypatch.setattr(service, "RENDER_TIMEOUT", 0.001)
    with pytest.raises(service.ServiceError) as raised:
        await client.render(
            tmp_path / "input.json", tmp_path / "output", version=1
        )
    assert raised.value.code == "render_timeout"
    assert raised.value.status == 504
    assert raised.value.retryable is True
    assert starts == 1
    assert client.pending == {}


@pytest.mark.asyncio
async def test_worker_broken_pipe_recycles_and_clears_pending(tmp_path, monkeypatch):
    class BrokenInput:
        def write(self, _data):
            raise BrokenPipeError

    class RunningProcess:
        returncode = None
        stdin = BrokenInput()

    client = service.WorkerClient()
    client.process = RunningProcess()
    starts = 0

    async def fake_start():
        nonlocal starts
        starts += 1

    monkeypatch.setattr(client, "start", fake_start)
    with pytest.raises(service.ServiceError) as raised:
        await client.render(tmp_path / "input", tmp_path / "output", version=1)
    assert raised.value.status == 503
    assert raised.value.retryable is True
    assert starts == 1
    assert client.pending == {}


@pytest.mark.asyncio
async def test_active_browser_disconnect_is_retryable(tmp_path, monkeypatch):
    class Input:
        def write(self, _data):
            pass

        async def drain(self):
            pass

    class RunningProcess:
        returncode = None
        stdin = Input()

    client = service.WorkerClient()
    client.process = RunningProcess()
    starts = 0

    async def fake_start():
        nonlocal starts
        starts += 1

    async def complete_pending():
        while not client.pending:
            await asyncio.sleep(0)
        next(iter(client.pending.values())).set_result(
            {"status": "error", "error": "render_failed", "restart": True}
        )

    monkeypatch.setattr(client, "start", fake_start)
    completion = asyncio.create_task(complete_pending())
    with pytest.raises(service.ServiceError) as raised:
        await client.render(tmp_path / "input", tmp_path / "output", version=2)
    await completion
    assert raised.value.status == 503
    assert raised.value.retryable is True
    assert starts == 1
    assert client.pending == {}


@pytest.mark.skipif(
    not REAL_BROWSER,
    reason="set RENDER_SERVICE_REAL_BROWSER_TEST=1 for the bounded Chromium fault test",
)
@pytest.mark.asyncio
async def test_real_browser_disconnect_degrades_health_then_next_render_recovers(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path)
    await service.worker.stop()
    try:
        await service.worker.start()
        assert service.worker.process is not None
        worker_pid = service.worker.process.pid
        first_generation = service.worker.generation

        transport = httpx.ASGITransport(app=service.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json()["browser_generation"] == first_generation

            browser_processes = direct_children(worker_pid)
            assert len(browser_processes) == 1
            os.kill(browser_processes[0], signal.SIGKILL)

            await wait_until(lambda: not service.worker.ready)
            degraded = await client.get("/health")
            assert degraded.status_code == 503
            assert degraded.json() == {
                "status": "not_ready",
                "worker_ready": False,
                "browser_generation": None,
            }
            assert service.worker.process is not None
            assert service.worker.process.pid == worker_pid

            rendered = await client.post(
                "/v1/renderers/tool-trace/v1/render",
                files={
                    "payload": (
                        "payload.json",
                        json.dumps(command_payload()),
                        "application/json",
                    )
                },
            )
            assert rendered.status_code == 200
            assert int(rendered.headers["X-Render-Browser-Generation"]) > first_generation

            recovered = await client.get("/health")
            assert recovered.status_code == 200
            assert recovered.json()["worker_ready"] is True
            assert recovered.json()["browser_generation"] > first_generation
    finally:
        await service.worker.stop()

    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(
    not REAL_BROWSER,
    reason="set RENDER_SERVICE_REAL_BROWSER_TEST=1 for real Chromium layout acceptance",
)
@pytest.mark.asyncio
async def test_real_v2_layout_fits_content_and_grows_one_item(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path / "service-temp")
    service.TEMP_ROOT.mkdir(mode=0o700)
    await service.worker.stop()
    try:
        await service.worker.start()
        def envelope(index: int, command: str, output: str) -> dict:
            return {
                "index": index,
                "item": {
                    "type": "command",
                    "outcome": "success",
                    "duration_ms": 12,
                    "cwd": "/srv/project",
                    "command": command,
                    "output": output,
                },
                "preview_ref": None,
            }

        transport = httpx.ASGITransport(app=service.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            async def render_and_extract(name: str, envelopes: list[dict]):
                response = await client.post(
                    "/v1/renderers/tool-trace/v2/render",
                    files={
                        "payload": (
                            "payload.json",
                            json.dumps({"items": envelopes}),
                            "application/json",
                        )
                    },
                )
                assert response.status_code == 200
                extracted = tmp_path / name
                extracted.mkdir()
                outputs = extract_pages(response.content, extracted)
                with zipfile.ZipFile(BytesIO(response.content)) as archive:
                    manifest = json.loads(archive.read("manifest.json"))
                actual_heights = []
                for path in outputs:
                    with Image.open(path) as image:
                        actual_heights.append(image.height)
                assert [page["height"] for page in manifest["pages"]] == actual_heights
                assert all(page["width"] == 1280 for page in manifest["pages"])
                return manifest

            single = await render_and_extract(
                "controller-single", [envelope(1, "printf hello", "hello")]
            )
            assert single["page_count"] == 1
            assert single["pages"][0]["height"] < 720

            wrapped = await render_and_extract(
                "controller-wrapped",
                [
                    envelope(
                        index,
                        f"python -m worker job-{index} " + "wrapped-argument " * 9,
                        f"completed job {index}",
                    )
                    for index in range(1, 4)
                ],
            )
            assert wrapped["page_count"] == 1
            assert single["pages"][0]["height"] < wrapped["pages"][0]["height"] < 720

            ordinary = await render_and_extract(
                "controller-multi",
                [
                    envelope(
                        index,
                        f"command-{index} --with ordinary arguments",
                        f"ordinary output {index}",
                    )
                    for index in range(1, 9)
                ],
            )
            assert ordinary["page_count"] == 2
            assert all(page["height"] < 720 for page in ordinary["pages"])
            assert ordinary["pages"][-1]["height"] < ordinary["pages"][0]["height"]

            long_single = await render_and_extract(
                "controller-long-single",
                [envelope(1, "long-argument " * 1_100, "long-output " * 1_100)],
            )
            assert long_single["page_count"] == 1
            assert long_single["pages"][0]["height"] < 720

            too_large = command_payload({"command": "x" * (16 * 1024 + 1)})
            rejected = await client.post(
                "/v1/renderers/tool-trace/v2/render",
                files={
                    "payload": (
                        "payload.json",
                        json.dumps(too_large),
                        "application/json",
                    )
                },
            )
            assert rejected.status_code == 413
            assert rejected.json()["error"] == "string_too_large"

        tall_root = tmp_path / "tall"
        tall_root.mkdir()
        tall_output = tall_root / "output"
        tall_output.mkdir()
        tall_input = tall_root / "payload.json"
        tall_input.write_text(
            json.dumps(
                {
                    "title": "codex tool trace",
                    "subtitle": "original order · first-line commands · file paths only",
                    "items": [
                        {
                            "index": 1,
                            "outcome": "success",
                            "command": "one oversized entry " * 120,
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        tall = await service.worker.render(tall_input, tall_output, version=2)
        assert len(tall["pages"]) == 1
        assert tall["pages"][0]["indexes"] == [1]
        assert tall["pages"][0]["width"] == 1280
        assert 720 < tall["pages"][0]["height"] <= 2040

        too_tall_root = tmp_path / "too-tall"
        too_tall_root.mkdir()
        too_tall_output = too_tall_root / "output"
        too_tall_output.mkdir()
        too_tall_input = too_tall_root / "payload.json"
        too_tall_input.write_text(
            json.dumps(
                {
                    "title": "codex tool trace",
                    "subtitle": "original order",
                    "items": [
                        {
                            "index": 1,
                            "outcome": "failure",
                            "command": "one impossible entry " * 500,
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        with pytest.raises(service.ServiceError) as too_tall_error:
            await service.worker.render(too_tall_input, too_tall_output, version=2)
        assert too_tall_error.value.code == "item_too_tall"

        too_many_root = tmp_path / "too-many-pages"
        too_many_root.mkdir()
        too_many_output = too_many_root / "output"
        too_many_output.mkdir()
        too_many_input = too_many_root / "payload.json"
        too_many_input.write_text(
            json.dumps(
                {
                    "title": "codex tool trace",
                    "subtitle": "original order",
                    "items": [
                        {
                            "index": index,
                            "outcome": "success",
                            "command": f"command {index}",
                            "output": f"output {index}",
                        }
                        for index in range(1, 9)
                    ],
                }
            ),
            encoding="utf-8",
        )
        with pytest.raises(service.ServiceError) as too_many_error:
            await service.worker.render(
                too_many_input, too_many_output, version=2, max_pages=1
            )
        assert too_many_error.value.code == "too_many_pages"
    finally:
        await service.worker.stop()


@pytest.mark.skipif(
    not REAL_BROWSER,
    reason="set RENDER_SERVICE_REAL_BROWSER_TEST=1 for real large-batch acceptance",
)
@pytest.mark.asyncio
async def test_real_v2_large_batches_cross_twenty_pages_without_index_loss(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(service, "TEMP_ROOT", tmp_path / "service-temp")
    service.TEMP_ROOT.mkdir(mode=0o700)
    await service.worker.stop()
    original_render = service.worker.render
    captured: dict[int, list[dict]] = {}

    async def capture_render(input_path, output_dir, **kwargs):
        count = len(json.loads(input_path.read_text(encoding="utf-8"))["items"])
        result = await original_render(input_path, output_dir, **kwargs)
        captured[count] = result["pages"]
        return result

    monkeypatch.setattr(service.worker, "render", capture_render)
    try:
        await service.worker.start()
        transport = httpx.ASGITransport(app=service.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            for count in (64, 65, 250, 300, 301):
                started = time.monotonic()
                response = await client.post(
                    "/v1/renderers/tool-trace/v2/render",
                    files={
                        "payload": (
                            "payload.json",
                            json.dumps(
                                representative_payload(count), ensure_ascii=False
                            ),
                            "application/json",
                        )
                    },
                )
                elapsed = time.monotonic() - started
                assert response.status_code == 200
                assert elapsed < service.RENDER_TIMEOUT
                assert len(response.content) < service.MAX_ARCHIVE

                extracted = tmp_path / f"controller-{count}"
                extracted.mkdir()
                outputs = extract_pages(response.content, extracted)
                with zipfile.ZipFile(BytesIO(response.content)) as archive:
                    manifest = json.loads(archive.read("manifest.json"))

                indexes = [
                    index
                    for page in captured[count]
                    for index in page["indexes"]
                ]
                assert indexes == list(range(1, count + 1))
                assert len(outputs) == manifest["page_count"] == len(captured[count])
                if count >= 250:
                    assert manifest["page_count"] > 20
                for position in {0, len(outputs) // 2, len(outputs) - 1}:
                    with Image.open(outputs[position]) as image:
                        assert image.size == (
                            manifest["pages"][position]["width"],
                            manifest["pages"][position]["height"],
                        )
                if count == 301:
                    assert manifest["pages"][-1]["height"] < manifest["pages"][0]["height"]
                else:
                    assert manifest["pages"][-1]["height"] <= manifest["pages"][0]["height"]
    finally:
        await service.worker.stop()
