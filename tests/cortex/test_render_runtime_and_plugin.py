import io
import json
from pathlib import Path
import struct
from zipfile import ZipFile

import pytest

from azimuthd_tools import md_render
from cortex.plugins.isolation import PolicyEvaluator
from cortex.plugins.registry import Registry
from cortex.rendering import cli, runtime


def test_managed_config_explicit_external_and_disabled(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("local runtime inspected despite an explicit configuration")

    monkeypatch.setattr(runtime, "inspect", unexpected)
    for cfg in [{"renderer_url": "http://renderer.test", "renderer_enabled": False},
                {"renderer_enabled": False}]:
        with cli.managed_config(cfg) as seen:
            assert seen is cfg


def test_optional_local_runtime_and_readiness(tmp_path, monkeypatch):
    monkeypatch.delenv('CORTEX_RENDER_RUNTIME_DIR', raising=False)
    root = tmp_path / "render-runtime"
    cfg = {"data_dir": str(tmp_path)}
    assert runtime.runtime_dir(cfg) == root
    assert runtime.inspect(root)["ready"] is False
    with cli.managed_config(cfg) as seen:
        assert seen is cfg
    monkeypatch.setattr(runtime, "healthy", lambda url, **kwargs: url == "https://renderer.test")
    config = dict(cfg, renderer_url="https://renderer.test")
    assert runtime.status(config, root)["healthy"]
    assert cli.diagnostics(config) == ("pass", "configured external renderer is healthy")


def test_registry_operations_are_checked_individually():
    rules = {"person": {"allow": ["markdown-images:send"]},
             "denied": {"allow": ["markdown-images"], "deny": ["markdown-images:send"]}}
    registry = Registry.scan(policy=PolicyEvaluator.model_validate({"controllers": rules}))
    for operation in ("health", "render"):
        assert registry.authorize("md-render", [operation], controller_id="guest", access_tier="public")
    assert registry.authorize("md-render", ["send"], controller_id="person", access_tier="public")
    for person in ("guest", "denied"):
        with pytest.raises(PermissionError):
            registry.authorize("md-render", ["send"], controller_id=person, access_tier="public")


def test_public_or_managed_context_never_uses_arbitrary_url(monkeypatch, tmp_path):
    monkeypatch.setenv("CORTEX_PLUGIN_WORKSPACE", str(tmp_path))
    monkeypatch.setenv("CORTEX_RENDER_URL", "http://override.test")
    monkeypatch.setenv("CORTEX_PUBLISHED_INGRESS", "http://127.0.0.1:1234")
    monkeypatch.setenv("CORTEX_TASK_TOKEN", "test-lease")
    assert md_render.service_url() == ("http://127.0.0.1:1234/markdown-images", True)
    with pytest.raises(ValueError, match="override unavailable"):
        md_render.service_url("http://override.test")
    outside = tmp_path.parent / "not-in-workspace"
    (tmp_path / "link").symlink_to(outside)
    with pytest.raises(ValueError):
        md_render.read_file(outside, 1024)
    with pytest.raises(OSError):
        md_render.read_file(tmp_path / "link", 1024)
    with pytest.raises(ValueError):
        md_render.read_file(tmp_path / "../not-in-workspace", 1024)


def png_and_manifest():
    return (
        md_render.PNG + b"\0\0\0\rIHDR" + struct.pack(">II", 2, 3),
        {"renderer": "markdown", "version": 1, "page_count": 1,
         "pages": [{"number": 1, "name": "page-001.png", "width": 2, "height": 3}]},
    )


@pytest.mark.parametrize("invalid", ["../escaped.png", "missing_manifest", "invalid_png"])
def test_render_archive_rejects_unknown_members_invalid_manifest_and_bad_png(invalid):
    png, manifest = png_and_manifest()
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr("manifest.json", "{}" if invalid == "missing_manifest" else json.dumps(manifest))
        archive.writestr("page-001.png", b"not a PNG" if invalid == "invalid_png" else png)
        if invalid == "../escaped.png":
            archive.writestr(invalid, png)
    with pytest.raises(ValueError):
        md_render.unpack(buffer.getvalue())


def test_send_preserves_queued_pages_and_retry_reuses_paths(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CORTEX_TASK_TOKEN", "test-lease")
    png, manifest = png_and_manifest()
    png2 = "page-002.png"
    manifest["pages"].append(dict(manifest["pages"][0], number=2, name=png2))
    manifest["page_count"] = 2
    fetches, calls = [], []
    def fetch(*args):
        fetches.append(args)
        return manifest, {"page-001.png": png, png2: png}

    def task(path, token, *, data=None, timeout):
        calls.append((path, data))
        if data is not None:
            assert Path(data["parts"][0]["path"]).read_bytes() == png
            return {"delivery_id": data["request_key"].replace(":", "-"), "state": "queued"}
        if len(calls) == 2:
            raise TimeoutError("mock connection lost while queued")
        return {"state": "delivered", "version": 2}

    monkeypatch.setattr(md_render, "fetch", fetch)
    monkeypatch.setattr(md_render, "task_call", task)
    args = ["send", "--service-url", "http://localhost:9000", "--text", "🙂", "--request-key-prefix", "report"]
    assert md_render.main(args) == 3
    receipt = json.loads(capsys.readouterr().err)["receipt"]
    assert len(receipt["pages"]) == 1 and receipt["pages"][0]["state"] == "queued"
    path = Path(calls[0][1]["parts"][0]["path"])
    assert path.is_file()
    args[2] = "http://localhost:9001"  # New ephemeral renderer port after restart.
    assert md_render.main(args) == 0
    final = json.loads(capsys.readouterr().out)
    assert final["state"] == "delivered"
    assert final["pages"][0]["delivery_id"] == receipt["pages"][0]["delivery_id"]
    assert len(fetches) == 1 and calls[0] == calls[2]
    assert not path.exists()


def test_interrupted_page_stage_can_retry_without_touching_unrelated_files(tmp_path, monkeypatch):
    import os

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CORTEX_TASK_TOKEN", "test-lease")
    png, manifest = png_and_manifest()
    monkeypatch.setattr(md_render, "fetch", lambda *args: (manifest, {"page-001.png": png}))
    parent = tmp_path / ".markdown-image-delivery"
    parent.mkdir()
    unrelated = parent / "other.txt"
    unrelated.write_text("keep")
    args = ["send", "--service-url", "http://localhost:9000", "--text", "🙂", "--request-key-prefix", "report"]
    original = md_render.write_new
    child = os.fork()
    if child == 0:
        def stop_after_first_png(fd, name, data):
            original(fd, name, data)
            os._exit(23)
        md_render.write_new = stop_after_first_png
        try:
            md_render.main(args)
        finally:
            os._exit(24)
    _, status = os.waitpid(child, 0)
    assert os.waitstatus_to_exitcode(status) == 23
    staged = list(parent.glob(".stage-*"))
    assert len(staged) == 1 and (staged[0] / "page-001.png").is_file()
    assert not (staged[0] / "manifest.json").exists()
    delivered = []
    def task(path, token, *, data=None, timeout):
        image = Path(data["parts"][0]["path"])
        assert image.read_bytes() == png
        delivered.append(image)
        return {"delivery_id": "test-delivery", "state": "delivered"}

    monkeypatch.setattr(md_render, "task_call", task)
    assert md_render.main(args) == 0
    assert len(delivered) == 1 and not delivered[0].exists()
    assert unrelated.read_text() == "keep" and not list(parent.glob(".stage-*"))


def test_different_send_keys_do_not_wait_for_each_others_confirmation(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CORTEX_TASK_TOKEN", "test-lease")
    png, manifest = png_and_manifest()
    monkeypatch.setattr(md_render, "fetch", lambda *args: (manifest, {"page-001.png": png}))
    waiting, release = Event(), Event()

    def task(path, token, *, data=None, timeout):
        if data:
            key = data["request_key"].split(":")[0]
            return {"delivery_id": key, "state": "queued"}
        if path.endswith("/slow"):
            waiting.set()
            assert release.wait(5)
        return {"state": "delivered", "version": 2}

    def send(key):
        args = SimpleNamespace(wait=20, target_json=None, request_key_prefix=key)
        return md_render.send(args, "http://localhost:9000", False, b"payload", {}, {"pages": []})

    monkeypatch.setattr(md_render, "task_call", task)
    with ThreadPoolExecutor(2) as pool:
        slow = pool.submit(send, "slow")
        try:
            assert waiting.wait(3)
            assert pool.submit(send, "fast").result(timeout=3)["state"] == "delivered"
        finally:
            release.set()
        assert slow.result(timeout=3)["state"] == "delivered"


def test_renderer_port_no_longer_shares_qq_public_default(monkeypatch):
    from cortex.rendering.runtime import renderer_port

    monkeypatch.delenv('CORTEX_RENDER_PORT', raising=False)
    assert renderer_port({}) == 18187
    assert renderer_port({'renderer_port': 19001}) == 19001
    monkeypatch.setenv('CORTEX_RENDER_PORT', '19002')
    assert renderer_port({'renderer_port': 19001}) == 19002
    assert renderer_port({}, 19003) == 19003
