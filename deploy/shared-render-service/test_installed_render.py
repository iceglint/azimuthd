"""Installed-wheel smoke: real local renderer, fake Task API, no IM credentials."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
from threading import Thread
import time
from urllib.request import urlopen

import pytest


WHEEL = os.environ.get("AZIMUTH_RENDER_WHEEL_BIN")
RUNTIME = os.environ.get("AZIMUTH_RENDER_SMOKE_RUNTIME")
pytestmark = pytest.mark.skipif(not (WHEEL and RUNTIME), reason="requires a clean wheel and a set-up runtime")


@contextmanager
def running(cmd, env, cwd, url, log):
    with log.open("w") as stream:
        process = subprocess.Popen(cmd, env=env, cwd=cwd, stdout=stream, stderr=stream)
        try:
            deadline = time.monotonic() + 35
            while time.monotonic() < deadline and process.poll() is None:
                try:
                    with urlopen(url + "/health", timeout=0.5) as health:
                        assert health.status == 200
                    break
                except OSError:
                    time.sleep(0.15)
            else:
                raise AssertionError(log.read_text())
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_installed_console_end_to_end(tmp_path):
    # Exclude source imports, existing Cortex leases/configuration and ambient
    # proxy settings. Every delivery endpoint is the test's own HTTP server.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("CORTEX_", "RENDER_SERVICE_", "PYTHON", "AZIMUTH_"))
           and k.lower() not in {"http_proxy", "https_proxy", "all_proxy"}}
    env.update(CORTEX_DATA_DIR=str(tmp_path / "state"), CORTEX_RENDER_RUNTIME_DIR=RUNTIME,
               HOME=str(tmp_path), NO_PROXY="*")
    cli = str(Path(WHEEL) / "azimuthctl")

    def call(exe, *args, extra=None):
        proc = subprocess.run([str(Path(WHEEL) / exe), *map(str, args)], cwd=tmp_path,
                              env={**env, **(extra or {})}, capture_output=True, text=True, timeout=35)
        assert proc.returncode == 0, proc.stderr + proc.stdout
        return proc.stdout

    for cmd in ("md-render", "azimuth-md-render"):
        assert "{health,render,send}" in call(cmd, "--help")
    core_port = available_port()
    core = f"http://127.0.0.1:{core_port}"
    initialized = json.loads(call("azimuthctl", "init", "--api-url", core, "--json"))
    assert initialized["ok"]
    cards = tmp_path / "state/workspace/.cortex/plugins"
    assert len(list(cards.glob("*.md"))) == 10 and (cards / "markdown-images.md").is_file()
    config = tmp_path / "state/config.json"
    saved = config.read_text()
    assert json.loads(call("azimuthctl", "render", "status", "--json"))["ready"]
    empty_runtime = {"CORTEX_RENDER_RUNTIME_DIR": str(tmp_path / "missing")}
    with running([cli, "serve"], {**env, **empty_runtime}, tmp_path, core, tmp_path / "text.log"):
        assert not json.loads(call("azimuthctl", "render", "status", "--json", extra=empty_runtime))["ready"]
    chat = json.loads(call("azimuthctl", "chat", "--once", "ping", "--json", extra=empty_runtime))
    assert chat["ok"] and chat["text"].endswith("ping") and chat["receipts"][0]["confirmed"]
    assert not (tmp_path / "missing").exists()
    for overrides, expected in (({"renderer_enabled": False}, "disabled"),
                                ({"renderer_url": core, "renderer_enabled": False}, "external")):
        config.write_text(json.dumps({**json.loads(saved), **overrides}))
        with running([cli, "serve"], env, tmp_path, core, tmp_path / (expected + ".log")):
            info = json.loads(call("azimuthctl", "render", "status", "--json"))
            assert info["mode"] == expected and not (Path(RUNTIME) / "active.json").exists()
    config.write_text(saved)

    sent, checked = [], []
    parent = tmp_path

    class Task(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def answer(self, body, status=200):
            self.send_response(status)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def do_POST(self):
            assert self.path == "/cortex/v1/send" and self.headers["X-Cortex-Task"] == "renderer-smoke"
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            image = Path(body["parts"][0]["path"])
            assert image.is_relative_to(parent) and image.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
            sent.append((body["request_key"], image))
            self.answer({"delivery_id": f"mock-{len(sent)}", "state": "queued"}, 202)

        def do_GET(self):
            assert self.headers["X-Cortex-Task"] == "renderer-smoke"
            checked.append(self.path)
            self.answer({"state": "delivered", "version": 2})

    mock = ThreadingHTTPServer(("127.0.0.1", 0), Task)
    thread = Thread(target=mock.serve_forever, daemon=True)
    thread.start()
    try:
        with running([cli, "serve"], env, tmp_path, core, tmp_path / "core.log"):
            status = json.loads(call("azimuthctl", "render", "status", "--json"))
            assert status["mode"] == "local" and status["healthy"] and status["emoji_state"] == "colrv1"
            assert json.loads(call("azimuthctl", "doctor", "--json"))["ok"]
            assert json.loads(call("md-render", "health"))["worker_ready"]
            report = r"😀 😂 ⚡ ⚠ ⚠️ 1️⃣ 0123456789 # * → 中文 $\frac{x}{2}$" + "\n\n```mermaid\nflowchart LR\nA --> B\n```"
            result = json.loads(call("md-render", "render", "--text", report, "-o", tmp_path / "rendered"))
            assert result["evidence"]["text_preserved"] and result["evidence"]["math_preserved"]
            assert len(result["evidence"]["mermaid_boxes"]) == 1
            for entry in result["image_paths"]:
                assert Path(entry).read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
            lease = {"CORTEX_API_BASE_URL": f"http://127.0.0.1:{mock.server_port}",
                     "CORTEX_TASK_TOKEN": "renderer-smoke"}
            receipt = json.loads(call("md-render", "send", "--text", report, "--request-key-prefix", "isolation",
                                      extra=lease))
            assert sent and checked and receipt["state"] == "delivered"
            assert checked == ["/cortex/v1/status/" + page["delivery_id"] for page in receipt["pages"]]
            assert all(not file.exists() for _, file in sent)
            url = status["service_url"]
        assert not (Path(RUNTIME) / "active.json").exists()
        with pytest.raises(OSError):
            urlopen(url + "/health", timeout=0.5)
    finally:
        mock.shutdown()
        thread.join(timeout=2)
        mock.server_close()
