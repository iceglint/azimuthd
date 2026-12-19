"""Install and discover optional browser assets, independently of the Python wheel."""
from __future__ import annotations

import hashlib
from importlib.util import find_spec
import json
import os
from pathlib import Path
import shutil
import stat
import struct
import subprocess
import tempfile
from urllib.request import urlopen

import httpx

from azimuthd.tools.process.local_config import DEFAULT_RENDER_PORT as DEFAULT_PORT, render_port

from azimuthd.core.edge.ports import paths

SOURCE = Path(__file__).with_name("service_assets")
FONT_NAME = "Noto-COLRv1.ttf"
FONT_SOURCE = "https://raw.githubusercontent.com/googlefonts/noto-emoji/v2.051/fonts/" + FONT_NAME
FONT_MIRROR = "https://cdn.jsdelivr.net/gh/googlefonts/noto-emoji@v2.051/fonts/" + FONT_NAME
FONT_SHA256 = "0ae57fe58645638523ba35f388d93739d292539a9acb84df5700c81b1e1a28d2"
DEPENDENCIES = ("fastapi", "uvicorn", "PIL", "markdown_it", "python_multipart")


def renderer_port(config, override=None, *, default=DEFAULT_PORT):
    return render_port(config, override, default=default, env_port=paths.setting('CORTEX_RENDER_PORT'))


def runtime_dir(config=None, override=None):
    config = config or {}
    data = config.get("data_dir") or paths.resolve_state_dir(config)
    return Path(override or paths.setting("CORTEX_RENDER_RUNTIME_DIR") or
                config.get("renderer_runtime_dir") or Path(data) / "render-runtime").expanduser().resolve()


def emoji_font(path):
    """Check the COLR table version, not the filename or the font family."""
    if not path:
        return False
    try:
        with Path(path).open("rb") as file:
            signature, count = struct.unpack(">4sH", file.read(6))
            if signature not in (b"\0\1\0\0", b"OTTO") or not 1 <= count <= 256:
                return False
            file.seek(12)
            for _ in range(count):
                tag, _, offset, size = struct.unpack(">4sIII", file.read(16))
                if tag == b"COLR" and size >= 34:
                    file.seek(offset)
                    return file.read(2) == b"\0\1"
    except (OSError, struct.error):
        pass
    return False


def read_json(path):
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("expected JSON object")
    return value


def _write_json(path, value):
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, indent=2)
            stream.write("\n")
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def _executable(path):
    return bool(path and Path(path).is_file() and os.access(path, os.X_OK))


def inspect(root):
    root = Path(root)
    try:
        current = read_json(root / "runtime.json")
    except (OSError, ValueError):
        current = {}
    node = paths.setting("RENDER_SERVICE_NODE") or current.get("node")
    chromium = paths.setting("RENDER_SERVICE_CHROMIUM") or current.get("chromium")
    font = paths.setting("RENDER_SERVICE_EMOJI_FONT") or current.get("emoji_font")
    modules = root / "node_modules"
    pinned = read_json(SOURCE / "package.json")["dependencies"]
    versions = {}
    for package, version in pinned.items():
        try:
            actual = read_json(modules / package / "package.json").get("version")
        except (OSError, ValueError):
            actual = None
        versions[package] = {"installed": actual, "required": version}
    python_missing = [p for p in DEPENDENCIES if find_spec(p) is None]
    sources = all((SOURCE / name).is_file() for name in
                  ("app.py", "worker.js", "markdown.js", "daily_report.js", "fonts.js", "package-lock.json"))
    font_ready = emoji_font(font)
    return dict(
        ready=bool(sources and _executable(node) and _executable(chromium)
                   and not python_missing and all(v["installed"] == v["required"] for v in versions.values())),
        installed=bool(current), runtime_dir=str(root), source_root=str(SOURCE), sources=sources,
        node=node, node_version=current.get("node_version"), chromium=chromium,
        chromium_version=current.get("chromium_version"),
        node_modules=str(modules), dependencies=versions, python_missing=python_missing,
        emoji_font=font if font_ready else None,
        emoji_state="colrv1" if font_ready else "system_fallback",
    )


def _font_setup(root, supplied):
    path = root / FONT_NAME
    if supplied:
        path = Path(supplied).expanduser().resolve()
        if not emoji_font(path):
            raise ValueError("--emoji-font must point to a Noto Color Emoji COLRv1 TTF file")
        return str(path)
    if emoji_font(path) and hashlib.sha256(path.read_bytes()).hexdigest() == FONT_SHA256:
        return str(path)
    for url in (FONT_SOURCE, FONT_MIRROR):
        try:
            with urlopen(url, timeout=12) as response:
                body = response.read(8 * 1024 * 1024 + 1)
            if hashlib.sha256(body).hexdigest() == FONT_SHA256:
                with tempfile.NamedTemporaryFile(dir=root, delete=False) as tmp:
                    tmp.write(body)
                os.replace(tmp.name, path)
                if emoji_font(path):
                    return str(path)
        except OSError:
            continue
    return None


def _version(executable):
    return subprocess.check_output([executable, "--version"], text=True, timeout=10).strip()


def setup(root, chromium=None, font=None):
    node = paths.setting("RENDER_SERVICE_NODE") or shutil.which("node")
    npm = shutil.which("npm")
    if not _executable(node) or not npm:
        raise RuntimeError("Install Node.js >=22.12 and npm, then rerun render setup")
    node_version = _version(node)
    if tuple(map(int, node_version.lstrip("v").split(".")[:2])) < (22, 12):
        raise RuntimeError("Node.js >=22.12 is required; use RENDER_SERVICE_NODE to select it")
    _version(npm)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    state = inspect(root)
    env = {**os.environ, "PATH": str(Path(node).parent) + os.pathsep + os.environ.get("PATH", os.defpath),
           "PLAYWRIGHT_BROWSERS_PATH": str(root / "browsers")}
    for name in ("package.json", "package-lock.json"):
        shutil.copyfile(SOURCE / name, root / name)
    browser = chromium or paths.setting("RENDER_SERVICE_CHROMIUM")
    try:
        if not all(v["installed"] == v["required"] for v in state["dependencies"].values()):
            subprocess.run([npm, "ci", "--ignore-scripts", "--no-audit", "--no-fund"],
                           cwd=root, env=env, check=True)
        if not browser and _executable(state["chromium"]) and state["ready"]:
            browser = state["chromium"]
        if not browser:
            subprocess.run([node, str(root / "node_modules/playwright-core/cli.js"), "install", "chromium",
                            "--no-shell"], cwd=root, env=env, check=True)
            browser = subprocess.check_output(
                [node, "-p", "require('playwright-core').chromium.executablePath()"],
                cwd=root, env=env, text=True).strip()
    except subprocess.CalledProcessError as exc:
        raise RuntimeError("Dependency setup failed; check npm access/cache and use --chromium PATH "
                           "to reuse an installed Chromium") from exc
    browser = str(Path(browser).expanduser().absolute())
    if not _executable(browser):
        raise ValueError("Chromium must be an executable file; pass --chromium PATH")
    actual_font = _font_setup(root, font or paths.setting("RENDER_SERVICE_EMOJI_FONT") or state["emoji_font"])
    _write_json(root / "runtime.json", dict(
        node=str(Path(node).absolute()), node_version=node_version,
        chromium=browser, chromium_version=_version(browser), node_modules=str(root / "node_modules"),
        playwright=read_json(root / "node_modules/playwright-core/package.json")["version"],
        emoji_font=actual_font))
    return inspect(root)


def node_environment(info):
    env = dict(os.environ)
    env["NODE_PATH"] = info["node_modules"]
    if info["emoji_font"]:
        env["RENDER_SERVICE_EMOJI_FONT"] = info["emoji_font"]
    else:
        env.pop("RENDER_SERVICE_EMOJI_FONT", None)
    return env


def healthy(url, *, local=False):
    try:
        with httpx.Client(trust_env=False, timeout=0.8) as client:
            response = client.get(url.rstrip("/") + "/health")
            body = response.json()
            return response.is_success and (body.get("worker_ready") is True or
                                            (not local and body.get("ok") is True))
    except (httpx.HTTPError, ValueError, AttributeError):
        return False


def managed_url(config):
    """Resolve only a renderer that published ownership for this data directory."""
    if not config.get('onboarding_preset') or config.get('renderer_enabled') is False:
        return None
    try:
        active = read_json(runtime_dir(config) / "active.json")
        url, pid = active['url'], active['pid']
        if type(pid) is not int or pid <= 0 or url != f"http://127.0.0.1:{renderer_port(config)}":
            return None
        os.kill(pid, 0)
        return url
    except (KeyError, OSError, ValueError, TypeError, OverflowError):
        return None


def status(config, root, *, port=None):
    info = inspect(root)
    external = config.get("renderer_url")
    disabled = config.get("renderer_enabled") is False and not external
    try:
        active = read_json(root / "active.json").get("url")
    except (OSError, ValueError):
        active = None
    url = external or (None if disabled else active or f"http://127.0.0.1:{renderer_port(config, port)}")
    return {**info, "mode": "external" if external else "disabled" if disabled else "local",
            "service_url": url, "healthy": bool(url and healthy(url, local=not external))}
