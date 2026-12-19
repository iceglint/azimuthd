"""Optional loopback renderer lifecycle for standalone installations."""
from contextlib import contextmanager
import fcntl
import logging
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time

from azimuthd.core.capabilities.media.rendering import runtime

log = logging.getLogger(__name__)


def _stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


@contextmanager
def renderer(root, *, port=0):
    info = runtime.inspect(root)
    if not info["ready"]:
        raise RuntimeError("Renderer is not ready; run azimuthctl render setup and install azimuthd[rendering]")
    # Reuse the runtime's single service ownership lock; no port probing race.
    with (root / ".serve.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("A renderer already owns this runtime") from None
        env = runtime.node_environment(info)
        env.update(RENDER_SERVICE_NODE=info["node"], RENDER_SERVICE_CHROMIUM=info["chromium"])
        env.pop("RENDER_SERVICE_PLAYWRIGHT_ENTRYPOINT", None)
        active = root / "active.json"
        # Chromium adds a SingletonSocket suffix subject to the AF_UNIX path limit.
        # Keep only the browser profile and socket in a short private directory;
        # request input/output stays in the configured runtime.
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="az-render-") as browser_tmp, \
                tempfile.TemporaryDirectory(dir=root, prefix="requests-") as temp:
            env["TMPDIR"] = browser_tmp
            env["RENDER_SERVICE_TEMP_ROOT"] = temp
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", port))
                sock.listen()
                url = f"http://127.0.0.1:{sock.getsockname()[1]}"
                fd = sock.fileno()
                proc = subprocess.Popen(
                    [sys.executable, "-m", "uvicorn", 'azimuthd.core.capabilities.media.rendering.service_assets.app:app',
                     "--fd", str(fd), "--log-level", "warning", "--timeout-graceful-shutdown", "4"],
                    pass_fds=(fd,), env=env, start_new_session=True)
            try:
                until = time.monotonic() + 25
                while time.monotonic() < until and proc.poll() is None:
                    if runtime.healthy(url, local=True):
                        break
                    time.sleep(0.15)
                else:
                    raise RuntimeError("Local renderer did not become healthy; check Chromium system dependencies")
                runtime._write_json(active, {"url": url, "pid": proc.pid})
                yield url, proc
            finally:
                try:
                    active.unlink(missing_ok=True)
                finally:
                    _stop(proc)


@contextmanager
def managed_config(config):
    if config.get("renderer_url") or config.get("renderer_enabled") is False:
        yield config
        return
    root = runtime.runtime_dir(config)
    if not runtime.inspect(root)["ready"]:
        yield config
        return
    from contextlib import ExitStack
    with ExitStack() as stack:
        try:
            url, _ = stack.enter_context(renderer(root, port=runtime.renderer_port(config, default=0)))
        except (RuntimeError, OSError, ValueError) as exc:
            log.warning("Rich rendering unavailable: %s", exc)
            yield config
        else:
            yield {**config, "renderer_url": url, "_managed_renderer": True}


@contextmanager
def startup_signals():
    previous = signal.getsignal(signal.SIGTERM)

    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def diagnostics(config, *, root=None):
    info = runtime.status(config, root or runtime.runtime_dir(config))
    if info["mode"] == "disabled":
        return "pass", "local rendering disabled"
    if info["mode"] == "external":
        return (("pass", "configured external renderer is healthy") if info["healthy"] else
                ("warn", "configured external renderer did not report healthy"))
    if not info["ready"]:
        return "warn", "local renderer unavailable; run azimuthctl render setup (install azimuthd[rendering])"
    suffix = "" if info["emoji_state"] == "colrv1" else "; using system Emoji fallback (render setup --emoji-font PATH)"
    return "pass", ("local renderer healthy" if info["healthy"] else "local runtime ready; starts with azimuthctl serve") + suffix


def _configuration(args):
    from azimuthd.core.host.lifecycle.onboarding import _read, config_path, runtime_paths
    file = config_path(args.config)
    cfg = _read(file) if args.config or file.exists() else {}
    if cfg:
        cfg["data_dir"] = str(runtime_paths(file, cfg)[0])
    return cfg


def run(args):
    cfg = _configuration(args)
    root = runtime.runtime_dir(cfg, args.runtime_dir)
    if args.render_command == "setup":
        info = runtime.setup(root, args.chromium, args.emoji_font)
        if not info["ready"]:
            print("Install Python dependencies with pip install 'azimuthd[rendering]'.", file=sys.stderr)
        if info["emoji_state"] != "colrv1":
            print("COLRv1 download unavailable; rerun with --emoji-font PATH. Using system Emoji.", file=sys.stderr)
        return info
    if args.render_command == "status":
        info = runtime.status(cfg, root, port=args.port)
        if args.json:
            return info
        state, detail = diagnostics(cfg, root=root) if args.port is None else (
            "pass" if info["healthy"] else "warn", f"health at {info['service_url']}: {info['healthy']}")
        return f"{state}: {detail}\nRuntime: {root}"
    with startup_signals(), renderer(root, port=runtime.renderer_port(cfg, args.port)) as (url, process):
        print(url, flush=True)
        rc = process.wait()
        if rc:
            raise RuntimeError(f"renderer exited with status {rc}")


def register(sub):
    commands = sub.add_parser("render", help="Set up, run or inspect the local browser renderer").add_subparsers(
        dest="render_command", required=True)
    for name in ("setup", "serve", "status"):
        cmd = commands.add_parser(name)
        cmd.add_argument("--config", type=Path)
        cmd.add_argument("--runtime-dir", type=Path)
        cmd.set_defaults(handler=run, json=False)
        if name == "setup":
            cmd.add_argument("--chromium", type=Path)
            cmd.add_argument("--emoji-font", type=Path)
        else:
            cmd.add_argument("--port", type=int)
        if name == "status":
            cmd.add_argument("--json", action="store_true")
