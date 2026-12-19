"""Standalone Markdown renderer client and task-bound page delivery."""
from __future__ import annotations

from azimuthd.tools.process.environment import env_value, host_tools_available
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import stat
import struct
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import uuid4
from zipfile import BadZipFile, ZipFile

from azimuthd.tools.process import local_config

MIB = 1024 * 1024
MAX_ARCHIVE = 32 * MIB
MAX_MARKDOWN = 512 * 1024
PNG = b"\x89PNG\r\n\x1a\n"
DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
TERMINAL = {"delivered", "delivery_failed"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def workspace():
    return os.environ.get("AZIMUTH_PLUGIN_WORKSPACE")


def restricted():
    return not host_tools_available()


def managed_proxy():
    return env_value("AZIMUTH_TASK_HTTP_PROXY") == "managed"


def clean_url(url):
    parts = urlsplit(url)
    if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None
            or parts.query or parts.fragment or any(ord(c) <= 32 for c in url)):
        raise ValueError("Expected an HTTP(S) service URL without credentials, query or fragment")
    return url.rstrip("/")


def service_url(override=None):
    if restricted() or managed_proxy():
        if override:
            raise ValueError("Service override unavailable in this context")
        ingress = env_value("AZIMUTH_PUBLISHED_INGRESS")
        if not ingress or not env_value("AZIMUTH_TASK_TOKEN"):
            raise ValueError("This task has no published render service or active task lease")
        return clean_url(ingress) + "/markdown-images", True
    if url := override or env_value("AZIMUTH_RENDER_URL"):
        return clean_url(url), False
    _, cfg = local_config.read_config(strict=True)
    if url := cfg.get("renderer_url"):
        return clean_url(url), False
    if cfg.get("renderer_enabled") is False:
        raise ValueError("Local rendering is disabled")
    runtime = Path(env_value("AZIMUTH_RENDER_RUNTIME_DIR") or cfg.get("renderer_runtime_dir") or
                   local_config.data_dir() / "render-runtime").expanduser()
    try:
        active = json.loads((runtime / "active.json").read_text())
        return clean_url(active["url"]), False
    except FileNotFoundError:
        port = local_config.render_port(cfg, env_port=env_value('AZIMUTH_RENDER_PORT'))
        return f"http://127.0.0.1:{port}", False


def call(url, *, token=None, body=None, kind=None, limit=MIB, timeout=60):
    req = Request(url, data=body, headers={"Content-Type": kind} if kind else {})
    if token:
        req.add_unredirected_header("X-Azimuth-Task", token)
    if managed_proxy() and not workspace():
        proxy = urlsplit(os.environ.get("http_proxy") or os.environ.get("HTTP_PROXY") or "")
        if proxy.scheme != "http" or not proxy.hostname or not proxy.port:
            raise ValueError("Managed task proxy unavailable")
        req.set_proxy(proxy.netloc, proxy.scheme)
    with build_opener(ProxyHandler({}), NoRedirect()).open(req, timeout=timeout) as response:
        data = response.read(limit + 1)
        if len(data) > limit:
            raise ValueError("Service response exceeds the size limit")
        return data


def local_path(path):
    path = Path(path)
    if ".." in path.parts:
        if restricted():
            raise ValueError("Path must stay inside the workspace")
        return path.expanduser().resolve()
    if not restricted():
        return path.expanduser().absolute()
    root = Path(workspace() or Path.cwd()).resolve(strict=True)
    path = path if path.is_absolute() else root / path
    if not path.is_relative_to(root):
        raise ValueError("Path must stay inside the workspace")
    return path


@contextmanager
def directory(path, *, create=False):
    path = local_path(path)
    base = Path(workspace() or Path.cwd()).resolve() if restricted() else Path(path.anchor)
    fd = os.open(base, DIR_FLAGS)
    try:
        for component in path.relative_to(base).parts:
            if create:
                try:
                    os.mkdir(component, 0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(component, DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def read_file(path, limit):
    path = local_path(path)
    with directory(path.parent) as fd, os.fdopen(os.open(
            path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd), "rb") as file:
        meta = os.fstat(file.fileno())
        if not stat.S_ISREG(meta.st_mode) or (restricted() and meta.st_nlink != 1):
            raise ValueError("Expected a regular workspace file")
        data = file.read(limit + 1)
        if len(data) > limit:
            raise ValueError("Input exceeds the size limit")
        return data


def multipart(payload, resources):
    boundary = "azimuth-" + uuid4().hex
    files = [("payload", "payload.json", "application/json", payload)]
    files.extend((f"resource.{ref}", "resource", "application/octet-stream", raw)
                 for ref, raw in resources.items())
    chunks = []
    for key, name, mime, raw in files:
        chunks.extend((f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"; filename="{name}"\r\n'
                       f'Content-Type: {mime}\r\n\r\n'.encode(), raw, b"\r\n"))
    chunks.append(f"--{boundary}--\r\n".encode())
    return b"".join(chunks), "multipart/form-data; boundary=" + boundary


def manifest_names(manifest):
    if not isinstance(manifest, dict) or manifest.get("renderer") != "markdown" or manifest.get("version") != 1:
        raise ValueError("Invalid Markdown render manifest")
    pages = manifest.get("pages")
    if not isinstance(pages, list) or not 1 <= len(pages) <= 256 or manifest.get("page_count") != len(pages):
        raise ValueError("Invalid Markdown page count")
    names = []
    for index, page in enumerate(pages, 1):
        name = f"page-{index:03d}.png"
        if not isinstance(page, dict) or page.get("name") != name or page.get("number") != index:
            raise ValueError("Invalid Markdown page order")
        names.append(name)
    return names


def verify_png(raw, page):
    if (len(raw) < 24 or raw[:16] != PNG + b"\0\0\0\rIHDR"
            or struct.unpack(">II", raw[16:24]) != (page.get("width"), page.get("height"))):
        raise ValueError("Invalid render PNG or dimensions")


def unpack(raw):
    with ZipFile(io.BytesIO(raw)) as archive:
        files = archive.infolist()
        if (sum(i.file_size for i in files) > MAX_ARCHIVE + 256 * 1024 or
                any(stat.S_ISLNK(i.external_attr >> 16) for i in files)):
            raise ValueError("Invalid or oversized render archive")
        meta = archive.getinfo("manifest.json")
        if meta.file_size > 256 * 1024:
            raise ValueError("Invalid or oversized render manifest")
        manifest = json.loads(archive.read(meta))
        names = manifest_names(manifest)
        if sorted(i.filename for i in files) != sorted(["manifest.json", *names]):
            raise ValueError("Unexpected render archive members")
        images = {}
        for name, page in zip(names, manifest["pages"], strict=True):
            item = archive.getinfo(name)
            if item.file_size > 16 * MIB:
                raise ValueError("Rendered PNG exceeds size limit")
            png = archive.read(item)
            verify_png(png, page)
            images[name] = png
        return manifest, images


def fetch(root, via_ingress, payload, resources):
    body, kind = multipart(payload, resources)
    return unpack(call(root + "/v1/renderers/markdown/v1/render", body=body, kind=kind, limit=MAX_ARCHIVE,
                       token=env_value("AZIMUTH_TASK_TOKEN") if via_ingress else None))


def write_new(fd, name, raw):
    with os.fdopen(os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600,
                           dir_fd=fd), "wb") as file:
        file.write(raw)


def save(fd, manifest, images):
    names = [*images, "manifest.json"]
    if set(names).intersection(os.listdir(fd)):
        raise FileExistsError("Output already exists; select a separate directory")
    for name, raw in images.items():
        write_new(fd, name, raw)
    write_new(fd, "manifest.json", json.dumps(manifest, ensure_ascii=False).encode())


def request_inputs(args):
    file = args.filename or args.file
    if sum((bool(file), args.text is not None, args.stdin)) != 1 or (args.filename and args.file):
        raise ValueError("Specify exactly one Markdown file, --text, or --stdin")
    raw = (read_file(file, MAX_MARKDOWN) if file else sys.stdin.buffer.read(MAX_MARKDOWN + 1)
           if args.stdin else args.text.encode())
    if len(raw) > MAX_MARKDOWN:
        raise ValueError("Markdown exceeds size limit")
    payload = json.dumps({"markdown": raw.decode(), "layout": args.layout,
                          "title": args.title or (file.stem if file else "Markdown")}, ensure_ascii=False).encode()
    if len(payload) > MAX_MARKDOWN:
        raise ValueError("Encoded Markdown payload exceeds the renderer's 512 KiB limit")
    resources, size = {}, 0
    for entry in args.resource:
        ref, sep, filename = entry.partition("=")
        if not sep or not filename or not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", ref) or ref in resources:
            raise ValueError("Use --resource REF=PATH with unique references")
        if len(resources) >= 16:
            raise ValueError("At most 16 image resources are supported")
        raw = read_file(filename, min(8 * MIB, 32 * MIB - size))
        resources[ref] = raw
        size += len(raw)
    return payload, resources


def task_call(path, token, *, data=None, timeout=10):
    if workspace():
        # A bridged command runs on the host and gets the scoped listener,
        # not the workspace's socket proxy or the unrestricted task endpoint.
        base = os.environ.get("AZIMUTH_TASK_API_URL")
        if (not base or not re.fullmatch(r"http://(?:127\.0\.0\.1|localhost|\[::1\]):[0-9]+/?", base)
                or not urlsplit(base).port):
            raise ValueError("Expected a loopback task listener")
    else:
        base = os.environ.get("AZIMUTH_TASK_API_URL", "http://127.0.0.1:18184")
    return json.loads(call(clean_url(base) + path, token=token, timeout=timeout,
                           body=json.dumps(data).encode() if data is not None else None,
                           kind="application/json" if data is not None else None))


def discard_stage(parent_fd, name):
    """Remove only renderer outputs in a stage belonging to this delivery."""
    try:
        fd = os.open(name, DIR_FLAGS, dir_fd=parent_fd)
    except (FileNotFoundError, NotADirectoryError):
        return
    try:
        for member in os.listdir(fd):
            if member == "manifest.json" or re.fullmatch(r"page-[0-9]{3}\.png", member):
                try:
                    os.unlink(member, dir_fd=fd)
                except (FileNotFoundError, IsADirectoryError):
                    pass
        if not os.listdir(fd):
            os.rmdir(name, dir_fd=parent_fd)
    finally:
        os.close(fd)


def stage_pages(parent_fd, dest, root, ingress, payload, resources):
    manifest, images = fetch(root, ingress, payload, resources)
    stage = f".stage-{dest}-{uuid4().hex}"
    os.mkdir(stage, 0o700, dir_fd=parent_fd)
    try:
        fd = os.open(stage, DIR_FLAGS, dir_fd=parent_fd)
        try:
            save(fd, manifest, images)
        finally:
            os.close(fd)
        os.rename(stage, dest, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
    finally:
        discard_stage(parent_fd, stage)


@contextmanager
def send_lock(parent_fd, name):
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(f".lock-{name}", flags, 0o600, dir_fd=parent_fd)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("Invalid delivery lock")
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def send(args, root, ingress, payload, resources, receipt):
    token = env_value("AZIMUTH_TASK_TOKEN")
    if not token:
        raise ValueError("An active task lease (AZIMUTH_TASK_TOKEN) is required")
    if not math.isfinite(args.wait) or args.wait <= 0:
        raise ValueError("--wait must be positive")
    target = json.loads(args.target_json) if args.target_json else None
    if target is not None and (restricted() or managed_proxy() or not isinstance(target, dict)):
        raise ValueError("Explicit target is unavailable or invalid")
    key = args.request_key_prefix or "markdown-send:" + uuid4().hex
    if not re.fullmatch(r"[\w:.-]{1,100}", key, flags=re.ASCII):
        raise ValueError("Invalid request key prefix")
    receipt["request_key_prefix"] = key
    # Egress matches retries on original attachment path as well as request key.
    digest = hashlib.sha256(json.dumps([key, target], sort_keys=True).encode() + payload)
    for name, raw in sorted(resources.items()):
        digest.update(f"{name}={len(raw)}:".encode() + raw)
    parent = local_path((Path(workspace()) if workspace() else Path.cwd()) / ".markdown-image-delivery")
    dest = parent / digest.hexdigest()[:32]
    with directory(parent, create=True) as parent_fd, send_lock(parent_fd, dest.name):
        # Reclaim incomplete stages from interrupted attempts of this logical delivery only.
        stage_prefix = f".stage-{dest.name}-"
        for staged in os.listdir(parent_fd):
            if re.fullmatch(re.escape(stage_prefix) + "[0-9a-f]{32}", staged):
                discard_stage(parent_fd, staged)
        manifest_file = dest / "manifest.json"
        try:
            manifest = json.loads(read_file(manifest_file, 256 * 1024))
        except FileNotFoundError:
            stage_pages(parent_fd, dest.name, root, ingress, payload, resources)
            manifest = json.loads(read_file(manifest_file, 256 * 1024))
        names = manifest_names(manifest)
        receipt.update(page_count=len(names), directory=str(dest))
        deadline = time.monotonic() + args.wait
        for index, (name, page_data) in enumerate(zip(names, manifest["pages"], strict=True), 1):
            path = dest / name
            verify_png(read_file(path, 16 * MIB), page_data)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Delivery wait elapsed before next page submission")
            page = dict(page=index, delivery_id=None, state="submission_unknown")
            receipt["pages"].append(page)
            request = dict(mode="display", request_key=f"{key}:page:{index}",
                           parts=[{"kind": "image", "path": str(path)}])
            if target is not None:
                request["target"] = target
            try:
                initial = task_call("/v1/send", token, data=request, timeout=min(remaining, 10))
            except HTTPError as exc:
                if exc.code in {400, 401, 403, 409, 410, 413, 422}:
                    page["state"] = "submission_rejected"
                raise
            delivery = initial["delivery_id"]
            if not isinstance(delivery, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", delivery):
                raise ValueError("Invalid task delivery ID")
            state = initial["state"]
            page.update(delivery_id=delivery, state=state)
            version = None
            while state not in TERMINAL:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Page delivery not yet confirmed")
                wait = min(20, int(remaining))
                query = "?" + urlencode({"version": version, "wait": wait}) if version is not None else ""
                status = task_call("/v1/status/" + delivery + query, token, timeout=min(remaining, wait + 1))
                version, state = status["version"], status["state"]
                page["state"] = state
            if state != "delivered":
                raise ValueError("Page delivery failed; remaining pages not submitted")
        receipt["state"] = "delivered"
        retired = stage_prefix + uuid4().hex
        os.rename(dest.name, retired, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        discard_stage(parent_fd, retired)
        receipt.pop("directory", None)
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("health", "render", "send"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--service-url")
        if name == "health":
            continue
        cmd.add_argument("filename", nargs="?", type=Path)
        cmd.add_argument("--file", type=Path)
        cmd.add_argument("--text", "--markdown")
        cmd.add_argument("--stdin", action="store_true")
        cmd.add_argument("--title")
        cmd.add_argument("--layout", choices=("portrait", "landscape"), default="portrait")
        cmd.add_argument("--resource", action="append", default=[], metavar="REF=PATH")
        if name == "render":
            cmd.add_argument("-o", "--output-dir", type=Path, required=True)
        else:
            cmd.add_argument("--request-key-prefix")
            cmd.add_argument("--target-json")
            cmd.add_argument("--wait", type=float, default=30)
    args = parser.parse_args(argv)
    receipt = dict(state="incomplete", page_count=0, pages=[])
    try:
        root, ingress = service_url(args.service_url)
        if args.cmd == "health":
            result = json.loads(call(root + "/health", timeout=5,
                                     token=env_value("AZIMUTH_TASK_TOKEN") if ingress else None))
        else:
            payload, resources = request_inputs(args)
            if args.cmd == "render":
                manifest, images = fetch(root, ingress, payload, resources)
                dest = local_path(args.output_dir)
                with directory(dest, create=True) as fd:
                    save(fd, manifest, images)
                result = {**manifest, "manifest_path": str(dest / "manifest.json"),
                          "image_paths": [str(dest / name) for name in images]}
            else:
                result = send(args, root, ingress, payload, resources, receipt)
    except (OSError, ValueError, TypeError, KeyError, BadZipFile, RuntimeError, NotImplementedError) as exc:
        code = exc.code if isinstance(exc, HTTPError) else None
        # Do not return proxy response bodies or host filesystem paths to a public caller.
        detail = "Operation failed" if restricted() else str(exc)
        print(json.dumps({"error": detail, "http_status": code,
                          **({"receipt": receipt} if args.cmd == "send" else {})}), file=sys.stderr)
        return 3 if isinstance(exc, OSError) else 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
