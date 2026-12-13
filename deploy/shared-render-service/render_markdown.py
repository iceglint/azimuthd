"""Render one complete UTF-8 Markdown file; print structured errors verbatim."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from urllib.parse import urlparse
from ipaddress import ip_address


def parse_resource(value: str) -> tuple[str, Path]:
    ref, separator, source = value.partition("=")
    if not separator or not ref or not source:
        raise argparse.ArgumentTypeError("resource must be REF=PATH")
    return ref, Path(source)


def run(args: argparse.Namespace) -> None:
    parsed = urlparse(args.url)
    try:
        local = ip_address(parsed.hostname or "").is_loopback
    except ValueError:
        local = parsed.hostname == "localhost"
    if (parsed.scheme != "http" or parsed.username or parsed.password or parsed.query
            or parsed.fragment or not local):
        raise ValueError("render service URL must be plain HTTP loopback or published ingress")
    payload = {"title": args.title or args.input.stem, "markdown": args.input.read_text(encoding="utf-8")}
    data = json.dumps(payload, ensure_ascii=False).encode()
    if len(data) > 512 * 1024:
        raise ValueError("payload exceeds render service limit")
    # curl is already available to bounded workspaces. This CLI intentionally
    # needs only Python's standard library, independently of host SDK versions.
    with tempfile.TemporaryDirectory(prefix="markdown-request-", dir=Path.cwd()) as temp:
        root = Path(temp)
        request = root / "payload.json"
        request.write_bytes(data)
        response = root / "response"
        command = ["curl", "--silent", "--show-error", "--max-time", "25",
                   "--output", str(response), "--write-out", "%{http_code}",
                   "--form", f"payload=@{request};type=application/json"]
        total = 0
        for index, (ref, source) in enumerate(dict(args.resource).items()):
            if source.is_symlink() or not source.is_file() or source.stat().st_size > 8 * 1024 * 1024:
                raise ValueError("resource must be a bounded regular file")
            content = source.read_bytes()
            total += len(content)
            if total > 32 * 1024 * 1024 or index >= 16:
                raise ValueError("resources exceed render service limit")
            if not ref or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for c in ref):
                raise ValueError("invalid resource reference")
            upload = root / f"resource-{index}"
            upload.write_bytes(content)
            command.extend(["--form", f"resource.{ref}=@{upload};type=application/octet-stream"])
        if local:
            command.extend(["--noproxy", "*"])
        command.append(args.url.rstrip("/") + "/v1/renderers/markdown/v1/render")
        result = subprocess.run(command, capture_output=True, text=True, timeout=30)
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or "render request failed")
        if response.stat().st_size > 32 * 1024 * 1024:
            raise ValueError("render response exceeds service limit")
        body = response.read_bytes()
        if result.stdout.strip() != "200":
            print(body.decode("utf-8", errors="replace"), file=sys.stderr)
            raise SystemExit(2)
        args.output.write_bytes(body)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--title")
    parser.add_argument("--url", default="http://127.0.0.1:8792")
    parser.add_argument("--resource", action="append", type=parse_resource, default=[])
    try:
        run(parser.parse_args())
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(json.dumps({"error": "render_call_failed", "details": str(exc)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(2) from None


if __name__ == "__main__":
    main()
