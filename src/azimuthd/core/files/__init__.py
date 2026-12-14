"""azimuthd.core.files implementation package: durable atomic writes and media header helpers."""
from __future__ import annotations

import json, mimetypes, os, tempfile
from pathlib import Path
from typing import Any


def atomic_write_bytes(
    path: Path | str, data: bytes, *, mode: int = 0o644, preserve_mode: bool = True, fsync_dir: bool = True
) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    eff_mode = (target.stat().st_mode & 0o777) if (preserve_mode and target.exists()) else mode
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            os.fchmod(stream.fileno(), eff_mode)
        os.replace(tmp_name, target)
        if fsync_dir:
            dir_fd = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def atomic_write_text(
    path: Path | str, value: str, *, mode: int = 0o644, preserve_mode: bool = True, fsync_dir: bool = True
) -> None:
    atomic_write_bytes(path, value.encode("utf-8"), mode=mode, preserve_mode=preserve_mode, fsync_dir=fsync_dir)


def atomic_write_json(
    path: Path | str, payload: Any, *, mode: int = 0o644, preserve_mode: bool = True,
    fsync_dir: bool = True, indent: int | None = 2, sort_keys: bool = False, allow_nan: bool = True,
) -> None:
    raw = json.dumps(payload, ensure_ascii=False, indent=indent, sort_keys=sort_keys, allow_nan=allow_nan) + "\n"
    atomic_write_text(path, raw, mode=mode, preserve_mode=preserve_mode, fsync_dir=fsync_dir)


def sniff_image_mime_bytes(header: bytes) -> str:
    if header.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if header.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if header.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(header) >= 12 and header[:4] == b"RIFF" and header[8:12] == b"WEBP":
        return "image/webp"
    if header.startswith(b"BM"):
        return "image/bmp"
    if header.startswith((b"II*\x00", b"MM\x00*")):
        return "image/tiff"
    return ""


def sniff_image_mime_path(path: Path | str, *, allow_missing: bool = True) -> str:
    target = Path(path)
    try:
        with target.open("rb") as source:
            header = source.read(32)
    except OSError:
        if not allow_missing:
            raise
        return ""
    detected = sniff_image_mime_bytes(header)
    if detected:
        return detected
    guessed = mimetypes.guess_type(target.name)[0] or ""
    return guessed if guessed.startswith("image/") else ""
