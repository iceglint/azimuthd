'azimuthd.core.authority.grants.files implementation package: durable atomic writes and media header helpers.'
from __future__ import annotations

import mimetypes
from pathlib import Path
from azimuthd.tools.process.atomic_files import atomic_write_bytes, atomic_write_json, atomic_write_text


from azimuthd.tools.inspection.image_signature import sniff_image_mime_bytes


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
