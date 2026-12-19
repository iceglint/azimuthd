"""Per-attempt media streams for the native Slack and QQ transports."""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import os
from pathlib import Path
import stat
from tempfile import TemporaryFile

from azimuthd.core.authority.assets import SCHEME, AssetService
from azimuthd.core.authority.grant import TurnGrant
from azimuthd.core.authority.grants.files.authority import MediaAuthority, source_file
from azimuthd.core.edge.ports.media_errors import FileError
from azimuthd.core.edge.ports.transport import (
    PREWRITE_ERROR_CODES, PREWRITE_ERRORS, ProviderTransform, error, failure_diagnostics, invoke,
)


@dataclass(frozen=True, slots=True)
class MediaBoundary:
    files: MediaAuthority
    assets: AssetService | None = None
    grant: TurnGrant | None = None
    field: str = ''
    derived: tuple[str, ...] = ()
    workspace_relative_paths: tuple[tuple[str, str], ...] = ()


media_boundary: ContextVar[MediaBoundary | None] = ContextVar('media_boundary', default=None)


def source_size(path: str) -> int:
    """For configured transfer quota accounting without downloading remote bytes."""
    boundary = media_boundary.get()
    if str(path).startswith(SCHEME):
        assets, grant, field = _asset_context(boundary)
        return assets.stat(grant, field, str(path)).size_bytes
    with source(path) as (_, size):
        return size


@contextmanager
def source(path):
    """Yield the native upload's pinned path and size, with no retained asset copy."""
    boundary = media_boundary.get()
    if str(path).startswith(SCHEME):
        assets, grant, field = _asset_context(boundary)
        # Native APIs require a seekable descriptor and a known length.
        # Give a provider-backed object the same ephemeral interface without
        # turning the URI into a shared or durable local bypass.
        with TemporaryFile() as staged:
            with assets.open_stream(grant, field, str(path)) as opened:
                for chunk in opened.chunks():
                    staged.write(chunk)
                size = opened.info.size_bytes
            staged.flush()
            staged.seek(0)
            yield Path(f'/proc/self/fd/{staged.fileno()}'), size
        return
    if boundary is not None:
        authority = boundary.files
        relative = next((raw for canonical, raw in boundary.workspace_relative_paths
                         if canonical == str(path)), None)
        if relative is None and str(path) in boundary.derived:
            authority = MediaAuthority(Path(path).parent)
        with source_file(authority, relative if relative is not None else path) as (opened, size, _):
            yield opened, size
        return
    # Only internal provider work without a task attachment boundary uses this
    # path (e.g. already-owned native files). An asset URI always needs a grant.
    flags = os.O_RDONLY | os.O_NONBLOCK
    fd = os.open(path, flags)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise FileError('regular_file_required')
        yield Path(f'/proc/self/fd/{fd}'), info.st_size
    finally:
        os.close(fd)


def _asset_context(boundary):
    if boundary is None or boundary.assets is None or boundary.grant is None or not boundary.field:
        raise FileError('asset_denied', 403)
    return boundary.assets, boundary.grant, boundary.field
