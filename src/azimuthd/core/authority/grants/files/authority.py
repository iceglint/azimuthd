"""Pinned local file access using only the bound filesystem grant."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from io import BytesIO
import os
from pathlib import Path
import stat

from azimuthd.core.authority.grant import Audience, TurnGrant
from azimuthd.core.edge.ports.media_errors import FileError, PlatformRejected
from azimuthd.core.edge.ports import harness_registry
from azimuthd.tools.inspection.image_signature import sniff_image_mime_bytes


def open_nofollow(path, *, directory=False):
    """Open each component relative to its pinned parent, including trusted roots."""
    if path.anchor != '/' or '..' in path.parts:
        raise ValueError('expected absolute path without traversal')
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    try:
        for index, part in enumerate(path.parts[1:], 1):
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            if directory or index < len(path.parts) - 1:
                flags |= os.O_DIRECTORY
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def generated_name(name):
    return not name.startswith('.') and Path(name).suffix.lower() in {
        '.jpg', '.jpeg', '.png', '.webp', '.gif', '.bmp', '.tif', '.tiff'}


def generated_image(fd):
    """Decode from the pinned file without moving the transport's read offset."""
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or not 0 < info.st_size <= 32 * 1024 * 1024):
            return False
        with BytesIO() as data:
            while data.tell() < info.st_size:
                offset = data.tell()
                chunk = os.pread(fd, min(1024 * 1024, info.st_size - offset), offset)
                if not chunk:
                    return False
                data.write(chunk)
            data.seek(0)
            expected = sniff_image_mime_bytes(data.read(32)).removeprefix('image/').upper()
            if expected not in {'JPEG', 'PNG', 'WEBP', 'GIF', 'BMP', 'TIFF'}:
                return False
            from PIL import Image
            with Image.open(data, formats=[expected]) as image:
                if image.format != expected or not 0 < image.width * image.height <= 40_000_000:
                    return False
                image.load()
                return True
    except Exception:
        # Optional decoder missing, bomb guard, I/O failure or malformed input.
        return False


@dataclass(frozen=True, slots=True)
class MediaAuthority:
    workspace: Path
    unrestricted: bool = False
    roots: tuple[Path, ...] = ()
    generated: Path | None = None
    workspace_alias: Path | None = None


def media_authority(session, grant: TurnGrant) -> MediaAuthority:
    """Workspace is the host-provided implicit mount; extra roots come from the grant."""
    if not isinstance(grant, TurnGrant):
        raise FileError('file_grant_required', 403)
    workspace = Path(session.workspace)
    if workspace.anchor != '/' or not workspace.name or '..' in workspace.parts:
        raise FileError('file_workspace_unavailable', 403)
    # Only the host-bound workspace spelling can name an alias. Canonicalize
    # its trusted parent, not the workspace entry or any caller path.
    try:
        canonical = workspace.parent.resolve() / workspace.name
    except (OSError, RuntimeError):
        raise FileError('file_workspace_unavailable', 403) from None
    roots = tuple(Path(path) for path in (*grant.fs.rw_roots, *grant.fs.ro_roots))
    generated = None
    if grant.audience == Audience.PUBLIC and grant.fs.mode != 'host_unrestricted':
        root = generated_root(session.config, session.harness, session.native_session_id)
        if root:
            generated = Path(root)
    return MediaAuthority(canonical, grant.fs.mode == 'host_unrestricted', roots, generated,
                          workspace if workspace != canonical else None)


def generated_root(config, harness, native):
    """Select only the already-bound native attempt; the caller supplies trusted metadata."""
    if not (harness and native and not native.startswith('.') and Path(native).name == native):
        return None
    root = getattr(harness_registry.get(harness), 'generated_image_root', None)
    return root(config, native) if root else None


def _data_alias(path, authority):
    alias = authority.workspace / 'data-workspace'
    if path.is_relative_to(alias):
        try:
            link = Path(os.readlink(alias))
        except OSError:
            return path
        root = link if link.is_absolute() else alias.parent / link
        if root in authority.roots:
            return root / path.relative_to(alias)
    return path


@contextmanager
def source_file(authority: MediaAuthority, value: str):
    """Keep a no-follow descriptor open across validation and transport."""
    if not value:
        raise FileError('file_path_required')
    if not isinstance(authority, MediaAuthority):
        raise FileError('file_grant_required', 403)
    raw = Path(value)
    path = raw if raw.is_absolute() else authority.workspace / raw
    # A relative spelling means workspace-local, even for an unrestricted
    # turn. It may still name the explicitly granted data-workspace mount.
    unrestricted = authority.unrestricted and raw.is_absolute()
    fd = None
    try:
        if unrestricted:
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
        else:
            if '..' in path.parts:
                raise FileError('file_path_outside_grant', 403)
            alias = authority.workspace_alias
            actual = authority.workspace / path.relative_to(alias) if alias and path.is_relative_to(alias) else path
            actual = _data_alias(actual, authority)
            # The generated directory is never a general readable root.
            is_generated = authority.generated is not None and actual.is_relative_to(authority.generated)
            if is_generated:
                if actual.parent != authority.generated or not generated_name(actual.name):
                    raise FileError('file_path_outside_grant', 403)
            elif not any(actual.is_relative_to(root) for root in (authority.workspace, *authority.roots)):
                raise FileError('file_path_outside_grant', 403)
            fd = open_nofollow(actual)
            if is_generated and not generated_image(fd):
                raise FileError('file_path_outside_grant', 403)
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise FileError('regular_file_required')
        if not unrestricted and info.st_nlink != 1:
            raise FileError('file_path_outside_grant', 403)
    except (OSError, ValueError):
        if fd is not None:
            os.close(fd)
        raise FileError('file_unavailable', 403) from None
    except BaseException:
        if fd is not None:
            os.close(fd)
        raise
    try:
        yield Path(f'/proc/self/fd/{fd}'), info.st_size, path.name
    finally:
        os.close(fd)
