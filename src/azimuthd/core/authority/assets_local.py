"""Personal-mode, read-only directory catalog. It never creates asset state."""
from collections.abc import Mapping
from contextlib import contextmanager
import mimetypes
import os
from pathlib import Path
import stat

from azimuthd.core.authority.assets import AssetInfo, AssetRef, AssetStream
from azimuthd.core.authority.grants.files.authority import open_nofollow
from azimuthd.core.edge.ports.media_errors import FileError


class LocalCatalogAssetProvider:
    def __init__(self, namespace: str, root: Path, *, descriptions: Mapping[str, str] | None = None):
        AssetRef(namespace, 'config')
        if root.anchor != '/' or '..' in root.parts or root == Path('/'):
            raise ValueError('asset catalog requires an absolute directory below /')
        self.namespace = namespace
        self.root = root
        if descriptions is None:
            descriptions = {}
        if not isinstance(descriptions, Mapping) or any(
                not isinstance(name, str) or Path(name).name != name or not name or name.startswith('.')
                or not isinstance(text, str) for name, text in descriptions.items()):
            raise ValueError('catalog descriptions must map visible filenames to text')
        self._descriptions = dict(descriptions)

    def list(self, namespace, *, field):
        if namespace != self.namespace:
            return
        try:
            root_fd = open_nofollow(self.root, directory=True)
        except OSError:
            return
        try:
            for name in sorted(os.listdir(root_fd)):
                if name.startswith('.'):
                    continue
                try:
                    ref = AssetRef(self.namespace, name)
                    info = os.stat(name, dir_fd=root_fd, follow_symlinks=False)
                    yield self._info(ref, info)
                except (FileError, OSError):
                    continue
        finally:
            os.close(root_fd)

    def stat(self, ref, *, field):
        with self.open_stream(ref, field=field) as opened:
            return opened.info

    @contextmanager
    def open_stream(self, ref, *, field):
        if ref.namespace != self.namespace:
            raise FileError('asset_not_found', 404)
        try:
            fd = open_nofollow(self.root / ref.id)
        except OSError:
            raise FileError('asset_not_found', 404) from None
        with os.fdopen(fd, 'rb') as file:
            yield AssetStream(self._info(ref, os.fstat(fd)), file)

    def _info(self, ref, st):
        if (not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or ref.id.startswith('.')):
            raise FileError('asset_not_found', 404)
        # Pin the filesystem revision for names used in the outbox. An operator
        # may replace catalog entries but an in-flight send must not substitute bytes.
        version = '-'.join(f'{n:x}' for n in (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_ctime_ns, st.st_size))
        if ref.version is not None and ref.version != version:
            raise FileError('asset_version_unavailable', 404)
        media_type = mimetypes.guess_type(ref.id)[0] or 'application/octet-stream'
        return AssetInfo(AssetRef(self.namespace, ref.id, version), ref.id, media_type, st.st_size,
                         description=self._descriptions.get(ref.id, ''))
