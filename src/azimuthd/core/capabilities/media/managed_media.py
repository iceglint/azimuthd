"""Project trusted adapter media to self-contained task responses."""
import base64
import os
import stat
from pathlib import Path

from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.edge.ports.media_errors import FileError
from azimuthd.tools.inspection.image_signature import sniff_image_mime_bytes


def image_result(result, budget):
    """Use the first image, matching the historical one-reference tool."""
    if not isinstance(result, dict) or not isinstance(result.get('parts'), (list, tuple)) or budget <= 0:
        raise ValueError('no managed image')
    for part in result['parts']:
        if isinstance(part, Part):
            kind, path = part.kind, part.path
        else:
            kind, path = part.get('kind'), part.get('path')
        if kind != 'image' or not path:
            continue
        try:
            # The adapter resolved its own authorized reference. Do not follow
            # a replaced final symlink or block the worker on a special file.
            fd = os.open(Path(path).resolve(strict=True), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, 'rb') as stream:
                stats = os.fstat(stream.fileno())
                if not stat.S_ISREG(stats.st_mode) or stats.st_size > budget:
                    raise ValueError('invalid or oversized managed image')
                data = stream.read(budget + 1)
        except OSError:
            raise ValueError('managed image unavailable') from None
        return _encoded_image(data, budget)
    raise ValueError('no managed image')


def asset_image_result(assets, grant, field, handle, budget):
    """Feed the managed vision tool without writing an object into the workspace."""
    with assets.open_stream(grant, field, handle) as opened:
        if budget <= 0 or opened.info.size_bytes > budget:
            raise FileError('task_transfer_limit', 413)
        return _encoded_image(b''.join(opened.chunks()), budget)


def _encoded_image(data, budget):
    mime = sniff_image_mime_bytes(data)
    if not mime or len(data) > budget:
        raise ValueError('invalid or oversized managed image')
    return {'parts': [{'kind': 'image', 'media_type': mime, 'data': base64.b64encode(data).decode('ascii')}]}
