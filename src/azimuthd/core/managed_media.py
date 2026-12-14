"""Project trusted adapter media to self-contained task responses."""
import base64
import os
import stat
from pathlib import Path

from .contracts import Part
from .files import sniff_image_mime_bytes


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
        mime = sniff_image_mime_bytes(data)
        if not mime or len(data) > budget:
            raise ValueError('invalid or oversized managed image')
        return {'parts': [{'kind': 'image', 'media_type': mime, 'data': base64.b64encode(data).decode('ascii')}]}
    raise ValueError('no managed image')
