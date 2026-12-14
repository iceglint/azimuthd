"""Bounded client for the existing controller Markdown/KaTeX service."""
import hashlib
import io
import json
from pathlib import Path
import re
from urllib.parse import urlsplit
import zipfile

import httpx

MAX_BYTES = 32 * 1024 * 1024
MAX_PAGES = 128
MIN_PAGE_WIDTH = 1200
MAX_PAGE_WIDTH = 2400


class RenderError(Exception):
    pass


def check_url(url):
    parsed = urlsplit(url)
    if (parsed.scheme != 'http' or parsed.hostname not in ('127.0.0.1', 'localhost', '::1')
            or parsed.username or parsed.password or parsed.query or parsed.fragment):
        raise RenderError('invalid_service_url')
    return url.rstrip('/')


def unpack(body, expected_formulas):
    if len(body) > MAX_BYTES:
        raise RenderError('archive_too_large')
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        entries = archive.infolist()
        if (len(entries) > MAX_PAGES + 1 or len({i.filename for i in entries}) != len(entries)
                or sum(i.file_size for i in entries) > MAX_BYTES
                or archive.getinfo('manifest.json').file_size > 262144):
            raise RenderError('invalid_archive')
        manifest = json.loads(archive.read('manifest.json'))
        pages = manifest.get('pages', [])
        evidence = manifest.get('evidence', {})
        if (manifest.get('renderer') != 'markdown' or manifest.get('version') != 1
                or not 1 <= len(pages) <= MAX_PAGES or manifest.get('page_count') != len(pages)
                or evidence.get('math_preserved') is not True
                or evidence.get('text_preserved') is not True
                or evidence.get('overflow_checked') is not True
                or evidence.get('math_count') != expected_formulas):
            raise RenderError('unverified_render')
        expected_width = pages[0].get('width')
        if (type(expected_width) is not int
                or not MIN_PAGE_WIDTH <= expected_width <= MAX_PAGE_WIDTH):
            raise RenderError('invalid_page')
        result = []
        names = {'manifest.json'}
        for index, page in enumerate(pages, 1):
            name = f'page-{index:03}.png'
            if (page.get('name') != name or page.get('number') != index
                    or page.get('width') != expected_width
                    or not 128 <= page.get('height', 0) <= 2000
                    or page.get('media_type') != 'image/png'):
                raise RenderError('invalid_page')
            names.add(name)
            raw = archive.read(name)
            if len(raw) > 8 * 1024 * 1024:
                raise RenderError('page_too_large')
            from PIL import Image
            with Image.open(io.BytesIO(raw)) as picture:
                if picture.format != 'PNG' or picture.size != (page['width'], page['height']):
                    raise RenderError('invalid_png')
                picture.verify()
            result.append((raw, page['width'], page['height']))
        if names != {i.filename for i in entries}:
            raise RenderError('unexpected_archive_entry')
        return result


async def render(url, markdown, count):
    url = check_url(url)
    payload = json.dumps({'title': '数学公式', 'markdown': markdown}, ensure_ascii=False).encode()
    if len(payload) > 512 * 1024:
        raise RenderError('input_too_large')
    async with httpx.AsyncClient(timeout=50, trust_env=False, follow_redirects=False) as client:
        async with client.stream('POST', url + '/v1/renderers/markdown/v1/render',
                files={'payload': ('payload.json', payload, 'application/json')}) as response:
            data = bytearray()
            async for chunk in response.aiter_bytes():
                data.extend(chunk)
                if len(data) > MAX_BYTES:
                    raise RenderError('archive_too_large')
            if response.status_code != 200:
                code = 'render_http_' + str(response.status_code)
                try:
                    value = json.loads(data).get('error')
                    if isinstance(value, str) and re.fullmatch(r'[a-z_]{1,80}', value):
                        code = value
                except (ValueError, AttributeError):
                    pass
                raise RenderError(code)
    return unpack(data, count)


def cache_pages(directory, pages):
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    result = []
    for raw, width, height in pages:
        digest = hashlib.sha256(raw).hexdigest()
        path = root / (digest + '.png')
        # Content-addressed artifacts are immutable and shared only within this cache.
        try:
            with path.open('xb') as output:
                output.write(raw)
        except FileExistsError:
            if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                raise RenderError('cache_hash_mismatch')
        result.append({'path': str(path.resolve()), 'sha256': digest, 'width': width, 'height': height})
    return result
