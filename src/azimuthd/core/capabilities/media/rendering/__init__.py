"""Generic Markdown renderer HTTP protocol and temporary image materialization."""
import io
from ipaddress import ip_address
import json
import zipfile
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit
import httpx
from azimuthd.core.edge.ports.contracts import CortexError, Part
from azimuthd.core.capabilities.media.markdown_math import normalize_markdown_math

async def render_markdown(
    url: str,
    markdown: str,
    title: str,
    *,
    layout: str = 'portrait',
    normalize_math: bool = False,
) -> list[bytes]:
    normalized = normalize_markdown_math(markdown) if normalize_math else markdown
    effective_title = (title or "").strip() or "内容详情"
    payload = json.dumps({"markdown": normalized, "title": effective_title, "layout": layout}, ensure_ascii=False)
    host = (urlsplit(url).hostname or "").lower()
    try:local=ip_address(host).is_loopback
    except ValueError:local=host=='localhost'
    trust_env = not local
    async with httpx.AsyncClient(timeout=60, trust_env=trust_env) as client:
        response = await client.post(
            url.rstrip("/") + "/v1/renderers/markdown/v1/render",
            files={"payload": ("payload.json", payload.encode("utf-8"), "application/json")},
        )
    if not response.is_success:
        try:
            details = response.json()
        except ValueError:
            details = {"error": "render_http_error", "http_status": response.status_code}
        raise CortexError('presentation_render_failed',str(details),category='presentation',retryable=True)
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        if manifest.get("renderer") != "markdown" or not manifest.get("pages"):
            raise ValueError("renderer returned no Markdown pages")
        pages = []
        for page in manifest["pages"]:
            name = page["name"]
            if PurePosixPath(name).name != name or not name.endswith(".png"):
                raise ValueError("invalid renderer page name")
            data = archive.read(name)
            if not data.startswith(b"\x89PNG\r\n\x1a\n"):
                raise ValueError("renderer page is not PNG")
            pages.append(data)
        return pages


async def render_mermaid_block(url: str, markdown: str, title: str = "图表") -> bytes | None:
    if not url:
        return None
    effective_title = (title or "").strip() or "图表"
    payload = json.dumps({"markdown": markdown, "title": effective_title}, ensure_ascii=False)
    host = (urlsplit(url).hostname or "").lower()
    try:
        local = ip_address(host).is_loopback
    except ValueError:
        local = host == "localhost"
    trust_env = not local
    try:
        async with httpx.AsyncClient(timeout=60, trust_env=trust_env) as client:
            response = await client.post(
                url.rstrip("/") + "/v1/renderers/markdown/v1/render",
                files={"payload": ("payload.json", payload.encode("utf-8"), "application/json")},
            )
        if not response.is_success:
            return None
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            manifest = json.loads(archive.read("manifest.json"))
            evidence = manifest.get("evidence") or {}
            boxes = evidence.get("mermaid_boxes") or []
            if evidence.get("mermaid_count", 0) < 1 or not boxes:
                return None
            box = boxes[0]
            name = box.get("name") or manifest["pages"][0]["name"]
            if PurePosixPath(name).name != name or not name.endswith(".png"):
                return None
            data = archive.read(name)
            if not data.startswith(b"\x89PNG\r\n\x1a\n"):
                return None
            from PIL import Image
            with Image.open(io.BytesIO(data)) as page_img:
                x = max(0, int(box["x"]))
                y = max(0, int(box["y"]))
                right = min(page_img.width, x + int(box["width"]))
                bottom = min(page_img.height, y + int(box["height"]))
                if right <= x or bottom <= y:
                    return None
                cropped = page_img.crop((x, y, right, bottom))
                out = io.BytesIO()
                cropped.save(out, format="PNG")
                return out.getvalue()
    except Exception:
        return None


class MarkdownRenderer:
    """Adapt the existing renderer into common image parts (no extra archive).

    Callers use a task-owned artifact directory; these generated pages are kept
    through delivery, then the task lifecycle can remove them. File names use
    unique operation IDs, not hashes or source copies.
    """
    def __init__(self, service_url, artifact_dir, *, render=None, render_mermaid=None, layout='portrait'):
        from pathlib import Path
        self.service_url, self.directory = service_url, Path(artifact_dir)
        self.render = render
        self._render_mermaid = render_mermaid
        self.layout = layout

    async def __call__(self, text):
        from pathlib import Path
        import uuid
        if self.render is None:
            pages = await render_markdown(self.service_url, text, '', layout=self.layout)
        else:
            pages = await self.render(self.service_url, text, '')
        if not pages:
            raise CortexError('presentation_render_empty', category='presentation', retryable=True)
        self.directory.mkdir(parents=True, exist_ok=True)
        operation = uuid.uuid4().hex
        paths = []
        try:
            for index, raw in enumerate(pages, 1):
                path = self.directory / f'{operation}-{index}.png'
                path.write_bytes(raw)
                paths.append(path)
            return tuple(Part('image', path=str(p), name=p.name, media_type='image/png') for p in paths)
        except BaseException:
            for path in paths:
                path.unlink(missing_ok=True)
            raise

    async def render_mermaid(self, fence_markdown: str):
        import uuid
        renderer = self._render_mermaid
        if renderer is None:
            if not self.service_url:
                return None
            renderer = render_mermaid_block
        raw = await renderer(self.service_url, fence_markdown, '图表')
        if not raw:
            return None
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self.directory / f'{uuid.uuid4().hex}-mermaid.png'
        try:
            path.write_bytes(raw)
            return Part('image', path=str(path), name=path.name, media_type='image/png')
        except BaseException:
            path.unlink(missing_ok=True)
            raise


def image_parts(directory,pages):
    from pathlib import Path
    from uuid import uuid4
    root=Path(directory);root.mkdir(parents=True,exist_ok=True)
    result=[];operation=uuid4().hex
    try:
        for i,page in enumerate(pages):
            raw=page[0] if isinstance(page,tuple) else page
            path=root/f'{operation}-{i}.png';path.write_bytes(raw)
            result.append(Part('image',path=str(path),name=path.name,media_type='image/png'))
        return tuple(result)
    except BaseException:
        for part in result:Path(part.path).unlink(missing_ok=True)
        raise
