"""Slack native layout and math fallback over the shared Part pipeline."""
from dataclasses import dataclass, replace
from pathlib import Path
from azimuthd.core.contracts import Part
from azimuthd.im.presentation import (PresentationProfile,prepare_parts as prepare,renderer_for,artifact_directory,project_diff)
from azimuthd.core.rendering import image_parts
from azimuthd.surfaces.slack.math.detection import detect,normalize,simplify_trivial_math
from azimuthd.surfaces.slack.math.layout import units

@dataclass(frozen=True)
class Presentation(PresentationProfile):
    native_markdown:bool=True
    native_diff:bool=True
    turn_diff:bool=True
    markdown_images:bool=False
    def __post_init__(self):
        if self.diff_renderer is None:
            object.__setattr__(self, 'diff_renderer', _turn_diff)
    def formulas(self,text):return detect(text)
    def normalize(self,text,formulas):return normalize(text,formulas)
    async def fallback(self,session,text):return await math_fallback(session,text)
    async def parts(self,part,*,force_markdown_images=False,session=None):
        if part.kind=='markdown' and self.native_markdown and not force_markdown_images and part.text:
            simplified=simplify_trivial_math(part.text)
            if simplified!=part.text:
                part=replace(part,text=simplified)
            formulas=self.formulas(part.text)
            if self.formula_images and formulas:
                custom_mock=getattr(self.renderer,'render',None) is not None or (self.renderer is not None and not hasattr(self.renderer,'directory'))
                if not custom_mock and (session is not None or getattr(self.renderer,'directory',None) is not None):
                    try:
                        blocks,assets=units(part.text,formulas,inline_mode='paragraphs')
                        result=await math_fallback(session,part.text,artifact_dir=getattr(self.renderer,'directory',None),prepared=(blocks,assets))
                    except Exception as local_exc:
                        from azimuthd.core.contracts import CortexError
                        from azimuthd.surfaces.slack.math.service import RenderError
                        if self.renderer is None:
                            raise
                        if isinstance(local_exc,CortexError) and local_exc.retryable:
                            raise
                        if isinstance(local_exc,RenderError) and str(local_exc)=='formula_runtime_unavailable':
                            raise CortexError('presentation_renderer_unavailable',str(local_exc),category='presentation',retryable=True) from local_exc
                        try:
                            full_pages=tuple(await self.renderer(self.normalize(part.text,formulas)))
                            if not full_pages or any(p.kind!='image' for p in full_pages):
                                raise CortexError('presentation_render_invalid',category='presentation',retryable=False)
                            result=full_pages
                        except Exception as full_exc:
                            import httpx
                            if isinstance(full_exc,httpx.RequestError):
                                raise CortexError('presentation_render_failed',str(full_exc),category='presentation',retryable=True) from full_exc
                            if isinstance(full_exc,CortexError) and any(f"'http_status': {code}" in (full_exc.detail or '') for code in (500,502,503,504)):
                                raise
                            result=(part,)
                else:
                    result=await super().parts(part,force_markdown_images=force_markdown_images,session=session)
            else:
                result=(part,)
        else:
            result=await super().parts(part,force_markdown_images=force_markdown_images,session=session)
        if not self.native_markdown or force_markdown_images:
            return result
        expanded=[]
        for item in result:
            if item.kind=='markdown' and 'mermaid' in (item.text or '').lower():
                expanded.extend(await self._split_mermaid_parts(item,session=session))
            else:
                expanded.append(item)
        return tuple(expanded)
    async def _split_mermaid_parts(self,part,*,session=None):
        from markdown_it import MarkdownIt
        renderer=self.renderer or (renderer_for(session,layout='landscape') if session is not None else None)
        mermaid_fn=getattr(renderer,'render_mermaid',None)
        if mermaid_fn is None:
            return (part,)
        text=part.text or ''
        tokens=[
            t for t in MarkdownIt('commonmark').parse(text)
            if t.type=='fence' and t.map and ((t.info or '').strip().split()[:1] in (['mermaid'],) or (t.info or '').strip().split()[:1] and (t.info or '').strip().split()[0].lower()=='mermaid')
        ]
        if not tokens:
            return (part,)
        lines=text.splitlines(keepends=True)
        cursor=0
        out=[]
        for token in tokens:
            start_line,end_line=token.map
            if start_line<cursor or any(line.lstrip().startswith('>') for line in lines[start_line:end_line]):
                continue
            body=token.content if token.content.endswith('\n') else token.content+'\n'
            image_part=await mermaid_fn(f'```mermaid\n{body}```\n')
            if image_part is None:
                continue
            before=''.join(lines[cursor:start_line]).strip('\r\n')
            if before.strip():
                out.append(Part('markdown',text=before))
            out.append(image_part)
            cursor=end_line
        if cursor==0:
            return (part,)
        tail=''.join(lines[cursor:]).strip('\r\n')
        if tail.strip():
            out.append(Part('markdown',text=tail))
        return tuple(out)
    def slack_layout(self,part):
        from azimuthd.surfaces.slack.rendering import renderer,diffs
        if part.kind=='diff' and not part.text:
            text=project_diff(part, self.diff_renderer)
        else:
            text=part.text or ''
        if part.kind=='text' or not self.native_markdown:
            return text,[renderer.part(i,min(i+3500,len(text)),mode='plain') for i in range(0,len(text),3500)]
        # Part type, never an arbitrary Markdown heading, selects diff layout.
        if part.kind=='diff':
            if not self.turn_diff:return text,[]
            return text,(diffs.layout(text) if self.native_diff else renderer.layout(text))
        return text,renderer.layout(text)
    def slack_payloads(self,part,*,replace=False):
        from azimuthd.surfaces.slack.rendering import renderer
        text,pieces=self.slack_layout(part)
        return [
            renderer.payload(
                text,
                piece,
                default_budget=(renderer.SLACK_FALLBACK_TEXT_UTF8_BUDGET if replace and idx==0 else renderer.SLACK_POST_TEXT_UTF8_BUDGET),
            )
            for idx,piece in enumerate(pieces)
        ]


def _turn_diff(raw, source):
    from azimuthd.tools.diff_projection import diff_message
    return diff_message(raw, source)

LOCAL_MATH_FALLBACK_ERRORS = frozenset({
    'formula_invalid', 'formula_too_wide', 'formula_too_tall', 'formula_limit',
    'formula_image_pixel_budget', 'paragraph_too_tall', 'paragraph_too_wide',
    'paragraph_text_overflow', 'unverified_paragraph_math', 'unverified_paragraph_text',
    'unverified_math_coverage', 'unverified_paragraph', 'unverified_formula',
    'unsupported_image_reference', 'invalid_resource_reference', 'unused_resource',
})


def _readable_block_fallback(block, assets) -> str:
    import re
    from azimuthd.surfaces.slack.math.layout import Paragraph, code_span
    segments = block['segments']
    source = block['source']
    if len(segments) == 1 and segments[0]['kind'] == 'formula':
        asset = assets[segments[0]['index']]
        if not isinstance(asset, Paragraph):
            body = asset.latex.strip('\r\n')
            fence = '`' * max(3, 1 + max((len(m[0]) for m in re.finditer(r'`+', body)), default=0))
            return f'{fence}tex\n{body}\n{fence}\n\n'
    formulas = detect(source)
    if not formulas:
        return source
    out = []
    cursor = 0
    for f in formulas:
        out.append(source[cursor:f.start])
        compact = ' '.join(f.latex.strip().split())
        if '|' not in compact:
            span = code_span(compact)
            if f.start > cursor and source[f.start - 1] == '`':
                out.append(' ')
            out.append(span)
            if f.end < len(source) and source[f.end] == '`':
                out.append(' ')
        else:
            out.append(source[f.start:f.end])
        cursor = f.end
    out.append(source[cursor:])
    return ''.join(out)


def _append_part(items: list[Part], part: Part) -> None:
    if part.kind in ('markdown', 'text') and not (part.text and part.text.strip()):
        return
    if items and part.kind == 'markdown' and items[-1].kind == 'markdown' and not items[-1].source and not part.source:
        merged = items[-1].text
        if not merged.endswith('\n'):
            merged += '\n\n'
        elif not merged.endswith('\n\n') and not part.text.startswith('\n'):
            merged += '\n'
        items[-1] = replace(items[-1], text=merged + part.text)
    else:
        items.append(part)


async def math_fallback(session,text,*,artifact_dir=None,prepared=None):
    """Render only standalone formulas or paragraphs containing formulas while keeping surrounding Markdown native."""
    from azimuthd.core.contracts import CortexError
    from azimuthd.surfaces.slack.math import render_assets
    from azimuthd.surfaces.slack.math.service import RenderError
    config=session.config if session is not None else {}
    target_dir=artifact_dir or (artifact_directory(session) if session is not None else None)
    if target_dir is None:
        raise CortexError('presentation_renderer_unavailable',category='presentation',retryable=True)
    blocks,assets=prepared if prepared is not None else units(text,detect(text),inline_mode='paragraphs')
    rendered=[None]*len(assets);paths=[]
    try:
        # Reuse the established kind-grouped, 20-source renderer batching and
        # recursive failure isolation; the count is its existing job contract,
        # not a message/formula limit. Keep this adapter's local fallback policy.
        pages=await render_assets({**config,'inline_mode':'paragraphs'},assets,
                                 local_errors=LOCAL_MATH_FALLBACK_ERRORS)
        for index,page in enumerate(pages):
            if isinstance(page,RenderError):continue
            parts=image_parts(target_dir,page if isinstance(page,list) else [page])
            rendered[index]=parts;paths.extend(p.path for p in parts)
        result: list[Part] = []
        pending_markdown: list[str] = []

        def flush_markdown() -> None:
            if not pending_markdown:
                return
            combined = ''.join(pending_markdown)
            pending_markdown.clear()
            _append_part(result, Part('markdown', text=combined))

        for block in blocks:
            if any(seg['kind'] == 'formula' and rendered[seg['index']] is None for seg in block['segments']):
                fallback_md = _readable_block_fallback(block, assets)
                if pending_markdown and not pending_markdown[-1].endswith('\n') and not fallback_md.startswith('\n'):
                    pending_markdown.append('\n\n')
                pending_markdown.append(fallback_md)
                continue
            for segment in block['segments']:
                if segment['kind'] == 'formula':
                    flush_markdown()
                    for img_part in rendered[segment['index']]:
                        _append_part(result, img_part)
                elif segment['kind'] == 'markdown':
                    pending_markdown.append(segment['text'])
                else:
                    flush_markdown()
                    _append_part(result, Part('text', text=segment['text']))
        flush_markdown()
        return tuple(result)
    except BaseException:
        for path in paths:Path(path).unlink(missing_ok=True)
        raise

async def prepare_parts(session,parts,*,force_markdown_images=False):
    return await prepare(session,parts,profile=Presentation(turn_diff=bool(session.config.get('turn_diff',True)),renderer=renderer_for(session,layout='landscape')),force_markdown_images=force_markdown_images)
