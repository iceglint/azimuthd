"""QQ presentation policy over the shared Cortex Part pipeline."""
from dataclasses import dataclass,replace
import json
import logging
import zipfile

import httpx
from pathlib import Path
import re
from azimuthd.core.edge.ports.contracts import CortexError, Part, part_media_paths
from azimuthd.im.presentation.presentation import PresentationProfile, prepare_parts as prepare, renderer_for
from azimuthd.im.presentation.parts import is_markdown_image_part
from azimuthd.surfaces.qq.product.presentation_options import normalize_forward_meta, presentation_options
from azimuthd.surfaces.qq.product.configs.qq import DEFAULT_QQ_SCHEDULED_IMAGE_FORWARD_THRESHOLD
from azimuthd.surfaces.qq.gateway.protocol.math_auto_render import detect_formulas, normalize_markdown_math
from azimuthd.core.capabilities.media.markdown_parts import fenced_parts, part as span_part

log = logging.getLogger(__name__)

MAX_QQ_SEGMENT_CHARS = 3500
_SENTENCE_BREAK = re.compile(r'[。！？；!?]|[.!;](?=[ \t\r\n])')
_TRAILING_HEADING = re.compile(r'(?:^|\n)(#{1,6}[ \t]+[^\n]+\n*)$')


def _sentence_or_word_cut(text, cursor, stop):
    floor = cursor + max(1, (stop - cursor) // 2)
    last_match = None
    for match in _SENTENCE_BREAK.finditer(text, floor, stop):
        last_match = match
    if last_match is None:
        for match in _SENTENCE_BREAK.finditer(text, cursor, stop):
            last_match = match
    if last_match is not None and last_match.end() > cursor:
        cut = last_match.end()
        while cut < stop and text[cut] in ' \t':
            cut += 1
        return cut
    space = max(text.rfind(' ', cursor, stop), text.rfind('\t', cursor, stop))
    if space > cursor:
        return space + 1
    return stop


def _natural_cut(text, cursor, stop):
    para_floor = cursor + max(1, ((stop - cursor) * 7) // 10)
    idx = text.rfind('\n\n', para_floor, stop)
    if idx != -1:
        cut = idx + 2
        while cut < stop and text[cut] == '\n':
            cut += 1
    else:
        idx = text.rfind('\n', cursor, stop)
        if idx != -1 and idx + 1 > cursor:
            cut = idx + 1
        else:
            cut = _sentence_or_word_cut(text, cursor, stop)
    heading = _TRAILING_HEADING.search(text[cursor:cut])
    if heading and heading.start(1) > 0:
        cut = cursor + heading.start(1)
    return cut


def _natural_parts(text, start, end, max_chars=MAX_QQ_SEGMENT_CHARS):
    result = []
    cursor = start
    while cursor < end:
        if end - cursor <= max_chars:
            result.append(span_part(cursor, end))
            break
        stop = _natural_cut(text, cursor, min(end, cursor + max_chars))
        if stop <= cursor:
            stop = min(end, cursor + max_chars)
        result.append(span_part(cursor, stop))
        cursor = stop
    return result


def split_qq_text(text, *, max_chars=MAX_QQ_SEGMENT_CHARS):
    if not isinstance(max_chars, int) or max_chars < 1:
        raise ValueError('positive QQ segment size required')
    if not text:
        return []
    if len(text) <= max_chars:
        return [text]
    try:
        from markdown_it import MarkdownIt
        tokens = MarkdownIt('commonmark').enable('table').parse(text)
    except ImportError:
        pieces = _natural_parts(text, 0, len(text), max_chars)
        return [p['prefix'] + text[p['start']:p['end']] + p['suffix'] for p in pieces]
    offsets = [0]
    for line in text.splitlines(keepends=True):
        offsets.append(offsets[-1] + len(line))
    top = {offsets[t.map[0]]: t.type for t in tokens
           if t.level == 0 and t.nesting != -1 and t.map}
    starts = sorted({0, len(text), *top})
    pieces = []
    for start, end in zip(starts, starts[1:]):
        if top.get(start) == 'fence' and end - start > max_chars:
            pieces.extend(fenced_parts(text, start, end, max_chars))
            continue
        if (pieces and not pieces[-1]['prefix'] and not pieces[-1]['suffix']
                and end - pieces[-1]['start'] <= max_chars):
            pieces[-1]['end'] = end
            continue
        if end - start <= max_chars:
            if (pieces and not pieces[-1]['prefix'] and not pieces[-1]['suffix']
                    and _TRAILING_HEADING.search(text[pieces[-1]['start']:pieces[-1]['end']])):
                heading = _TRAILING_HEADING.search(text[pieces[-1]['start']:pieces[-1]['end']])
                if heading and heading.start(1) > 0:
                    h_start = pieces[-1]['start'] + heading.start(1)
                    if end - h_start <= max_chars:
                        pieces[-1]['end'] = h_start
                        pieces.append(span_part(h_start, end))
                        continue
            pieces.append(span_part(start, end))
            continue
        if pieces and not pieces[-1]['prefix'] and not pieces[-1]['suffix']:
            start = pieces.pop()['start']
        pieces.extend(_natural_parts(text, start, end, max_chars))
    return [p['prefix'] + text[p['start']:p['end']] + p['suffix'] for p in pieces]


@dataclass(frozen=True)
class Presentation(PresentationProfile):
    def __post_init__(self):
        if self.diff_renderer is None:
            object.__setattr__(self, 'diff_renderer', _turn_diff)

    async def parts(self,part,**kwargs):
        try:
            result = await super().parts(part, **kwargs)
        except (CortexError, httpx.HTTPError, ImportError, zipfile.BadZipFile, KeyError, ValueError) as exc:
            if kwargs.get('force_markdown_images') or part.kind not in {'text', 'markdown', 'diff'}:
                raise
            if isinstance(exc, CortexError) and exc.category != 'presentation':
                raise
            if self.renderer is not None:
                log.warning('QQ automatic rendering degraded to text: %s', type(exc).__name__)
            # A fresh profile skips the optional parser and renderer, while
            # retaining the normal turn-diff and text segmentation policy.
            profile = PresentationProfile(turn_diff=self.turn_diff, markdown_images=False,
                                          formula_images=False, diff_renderer=self.diff_renderer)
            result = await profile.parts(part, **kwargs)
        if result and part.source.startswith('qq:presentation:'):
            result=(replace(result[0],source=part.source),*result[1:])
        return result
    def formulas(self,text):return detect_formulas(text)
    def normalize(self,text,formulas):return normalize_markdown_math(text)
    def passthrough(self,part):return part.source.startswith('qq:native:') or bool(presentation_options(part).get('forward_bundle'))
    def qq_payloads(self,part,*,max_chars=MAX_QQ_SEGMENT_CHARS):return split_qq_text(part.text,max_chars=max_chars)


def _turn_diff(raw, source):
    from azimuthd.tools.inspection.diff_projection import diff_message
    return diff_message(raw, source)




def _with_presentation_options(part: Part, updates: dict) -> Part:
    opts = {**presentation_options(part), **updates}
    return replace(part, source='qq:presentation:' + json.dumps(opts, ensure_ascii=False, separators=(',', ':')))


def pack_forward_bundle(parts, *, reason: str = 'explicit', meta: dict | None = None, source_part_count: int | None = None) -> Part:
    """Pack ordered text/markdown/image Parts into one QQ merged-forward bundle Part."""
    items = tuple(parts)
    if not items:
        raise ValueError('forward bundle requires at least one part')
    nodes: list[dict] = []
    image_files: list[dict] = []
    preview_text = ''
    for item in items:
        if item.kind in {'text', 'markdown'}:
            segments = split_qq_text(item.text)
            if not segments:
                continue
            if not preview_text:
                preview_text = segments[0][:120]
            for seg in segments:
                nodes.append({'kind': 'text', 'text': seg})
        elif item.kind == 'image':
            for media_path in part_media_paths(item):
                name = item.name or Path(media_path).name
                entry = {'path': media_path, 'name': name, **({'media_type': item.media_type} if item.media_type else {})}
                image_files.append(entry)
                nodes.append({'kind': 'image', 'path': media_path, 'name': name})
        else:
            raise ValueError(f'unsupported part kind for QQ merged-forward bundle: {item.kind}')
    if not nodes:
        raise ValueError('forward bundle produced no sendable nodes')
    normalized_meta = normalize_forward_meta(meta)
    opts: dict = {
        'forward_bundle': True,
        'forward_reason': reason,
        'nodes': nodes,
        'source_part_count': int(source_part_count if source_part_count is not None else len(items)),
    }
    if normalized_meta:
        opts['forward_meta'] = normalized_meta
    return Part(
        'text',
        text=preview_text or '[合并转发]',
        files=tuple(image_files),
        source='qq:presentation:' + json.dumps(opts, ensure_ascii=False, separators=(',', ':')),
    )


def _mark_md_img(part):
    if part.kind != 'image' or is_markdown_image_part(part):
        return part
    if part.source.startswith('qq:presentation:'):
        opts = {**presentation_options(part), 'md_img': True}
        return replace(part, source='qq:presentation:' + json.dumps(opts, ensure_ascii=False, separators=(',', ':')))
    if not part.source:
        return replace(part, source='cortex:md_img')
    return part


def _strip_forward_images_option(part):
    if part.kind != 'image' or not part.source.startswith('qq:presentation:'):
        return part
    opts = dict(presentation_options(part))
    if 'forward_images' not in opts:
        return part
    opts.pop('forward_images', None)
    new_source = ('qq:presentation:' + json.dumps(opts, ensure_ascii=False, separators=(',', ':'))) if opts else ''
    return replace(part, source=new_source)


def forward_images_threshold(session):
    """Return the multi-image merged-forward threshold configured for this QQ session."""
    explicit = session.config.get('qq_image_forward_threshold')
    if explicit is not None:
        value = int(explicit)
        return value if value >= 2 else None
    if session.config.get('scheduled_isolated'):
        configured = session.config.get('qq_scheduled_image_forward_threshold')
        value = DEFAULT_QQ_SCHEDULED_IMAGE_FORWARD_THRESHOLD if configured is None else int(configured)
        return value if value >= 2 else None
    return None


def _pack_forward_images(bucket):
    opts = {**presentation_options(bucket[0]), 'forward_images': True}
    files = tuple(
        {
            'path': item.path,
            'name': item.name or Path(item.path).name,
            **({'media_type': item.media_type} if item.media_type else {}),
        }
        for item in bucket
    )
    return Part(
        'image',
        path=bucket[0].path,
        name=bucket[0].name or Path(bucket[0].path).name,
        media_type=bucket[0].media_type,
        files=files,
        source='qq:presentation:' + json.dumps(opts, ensure_ascii=False, separators=(',', ':')),
    )


def _flush_image_bucket(bucket, *, threshold):
    if not bucket:
        return []
    if all(bool(presentation_options(item).get('forward_images')) for item in bucket) and len(bucket) >= 2:
        return [_pack_forward_images(bucket)]
    if threshold is not None and len(bucket) >= threshold:
        return [_pack_forward_images(bucket)]
    output = []
    explicit_run = []
    for item in bucket:
        if presentation_options(item).get('forward_images'):
            explicit_run.append(item)
            continue
        if len(explicit_run) >= 2:
            output.append(_pack_forward_images(explicit_run))
        else:
            output.extend(_strip_forward_images_option(p) for p in explicit_run)
        explicit_run = []
        output.append(item)
    if len(explicit_run) >= 2:
        output.append(_pack_forward_images(explicit_run))
    else:
        output.extend(_strip_forward_images_option(p) for p in explicit_run)
    return output


def _group_forward_images(expanded, *, threshold):
    grouped = []
    bucket = []
    for item, is_md_img in expanded:
        opts = presentation_options(item)
        already_packed = item.kind == 'image' and bool(item.files) and bool(opts.get('forward_images'))
        if item.kind == 'image' and not is_md_img and not already_packed:
            bucket.append(item)
            continue
        grouped.extend(_flush_image_bucket(bucket, threshold=threshold))
        bucket = []
        grouped.append(item)
    grouped.extend(_flush_image_bucket(bucket, threshold=threshold))
    return tuple(grouped)


async def prepare_parts(session,parts,*,force_markdown_images=False,allow_image_forward=True,text_forward_threshold=None):
    if session.config.get('_delivery_qq_forward'):
        if not allow_image_forward:
            raise CortexError('qq_forward_transport_unavailable', category='configuration')
        meta = normalize_forward_meta(session.config.get('_delivery_qq_forward_meta'))
        return (pack_forward_bundle(parts, reason='explicit', meta=meta, source_part_count=len(parts)),)
    renderer = renderer_for(session)
    profile = Presentation(turn_diff=bool(session.config.get('turn_diff',False)), renderer=renderer,
                           markdown_images=renderer is not None, formula_images=renderer is not None)
    expanded = []
    raw_threshold = text_forward_threshold if text_forward_threshold is not None else session.config.get('qq_text_forward_threshold')
    effective_text_threshold = int(raw_threshold) if (raw_threshold is not None and int(raw_threshold) > 0) else None
    for part in parts:
        opts = presentation_options(part)
        if opts.get('forward_bundle') and not allow_image_forward:
            raise CortexError('qq_forward_transport_unavailable', category='configuration')
        rendered = await profile.parts(part,force_markdown_images=force_markdown_images,session=session)
        rendered_md_img = part.kind != 'image'
        for item in rendered:
            final_item = _mark_md_img(item) if (rendered_md_img and item.kind == 'image') else item
            item_opts = presentation_options(final_item)
            if (
                allow_image_forward
                and effective_text_threshold is not None
                and final_item.kind in {'text', 'markdown'}
                and not final_item.source.startswith(('qq:native:', 'qq:sticker:'))
                and not item_opts.get('sticker')
                and not item_opts.get('forward_bundle')
                and not item_opts.get('forward')
                and len(final_item.text) > effective_text_threshold
            ):
                final_item = _with_presentation_options(final_item, {'forward': True, 'forward_reason': 'threshold'})
            expanded.append((final_item, rendered_md_img or is_markdown_image_part(final_item)))
    if not allow_image_forward:
        return tuple(
            item if (item.files and presentation_options(item).get('forward_images')) else _strip_forward_images_option(item)
            for item, _ in expanded
        )
    return _group_forward_images(expanded, threshold=forward_images_threshold(session))
