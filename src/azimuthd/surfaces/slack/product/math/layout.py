"""Keep Markdown structures whole while replacing formulas in presentation only."""
import re
from dataclasses import dataclass, field

from markdown_it import MarkdownIt
from azimuthd.surfaces.slack.product.rendering import renderer

from azimuthd.surfaces.slack.product.math.service import RenderError
from azimuthd.surfaces.slack.product.math.syntax import Document, Fragment

MAX_BLOCKS = 40
MAX_IMAGES_PER_PART = 12


@dataclass(frozen=True)
class Paragraph:
    markdown: str
    parsed: Fragment | None = field(default=None, compare=False, repr=False)


def code_span(text):
    marker = '`' * (1 + max([len(m[0]) for m in re.finditer(r'`+', text)], default=0))
    padding = ' ' if text.startswith(('`', ' ')) or text.endswith(('`', ' ')) else ''
    return marker + padding + text + padding + marker


def simple_inline(formula):
    # Preserve the exact readable expression; do not approximate or rewrite math.
    return (not formula.display and len(formula.latex) <= 40
            and re.fullmatch(r'[A-Za-z0-9\s.,=+\-<>:/()]+', formula.latex) is not None)


def _dedent_post_math(source: str, indent: int) -> str:
    """Strip enclosing list continuation indent so post-formula prose is not parsed as a 4-space code block."""
    if indent <= 0 or not source:
        return source
    lines = source.splitlines(keepends=True)
    first_nonblank = next((line for line in lines if line.strip()), None)
    if first_nonblank is None:
        return source
    first_lead = len(first_nonblank) - len(first_nonblank.lstrip(' '))
    if first_lead < 4:
        return source
    split_at = len(lines)
    for idx, line in enumerate(lines):
        if not line.strip():
            continue
        lead = len(line) - len(line.lstrip(' '))
        if lead < 4:
            split_at = idx
            break
    prefix = lines[:split_at]
    min_lead = min(
        (len(line) - len(line.lstrip(' ')) for line in prefix if line.strip()),
        default=0,
    )
    shift = min(min_lead, indent)
    if shift <= 0:
        return source
    dedented = [
        (line[shift:] if line.strip() and len(line) - len(line.lstrip(' ')) >= shift else line)
        for line in prefix
    ]
    return ''.join(dedented + lines[split_at:])


def units(text, formulas, *, inline_mode='paragraphs'):
    if inline_mode not in ('paragraphs', 'references', 'source'):
        raise RenderError('invalid_inline_mode')
    document = Document(text) if inline_mode == 'paragraphs' else None
    if document is not None:
        starts = [s for s in document.starts if not any(f.start < s < f.end for f in formulas)]
        top_set = set(document.top_starts)
        post_math_indents = document.post_math_indents
    else:
        top_set = set()
        post_math_indents = {}
        offsets = [0]
        for line in text.splitlines(keepends=True):
            offsets.append(offsets[-1] + len(line))
        # Formula syntax is opaque to the Markdown structure parser. Preserve all
        # offsets/newlines while masking '=', '-', '#', pipes and other operators.
        masked, cursor = [], 0
        for formula in formulas:
            masked.append(text[cursor:formula.start])
            masked.append(''.join(c if c.isspace() else 'x' for c in text[formula.start:formula.end]))
            cursor = formula.end
        masked.append(text[cursor:])
        tokens = MarkdownIt('commonmark').enable('table').parse(''.join(masked))
        starts = sorted({0, len(text), *(offsets[t.map[0]] for t in tokens
                        if t.level == 0 and t.nesting != -1 and t.map)})
        starts = [start for start in starts if not any(f.start < start < f.end for f in formulas)]
    assets, asset_ids, result, consumed = [], {}, [], 0

    def image(formula, *, raw_source=None):
        identity = (('paragraph', formula.markdown) if isinstance(formula, Paragraph)
                    else ('formula', formula.latex, formula.display))
        if identity not in asset_ids:
            asset_ids[identity] = len(assets)
            assets.append(formula)
        return {'kind': 'formula', 'index': asset_ids[identity],
                'source': (raw_source if raw_source is not None
                           else (formula.markdown if isinstance(formula, Paragraph)
                                 else text[formula.start:formula.end]))}

    for start, end in zip(starts, starts[1:]):
        contained = [f for f in formulas if start <= f.start and f.end <= end]
        consumed += len(contained)
        original = text[start:end]
        indent = post_math_indents.get(start, 0)
        if (len(contained) == 1 and contained[0].display
                and original.strip() == text[contained[0].start:contained[0].end]):
            segments = [image(contained[0], raw_source=original if original != text[contained[0].start:contained[0].end] else None)]
        elif contained and inline_mode == 'paragraphs':
            para_md = _dedent_post_math(original, indent) if indent else original
            parsed_frag = (document.fragment(start, end)
                           if (para_md == original and start in top_set and end in top_set)
                           else None)
            segments = [image(Paragraph(para_md, parsed_frag), raw_source=original)]
        else:
            fragments, pictures, cursor = [], [], start
            for formula in contained:
                fragments.append(text[cursor:formula.start])
                if not formula.display and (inline_mode == 'source' or simple_inline(formula)):
                    fragments.append(code_span(formula.latex))
                else:
                    picture = image(formula)
                    fragments.append(f'〔公式 {picture["index"] + 1}〕')
                    if picture not in pictures:
                        pictures.append(picture)
                cursor = formula.end
            fragments.append(text[cursor:end])
            presentation = ''.join(fragments)
            if inline_mode == 'paragraphs' and not contained and indent:
                presentation = _dedent_post_math(presentation, indent)
            if len(presentation) > renderer.MAX_MARKDOWN_CHARS:
                if contained:
                    # Splitting a list/table around a formula can change its meaning.
                    raise RenderError('mixed_markdown_block_limit')
                for piece in renderer.layout(original):
                    a, b = start + piece['start'], start + piece['end']
                    if piece['mode'] == 'plain':
                        for pos in range(a, b, 3000):
                            stop = min(pos + 3000, b)
                            result.append({'start': pos, 'end': stop,
                                           'segments': [{'kind': 'plain', 'text': text[pos:stop]}]})
                    else:
                        result.append({'start': a, 'end': b, 'segments': [{'kind': 'markdown',
                            'text': piece['prefix'] + text[a:b] + piece['suffix']}]})
                continue
            seg_dict = {'kind': 'markdown', 'text': presentation}
            if presentation != original and not pictures:
                seg_dict['source'] = original
            segments = ([seg_dict] if presentation.strip() else []) + pictures
        result.append({'start': start, 'end': end, 'source': original, 'segments': segments})
    if consumed != len(formulas):
        raise RenderError('formula_crosses_markdown_blocks')
    # Paragraph mode renders bounded batches and packs bounded deliveries. Its
    # asset count spans the whole reply, so it must not be a per-job limit.
    if inline_mode != 'paragraphs' and len(assets) > 20:
        raise RenderError('formula_limit')
    return result, assets


def pack(units, assets, images):
    plan, current, count, chars, pictures = [], None, 0, 0, 0

    def append_chunk(unit, incoming, failures):
        nonlocal current, count, chars, pictures
        text_chars = sum(len(s['text']) for s in incoming if s['kind'] == 'markdown')
        image_count = sum(len(s['image'].get('pages', [s['image']]))
                          for s in incoming if s['kind'] == 'image')
        block_count = image_count + sum(s['kind'] != 'image' for s in incoming)
        if block_count > MAX_BLOCKS or text_chars > renderer.MAX_MARKDOWN_CHARS:
            raise RenderError('mixed_block_limit')
        if current is not None and (count + block_count > MAX_BLOCKS
                                   or chars + text_chars > renderer.MAX_MARKDOWN_CHARS
                                   or pictures + image_count > MAX_IMAGES_PER_PART):
            plan.append(current)
            current, count, chars, pictures = None, 0, 0, 0
        if current is None:
            current = renderer.part(unit['start'], unit['end'], mode='math_mixed') | {'segments': []}
        if 'fallback_start' in unit:
            current['fallback_start'] = min(current.get('fallback_start', current['start']),
                                            unit['fallback_start'])
        current['end'] = unit['end']
        if failures:
            current.setdefault('math_fallbacks', []).extend(failures)
        for segment in incoming:
            if (segment['kind'] == 'markdown' and current['segments']
                    and current['segments'][-1]['kind'] == 'markdown'):
                current['segments'][-1]['text'] += segment['text']
            else:
                current['segments'].append(dict(segment))
        count += block_count
        chars += text_chars
        pictures += image_count

    for unit in units:
        incoming = []
        failures = [{'asset': s['index'], 'reason': images[s['index']]['fallback_reason']}
                    for s in unit['segments'] if s['kind'] == 'formula'
                    and 'fallback_reason' in images[s['index']]]
        if failures:
            incoming = [{'kind': 'markdown', 'text': unit['source']}]
        for segment in unit['segments']:
            if failures:
                break
            if segment['kind'] == 'formula':
                index = segment['index']
                asset = assets[index]
                description = ({'label': '含公式段落', 'alt_text': asset.markdown[:2000],
                                'show_title': False} if isinstance(asset, Paragraph)
                               else {'label': f'公式 {index + 1}', 'latex': asset.latex})
                image = images[index]
                incoming.append({'kind': 'image', 'source': segment['source'], 'image': {
                    'upload_index': index, **image, **description}})
            else:
                incoming.append(segment)
        # A single intact source structure may now have multiple captures.
        # Split its capture group at existing delivery limits, not its Markdown.
        chunks, chunk, size = [], [], 0
        for segment in incoming:
            group = segment.get('image', {}).get('pages')
            pieces = ([{**segment, 'image': {**segment['image'], 'pages': group[pos:pos + MAX_IMAGES_PER_PART]}}
                       for pos in range(0, len(group), MAX_IMAGES_PER_PART)] if group else [segment])
            for piece in pieces:
                n = (len(piece['image'].get('pages', [piece['image']]))
                     if piece['kind'] == 'image' else 0)
                if chunk and size + n > MAX_IMAGES_PER_PART:
                    chunks.append(chunk); chunk, size = [], 0
                chunk.append(piece); size += n
        if chunk:
            chunks.append(chunk)
        for chunk_index, chunk in enumerate(chunks):
            # Accessibility/history carry the source once. A continuation still
            # retains its original range for a complete failure fallback.
            span = (unit if chunk_index == 0 else
                    {**unit, 'start': unit['end'], 'fallback_start': unit['start']})
            append_chunk(span, chunk, failures)
    if current is not None:
        plan.append(current)
    return plan
