"""Rasterize only Markdown structures that contain formulas, preserving source."""
import re

from azimuthd.surfaces.slack.product.math.detection import detect, verify_explicit_coverage
from azimuthd.surfaces.slack.product.math.formula import render_job
from azimuthd.surfaces.slack.product.math.service import RenderError
from azimuthd.surfaces.slack.product.math.syntax import Document, math_tokens


def paragraph_latex(source, formula, *, indent=0):
    """Exclude Markdown quote leaders from the expected mathematical content.

    Detection offsets still refer to the untouched source. Markdown's container
    parser removes one leader per enclosing quote before inline math is parsed;
    remove exactly that depth, not every leading '>' (which can be an operator).
    Keep the render copy unchanged so the real parser is checked independently.
    """
    if not formula.display:
        return formula.latex
    prefix = source[source.rfind('\n', 0, formula.start) + 1:formula.start]
    leader = re.match(r'(?: {0,3}>[ \t]?)+', prefix)
    depth = leader[0].count('>') if leader else 0
    lines = formula.latex.split('\n')
    for index in range(1, len(lines)):
        for _ in range(depth):
            marker = re.match(r' {0,3}>[ \t]?', lines[index])
            if marker is None:
                break
            lines[index] = lines[index][marker.end():]
        # Only native list indentation, as recorded on the math block, may be
        # removed. This is not general whitespace normalization of LaTeX.
        if indent:
            lines[index] = re.sub(r'^ {0,' + str(indent) + '}', '', lines[index])
    return '\n'.join(lines)


async def render_paragraphs(config, paragraphs):
    """One result per source: a PNG tuple, or ordered PNG tuples if paginated."""
    if not 1 <= len(paragraphs) <= 20:
        raise RenderError('paragraph_limit')
    entries = []
    for paragraph in paragraphs:
        formulas = detect(paragraph.markdown)
        verify_explicit_coverage(paragraph.markdown, formulas)
        # Twenty is the batch size of source structures, not a formula limit
        # inside one intact structure. Time/raster budgets bound this job;
        # long structures are already captured as consecutive bounded pages.
        if not formulas:
            raise RenderError('formula_limit')
        fragment = paragraph.parsed or Document(paragraph.markdown).fragment()
        if fragment.source != paragraph.markdown:
            raise RenderError('unverified_paragraph')
        tokens = list(math_tokens(fragment.tokens))
        actual = [(t.content, t.meta['display']) for t in tokens]
        expected = [(paragraph_latex(paragraph.markdown, f,
                                    indent=t.meta.get('indent', 0)), f.display)
                    for f, t in zip(formulas, tokens)]
        if len(tokens) != len(formulas) or actual != expected:
            raise RenderError('unverified_paragraph_math')
        entries.append(fragment.entry())

    def validate(result):
        images = result.get('images', [])
        summaries = result.get('paragraphs', [])
        if (result.get('renderer') != 'paragraph' or result.get('version') != 2
                or result.get('math_preserved') is not True
                or result.get('text_preserved') is not True or len(summaries) != len(entries)):
            raise RenderError('unverified_paragraph')
        cursor = 0
        for index, entry in enumerate(entries):
            group = []
            while cursor < len(images) and images[cursor].get('index') == index:
                group.append(images[cursor]); cursor += 1
            if not group:
                raise RenderError('unverified_paragraph')
            summary = summaries[index]
            bounds = summary.get('capture_bounds', {})
            if (summary.get('index') != index or summary.get('page_count') != len(group)
                    or set(bounds) != {'x', 'y', 'width', 'height'}
                    or any(type(v) is not int for v in bounds.values())
                    or bounds['width'] <= 0 or bounds['height'] <= 0):
                raise RenderError('unverified_paragraph')
            previous = None
            for page, image in enumerate(group):
                clip = image.get('clip', {})
                if (image.get('page') != page
                        or image.get('name') != f'paragraph-{index + 1}-{page + 1}.png'
                        or set(clip) != {'x', 'y', 'width', 'height'}
                        or any(type(v) is not int for v in clip.values())
                        or clip['width'] <= 0 or clip['height'] <= 0
                        or image.get('width') != clip['width'] * 2
                        or image.get('height') != clip['height'] * 2
                        or (previous is not None and (clip['x'] != previous['x']
                            or clip['width'] != previous['width']
                            or clip['y'] != previous['y'] + previous['height']))):
                    raise RenderError('unverified_paragraph')
                previous = clip
            if (group[0]['clip']['x'] != bounds['x'] or group[0]['clip']['y'] != bounds['y']
                    or previous['y'] + previous['height'] != bounds['y'] + bounds['height']):
                raise RenderError('unverified_paragraph')
        if cursor != len(images):
            raise RenderError('unverified_paragraph')

    return await render_job(config, 'paragraph_renderer.js', {'paragraphs': entries},
                            validate, max_pixels=2400 * 1600, group_by_index=True)
