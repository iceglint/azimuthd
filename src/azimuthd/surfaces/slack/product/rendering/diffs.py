"""Native collapsible presentation of the existing automatic-diff Markdown."""

import re

VERSION = '2026-11-01-collapsed-automatic-diff-v3'
TITLE = '自动 diff · Codex 原生文件变更'
# Every harness uses the same heading form (turn_diff.diff_message); only the
# harness label varies, e.g. '自动 diff · AGY 原生文件变更'.
_TITLE_RE = re.compile(r'自动 diff · [^\n`]{1,40} 原生文件变更')


def is_title(value):
    return bool(_TITLE_RE.fullmatch(value.strip()))


def title_of(text):
    first = text.split('\n', 1)[0].strip()
    return first if is_title(first) else TITLE


def layout(text):
    from azimuthd.surfaces.slack.product.rendering import renderer
    pieces = renderer.layout(text)
    if len(pieces) > 1 and is_title(text[pieces[0]['start']:pieces[0]['end']]):
        # An oversized fence leaves its heading in a separate Markdown part.
        # The container already displays that heading, so keep it with the first
        # code part instead of constructing an empty rich_text child. Reserve
        # its space before splitting, preserving the existing size budget.
        heading_end = pieces[0]['end']
        pieces = renderer.layout(text[heading_end:],
                                 max_chars=renderer.MAX_MARKDOWN_CHARS - heading_end)
        pieces = [{**piece, 'start': piece['start'] + heading_end,
                   'end': piece['end'] + heading_end} for piece in pieces]
        pieces[0]['start'] = 0
    return [{**piece, 'mode': 'diff_container', 'diff_part': index + 1,
             'diff_parts': len(pieces)} for index, piece in enumerate(pieces)]


def elements(markdown):
    from markdown_it import MarkdownIt
    result = []
    for token in MarkdownIt('commonmark').parse(markdown):
        if token.type in ('fence', 'code_block'):
            result.append({'type': 'rich_text_preformatted', 'language': 'diff',
                           'elements': [{'type': 'text', 'text': token.content}]})
        elif token.type == 'inline':
            if is_title(token.content):
                continue  # The existing heading becomes the visible container title.
            children = []
            for child in token.children or []:
                if child.type in ('text', 'code_inline'):
                    item = {'type': 'text', 'text': child.content}
                    if child.type == 'code_inline':
                        item['style'] = {'code': True}
                    if child.content:
                        children.append(item)
                elif child.type in ('softbreak', 'hardbreak'):
                    children.append({'type': 'text', 'text': '\n'})
                else:
                    raise ValueError('unexpected automatic-diff inline token')
            if children:
                result.append({'type': 'rich_text_section', 'elements': children})
    if not result:
        raise ValueError('empty automatic-diff presentation')
    return result


def payload(text, item, *, bound_fallback_text=True, default_budget=None):
    from azimuthd.surfaces.slack.product.rendering.renderer import SLACK_FALLBACK_TEXT_UTF8_BUDGET, fallback_text
    original = text[item['start']:item['end']]
    markdown = item['prefix'] + original + item['suffix']
    title = title_of(text)
    if item['diff_parts'] > 1:
        title += f" · 第 {item['diff_part']}/{item['diff_parts']} 段"
    eff_default = SLACK_FALLBACK_TEXT_UTF8_BUDGET if default_budget is None else default_budget
    budget = item.get('text_budget', eff_default)
    top_text = fallback_text(original, max_utf8_bytes=budget) if bound_fallback_text else original
    return {'text': top_text, 'blocks': [{
        'type': 'container', 'title': {'type': 'plain_text', 'text': title},
        'is_collapsible': True, 'default_collapsed': True, 'width': 'full',
        'child_blocks': [{'type': 'rich_text', 'elements': elements(markdown)}],
    }]}
