"""C2C source-preserving Markdown compiler; broker owns its durable plans.

Source spans are exact. Continuation headers/fences are presentation only.
Native block expansion is estimated, not Slack's private parser contract.
"""
import json

VERSION = '2026-10-17-c2c-structural-plans-v5'
MAX_BLOCKS = 50
MAX_TABLE_ROWS = 100
MAX_TABLE_SOURCE = 10000  # Conservative bound on documented cell-text total.


def table_parts(source, start, max_chars):
    from azimuthd.surfaces.slack.product.rendering.renderer import part
    lines = source.splitlines(keepends=True)
    header = ''.join(lines[:2])
    budget = min(max_chars, MAX_TABLE_SOURCE)
    result, cursor, begin, chars, rows = [], start, start, 0, 0
    for n, line in enumerate(lines):
        prefix = '' if begin == start else header
        if n >= 2 and (len(prefix) + chars + len(line) > budget or rows >= MAX_TABLE_ROWS - 1):
            if chars == 0 or (begin == start and n == 2):return []
            result.append(part(begin, cursor, prefix=prefix))
            begin, chars, rows, prefix = cursor, 0, 0, header
        if len(prefix) + chars + len(line) > budget:return []
        cursor += len(line); chars += len(line)
        if n >= 2 and line.strip():rows += 1
    result.append(part(begin, start + len(source), prefix='' if begin == start else header))
    return result


def render_layout(text, *, max_chars=12000):
    """Compile every size, then pack complete structures against message budgets.

    Adjacent prose/list/code structures share a rich-text run; headings, tables
    and dividers start separate blocks. This is a packing estimate.
    Definite Slack rejections still use adaptive retries; no total-input cap.
    """
    from azimuthd.surfaces.slack.product.rendering.renderer import part, plain_parts, fenced_parts
    if not isinstance(max_chars, int) or max_chars < 1:
        raise ValueError('positive Markdown part size required')
    if not text:return []
    try:
        from markdown_it import MarkdownIt
    except ImportError:
        return plain_parts(0, len(text), 'markdown_parser_unavailable', max_chars)
    tokens = MarkdownIt('commonmark').enable('table').parse(text)
    offsets = [0]
    for line in text.splitlines(keepends=True):offsets.append(offsets[-1] + len(line))
    tops = {offsets[t.map[0]]: t for t in tokens
            if t.level == 0 and t.nesting != -1 and t.map}
    starts = sorted({0, len(text), *tops})
    units = []
    for start, end in zip(starts, starts[1:]):
        token = tops.get(start)
        kind = token.type if token else 'whitespace'
        source = text[start:end]
        if kind == 'table_open':
            pieces = table_parts(source, start, max_chars)
        elif end - start <= max_chars:
            pieces = [part(start, end)]
        elif kind == 'fence':
            pieces = fenced_parts(text, start, end, max_chars)
        elif kind == 'paragraph_open':
            pieces = paragraph_parts(source, start, max_chars)
        else:pieces = []
        for item in pieces or plain_parts(start, end, 'oversized_markdown_block', max_chars):
            units.append((item, 'none' if kind == 'whitespace' else
                          'separate' if kind in ('table_open', 'heading_open', 'hr') else 'rich',
                          len(item['prefix']) + item['end'] - item['start'] if kind == 'table_open' else 0))
    result, blocks, table_chars, previous = [], 0, 0, 'none'
    for item, category, cell_bound in units:
        count = int(category != 'none' and not (category == previous == 'rich'))
        if (result and item['mode'] == result[-1]['mode'] == 'markdown'
                and not any(item[k] or result[-1][k] for k in ('prefix', 'suffix'))
                and item['end'] - result[-1]['start'] <= max_chars
                and blocks + count <= MAX_BLOCKS
                and table_chars + cell_bound <= MAX_TABLE_SOURCE):
            result[-1]['end'] = item['end']; blocks += count; table_chars += cell_bound
        else:
            result.append(item); blocks, table_chars = int(category != 'none'), cell_bound
        if category != 'none':previous = category
    cursor = 0
    for item in result:
        if item['start'] != cursor or item['end'] <= cursor:
            raise ValueError('noncontiguous C2C source plan')
        if item['mode'] == 'markdown' and len(item['prefix']) + item['end'] - cursor + len(item['suffix']) > max_chars:
            raise ValueError('oversized C2C presentation')
        cursor = item['end']
    if cursor != len(text):raise ValueError('incomplete C2C source plan')
    return result


def paragraph_parts(source, start, max_chars):
    """Continue a paragraph only when independent parses retain inline semantics."""
    from markdown_it import MarkdownIt
    from azimuthd.surfaces.slack.product.rendering.renderer import part
    parser = MarkdownIt('commonmark').enable('table')
    continuation = '（续）\n'

    def signature(fragments):
        result = []
        for text, prefix in fragments:
            tokens = parser.parse(prefix + text)
            if [t.type for t in tokens if t.level == 0 and t.nesting == 1] != ['paragraph_open']:
                return None
            children = next(t.children for t in tokens if t.type == 'inline')
            for index, token in enumerate(children):
                content = token.content
                if index == 0 and prefix:
                    label = prefix.rstrip('\n')
                    if token.type != 'text' or not content.startswith(label):return None
                    content = content[len(label):]
                # A message boundary replaces a paragraph's soft line break.
                # Hard breaks, code spans, emphasis, links and image alt tokens
                # remain part of the semantic comparison.
                if token.type == 'softbreak' or (token.type == 'text' and not content):continue
                item = (token.type, content, token.tag, token.nesting,
                        tuple(sorted(token.attrs.items())), token.markup,
                        json.dumps([t.as_dict() for t in token.children] if token.children else None,
                                   sort_keys=True, ensure_ascii=False))
                if result and token.type == 'text' and result[-1][0] == 'text':
                    result[-1] = (item[0], result[-1][1] + content, *item[2:])
                else:result.append(item)
        return result

    pieces, fragments, cursor = [], [], 0
    while cursor < len(source):
        prefix = continuation if cursor else ''
        capacity = max_chars - len(prefix)
        if capacity <= 0:return []
        end = min(cursor + capacity, len(source))
        if end < len(source):
            newline = source.rfind('\n', cursor, end)
            if newline >= cursor:end = newline + 1
        fragments.append((source[cursor:end], prefix))
        pieces.append(part(start + cursor, start + end, prefix=prefix))
        cursor = end
    expected = signature([(source, '')])
    return pieces if expected is not None and signature(fragments) == expected else []
