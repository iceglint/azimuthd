"""One math-aware Markdown token stream for default mixed presentation.

Source detection remains an independent coverage witness. Only this parser
decides production Markdown structure and HTML; Node only typesets its math.
"""
from dataclasses import dataclass

from markdown_it import MarkdownIt
from markdown_it.common.utils import escapeHtml

from azimuthd.surfaces.slack.product.math.detection import detect, formula_at, inline_literal_end
from azimuthd.surfaces.slack.product.math.service import RenderError


def inline_math(state, silent):
    if state.src[state.pos] not in ('$', '\\'):
        return False
    formula = formula_at(state.src, state.pos, bytearray(len(state.src)))
    if formula is None:
        # An unmatched double opener is one literal delimiter, not a chance
        # to reinterpret its second dollar as a different inline opener.
        if state.src.startswith('$$', state.pos):
            if not silent:
                state.pending += '$$'
            state.pos += 2
            return True
        return False
    # The native inline parser owns literals; a currency opener must not
    # consume their dollar. Share the lexer's literal rule, not a second parse.
    for cursor in range(formula.start, formula.end):
        if inline_literal_end(state.src, cursor) is not None:
            return False
    if not silent:
        token = state.push('math', '', 0)
        token.content = formula.latex
        token.meta = {'display': formula.display}
    state.pos = formula.end
    return True


def block_math(state, start, end, silent):
    if state.is_code_block(start):
        return False
    first = state.src[state.bMarks[start] + state.tShift[start]:state.eMarks[start]]
    if not first.startswith(('$$', '\\[')):
        return False
    # Use the container's native source view: quote/list leaders have already
    # been accounted for by MarkdownIt, including lazy list continuation.
    lines = []
    for stop in range(start, end):
        line = state.getLines(stop, stop + 1, state.blkIndent, False)
        if stop == start:
            line = line.lstrip()
        if not line.strip():
            return False
        lines.append(line)
        closing = '$$' if first.startswith('$$') else '\\]'
        if closing not in (line[2:] if stop == start else line):
            continue
        source = '\n'.join(lines)
        formula = formula_at(source, 0, bytearray(len(source)))
        if formula:
            if source[formula.end:].strip():
                return False  # same-line prose belongs to the inline parser
            if silent:
                return True
            token = state.push('math', '', 0)
            token.block = True
            token.map = [start, stop + 1]
            token.content = formula.latex
            token.meta = {'display': True, 'indent': state.blkIndent}
            state.line = stop + 1
            return True
    return False


def math_tokens(tokens):
    for token in tokens:
        if token.type == 'math':
            yield token
        elif token.children:
            yield from math_tokens(token.children)


def math_html(tokens, index, options, env):
    if env.get('prose_only'):
        return ''
    token = tokens[index]
    number = len(env['formulas'])
    env['formulas'].append({'latex': token.content, 'display': token.meta['display']})
    tag = 'div' if token.block else 'span'
    style = 'math-block' if token.meta['display'] else 'math-inline'
    return f'<{tag} class="math-node {style}" data-math-slot="{number}"></{tag}>'


def literal_html(tokens, index, options, env):
    return escapeHtml(tokens[index].content)


def no_images(tokens, index, options, env):
    # The previous local renderer had no resource bundle; do not silently
    # substitute missing network images with broken/empty image elements.
    raise RenderError('unsupported_image_reference')


def _pick_pipe_sentinel(source):
    for code in range(0xE000, 0xF900):
        ch = chr(code)
        if ch not in source:
            return ch
    return None


def _protect_table_math_pipes(source):
    if '|' not in source or ('$' not in source and '\\' not in source):
        return source, None
    sentinel = _pick_pipe_sentinel(source)
    if sentinel is None:
        return source, None
    formulas = detect(source)
    if not formulas:
        return source, None
    pieces, cursor, changed = [], 0, False
    for formula in formulas:
        span = source[formula.start:formula.end]
        if '\n' not in span and '\r' not in span and '|' in span:
            line_start = source.rfind('\n', 0, formula.start) + 1
            line_end = source.find('\n', formula.end)
            if line_end < 0:
                line_end = len(source)
            outside = source[line_start:formula.start] + source[formula.end:line_end]
            if '|' in outside:
                pieces.append(source[cursor:formula.start])
                pieces.append(span.replace('|', sentinel))
                cursor = formula.end
                changed = True
    if not changed:
        return source, None
    pieces.append(source[cursor:])
    return ''.join(pieces), sentinel


def restore_table_math_pipes(state):
    sentinel = state.env.get('_pipe_sentinel')
    if not sentinel:
        return
    for token in state.tokens:
        if token.content and sentinel in token.content:
            token.content = token.content.replace(sentinel, '|')


def parser():
    md = MarkdownIt('default', {'html': True, 'breaks': True, 'linkify': False})
    md.core.ruler.before('inline', 'restore_table_math_pipes', restore_table_math_pipes)
    md.inline.ruler.before('escape', 'math', inline_math)
    md.block.ruler.before('fence', 'math', block_math,
                         {'alt': ['paragraph', 'reference', 'blockquote', 'list']})
    md.renderer.rules.update(math=math_html, html_inline=literal_html,
                             html_block=literal_html, image=no_images)
    return md


@dataclass
class Fragment:
    source: str
    tokens: list
    md: MarkdownIt
    env: dict

    def entry(self):
        env = {**self.env, 'formulas': []}
        html = self.md.renderer.render(self.tokens, self.md.options, env)
        prose = self.md.renderer.render(self.tokens, self.md.options,
                                       {**self.env, 'prose_only': True})
        return {'source': self.source, 'html': html, 'prose': prose,
                'formulas': env['formulas']}


class Document:
    def __init__(self, source):
        masked, sentinel = _protect_table_math_pipes(source)
        self.source, self.md, self.env = source, parser(), ({'_pipe_sentinel': sentinel} if sentinel else {})
        self.tokens = self.md.parse(masked, self.env)
        offsets = [0]
        for line in source.splitlines(keepends=True):
            offsets.append(offsets[-1] + len(line))
        self.offsets = offsets
        top_starts = {0, len(source)}
        starts = {0, len(source)}
        post_math_indents = {}
        blockquote_depth = 0
        table_depth = 0
        for token in self.tokens:
            if token.type == 'blockquote_open':
                blockquote_depth += 1
            elif token.type == 'blockquote_close':
                blockquote_depth = max(0, blockquote_depth - 1)
            elif token.type == 'table_open':
                table_depth += 1
            elif token.type == 'table_close':
                table_depth = max(0, table_depth - 1)
            if token.level == 0 and token.nesting != -1 and token.map:
                top_starts.add(offsets[token.map[0]])
                top_starts.add(offsets[token.map[1]])
                starts.add(offsets[token.map[0]])
                starts.add(offsets[token.map[1]])
            elif blockquote_depth == 0 and table_depth == 0 and token.map:
                if token.level == 1 and token.type == 'list_item_open':
                    starts.add(offsets[token.map[0]])
                    starts.add(offsets[token.map[1]])
                elif token.type == 'math' and token.block:
                    starts.add(offsets[token.map[0]])
                    end_off = offsets[token.map[1]]
                    starts.add(end_off)
                    indent = token.meta.get('indent', 0) if token.meta else 0
                    if indent > 0:
                        post_math_indents[end_off] = max(post_math_indents.get(end_off, 0), indent)
        self.top_starts = sorted(top_starts)
        self.starts = sorted(starts)
        self.post_math_indents = post_math_indents

    def fragment(self, start=0, end=None):
        end = len(self.source) if end is None else end
        tokens, offset = [], 0
        for token in self.tokens:
            if token.level == 0 and token.nesting != -1 and token.map:
                offset = self.offsets[token.map[0]]
            if start <= offset < end:
                tokens.append(token)
        return Fragment(self.source[start:end], tokens, self.md, self.env)
