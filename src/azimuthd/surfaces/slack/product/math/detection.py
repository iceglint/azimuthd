"""Conservative source-preserving math detection outside Markdown literals."""
import re

from markdown_it import MarkdownIt
from markdown_it.common.html_re import HTML_TAG_RE

from azimuthd.core.capabilities.media.markdown_math import Formula, detect_with_mask, escaped, formula_at, inline_literal_end, normalize_with_mask, scan_inline_literals_and_html


def literal_mask(text, *, include_html=True):
    mask = bytearray(len(text))
    offsets = [0]
    for line in text.splitlines(keepends=True):
        offsets.append(offsets[-1] + len(line))
    for token in MarkdownIt('commonmark', {'html': include_html}).parse(text):
        if token.type in ('fence', 'code_block', 'html_block') and token.map:
            a, b = (offsets[n] for n in token.map)
            mask[a:b] = b'\1' * (b - a)
    return scan_inline_literals_and_html(
        text, mask, include_html=include_html, html_tag_re=HTML_TAG_RE
    )


def detect(text):
    return detect_with_mask(text, literal_mask(text))


def verify_explicit_coverage(text, formulas):
    """Witness explicit TeX pairs independently of detection's HTML exclusions.

    This deliberately does not call detect/formula_at. Code and destinations
    remain literal; HTML must not hide a complete explicit formula from the
    delivery check. An omitted formula becomes an audited rendering failure.
    """
    from azimuthd.surfaces.slack.product.math.service import RenderError
    mask = literal_mask(text, include_html=False)
    # Real HTML blocks/attributes remain literal, but only the opening
    # delimiter's location matters: a later '<' inside math cannot hide it.
    html_ranges, offsets = [], [0]
    for line in text.splitlines(keepends=True):
        offsets.append(offsets[-1] + len(line))
    for token in MarkdownIt('commonmark').parse(text):
        if token.type == 'html_block' and token.map:
            html_ranges.append(tuple(offsets[n] for n in token.map))
    for tag in re.finditer('<', text):
        match = HTML_TAG_RE.match(text[tag.start():])
        if match:
            html_ranges.append((tag.start(), tag.start() + match.end()))
    covered = {(f.start, f.end) for f in formulas}
    for match in re.finditer(r'\\[\[(]', text):
        start = match.start()
        if (mask[start] or escaped(text, start) or any(f.start <= start < f.end for f in formulas)
                or any(a <= start < b for a, b in html_ranges)):
            continue
        closing = '\\]' if match[0] == '\\[' else '\\)'
        end = text.find(closing, match.end())
        while end >= 0 and escaped(text, end):
            end = text.find(closing, end + 2)
        if end < 0:
            continue
        body = text[match.end():end]
        if (body.strip() and '\n\n' not in body and not any(mask[start:end + 2])
                and (closing == '\\]' or not any(c in body for c in '\r\n'))
                and (start, end + 2) not in covered):
            raise RenderError('unverified_math_coverage')


def normalize(text, formulas):
    """The existing service accepts dollar delimiters; preserve original elsewhere."""
    return normalize_with_mask(text, literal_mask(text), formulas)


_LABELED_ARROW_RE = re.compile(
    r'^\\x(right|left)arrow(?:\[([^\]]*)\])?\{(.*)\}$',
    re.DOTALL,
)
_FONT_WRAPPER_INNER_RE = re.compile(
    r'\\(?:text|mathrm|textrm|texttt|mathsf|textbf|mathbf|boldsymbol|mathit|mathcal|operatorname)\{([^{}]*)\}'
)
_HEAVY_LATEX_RE = re.compile(
    r'\\(?:frac|dfrac|tfrac|cfrac|binom|dbinom|tbinom|choose|sqrt|begin|end|matrix|pmatrix|bmatrix|vmatrix|Vmatrix|cases|aligned|align|array|substack|overset|underset|stackrel|overbrace|underbrace|widehat|widetilde|overrightarrow|overleftarrow)\b'
)
_PURE_ARROW_MAP = {
    '\\longleftrightarrow': '⟷',
    '\\Longleftrightarrow': '⟺',
    '\\longrightarrow': '⟶',
    '\\longleftarrow': '⟵',
    '\\Longrightarrow': '⟹',
    '\\Longleftarrow': '⟸',
    '\\leftrightarrow': '↔',
    '\\Leftrightarrow': '⇔',
    '\\rightarrow': '→',
    '\\leftarrow': '←',
    '\\Rightarrow': '⇒',
    '\\Leftarrow': '⇐',
    '\\implies': '⟹',
    '\\impliedby': '⟸',
    '\\iff': '⟺',
    '\\longmapsto': '⟼',
    '\\mapsto': '↦',
    '\\updownarrow': '↕',
    '\\uparrow': '↑',
    '\\downarrow': '↓',
    '\\to': '→',
    '\\gets': '←',
    '\\sim': '~',
}
_BB_MAP = {
    'R': 'ℝ', 'N': 'ℕ', 'Z': 'ℤ', 'Q': 'ℚ', 'C': 'ℂ',
    'E': '𝔼', 'P': 'ℙ', 'I': '𝕀', '1': '𝟙',
}
_COMBINING_ACCENT_MAP = {
    'hat': '\u0302',
    'bar': '\u0304',
    'overline': '\u0304',
    'tilde': '\u0303',
    'vec': '\u20d7',
    'dot': '\u0307',
    'ddot': '\u0308',
    'check': '\u030c',
}
_ACCENT_RE = re.compile(
    r'\\(hat|bar|overline|tilde|vec|dot|ddot|check)(?:\{\s*([^\s\\{}])\s*\}|\s+([A-Za-z0-9α-ωΑ-Ωℝℕℤℚℂ𝔼ℙ𝕀𝟙ℓℏ]))'
)
_UNDERLINE_RE = re.compile(r'\\underline\{\s*([A-Za-z0-9α-ωΑ-Ω ]+)\s*\}')
_INLINE_MACRO_MAP = (
    ('\\longleftrightarrow', '⟷'),
    ('\\Longleftrightarrow', '⟺'),
    ('\\longrightarrow', '⟶'),
    ('\\longleftarrow', '⟵'),
    ('\\Longrightarrow', '⟹'),
    ('\\Longleftarrow', '⟸'),
    ('\\leftrightarrow', '↔'),
    ('\\Leftrightarrow', '⇔'),
    ('\\rightarrow', '→'),
    ('\\leftarrow', '←'),
    ('\\Rightarrow', '⇒'),
    ('\\Leftarrow', '⇐'),
    ('\\implies', '⟹'),
    ('\\impliedby', '⟸'),
    ('\\iff', '⟺'),
    ('\\longmapsto', '⟼'),
    ('\\mapsto', '↦'),
    ('\\updownarrow', '↕'),
    ('\\uparrow', '↑'),
    ('\\downarrow', '↓'),
    ('\\to', '→'),
    ('\\gets', '←'),
    ('\\dots', '...'),
    ('\\ldots', '...'),
    ('\\cdots', '...'),
    ('\\vdots', '...'),
    ('\\ddots', '...'),
    ('\\leq', '≤'),
    ('\\geq', '≥'),
    ('\\neq', '≠'),
    ('\\le', '≤'),
    ('\\ge', '≥'),
    ('\\ne', '≠'),
    ('\\approx', '≈'),
    ('\\simeq', '≃'),
    ('\\equiv', '≡'),
    ('\\sim', '~'),
    ('\\pm', '±'),
    ('\\mp', '∓'),
    ('\\times', '×'),
    ('\\div', '÷'),
    ('\\cdot', '·'),
    ('\\ast', '*'),
    ('\\star', '⋆'),
    ('\\circ', '∘'),
    ('\\bullet', '•'),
    ('\\oplus', '⊕'),
    ('\\otimes', '⊗'),
    ('\\odot', '⊙'),
    ('\\infty', '∞'),
    ('\\propto', '∝'),
    ('\\ll', '≪'),
    ('\\gg', '≫'),
    ('\\subset', '⊂'),
    ('\\subseteq', '⊆'),
    ('\\supset', '⊃'),
    ('\\supseteq', '⊇'),
    ('\\in', '∈'),
    ('\\notin', '∉'),
    ('\\ni', '∋'),
    ('\\cup', '∪'),
    ('\\cap', '∩'),
    ('\\setminus', '\\'),
    ('\\emptyset', '∅'),
    ('\\varnothing', '∅'),
    ('\\forall', '∀'),
    ('\\exists', '∃'),
    ('\\neg', '¬'),
    ('\\lnot', '¬'),
    ('\\land', '∧'),
    ('\\wedge', '∧'),
    ('\\lor', '∨'),
    ('\\vee', '∨'),
    ('\\succ', '≻'),
    ('\\prec', '≺'),
    ('\\succeq', '⪰'),
    ('\\preceq', '⪯'),
    ('\\mid', '|'),
    ('\\parallel', '||'),
    ('\\|', '||'),
    ('\\top', '⊤'),
    ('\\bot', '⊥'),
    ('\\perp', '⊥'),
    ('\\nabla', '∇'),
    ('\\partial', '∂'),
    ('\\sum', '∑'),
    ('\\prod', '∏'),
    ('\\int', '∫'),
    ('\\oint', '∮'),
    ('\\argmin', 'argmin'),
    ('\\argmax', 'argmax'),
    ('\\arg', 'arg'),
    ('\\min', 'min'),
    ('\\max', 'max'),
    ('\\sup', 'sup'),
    ('\\inf', 'inf'),
    ('\\log', 'log'),
    ('\\ln', 'ln'),
    ('\\exp', 'exp'),
    ('\\sin', 'sin'),
    ('\\cos', 'cos'),
    ('\\tan', 'tan'),
    ('\\tanh', 'tanh'),
    ('\\det', 'det'),
    ('\\dim', 'dim'),
    ('\\lim', 'lim'),
    ('\\alpha', 'α'),
    ('\\beta', 'β'),
    ('\\gamma', 'γ'),
    ('\\delta', 'δ'),
    ('\\epsilon', 'ε'),
    ('\\varepsilon', 'ε'),
    ('\\zeta', 'ζ'),
    ('\\eta', 'η'),
    ('\\theta', 'θ'),
    ('\\vartheta', 'θ'),
    ('\\iota', 'ι'),
    ('\\kappa', 'κ'),
    ('\\lambda', 'λ'),
    ('\\mu', 'μ'),
    ('\\nu', 'ν'),
    ('\\xi', 'ξ'),
    ('\\pi', 'π'),
    ('\\varpi', 'π'),
    ('\\rho', 'ρ'),
    ('\\varrho', 'ρ'),
    ('\\sigma', 'σ'),
    ('\\varsigma', 'σ'),
    ('\\tau', 'τ'),
    ('\\upsilon', 'υ'),
    ('\\phi', 'φ'),
    ('\\varphi', 'φ'),
    ('\\chi', 'χ'),
    ('\\psi', 'ψ'),
    ('\\omega', 'ω'),
    ('\\Gamma', 'Γ'),
    ('\\Delta', 'Δ'),
    ('\\Theta', 'Θ'),
    ('\\Lambda', 'Λ'),
    ('\\Xi', 'Ξ'),
    ('\\Pi', 'Π'),
    ('\\Sigma', 'Σ'),
    ('\\Upsilon', 'Υ'),
    ('\\Phi', 'Φ'),
    ('\\Psi', 'Ψ'),
    ('\\Omega', 'Ω'),
    ('\\ell', 'ℓ'),
    ('\\hbar', 'ℏ'),
    ('\\prime', "'"),
    ('\\left', ''),
    ('\\right', ''),
    ('\\bigl', ''),
    ('\\bigr', ''),
    ('\\Bigl', ''),
    ('\\Bigr', ''),
    ('\\big', ''),
    ('\\Big', ''),
    ('\\!', ''),
    ('\\qquad', ' '),
    ('\\quad', ' '),
    ('\\,', ' '),
    ('\\;', ' '),
    ('\\:', ' '),
    ('\\ ', ' '),
    ('\\_', '_'),
    ('\\{', '{'),
    ('\\}', '}'),
    ('\\%', '%'),
    ('\\&', '&'),
    ('\\#', '#'),
)


def _inline_code_span(text: str) -> str:
    marker = '`' * (1 + max([len(m[0]) for m in re.finditer(r'`+', text)], default=0))
    padding = ' ' if text.startswith(('`', ' ')) or text.endswith(('`', ' ')) else ''
    return marker + padding + text + padding + marker


def _unwrap_text_label(raw: str) -> str | None:
    s = raw.strip()
    for _ in range(3):
        next_s = _FONT_WRAPPER_INNER_RE.sub(r'\1', s)
        if next_s == s:
            break
        s = next_s
    s = s.replace('\\_', '_').strip()
    if not s or any(ch in s for ch in '\\{}^') or '\n' in s or '\r' in s:
        return None
    return s


def _apply_inline_macros(text: str) -> str:
    replaced = text
    for macro, uni in _INLINE_MACRO_MAP:
        if macro in replaced:
            if macro[-1].isalpha():
                replaced = re.sub(re.escape(macro) + r'(?![A-Za-z])', lambda _, u=uni: u, replaced)
            else:
                replaced = replaced.replace(macro, uni)
    return replaced


def _unwrap_font_wrappers(text: str) -> str:
    replaced = text
    for _ in range(4):
        next_replaced = _FONT_WRAPPER_INNER_RE.sub(r'\1', replaced)
        if next_replaced == replaced:
            break
        replaced = next_replaced
    return replaced


def inline_unicode(formula: Formula) -> str | None:
    """Convert 1D non-display inline math to a backtick code span (or plain Unicode for pure arrows)."""
    if formula.display:
        return None
    s = formula.latex.strip()
    if not s or '\n' in s or '\r' in s:
        return None
    if _HEAVY_LATEX_RE.search(s):
        return None
    if s in _PURE_ARROW_MAP:
        return _PURE_ARROW_MAP[s]
    m = _LABELED_ARROW_RE.match(s)
    if m:
        direction, sub, sup = m.group(1), m.group(2), m.group(3)
        sup_text = _unwrap_text_label(sup)
        if sup_text is None:
            return None
        if sub is not None and sub.strip():
            sub_text = _unwrap_text_label(sub)
            if sub_text is None:
                return None
            label = f'{sup_text}/{sub_text}'
        else:
            label = sup_text
        return f'—[{label}]→' if direction == 'right' else f'←[{label}]—'
    replaced = re.sub(
        r'\\mathbb(?:\{([A-Za-z0-9])\}|\s+([A-Za-z0-9]))',
        lambda match: _BB_MAP.get(match.group(1) or match.group(2), match.group(1) or match.group(2)),
        s,
    )
    replaced = re.sub(
        r'\\Delta\s*(?=\\(?:text|mathrm|textrm|texttt|mathsf|textbf|mathbf))',
        'Δ',
        replaced,
    )
    replaced = _apply_inline_macros(replaced)
    replaced = _unwrap_font_wrappers(replaced)
    replaced = _apply_inline_macros(replaced)
    replaced = _ACCENT_RE.sub(
        lambda match: (match.group(2) or match.group(3)) + _COMBINING_ACCENT_MAP[match.group(1)],
        replaced,
    )
    replaced = _UNDERLINE_RE.sub(
        lambda match: ''.join((ch + '\u0332' if not ch.isspace() else ch) for ch in match.group(1)),
        replaced,
    )
    replaced = _unwrap_font_wrappers(replaced)
    replaced = re.sub(r'([_^])\{([A-Za-z0-9_\u0300-\u036f\u20d7]+)\}', r'\1\2', replaced)
    replaced = re.sub(r'\s+', ' ', replaced).strip()
    if not replaced or '\\' in replaced:
        return None
    return _inline_code_span(replaced)


def _is_table_row(text: str, formula: Formula) -> bool:
    line_start = text.rfind('\n', 0, formula.start) + 1
    line_end = text.find('\n', formula.end)
    if line_end < 0:
        line_end = len(text)
    outside = text[line_start:formula.start] + text[formula.end:line_end]
    return '|' in outside


def _replace_formulas(text: str, start: int, end: int, replacements: list[tuple[Formula, str]]) -> str:
    out: list[str] = []
    cursor = start
    for f, uni in replacements:
        if '|' in uni and uni.startswith('`') and _is_table_row(text, f):
            uni = uni.replace('|', '∣')
        out.append(text[cursor:f.start])
        if uni.startswith('`') and f.start > cursor and text[f.start - 1] == '`':
            out.append(' ')
        out.append(uni)
        if uni.endswith('`') and f.end < end and text[f.end] == '`':
            out.append(' ')
        cursor = f.end
    out.append(text[cursor:end])
    return ''.join(out)


def simplify_trivial_math(text: str) -> str:
    """Per fine-grained Markdown unit, convert 1D inline math to code spans / Unicode arrows when that unit has no display/2D math."""
    formulas = detect(text)
    if not formulas:
        return text
    try:
        from azimuthd.surfaces.slack.product.math.syntax import Document
        starts = [s for s in Document(text).starts if not any(f.start < s < f.end for f in formulas)]
    except Exception:
        starts = [0, len(text)]
    if len(starts) < 2:
        starts = [0, len(text)]
    pieces: list[str] = []
    changed = False
    for a, b in zip(starts, starts[1:]):
        contained = [f for f in formulas if a <= f.start and f.end <= b]
        if not contained:
            pieces.append(text[a:b])
            continue
        replacements: list[tuple[Formula, str]] = []
        block_convertible = True
        for f in contained:
            uni = inline_unicode(f)
            if uni is None:
                block_convertible = False
                break
            replacements.append((f, uni))
        if not block_convertible:
            pieces.append(text[a:b])
        else:
            pieces.append(_replace_formulas(text, a, b, replacements))
            changed = True
    return ''.join(pieces) if changed else text
