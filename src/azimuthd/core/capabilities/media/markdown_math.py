"""Shared pure-stdlib Markdown math tokenization, masking, and delimiter normalization."""
from __future__ import annotations

from dataclasses import dataclass
import re

_FENCE_OPEN_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
DEFAULT_HTML_TAG_RE = re.compile(
    r"^<(?:/?[A-Za-z][A-Za-z0-9-]*(?:\s+[A-Za-z_:][A-Za-z0-9_.:-]*(?:\s*=\s*(?:\"[^\"]*\"|'[^']*'|[^\s\"'=<>`]+))?)*\s*/?|!--[\s\S]*?-->)"
)
_AUTOLINK_URI_RE = re.compile(r"<[A-Za-z][A-Za-z0-9+.-]{1,31}:[^<>\s]*>")
_AUTOLINK_EMAIL_RE = re.compile(r"<[^<>\s@]+@[^<>\s@]+>")
_REF_DEF_RE = re.compile(r"^ {0,3}\[[^\]\n]+\]:[^\n]*", re.M)


@dataclass(frozen=True)
class Formula:
    start: int
    end: int
    latex: str
    display: bool


def escaped(text: str, index: int) -> bool:
    cursor = index - 1
    while cursor >= 0 and text[cursor] == "\\":
        cursor -= 1
    return (index - cursor - 1) % 2 == 1


def formula_at(text: str, cursor: int, mask: bytearray) -> Formula | None:
    opening = next((s for s in ("\\[", "\\(", "$$", "$") if text.startswith(s, cursor)), None)
    if opening is None:
        return None
    closing = {"\\[": "\\]", "\\(": "\\)", "$$": "$$", "$": "$"}[opening]
    display = opening in ("\\[", "$$")
    begin, stop, end = cursor + len(opening), cursor + len(opening), None
    while stop < len(text):
        if mask[stop] or (not display and text[stop] in "\r\n"):
            break
        if text.startswith(closing, stop) and not escaped(text, stop):
            end = stop + len(closing)
            break
        stop += 1
    body = text[begin:stop]
    valid = end is not None and bool(body.strip()) and "\n\n" not in body
    if opening == "$":
        valid = (
            valid
            and not body[0].isspace()
            and not body[-1].isspace()
            and (not cursor or not text[cursor - 1].isdigit())
            and (end == len(text) or not text[end].isdigit())
            and not text.startswith("$$", stop)
        )
    return Formula(cursor, end, body, display) if valid and end is not None else None


def inline_literal_end(text: str, cursor: int) -> int | None:
    """Code spans and link destinations cannot supply a math closing delimiter."""
    if text[cursor] == "`" and not escaped(text, cursor):
        run_match = re.match(r"`+", text[cursor:])
        if run_match:
            run = run_match.group(0)
            closing = re.search(r"(?<!`)" + re.escape(run) + r"(?!`)", text[cursor + len(run) :])
            if closing:
                return cursor + len(run) + closing.end()
    elif text.startswith("](", cursor) and not escaped(text, cursor):
        depth, pos = 1, cursor + 2
        while pos < len(text) and depth:
            if not escaped(text, pos):
                depth += (text[pos] == "(") - (text[pos] == ")")
            pos += 1
        if depth == 0:
            return pos
    return None


def scan_inline_literals_and_html(
    text: str,
    mask: bytearray,
    *,
    include_html: bool = True,
    html_tag_re: re.Pattern[str] = DEFAULT_HTML_TAG_RE,
) -> bytearray:
    """Mask link reference definitions, inline code/destinations, and non-math HTML tags."""
    for match in _REF_DEF_RE.finditer(text):
        mask[match.start() : match.end()] = b"\x01" * len(match.group(0))

    cursor, math_end = 0, 0
    while cursor < len(text):
        if mask[cursor] or escaped(text, cursor):
            cursor += 1
            continue
        if cursor >= math_end:
            formula = formula_at(text, cursor, mask)
            if formula:
                math_end = formula.end
        end = inline_literal_end(text, cursor)
        if end is None and include_html and cursor >= math_end and text[cursor] == "<":
            tag_match = (
                html_tag_re.match(text[cursor:])
                or _AUTOLINK_URI_RE.match(text[cursor:])
                or _AUTOLINK_EMAIL_RE.match(text[cursor:])
            )
            if tag_match:
                end = cursor + len(tag_match.group(0))
        if end is not None:
            mask[cursor:end] = b"\x01" * (end - cursor)
            cursor = end
        else:
            cursor += 1
    return mask


def stdlib_literal_mask(text: str, *, include_html: bool = True) -> bytearray:
    mask = bytearray(len(text))
    lines = text.splitlines(keepends=True)
    offset = 0
    fence_char = ""
    fence_len = 0
    prev_blank = True
    in_indented_code = False

    for line in lines:
        line_len = len(line)
        stripped = line.rstrip("\r\n")
        if fence_char:
            mask[offset : offset + line_len] = b"\x01" * line_len
            if re.match(rf"^ {{0,3}}{re.escape(fence_char)}{{{fence_len},}}[ \t]*$", stripped):
                fence_char = ""
                fence_len = 0
                prev_blank = False
            offset += line_len
            continue

        open_match = _FENCE_OPEN_RE.match(stripped)
        if open_match and (open_match.group(1)[0] != "`" or "`" not in open_match.group(2)):
            fence_char = open_match.group(1)[0]
            fence_len = len(open_match.group(1))
            mask[offset : offset + line_len] = b"\x01" * line_len
            prev_blank = False
            in_indented_code = False
            offset += line_len
            continue

        is_blank = not stripped.strip()
        is_indented = stripped.startswith(("    ", "\t"))
        if is_indented and (prev_blank or in_indented_code):
            in_indented_code = True
            mask[offset : offset + line_len] = b"\x01" * line_len
        elif is_blank and in_indented_code:
            mask[offset : offset + line_len] = b"\x01" * line_len
        else:
            in_indented_code = False
            prev_blank = is_blank
        offset += line_len

    return scan_inline_literals_and_html(text, mask, include_html=include_html)


def detect_with_mask(text: str, mask: bytearray) -> list[Formula]:
    if not text:
        return []
    found: list[Formula] = []
    cursor = 0
    while cursor < len(text):
        if mask[cursor] or escaped(text, cursor):
            cursor += 1
            continue
        formula = formula_at(text, cursor, mask)
        if formula:
            found.append(formula)
            cursor = formula.end
        else:
            cursor += 2 if text.startswith(("\\[", "\\(", "$$"), cursor) else 1
    return found


def normalize_with_mask(text: str, mask: bytearray, formulas: list[Formula]) -> str:
    if not text:
        return text
    starts = {formula.start: formula for formula in formulas}
    output: list[str] = []
    cursor = 0
    while cursor < len(text):
        formula = starts.get(cursor)
        if formula:
            delimiter = "$$" if formula.display else "$"
            output.append(delimiter + formula.latex + delimiter)
            cursor = formula.end
        else:
            if text[cursor] == "$" and not mask[cursor] and not escaped(text, cursor):
                output.append("\\")
            output.append(text[cursor])
            cursor += 1
    return "".join(output)


def detect_formulas(text: str) -> list[Formula]:
    if not text:
        return []
    return detect_with_mask(text, stdlib_literal_mask(text))


def normalize_markdown_math(text: str, formulas: list[Formula] | None = None) -> str:
    """Convert \\[...\\]/\\(...\\) to $$/$ and escape bare currency dollars outside literals."""
    if not text:
        return text
    mask = stdlib_literal_mask(text)
    if formulas is None:
        formulas = detect_with_mask(text, mask)
    return normalize_with_mask(text, mask, formulas)
