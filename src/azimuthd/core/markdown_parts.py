"""Lossless source spans for Markdown and fenced blocks."""
import re

MAX_MARKDOWN_CHARS = 12000

def part(start, end, *, mode='markdown', prefix='', suffix='', reason=None):
    return dict(start=start, end=end, mode=mode, prefix=prefix, suffix=suffix, reason=reason)


def plain_parts(start, end, reason, max_chars=MAX_MARKDOWN_CHARS):
    size = min(3500, max_chars)
    return [part(i, min(i + size, end), mode='plain', reason=reason)
            for i in range(start, end, size)]


def fenced_parts(text, start, end, max_chars=MAX_MARKDOWN_CHARS):
    source = text[start:end]
    opening = re.match(r' {0,3}(`{3,}|~{3,})([^\r\n]*)\r?\n', source)
    if opening is None:
        return plain_parts(start, end, 'oversized_fence', max_chars)
    marker = opening[1]
    prefix = opening[0]
    suffix = '\n' + marker + '\n'
    if len(prefix) + len(suffix) >= max_chars - 1:
        return plain_parts(start, end, 'oversized_fence_marker', max_chars)
    closed = bool(re.fullmatch(r' {0,3}' + re.escape(marker[0]) +
                              '{' + str(len(marker)) + r',}[ \t]*', source.rstrip().splitlines()[-1]))
    result = []
    cursor = start
    while cursor < end:
        lead = '' if cursor == start else prefix
        tail = '' if closed else suffix
        if len(lead) + end - cursor + len(tail) <= max_chars:
            result.append(part(cursor, end, prefix=lead, suffix=tail))
            break
        capacity = max_chars - len(lead) - len(suffix)
        stop = cursor + capacity
        newline = text.rfind('\n', cursor, stop)
        if newline >= cursor and newline + 1 > cursor + (len(prefix) if cursor == start else 0):
            stop = newline + 1
        result.append(part(cursor, stop, prefix=lead, suffix=suffix))
        cursor = stop
    return result
