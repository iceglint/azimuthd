"""Search terms shared by the QA index, ranked retrieval and previews."""
import re

from azimuthd.tools.inspection.text_tokens import _CJK, _WORDS, tokenize_for_fts

# FTS unicode61 splits punctuation; encode the whole identifier as one token
# in a separate namespace. Only QA uses these extra search terms.
_IDENTIFIER = re.compile(r'[A-Za-z0-9]+(?:[._-][A-Za-z0-9]+)+')


def _literal(value):
    return 'ctid' + value.casefold().encode().hex()


def index_tokens(text):
    tokens = tokenize_for_fts(text)
    extra = [_literal(m[0]) for m in _IDENTIFIER.finditer(text)]
    for m in _WORDS.finditer(text):
        if _CJK.match(m[0]) and len(m[0]) > 1:
            extra.extend(m[0])
    return ' '.join((tokens, *extra))


def terms(query):
    return list(dict.fromkeys(
        m[0].casefold()
        for m in re.finditer(f'{_IDENTIFIER.pattern}|{_WORDS.pattern}', query)))


def groups(words, *, prefix=False):
    result = []
    for word in words:
        if _IDENTIFIER.fullmatch(word):
            group = '"' + _literal(word) + '"'
        elif _CJK.match(word):
            # Quote the adjacent bigram sequence rather than allowing
            # disconnected bigrams to match throughout a document.
            bits = [word[i:i+2] for i in range(len(word)-1)]
            group = '"' + ' '.join(bits or [word]) + '"'
        else:
            group = '"' + word + '"' + ('*' if prefix else '')
        result.append(group)
    return result


def snippet(text, query, width=600):
    words = terms(query)
    if len(text) <= width or not words:
        return text[:width] + ('…' if len(text) > width else '')
    pattern = re.compile('|'.join(re.escape(w) for w in sorted(words, key=len, reverse=True)), re.I)
    match = pattern.search(text)
    if not match:
        return text[:width] + '…'
    start = max(0, min(match.start() - width // 3, len(text) - width))
    stop = start + width
    return ('…' if start else '') + text[start:stop] + ('…' if stop < len(text) else '')
