"""Identical, dependency-free token normalization for indexing and querying."""
import re

_WORDS = re.compile(r'[a-zA-Z0-9]+(?:[_-][a-zA-Z0-9]+)*|[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\U00020000-\U0003134f]+|[^\W\d_]+', re.UNICODE)
_CJK = re.compile(r'[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\U00020000-\U0003134f]')


def tokenize_for_fts(text: str) -> str:
    tokens = []
    for match in _WORDS.finditer(text):
        word = match[0].casefold()
        if _CJK.match(word):
            if len(word) == 1:
                tokens.append(word)
            else:
                tokens.extend(word[i:i + 2] for i in range(len(word) - 1))
                if len(word) <= 8:
                    tokens.append(word)
        else:
            tokens.append(word)
            if '_' in word or '-' in word:
                tokens.extend(re.split('[_-]', word))
    return ' '.join(tokens)


def query_groups(text: str) -> list[str]:
    """Each whitespace-delimited term remains required, including short terms."""
    groups = []
    for word in text.split():
        tokens = []
        for match in _WORDS.finditer(word):
            value = match[0]
            normalized = tokenize_for_fts(value).split()
            if _CJK.match(value) and len(value) >= 3:
                normalized = [value[i:i + 2] for i in range(len(value) - 1)]
            tokens.extend(normalized)
        tokens = list(dict.fromkeys(tokens))
        if tokens:
            groups.append('(' + ' AND '.join('"' + t + '"' for t in tokens) + ')')
    return groups
