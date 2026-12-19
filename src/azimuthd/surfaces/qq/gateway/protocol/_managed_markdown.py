"""Split a managed Markdown block without changing its on-disk delimiters."""


def split_block(
    text: str, *pairs: tuple[str, str],
) -> tuple[str, str, str, tuple[str, str]] | None:
    present = [(start, end) for start, end in pairs if start in text or end in text]
    if not present:
        return None
    if len(present) != 1:
        raise ValueError("Multiple managed block dialects.")
    start, end = present[0]
    if text.count(start) != 1 or text.count(end) != 1 or text.index(start) > text.index(end):
        raise ValueError("Managed block markers are malformed.")
    before, rest = text.split(start, 1)
    raw, after = rest.split(end, 1)
    return before, raw, after, (start, end)
