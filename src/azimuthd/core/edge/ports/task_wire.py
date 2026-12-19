"""Shared spellings of the Azimuthd task wire contract."""

CREDENTIAL_KINDS = ('task', 'service', 'surface', 'admin', 'activity', 'scheduler')


def canonical_task_path(path: str) -> str:
    if path.startswith('/cortex/v1/'):
        return path.removeprefix('/cortex')
    return path


def credential_header(headers, kind: str):
    """Prefer the canonical value even when explicitly empty."""
    canonical = headers.get(f'x-azimuth-{kind}')
    return headers.get(f'x-cortex-{kind}') if canonical is None else canonical
