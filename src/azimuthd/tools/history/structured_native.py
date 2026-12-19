"""QA custody for persistent native one-shots which never have a Core turn."""
from pathlib import Path

from . import now_ms, writer


def record_structured_native(qa_path: Path, kind: str, native: str) -> None:
    """Record only the transport identity, not a synthetic conversation or IO."""
    if kind not in ('agy', 'dsh') or not isinstance(native, str) or not native.strip():
        raise ValueError('invalid structured native identity')
    with writer(qa_path) as qa:
        # A one-shot never resumes. Do not overwrite an existing custody owner.
        qa.execute('INSERT OR IGNORE INTO managed_native_sessions VALUES (?,?,?)',
                   (native, f'azimuthd:structured:{kind}', now_ms()))
