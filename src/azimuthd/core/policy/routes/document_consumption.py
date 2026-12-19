"""Best-effort evidence emitted only by consumers after choosing a document."""
from __future__ import annotations

from azimuthd.tools.process.environment import env_value
import hashlib
import json
import os
from pathlib import Path
import time

from azimuthd.core.policy.routes.hot_document import DocumentReceipt, write_receipt
from azimuthd.tools.process.atomic_files import atomic_write_json


def process_identity():
    try:
        birth = Path('/proc/self/stat').read_text().rsplit(')', 1)[1].split()[19]
    except OSError:
        birth = 'unknown'
    return f'{os.getpid()}-{birth}'


def gc_receipts(directory, *, retention_seconds=86400, now=None):
    """Remove old receipts only when their recorded process is demonstrably gone."""
    cutoff = (time.time() if now is None else now) - retention_seconds
    removed = 0
    for folder in (Path(directory), Path(directory) / 'consumers'):
        try:
            paths = folder.glob('*.json')
            for path in paths:
                try:
                    metadata = path.lstat()
                    if path.is_symlink() or not path.is_file() or metadata.st_mtime >= cutoff:
                        continue
                    row = json.loads(path.read_text())
                    pid_text, birth = row['instance_id'].partition(':')[0].split('-', 1)
                    if not pid_text.isdecimal() or not birth.isdecimal():
                        continue
                    try:
                        actual = (Path('/proc') / pid_text / 'stat').read_text().rsplit(')', 1)[1].split()[19]
                    except FileNotFoundError:
                        actual = None
                    if actual == birth:
                        continue
                    # Do not unlink a file replaced after inspection.
                    current = path.lstat()
                    if (current.st_ino, current.st_mtime_ns) != (metadata.st_ino, metadata.st_mtime_ns):
                        continue
                    path.unlink()
                    removed += 1
                except (OSError, ValueError, TypeError, KeyError, IndexError):
                    continue
        except OSError:
            continue
    return removed


def generation_name(value):
    if isinstance(value, dict):
        return str(value.get('git_commit') or value.get('package_version') or 'unknown')
    return str(value or 'unknown')


def code_generation():
    image = getattr(__loader__, 'image', None)
    return generation_name(getattr(image, 'generation', None) or env_value('AZIMUTH_GENERATION'))


def register_consumer(directory, document, *, boundary, generation=None, platforms=(), target=None, targets=None):
    """Declare an expected reader before its first consumption, without blocking it."""
    try:
        identity = f'{process_identity()}:{boundary}'
        key = hashlib.sha256(f'{document.path}:{identity}:{target}'.encode()).hexdigest()[:32]
        atomic_write_json(Path(directory)/'consumers'/(key+'.json'), {
            'document': str(document.path), 'instance_id': identity, 'boundary': boundary,
            'generation': generation_name(generation or code_generation()), 'platforms': list(platforms),
            'target': target, 'targets': list(targets) if targets is not None else None},
            mode=0o600, preserve_mode=False)
    except Exception:
        pass


def expected_consumers(directory, document, target):
    result = []
    for path in (Path(directory)/'consumers').glob('*.json'):
        try:
            row = json.loads(path.read_text())
            if (row['document'] == str(Path(document).absolute())
                    and (not row['platforms'] or target.platform in row['platforms'])
                    and row.get('target') in (None, f'{target.platform}:{target.channel}')
                    and (row.get('targets') is None or f'{target.platform}:{target.channel}' in row['targets'])):
                result.append(row)
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return result


def record_consumption(directory, document, target, *, boundary, code_generation=None, current=True):
    try:
        snapshot = document._good
        identity = f'{process_identity()}:{boundary}'
        name = f'{document.path}:{target.platform}:{target.channel}'
        receipt = DocumentReceipt(name, identity, generation_name(code_generation or globals()['code_generation']()), boundary,
                                  snapshot.version if snapshot else None, snapshot.digest if snapshot else None,
                                  time.time(), None if current else 'document_unavailable',
                                  'applied' if current else 'failed')
        key = hashlib.sha256(f'{name}:{identity}:{boundary}'.encode()).hexdigest()[:32]
        return write_receipt(Path(directory)/(key + '.json'), receipt)
    except Exception:
        return False
