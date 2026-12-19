"""Observe native file tools via synchronous AGY hooks, not racing stdout.

Snapshots exist only for the active turn and only for tool-declared paths.
No repository scan, user-file mutation or persistent baseline archive.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import stat
from typing import Any

from azimuthd.harnesses.common.turn_diff import MAX_FILE_CHARS


@dataclass(frozen=True)
class Snapshot:
    exists: bool
    text: str | None = None
    size: int = 0
    reason: str | None = None
    stamp: tuple = ()


def snapshot(path: Path) -> Snapshot:
    try:
        # NONBLOCK protects the observer from a tool path naming a FIFO/device.
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as source:
            st = os.fstat(source.fileno())
            stamp = (st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
            if not stat.S_ISREG(st.st_mode):
                return Snapshot(True, size=st.st_size, reason='非普通文件', stamp=stamp)
            raw = source.read(MAX_FILE_CHARS * 4 + 1)
            if len(raw) > MAX_FILE_CHARS * 4:
                return Snapshot(True, size=st.st_size, reason='文件过大', stamp=stamp)
            try:
                text = raw.decode('utf-8')
            except UnicodeError:
                return Snapshot(True, size=st.st_size, reason='非 UTF-8 文本', stamp=stamp)
            if '\x00' in text:
                return Snapshot(True, size=st.st_size, reason='二进制文件', stamp=stamp)
            if len(text) > MAX_FILE_CHARS:
                return Snapshot(True, size=st.st_size, reason='文件过大', stamp=stamp)
            return Snapshot(True, text=text, size=st.st_size)
    except FileNotFoundError:
        return Snapshot(False)
    except OSError as exc:
        return Snapshot(True, reason=type(exc).__name__)


def tool_paths(payload: dict[str, Any], cwd: Path) -> list[Path]:
    """Read actual native tool arguments (not replacement text or shell guesses).

    AGY exposes edit_file Path, write_to_file TargetFile, notebook_edit
    NotebookPath and move/delete path fields; lower-case equivalents are used
    by compatible tools. Do not treat search/read directory arguments as writes.
    """
    tool = payload.get('toolCall') or {}
    name = str(tool.get('name') or '').lower()
    if not any(word in name for word in ('edit', 'write', 'replace', 'delete', 'move', 'rename', 'patch', 'sed_file')):
        return []
    args = tool.get('args') or {}
    if isinstance(args, str):
        import json
        try:
            args = json.loads(args)
        except ValueError:
            return []
    if not isinstance(args, dict):
        return []
    keys = {'path', 'targetfile', 'filepath', 'filename', 'absolutepath',
            'notebookpath', 'oldpath', 'newpath', 'sourcepath', 'destinationpath'}
    result = []
    for key, value in args.items():
        if key.replace('_', '').lower() in keys and isinstance(value, str) and value and '\x00' not in value:
            path = Path(os.path.realpath(cwd / value))
            if path not in result:
                result.append(path)
    return result


class StreamFileChanges:
    def __init__(self, cwd: Path, emit):
        self.cwd, self.emit = cwd, emit
        self.pending: dict[str, dict[Path, Snapshot]] = {}
        self.baselines: dict[Path, Snapshot] = {}
        self.errors: set[str] = set()

    def clear(self):
        self.pending.clear()
        self.baselines.clear()
        self.errors.clear()

    def before(self, payload):
        call = str(payload.get('stepIdx', ''))
        self.pending[call] = {p: snapshot(p) for p in tool_paths(payload, self.cwd)}

    def after(self, payload):
        call = str(payload.get('stepIdx', ''))
        before = self.pending.pop(call, {})
        if payload.get('error'):
            return
        for path, old in before.items():
            self.baselines.setdefault(path, old)
        self.finish()

    def finish(self):
        contents = []
        for path, old in self.baselines.items():
            new = snapshot(path)
            item = {'type': 'diff', 'path': str(path),
                    'oldText': old.text if old.exists else None,
                    'newText': new.text if new.exists else None}
            if old.reason or new.reason:
                item['_summary'] = f'未展开：{old.reason or new.reason}；{old.size} 字节 → {new.size} 字节'
            contents.append(item)
        if contents:
            self.emit({'sessionUpdate': 'file_changes', 'toolCallId': 'stream-file-net',
                       'status': 'completed', '_file_text_literal': True,
                       'content': contents})
