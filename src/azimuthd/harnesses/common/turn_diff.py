"""Harness-neutral automatic turn diff: native file-change evidence -> a shared Markdown projection.

Each harness adapter only converts its native evidence into a unified patch:

* Codex app-server already sends the cumulative patch (``turn/diff/updated``).
* AGY (ACP) sends ``tool_call_update.content[] = {type: diff, path, oldText?, newText}``
  for each completed edit; :class:`AcpFileChanges` folds them into the same patch form.

Projection (:func:`diff_message`) and folding are shared across IMs.
Collapsed layout, transport and incident intake remain in the IM adapter.
"""
import difflib
import os
import re

VERSION = '2026-11-01-turn-diff-v3-shared'

from azimuthd.tools.inspection.diff_projection import SOURCE_LABELS, diff_message


def _acp_text(value):
    """AGY 1.4.12 sends whole-file texts with one extra transport newline (captured
    2026-11-01 for an edit and a new file). Remove exactly that newline; a missing
    value is an absent file."""
    if not isinstance(value, str):
        return None
    return value[:-1] if value.endswith('\n') else value


def _lines(text):
    # Only '\n' separates lines (git semantics); str.splitlines would also split on
    # form feeds, U+2028 etc. and corrupt hunks.
    parts = text.split('\n')
    lines = [part + '\n' for part in parts[:-1]]
    if parts[-1]:
        lines.append(parts[-1])
    return lines


MAX_FILE_CHARS = 400_000  # per side; larger files get a summary instead of a hunk


class AcpFileChanges:
    """Fold standard ACP diff contents of one turn into a cumulative unified patch.

    Content is staged per toolCallId and committed only when that call reports
    ``completed`` (a later ``failed`` discards it). Per path, the first committed
    ``oldText`` is the turn baseline and the latest ``newText`` is the result, matching
    Codex's cumulative turn diff. Only updates admitted for the current turn should be
    observed (resume replay is gated upstream).
    """

    def __init__(self, workspace=None):
        self.workspace = os.path.realpath(workspace) if workspace else None
        self.files = {}
        self._staged = {}

    def observe(self, update):
        if not isinstance(update, dict):
            return
        call = str(update.get('toolCallId') or '')
        items = [item for item in update.get('content') or ()
                 if isinstance(item, dict) and item.get('type') == 'diff']
        if items:
            self._staged[call] = items
        status = update.get('status')
        if status == 'failed':
            self._staged.pop(call, None)
        elif status == 'completed':
            for item in self._staged.pop(call, ()):
                self._commit(item, literal=update.get("_file_text_literal") is True)

    def observe_event(self, event):
        from azimuthd.harnesses.common.events import AcpEventKind
        if event.kind in (AcpEventKind.TOOL_START, AcpEventKind.TOOL_UPDATE):
            self.observe(dict(event.data))

    def _commit(self, item, *, literal=False):
        path = item.get('path')
        new = item.get('newText') if literal else _acp_text(item.get('newText'))
        if not isinstance(path, str) or not path or '\x00' in path or (new is None and not literal):
            return
        old = item.get('oldText') if literal else _acp_text(item.get('oldText'))
        entry = self.files.get(path)
        if entry is None:
            self.files[path] = {'old': old, 'new': new, 'summary': item.get('_summary')}
        else:
            entry['new'] = new
            entry['summary'] = item.get('_summary')

    def _display(self, path):
        if self.workspace:
            real = os.path.realpath(os.path.join(self.workspace, path))
            if real == self.workspace or real.startswith(self.workspace + os.sep):
                return os.path.relpath(real, self.workspace)
        return path.lstrip('/')

    def patch(self):
        parts = []
        for path, entry in self.files.items():
            old, new = entry['old'], entry['new']
            if old == new and not entry.get('summary'):
                continue
            name = self._display(path)
            header = 'diff --git a/' + name + ' b/' + name + '\n'
            if entry.get('summary'):
                parts.append(header + '(' + entry['summary'] + ')\n')
                continue
            if old is None:
                header += 'new file mode 100644\n'
            if new is None:
                header += 'deleted file mode 100644\n'
            if len(old or '') > MAX_FILE_CHARS or len(new or '') > MAX_FILE_CHARS:
                # Not a unified patch: diff_message shows it verbatim as a short note.
                parts.append(header + '(文件过大，未展开：' + str(len(_lines(old or ''))) +
                             ' 行 → ' + str(len(_lines(new or ''))) + ' 行)\n')
                continue
            lines = list(difflib.unified_diff(
                _lines(old or ''), _lines(new or ''),
                '/dev/null' if old is None else 'a/' + name, '/dev/null' if new is None else 'b/' + name, n=3))
            if not lines:
                if old is None or new is None:
                    parts.append(header)
                continue
            body = []
            for line in lines:
                body.append(line if line.endswith('\n') else line + '\n\\ No newline at end of file\n')
            parts.append(header + ''.join(body))
        return ''.join(parts)
