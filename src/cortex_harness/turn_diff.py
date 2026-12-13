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

SOURCE_LABELS = {'codex': 'Codex', 'agy': 'AGY'}


def diff_message(raw, source='codex'):
    """Project ordinary unified hunks as readable changes, not Git transport headers."""
    def code(body):
        fence='`'*max(3,1+max((len(x) for x in re.findall(r'`+',body)),default=0))
        return fence+'diff\n'+body.rstrip('\n')+'\n'+fence

    sections=[]
    for patch in re.split(r'(?=^diff --git )',raw,flags=re.M):
        if not patch.strip():continue
        old_path=new_path=None;old_left=new_left=0;hunks=[];current=None;valid=True;attributes=[]
        # Split on '\n' only: str.splitlines also breaks on form feeds/U+2028 inside lines.
        for source_line in re.findall(r'[^\n]*\n|[^\n]+$',patch):
            line=source_line[:-1] if source_line.endswith('\n') else source_line
            if line.startswith('\\ No newline at end of file') and current is not None:
                current['lines'].append(line);continue
            if old_left or new_left:
                prefix=line[:1]
                if prefix not in (' ','-','+'):
                    valid=False;break
                old_left-=prefix in (' ','-');new_left-=prefix in (' ','+')
                if old_left<0 or new_left<0:
                    valid=False;break
                if prefix in ('-','+'):current['lines'].append(line)
                continue
            header=re.match(r'^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@',line)
            if header:
                old_left=int(header[2] or 1);new_left=int(header[4] or 1)
                current={'old':header[1],'new':header[3],'lines':[]};hunks.append(current)
            elif not hunks and line.startswith('--- '):old_path=line[4:].split('\t',1)[0]
            elif not hunks and line.startswith('+++ '):new_path=line[4:].split('\t',1)[0]
            elif not hunks and line.startswith(('diff --git ','index ')):continue
            elif not hunks and line.startswith(('old mode ','new mode ','new file mode ',
                    'deleted file mode ','rename from ','rename to ','copy from ','copy to ',
                    'similarity index ','dissimilarity index ')):
                attributes.append(line)
            else:
                # Do not silently discard an unrecognized patch extension.
                valid=False;break
        if not valid or old_left or new_left or not hunks or not old_path or not new_path:
            sections.append(code(patch));continue
        path=old_path if new_path=='/dev/null' else new_path
        if path.startswith(('a/','b/')):path=path[2:]
        tick='`'*(1+max((len(x) for x in re.findall(r'`+',path)),default=0))
        sections.append('文件：'+tick+' '+path+' '+tick)
        if attributes:sections.append(code('\n'.join(attributes)))
        for hunk in hunks:
            if not hunk['lines']:continue
            if len(hunks)>1:
                sections.append('原第 '+hunk['old']+' 行 → 新第 '+hunk['new']+' 行')
            sections.append(code('\n'.join(hunk['lines'])))
    label=SOURCE_LABELS.get(source,str(source))
    return '自动 diff · '+label+' 原生文件变更\n\n'+'\n\n'.join(sections)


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
        from .events import AcpEventKind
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
