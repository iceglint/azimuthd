"""Explicit, append-only import of external harness conversation IO."""
from contextlib import closing, nullcontext
from dataclasses import dataclass
from itertools import groupby
import json
from pathlib import Path
import re

from .. import agy_native_input, cli_projector, opencode_source, trace_sources as sources
from ..trace_schema import canonical_repo_root
from . import conversation, event, ms, now_ms, ro, writer
from .project import clean_final, obj, remember_native

ENGINES = ('codex', 'claude', 'agy', 'dsh', 'opencode')
SHELL = re.compile(r'<(environment_context|system-reminder|command-message|local-command-stdout|local-command-caveat|command-name|command-args)>.*?</\1>', re.S)


@dataclass(frozen=True)
class Source:
    path: Path
    native_id: str
    workspace: str = ''
    title: str = ''
    subagent: bool = False
    model: str = ''


@dataclass(frozen=True)
class IO:
    key: str
    kind: str
    text: str
    timestamp: int


def blocks(value):
    if isinstance(value, str):
        return value
    return '\n'.join(p.get('text') or '' for p in value or () if isinstance(p, dict)
                     and p.get('type') in ('text','input_text','output_text'))


def clean_user(text):
    if text.startswith('# AGENTS.md instructions for '):
        return ''
    return cli_projector.parse_input_envelope(SHELL.sub('', text))[0]


class ExternalIOImporter:
    def __init__(self, name):
        self.name = name

    def discover(self, roots=None):
        kind = self.name
        if roots is None:
            roots = {'codex': sources.codex_roots, 'claude': sources.claude_roots, 'agy': sources.agy_roots,
                     'dsh': sources.dsh_roots, 'opencode': sources.opencode_databases}[kind]()
        patterns = {'codex': 'rollout-*.jsonl', 'claude': '*.jsonl', 'agy': 'transcript.jsonl',
                    'dsh': 'session*.jsonl.zstd', 'opencode': 'opencode.db'}
        files = sorted({p.resolve() for root in roots for p in
                        ([root] if root.is_file() and root.match(patterns[kind]) else root.rglob(patterns[kind]))
                        if p.is_file() and not sources.excluded(p)})
        if kind == 'dsh':
            files = list(sources.dsh_latest(files))
        for path in files:
            if kind == 'opencode':
                with opencode_source.connect(path) as db:
                    for raw in db.execute('SELECT * FROM session_v2 ORDER BY id'):
                        row = dict(raw)
                        yield Source(path, row['id'], row.get('directory') or '', row.get('title') or '',
                                     bool(row.get('parent_id')), str(row.get('model') or ''))
                continue
            meta = self.metadata(path)
            if meta.native_id:
                yield meta

    def metadata(self, path):
        kind = self.name
        if kind == 'agy':
            parents = path.parts
            pos = len(parents) - 1 - parents[::-1].index('brain') if 'brain' in parents else None
            native = parents[pos+1] if pos is not None else path.parent.name
            return Source(path, native)
        native = path.parent.name if kind == 'dsh' else ''
        workspace, subagent = '', False
        with sources.logical_stream(path, kind) as handle:
            for line in handle:
                try:
                    record = json.loads(line)
                except (ValueError, UnicodeDecodeError):
                    continue
                if kind == 'codex' and record.get('type') == 'session_meta':
                    meta = record.get('payload') or {}
                    return Source(path, meta.get('id') or '', meta.get('cwd') or '', subagent=bool(
                        isinstance(meta.get('source'), dict) and meta['source'].get('subagent')))
                if kind == 'dsh' and record.get('type') == 'session':
                    meta = record.get('data') or record
                    return Source(path, meta.get('id') or meta.get('session_id') or native, meta.get('cwd') or '')
                if kind == 'claude' and record.get('type') in ('user','assistant') and 'message' in record:
                    subagent |= bool(record.get('isSidechain'))
                    native = ((record.get('agentId') or path.stem) if subagent else
                              (record.get('sessionId') or path.stem))
                    workspace = record.get('cwd') or ''
                    if workspace:
                        break
        if kind == 'claude' and not workspace and path.parent.name.startswith('-'):
            workspace = path.parent.name.replace('-', '/')
        return Source(path, native, workspace, subagent=subagent)

    def extract_io(self, source, cursor, include_subagents=False):
        if self.name == 'opencode':
            return self._opencode(source, cursor)
        path = source.path
        if self.name == 'agy' and path.with_name('transcript_full.jsonl').is_file():
            path = path.with_name('transcript_full.jsonl')
        stat = path.stat()
        same = (cursor.get('path') == str(path) and cursor.get('inode') == stat.st_ino
                and cursor.get('device') == stat.st_dev and cursor.get('size', 0) <= stat.st_size)
        if same and cursor.get('size') == stat.st_size and cursor.get('mtime_ns') == stat.st_mtime_ns:
            return [], cursor
        append = same and self.name != 'dsh' and stat.st_size > cursor.get('size', 0)
        line_no = cursor.get('line_no', 0) if append else 0
        offset = cursor.get('byte_offset', 0) if append else 0
        retained, agy_events = [], []
        with sources.logical_stream(path, self.name) as handle:
            if offset:
                handle.seek(offset)
            for raw in handle:
                try:
                    data = json.loads(raw)
                except (UnicodeDecodeError, ValueError):
                    if not raw.endswith(b'\n') and handle.seekable():
                        break  # writer may not have published the full record yet
                    line_no += 1
                    offset += len(raw)
                    continue
                line_no += 1
                offset += len(raw)
                result = self._line(data, line_no, include_subagents)
                if result:
                    retained.append(result)
                    if self.name == 'agy' and result.kind == 'user':
                        agy_events.append(dict(kind='user', step_index=str(data.get('step_index', '')),
                                               clean_text=result.text, raw_text=result.text))
        if agy_events:
            restored = iter(agy_native_input.restore(agy_events, source.path))
            retained = [IO(r.key,r.kind,next(restored)['clean_text'],r.timestamp) if r.kind == 'user' else r
                        for r in retained]
        return retained, dict(path=str(path), device=stat.st_dev, inode=stat.st_ino, size=stat.st_size,
                              mtime_ns=stat.st_mtime_ns, byte_offset=offset, line_no=line_no)

    def _line(self, d, line, include_subagents):
        kind = self.name
        typ = d.get('type')
        ts = d.get('timestamp') or d.get('created_at') or d.get('time')
        key = d.get('uuid') or d.get('id') or d.get('step_index') or line
        if kind == 'codex':
            data = d.get('payload') or {}
            if typ != 'response_item' or data.get('type') != 'message' or data.get('phase') == 'commentary':
                return None
            role, text = data.get('role'), blocks(data.get('content'))
            key = data.get('id') or key
        elif kind == 'claude':
            if d.get('isMeta') or d.get('isApiErrorMessage') or (d.get('isSidechain') and not include_subagents):
                return None
            msg = d.get('message') or {}
            content = msg.get('content') or []
            if typ == 'assistant' and isinstance(content,list) and any(p.get('type') == 'tool_use' for p in content):
                return None
            role, text = typ, blocks(content)
        elif kind == 'agy':
            if typ == 'USER_INPUT':
                role = 'user'
            elif typ == 'PLANNER_RESPONSE' and not d.get('tool_calls'):
                role = 'assistant'
            else:
                return None
            key = d.get('step_index', key)
            text = cli_projector.text_of(d.get('content'))
        else:
            data = d.get('data') or {}
            msg = data.get('message') or data
            content = msg.get('content') or []
            if typ not in ('user/message','assistant/message') or any(
                    p.get('type') == 'tool-call' for p in content if isinstance(p,dict)):
                return None
            key = msg.get('id') or key
            role, text = typ.split('/')[0], blocks(content)
        if role not in ('user','assistant') or not ts:
            return None
        text = clean_user(text) if role == 'user' else clean_final(text)
        return IO(str(key), 'user' if role == 'user' else 'final', text, ms(ts)) if text.strip() else None

    def _opencode(self, source, cursor):
        retained = []
        with opencode_source.connect(source.path) as db:
            stamp, count, part_count = db.execute("""SELECT max(t),
               (SELECT count(*) FROM session_message WHERE session_id=?),
               (SELECT count(*) FROM session_part WHERE session_id=?)
               FROM (SELECT max(time_updated) t FROM session_message WHERE session_id=?
                     UNION ALL SELECT max(time_updated) FROM session_part WHERE session_id=?)""",
                (source.native_id,)*4).fetchone()
            if (stamp,count,part_count) == (cursor.get('last_updated_ms'),cursor.get('message_count'),
                                           cursor.get('part_count')):
                return [], cursor
            seq = cursor.get('last_seq', 0)
            # When a prior message was finalized or edited, inspect it again.
            if seq and db.execute('''SELECT 1 FROM session_message m WHERE session_id=? AND seq<=? AND
                (time_updated>=? OR EXISTS (SELECT 1 FROM session_part p WHERE p.message_id=m.id AND p.time_updated>=?))
                LIMIT 1''', (source.native_id, seq, cursor['last_updated_ms'], cursor['last_updated_ms'])).fetchone():
                seq = 0
            # Re-read the last open question on append. A later tool message
            # can identify a preceding uncompleted text message as commentary.
            if seq:
                preceding = db.execute("""SELECT max(seq) FROM session_message
                    WHERE session_id=? AND type='user' AND seq<=?""",(source.native_id,seq)).fetchone()[0]
                seq = preceding - 1 if preceding else 0
            candidate = None
            for _, group in groupby(opencode_source.records(db,source.native_id,seq), key=lambda r:r['id']):
                parts = list(group)
                first = parts[0]
                seq = max(seq, first['seq'])
                if not first['time_created'] or first['message_type'] not in ('user','assistant'):
                    continue
                msg = obj(first['message_data'])
                user = first['message_type'] == 'user'
                if not user and (any(p['part_type'] == 'tool' for p in parts)
                                 or msg.get('finish') in ('tool-calls','tool_calls','unknown')):
                    candidate = None
                    continue
                text = '\n'.join(t for p in parts if p['part_type'] == 'text'
                                 and (t := obj(p['part_data']).get('text')))
                text = clean_user(msg.get('text') or text) if user else clean_final(text)
                entry = IO(first['id'], 'user' if user else 'final', text, first['time_created'])
                if user:
                    if candidate:
                        retained.append(candidate)
                    candidate = None
                    if text.strip():
                        retained.append(entry)
                elif text.strip():
                    timing = msg.get('time')
                    if msg.get('finish') or isinstance(timing,dict) and timing.get('completed'):
                        retained.append(entry)
                        candidate = None
                    else:
                        candidate = entry
        # Only the identity is persisted. On a changed snapshot the open
        # question is read again; pending text never becomes a QA event at EOF.
        return retained, dict(last_seq=seq, last_updated_ms=stamp, message_count=count,
                              part_count=part_count,
                              pending_message=candidate.key if candidate else None)


def import_all(path, core_path, engine='all', roots=None, *, dry_run=False, include_subagents=False):
    result = dict(imported_events=0, managed_skipped=0, sources=0, dry_run=dry_run)
    with (closing(ro(core_path)) if core_path.is_file() else nullcontext()) as core:
        managed = set()
        if core is not None:
            managed.update(r[0] for r in core.execute('SELECT DISTINCT native_session_id FROM turns WHERE native_session_id IS NOT NULL'))
            for native, bindings in core.execute("SELECT json_extract(data,'$.native_session_id'),json_extract(data,'$.config.native_sessions') FROM sessions"):
                managed.add(native)
                managed.update(v for v in obj(bindings).values() if isinstance(v,str))
        if path.is_file():
            with closing(ro(path)) as db:
                managed.update(r[0] for r in db.execute('SELECT native_session_id FROM managed_native_sessions'))
        for name in ENGINES if engine == 'all' else (engine,):
            importer = ExternalIOImporter(name)
            for source in importer.discover(roots):
                if source.native_id in managed:
                    result['managed_skipped'] += 1
                    continue
                if source.subagent and not include_subagents:
                    continue
                conv = f'ext:{name}:{source.native_id}'
                current = {}
                if path.is_file():
                    with closing(ro(path)) as db:
                        row = db.execute('SELECT cursor_json FROM import_cursors WHERE source_kind=? AND native_session_id=?',
                                         (name, source.native_id)).fetchone()
                        current = obj(row[0]) if row else {}
                rows, cursor = importer.extract_io(source,current,include_subagents)
                result['sources'] += 1
                if dry_run:
                    result['imported_events'] += len(rows)
                    continue
                if not rows and (cursor == current or not current and not cursor.get('pending_message')):
                    continue
                with writer(path) as db:
                    if db.execute('SELECT 1 FROM managed_native_sessions WHERE native_session_id=?',
                                  (source.native_id,)).fetchone():
                        result['managed_skipped'] += 1
                        continue
                    if core is not None:
                        remember_native(db,core)
                        if db.execute('SELECT 1 FROM managed_native_sessions WHERE native_session_id=?',
                                      (source.native_id,)).fetchone():
                            result['managed_skipped'] += 1
                            continue
                    conversation(db,conv,origin='imported_harness',source_kind=name,trust_scope='owner_private',
                                 workspace=source.workspace,repo_key=canonical_repo_root(source.workspace),
                                 title=source.title,native_session_id=source.native_id,
                                 source_locator=f'{name}:{source.native_id}')
                    turn = db.execute('SELECT coalesce(max(turn_no),0) FROM qa_events WHERE conv_id=?',(conv,)).fetchone()[0]
                    max_turn = turn
                    count = 0
                    for row in rows:
                        key = 'ext:' + row.key
                        known = db.execute('SELECT turn_no FROM qa_events WHERE conv_id=? AND source_event_key=?',
                                           (conv,key)).fetchone()
                        if known:
                            turn = known[0]
                            continue
                        if row.kind == 'user' or not turn:
                            max_turn += 1
                            turn = max_turn
                        user = row.kind == 'user'
                        count += bool(event(db,conv,key,row.kind,row.text,row.timestamp,turn_no=turn,
                                            input_modality='text' if user else '',text_source='typed' if user else '',
                                            actor_role='owner' if user else 'assistant',is_owner=int(user),
                                            harness=name,model=source.model))
                    db.execute('''INSERT INTO import_cursors VALUES(?,?,?,?,?,?,?)
                        ON CONFLICT(source_kind,native_session_id) DO UPDATE SET source_path=excluded.source_path,
                        cursor_json=excluded.cursor_json, imported_events=import_cursors.imported_events+excluded.imported_events,
                        updated_at=excluded.updated_at''',
                        (name,source.native_id,str(source.path),conv,json.dumps(cursor),count,now_ms()))
                    result['imported_events'] += count
    return result
