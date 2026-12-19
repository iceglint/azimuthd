"""Read-only AGY summaries, native steps and recoverable index chunks."""
from collections import Counter
from contextlib import contextmanager
from io import TextIOWrapper
import re
import json
import sqlite3
from urllib.parse import unquote, urlsplit

from azimuthd.tools.history.onboard_sources.common import Message, open_binary, selected_path, timestamp, user_text
from azimuthd.tools.process.agy_native_input import planner_payload, user_payload


@contextmanager
def connection(path, *, snapshot=False):
    path = selected_path(path)
    sidecars = [selected_path(path.with_name(path.name + suffix)) for suffix in ('-wal', '-shm', '-journal')]
    active = tuple(p.is_file() for p in sidecars)
    if active[2] or (any(active) and (snapshot or not all(active[:2]))):
        raise ValueError('AGY busy: use a stable read-only snapshot or retry')
    before = path.lstat()
    # Avoid SQLite creating sidecars for a WAL-formatted main DB that was
    # cleanly closed. For probe, refuse live WAL rather than updating read marks.
    mode = 'mode=ro' if any(active) else 'mode=ro&immutable=1'
    db = sqlite3.connect(selected_path(path).as_uri()+'?'+mode, uri=True, timeout=0.15)
    try:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        yield db
        after = selected_path(path).lstat()
        if not any(active) and (any(p.is_file() for p in sidecars)
                                 or before.st_mtime_ns != after.st_mtime_ns
                                 or before.st_size != after.st_size or before.st_ino != after.st_ino):
            raise ValueError('AGY snapshot changed during the read')
    finally:
        db.close()


def summaries(db):
    return db.execute("""SELECT s.conversation_id,s.last_user_input_time,s.last_user_input_step_index,
        s.last_modified_time,s.workspace_uris,s.source FROM conversation_summaries s
        WHERE s.parent_conversation_id='' AND s.nesting_depth=0 AND s.agent_name=''
        AND NOT EXISTS(SELECT 1 FROM conversation_parents p WHERE p.conversation_id=s.conversation_id)
        ORDER BY s.conversation_id""")


def machine(row):
    return row['source'].casefold() in {'classifier', 'probe', 'headless_classifier', 'automation', 'system'}


def probe(root, managed):
    groups, times = Counter(), []
    known, pending = 0, 0
    with connection(root / 'conversation_summaries.db', snapshot=True) as db:
        for row in summaries(db):
            if row['conversation_id'] in managed or machine(row) or row['last_user_input_step_index'] < 0:
                continue
            known += 1
            pending += not row['source']
            if t := timestamp(row['last_user_input_time']):
                times.append(t)
            try:
                uris = json.loads(row['workspace_uris'])
                selected = set()
                for uri in uris if isinstance(uris, list) else ():
                    u = urlsplit(uri)
                    if u.scheme == 'file' and not u.netloc and not u.query and not u.fragment:
                        selected.add(unquote(u.path))
                groups.update(selected)
            except (ValueError, TypeError, AttributeError):
                continue
    def leaf(value, index):
        name = re.split(r'[/\\]+', value.rstrip('/\\'))[-1]
        if not name or name in ('.', '..') or ':' in name or any(not c.isprintable() for c in name):
            return f'workspace {index}'
        return name

    # Suggestions use leaf names, not full home paths; resolve only on selection.
    return dict(candidate_sessions=known, pending_identity=pending,
                span=[min(times), max(times)] if times else [],
                workspaces=[{'name': leaf(p, i), 'sessions': n}
                            for i, (p, n) in enumerate(sorted(groups.items(), key=lambda x: (-x[1], x[0]))[:5], 1)])


def offsets(body, wire):
    if not body or not wire:
        return []
    data = body.encode('utf-8')
    pairs = json.loads(wire)
    if not isinstance(pairs, list) or any(
            not isinstance(p, list) or len(p) != 2 or not all(type(x) is int for x in p) for p in pairs):
        raise ValueError('unknown AGY offset format')
    if not pairs or pairs[0][1] != 0 or any(
            not (0 <= offset <= len(data)) or i and (idx <= pairs[i-1][0] or offset < pairs[i-1][1])
            for i, (idx, offset) in enumerate(pairs)):
        raise ValueError('invalid AGY byte boundaries')
    return [(idx, data[start:pairs[i+1][1] if i+1 < len(pairs) else len(data)].decode().rstrip('\n'))
            for i, (idx, start) in enumerate(pairs)]


def transcript(root, ident):
    candidates = (root / 'brain' / ident / '.system_generated' / 'logs' / 'transcript_full.jsonl',
                  root / 'brain' / ident / '.system_generated' / 'logs' / 'transcript.jsonl')
    path = next((p for p in candidates if selected_path(p).is_file()), None)
    out = {}
    if path:
        from azimuthd.tools.inspection.cli_projector import text_of
        with TextIOWrapper(open_binary(path), encoding='utf-8') as rows:
            for line in rows:
                try:
                    row = json.loads(line)
                    idx = int(row['step_index'])
                except (ValueError, KeyError, TypeError):
                    continue
                calls = row.get('tool_calls')
                tools = bool(calls) if isinstance(calls, list) else None
                if row.get('status') not in (None, 3, 'completed') or row.get('channel') == 'commentary':
                    tools = None
                out[idx] = (timestamp(row.get('timestamp')), row.get('type'),
                            tools, text_of(row.get('content')),
                            row.get('input_modality') == 'voice_asr')
    return out


def sessions(root, managed, *, owned):
    if not owned:
        raise ValueError('select a source you own before importing AGY')
    with connection(root / 'conversation_summaries.db') as db:
        for row in summaries(db):
            ident = row['conversation_id']
            if (not ident or '/' in ident or '\\' in ident or ident in {'.', '..'}
                    or ident in managed or machine(row) or row['last_user_input_step_index'] < 0):
                continue
            native = selected_path(root / 'conversations' / (ident + '.db'))
            evidence = transcript(root, ident)
            available = {}
            missing, rejected = set(), set()
            if native.is_file():
                with connection(native) as steps:
                    for idx, kind, status, blob in steps.execute(
                            'SELECT idx,step_type,status,step_payload FROM steps WHERE step_type IN (14,15) ORDER BY idx'):
                        if status != 3:
                            rejected.add(idx)
                            continue
                        if not blob:
                            continue
                        if kind == 14:
                            available[idx] = ('user', user_payload(blob))
                        else:
                            body, tool = planner_payload(blob)
                            available[idx] = ('commentary' if tool else 'final', body)
            # FTS records offsets into separate role streams, not completion status.
            try:
                chunks = db.execute("""SELECT user_body,user_step_byte_offsets,agent_body,agent_step_byte_offsets
                       FROM conversations_fts WHERE conversation_id=? ORDER BY chunk_index""", (ident,))
                for ub, uo, ab, ao in chunks:
                    for idx, body in offsets(ub, uo):
                        if idx not in rejected:
                            available.setdefault(idx, ('user', body))
                    for idx, body in offsets(ab, ao):
                        if idx in available or not body:
                            continue
                        match = evidence.get(idx)
                        if (idx not in rejected and match and match[1] == 'PLANNER_RESPONSE'
                                and match[2] is not None):
                            available[idx] = ('commentary' if match[2] else 'final', match[3] or body)
                            missing.discard(idx)
                        else:
                            missing.add(idx)
            except (ValueError, sqlite3.OperationalError):
                missing.add('unreadable_chunk')
            messages, turn = [], 0
            for idx, (kind, text) in sorted(available.items()):
                if kind == 'user':
                    turn = idx + 1  # stable across native/FTS and incremental imports
                    text = user_text(text)
                if kind == 'commentary' or not turn or not text.strip():
                    continue
                meta = evidence.get(idx)
                ts = meta[0] if meta else 0
                if not ts and idx == row['last_user_input_step_index']:
                    ts = timestamp(row['last_user_input_time'])
                messages.append(Message(str(idx), kind, text, ts, turn, asr=bool(meta and meta[4]),
                                        timestamp_estimated=not ts))
            yield ident, messages, {'unverified_final_steps': len(missing),
                                    'unknown_timestamps': sum(m.timestamp_estimated for m in messages)}
