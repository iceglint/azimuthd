"""Project short read-only Core snapshots into an independent SQLite ledger."""
from contextlib import closing
import json

from .. import local_config
from ..trace_schema import canonical_repo_root, privacy_scope
from . import conversation, event, now_ms, ro, writer

# Cursor on immutable admission time, not a mutable terminal-state filter.
# Nonterminal rows are carried separately so a late completion cannot be skipped.
STREAMS = {
    'core_inbox': ('inbox', 'item_id', 'created', 'session_id'),
    'core_turns': ('turns', 'turn_id', 'started', 'session_id'),
    'core_deliveries': ('deliveries', 'delivery_id', 'created', 'source_session'),
}
LIVE = {
    'core_turns': ('running', 'presenting', 'unknown'),
    'core_inbox': ('queued', 'processing', 'preparing', 'staged', 'unknown', 'buffered'),
    'core_deliveries': ('pending', 'sending', 'retrying', 'delivery_unknown', 'delivery_failed'),
}


def obj(value, default=None):
    return json.loads(value) if value else ({} if default is None else default)


def profile_names():
    try:
        data = obj(local_config.preference_file().read_text())
    except FileNotFoundError:
        return {}
    profiles = data.get('profiles') or {}
    return {str(p.get('channel_id') or key): str(p.get('name') or key)
            for key, p in profiles.items() if isinstance(p, dict)}


def remember_native(qa, core):
    rows = core.execute("SELECT session_id,json_extract(data,'$.native_session_id'),"
                        "json_extract(data,'$.config.native_sessions') FROM sessions")
    for sid, native, bindings in rows:
        for value in (native, *obj(bindings).values()):
            if isinstance(value, str) and value:
                qa.execute('INSERT OR IGNORE INTO managed_native_sessions VALUES(?,?,?)', (value, sid, now_ms()))


def remember_turn(qa, row):
    if row['native_session_id']:
        qa.execute('INSERT OR IGNORE INTO managed_native_sessions VALUES(?,?,?)',
                   (row['native_session_id'], row['session_id'], now_ms()))


def core_conversation(qa, core, sid, names):
    row = core.execute('SELECT data FROM sessions WHERE session_id=?', (sid,)).fetchone()
    data = obj(row[0]) if row else {}
    config = data.get('config') or {}
    target = data.get('target') or {}
    scope = privacy_scope(config, config.get('session_kind') or '')
    platform = target.get('platform') or 'surface'
    channel = str(target.get('channel') or '')
    label = (config.get('profile_name') or names.get(str(config.get('profile_channel') or channel))
             or channel)
    native = data.get('native_session_id') or ''
    workspace = data.get('workspace') or ''
    conversation(qa, sid, origin='core_surface' if config.get('execution_owner') == 'surface'
                 or platform == 'surface' else 'core_im',
                 source_kind=platform, trust_scope='owner_private' if scope == 'owner_private' else 'restricted',
                 channel_id=channel, thread_id=str(target.get('thread') or ''),
                 profile_name=label, workspace=workspace, repo_key=canonical_repo_root(workspace),
                 native_session_id=native, source_locator=sid)
    return data, config


def number(qa, core, sid, turn_id):
    if not turn_id:
        return 0
    known = qa.execute('SELECT turn_no FROM turn_numbers WHERE turn_id=?', (turn_id,)).fetchone()
    if known:
        return known[0]
    current = core.execute('SELECT started FROM turns WHERE turn_id=? AND session_id=?', (turn_id, sid)).fetchone()
    if not current:
        return 0
    n = qa.execute('SELECT coalesce(max(turn_no),0) FROM turn_numbers WHERE conv_id=?', (sid,)).fetchone()[0]
    frontier = qa.execute('SELECT t.turn_id FROM turn_numbers t WHERE t.conv_id=? ORDER BY turn_no DESC LIMIT 1',
                          (sid,)).fetchone()
    # Fast path for the normal monotone projection order.
    previous = core.execute('SELECT started FROM turns WHERE turn_id=?', (frontier[0],)).fetchone() if frontier else None
    lower = " AND (started,turn_id)>(?,?)" if previous else ''
    args = (sid,current[0],turn_id,*((previous[0],frontier[0]) if previous else ()))
    for row in core.execute('SELECT turn_id FROM turns WHERE session_id=? AND (started,turn_id)<=(?,?) '
                            + lower + ' ORDER BY started,turn_id',args):
        inserted = qa.execute('INSERT INTO turn_numbers VALUES(?,?,?) ON CONFLICT(turn_id) DO NOTHING',
                              (row[0], sid, n + 1))
        n += inserted.rowcount
    known = qa.execute('SELECT turn_no FROM turn_numbers WHERE turn_id=?', (turn_id,)).fetchone()
    if known is None:
        # A late insert belongs to a new logical turn even if its source
        # timestamp precedes the frontier. Never renumber existing history.
        qa.execute('INSERT INTO turn_numbers VALUES(?,?,?)', (turn_id,sid,n+1))
        known = qa.execute('SELECT turn_no FROM turn_numbers WHERE turn_id=?', (turn_id,)).fetchone()
    return known[0]


def part_values(parts, ctx=None):
    ctx = ctx or {}
    entries = {p['part_index']: p for p in ctx.get('prepared_audio', []) + ctx.get('historical_audio', [])
               if 'part_index' in p}
    plain, asr, media = [], [], []
    for i, part in enumerate(parts):
        kind = part.get('kind')
        if kind in ('audio', 'file', 'image'):
            for file in part.get('files') or [part]:
                media.append(dict(kind=kind, part_index=i, path=file.get('path', ''),
                                  name=file.get('name', ''), mime=file.get('media_type', ''),
                                  transcription='none'))
        if kind not in ('text', 'markdown'):
            continue
        text = part.get('text') or ''
        if i in entries or part.get('source', '').startswith(('audio:', 'history-audio:')):
            entry = entries.get(i, {})
            status = entry.get('status', 'ok')
            value = text.removeprefix('[成功语音转写]\n')
            if status == 'ok' and value.strip():
                asr.append(value)
            originals = [p for p in media if p['kind'] == 'audio']
            ordinal = entry.get('ordinal')
            original = next((p for p in originals if p['part_index'] == entry.get('audio_part_index')), None)
            if original is None and type(ordinal) is int and 0 <= ordinal < len(originals):
                original = originals[ordinal]
            if original is not None:
                original['transcription'] = status
            else:
                media.append(dict(kind='audio', part_index=i, path=entry.get('path', ''),
                                  reference=entry.get('reference') or entry.get('file_id') or entry.get('media_index'),
                                  transcription=status))
        elif text.strip() and not (entries and text == '[语音：QQ转写不可用]'):
            plain.append(text)
    if ctx.get('audio_files') and not any(p['kind'] == 'audio' for p in media):
        for i, ref in enumerate(ctx['audio_files']):
            media.append(dict(kind='audio', part_index=i, reference=ref.get('id'), transcription='none'))
    voice = any(p['kind'] == 'audio' for p in media)
    modality = ('mixed' if plain else 'voice_asr' if asr else 'voice') if voice else 'text'
    return '\n\n'.join((*plain, *asr)), modality, 'typed' if plain else 'asr' if asr else '', media


def clean_final(text):
    return '\n'.join(line for line in text.split('\n') if not (
        line.strip().startswith('[[cortex:') and line.strip().endswith(']]')
    ))


def read_inbox(row):
    kind = row['kind']
    if kind not in ('user', 'c2c') or row['state'] not in ('completed', 'interrupted'):
        return None
    ctx, parts = obj(row['source_context']), obj(row['parts'], [])
    if not parts or ctx.get('provider_gate'):
        return None
    text, modality, text_source, media = part_values(parts, ctx if kind == 'user' else None)
    if text.startswith('[Cortex 工具复用必要性核验门控]'):
        return None
    if kind == 'c2c':
        # Strip the host's separate custody header, not the sender's body.
        body = [p for p in parts if not (p.get('text') or '').startswith('[Verified Cortex inter-agent message')]
        text, _, _, media = part_values(body)
    role = ctx.get('actor_role') or ''
    return kind, text, round(row['created']*1000), dict(
        input_modality=modality if kind == 'user' else '', text_source=text_source if kind == 'user' else '',
        attachments_json=json.dumps(media, ensure_ascii=False), actor=row['actor'] or '',
        actor_role=role, is_owner=int(kind == 'user' and role == 'owner'),
        c2c_provenance=ctx.get('c2c_provenance') or '')


def read_turn(core, row, *, recover=True):
    if row['state'] != 'completed':
        return None
    result = obj(row['result'])
    parts = result.get('parts') or []
    if recover and not parts and (not result or (result.get('summary') or {}).get('body_released')):
        delivery = core.execute("SELECT parts FROM deliveries WHERE source_session=? AND request_key=? "
                                "AND state='delivered'", (row['session_id'], 'turn:' + row['turn_id'])).fetchone()
        if delivery:
            parts = obj(delivery[0], [])
    text, _, _, media = part_values(parts)
    text = clean_final(text)
    if not text.strip() and not media:
        return None
    return 'final', text, round((row['finished'] or row['started'])*1000), dict(
        attachments_json=json.dumps(media, ensure_ascii=False), actor_role='assistant')


def final_preserved(qa, sid, turn_id):
    return qa is not None and qa.execute(
        "SELECT 1 FROM qa_events WHERE conv_id=? AND source_event_key=? AND kind='final'",
        (sid, 'turn:'+turn_id)).fetchone() is not None


def empty_result(row):
    result = obj(row['result'])
    summary = result.get('summary') or {}
    if summary.get('body_released'):
        return summary.get('part_count') == 0
    return 'parts' in result and not result['parts'] or result.get('disposition') == 'no_reply'


def turn_preserved(qa, row):
    key = row['turn_id']
    return final_preserved(qa,row['session_id'],key) or (qa is not None and empty_result(row) and
        qa.execute("""SELECT 1 FROM projection_confirmed WHERE stream_name='core_empty_turns'
                   AND source_id=? AND source_ts=?""",(key,row['started'])).fetchone() is not None)


def read_delivery(core, row):
    if row['state'] != 'delivered' or row['mode'] != 'display':
        return None, None
    request = obj(row['request'])
    if not isinstance(request,dict):
        request = {}  # pre-envelope outbound request was a list of Parts
    turn_id = request.get('source_turn_id')
    if row['request_key'].startswith('turn:'):
        return None, None
    if turn_id and not request.get('original_parts'):
        final = core.execute("SELECT result FROM turns WHERE turn_id=? AND session_id=? AND state='completed'",
                             (turn_id,row['source_session'])).fetchone()
        if final and obj(final[0]).get('parts') == obj(row['parts'], []):
            return None, None
    parts = obj(row['parts'], [])
    if request.get('prepended_root'):
        parts = parts[1:]
    text, _, _, media = part_values(parts)
    return ('display', text, round(row['updated']*1000),
            dict(attachments_json=json.dumps(media, ensure_ascii=False), actor_role='assistant')), turn_id


def _consume(qa, core, stream, row, names, cached):
    table, id_col, time_col, sid_col = STREAMS[stream]
    key = row[id_col]
    sid = row[sid_col]
    if table == 'turns':
        remember_turn(qa, row)
        if sid not in cached:
            cached[sid] = core_conversation(qa, core, sid, names)
        number(qa, core, sid, key)
    if row['state'] in LIVE[stream]:
        qa.execute('INSERT OR IGNORE INTO projection_pending VALUES(?,?)', (stream, key))
        return 0
    turn_id = row['turn_id'] if table != 'deliveries' else None
    native_ref = ''
    if table == 'turns':
        item = read_turn(core, row)
        native_ref = row['native_session_id'] or ''
    elif table == 'inbox':
        item = read_inbox(row)
        if turn_id:
            binding = core.execute('SELECT native_session_id FROM turns WHERE turn_id=? AND session_id=?',
                                   (turn_id, sid)).fetchone()
            native_ref = (binding[0] or '') if binding else ''
    else:
        item, turn_id = read_delivery(core, row)
    event_key = {'inbox':'inbox:', 'turns':'turn:', 'deliveries':'delivery:'}[table] + key
    written = False
    if item:
        if sid not in cached:
            cached[sid] = core_conversation(qa, core, sid, names)
        data, config = cached[sid]
        kind, text, stamp, fields = item
        written = event(qa, sid, event_key, kind, text, stamp, turn_no=number(qa, core, sid, turn_id),
                        harness=data.get('harness') or '', model=config.get('model') or '',
                        native_ref=native_ref, **fields)
    if not written and native_ref:
        # Backfill may revisit v1 events whose Core body was already released.
        qa.execute("UPDATE qa_events SET native_ref=? WHERE conv_id=? AND source_event_key=? AND native_ref=''",
                   (native_ref, sid, event_key))
    if table == 'turns' and row['state'] == 'completed' and not final_preserved(qa,sid,key):
        if not empty_result(row):
            # A released legacy result may become recoverable when its
            # delivery settles. A scan alone does not authorize destruction.
            qa.execute('DELETE FROM projection_confirmed WHERE stream_name=? AND source_id=?',(stream,key))
            qa.execute('INSERT OR IGNORE INTO projection_pending VALUES(?,?)',(stream,key))
            return 0
        qa.execute('INSERT OR IGNORE INTO projection_confirmed VALUES(?,?,?)',
                   ('core_empty_turns',key,row[time_col]))
    qa.execute('INSERT OR IGNORE INTO projection_confirmed VALUES(?,?,?)', (stream, key, row[time_col]))
    qa.execute('DELETE FROM projection_pending WHERE stream_name=? AND source_id=?', (stream, key))
    return int(bool(written))


def project(core_path, qa_path, *, batch=1000, backfill=False):
    if core_path.resolve() == qa_path.resolve() or (
            qa_path.exists() and core_path.exists() and core_path.samefile(qa_path)):
        raise ValueError('QA and Core must be physically separate')
    if not core_path.is_file():
        raise FileNotFoundError(core_path)
    names = profile_names()
    total = 0
    # --backfill rechecks all retained inputs rather than inheriting an
    # interrupted incremental scan's lower bound. Event IDs stay unchanged.
    if backfill:
        with writer(qa_path) as qa:
            qa.execute('DELETE FROM projection_cursors')
            qa.execute('DELETE FROM projection_positions')
    while True:
        more = False
        with writer(qa_path) as qa, closing(ro(core_path)) as core:
            core.execute('BEGIN')
            remember_native(qa, core)
            cached = {}
            for stream, (table, key, timestamp, _) in STREAMS.items():
                for pending in qa.execute('SELECT source_id FROM projection_pending WHERE stream_name=?', (stream,)).fetchall():
                    row = core.execute(f'SELECT * FROM {table} WHERE {key}=?', (pending[0],)).fetchone()
                    if row and row['state'] not in LIVE[stream]:
                        total += _consume(qa, core, stream, row, names, cached)
                cursor = qa.execute('SELECT cursor_ts,cursor_id FROM projection_cursors WHERE stream_name=?',
                                    (stream,)).fetchone()
                pos = qa.execute('SELECT source_rowid,source_id FROM projection_positions WHERE stream_name=?',
                                 (stream,)).fetchone()
                rowid = 0
                if pos:
                    anchor = core.execute(f'SELECT {key} FROM {table} WHERE rowid=?',(pos[0],)).fetchone()
                    if anchor and anchor[0] == pos[1]:
                        rowid = pos[0]
                # Core schema is unchanged. Drive each bounded batch from its
                # existing rowid btree, preserving wall time separately.
                rows = core.execute(f'SELECT rowid AS scan_rowid,* FROM {table} WHERE rowid>? '
                                    'ORDER BY rowid LIMIT ?', (rowid,batch)).fetchall()
                for row in sorted(rows,key=lambda r:(r[timestamp],r[key])):
                    total += _consume(qa, core, stream, row, names, cached)
                if rows:
                    bound = max((r[timestamp],r[key]) for r in rows)
                    bound = max(tuple(cursor),bound) if cursor else bound
                    qa.execute('INSERT OR REPLACE INTO projection_cursors VALUES(?,?,?,?)',
                               (stream, *bound, now_ms()))
                    qa.execute('INSERT OR REPLACE INTO projection_positions VALUES(?,?,?)',
                               (stream, rows[-1]['scan_rowid'],rows[-1][key]))
                more |= len(rows) == batch
        if not backfill or not more:
            return total
