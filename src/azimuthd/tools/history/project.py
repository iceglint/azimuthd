"""Project short read-only Core snapshots into an independent SQLite ledger."""
from contextlib import closing
import json

from .trace_schema import canonical_repo_root, privacy_scope
from . import conversation, event, now_ms, ro, writer
from .profiles import profiles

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
UNCERTAIN_RECHECK_SECONDS = 3600
TURN_GAPS = 'core_gap_turns'
FAILED_DELIVERY_CONTEXT = '[Retained assistant output; delivery had failed when recovered.]'
HUMAN_INBOX = ("i.kind='user' AND coalesce(json_type(i.source_context,'$.provider_gate'),'null') "
               "NOT IN ('true','object','array','text')")


def obj(value, default=None):
    return json.loads(value) if value else ({} if default is None else default)


def human_session(core, sid):
    """Core stamps user on native human admission, including media-only input."""
    return core.execute(f"SELECT 1 FROM inbox i WHERE i.session_id=? AND {HUMAN_INBOX} LIMIT 1",
                        (sid,)).fetchone() is not None


def metadata(core, sid):
    row = core.execute('SELECT data FROM sessions WHERE session_id=?', (sid,)).fetchone()
    data = obj(row[0]) if row else {}
    return data, data.get('config') or {}


def historical_owner(data, config, actor, role):
    if role or not actor or privacy_scope(config) != 'owner_private':
        return role
    platform = (data.get('target') or {}).get('platform')
    key = {'slack': 'owner_user_id', 'qq': 'qq_owner_user_id'}.get(platform)
    return 'owner' if key and str(config.get(key) or '') == str(actor) else role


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
    data, config = metadata(core, sid)
    target = data.get('target') or {}
    scope = privacy_scope(config, config.get('session_kind') or '')
    platform = target.get('platform') or 'surface'
    channel = str(target.get('channel') or '')
    label = (names.get(str(config.get('profile_channel') or channel)) or config.get('profile_name')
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


def part_values(parts, ctx=None, *, voice_text=None):
    ctx = ctx or {}
    entries = {p['part_index']: p for p in ctx.get('prepared_audio', []) + ctx.get('historical_audio', [])
               if 'part_index' in p}
    plain, asr, media, ordered = [], [], [], []
    for i, part in enumerate(parts):
        kind = part.get('kind')
        if kind in ('audio', 'file', 'image'):
            for file in part.get('files') or [part]:
                media.append(dict(kind=kind, part_index=i, path=file.get('path', ''),
                                  name=file.get('name', ''), mime=file.get('media_type', ''),
                                  transcription='none'))
        if kind not in ('text', 'markdown'):
            if voice_text and i in voice_text:
                ordered.extend((i, value) for value in voice_text[i])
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
            if status == 'ok' and value.strip():
                position = original['part_index'] if original is not None else i
                if not voice_text or position not in voice_text:
                    ordered.append((position, value))
        elif text.strip() and not (entries and text == '[语音：QQ转写不可用]'):
            plain.append(text)
            ordered.append((i, text))
    if ctx.get('audio_files') and not any(p['kind'] == 'audio' for p in media):
        for i, ref in enumerate(ctx['audio_files']):
            media.append(dict(kind='audio', part_index=i, reference=ref.get('id'), transcription='none'))
    voice = any(p['kind'] == 'audio' for p in media)
    modality = ('mixed' if plain else 'voice_asr' if asr or voice_text else 'voice') if voice else 'text'
    body = (value for _, value in sorted(ordered, key=lambda entry: entry[0])) if voice_text else (*plain, *asr)
    return '\n\n'.join(body), modality, 'typed' if plain else 'asr' if asr else '', media


def clean_final(text):
    return '\n'.join(line for line in text.split('\n') if not (
        line.strip().startswith('[[cortex:') and line.strip().endswith(']]')
    ))


def read_inbox(row):
    kind = row['kind']
    if kind not in ('user', 'c2c') or row['state'] not in ('completed', 'interrupted'):
        return None
    ctx, parts = obj(row['source_context']), obj(row['parts'], [])
    if ctx.get('provider_gate'):
        return None
    if not parts:
        # Legacy media-only inputs can retain an authorized reference but no
        # Parts. A revoked delivery also has empty Parts, never restore it.
        if (kind != 'user' or 'disposition' not in row.keys()
                or row['disposition'] == 'event_authority_changed'
                or not any(ref.get('id') for ref in ctx.get('audio_files') or ())):
            return None
    text, modality, text_source, media = part_values(parts, ctx if kind == 'user' else None)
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


def _turn_delivery(core, row):
    return core.execute('SELECT state,parts FROM deliveries WHERE source_session=? AND request_key=?',
                        (row['session_id'], 'turn:' + row['turn_id'])).fetchone()


def turn_projection(core, row):
    """Classify final IO and return the clean event, if any.

    A scan/gap is not proof of custody. Only events and proven quiet
    results may settle a completed turn; release rules are independent.
    """
    if row['state'] == 'unknown':
        return 'uncertain', None
    if row['state'] in LIVE['core_turns']:
        return 'pending', None
    if row['state'] != 'completed':
        return 'ignored', None
    result = obj(row['result'])
    parts = result.get('parts') or []
    delivery = None
    recovered_failed_delivery = False
    if not parts and not empty_result(row):
        delivery = _turn_delivery(core, row)
        if delivery and delivery['state'] in ('delivered', 'delivery_failed'):
            parts = obj(delivery['parts'], [])
            recovered_failed_delivery = delivery['state'] == 'delivery_failed'
    text, _, _, media = part_values(parts)
    text = clean_final(text)
    if text.strip() or media:
        if recovered_failed_delivery:
            text = '\n'.join(filter(None, (FAILED_DELIVERY_CONTEXT, text)))
        return 'event', ('final', text, round((row['finished'] or row['started'])*1000), dict(
            attachments_json=json.dumps(media, ensure_ascii=False), actor_role='assistant'))
    if parts or empty_result(row):
        return 'quiet', None
    if delivery and delivery['state'] in LIVE['core_deliveries'] and delivery['state'] != 'delivery_failed':
        return 'pending', None
    return 'gap', None


def read_turn(core, row):
    return turn_projection(core, row)[1]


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
    return final_preserved(qa,row['session_id'],key) or (qa is not None and
        qa.execute("""SELECT 1 FROM projection_confirmed WHERE stream_name='core_empty_turns'
                   AND source_id=? AND source_ts=?""",(key,row['started'])).fetchone() is not None)


def readable_delivery(core, turn):
    row = _turn_delivery(core,turn)
    if row is None or row['state'] not in ('delivered','delivery_failed'):
        return False
    text,_,_,media = part_values(obj(row['parts'], []))
    return bool(text.strip() or media)


def substantial_display(text, media):
    return bool(text.strip() or any(
        part.get('kind') in ('audio','image','file')
        and (part.get('path') or part.get('reference') is not None)
        for part in media))


def delivery_turn(core, row):
    request = obj(row['request'])
    if not isinstance(request,dict):
        return None
    turn_id = request.get('source_turn_id')
    if not turn_id or request.get('system_notice'):
        return None
    return turn_id if core.execute(
        "SELECT 1 FROM turns WHERE turn_id=? AND session_id=? AND state='completed'",
        (turn_id, row['source_session'])).fetchone() else None


def read_delivery(core, row, *, qa=False):
    if row['state'] != 'delivered' or row['mode'] != 'display':
        return None, None
    request = obj(row['request'])
    if not isinstance(request,dict):
        request = {}  # pre-envelope outbound request was a list of Parts
    turn_id = request.get('source_turn_id')
    if row['request_key'].startswith('turn:'):
        return None, None
    if qa and not delivery_turn(core,row):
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
    if qa and not substantial_display(text,media):
        return None, None
    return ('display', text, round(row['updated']*1000),
            dict(attachments_json=json.dumps(media, ensure_ascii=False), actor_role='assistant')), turn_id


def _defer_projection(stream, state):
    return (state == 'unknown' and stream in ('core_turns', 'core_inbox')
            or state == 'delivery_failed' and stream == 'core_deliveries')


def replay_human_session(qa, core, sid, names, cached, admission, now, voice=False):
    return sum(_consume(qa,core,stream,prior,names,cached,admission,now,replay=True,voice=voice)
               for stream,(source,ident,stamp,sid_column) in STREAMS.items()
               for prior in core.execute(f'SELECT * FROM {source} WHERE {sid_column}=? ORDER BY {stamp},{ident}',
                                         (sid,)))


def _consume(qa, core, stream, row, names, cached, admission, now, *, replay=False, voice=False):
    table, id_col, time_col, sid_col = STREAMS[stream]
    key = row[id_col]
    sid = row[sid_col]
    admitted = admission.get(sid)
    if admitted is None:
        admitted = admission[sid] = human_session(core, sid)
    if (not replay and admitted and stream == 'core_inbox' and row['kind'] == 'user' and read_inbox(row)
            and qa.execute("SELECT 1 FROM projection_cursors WHERE stream_name='core_turns'").fetchone()
            and not qa.execute("SELECT 1 FROM qa_events WHERE conv_id=? AND kind='user' LIMIT 1",
                               (sid,)).fetchone()):
        # A previously excluded session can now acquire a human turn. Revisit
        # its retained history, not the global projection watermarks.
        return replay_human_session(qa,core,sid,names,cached,admission,now,voice)
    if table == 'turns':
        remember_turn(qa, row)
    if _defer_projection(stream, row['state']):
        # Core's unknown custody and terminal delivery_failed can be repaired
        # explicitly, but neither is being processed by the automatic workers.
        qa.execute('INSERT OR REPLACE INTO projection_deferred VALUES(?,?,?)',
                   (stream, key, now + UNCERTAIN_RECHECK_SECONDS))
        qa.execute('DELETE FROM projection_pending WHERE stream_name=? AND source_id=?', (stream, key))
        return 0
    qa.execute('DELETE FROM projection_deferred WHERE stream_name=? AND source_id=?', (stream, key))
    if row['state'] in LIVE[stream]:
        qa.execute('INSERT OR IGNORE INTO projection_pending VALUES(?,?)', (stream, key))
        return 0
    recovered = 0
    if (table == 'turns' and not replay and admitted and row['state'] in ('completed', 'interrupted')
            and voice):
        # A rejected steer can move from a failed turn to this one without
        # advancing either its inbox rowid or its voice result sequence.
        from .voice import missing_turn_inputs
        for prior in missing_turn_inputs(qa, core, sid, key):
            recovered += _consume(qa, core, 'core_inbox', prior, names, cached, admission, now, voice=True)
    turn_id = row['turn_id'] if table != 'deliveries' else None
    native_ref = ''
    if table == 'turns':
        outcome, item = (('ignored', None) if not admitted else ('event', None)
                         if final_preserved(qa, sid, key) else turn_projection(core, row))
        native_ref = row['native_session_id'] or ''
    elif table == 'inbox':
        item = read_inbox(row) if admitted and row['kind'] == 'user' else None
        if turn_id:
            binding = core.execute('SELECT native_session_id FROM turns WHERE turn_id=? AND session_id=?',
                                   (turn_id, sid)).fetchone()
            native_ref = (binding[0] or '') if binding else ''
    else:
        item, turn_id = read_delivery(core, row, qa=True) if admitted else (None,None)
        if admitted and item is None and row['state']=='delivered' and row['mode']=='display':
            request = obj(row['request'])
            linked = request.get('source_turn_id') if isinstance(request,dict) else None
            if linked and not request.get('system_notice') and core.execute(
                    "SELECT 1 FROM turns WHERE turn_id=? AND session_id=? "
                    "AND state IN ('running','presenting','unknown')",(linked,sid)).fetchone():
                qa.execute('INSERT OR IGNORE INTO projection_pending VALUES(?,?)',(stream,key))
                return 0
    event_key = {'inbox':'inbox:', 'turns':'turn:', 'deliveries':'delivery:'}[table] + key
    written = False
    voice_input = False
    if item:
        if sid not in cached:
            cached[sid] = core_conversation(qa, core, sid, names)
        data, config = cached[sid]
        kind, text, stamp, fields = item
        if kind == 'user':
            role = historical_owner(data,config,fields['actor'],fields['actor_role'])
            fields.update(actor_role=role,is_owner=int(role=='owner'))
            voice_input = voice and fields['input_modality'] in ('voice', 'voice_asr', 'mixed')
            if voice_input:
                from .voice import initial
                text, fields = initial(core, row, text, fields)
        written = event(qa, sid, event_key, kind, text, stamp, turn_no=number(qa, core, sid, turn_id),
                        harness=data.get('harness') or '', model=config.get('model') or '',
                        native_ref=native_ref, **fields)
    if not written and voice_input:
        # Also catch a result consumed before an existing input returned
        # to a projectable state, or before a requested historical replay.
        from .voice import update
        update(qa, core, row)
    if not written and native_ref:
        # Backfill may revisit v1 events whose Core body was already released.
        qa.execute("UPDATE qa_events SET native_ref=? WHERE conv_id=? AND source_event_key=? AND native_ref=''",
                   (native_ref, sid, event_key))
    if table == 'turns':
        qa.execute('DELETE FROM projection_confirmed WHERE stream_name=? AND source_id=?', (TURN_GAPS, key))
        if outcome in ('gap', 'pending'):
            qa.execute("DELETE FROM projection_confirmed WHERE stream_name IN (?, 'core_empty_turns') "
                       'AND source_id=?', (stream, key))
            if outcome == 'pending':
                qa.execute('INSERT OR IGNORE INTO projection_pending VALUES(?,?)', (stream, key))
                return recovered
            # Do not issue a core_turns preservation confirmation for a gap.
            qa.execute('INSERT INTO projection_confirmed VALUES(?,?,?)', (TURN_GAPS, key, row[time_col]))
            qa.execute('DELETE FROM projection_pending WHERE stream_name=? AND source_id=?', (stream, key))
            return recovered
        if outcome == 'quiet':
            qa.execute('INSERT OR IGNORE INTO projection_confirmed VALUES(?,?,?)',
                       ('core_empty_turns',key,row[time_col]))
    qa.execute('INSERT OR IGNORE INTO projection_confirmed VALUES(?,?,?)', (stream, key, row[time_col]))
    qa.execute('DELETE FROM projection_pending WHERE stream_name=? AND source_id=?', (stream, key))
    return recovered + int(bool(written))


def project(core_path, qa_path, *, batch=1000, backfill=False, drain=False, preference_file=None):
    from .voice import available, consume_batch

    if batch <= 0:
        raise ValueError('batch must be positive')
    if core_path.resolve() == qa_path.resolve() or (
            qa_path.exists() and core_path.exists() and core_path.samefile(qa_path)):
        raise ValueError('QA and Core must be physically separate')
    if not core_path.is_file():
        raise FileNotFoundError(core_path)
    names = {key: name for key,(name,_) in profiles(preference_file).items()}
    total = 0
    now = now_ms() // 1000
    # --backfill rechecks all retained inputs rather than inheriting an
    # interrupted incremental scan's lower bound. Event IDs stay unchanged.
    if backfill:
        with writer(qa_path) as qa:
            qa.execute('DELETE FROM projection_cursors')
            qa.execute('DELETE FROM projection_positions')
    # Keep the one-time legacy drain out of an unbounded SQLite write
    # transaction. Keyset paging also ensures LIVE rows don't starve later IDs.
    with writer(qa_path) as qa:
        qa.execute('''CREATE TABLE IF NOT EXISTS projection_deferred (
            stream_name TEXT NOT NULL, source_id TEXT NOT NULL, retry_at INTEGER NOT NULL,
            PRIMARY KEY(stream_name,source_id))''')
        qa.execute('CREATE INDEX IF NOT EXISTS projection_deferred_due '
                   'ON projection_deferred(stream_name,retry_at,source_id)')
    for stream, (table, key, _, _) in STREAMS.items():
        after = ''
        while True:
            with writer(qa_path) as qa, closing(ro(core_path)) as core:
                core.execute('BEGIN')
                rows = qa.execute('''SELECT source_id FROM projection_pending
                    WHERE stream_name=? AND source_id>?
                    UNION SELECT source_id FROM projection_deferred
                    WHERE stream_name=? AND retry_at<=? AND source_id>?
                    ORDER BY source_id LIMIT ?''', (stream, after, stream, now, after, batch)).fetchall()
                cached, admission = {}, {}
                voice = stream in ('core_inbox', 'core_turns') and available(core)
                for (source_id,) in rows:
                    row = core.execute(f'SELECT * FROM {table} WHERE {key}=?', (source_id,)).fetchone()
                    if row is None:
                        for queue in ('projection_pending', 'projection_deferred'):
                            qa.execute(f'DELETE FROM {queue} WHERE stream_name=? AND source_id=?',
                                       (stream, source_id))
                    elif row['state'] not in LIVE[stream] or _defer_projection(stream, row['state']):
                        total += _consume(qa, core, stream, row, names, cached, admission, now, voice=voice)
                    elif qa.execute('DELETE FROM projection_deferred WHERE stream_name=? AND source_id=?',
                                    (stream, source_id)).rowcount:
                        # An explicit retry moved the delivery back to live work.
                        qa.execute('INSERT OR IGNORE INTO projection_pending VALUES(?,?)', (stream, source_id))
                if len(rows) < batch:
                    break
                after = rows[-1][0]
    first_scan = True
    while True:
        more = False
        with writer(qa_path) as qa, closing(ro(core_path)) as core:
            core.execute('BEGIN')
            if first_scan:
                remember_native(qa, core)
                first_scan = False
            cached, admission = {}, {}
            voice = available(core)
            for stream, (table, key, timestamp, _) in STREAMS.items():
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
                    total += _consume(qa, core, stream, row, names, cached, admission, now,
                                      voice=voice)
                if rows:
                    bound = max((r[timestamp],r[key]) for r in rows)
                    bound = max(tuple(cursor),bound) if cursor else bound
                    qa.execute('INSERT OR REPLACE INTO projection_cursors VALUES(?,?,?,?)',
                               (stream, *bound, now_ms()))
                    qa.execute('INSERT OR REPLACE INTO projection_positions VALUES(?,?,?)',
                               (stream, rows[-1]['scan_rowid'],rows[-1][key]))
                more |= len(rows) == batch
            if voice:
                def replay_reference(row):
                    _consume(qa, core, 'core_inbox', row, names, cached, admission, now, voice=True)
                more |= consume_batch(qa, core, batch, replay_reference)
        if not (backfill or drain) or not more:
            return total
