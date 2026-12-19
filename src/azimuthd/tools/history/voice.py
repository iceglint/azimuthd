"""Materialize Core voice outcomes into eligible user events, never Core input."""
import json

from . import revise_voice
from .project import obj, part_values, read_inbox

STREAM = 'core_voice_archive'
TERMINAL = ('ok', 'no_speech', 'failed')


def available(core):
    return core.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='voice_archive'").fetchone() is not None


def audit_voice(core, query, conversation=None):
    """Read retained non-QA inputs; no event, turn, or authority is inferred."""
    needle = query.strip().casefold()
    if not needle:
        raise ValueError('a voice search term is required')
    if not available(core):
        return
    rows = core.execute("""
        SELECT i.* FROM inbox i JOIN
          (SELECT DISTINCT item_id FROM voice_archive WHERE status='ok') v USING(item_id)
        WHERE i.kind='user' AND i.state IN ('failed','unknown')
          AND i.disposition IS NOT 'event_authority_changed'
          AND (? IS NULL OR i.session_id=?)
        ORDER BY i.created DESC, i.item_id
    """, (conversation, conversation))
    for row in rows:
        ctx = obj(row['source_context'])
        if ctx.get('provider_gate'):
            continue
        media = part_values(obj(row['parts'], []), ctx)[3]
        result = _materialize(core, row, media)
        if result is None:
            continue
        for part in result[1]:
            text = part.get('transcript', '')
            if needle in text.casefold():
                yield dict(kind='voice_audit', state=row['state'], conv_id=row['session_id'],
                           source_key=row['source_key'], item_id=row['item_id'], created=row['created'],
                           part_index=part['part_index'], reference=part.get('reference') or part.get('path'),
                           source=part['text_source'], transcript=text)


def initial(core, inbox, text, fields):
    result = _materialize(core, inbox, obj(fields['attachments_json'], []))
    if result is None:
        return text, fields
    body, attachments, source, modality = result
    return body, fields | dict(attachments_json=json.dumps(attachments, ensure_ascii=False),
                               text_source=source, input_modality=modality)


def consume_batch(qa, core, limit, replay_reference):
    """Advance with the QA updates in one transaction. Initial projection
    also reads current results, so this stream can run ahead of Core inbox.
    """
    pos = qa.execute('SELECT source_rowid FROM projection_positions WHERE stream_name=?',
                     (STREAM,)).fetchone()
    rows = core.execute('SELECT seq,item_id FROM voice_archive WHERE seq>? ORDER BY seq LIMIT ?',
                        (pos[0] if pos else 0, limit)).fetchall()
    for item_id in dict.fromkeys(row['item_id'] for row in rows):
        reconcile(qa, core, item_id, replay_reference)
    if rows:
        seq = rows[-1]['seq']
        qa.execute('INSERT OR REPLACE INTO projection_positions VALUES(?,?,?)', (STREAM, seq, str(seq)))
    return len(rows) == limit


def missing_turn_inputs(qa, core, sid, turn_id):
    """Point-read consumed voice inputs already acknowledged without an event."""
    rows = core.execute("""SELECT i.* FROM inbox i
        WHERE i.turn_id=? AND i.consumption_order IS NOT NULL AND i.session_id=?
          AND i.state IN ('completed','interrupted') AND i.kind='user'
          AND i.disposition IS NOT 'event_authority_changed'
          AND EXISTS (SELECT 1 FROM voice_archive a WHERE a.item_id=i.item_id)
        ORDER BY i.consumption_order""", (turn_id, sid))
    for row in rows:
        if qa.execute("""SELECT 1 FROM projection_confirmed WHERE stream_name='core_inbox'
                AND source_id=? AND source_ts=? AND NOT EXISTS
                (SELECT 1 FROM qa_events WHERE conv_id=? AND source_event_key=?)""",
                      (row['item_id'], row['created'], sid, 'inbox:' + row['item_id'])).fetchone():
            yield row


def reconcile(qa, core, item_id, replay_reference=None):
    inbox = core.execute("SELECT * FROM inbox WHERE item_id=? AND kind='user' "
                         "AND state IN ('completed','interrupted')", (item_id,)).fetchone()
    if inbox is not None and read_inbox(inbox):
        # An old reference or a previously failed input may have been
        # acknowledged before its current, eligible state.
        if (not update(qa, core, inbox) and replay_reference
                and inbox['disposition'] != 'event_authority_changed'
                and qa.execute("SELECT 1 FROM projection_confirmed WHERE stream_name='core_inbox' "
                               "AND source_id=? AND source_ts=?", (item_id, inbox['created'])).fetchone()):
            replay_reference(inbox)


def update(qa, core, inbox):
    event = qa.execute("SELECT * FROM qa_events WHERE conv_id=? AND source_event_key=? AND kind='user'",
                       (inbox['session_id'], 'inbox:' + inbox['item_id'])).fetchone()
    if event is not None:
        result = _materialize(core, inbox, obj(event['attachments_json'], []), event)
        if result is not None:
            revise_voice(qa, event, *result)
    return event is not None


def inbox_text_matches(inbox, event):
    """Compare author evidence with the committed QA view, not pending ASR.

    Callers must still verify the original author_input and admission. This
    helper recognizes only the QA projection's attachment-derived additions.
    """
    base = read_inbox(inbox)
    if base is None:
        return False
    if base[1] == event['text']:
        return True
    media = obj(event['attachments_json'], [])
    if not any(part.get('transcription_origin') == 'archive' for part in media):
        return False
    return _body(inbox, media)[0] == event['text']


def _materialize(core, inbox, media, event=None):
    originals = _original_audio(inbox)
    # Older inputs can have only an indexed Slack audio_files reference.
    # Accept an empty result path only when that precise original reference
    # (not a generated QA attachment) is present, with no real audio Part.
    references = {} if originals else {i: ref.get('id') for i, ref in
                                        enumerate(obj(inbox['source_context']).get('audio_files') or [])
                                        if ref.get('id')}
    if not (originals or references):
        return None
    # Current terminal outcomes only. A retry can replace failed/no_speech.
    results = {(r['part_index'], r['path']): r for r in core.execute(
        'SELECT part_index,path,status,transcript,source,engine FROM voice_archive WHERE item_id=?',
        (inbox['item_id'],))
        if r['status'] in TERMINAL and r['source'] in ('asr', 'platform')
        and (r['status'] == 'ok') == bool(r['transcript'].strip())}
    # After compaction QA may be the only copy of the typed prefix. Strip
    # only the known old voice suffix before rebuilding it in ordinal order.
    retained = ''
    if references and event is not None and not obj(inbox['parts'], []):
        old = _body(inbox, media)[0]
        retained = event['text'].removesuffix(old).removesuffix('\n\n') if old else event['text']
    changed = False
    for part in media:
        i = part.get('part_index')
        key = i, part.get('path') or ''
        pointer = not key[1] and i in references and part.get('reference') == references[i]
        if part['kind'] != 'audio' or not (key in originals or pointer) or key not in results:
            continue
        origin = part.get('transcription_origin')
        if origin == 'manual' or origin != 'archive' and part.get('transcription') == 'ok':
            # The old fill-voice API didn't stamp origin; a previously
            # successful legacy/manual attachment still wins.
            continue
        result = results[key]
        before = part.copy()
        part.update(transcription=result['status'], transcription_origin='archive',
                    text_source=result['source'], engine=result['engine'])
        if result['status'] == 'ok':
            part['transcript'] = result['transcript']
        else:
            part.pop('transcript', None)
        changed |= part != before
    if not changed:
        return None
    for part in media:
        part.pop('manual_append_order', None)
    body, source, modality = _body(inbox, media)
    if retained:
        body, source, modality = '\n\n'.join(filter(None, (retained, body))), event['text_source'], event['input_modality']
    return body, media, source, modality


def _original_audio(inbox):
    return {(i, ref['path']) for i, part in enumerate(obj(inbox['parts'], [])) if part.get('kind') == 'audio'
            for ref in part.get('files') or [part] if ref.get('path')}


def _body(inbox, media):
    parts = obj(inbox['parts'], [])
    ctx = obj(inbox['source_context'])
    original = _original_audio(inbox)
    slots, trailing, sources = {}, [], []
    for part in media:
        text = part.get('transcript')
        if part['kind'] != 'audio' or part.get('transcription') != 'ok' or not text:
            continue
        i = part.get('part_index')
        if (i, part.get('path')) in original and not part.get('manual_append_order'):
            slots.setdefault(i, []).append(text)
        else:
            # Pointer-only audio has no source position among actual Parts.
            # QA-only manual fills also remain at their appended position
            # until a later archive update can render the original layout.
            trailing.append((part.get('manual_append_order', 0), text))
        sources.append(part.get('text_source') or 'asr')
    body, modality, source, _ = part_values(parts, ctx, voice_text=slots)
    if trailing:
        body = '\n\n'.join(filter(None, (body, *(text for _, text in sorted(trailing, key=lambda pair: pair[0])))))
        if modality == 'voice':
            modality = 'voice_asr'
    return body, source or (sources[0] if sources else ''), modality
