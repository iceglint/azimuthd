"""Durable voice evidence and bounded shared writeback, independent of task retries."""
from azimuthd.surfaces.qq.gateway.protocol.history_protocol import ID_CURSOR, LEGACY_NAMESPACE
import json
import random
import sqlite3
import time
from pathlib import Path
from contextlib import contextmanager
from azimuthd.surfaces.qq.gateway.protocol.history_protocol import history_provider


def identity(task, group_id=None, message_id=None):
    raw = task.get('inbound_json') or {}
    raw = json.loads(raw) if isinstance(raw, str) else raw
    return {'namespace': LEGACY_NAMESPACE if history_provider(raw) == ID_CURSOR else '',
            'chat_id': str(group_id or task['group_id']),
            'message_id': str(message_id or task['source_message_id'])}


class VoiceAudit:
    def __init__(self, store):
        self.path = str(store.path)
        self.store = store
        with self.connect() as db:
            db.executescript('''CREATE TABLE IF NOT EXISTS voice_audit_materials(
                identity TEXT, media_index INTEGER, source TEXT, attempt_id TEXT,
                payload TEXT NOT NULL, shared_state TEXT NOT NULL DEFAULT 'pending',
                shared_error TEXT, updated_at REAL NOT NULL,
                PRIMARY KEY(identity,media_index,source,attempt_id));
                CREATE TABLE IF NOT EXISTS voice_writeback_state(
                id INTEGER PRIMARY KEY CHECK(id=1),
                failures INTEGER NOT NULL DEFAULT 0,
                first_failure_at REAL, last_attempt_at REAL,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                error_kind TEXT, status_code INTEGER);
                INSERT OR IGNORE INTO voice_writeback_state(id) VALUES(1);''')

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=15)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    def record(self, task, index, source, status, *, group_id=None, message_id=None, **fields):
        ident = identity(task, group_id, message_id)
        attempt = str(fields.pop('attempt_id', task.get('_voice_audit_attempt_id') or task['task_id']))
        p = {**ident, 'media_index': int(index), 'source': source, 'status': status,
             'attempt_id': attempt, 'producer_task_id': str(task['task_id']), **fields}
        key = json.dumps(ident, sort_keys=True)
        with self.connect() as db:
            changed = db.execute('''INSERT INTO voice_audit_materials VALUES(?,?,?,?,?,'pending',NULL,?)
                ON CONFLICT(identity,media_index,source,attempt_id) DO UPDATE SET
                payload=excluded.payload, shared_state='pending', shared_error=NULL, updated_at=excluded.updated_at
                WHERE voice_audit_materials.payload != excluded.payload AND
                (json_extract(voice_audit_materials.payload,'$.status') != 'ok'
                 OR json_extract(excluded.payload,'$.status')='ok'
                 OR (excluded.source='audio' AND json_extract(excluded.payload,'$.status')='expired'))''',
                (key, int(index), source, attempt, json.dumps(p, ensure_ascii=False, sort_keys=True), time.time()))
        if changed.rowcount and hasattr(self.store, 'event'):
            self.store.event('voice.material.persisted', {'source': source, 'status': status,
                'media_index': int(index), 'source_message_id': ident['message_id'], 'attempt_id': attempt},
                task_id=str(task['task_id']), group_id=str(task['group_id']), agent='codex')
        return p

    def available(self, task, index, *, group_id=None, message_id=None):
        key = json.dumps(identity(task, group_id, message_id), sort_keys=True)
        with self.connect() as db:
            rows = db.execute("SELECT payload FROM voice_audit_materials WHERE identity=? AND media_index=? AND source IN ('qq','codex') ORDER BY source DESC, updated_at DESC", (key, index)).fetchall()
        for row in rows:
            p = json.loads(row['payload'])
            if p['status'] == 'ok' and p.get('text'):
                return {'index': index, 'status': 'ok', 'source': 'QQ' if p['source']=='qq' else 'Codex实时语音', 'text': p['text']}
        return None

    async def shared_available(self, qq, task, index, *, group_id=None, message_id=None):
        local = self.available(task, index, group_id=group_id, message_id=message_id)
        if local:
            return local
        ident = identity(task, group_id, message_id)
        selected = None
        try:
            result = await qq._json('GET', '/api/messages/voice-material', query={
                'chat_id': ident['chat_id'], 'message_id': ident['message_id'], 'message_namespace': ident['namespace']}, timeout=2)
            sources = result.get('materials', {}).get(str(index), {}).get('sources', {})
            for source in ('qq', 'codex'):
                p = sources.get(source, {})
                if p.get('status') == 'ok' and p.get('text'):
                    selected = (source, p['text'], {'inherited_attempt': p.get('attempt_id')})
                    break
        except Exception:
            pass  # Missing shared capability must not disable existing voice input.
        if selected is None:
            # PR53 archived transcripts predate the source-material API. Adopt an
            # exact-message legacy result into this same durable outbox; never
            # add a second synchronous producer write or rerun ASR for storage.
            try:
                from azimuthd.surfaces.qq.gateway.protocol.attachments import history_media_references
                import asyncio
                async with asyncio.timeout(2):
                    message = await qq.message_by_id(ident['chat_id'], ident['message_id'])
                references = history_media_references(message or {})
                reference = next((r for r in references if r['index'] == index and r['kind'] == 'voice'), {})
                for source in ('qq', 'codex'):
                    value = reference.get(source + '_transcript')
                    if isinstance(value, dict) and value.get('status') == 'ok' and str(value.get('text') or '').strip():
                        selected = (source, str(value['text']).strip(), {
                            'inherited_legacy': value, 'inherited_from': 'message_history'})
                        break
            except Exception:
                pass  # Old bridge absence must not disable bounded ASR fallback.
        if selected is not None:
            source, text, provenance = selected
            # Local durability errors must propagate, not become network fallback.
            self.record(task, index, source, 'ok', group_id=group_id, message_id=message_id,
                        text=text, **provenance)
            return self.available(task, index, group_id=group_id, message_id=message_id)
        return None

    async def flush(self, qq, limit=16):
        # One bounded pass. ACK is conditional on identical persisted payload, so
        # a concurrent late result cannot accidentally be marked synchronized.
        with self.connect() as db:
            retry = db.execute('SELECT * FROM voice_writeback_state WHERE id=1').fetchone()
            if retry['next_attempt_at'] > time.time():
                return
            rows = db.execute("SELECT rowid,* FROM voice_audit_materials WHERE shared_state!='synced' ORDER BY updated_at LIMIT ?", (limit,)).fetchall()
        for row in rows:
            state, error = 'synced', None
            try:
                response = await qq._json('POST','/api/messages/voice-material',json.loads(row['payload']),timeout=10,audit=False)
                if response.get('status') != 'ok':
                    raise RuntimeError('voice_writeback_not_acknowledged')
            except Exception as exc:
                state, error = 'pending', type(exc).__name__
                status = getattr(getattr(exc, 'response', None), 'status_code', None)
            now = time.time()
            with self.connect() as db:
                db.execute('UPDATE voice_audit_materials SET shared_state=?,shared_error=?,updated_at=? WHERE rowid=? AND payload=?',
                    (state,error,now,row['rowid'],row['payload']))
                if error is not None:
                    failures = retry['failures'] + 1
                    ceiling = min(300.0, 5.0 * 2 ** min(failures - 1, 6))
                    delay = random.uniform(.8 * ceiling, ceiling)
                    db.execute('''UPDATE voice_writeback_state SET failures=?,
                        first_failure_at=COALESCE(first_failure_at,?),last_attempt_at=?,
                        next_attempt_at=?,error_kind=?,status_code=? WHERE id=1''',
                        (failures,now,now,now+delay,error,status))
                else:
                    db.execute('''UPDATE voice_writeback_state SET failures=0,
                        first_failure_at=NULL,last_attempt_at=?,next_attempt_at=0,
                        error_kind=NULL,status_code=NULL WHERE id=1''',(now,))
            if error is not None:
                # One event per continuous outage. The fixed-size state row
                # retains the exact count, latest classification and next retry.
                if not retry['failures'] and hasattr(self.store, 'event'):
                    self.store.event('voice.writeback.failed', {
                        'operation':'shared_voice_material','error_kind':error,
                        'status_code':status,'retry_after':delay,'attempts':failures})
                # A missing/down endpoint affects the entire queue, not only
                # this item. Avoid repeating the same failure for the batch.
                return
            if retry['failures'] and hasattr(self.store, 'event'):
                self.store.event('voice.writeback.recovered', {
                    'operation':'shared_voice_material','attempts':retry['failures'],
                    'elapsed_seconds':now-retry['first_failure_at']})
            retry = {'failures': 0}

    def mark_submitted(self, task_id, thread_id, turn_id):
        with self.connect() as db:
            rows = db.execute("SELECT rowid,payload FROM voice_audit_materials WHERE source='input' AND attempt_id=?", (task_id,)).fetchall()
            for row in rows:
                p = json.loads(row['payload'])
                p.update(stage='submitted_input', thread_id=thread_id, turn_id=turn_id)
                db.execute("UPDATE voice_audit_materials SET payload=?,shared_state='pending',updated_at=? WHERE rowid=?",
                           (json.dumps(p,ensure_ascii=False,sort_keys=True),time.time(),row['rowid']))

    def expire_audio(self):
        with self.connect() as db:
            rows=db.execute("SELECT rowid,payload FROM voice_audit_materials WHERE source='audio' AND json_extract(payload,'$.status')='ok'").fetchall()
            for row in rows:
                p=json.loads(row['payload'])
                if p.get('expires_at',0) <= time.time() or not Path(p.get('path','')).is_file():
                    p['status']='expired'
                    db.execute("UPDATE voice_audit_materials SET payload=?,shared_state='pending',updated_at=? WHERE rowid=?", (json.dumps(p,ensure_ascii=False,sort_keys=True),time.time(),row['rowid']))


def transcript_text(materials):
    lines = []
    for index, material in materials.items():
        for source in ('qq', 'codex'):
            selected = material['sources'].get(source, {})
            if selected.get('status') == 'ok' and selected.get('text'):
                lines.append(f"[语音{index}转写；来源：{'QQ' if source == 'qq' else 'Codex实时语音'}]\n{selected['text']}")
                break
    return '\n\n'.join(lines)
