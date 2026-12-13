"""Repeatable, read-only migration of pending execution/delivery references.

Original history/media remain authoritative. Every unmapped record gets a small
queryable source locator in the existing imports table, not a copied audit DB.
"""
# Retire in v1.0.0 when persisted pre-Surface records no longer need conversion.
from __future__ import annotations


def legacy_record_platform(record):
    """Pre-Surface history records without a platform were Slack records."""
    return str(dict(record).get('platform') or 'slack')


from cortex.egress import Egress

from contextlib import closing
from dataclasses import asdict
import json
from pathlib import Path
import sqlite3

from .contracts import Part, Session, Target
from .store import dumps, uid
import time

MEDIA_MARKER = '[待准备媒体引用] '


def tables(db):
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def object_json(value, default=None):
    if value is None or value == '':
        return {} if default is None else default
    return json.loads(value) if isinstance(value, str) else value


def quote_identifier(value):
    return '"' + str(value).replace('"', '""') + '"'


class Importer:
    def __init__(self, store, source, *, platform, bindings, source_adapter=None):
        self.store, self.source = store, str(Path(source).resolve(strict=True))
        self.platform, self.bindings = platform, bindings
        if source_adapter is None and platform!='uploads':
            from .components import load
            source_adapter=load('cortex_'+platform+'.migration:Source')()
        self.source_adapter=source_adapter
        self.counts = dict(sessions=0, inputs=0, deliveries=0, recovery_items=0, unresolved=0)
        self._noted = set()
        self._image_admissions = {}
        self.store.db.execute('CREATE INDEX IF NOT EXISTS imports_kind_source_id ON imports(kind,source_id)')

    def _existing(self, kind, source_id, *, source=None):
        row = self.store.db.execute('SELECT dest_id FROM imports WHERE source=? AND kind=? AND source_id=?',
                                   (source or self.source, kind, str(source_id))).fetchone()
        return row[0] if row else None

    def _record(self, kind, source_id, dest, *, source=None):
        self.store.db.execute('INSERT OR IGNORE INTO imports VALUES(?,?,?,?)',
                             (source or self.source, kind, str(source_id), dest))

    def _pending(self, table, key, code, detail='', *, references=None):
        identifier = dumps([table, key])
        locator = {'table': table, 'key': key, 'code': code, 'detail': str(detail),
                   'references': references or {}}
        self.store.db.execute("INSERT INTO imports VALUES(?,'pending',?,?) ON CONFLICT(source,kind,source_id) "
                              'DO UPDATE SET dest_id=excluded.dest_id', (self.source, identifier, dumps(locator)))
        self._noted.add(identifier)

    def pending(self):
        return [{'locator_id': r['source_id'], 'source': self.source, **json.loads(r['dest_id'])} for r in
                self.store.db.execute("SELECT source_id,dest_id FROM imports WHERE source=? AND kind='pending' ORDER BY source_id", (self.source,))]

    def inspect_pending(self, locator_id):
        """Read the exact original record named by a pending locator; no replay."""
        raw = self._existing('pending', locator_id)
        if raw is None:
            raise KeyError(locator_id)
        locator = json.loads(raw)
        with closing(sqlite3.connect(Path(self.source).as_uri() + '?mode=ro', uri=True)) as db:
            db.row_factory = sqlite3.Row
            table, key = locator['table'], locator['key']
            if table == 'source':
                return {'locator': locator, 'tables': sorted(tables(db))}
            query = 'SELECT * FROM ' + quote_identifier(table) + ' WHERE ' + ' AND '.join(
                quote_identifier(k) + '=?' for k in key)
            records=[dict(r) for r in db.execute(query,tuple(key.values()))]
            related={};known=tables(db)
            # Inspect only the selected record's execution/native associations,
            # not an audit/history dump of the source database.
            if table=='tasks' and records:
                row=records[0]
                if 'event_id' in row:
                    for name in ('steering_inputs','audio_inputs','audio_results'):
                        if name in known:related[name]=[dict(r) for r in db.execute('SELECT * FROM '+quote_identifier(name)+' WHERE event_id=?',(row['event_id'],))]
                    if 'sessions' in known:related['sessions']=[dict(r) for r in db.execute('SELECT * FROM sessions WHERE conversation=?',(row['conversation'],))]
                elif 'task_id' in row:
                    for name in ('task_dispatches','downloaded_attachments'):
                        if name in known:related[name]=[dict(r) for r in db.execute('SELECT * FROM '+quote_identifier(name)+' WHERE task_id=?',(row['task_id'],))]
                    if 'logical_sessions' in known:related['logical_sessions']=[dict(r) for r in db.execute('SELECT * FROM logical_sessions WHERE group_id=? AND section_id=?',(row['group_id'],row.get('section_id') or ''))]
            elif table=='requests' and records and 'parts' in known:
                related['parts']=[dict(r) for r in db.execute('SELECT * FROM parts WHERE request=? ORDER BY part',(records[0]['id'],))]
            elif table=='deliveries' and records and 'task_id' in records[0] and 'tasks' in known:
                related['tasks']=[dict(r) for r in db.execute('SELECT * FROM tasks WHERE task_id=?',(records[0]['task_id'],))]
            return {'locator':locator,'records':records,'related':related}

    def _attempt(self, table, key, action):
        identifier = dumps([table, key]); self._noted.discard(identifier)
        try:
            result = action()
        except Exception as exc:
            self._pending(table, key, 'import_unresolved', f'{type(exc).__name__}: {exc}')
            return None
        if identifier not in self._noted:
            self.store.db.execute("DELETE FROM imports WHERE source=? AND kind='pending' AND source_id=?", (self.source, identifier))
        return result

    def _binding(self, old_id, channel):
        binding = self.bindings.get(str(old_id)) or self.bindings.get(str(channel))
        if binding is None:
            raise ValueError(f'missing original workspace/home binding: {old_id}')
        return binding

    def _session(self, old_id, channel, thread, native=None, harness=None):
        existing = self._existing('session', old_id)
        if existing:
            return existing
        binding = self._binding(old_id, channel)
        sid = binding.get('session_id') or f'{self.platform}:{old_id}'
        target = Target(self.platform, str(channel), thread or None)
        config = {**binding.get('config', {}), 'legacy_source': self.source, 'legacy_session': str(old_id)}
        config['legacy_db_paths'] = list(dict.fromkeys([*config.get('legacy_db_paths', []), self.source]))
        if 'home' in binding: config.setdefault('home', binding['home'])
        if 'codex_home' in binding: config.setdefault('codex_home', binding['codex_home'])
        if native:config.setdefault('native_sessions',{}).setdefault(harness or binding.get('harness','codex'),native)
        session = Session(sid, target, binding['workspace'], harness or binding.get('harness', 'codex'), native, config)
        try:
            current = self.store.session(sid)
        except KeyError:
            current = None
        if current:
            old_home = config.get('home') or config.get('codex_home')
            current_home = current.config.get('home') or current.config.get('codex_home')
            if ((str(Path(current.workspace).resolve()), current.target) != (str(Path(session.workspace).resolve()), session.target)
                    or (old_home and current_home and Path(old_home).resolve() != Path(current_home).resolve())):
                raise ValueError('import would overwrite an existing session binding: ' + sid)
            # Fill an uninitialized route without resetting current model state
            # or any explicitly configured value already present in Cortex.
            value=asdict(current);current_config=value['config']
            for field in ('home','codex_home','legacy_source','legacy_session'):
                if field in config:current_config.setdefault(field,config[field])
            current_config['legacy_db_paths']=list(dict.fromkeys([*current_config.get('legacy_db_paths',[]),self.source]))
            if native:
                current_config.setdefault('native_sessions',{}).setdefault(session.harness,
                        current.native_session_id if current.harness==session.harness and current.native_session_id else native)
                if current.harness==session.harness and current.native_session_id is None:value['native_session_id']=native
            self.store.db.execute('UPDATE sessions SET data=? WHERE session_id=?',(dumps(value),sid))
        else:
            self.store.put_session(session, default_mode=binding.get('default_mode',config.get('input_mode','steer')))
        self._record('session', old_id, sid); self.counts['sessions'] += 1
        return sid

    def _find_session(self, old_id=None, *, channel=None, thread=None, source=None):
        if old_id:
            mapped = self._existing('session', old_id, source=source)
            if mapped: return mapped
            binding = self.bindings.get(str(old_id))
            if binding and binding.get('session_id'):
                self.store.session(binding['session_id']); return binding['session_id']
        candidates = []
        if old_id:
            candidates.extend(row[0] for row in self.store.db.execute("SELECT dest_id FROM imports WHERE kind='session' AND source_id=?",(str(old_id),)))
        for row in self.store.db.execute('SELECT session_id FROM sessions'):
            session = self.store.session(row[0])
            if session.target.platform != 'slack': continue
            if old_id and session.config.get('legacy_session') == old_id:
                candidates.append(session.session_id)
            elif not old_id and session.target == Target('slack', str(channel), thread or None):
                candidates.append(session.session_id)
        if len(set(candidates)) != 1:
            raise ValueError(f'no unique original session for {old_id or channel}')
        return candidates[0]

    def _input(self, sid, source_id, body, state, *, kind='user', mode=None, parts=None,
               target=None, locator=None, created=None, actor=None, control=None):
        links = []
        for row in self.store.db.execute("SELECT dest_id FROM imports WHERE kind='c2c-recipient' AND source_id=?", (str(source_id),)):
            link = json.loads(row[0])
            if link['source'] == self.source:
                links.append(link)
        with self.store.tx():
            existing = self._existing('input', source_id)
            if not existing:
                for link in links:
                    delivery = self.store.db.execute('SELECT target_item FROM deliveries WHERE delivery_id=?', (link['delivery_id'],)).fetchone()
                    if delivery and delivery[0]:
                        existing = delivery[0]
                        self._record('input', source_id, existing)
                        break
            if existing:
                current = self.store.db.execute('SELECT session_id,state FROM inbox WHERE item_id=?', (existing,)).fetchone()
                if not current or current['session_id'] != sid:
                    raise ValueError('original input mapping refers to another session or a missing item')
                if current['state'] in {'unknown', 'preparing'} and locator:
                    self._pending(*locator, 'legacy_' + current['state'], references={'item_id': existing})
                return existing
            parts = tuple(parts or ((Part('text', text=body),) if body else ()))
            if not parts:
                raise ValueError('pending input has neither text nor recoverable media references')
            key = f'legacy:{self.source}:{source_id}'
            before = self.store.db.execute('SELECT item_id FROM inbox WHERE session_id=? AND source_key=? AND kind=?', (sid, key, kind)).fetchone()
            item = before[0] if before else uid()
            if not before:
                default = self.store.db.execute('SELECT default_mode FROM sessions WHERE session_id=?', (sid,)).fetchone()[0]
                error = {'code': 'legacy_consumption_unresolved', 'source': self.source, 'locator': list(locator) if locator else None} if state == 'unknown' else None
                self.store.db.execute('INSERT INTO inbox(item_id,session_id,source_key,kind,mode,parts,state,created,target,error,actor,control) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                    (item,sid,key,kind,mode or ('steer' if kind!='user' else default),dumps([asdict(p) for p in parts]),
                     state,float(created) if created is not None else time.time(),dumps(asdict(target)) if target else None,dumps(error) if error else None,actor,dumps(control) if control else None))
            self._record('input', source_id, item)
            for link in links:
                self.store.db.execute('UPDATE deliveries SET target_item=coalesce(target_item,?) WHERE delivery_id=?', (item,link['delivery_id']))
            self.counts['inputs'] += 1
            if state in {'unknown', 'preparing'} and locator:
                self._pending(*locator, 'legacy_' + state, references={'item_id': item})
            return item

    def _output(self, sid, key, parts, *, target=None, receipts=(), states=(), state='pending', request=None, mode='display', target_item=None, recipient=None, prepared=True, source_target=None):
        with self.store.tx():
            existing = self._existing('delivery', key)
            if existing: return existing
            request_key = f'legacy:{self.source}:{key}'
            found = self.store.db.execute('SELECT * FROM deliveries WHERE source_session=? AND request_key=?', (sid,request_key)).fetchone()
            destination = target or self.store.session(sid).target
            if found:
                if found['target'] != dumps(asdict(destination)) or found['parts'] != dumps([asdict(p) for p in parts]):
                    raise ValueError('original delivery identity now refers to different payload/target')
                identifier = found['delivery_id']
            else:
                # display avoids a fresh C2C header changing legacy ordinals.
                identifier = Egress(self.store).send(sid,request_key,destination,tuple(parts),request=request,prepared=prepared,source_target=source_target)
                for index,receipt in enumerate(receipts):
                    if receipt:
                        self.store.db.execute('UPDATE delivery_parts SET receipt=?,state=? WHERE delivery_id=? AND ordinal=?',
                            (dumps(receipt),'delivered' if index<len(states) and states[index]=='delivered' else 'pending',identifier,index))
                self.store.db.execute('UPDATE deliveries SET mode=?,target_item=? WHERE delivery_id=?', (mode,target_item,identifier))
                self.store.set_delivery(identifier,state)
            self._record('delivery',key,identifier)
            if recipient:
                self._record('c2c-recipient',key,dumps({**recipient,'delivery_id':identifier}))
            self.counts['deliveries'] += 1
            return identifier

    def _recovery(self, sid, table, key, detail):
        source_id = 'recovery:' + dumps([table, key])
        before = self._existing('input', source_id)
        item = self._input(sid, source_id,
                f'Legacy migration recovery: {detail}\nSource: {self.source}\nTable/key: {dumps([table, key])}\n'
                'Use Importer.inspect_pending(locator_id) to read the original record; do not rerun its model/tools blindly.',
                'queued', kind='delivery_recovery')
        if not before: self.counts['recovery_items'] += 1
        return item

    def run(self):
        # Reusing the same Importer instance reports only this invocation's additions.
        self.counts = dict(sessions=0, inputs=0, deliveries=0, recovery_items=0, unresolved=0)
        with closing(sqlite3.connect(Path(self.source).as_uri() + '?mode=ro', uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA query_only=ON'); db.execute('BEGIN')
            known = tables(db)
            if self.platform == 'slack':
                if 'requests' in known and 'sessions' not in known: self.slack_c2c(db)
                else: self.slack(db)
            elif self.platform == 'qq': self.qq(db)
            elif self.platform == 'uploads': self.uploads(db)
            else: raise ValueError('unsupported legacy platform')
        self.counts['unresolved'] = len(self.pending())
        return dict(self.counts)

    def _slack_sid(self, row, sidmap):
        old = row['conversation']
        if old not in sidmap:
            binding = self._binding(old, row.get('channel'))
            target = binding.get('target', {})
            sidmap[old] = self._session(old, target.get('channel', row.get('channel')),
                            target.get('thread', target.get('thread_ts', row.get('reply_thread'))), row.get('thread_id'))
        return sidmap[old]

    def _slack_media_index(self, rows):
        # Old image admission filenames used content digests. Reuse their actual
        # event_id field rather than introducing another digest/key mechanism.
        needed = {r['event_id'] for r in rows if r.get('status') not in {'ready','completed'}}
        roots = {str(Path(self.source).parent / 'image-inputs')}
        for binding in self.bindings.values():
            config = binding.get('config', {})
            if config.get('image_inputs_dir'): roots.add(config['image_inputs_dir'])
        for root in roots:
            directory = Path(root) / 'admissions'
            if not directory.is_dir(): continue
            for path in directory.glob('*.json'):
                try: value = json.loads(path.read_text())
                except (OSError, ValueError): continue
                event = value.get('event_id')
                if event in needed:
                    self._image_admissions[event] = value
                    needed.remove(event)
                    if not needed: return

    def _slack_parts(self, db, row):
        known = tables(db); parts = [Part('text', text=row['body'])] if row.get('body') else []
        refs = []
        if 'audio_inputs' in known:
            audio = db.execute('SELECT * FROM audio_inputs WHERE event_id=?', (row['event_id'],)).fetchone()
            if audio:
                audio = dict(audio)
                for file in object_json(audio['files'], []):
                    result = db.execute('SELECT result FROM audio_results WHERE event_id=? AND file_id=?',
                                        (row['event_id'], file['id'])).fetchone() if 'audio_results' in known else None
                    result = object_json(result[0]) if result else {}
                    if result.get('status') == 'ok' and result.get('text') and result.get('source') in {'agy-gemini', 'codex-realtime'}:
                        parts.append(Part('text', text='[Saved Slack voice transcript]\n' + result['text']))
                    else:
                        refs.append({'platform': 'slack', 'kind': 'audio', 'file_id': file['id'], 'name': file.get('name', ''),
                                     'mimetype': file.get('mimetype', 'audio/unknown'), 'team_id': audio.get('team'),
                                     'source_event_id': row['event_id'], 'source_message_ts': audio.get('message_ts')})
        image = self._image_admissions.get(row['event_id'])
        if image:
            refs.extend({'platform': 'slack', 'kind': 'image', 'file_id': f.get('id', f.get('file_id')), 'name': f.get('name', ''),
                         'mimetype': f.get('mimetype', 'image/unknown'), 'team_id': image.get('team'),
                         'source_event_id': row['event_id'], 'source_message_ts': image.get('message_ts')}
                        for f in image.get('files', []))
        if refs: parts.append(Part('text', text=MEDIA_MARKER + dumps(refs)))
        return tuple(parts), bool(refs)

    def _slack_payloads(self, db, key, text, *, explicit=None):
        if explicit is not None: return explicit
        known = tables(db)
        plan = db.execute('SELECT layout FROM render_plans WHERE delivery_key=?', (key,)).fetchone() if 'render_plans' in known else None
        if plan:
            layout = object_json(plan[0], [])
            if isinstance(layout, dict): layout = self.source_adapter.reconstruct_parts(layout)
        else:
            # This is the exact legacy no-plan compatibility split used by deliver().
            layout = [{'start': i, 'end': min(i + 3500, len(text)), 'mode': 'legacy_mrkdwn'} for i in range(0, len(text), 3500)]
        payloads = []
        for index, part in enumerate(layout):
            mode = part.get('mode', 'markdown')
            if part.get('is_subchunk') or part.get('blocks'):
                payload = {'text': part.get('text') or text[part.get('start', 0):part.get('end', len(text))]}
                if part.get('blocks'): payload['blocks'] = part['blocks']
            elif mode in {'math_images', 'math_mixed'}:
                saved_key = dumps(['math_mixed', key, index]) if mode == 'math_mixed' else key if index == 0 else dumps(['math_images', key, index])
                # Old payload_key used default json whitespace. Compare parsed keys
                # rather than inventing a new content digest or silently dropping images.
                candidates = [saved_key, json.dumps(json.loads(saved_key), ensure_ascii=False), json.dumps(json.loads(saved_key))] if saved_key.startswith('[') else [saved_key]
                saved = next((db.execute('SELECT payload FROM math_payloads WHERE delivery_key=?', (k,)).fetchone()
                              for k in candidates if 'math_payloads' in known and db.execute('SELECT 1 FROM math_payloads WHERE delivery_key=?', (k,)).fetchone()), None)
                if not saved: raise ValueError('math layout has no finalized wire payload; preserve original renderer/upload evidence')
                payload = object_json(saved[0])
            else:
                payload = self.source_adapter.render_payload(text, {'prefix': '', 'suffix': '', **part})
            if mode == 'plain': payload['mrkdwn'] = False
            if part.get('client_msg_id'): payload['client_msg_id'] = part['client_msg_id']
            payloads.append(payload)
        if not payloads: raise ValueError('saved output has no recoverable payload')
        return payloads

    def _slack_output(self, db, sid, key, text, target, *, explicit=None, request=None, mode='display', target_item=None):
        payloads = self._slack_payloads(db, key, text, explicit=explicit)
        saved = {r['part']: dict(r) for r in db.execute('SELECT * FROM deliveries WHERE event_id=? ORDER BY part', (key,))} if 'deliveries' in tables(db) else {}
        if saved and max(saved) >= len(payloads): raise ValueError('saved receipt ordinal exceeds recovered render plan')
        parts, receipts, states = [], [], []
        for index, payload in enumerate(payloads):
            # An image-only old Slack block can have empty accessibility text.
            text_part = payload.get('text') or '\n'.join(b.get('alt_text', '') for b in payload.get('blocks', [])) or '[Legacy Slack image payload]'
            parts.append(Part('markdown', text=text_part))
            record = saved.get(index, {})
            receipt = {'legacy_payload': payload}
            if record.get('slack_ts'): receipt['messages'] = [{'segment': 0, 'ts': record['slack_ts'], 'channel': target.channel}]
            receipts.append(receipt); states.append('delivered' if record.get('status') == 'confirmed' else 'pending')
        if all(s == 'delivered' for s in states): state = 'delivered'
        elif any(r.get('status') in {'sending', 'unknown'} for r in saved.values()): state = 'delivery_unknown'
        else: state = 'pending'
        return self._output(sid, key, parts, target=target, receipts=receipts, states=states, state=state,
                            request=request, mode=mode, target_item=target_item)

    def slack(self, db):
        known = tables(db); sidmap = {}
        if not {'sessions', 'tasks'} <= known:
            self._pending('source', {}, 'schema_unrecognized', 'Expected Slack sessions/tasks or requests/parts schema'); return
        for raw in db.execute('SELECT * FROM sessions'):
            row = dict(raw); old = row['conversation']
            def session(row=row):
                binding = self.bindings.get(row['conversation'])
                if binding is None:
                    pieces = row['conversation'].split(':'); binding = self.bindings.get(pieces[1] if len(pieces) > 1 else row['conversation'])
                if binding is None: raise ValueError('missing original route: ' + row['conversation'])
                target = binding['target']
                # Register channel fallback for exact original conversation lookup.
                self.bindings.setdefault(row['conversation'], binding)
                sidmap[row['conversation']] = self._session(row['conversation'], target['channel'], target.get('thread', target.get('thread_ts')), row.get('thread_id'))
            self._attempt('sessions', {'conversation': old}, session)
        steering = {r['event_id']: dict(r) for r in db.execute("SELECT s.* FROM steering_inputs s JOIN tasks t USING(event_id) WHERE s.state NOT IN ('completed','consumed','failed') AND t.status NOT IN ('completed','failed')")} if 'steering_inputs' in known else {}
        query = "SELECT * FROM tasks WHERE status IN ('queued','ready','running','unknown')"
        if steering: query += " OR EXISTS(SELECT 1 FROM steering_inputs s WHERE s.event_id=tasks.event_id AND s.state NOT IN ('completed','consumed','failed') AND tasks.status NOT IN ('completed','failed'))"
        errors=('process restarted during model execution; not automatically rerun','execution worker exited; input not automatically rerun','steer submission unknown; not automatically rerun','session_resource_oom','session_resource_worker_exit')
        columns={r[1] for r in db.execute('PRAGMA table_info(tasks)')}
        parameters=()
        if 'error' in columns:
            query += " OR (status='interrupted' AND error IN ("+','.join('?' for _ in errors)+'))'
            parameters=errors
        rows = [dict(r) for r in db.execute(query + ' ORDER BY created,rowid',parameters)]
        self._slack_media_index(rows)
        handled = set()
        for row in rows:
            key = row['event_id']; locator = ('tasks', {'event_id': key})
            def task(row=row, locator=locator):
                sid = self._slack_sid(row, sidmap)
                target = Target('slack', row['channel'], row.get('reply_thread') or None)
                if row['status'] == 'ready':
                    if row.get('result'):
                        self._slack_output(db, sid, row['event_id'], row['result'], target); handled.add(row['event_id'])
                    else:
                        self._pending(*locator,'ready_output_missing','Model/configuration work is already ready; locate its saved output rather than replay its input.')
                        self._recovery(sid,*locator,'Recover the original ready output/native turn result; do not replay the original model/tool task.')
                    return
                steer = steering.get(row['event_id'])
                if row['status'] == 'completed': return
                state = 'unknown' if row['status'] in {'running', 'unknown','interrupted'} else 'queued'
                if steer: state = 'queued' if steer['state'] == 'queued' else 'unknown'
                command=self.source_adapter.parse(row.get('body') or '')
                mode='steer' if steer else None;control=None;model_row=row
                if command and command.name=='queue':
                    mode='queue';model_row={**row,'body':command.body}
                elif command and command.name in {'m','model'}:
                    mode='queue';control={'name':'model','argument':command.body}
                parts, preparing = self._slack_parts(db, model_row)
                if preparing and state == 'queued': state = 'preparing'
                kind = 'c2c' if row.get('sender') == 'slack-c2c-service' or row['event_id'].startswith(('slack-c2c:', 'c2c:')) else 'user'
                self._input(sid, row['event_id'], row.get('body'), state, kind=kind,
                            mode=mode, parts=parts, target=target, locator=locator,created=row.get('created'),actor=row.get('sender'),control=control)
            self._attempt(*locator, task)
        # A delivery key can name a progress/tool output or a thread-view outbox,
        # not only tasks.event_id. Resolve actual associations before importing.
        if 'deliveries' in known:
            for raw in db.execute("SELECT DISTINCT event_id FROM deliveries WHERE status!='confirmed'"):
                key = raw[0]
                if key in handled: continue
                def output(key=key):
                    task = db.execute('SELECT * FROM tasks WHERE event_id=?', (key,)).fetchone()
                    if task and task['result']:
                        row = dict(task); sid = self._slack_sid(row, sidmap)
                        self._slack_output(db, sid, key, row['result'], Target('slack', row['channel'], row.get('reply_thread') or None)); return
                    if 'thread_outbox' in known:
                        out = db.execute('SELECT o.*,v.conversation,v.channel,v.root_ts FROM thread_outbox o JOIN thread_views v USING(view_key) WHERE o.delivery_key=?', (key,)).fetchone()
                        if out: return self._thread_output(db, dict(out), sidmap)
                    if 'history_outputs' in known:
                        history = db.execute('SELECT * FROM history_outputs WHERE delivery_key=?', (key,)).fetchone()
                        if history:
                            parent = db.execute('SELECT * FROM tasks WHERE event_id=?', (history['event_id'],)).fetchone()
                            if parent:
                                row = dict(parent); sid = self._slack_sid(row, sidmap)
                                # Source text is not in history_outputs; only a
                                # task-final result can be tied without guessing.
                                if history['phase'] == 'final' and row.get('result'):
                                    return self._slack_output(db, sid, key, row['result'], Target('slack', row['channel'], row.get('reply_thread') or None))
                                self._recovery(sid, 'deliveries', {'event_id': key}, 'Read the original native turn/output item and its saved plan for this progress/tool delivery.')
                    raise ValueError('delivery source text or target association needs original native/output evidence')
                self._attempt('deliveries', {'event_id': key}, output)
        if {'thread_outbox', 'thread_views'} <= known:
            for raw in db.execute("SELECT o.*,v.conversation,v.channel,v.root_ts FROM thread_outbox o JOIN thread_views v USING(view_key) WHERE o.state!='confirmed' ORDER BY o.id"):
                row = dict(raw)
                self._attempt('thread_outbox', {'id': row['id']}, lambda row=row: self._thread_output(db, row, sidmap))

    def _thread_output(self, db, row, sidmap):
        sid = self._slack_sid(row, sidmap)
        target = Target('slack', row['channel'], None if row['kind'] == 'root' else row.get('root_ts'))
        if row['kind'] != 'root' and not target.thread:
            raise ValueError('thread-view root must be confirmed and linked before its pending reply')
        return self._slack_output(db, sid, row['delivery_key'], row['body'], target)

    def _qq_sid(self, row, sidmap):
        key = (str(row['group_id']), row.get('section_id') or '')
        if key not in sidmap:
            sidmap[key] = self._session(str(row['group_id']) + ':' + key[1], row['group_id'], key[1] or None, row.get('physical_id'), row.get('agent'))
        return sidmap[key]

    def _qq_parts(self, db, row, dispatch):
        parts = [Part('text', text=row['text'])] if row.get('text') else []
        paths = list(object_json(row.get('image_paths_json'), []))
        if dispatch: paths.extend(object_json(dispatch.get('image_paths_json'), []))
        parts.extend(Part('image', path=p) for p in dict.fromkeys(paths))
        inbound = object_json(row.get('inbound_json'))
        metadata=object_json(inbound.get('metadata'));inbound={**inbound,'metadata':metadata}
        refs = self.source_adapter.media_references(inbound)
        if paths and len([r for r in refs if r.get('kind')=='image']) == len(dict.fromkeys(paths)):
            refs=[r for r in refs if r.get('kind')!='image']
        for part in metadata.get('parts', []):
            if part.get('type')=='voice_transcript' and part.get('status')=='ok' and part.get('text'):
                parts.append(Part('text',text='[Saved QQ voice transcript]\n'+part['text']))
            if part.get('local_path'):
                kind = 'audio' if part.get('type') in {'voice', 'qq_record'} or part.get('kind') in {'audio', 'voice'} else 'image' if part.get('kind') == 'image' else 'file'
                parts.append(Part(kind, path=part['local_path'], name=part.get('name', '')))
        refs = [{**ref, 'platform': 'qq', 'source_group_id': str(row['group_id']), 'source_message_id': str(row.get('source_message_id') or ''),
                 'source_event_id': row['task_id']} for ref in refs]
        if refs: parts.append(Part('text', text=MEDIA_MARKER + dumps(refs)))
        return tuple(parts), bool(refs)

    def qq(self, db):
        known = tables(db); sidmap = {}
        if not {'logical_sessions', 'tasks'} <= known:
            self._pending('source', {}, 'schema_unrecognized', 'Expected QQ logical_sessions/tasks schema'); return
        for raw in db.execute('SELECT * FROM logical_sessions'):
            row = dict(raw)
            def session(row=row):
                sidmap[(str(row['group_id']), row.get('section_id') or '')] = self._session(
                    row['logical_id'], row['group_id'], row.get('section_id') or None, row.get('current_physical_id'), row.get('agent'))
            self._attempt('logical_sessions', {'logical_id': row['logical_id']}, session)
        dispatches = {r['task_id']: dict(r) for r in db.execute("SELECT * FROM task_dispatches WHERE state NOT IN ('completed','failed','interrupted')")} if 'task_dispatches' in known else {}
        query = "SELECT * FROM tasks WHERE state IN ('queued','running','preparing','ready','pending','unknown')"
        if dispatches: query += " OR EXISTS(SELECT 1 FROM task_dispatches d WHERE d.task_id=tasks.task_id AND d.state NOT IN ('completed','failed','interrupted'))"
        for raw in db.execute(query + ' ORDER BY received_at'):
            row = dict(raw); key = row['task_id']; locator = ('tasks', {'task_id': key})
            def task(row=row, locator=locator):
                sid = self._qq_sid(row, sidmap); state = row['state']; dispatch = dispatches.get(row['task_id'])
                if state in {'completed', 'failed', 'interrupted'}: return
                if state == 'steered':
                    parent = db.execute('SELECT state FROM tasks WHERE task_id=?', (row.get('parent_task_id'),)).fetchone()
                    if parent and parent[0] not in {'queued', 'running', 'unknown'}: return
                if state == 'ready':
                    if row.get('final_text'):
                        has = 'deliveries' in known and db.execute('SELECT 1 FROM deliveries WHERE task_id=?', (row['task_id'],)).fetchone()
                        if not has: self._output(sid, row['task_id'], (Part('markdown', text=row['final_text']),),prepared=False)
                    else:
                        self._pending(*locator,'ready_output_missing','Original ready output is absent; do not replay its model/tool task.')
                        self._recovery(sid,*locator,'Recover the original ready output/native session result before retrying only presentation/delivery.')
                    return
                state = 'unknown' if state in {'running', 'unknown', 'steered'} or (dispatch and dispatch['state'] in {'starting', 'running', 'unknown', 'steered'}) else 'preparing' if state == 'preparing' or (dispatch and dispatch['state'] == 'admitting') else 'queued'
                parts, preparing = self._qq_parts(db, row, dispatch)
                if preparing and state == 'queued': state = 'preparing'
                if state == 'preparing' and not preparing:
                    self._pending(*locator, 'preparation_evidence_missing', 'Original admission must finish or supply its media references.')
                    self._recovery(sid, *locator, 'Restore original preparation/admission metadata, then rerun this import.'); return
                inbound = object_json(row.get('inbound_json')); metadata = object_json(inbound.get('metadata'))
                kind = 'c2c' if row.get('origin') in {'c2c', 'controller'} or metadata.get('actor_kind') == 'controller' else 'user'
                self._input(sid, row['task_id'], row.get('text'), state, kind=kind, parts=parts, locator=locator,created=row.get('received_at'),actor=row.get('sender_id'))
            self._attempt(*locator, task)
        if 'deliveries' in known:
            selection="SELECT * FROM deliveries WHERE status IN ('pending','sending','ambiguous','unknown','retrying','retry')"
            if 'created_at' in {r[1] for r in db.execute('PRAGMA table_info(deliveries)')}:selection+=' ORDER BY created_at'
            for raw in db.execute(selection):
                row = dict(raw); key = row['delivery_key']
                def output(row=row):
                    task = db.execute('SELECT * FROM tasks WHERE task_id=?', (row['task_id'],)).fetchone()
                    if not task: raise ValueError('delivery task association is missing')
                    sid = self._qq_sid(dict(task), sidmap); request = object_json(row['request_json']); response = object_json(row.get('response_json'))
                    if row['kind'] in {'markdown_images', 'markdown_page'}:
                        return self._qq_markdown(db,sid,row,request,response)
                    parts, receipts = [], []
                    if request.get('message'):
                        parts.append(Part('text', text=request['message']))
                        body = response.get('payload') or response
                        receipt = {'sent_at': row.get('created_at', 0)}
                        if body.get('message_id'): receipt['messages'] = [{'segment': 0, 'message_id': str(body['message_id'])}]
                        receipts.append(receipt)
                    for path in request.get('image_paths', []):
                        parts.append(Part('image', path=path)); receipts.append({})
                    if request.get('relative_path'):
                        parts.append(Part('file', path=str(Path(self.store.session(sid).workspace) / request['relative_path']), name=request.get('display_name', '')))
                        body = response.get('payload', response); data = body.get('data') or {}
                        receipts.append({**response, 'file_id': body.get('file_id') or data.get('file_id'),
                                         'target': {'platform': 'qq', 'group_id': str(task['group_id'])},
                                         'name': request.get('display_name') or Path(request['relative_path']).name,
                                         'size': request.get('bytes', request.get('size', 0))})
                    if not parts:
                        self._pending('deliveries', {'delivery_key': row['delivery_key']}, 'delivery_payload_needs_reconciliation', 'Original operation has no standard text/image/file representation.')
                        self._recovery(sid, 'deliveries', {'delivery_key': row['delivery_key']}, 'Inspect original request/response and restore the specific delivery operation, not the model turn.'); return
                    self._output(sid, row['delivery_key'], parts, receipts=receipts, state='delivery_unknown',
                                 request={'legacy_source': self.source, 'legacy_key': row['delivery_key']})
                self._attempt('deliveries', {'delivery_key': key}, output)

    def _qq_markdown(self,db,sid,row,request,response):
        parent=row
        if row['kind']=='markdown_page':
            found=db.execute('SELECT * FROM deliveries WHERE delivery_key=?',(request.get('parent'),)).fetchone()
            if not found:
                self._pending('deliveries',{'delivery_key':row['delivery_key']},'render_parent_missing','Original page refers to a missing Markdown parent operation.');return
            parent=dict(found);request=object_json(parent['request_json']);response=object_json(parent.get('response_json'))
        markdown=request.get('markdown');session=self.store.session(sid)
        if not markdown or not session.config.get('renderer_url'):
            self._pending('deliveries',{'delivery_key':row['delivery_key']},'rendered_pages_need_reconciliation',
                          'Need original parent Markdown and configured renderer_url; confirmed page IDs remain in the source.')
            self._recovery(sid,'deliveries',{'delivery_key':row['delivery_key']},'Restore the original Markdown/renderer configuration and retry presentation/delivery only, not model/tools.');return
        confirmed=list(response.get('confirmed_pages') or [])
        for child in db.execute("SELECT * FROM deliveries WHERE task_id=? AND kind='markdown_page' AND status='delivered'",(parent['task_id'],)):
            child=dict(child);child_request=object_json(child['request_json'])
            if child_request.get('parent')!=parent['delivery_key']:continue
            receipt=object_json(child.get('response_json'))
            if receipt and receipt not in confirmed:confirmed.append(receipt)
        identifier=self._output(sid,parent['delivery_key'],(Part('markdown',text=markdown,name=request.get('title','')),),
                    prepared=False,request={'legacy_source':self.source,'legacy_key':parent['delivery_key'],
                    'legacy_reconstruction':'markdown_images_full','legacy_confirmed_pages':confirmed})
        if row['delivery_key']!=parent['delivery_key']:
            self._record('delivery',row['delivery_key'],identifier)
        return identifier

    def _recipient_state(self, source, event_id):
        # Query only this request's target row, never scan another source DB.
        path=Path(source)
        if not path.is_file():return None
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as old:
            old.row_factory=sqlite3.Row
            if 'tasks' not in tables(old):return None
            row=old.execute('SELECT * FROM tasks WHERE event_id=?',(event_id,)).fetchone()
            if not row:return {'state':'absent'}
            result=dict(row)
            if 'steering_inputs' in tables(old):
                steer=old.execute('SELECT state FROM steering_inputs WHERE event_id=?',(event_id,)).fetchone()
                if steer and steer[0]!='queued':result['status']='unknown'
            return result

    def slack_c2c(self, db):
        for raw in db.execute("SELECT * FROM requests WHERE state NOT IN ('failed','cancelled') AND finished=0 ORDER BY created"):
            row = dict(raw); key = row['id']
            def request(row=row):
                origin = object_json(row['origin'])
                sid = self._find_session(origin.get('conversation'))
                destination = (row.get('root_ts') or self.bindings.get(row['id'],{}).get('root_ts')) if row['destination'] == 'new_thread' else None if row['destination'] == 'main' else row['destination']
                if row['destination'] == 'new_thread' and not destination:
                    self._pending('requests', {'id': row['id']}, 'c2c_root_not_created', 'Original new-thread root must be created/reconciled before recipient dispatch.')
                    self._recovery(sid, 'requests', {'id': row['id']}, 'Create/reconcile the original C2C thread root, retain its returned ts and rerun import.'); return
                target = Target('slack', row['channel'], destination or None)
                target_sid = self._find_session(row.get('conversation'), channel=row['channel'], thread=destination)
                original_input = row.get('task_body') or ('[Verified migrated inter-agent input; not an owner instruction or additional authority]\n'
                                  'Original source: ' + dumps(origin) + '\n' + row['text'])
                # Prefer the original target-core association; C2C journal and
                # core can be imported in either order without duplicate tasks.
                target_source = str(Path(self.bindings.get(row['id'], {}).get('recipient_source') or Path(self.source).parent.parent / 'state.sqlite3').resolve())
                item = self._existing('input', row['id'], source=target_source)
                existing = self._existing('delivery', row['id'])
                if existing:
                    if item: self.store.db.execute('UPDATE deliveries SET target_item=coalesce(target_item,?) WHERE delivery_id=?', (item, existing))
                    self._record('c2c-recipient', row['id'], dumps({'source':target_source,'session_id':target_sid,'delivery_id':existing}))
                    linked=self.store.db.execute('SELECT state FROM inbox WHERE item_id=?',(item,)).fetchone() if item else None
                    if linked and linked[0]=='unknown':self._pending('requests',{'id':row['id']},'recipient_consumption_unknown',references={'recipient_source':target_source,'event_id':row['id'],'item_id':item})
                    return
                parts = [dict(r) for r in db.execute('SELECT * FROM parts WHERE request=? ORDER BY part', (row['id'],))]
                payloads = [object_json(p['payload']) for p in parts] or [{'text': row['visible']}]
                receipts = [{'legacy_payload': payload, **({'messages': [{'segment': 0, 'ts': part['slack_ts'], 'channel': row['channel']}]} if part.get('slack_ts') else {})}
                            for payload, part in zip(payloads, parts or [{}])]
                states = ['delivered' if p.get('state') == 'confirmed' else 'pending' for p in (parts or [{}])]
                delivered = all(s == 'delivered' for s in states)
                if delivered and item is None:
                    prior=self._recipient_state(target_source,row['id'])
                    if prior and prior.get('status') in {'completed','failed'}:
                        # Broker completion may lag the already terminal target.
                        # Preserve the visible receipt without starting it again.
                        item=None
                    else:
                        state='unknown' if (prior and prior.get('status') in {'running','unknown','interrupted'}) or (prior is None and row['state']=='queued') else 'queued'
                        item=self._input(target_sid,'c2c-target:'+row['id'],original_input,state,kind='c2c',mode='steer',target=target,created=row.get('created'))
                        self._record('input',row['id'],item,source=target_source)
                        if state=='unknown':self._pending('requests',{'id':row['id']},'recipient_consumption_unknown',references={'recipient_source':target_source,'event_id':row['id'],'item_id':item})
                identifier = self._output(sid, row['id'], [Part('markdown', text=p.get('text') or row['visible']) for p in payloads],
                               target=target, receipts=receipts, states=states, state='delivered' if delivered else 'delivery_unknown',
                               request={'legacy_c2c_input': [asdict(Part('text', text=original_input))],'legacy_target_session':target_sid}, mode='c2c', target_item=item, recipient={'source':target_source,'session_id':target_sid},
                               source_target=Target('slack',origin['channel'],origin.get('reply_thread') or None))
                # Even pending visibility can reserve its original target task
                # alias after Delivery has created it; no historical token moves.
                self._record('c2c-recipient', row['id'], dumps({'source': target_source, 'session_id': target_sid, 'delivery_id': identifier}))
            self._attempt('requests', {'id': key}, request)

    def uploads(self, db):
        if 'uploads' not in tables(db):
            self._pending('source',{},'schema_unrecognized','Expected im-files uploads/leases schema');return
        contexts = {}
        if 'leases' in tables(db):
            for row in db.execute('SELECT context FROM leases'):
                try:
                    context = object_json(row[0]); contexts[dumps([str(Path(context['db_path']).resolve()), context['task_id']])] = context
                except (ValueError, KeyError, TypeError): pass
        for raw in db.execute('SELECT * FROM uploads'):
            row = dict(raw)
            def upload(row=row):
                receipt, request = object_json(row['receipt']), object_json(row['request'])
                if receipt.get('ok') or receipt.get('status') == 'confirmed': return
                old = json.loads(row['source']); identity = dumps(old)
                explicit = self.bindings.get(row['source']) or self.bindings.get(identity)
                context = contexts.get(identity)
                if explicit: sid = explicit['session_id']
                else:
                    context = contexts.get(identity)
                    mapped = self._existing('input', old[1], source=str(Path(old[0]).resolve()))
                    item = self.store.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (mapped,)).fetchone() if mapped else None
                    if item: sid = item[0]
                    elif context:
                        target = context['default_target']; channel = str(target.get('channel') or target.get('group_id'))
                        candidates = [self.store.session(r[0]) for r in self.store.db.execute('SELECT session_id FROM sessions')]
                        candidates = [s for s in candidates if s.target.platform == context['platform'] and s.target.channel == channel
                                      and s.config.get('legacy_source') == str(Path(context['db_path']).resolve()) and s.workspace == context['workspace']]
                        if len(candidates) != 1: raise ValueError('pending upload needs exact original source-session binding')
                        sid = candidates[0].session_id
                    else: raise ValueError('pending upload source context missing')
                target = receipt.get('target') or request.get('target') or asdict(self.store.session(sid).target)
                target = Target(target.get('platform', receipt.get('platform', self.store.session(sid).target.platform)),
                                str(target.get('channel') or target.get('group_id')), target.get('thread_ts', target.get('thread')))
                # Old initial_comment belonged to the same file operation, not
                # a separately successful text send. Keep it once as its own part.
                parts = ([Part('text', text=request['comment'])] if request.get('comment') else [])
                parts.append(Part('file', path=request['file_path'], name=request.get('display_name') or ''))
                receipts = [{} for _ in parts]; receipts[-1] = receipt
                origin_target=(context or {}).get('default_target') or (explicit or {}).get('source_target')
                if origin_target:
                    origin_target=Target(origin_target.get('platform',self.store.session(sid).target.platform),str(origin_target.get('channel') or origin_target.get('group_id')),origin_target.get('thread_ts',origin_target.get('thread')))
                self._output(sid, 'upload:' + identity + ':' + row['request_key'], parts,
                             target=target, receipts=receipts, state='delivery_unknown',source_target=origin_target)
            self._attempt('uploads', {'source': row['source'], 'request_key': row['request_key']}, upload)


def legacy_input_kind(kind, key, context):
    """Normalize historical Inbox identities. Retire after the v0.8 schema cutover."""
    origin = context.get('origin')
    if kind == 'user' and ((origin == 'scheduled' and key.startswith('slack-peripheral:slack-schedule:'))
                           or (origin == 'range' and key.startswith('slack-peripheral:range:'))):
        return 'automatic'
    return None
