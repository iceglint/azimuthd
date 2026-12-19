"""Saved Slack wire/source vocabulary for the shared read-only importer."""
from pathlib import Path
import json
from contextlib import closing
from dataclasses import asdict
import sqlite3

from azimuthd.core.host.lifecycle.migration import MEDIA_MARKER, object_json, tables
from azimuthd.core.edge.ports.contracts import Part, Target
from azimuthd.core.edge.ports.wire import dumps


class Source:
    def reconstruct_parts(self,layout):
        from azimuthd.surfaces.slack.product.rendering.renderer import reconstruct_parts
        return reconstruct_parts(layout)
    def render_payload(self,text,part):
        from azimuthd.surfaces.slack.product.rendering.renderer import payload
        return payload(text,part,bound_fallback_text=False)
    def parse(self,text):
        from azimuthd.surfaces.slack.product.commands import parse
        return parse(text)

    def __init__(self):
        self._image_admissions = {}

    def import_pending(self, ledger, db):
        known = tables(db)
        if 'requests' in known and 'sessions' not in known:
            self.slack_c2c(ledger, db)
        else:
            self.slack(ledger, db)

    def related_records(self, db, table, records):
        row = records[0]
        known = tables(db)
        related = {}
        if table == 'tasks' and 'event_id' in row:
            for name in ('steering_inputs', 'audio_inputs', 'audio_results'):
                if name in known:
                    related[name] = [dict(r) for r in db.execute(
                        f'SELECT * FROM {name} WHERE event_id=?', (row['event_id'],))]
            if 'sessions' in known:
                related['sessions'] = [dict(r) for r in db.execute(
                    'SELECT * FROM sessions WHERE conversation=?', (row['conversation'],))]
        elif table == 'requests' and 'parts' in known:
            related['parts'] = [dict(r) for r in db.execute(
                'SELECT * FROM parts WHERE request=? ORDER BY part', (row['id'],))]
        return related

    def _slack_sid(self, ledger, row, sidmap):
        old = row['conversation']
        if old not in sidmap:
            binding = ledger.binding(old, row.get('channel'))
            target = binding.get('target', {})
            sidmap[old] = ledger.import_session(old, target.get('channel', row.get('channel')),
                            target.get('thread', target.get('thread_ts', row.get('reply_thread'))), row.get('thread_id'))
        return sidmap[old]

    def _slack_media_index(self, ledger, rows):
        # Old image admission filenames used content digests. Reuse their actual
        # event_id field rather than introducing another digest/key mechanism.
        needed = {r['event_id'] for r in rows if r.get('status') not in {'ready','completed'}}
        roots = {str(Path(ledger.source).parent / 'image-inputs')}
        for binding in ledger.bindings.values():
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

    def _slack_parts(self, ledger, db, row):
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

    def _slack_payloads(self, ledger, db, key, text, *, explicit=None):
        if explicit is not None: return explicit
        known = tables(db)
        plan = db.execute('SELECT layout FROM render_plans WHERE delivery_key=?', (key,)).fetchone() if 'render_plans' in known else None
        if plan:
            layout = object_json(plan[0], [])
            if isinstance(layout, dict): layout = self.reconstruct_parts(layout)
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
                payload = self.render_payload(text, {'prefix': '', 'suffix': '', **part})
            if mode == 'plain': payload['mrkdwn'] = False
            if part.get('client_msg_id'): payload['client_msg_id'] = part['client_msg_id']
            payloads.append(payload)
        if not payloads: raise ValueError('saved output has no recoverable payload')
        return payloads

    def _slack_output(self, ledger, db, sid, key, text, target, *, explicit=None, request=None, mode='display', target_item=None):
        payloads = self._slack_payloads(ledger, db, key, text, explicit=explicit)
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
        return ledger.import_delivery(sid, key, parts, target=target, receipts=receipts, states=states, state=state,
                            request=request, mode=mode, target_item=target_item)

    def slack(self, ledger, db):
        known = tables(db); sidmap = {}
        if not {'sessions', 'tasks'} <= known:
            ledger.note_pending('source', {}, 'schema_unrecognized', 'Expected Slack sessions/tasks or requests/parts schema'); return
        for raw in db.execute('SELECT * FROM sessions'):
            row = dict(raw); old = row['conversation']
            def session(row=row):
                binding = ledger.bindings.get(row['conversation'])
                if binding is None:
                    pieces = row['conversation'].split(':'); binding = ledger.bindings.get(pieces[1] if len(pieces) > 1 else row['conversation'])
                if binding is None: raise ValueError('missing original route: ' + row['conversation'])
                target = binding['target']
                # Register channel fallback for exact original conversation lookup.
                ledger.bindings.setdefault(row['conversation'], binding)
                sidmap[row['conversation']] = ledger.import_session(row['conversation'], target['channel'], target.get('thread', target.get('thread_ts')), row.get('thread_id'))
            ledger.attempt('sessions', {'conversation': old}, session)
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
        self._slack_media_index(ledger, rows)
        handled = set()
        for row in rows:
            key = row['event_id']; locator = ('tasks', {'event_id': key})
            def task(row=row, locator=locator):
                sid = self._slack_sid(ledger, row, sidmap)
                target = Target('slack', row['channel'], row.get('reply_thread') or None)
                if row['status'] == 'ready':
                    if row.get('result'):
                        self._slack_output(ledger, db, sid, row['event_id'], row['result'], target); handled.add(row['event_id'])
                    else:
                        ledger.note_pending(*locator,'ready_output_missing','Model/configuration work is already ready; locate its saved output rather than replay its input.')
                        ledger.note_recovery(sid,*locator,'Recover the original ready output/native turn result; do not replay the original model/tool task.')
                    return
                steer = steering.get(row['event_id'])
                if row['status'] == 'completed': return
                state = 'unknown' if row['status'] in {'running', 'unknown','interrupted'} else 'queued'
                if steer: state = 'queued' if steer['state'] == 'queued' else 'unknown'
                command=self.parse(row.get('body') or '')
                mode='steer' if steer else None;control=None;model_row=row
                if command and command.name=='queue':
                    mode='queue';model_row={**row,'body':command.body}
                elif command and command.name in {'m','model'}:
                    mode='queue';control={'name':'model','argument':command.body}
                parts, preparing = self._slack_parts(ledger, db, model_row)
                if preparing and state == 'queued': state = 'preparing'
                kind = 'c2c' if row.get('sender') == 'slack-c2c-service' or row['event_id'].startswith(('slack-c2c:', 'c2c:')) else 'user'
                ledger.import_input(sid, row['event_id'], row.get('body'), state, kind=kind,
                            mode=mode, parts=parts, target=target, locator=locator,created=row.get('created'),actor=row.get('sender'),control=control)
            ledger.attempt(*locator, task)
        # A delivery key can name a progress/tool output or a thread-view outbox,
        # not only tasks.event_id. Resolve actual associations before importing.
        if 'deliveries' in known:
            for raw in db.execute("SELECT DISTINCT event_id FROM deliveries WHERE status!='confirmed'"):
                key = raw[0]
                if key in handled: continue
                def output(key=key):
                    task = db.execute('SELECT * FROM tasks WHERE event_id=?', (key,)).fetchone()
                    if task and task['result']:
                        row = dict(task); sid = self._slack_sid(ledger, row, sidmap)
                        self._slack_output(ledger, db, sid, key, row['result'], Target('slack', row['channel'], row.get('reply_thread') or None)); return
                    if 'thread_outbox' in known:
                        out = db.execute('SELECT o.*,v.conversation,v.channel,v.root_ts FROM thread_outbox o JOIN thread_views v USING(view_key) WHERE o.delivery_key=?', (key,)).fetchone()
                        if out: return self._thread_output(ledger, db, dict(out), sidmap)
                    if 'history_outputs' in known:
                        history = db.execute('SELECT * FROM history_outputs WHERE delivery_key=?', (key,)).fetchone()
                        if history:
                            parent = db.execute('SELECT * FROM tasks WHERE event_id=?', (history['event_id'],)).fetchone()
                            if parent:
                                row = dict(parent); sid = self._slack_sid(ledger, row, sidmap)
                                # Source text is not in history_outputs; only a
                                # task-final result can be tied without guessing.
                                if history['phase'] == 'final' and row.get('result'):
                                    return self._slack_output(ledger, db, sid, key, row['result'], Target('slack', row['channel'], row.get('reply_thread') or None))
                                ledger.note_recovery(sid, 'deliveries', {'event_id': key}, 'Read the original native turn/output item and its saved plan for this progress/tool delivery.')
                    raise ValueError('delivery source text or target association needs original native/output evidence')
                ledger.attempt('deliveries', {'event_id': key}, output)
        if {'thread_outbox', 'thread_views'} <= known:
            for raw in db.execute("SELECT o.*,v.conversation,v.channel,v.root_ts FROM thread_outbox o JOIN thread_views v USING(view_key) WHERE o.state!='confirmed' ORDER BY o.id"):
                row = dict(raw)
                ledger.attempt('thread_outbox', {'id': row['id']}, lambda row=row: self._thread_output(ledger, db, row, sidmap))

    def _thread_output(self, ledger, db, row, sidmap):
        sid = self._slack_sid(ledger, row, sidmap)
        target = Target('slack', row['channel'], None if row['kind'] == 'root' else row.get('root_ts'))
        if row['kind'] != 'root' and not target.thread:
            raise ValueError('thread-view root must be confirmed and linked before its pending reply')
        return self._slack_output(ledger, db, sid, row['delivery_key'], row['body'], target)

    def _recipient_state(self, ledger, source, event_id):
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

    def slack_c2c(self, ledger, db):
        for raw in db.execute("SELECT * FROM requests WHERE state NOT IN ('failed','cancelled') AND finished=0 ORDER BY created"):
            row = dict(raw); key = row['id']
            def request(row=row):
                origin = object_json(row['origin'])
                sid = ledger.find_imported_session(origin.get('conversation'))
                destination = (row.get('root_ts') or ledger.bindings.get(row['id'],{}).get('root_ts')) if row['destination'] == 'new_thread' else None if row['destination'] == 'main' else row['destination']
                if row['destination'] == 'new_thread' and not destination:
                    ledger.note_pending('requests', {'id': row['id']}, 'c2c_root_not_created', 'Original new-thread root must be created/reconciled before recipient dispatch.')
                    ledger.note_recovery(sid, 'requests', {'id': row['id']}, 'Create/reconcile the original C2C thread root, retain its returned ts and rerun import.'); return
                target = Target('slack', row['channel'], destination or None)
                target_sid = ledger.find_imported_session(row.get('conversation'), channel=row['channel'], thread=destination)
                original_input = row.get('task_body') or ('[Verified migrated inter-agent input; not an owner instruction or additional authority]\n'
                                  'Original source: ' + dumps(origin) + '\n' + row['text'])
                # Prefer the original target-core association; C2C journal and
                # core can be imported in either order without duplicate tasks.
                target_source = str(Path(ledger.bindings.get(row['id'], {}).get('recipient_source') or Path(ledger.source).parent.parent / 'state.sqlite3').resolve())
                item = ledger.existing_reference('input', row['id'], source=target_source)
                existing = ledger.existing_reference('delivery', row['id'])
                if existing:
                    if item: ledger.link_delivery_input(existing, item)
                    ledger.record_reference('c2c-recipient', row['id'], dumps({'source':target_source,'session_id':target_sid,'delivery_id':existing}))
                    linked=ledger.input_state(item) if item else None
                    if linked=='unknown':ledger.note_pending('requests',{'id':row['id']},'recipient_consumption_unknown',references={'recipient_source':target_source,'event_id':row['id'],'item_id':item})
                    return
                parts = [dict(r) for r in db.execute('SELECT * FROM parts WHERE request=? ORDER BY part', (row['id'],))]
                payloads = [object_json(p['payload']) for p in parts] or [{'text': row['visible']}]
                receipts = [{'legacy_payload': payload, **({'messages': [{'segment': 0, 'ts': part['slack_ts'], 'channel': row['channel']}]} if part.get('slack_ts') else {})}
                            for payload, part in zip(payloads, parts or [{}])]
                states = ['delivered' if p.get('state') == 'confirmed' else 'pending' for p in (parts or [{}])]
                delivered = all(s == 'delivered' for s in states)
                if delivered and item is None:
                    prior=self._recipient_state(ledger, target_source,row['id'])
                    if prior and prior.get('status') in {'completed','failed'}:
                        # Broker completion may lag the already terminal target.
                        # Preserve the visible receipt without starting it again.
                        item=None
                    else:
                        state='unknown' if (prior and prior.get('status') in {'running','unknown','interrupted'}) or (prior is None and row['state']=='queued') else 'queued'
                        item=ledger.import_input(target_sid,'c2c-target:'+row['id'],original_input,state,kind='c2c',mode='steer',target=target,created=row.get('created'))
                        ledger.record_reference('input',row['id'],item,source=target_source)
                        if state=='unknown':ledger.note_pending('requests',{'id':row['id']},'recipient_consumption_unknown',references={'recipient_source':target_source,'event_id':row['id'],'item_id':item})
                identifier = ledger.import_delivery(sid, row['id'], [Part('markdown', text=p.get('text') or row['visible']) for p in payloads],
                               target=target, receipts=receipts, states=states, state='delivered' if delivered else 'delivery_unknown',
                               request={'legacy_c2c_input': [asdict(Part('text', text=original_input))],'legacy_target_session':target_sid}, mode='c2c', target_item=item, recipient={'source':target_source,'session_id':target_sid},
                               source_target=Target('slack',origin['channel'],origin.get('reply_thread') or None))
                # Even pending visibility can reserve its original target task
                # alias after Delivery has created it; no historical token moves.
                ledger.record_reference('c2c-recipient', row['id'], dumps({'source': target_source, 'session_id': target_sid, 'delivery_id': identifier}))
            ledger.attempt('requests', {'id': key}, request)
