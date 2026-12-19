"""Original QQ media vocabulary for the shared read-only importer."""
from pathlib import Path
import json

from azimuthd.core.host.lifecycle.migration import MEDIA_MARKER, object_json, tables
from azimuthd.core.edge.ports.contracts import Part, Target
from azimuthd.core.edge.ports.wire import dumps


class Source:
    def media_references(self,inbound):
        from azimuthd.surfaces.qq.gateway.protocol.attachments import history_media_references
        return history_media_references(inbound)

    def import_pending(self, ledger, db):
        self.qq(ledger, db)

    def related_records(self, db, table, records):
        row = records[0]
        known = tables(db)
        related = {}
        if table == 'tasks' and 'task_id' in row:
            for name in ('task_dispatches', 'downloaded_attachments'):
                if name in known:
                    related[name] = [dict(r) for r in db.execute(
                        f'SELECT * FROM {name} WHERE task_id=?', (row['task_id'],))]
            if 'logical_sessions' in known:
                related['logical_sessions'] = [dict(r) for r in db.execute(
                    'SELECT * FROM logical_sessions WHERE group_id=? AND section_id=?',
                    (row['group_id'], row.get('section_id') or ''))]
        elif table == 'deliveries' and 'task_id' in row and 'tasks' in known:
            related['tasks'] = [dict(r) for r in db.execute(
                'SELECT * FROM tasks WHERE task_id=?', (row['task_id'],))]
        return related

    def _qq_sid(self, ledger, row, sidmap):
        key = (str(row['group_id']), row.get('section_id') or '')
        if key not in sidmap:
            sidmap[key] = ledger.import_session(str(row['group_id']) + ':' + key[1], row['group_id'], key[1] or None, row.get('physical_id'), row.get('agent'))
        return sidmap[key]

    def _qq_parts(self, ledger, db, row, dispatch):
        parts = [Part('text', text=row['text'])] if row.get('text') else []
        paths = list(object_json(row.get('image_paths_json'), []))
        if dispatch: paths.extend(object_json(dispatch.get('image_paths_json'), []))
        parts.extend(Part('image', path=p) for p in dict.fromkeys(paths))
        inbound = object_json(row.get('inbound_json'))
        metadata=object_json(inbound.get('metadata'));inbound={**inbound,'metadata':metadata}
        refs = self.media_references(inbound)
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

    def qq(self, ledger, db):
        known = tables(db); sidmap = {}
        if not {'logical_sessions', 'tasks'} <= known:
            ledger.note_pending('source', {}, 'schema_unrecognized', 'Expected QQ logical_sessions/tasks schema'); return
        for raw in db.execute('SELECT * FROM logical_sessions'):
            row = dict(raw)
            def session(row=row):
                sidmap[(str(row['group_id']), row.get('section_id') or '')] = ledger.import_session(
                    row['logical_id'], row['group_id'], row.get('section_id') or None, row.get('current_physical_id'), row.get('agent'))
            ledger.attempt('logical_sessions', {'logical_id': row['logical_id']}, session)
        dispatches = {r['task_id']: dict(r) for r in db.execute("SELECT * FROM task_dispatches WHERE state NOT IN ('completed','failed','interrupted')")} if 'task_dispatches' in known else {}
        query = "SELECT * FROM tasks WHERE state IN ('queued','running','preparing','ready','pending','unknown')"
        if dispatches: query += " OR EXISTS(SELECT 1 FROM task_dispatches d WHERE d.task_id=tasks.task_id AND d.state NOT IN ('completed','failed','interrupted'))"
        for raw in db.execute(query + ' ORDER BY received_at'):
            row = dict(raw); key = row['task_id']; locator = ('tasks', {'task_id': key})
            def task(row=row, locator=locator):
                sid = self._qq_sid(ledger, row, sidmap); state = row['state']; dispatch = dispatches.get(row['task_id'])
                if state in {'completed', 'failed', 'interrupted'}: return
                if state == 'steered':
                    parent = db.execute('SELECT state FROM tasks WHERE task_id=?', (row.get('parent_task_id'),)).fetchone()
                    if parent and parent[0] not in {'queued', 'running', 'unknown'}: return
                if state == 'ready':
                    if row.get('final_text'):
                        has = 'deliveries' in known and db.execute('SELECT 1 FROM deliveries WHERE task_id=?', (row['task_id'],)).fetchone()
                        if not has: ledger.import_delivery(sid, row['task_id'], (Part('markdown', text=row['final_text']),),prepared=False)
                    else:
                        ledger.note_pending(*locator,'ready_output_missing','Original ready output is absent; do not replay its model/tool task.')
                        ledger.note_recovery(sid,*locator,'Recover the original ready output/native session result before retrying only presentation/delivery.')
                    return
                state = 'unknown' if state in {'running', 'unknown', 'steered'} or (dispatch and dispatch['state'] in {'starting', 'running', 'unknown', 'steered'}) else 'preparing' if state == 'preparing' or (dispatch and dispatch['state'] == 'admitting') else 'queued'
                parts, preparing = self._qq_parts(ledger, db, row, dispatch)
                if preparing and state == 'queued': state = 'preparing'
                if state == 'preparing' and not preparing:
                    ledger.note_pending(*locator, 'preparation_evidence_missing', 'Original admission must finish or supply its media references.')
                    ledger.note_recovery(sid, *locator, 'Restore original preparation/admission metadata, then rerun this import.'); return
                inbound = object_json(row.get('inbound_json')); metadata = object_json(inbound.get('metadata'))
                kind = 'c2c' if row.get('origin') in {'c2c', 'controller'} or metadata.get('actor_kind') == 'controller' else 'user'
                ledger.import_input(sid, row['task_id'], row.get('text'), state, kind=kind, parts=parts, locator=locator,created=row.get('received_at'),actor=row.get('sender_id'))
            ledger.attempt(*locator, task)
        if 'deliveries' in known:
            selection="SELECT * FROM deliveries WHERE status IN ('pending','sending','ambiguous','unknown','retrying','retry')"
            if 'created_at' in {r[1] for r in db.execute('PRAGMA table_info(deliveries)')}:selection+=' ORDER BY created_at'
            for raw in db.execute(selection):
                row = dict(raw); key = row['delivery_key']
                def output(row=row):
                    task = db.execute('SELECT * FROM tasks WHERE task_id=?', (row['task_id'],)).fetchone()
                    if not task: raise ValueError('delivery task association is missing')
                    sid = self._qq_sid(ledger, dict(task), sidmap); request = object_json(row['request_json']); response = object_json(row.get('response_json'))
                    if row['kind'] in {'markdown_images', 'markdown_page'}:
                        return self._qq_markdown(ledger, db,sid,row,request,response)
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
                        parts.append(Part('file', path=str(Path(ledger.session(sid).workspace) / request['relative_path']), name=request.get('display_name', '')))
                        body = response.get('payload', response); data = body.get('data') or {}
                        receipts.append({**response, 'file_id': body.get('file_id') or data.get('file_id'),
                                         'target': {'platform': 'qq', 'group_id': str(task['group_id'])},
                                         'name': request.get('display_name') or Path(request['relative_path']).name,
                                         'size': request.get('bytes', request.get('size', 0))})
                    if not parts:
                        ledger.note_pending('deliveries', {'delivery_key': row['delivery_key']}, 'delivery_payload_needs_reconciliation', 'Original operation has no standard text/image/file representation.')
                        ledger.note_recovery(sid, 'deliveries', {'delivery_key': row['delivery_key']}, 'Inspect original request/response and restore the specific delivery operation, not the model turn.'); return
                    ledger.import_delivery(sid, row['delivery_key'], parts, receipts=receipts, state='delivery_unknown',
                                 request={'legacy_source': ledger.source, 'legacy_key': row['delivery_key']})
                ledger.attempt('deliveries', {'delivery_key': key}, output)

    def _qq_markdown(self, ledger,db,sid,row,request,response):
        parent=row
        if row['kind']=='markdown_page':
            found=db.execute('SELECT * FROM deliveries WHERE delivery_key=?',(request.get('parent'),)).fetchone()
            if not found:
                ledger.note_pending('deliveries',{'delivery_key':row['delivery_key']},'render_parent_missing','Original page refers to a missing Markdown parent operation.');return
            parent=dict(found);request=object_json(parent['request_json']);response=object_json(parent.get('response_json'))
        markdown=request.get('markdown');session=ledger.session(sid)
        if not markdown or not session.config.get('renderer_url'):
            ledger.note_pending('deliveries',{'delivery_key':row['delivery_key']},'rendered_pages_need_reconciliation',
                          'Need original parent Markdown and configured renderer_url; confirmed page IDs remain in the source.')
            ledger.note_recovery(sid,'deliveries',{'delivery_key':row['delivery_key']},'Restore the original Markdown/renderer configuration and retry presentation/delivery only, not model/tools.');return
        confirmed=list(response.get('confirmed_pages') or [])
        for child in db.execute("SELECT * FROM deliveries WHERE task_id=? AND kind='markdown_page' AND status='delivered'",(parent['task_id'],)):
            child=dict(child);child_request=object_json(child['request_json'])
            if child_request.get('parent')!=parent['delivery_key']:continue
            receipt=object_json(child.get('response_json'))
            if receipt and receipt not in confirmed:confirmed.append(receipt)
        identifier=ledger.import_delivery(sid,parent['delivery_key'],(Part('markdown',text=markdown,name=request.get('title','')),),
                    prepared=False,request={'legacy_source':ledger.source,'legacy_key':parent['delivery_key'],
                    'legacy_reconstruction':'markdown_images_full','legacy_confirmed_pages':confirmed})
        if row['delivery_key']!=parent['delivery_key']:
            ledger.record_reference('delivery',row['delivery_key'],identifier)
        return identifier
