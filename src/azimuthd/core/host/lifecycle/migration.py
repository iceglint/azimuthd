"""Repeatable, read-only migration of pending execution/delivery references.

Original history/media remain authoritative. Every unmapped record gets a small
queryable source locator in the existing imports table, not a copied audit DB.
"""
# Retire in v1.0.0 when persisted pre-Surface records no longer need conversion.
from __future__ import annotations


from azimuthd.core.custody.outbox import Egress
from azimuthd.core.authority.task_authority import legacy_local_dispatch

from contextlib import closing
from dataclasses import asdict, replace
import json
from pathlib import Path
import sqlite3

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.edge.ports.legacy_wire import legacy_input_kind, legacy_record_platform
from azimuthd.core.edge.ports.platform_registry import behavior
from azimuthd.core.runtime.sessions.store import dumps, uid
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
            source_adapter=behavior(platform, 'legacy_import_source')
        self.source_adapter=source_adapter
        self.counts = dict(sessions=0, inputs=0, deliveries=0, recovery_items=0, unresolved=0)
        self._noted = set()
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
            # Inspect only the selected record's execution/native associations,
            # not an audit/history dump of the source database.
            related=(self.source_adapter.related_records(db, table, records)
                     if records and self.source_adapter is not None else {})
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
            if session.target.platform != self.platform: continue
            if old_id and session.config.get('legacy_session') == old_id:
                candidates.append(session.session_id)
            elif not old_id and session.target == Target(self.platform, str(channel), thread or None):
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
                if mode == 'c2c' and state != 'delivered':
                    # Only a mapped, private host journal can resume a pending
                    # write. Never interpret a saved message or role as authority.
                    source = self.store.session(sid)
                    peer = (recipient or {}).get('session_id')
                    if (not peer or peer != (request or {}).get('legacy_target_session')
                            or not request.get('legacy_c2c_input') or source.target != source_target):
                        raise PermissionError('legacy_delivery_binding_missing')
                    recipient_target = self.store.session(peer).target
                    if recipient_target not in (destination, replace(destination, thread=None)):
                        raise PermissionError('legacy_delivery_target_mismatch')
                    request = {**request, 'target_session': peer}
                    task = legacy_local_dispatch(self.store, source, destination, request, identifier)
                    if not task:
                        raise PermissionError('legacy_delivery_source_unverified')
                    self.store.db.execute('UPDATE deliveries SET request=? WHERE delivery_id=?',
                        (dumps({**request, 'task_authority_id': task.task_id}), identifier))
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
            if self.platform == 'uploads': self.uploads(db)
            elif self.source_adapter is not None: self.source_adapter.import_pending(self, db)
            else: raise ValueError('unsupported legacy platform')
        self.counts['unresolved'] = len(self.pending())
        return dict(self.counts)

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


    # Core-side migration writer used by format-specific Surface readers.
    attempt = _attempt
    binding = _binding
    import_session = _session
    import_delivery = _output
    import_input = _input
    note_pending = _pending
    note_recovery = _recovery
    existing_reference = _existing
    record_reference = _record
    find_imported_session = _find_session

    def session(self, session_id):
        return self.store.session(session_id)

    def input_state(self, item_id):
        row = self.store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        return row[0] if row else None

    def link_delivery_input(self, delivery_id, item_id):
        self.store.db.execute('UPDATE deliveries SET target_item=coalesce(target_item,?) WHERE delivery_id=?',
                              (item_id, delivery_id))
