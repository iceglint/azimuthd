"""Persistent ownership and reconciliation for local remote surfaces."""
from __future__ import annotations

from dataclasses import asdict, replace
import json
from pathlib import Path
import secrets
import time
from urllib.parse import quote

from azimuthd.core.authority import task_authority
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.storage import inbox, task_authority as ledger, turn_grants
from azimuthd.core.edge.ports.contracts import InputBox, Part, Session, Target, TurnResult
from azimuthd.core.runtime.sessions.store import dumps, uid


class SurfaceError(Exception):
    def __init__(self, code, status=409):
        super().__init__(code)
        self.code, self.status = code, status


def required(body, key):
    value = body.get(key)
    if not isinstance(value, str) or not value.strip():
        raise SurfaceError(key + '_required', 422)
    return value


class SurfaceProtocol:
    def __init__(self, store, config, route_table=None):
        self.store, self.config, self.routes = store, config, route_table
        self.ttl = float(config.get('surface_lease_ttl', 90))
        if self.ttl <= 0:
            raise ValueError('surface_lease_ttl must be positive')

    def _policy(self, session):
        from types import SimpleNamespace
        from azimuthd.core.authority.field_policy import runtime_policy

        # The old standalone surface used the installation ID directly.
        # Project it as a platform binding, leaving policy to the host compiler.
        config = {**self.config, **getattr(self.store, 'plugin_config', {})}
        if config.get('owner_user_id'):
            config.setdefault('surface_owner_user_id', config['owner_user_id'])
        return runtime_policy(SimpleNamespace(plugin_config=config), session=session,
                              routes=self.routes or getattr(self.store, 'event_route_table', None))

    def input_identity(self, surface, session, principal):
        context = {'surface_native': True}
        if not isinstance(principal, dict):
            return None, context
        surface_config = self.config.get('surfaces', {}).get(surface, {})
        trusted = surface_config.get('trusted_owner_principal')
        if 'trusted_owner_principal' not in surface_config:
            from azimuthd.core.edge.ports.harness_registry import standalone_service
            trusted = standalone_service().trusted_principal(self.config, surface)
        if trusted is not True:
            return None, context
        if principal.get('kind') == 'collaborator' and set(principal) == {'kind', 'subject'}:
            subject = principal.get('subject')
            if isinstance(subject, str) and subject.strip():
                context.update(actor_role='collaborator', surface_principal='collaborator')
                return f'surface:{surface}:{subject}', context
        if principal.get('kind') == 'native' and set(principal) == {'kind', 'subject'}:
            subject = principal['subject']
            if isinstance(subject, str) and subject.strip():
                return subject, context
        if principal != {'kind': 'owner'}:
            return None, context
        subject = surface_config.get('principal_id') or self.config.get('owner_user_id')
        if subject and not any(session.config.get(k) for k in ('bridge', 'bridged')):
            context.update(surface_principal='owner')
            return str(subject), context
        return None, context

    def _session(self, surface, harness, native_id, body):
        sid = body.get('session_id') or ':'.join(
            ('surface', quote(surface, safe=''), quote(harness, safe=''), quote(native_id, safe='')))
        try:
            session = self.store.session(sid)
        except KeyError:
            defaults = self.routes.defaults if self.routes else {}
            workspace = body.get('workspace') or defaults.get('workspace')
            if not workspace:
                raise SurfaceError('workspace_required', 422)
            cfg = {k: self.config[k] for k in ('profile_preferences_file', 'team_id', 'owner_user_id') if k in self.config}
            cfg.update(defaults)
            session = Session(sid, Target('surface', surface, native_id),
                              str(Path(workspace).expanduser().resolve()), harness, native_id, cfg)
        if (session.harness != harness or session.native_session_id not in (None, native_id)
                or session.target != Target('surface', surface, native_id)):
            raise SurfaceError('surface_session_binding_mismatch')
        components = self.config.get('components', {}).get('surface', {})
        session = replace(session, config={**components, **session.config})
        if 'profile_channel' not in session.config:
            session = replace(session, config={**session.config, 'profile_channel': 'local'})
        if configured_field_access(session.config) == 'public' or any(
                session.config.get(k) for k in ('bridge', 'bridged')):
            raise SurfaceError('surface_restricted', 403)
        return replace(session, native_session_id=native_id,
                       config={**session.config, 'execution_owner': 'surface'})

    def attach(self, surface, body):
        from azimuthd.core.runtime.sessions.native_lock import lock_path

        harness = required(body, 'harness')
        native_id = required(body, 'native_session_id')
        instance = required(body, 'surface_instance_id')
        now = time.time()
        with self.store.tx():
            current = self.store.db.execute(
                'SELECT * FROM native_leases WHERE harness=? AND native_session_id=?',
                (harness, native_id)).fetchone()
            metadata = json.loads(current['metadata'] or '{}') if current else {}
            retired = list(metadata.get('retired_instances') or [])
            if instance in retired:
                raise SurfaceError('surface_instance_stale', 403)
            # Existing Core turns predate native_leases and remain authoritative.
            running_core = self.store.db.execute('''SELECT 1 FROM turns t JOIN sessions s ON s.session_id=t.session_id
                WHERE t.state='running' AND t.owner_mode='core_driven' AND t.native_session_id=?
                AND json_extract(s.data,'$.harness')=? LIMIT 1''', (native_id, harness)).fetchone()
            if running_core:
                raise SurfaceError('native_session_busy')
            if current and current['owner_kind'] == 'surface_attach' and current['expires'] > now:
                if current['surface'] != surface or current['surface_instance_id'] != instance:
                    raise SurfaceError('native_session_busy')
                if body.get('session_id') not in (None, current['session_id']):
                    raise SurfaceError('surface_session_binding_mismatch')
                self.store.db.execute('UPDATE native_leases SET heartbeat=?,expires=? WHERE lease_token=?',
                                      (now, now+self.ttl, current['lease_token']))
                turn = self.store.active_turn(current['session_id'])
                summary = ({k: turn[k] for k in ('turn_id', 'native_turn_key', 'state', 'surface_instance_id')}
                           if turn else None)
                return {'session_id': current['session_id'], 'lease_token': current['lease_token'],
                        'expires': now+self.ttl, 'active_turn_summary': summary,
                        'native_lock_path': str(lock_path(self.config.get('state_dir') or Path(self.store.path).parent,
                                                         harness, native_id))}
            if current and current['owner_kind'] == 'core_worker':
                active = self.store.db.execute("SELECT 1 FROM turns WHERE session_id=? AND state='running'",
                                               (current['session_id'],)).fetchone()
                if active or (current['lease_token'] and current['expires'] > now):
                    raise SurfaceError('native_session_busy')
            effective_body = dict(body)
            if current and current['owner_kind'] == 'surface_attach':
                if current['surface'] != surface:
                    raise SurfaceError('native_session_busy')
                if effective_body.get('session_id') not in (None, current['session_id']):
                    raise SurfaceError('surface_session_binding_mismatch')
                effective_body['session_id'] = current['session_id']
            session = self._session(surface, harness, native_id, effective_body)
            token = secrets.token_urlsafe(32)
            if current and current['owner_kind'] == 'surface_attach':
                if current['surface_instance_id'] != instance and current['surface_instance_id']:
                    retired.append(current['surface_instance_id'])
                self.store.db.execute("UPDATE leases SET active=0 WHERE task_id IN (SELECT turn_id FROM turns "
                                      "WHERE session_id=? AND owner_mode='attached' AND state='running')",
                                      (session.session_id,))
            self.store.put_session(session)
            self.store.db.execute('''INSERT INTO native_leases
                (harness,native_session_id,owner_kind,session_id,surface,surface_instance_id,lease_token,
                 offline_policy,acquired,heartbeat,expires,metadata)
                VALUES(?,?,'surface_attach',?,?,?,?, 'queue',?,?,?,?)
                ON CONFLICT(harness,native_session_id) DO UPDATE SET owner_kind=excluded.owner_kind,
                session_id=excluded.session_id,surface=excluded.surface,surface_instance_id=excluded.surface_instance_id,
                lease_token=excluded.lease_token,offline_policy=excluded.offline_policy,acquired=excluded.acquired,
                heartbeat=excluded.heartbeat,expires=excluded.expires,metadata=excluded.metadata''',
                (harness, native_id, session.session_id, surface, instance, token, now, now, now+self.ttl,
                 dumps({'retired_instances': retired})))
            turn = self.store.active_turn(session.session_id)
            summary = ({k: turn[k] for k in ('turn_id', 'native_turn_key', 'state', 'surface_instance_id')}
                       if turn else None)
        return {'session_id': session.session_id, 'lease_token': token, 'expires': now+self.ttl,
                'active_turn_summary': summary,
                'native_lock_path': str(lock_path(self.config.get('state_dir') or Path(self.store.path).parent,
                                                 harness, native_id))}

    def lease(self, surface, instance, token, *, allow_expired=False):
        row = self.store.db.execute("SELECT * FROM native_leases WHERE owner_kind='surface_attach' AND surface=? "
                                    'AND surface_instance_id=? AND lease_token=?',
                                    (surface, instance, token)).fetchone()
        if not row or (not allow_expired and row['expires'] <= time.time()):
            raise SurfaceError('surface_lease_invalid', 403)
        return row

    def turn(self, surface, instance, turn_id, token):
        lease = self.lease(surface, instance, token)
        turn = self.store.db.execute("SELECT * FROM turns WHERE turn_id=? AND session_id=? "
                                     "AND owner_mode='attached' AND owner_surface=? AND surface_instance_id=?",
                                     (turn_id, lease['session_id'], surface, instance)).fetchone()
        if not turn:
            raise SurfaceError('surface_turn_invalid', 403)
        return lease, turn

    def heartbeat(self, surface, body):
        instance = required(body, 'surface_instance_id')
        tokens = body.get('lease_tokens', [])
        active = body.get('active_turn_ids', [])
        if not isinstance(tokens, list) or not isinstance(active, list):
            raise SurfaceError('invalid_heartbeat', 422)
        now = time.time()
        with self.store.tx():
            rows = [self.lease(surface, instance, token) for token in tokens]
            by_session = {row['session_id']: row for row in rows}
            for turn_id in active:
                turn = self.store.db.execute("SELECT * FROM turns WHERE turn_id=? AND state='running' AND owner_mode='attached'", (turn_id,)).fetchone()
                if not turn or turn['session_id'] not in by_session or turn['surface_instance_id'] != instance:
                    raise SurfaceError('surface_turn_invalid', 403)
            for row in rows:
                self.store.db.execute('UPDATE native_leases SET heartbeat=?,expires=? WHERE lease_token=?',
                                      (now, now+self.ttl, row['lease_token']))
            for turn_id in active:
                self.store.db.execute('UPDATE turns SET lease_expires=? WHERE turn_id=?', (now+self.ttl, turn_id))
                self.store.db.execute('UPDATE leases SET expires=? WHERE task_id=? AND active=1', (now+self.ttl, turn_id))
        return {'expires': now+self.ttl}

    def detach(self, surface, body):
        instance, token = required(body, 'surface_instance_id'), required(body, 'lease_token')
        with self.store.tx():
            row = self.lease(surface, instance, token)
            if self.store.active_turn(row['session_id']):
                raise SurfaceError('native_session_busy')
            self.store.db.execute('UPDATE native_leases SET lease_token=NULL,expires=0 WHERE lease_token=?', (token,))
        return {'detached': True}

    def claim(self, session_id, turn_id, item_ids):
        if not isinstance(item_ids, list) or any(not isinstance(item, str) for item in item_ids):
            raise SurfaceError('invalid_inbox_ids', 422)
        rows = []
        for item_id in dict.fromkeys(item_ids):
            row = self.store.db.execute('SELECT * FROM inbox WHERE item_id=? AND session_id=?', (item_id, session_id)).fetchone()
            if not row or not ((row['turn_id'] is None and row['state'] == 'queued') or
                               (row['turn_id'] == turn_id and row['state'] in ('staged', 'processing'))):
                raise SurfaceError('inbox_item_unavailable')
            rows.append(row)
        if ledger.turn(self.store.db, session_id, turn_id):
            self._compatible(self.store.session(session_id), turn_id, rows)
        self.store.db.executemany("UPDATE inbox SET state='staged',turn_id=?,box_id=?,disposition='turn_input' "
                                  "WHERE item_id=? AND turn_id IS NULL", [(turn_id, turn_id, row['item_id']) for row in rows])
        return rows

    def _compatible(self, session, turn_id, rows):
        for row in rows:
            if row['turn_id'] == turn_id:
                continue
            if not task_authority.transfer_steer_compatible(
                    self.store, session, turn_id, row, routes=self.routes, policy=self._policy(session)):
                raise SurfaceError('surface_new_turn_required')

    def issue_task_token(self, lease, turn_id):
        from azimuthd.core.authority.grants.managed_identity import make_lease

        session = self.store.session(lease['session_id'])
        context = {'default_target': asdict(session.target)}
        if task_authority.grant_for(self.store, session, turn_id=turn_id).managed_origin:
            context['origin_lease'] = make_lease(self.store, session, turn_id).encode()
        return self.store.issue_lease(lease['session_id'], turn_id,
                                      ttl=max(0.001, lease['expires'] - time.time()), context=context)

    def claim_native(self, surface, lease, turn, messages):
        """Persist host-authenticated local steering before refreshing authority."""
        from azimuthd.core.edge.ports.contracts import Part
        if not isinstance(messages, list):
            raise SurfaceError('native_messages_required', 422)
        session = self.store.session(lease['session_id'])
        claimed = []
        for message in messages:
            message_id = required(message, 'id')
            try:
                parts = tuple(Part(**part) for part in message['parts'])
            except (KeyError, TypeError, ValueError):
                raise SurfaceError('invalid_native_input', 422) from None
            if not parts:
                raise SurfaceError('invalid_native_input', 422)
            actor, source_context = self.input_identity(surface, session, message.get('input_principal'))
            item_id = self.store.ingest(session.session_id,
                'surface-steer:' + turn['native_turn_key'] + ':' + message_id,
                parts, target=session.target, actor=actor, source_context=source_context)
            row = self.store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item_id,)).fetchone()
            if (row['turn_id'] not in (None, turn['turn_id']) or row['parts'] != dumps([asdict(p) for p in parts])
                    or row['actor'] != actor or json.loads(row['source_context'] or '{}') != source_context):
                raise SurfaceError('native_turn_input_mismatch')
            self._compatible(session, turn['turn_id'], [row])
            claimed.append(row)
            self.store.db.execute("UPDATE inbox SET state='staged',turn_id=?,box_id=?,disposition='surface_native' WHERE item_id=?",
                                  (turn['turn_id'], turn['turn_id'], item_id))
        policy = self._policy(session)
        task_authority.advance_steer(self.store, session, turn['turn_id'], claimed, policy=policy)
        task = ledger.turn(self.store.db, session.session_id, turn['turn_id'])
        prior = task_authority.grant_for(self.store, session, turn_id=turn['turn_id'])
        current = task_authority.grant_for_task(self.store, session, task, routes=self.routes, policy=policy)
        turn_grants.sign(self.store, session.session_id, turn['turn_id'], task, current.intersect(prior))
        self.store.db.execute('UPDATE leases SET active=0 WHERE task_id=?', (turn['turn_id'],))
        return self.issue_task_token(lease, turn['turn_id'])

    def begin(self, surface, body, native_input=()):
        instance, token = required(body, 'surface_instance_id'), required(body, 'lease_token')
        native_key = required(body, 'native_turn_key')
        now = time.time()
        with self.store.tx():
            lease = self.lease(surface, instance, token)
            turn = self.store.db.execute("SELECT * FROM turns WHERE session_id=? AND native_turn_key=? AND owner_mode='attached' ORDER BY started DESC LIMIT 1",
                                         (lease['session_id'], native_key)).fetchone()
            if turn and (turn['state'] != 'running' or turn['surface_instance_id'] != instance):
                raise SurfaceError('native_turn_already_settled' if turn['state'] != 'running' else 'surface_reconcile_required')
            if not turn:
                if self.store.active_turn(lease['session_id']):
                    raise SurfaceError('native_session_busy')
                turn_id = uid()
                session = self.store.session(lease['session_id'])
                self.store.db.execute('''INSERT INTO turns(turn_id,session_id,box_id,state,native_session_id,started,target,
                    owner_mode,owner_surface,origin_marker,lease_expires,native_turn_key,surface_instance_id)
                    VALUES(?,?,?,'running',?,?,?,'attached',?,'surface',?,?,?)''',
                    (turn_id, session.session_id, turn_id, lease['native_session_id'], now,
                     dumps(asdict(session.target)), surface, lease['expires'], native_key, instance))
            else:
                turn_id = turn['turn_id']
            native = []
            if native_input:
                session = self.store.session(lease['session_id'])
                actor, source_context = self.input_identity(surface, session, body.get('input_principal'))
                item_id = self.store.ingest(session.session_id, 'surface-native:' + native_key, native_input,
                    target=session.target, actor=actor, source_context=source_context)
                row = self.store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item_id,)).fetchone()
                if (row['turn_id'] not in (None, turn_id) or row['parts'] != dumps([asdict(part) for part in native_input])
                        or row['actor'] != actor or json.loads(row['source_context'] or '{}') != source_context):
                    raise SurfaceError('native_turn_input_mismatch')
                if turn:
                    self._compatible(session, turn_id, [row])
                native.append(row)
                self.store.db.execute("UPDATE inbox SET state='staged',turn_id=?,box_id=?,disposition='surface_native' WHERE item_id=?",
                                      (turn_id, turn_id, item_id))
            rows = self.claim(lease['session_id'], turn_id, body.get('claimed_inbox_ids', []))
            if not turn:
                from azimuthd.core.custody.inbox.batching import trigger_prefix
                batch = [*native, *rows]
                if len(trigger_prefix(self.store.db, session, batch)) != len(batch):
                    raise SurfaceError('surface_new_turn_required')
                task_authority.admitted(self.store, session, turn_id, batch, routes=self.routes, policy=self._policy(session))
            active_token = self.store.db.execute('SELECT token FROM leases WHERE task_id=? AND active=1 AND expires>?',
                                                 (turn_id, now)).fetchone()
            task_token = (active_token['token'] if active_token else
                          self.issue_task_token(lease, turn_id))
        return lease['session_id'], turn_id, task_token, rows

    def settle(self, turn, body):
        outcome = body.get('outcome')
        if outcome not in ('completed', 'failed', 'interrupted'):
            raise SurfaceError('invalid_turn_outcome', 422)
        consumed = body.get('consumed_inbox_ids')
        if not isinstance(consumed, list) or any(not isinstance(x, str) for x in consumed):
            raise SurfaceError('consumed_inbox_ids_required', 422)
        rows = self.store.db.execute('SELECT * FROM inbox WHERE turn_id=?', (turn['turn_id'],)).fetchall()
        native_rows = [row for row in rows if row['disposition'] == 'surface_native']
        bound = {row['item_id'] for row in rows if row['disposition'] != 'surface_native'}
        if not set(consumed) <= bound:
            raise SurfaceError('inbox_item_unavailable')
        for row in rows:
            if row in native_rows or row['item_id'] in consumed:
                self.store.db.execute('UPDATE inbox SET state=?,disposition=?,error=NULL WHERE item_id=?',
                    ('completed' if outcome == 'completed' else outcome, 'surface', row['item_id']))
            elif row['state'] in ('queued', 'staged', 'processing'):
                inbox.return_after_reconciliation(self.store.db, turn['turn_id'], row['item_id'])
        text = body.get('assistant_text') or ''
        parts = (Part('text', text=text),) if text else ()
        result = asdict(TurnResult(parts, 'reply' if parts else 'no_reply', turn['native_session_id']))
        result['origin'] = 'surface'
        if body.get('error') is not None:
            result['error'] = body['error']
        self.store.db.execute('UPDATE turns SET state=?,finished=?,result=? WHERE turn_id=?',
                              (outcome, time.time(), dumps(result), turn['turn_id']))
        self.store.db.execute('UPDATE leases SET active=0 WHERE task_id=?', (turn['turn_id'],))
        self.store._resolve_controls()
        self.store._resolve_turns()

    def reconcile(self, surface, body):
        instance = required(body, 'surface_instance_id')
        sessions = body.get('sessions')
        if not isinstance(sessions, list):
            raise SurfaceError('sessions_required', 422)
        results = []
        with self.store.tx():
            for entry in sessions:
                native_id = required(entry, 'native_session_id')
                token = entry.get('lease_token')
                if token:
                    lease = self.lease(surface, instance, token)
                else:
                    lease = self.store.db.execute("SELECT * FROM native_leases WHERE owner_kind='surface_attach' "
                        "AND surface=? AND surface_instance_id=? AND native_session_id=? AND expires>?",
                        (surface, instance, native_id, time.time())).fetchone()
                    if not lease:
                        raise SurfaceError('surface_lease_invalid', 403)
                if lease['native_session_id'] != native_id:
                    raise SurfaceError('surface_session_binding_mismatch')
                for settled in entry.get('settled_turns', []):
                    key = required(settled, 'native_turn_key')
                    turn = self.store.db.execute("SELECT * FROM turns WHERE session_id=? AND owner_mode='attached' AND native_turn_key=? ORDER BY started DESC LIMIT 1",
                                                 (lease['session_id'], key)).fetchone()
                    if not turn:
                        raise SurfaceError('native_turn_unknown')
                    if turn['state'] == 'running':
                        self.claim(lease['session_id'], turn['turn_id'], settled.get('inbox_ids', []))
                        if settled.get('native_messages'):
                            self.claim_native(surface, lease, turn, settled['native_messages'])
                        self.settle(turn, settled)
                for item_id in entry.get('settled_inbox_ids', []):
                    row = self.store.db.execute('SELECT * FROM inbox WHERE item_id=? AND session_id=?',
                                                (item_id, lease['session_id'])).fetchone()
                    if not row:
                        raise SurfaceError('inbox_item_unavailable')
                    self.store.db.execute("UPDATE inbox SET state='completed',disposition='surface',error=NULL WHERE item_id=?", (item_id,))
                turn = self.store.active_turn(lease['session_id'])
                live_key = entry.get('live_turn_key')
                result = {'native_session_id': native_id, 'session_id': lease['session_id'], 'uncertain': bool(turn)}
                if turn and live_key and turn['native_turn_key'] == live_key and turn['owner_mode'] == 'attached':
                    self.store.db.execute('UPDATE turns SET surface_instance_id=?,lease_expires=? WHERE turn_id=?',
                                          (instance, lease['expires'], turn['turn_id']))
                    self.store.db.execute('UPDATE leases SET active=0 WHERE task_id=?', (turn['turn_id'],))
                    self.claim(lease['session_id'], turn['turn_id'], entry.get('inbox_ids', []))
                    task_token = self.claim_native(surface, lease, turn, entry.get('native_messages', []))
                    result.update(uncertain=False, turn_id=turn['turn_id'], task_token=task_token)
                results.append(result)
        return {'sessions': results}
