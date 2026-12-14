"""Durable, single-use approvals over authenticated IM ingress and Outbox."""
from __future__ import annotations

import json
import asyncio
import hashlib
import re
import time
from uuid import uuid4

from .contracts import Part, Target
from .egress import Egress
from .store import dumps


def install(store):
    store.db.execute('''CREATE TABLE IF NOT EXISTS approvals(
        approval_id TEXT PRIMARY KEY, code TEXT NOT NULL UNIQUE,
        session_id TEXT NOT NULL REFERENCES sessions(session_id), generation TEXT NOT NULL,
        native_key TEXT NOT NULL, platform TEXT, channel TEXT, thread TEXT, namespace TEXT,
        approvers TEXT NOT NULL, request TEXT NOT NULL, state TEXT NOT NULL,
        option_id TEXT, actor TEXT, source_key TEXT, cause TEXT,
        delivery_id TEXT, created REAL NOT NULL, updated REAL NOT NULL,
        UNIQUE(session_id,generation,native_key))''')


def policy(value):
    if value is None or value is False:
        return None
    if not isinstance(value, dict) or type(value.get('enabled', False)) is not bool:
        raise ValueError('approval.enabled must be a boolean')
    if not value.get('enabled', False):
        return None
    target = value.get('target')
    if not isinstance(target, dict) or not target.get('platform'):
        raise ValueError('approval.target platform is required')
    if not isinstance(target.get('channel'), str) or not target['channel'].strip():
        raise ValueError('approval.target.channel is required')
    if target.get('thread') is not None and not isinstance(target['thread'], str):
        raise ValueError('approval.target.thread must be a string')
    approvers = value.get('approvers')
    if not isinstance(approvers, list) or not approvers or any(not isinstance(item, str) or not item for item in approvers):
        raise ValueError('approval.approvers must explicitly name authenticated platform users')
    return value


class ApprovalBroker:
    def __init__(self, store):
        self.store = store

    def get(self, key):
        return self.store.db.execute('SELECT * FROM approvals WHERE approval_id=?', (key,)).fetchone()

    def running(self, sid, tid):
        return self.store.db.execute("SELECT 1 FROM turns WHERE session_id=? AND turn_id=? AND state='running'",
                                     (sid, tid)).fetchone() is not None

    def finish(self, key, state, cause):
        with self.store.tx():
            row = self.get(key)
            self.store.db.execute("UPDATE approvals SET state=?,cause=?,updated=? WHERE approval_id=? AND state IN ('pending','answered')",
                                  (state, cause, time.time(), key))
            if row and row['delivery_id']:
                # Only cancel an Outbox operation with no attempted native write.
                self.store.db.execute("UPDATE deliveries SET state='cancelled',updated=?,version=version+1 "
                                      "WHERE delivery_id=? AND state='pending' AND attempts=0",
                                      (time.time(), row['delivery_id']))

    def disconnect(self, session_id, generation=None):
        query = "SELECT approval_id FROM approvals WHERE session_id=? AND state IN ('pending','answered','sent')"
        values = [session_id]
        if generation is not None:
            query += ' AND generation=?'
            values.append(generation)
        for row in self.store.db.execute(query, values).fetchall():
            self.finish(row['approval_id'], 'disconnected', 'native_transport_closed')

    def create(self, session, generation, native_key, params, configured, details):
        selected = policy(configured)
        target = Target(**selected['target']) if selected else None
        key = uuid4().hex
        while self.store.db.execute('SELECT 1 FROM approvals WHERE code=?', (key[:8],)).fetchone():
            key = uuid4().hex
        options = params.get('options', [])
        kinds = {item.get('kind') for item in options}
        cause = 'approval_disabled' if not selected else 'single_use_options_missing' if not {'allow_once', 'reject_once'} <= kinds else None
        now = time.time()
        with self.store.tx():
            prior = self.store.db.execute('SELECT approval_id FROM approvals WHERE session_id=? AND generation=? AND native_key=?',
                                          (session.session_id, generation, str(native_key))).fetchone()
            if prior:
                return prior[0]
            self.store.db.execute('''INSERT INTO approvals(
                approval_id,code,session_id,generation,native_key,platform,channel,thread,namespace,
                approvers,request,state,cause,created,updated) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (key, key[:8], session.session_id, generation, str(native_key),
                 target.platform if target else None, target.channel if target else None,
                 target.thread if target else None, selected.get('team_id', '') if target else '',
                 dumps(selected['approvers'] if selected else []), dumps({'params': params, 'details': details}),
                 'failed' if cause else 'pending', cause, now, now))
            if not cause:
                action = details.get('toolName') or params.get('toolCall', {}).get('name') or '工具操作'
                operation = dumps({'toolCall': params.get('toolCall', {}), **details})
                text = (f'执行审批 · {key[:8]}\n'
                        f'操作为 {action}\n{operation}\n'
                        f'回复“同意这一次 {key[:8]}”、“追加任务授权 {key[:8]}”、“长期授权 {key[:8]}”或“拒绝 {key[:8]}”。')
                did = Egress(self.store).send(session.session_id, 'approval:'+key, target, (Part('text', text=text),))
                self.store.db.execute('UPDATE approvals SET delivery_id=? WHERE approval_id=?', (did, key))
        return key

    def delivery_state(self, key):
        row = self.get(key)
        if row['state'] not in ('pending', 'answered') or not row['delivery_id']:
            return row
        delivery = self.store.delivery(row['delivery_id'])
        if delivery['state'] in ('delivery_failed', 'cancelled'):
            cause = 'approval_delivery_failed' if delivery['state'] == 'delivery_failed' else 'approval_delivery_cancelled'
            self.finish(key, 'failed', cause)
        return self.get(key)

    async def request(self, session, turn_id, native_key, operation, payload, *, timeout=120):
        """Never wrapped around ordinary execution: called only for a native challenge."""
        from .actor_trust import turn_lineage
        from .grants import allows, binding, standing, task
        if not self.running(session.session_id, turn_id) or turn_lineage(self.store, session.session_id, turn_id) != 'owner':
            return False
        origin, _, _ = binding(self.store, session.session_id)
        scope_target = session.target.platform + ':' + session.target.channel
        if origin or not allows(self.store, session.session_id, turn_id, operation, target=session.target):
            return False
        # Exact operations only. This ID is not a new authority source: it
        # matches a request to a recorded explicit native Owner decision.
        canonical = json.dumps([operation, payload], ensure_ascii=False, sort_keys=True, separators=(',', ':'))
        fingerprint = 'approval:' + hashlib.sha256(canonical.encode()).hexdigest()
        grant = task(self.store, session.session_id)
        if grant and fingerprint in json.loads(grant['approvals']):
            return True
        if any(fingerprint in row['scope'].get('operations', ())
               for row in standing(self.store, session.session_id, turn_id)):
            return True
        from .platform_registry import activate
        adapter = activate(session.target.platform)
        owner = adapter.owner_id(session.config) if adapter and adapter.owner_id else session.config.get('owner_user_id')
        if not owner or session.config.get('public') or session.config.get('semi_public'):
            return False
        configured = {'enabled': True, 'target': {'platform': session.target.platform,
                      'channel': session.target.channel, 'thread': session.target.thread},
                      'team_id': session.config.get('team_id', ''), 'approvers': [str(owner)]}
        params = {'options': [{'kind': kind, 'optionId': kind}
                              for kind in ('allow_once', 'reject_once', 'task', 'standing')]}
        key = self.create(session, turn_id, native_key, params, configured,
                          {'operation': operation, 'fingerprint': fingerprint,
                           'target': scope_target, 'payload': payload})
        try:
            async with asyncio.timeout(timeout):
                while True:
                    if not self.running(session.session_id, turn_id):
                        self.finish(key, 'failed', 'approval_turn_finished')
                        return False
                    row = self.delivery_state(key)
                    if row['state'] == 'answered':
                        decision = row['option_id']
                        accepted = decision in {'allow_once','task','standing'}
                        from .grants import append_approved, write_standing
                        with self.store.tx():
                            if (not self.running(session.session_id, turn_id)
                                    or turn_lineage(self.store, session.session_id, turn_id) != 'owner'
                                    or binding(self.store, session.session_id)[0]
                                    or not allows(self.store, session.session_id, turn_id, operation,
                                                  target=session.target)):
                                self.finish(key, 'failed', 'approval_authority_changed')
                                return False
                            if decision == 'task':
                                append_approved(self.store, session.session_id, operation, fingerprint,
                                                'Owner explicitly approved: ' + operation)
                            elif decision == 'standing':
                                write_standing(self.store, session, row['source_key'], summary='Owner explicitly approved: ' + operation,
                                               scope={'targets': [scope_target], 'workspace': session.workspace,
                                                      'operations': [fingerprint]})
                            self.finish(key, 'sent', 'native_decision_ready')
                        return accepted
                    if row['state'] != 'pending':
                        return False
                    await asyncio.sleep(.25)
        except (TimeoutError, PermissionError, ValueError):
            self.finish(key, 'failed', 'approval_expired_or_scope_changed')
            return False
        finally:
            if self.get(key)['state'] in {'pending','answered'}:
                self.finish(key, 'failed', 'approval_cancelled')


_ANSWER = re.compile(r'^(?:([0-9a-f]{8})\s+)?(同意这一次|允许这一次|拒绝这一次|拒绝|同意|允许|追加任务授权|长期授权)(?:\s+([0-9a-f]{8}))?[。！!\s]*$', re.I)


def receive_reply(store, target, *, actor, text, source_key, namespace='', reply_to=None):
    """Called only by authenticated native adapters, before ordinary task routing."""
    if not actor:
        return None
    if not store.db.execute("SELECT 1 FROM sqlite_schema WHERE name='approvals' AND type='table'").fetchone():
        return None
    match = _ANSWER.fullmatch(text.strip())
    if not match:
        return None
    with store.tx():
        return _receive_reply(store, target, actor, source_key, namespace, reply_to, match)


def _receive_reply(store, target, actor, source_key, namespace, reply_to, match):
    code = (match[1] or match[3] or '').lower()
    conflicting_codes = bool(match[1] and match[3] and match[1].lower() != match[3].lower())
    prior = store.db.execute("SELECT item_id FROM inbox WHERE kind='control' AND source_key=? "
                             "AND json_extract(control,'$.operation')='approval'", (source_key,)).fetchone()
    if prior:
        return prior['item_id']
    rows = store.db.execute('SELECT * FROM approvals WHERE platform=? AND channel=? AND namespace=? '
                           'AND (thread IS NULL OR thread=?)',
                           (target.platform, target.channel, namespace, target.thread)).fetchall()
    referenced, threaded, coded = [], [], []
    for row in rows:
        messages = []
        if row['delivery_id']:
            delivery = store.delivery(row['delivery_id'])
            for receipt in delivery['receipts']:
                wire = receipt['receipt']
                messages.extend(str(msg.get('ts') or msg.get('message_id')) for msg in wire.get('messages', []))
                if wire.get('message_id'):
                    messages.append(str(wire['message_id']))
        if reply_to and str(reply_to) in messages:
            referenced.append(row)
        if target.thread and (target.thread == row['thread'] or target.thread in messages):
            threaded.append(row)
        if code and row['code'] == code:
            coded.append(row)
    correlated = referenced or coded or threaded
    needs_reference = conflicting_codes or bool(code and referenced and not any(row['code'] == code for row in referenced))
    if code and not coded:
        needs_reference = True
    if reply_to and not referenced and not threaded:
        needs_reference = True
    if not code and len(correlated) > 1:
        # Closed requests still make a shared thread ambiguous. A late answer
        # cannot become authorization for its only remaining pending request.
        needs_reference = True
    if not correlated:
        relevant = [row for row in rows if row['state'] == 'pending']
        if not rows or not code and (not relevant or reply_to):
            return None
        correlated = relevant or rows[-1:]
        needs_reference = True
    pending = [row for row in correlated if row['state'] == 'pending']
    row = pending[0] if len(pending) == 1 else correlated[0]
    decision = {'追加任务授权': 'task', '长期授权': 'standing'}.get(
        match[2], 'allow_once' if match[2].startswith(('同意', '允许')) else 'reject_once')
    if actor not in json.loads(row['approvers']):
        result = '该答复没有审批权限。'
    elif needs_reference:
        result = '审批关联不明确或相互冲突，请核对后附上对应短码。'
    elif len(pending) > 1:
        result = '有多项审批等待，请在答复中附上对应短码。'
    elif not pending:
        result = '这项审批已结束，本次答复未执行操作。'
    elif store.delivery(row['delivery_id'])['state'] != 'delivered':
        result = '审批请求尚未确认送达，本次未执行操作。'
    else:
        options = json.loads(row['request'])['params']['options']
        matches = [option for option in options if option.get('kind') == decision]
        if len(matches) != 1:
            result = '原生单次选项无法唯一匹配，请检查审批请求。'
        else:
            with store.tx():
                changed = store.db.execute("UPDATE approvals SET state='answered',option_id=?,actor=?,source_key=?,updated=? "
                    "WHERE approval_id=? AND state='pending'", (matches[0]['optionId'], actor, source_key, time.time(), row['approval_id'])).rowcount
            result = {
                'allow_once': '已收到仅本次同意，等待权限复核及原生会话确认。',
                'reject_once': '已收到本次拒绝，等待原生会话确认。',
                'task': '已收到追加任务授权的决定，等待权限复核；尚未写入任务授权。',
                'standing': '已收到设为长期授权的决定，等待权限复核；尚未写入长期授权。',
            }[decision] if changed else '这项审批已结束。'
    with store.tx():
        item = store.ingest(row['session_id'], source_key, (), kind='control', mode='queue', target=target, actor=actor,
            source_context={'approval_id': row['approval_id'], 'identity_source': 'native_im'},
            control={'operation': 'approval', 'result': {'ok': True, 'code': 'approval_reply', 'data': {'text': result}}})
        store.db.execute("UPDATE inbox SET state='completed',disposition='control' WHERE item_id=?", (item,))
        Egress(store).send(row['session_id'], 'approval-reply:'+source_key, target, (Part('text', text=result),))
    return item


def explicit_standing(store, target, *, actor, text, source_key):
    """Native Owner management surface. Never called on C2C or a task lease."""
    prefix = '!grant standing '
    if not text.startswith(prefix):
        return None
    from .actor_trust import direct_owner
    from .grants import write_standing
    from .service_auth import service_table
    candidates = store.sessions_at(target, durable=True)
    if not candidates:
        candidates = store.sessions_at(Target(target.platform, target.channel), durable=True)
    if len(candidates) != 1:
        return None
    session = candidates[0]
    if (session.config.get('public') or session.config.get('semi_public')
            or not direct_owner(session, actor, {})):
        return None
    with store.tx():
        old = store.db.execute("SELECT item_id FROM inbox WHERE session_id=? AND kind='control' AND source_key=?",
                               (session.session_id, source_key)).fetchone()
        if old:
            return old[0]
        try:
            data = json.loads(text.removeprefix(prefix))
            if (not isinstance(data, dict)
                    or set(data) - {'summary','scope','service','grant_id','revoke'}
                    or (data.get('service') is not None and
                        data['service'] not in service_table(getattr(store, 'plugin_config', {})))):
                raise ValueError('invalid_standing_grant')
            row = write_standing(store, session, source_key, **data)
            reply = f"长期授权 {row['grant_id']} · rev={row['rev']} · {row['status']}"
        except (ValueError, TypeError):
            reply = '长期授权未变更：请检查 JSON、授权范围及注册服务名。'
        item = store.ingest(session.session_id, source_key, (), kind='control', mode='queue',
                            actor=actor, target=target, control={'operation': 'standing_grant'})
        store.db.execute("UPDATE inbox SET state='completed',disposition='control' WHERE item_id=?", (item,))
        Egress(store).send(session.session_id, 'standing-grant:' + source_key, target, (Part('text', text=reply),))
        return item
