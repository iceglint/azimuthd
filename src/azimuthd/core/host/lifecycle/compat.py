"""Existing peripheral hosts project their task identities onto the Core.

There is one execution owner and one outbox. The old databases keep only their
existing business records. Core imports are the identity/unfinished-work index;
no shadow task database or copy of conversation history is created.
"""
from dataclasses import asdict, replace
import json
from pathlib import Path
import time

from azimuthd.core.edge.ports.contracts import Session
from azimuthd.core.host.lifecycle.migration import Importer
from azimuthd.core.host.composition.ledger import Store, dumps


class Bridge:
    def __init__(self, path, source, platform):
        self.core = Store(path)
        self.source = str(Path(source).resolve(strict=True))
        self.platform = platform
        self.importer = Importer(self.core, self.source, platform=platform, bindings={})

    def session(self, session: Session):
        try:
            old = self.core.session(session.session_id)
        except KeyError:
            old = None
        if old:
            if old.workspace != session.workspace or old.target != session.target:
                raise ValueError('existing session workspace/target binding changed')
            if old.config.get('codex_home') != session.config.get('codex_home'):
                raise ValueError('existing session home binding changed')
            # Native state belongs to the actual worker. A stale legacy binding
            # must not overwrite it when a second input arrives during a turn.
            session = replace(old, config={**session.config, **{k: v for k, v in old.config.items()
                                                                if k in {'preferred_harness', 'native_sessions', 'harnesses', 'input_mode'}}},
                              native_session_id=old.native_session_id or (
                                  session.native_session_id if old.harness == session.harness else None))
            if old.harness != session.config.get('preferred_harness', old.harness):
                session.config.pop('model', None); session.config.pop('effort', None)
                session.config.update(session.config.get('harnesses', {}).get(old.harness, {}))
            elif old.target.thread:
                for field in ('model','effort'):
                    if field in old.config:session.config[field]=old.config[field]
                    else:session.config.pop(field,None)
        self.core.put_session(session, default_mode=session.config.get('input_mode', 'steer'))
        if not session.config.get('ephemeral'):
            self.importer._record('session', session.config['legacy_session'], session.session_id)
        return session

    def accept(self, session, source_id, parts, *, kind='user', mode=None, actor=None, control=None, preparing=False, target=None):
        item = self.importer._input(session.session_id, source_id, '', 'preparing' if preparing else 'queued',
                                    parts=parts, kind=kind, mode=mode, actor=actor,
                                    target=target or session.target, control=control)
        self.importer._record('live-input', source_id, item)
        return item

    def existing(self, source_id):
        return self.importer._existing('input', source_id)

    def live(self):
        return [dict(r) for r in self.core.db.execute(
            "SELECT m.source_id,i.* FROM imports m JOIN inbox i ON i.item_id=m.dest_id "
            "WHERE m.source=? AND m.kind='live-input'", (self.source,))]

    def receipt(self, item):
        if item['state'] not in {'completed', 'failed', 'interrupted', 'unknown'}:
            return None
        if item['state'] != 'completed':
            return {'state': item['state'], 'error': json.loads(item['error']) if item['error'] else None}
        try:
            session = self.core.session(item['session_id'])
        except KeyError:
            session = None
        if session is not None and item.get('turn_id') and session.config.get('explicit_final_turn_id') == item['turn_id']:
            mid = session.config.get('explicit_final_message_id')
            return {
                'state': 'completed',
                'text': str(session.config.get('explicit_final_text') or ''),
                'messages': ([{'message_id': str(mid)}] if mid else []),
                'no_reply': bool(session.config.get('explicit_final_silent')),
            }
        if item['disposition'] == 'no_reply':
            return {'state': 'completed', 'text': '[[slack-c2c:no-reply]]', 'messages': [], 'no_reply': True}
        turn = self.core.db.execute('SELECT result FROM turns WHERE turn_id=?', (item['turn_id'],)).fetchone()
        delivery = self.core.db.execute('SELECT delivery_id FROM deliveries WHERE source_session=? AND request_key=?',
                                       (item['session_id'], 'turn:' + item['turn_id'])).fetchone()
        if not delivery:
            return None
        sent = self.core.delivery(delivery[0])
        if sent['state'] != 'delivered':
            return None  # Legacy C2C final checks must never see a premature completed.
        messages = []
        for part in sent['receipts']:
            value = part['receipt']
            messages.extend(value.get('messages', []))
            if value.get('message_id') or value.get('ts'):
                messages.append(value)
            elif value.get('share_ts'):
                messages.append({**value, 'ts': value['share_ts']})
        raw = json.loads(turn['result']) if turn and turn['result'] else {'parts': sent['parts']}
        if raw.get('summary', {}).get('kind') == 'turn_audit':
            raw = {'parts': sent['parts']}
        return {'state': 'completed', 'text': '\n\n'.join(p.get('text', '') for p in raw['parts'] if p.get('text')),
                'messages': messages, 'delivery_id': delivery[0], 'no_reply': False}

    def projected(self, source_id):
        self.core.db.execute("DELETE FROM imports WHERE source=? AND kind='live-input' AND source_id=?",
                             (self.source, source_id))

    def config(self, legacy_session, values):
        return {**values, 'legacy_source': self.source, 'legacy_session': legacy_session,
                'legacy_db_paths': [self.source], 'core_db': self.core.path}

    async def prepare_media(self, session, parts, adapter):
        from azimuthd.core.edge.ports.contracts import Part
        from azimuthd.core.host.lifecycle.migration import MEDIA_MARKER
        result = []
        for part in parts:
            if part.kind == 'text' and part.text.startswith(MEDIA_MARKER):
                for ref in json.loads(part.text[len(MEDIA_MARKER):]):
                    result.append(await adapter.materialize(session, ref))
            else:
                result.append(part)
        return tuple(result)

    def fail_preparation(self, item, exc):
        error = {'code': 'legacy_input_preparation_failed', 'detail': str(exc), 'category': 'input'}
        self.core.db.execute("UPDATE inbox SET state='failed',error=? WHERE item_id=? AND state='preparing'",
                             (dumps(error), item))
        self.core.incident('compat-input:' + item, error)

    def close(self):
        self.core.close()
