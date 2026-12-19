"""Durable Slack reaction → native fork → display-only root handoff."""
from dataclasses import asdict, replace
import asyncio
import json
import re
import time
from urllib.parse import parse_qs, urlsplit

from azimuthd.core.edge.ports.contracts import CortexError, Part, Target
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.policy.models.model_selection import apply_choice
from azimuthd.core.edge.ports.wire import dumps
from azimuthd.core.authority.field_policy import field_key
from azimuthd.im.interaction.commands import native_grant
from azimuthd.surfaces.slack.product.fork_points import locate


EMOJI = 'fork_and_knife'
TS = re.compile(r'[0-9]+\.[0-9]+')
CHANNEL = re.compile(r'[CGD][A-Z0-9]+')


def authorized(store, bindings, cfg, channel, actor, *, base=None):
    if not actor or not (cfg.get('allow_joined_channels') or channel == cfg.get('channel_id')):
        return False
    if cfg.get('allowed_user_ids') and actor not in cfg['allowed_user_ids']:
        return False
    target = Target('slack', channel)
    base = base if base is not None else bindings.template(target)
    return bool(base and native_grant(store, base, actor).allows('slack.native_fork', field_key(target)))


def install(store):
    with store.tx():
        from azimuthd.core.cognition.projection.context_rebuild import ensure_schema
        ensure_schema(store)
        store.db.execute("""CREATE TABLE IF NOT EXISTS slack_native_forks(
            event_id TEXT PRIMARY KEY, channel TEXT NOT NULL, message_ts TEXT NOT NULL, actor TEXT NOT NULL,
            state TEXT NOT NULL, due REAL NOT NULL, error TEXT, choice TEXT, child_native_id TEXT,
            source_session TEXT, workspace TEXT, delivery_id TEXT UNIQUE, root_ts TEXT, target_session TEXT,
            UNIQUE(channel,root_ts))""")
        store.db.execute("""CREATE TABLE IF NOT EXISTS slack_native_fork_inputs(
            event_id TEXT PRIMARY KEY, root_ts TEXT NOT NULL, channel TEXT NOT NULL, actor TEXT NOT NULL,
            payload TEXT NOT NULL, created REAL NOT NULL, due REAL NOT NULL DEFAULT 0)""")
        store.db.execute("""UPDATE slack_native_forks SET state='native_unknown',error='fork_native_owner_stopped'
            WHERE state='materializing'""")


def point_scope(permalink, channel, message_ts):
    url = urlsplit(permalink)
    if (url.scheme != 'https' or not (url.hostname == 'slack.com' or (url.hostname or '').endswith('.slack.com'))
            or url.path != '/archives/' + channel + '/p' + message_ts.replace('.', '')
            or url.username or url.password):
        raise CortexError('fork_source_permalink_mismatch', category='routing')
    roots = parse_qs(url.query).get('thread_ts', [message_ts])
    if len(roots) != 1 or not TS.fullmatch(roots[0]):
        raise CortexError('fork_source_thread_mismatch', category='routing')
    return Target('slack', channel, roots[0])


def bind_root(store, delivery, target, bindings):
    """The same DB owns both the delivered root address and its independent route."""
    row = store.db.execute('SELECT * FROM slack_native_forks WHERE delivery_id=?', (delivery['delivery_id'],)).fetchone()
    if not row or target.platform != 'slack' or target.channel != row['channel'] or not target.thread:
        raise CortexError('fork_root_operation_mismatch', category='routing')
    base = bindings.template(Target('slack', target.channel))
    if (not base or base.workspace != row['workspace']
            or not authorized(store, bindings, bindings.config(), target.channel, row['actor'], base=base)):
        raise CortexError('fork_target_authority_changed', category='routing')
    identity = base.config['team_id'] + ':' + target.channel + ':' + target.thread
    sid = 'slack:' + identity
    from azimuthd.core.custody.inbox.surface_ledger import session_exists
    if session_exists(store, sid):
        session = store.session(sid)
        if (session.target != target or session.config.get('native_fork_event') != row['event_id']
                or session.native_session_id != row['child_native_id']):
            raise CortexError('fork_root_already_bound_to_another_session', category='routing')
        return session
    fresh = apply_choice(base, json.loads(row['choice']))
    cfg = {**fresh.config, 'channel_session_key': identity, 'legacy_session': identity,
           'session_scope': 'thread', 'session_rotation': 'persistent',
           'fallback_harnesses': [], 'native_fork_actor': row['actor'],
           'native_fork_event': row['event_id']}
    cfg.pop('channel_template', None)
    fresh = replace(fresh, session_id=sid, target=target, native_session_id=row['child_native_id'], config=cfg)
    store.put_session(fresh)
    store.db.execute("""UPDATE slack_native_forks SET state='bound',root_ts=?,target_session=?
        WHERE event_id=?""", (target.thread, sid, row['event_id']))
    return fresh


class Forks:
    def __init__(self, store, bindings, web, config):
        self.store, self.bindings, self.web, self.config = store, bindings, web, config
        self.wake = asyncio.Event()
        install(store)

    def admit(self, fact, cfg):
        if (fact is None or fact['type'] != 'im.reaction.added' or fact['emoji'] != EMOJI
                or not CHANNEL.fullmatch(fact['channel']) or not TS.fullmatch(fact['message'])
                or not authorized(self.store, self.bindings, cfg, fact['channel'], fact['actor'])):
            return
        self.store.db.execute("""INSERT OR IGNORE INTO slack_native_forks
            (event_id,channel,message_ts,actor,state,due) VALUES(?,?,?,?,'pending',?)""",
            (fact['event_id'], fact['channel'], fact['message'], fact['actor'], time.time()))
        self.wake.set()

    async def prepare_one(self, row):
        channel, stamp, event = row['channel'], row['message_ts'], row['event_id']
        if not authorized(self.store, self.bindings, self.config(), channel, row['actor']):
            raise CortexError('fork_actor_not_authorized', category='routing')
        response = await asyncio.to_thread(self.web.chat_getPermalink, channel=channel, message_ts=stamp)
        if not response.get('ok'):
            raise CortexError('fork_source_permalink_unavailable', category='transport')
        link = response['permalink']
        scope = point_scope(link, channel, stamp)
        point = locate(self.store, scope, stamp)
        source = self.store.session(point.session_id)
        base = self.bindings.template(Target('slack', channel))
        if source.workspace != base.workspace:
            raise CortexError('fork_source_workspace_changed', category='routing')
        grant = native_grant(self.store, source, row['actor'], source_ref=event)
        if not grant.allows('slack.native_fork', field_key(source.target)):
            raise CortexError('fork_source_not_authorized', category='routing')
        backend = point.choice['backend']
        from azimuthd.core.runtime.sessions.native_actor_affinity import mark_native, native_actor
        personal_actor = native_actor(self.store, backend, point.native_id)
        if personal_actor and personal_actor != row['actor']:
            raise CortexError('fork_source_not_available', category='routing')
        hints = apply_choice(base, point.choice)
        selected = replace(hints, native_session_id=point.native_id,
                           config={**hints.config, 'turn_grant': grant.to_dict()})
        from azimuthd.core.custody.inbox.surface_ledger import session_lease_values
        leases = session_lease_values(self.store, point.session_id)
        self.store.db.execute("UPDATE slack_native_forks SET state='materializing' WHERE event_id=?", (event,))
        from azimuthd.core.edge.ports.harness_registry import ForkPoint, fork_native
        marker = ForkPoint(point.input_id, point.native_turn_id, point.input_ids,
                           point.native_item_id, point.text)
        child = await fork_native(selected, marker, request_key='slack-native-fork:' + event,
                                  lease_values=leases)
        with self.store.tx():
            mark_native(self.store, backend, child, personal_actor)
            delivery = Egress(self.store).send(point.session_id, 'slack-native-fork:' + event,
                Target('slack', channel), (Part('text', text='🍴 从<' + link + '|这条消息>分叉'),),
                request={'destination': 'new_thread', 'slack_native_fork': True})
            self.store.db.execute("""UPDATE slack_native_forks SET state='posting',choice=?,child_native_id=?,
                source_session=?,workspace=?,delivery_id=? WHERE event_id=?""",
                (dumps(point.choice), child, point.session_id, base.workspace, delivery, event))

    async def once(self, ingress):
        pending = self.store.db.execute("""SELECT * FROM slack_native_forks
            WHERE state='pending' AND due<=? ORDER BY due,rowid LIMIT 1""", (time.time(),)).fetchone()
        if pending:
            try:
                await self.prepare_one(pending)
            except Exception as exc:
                code = getattr(exc, 'code', None) or type(exc).__name__
                if getattr(exc, 'retryable', False):
                    self.store.db.execute("UPDATE slack_native_forks SET state='pending',due=?,error=? WHERE event_id=?",
                        (time.time() + max(1, float(getattr(exc, 'retry_after', 1))), code, pending['event_id']))
                else:
                    with self.store.tx():
                        self.store.db.execute("UPDATE slack_native_forks SET state='failed',error=? WHERE event_id=?",
                                              (code, pending['event_id']))
            return True
        row = self.store.db.execute("""SELECT i.* FROM slack_native_fork_inputs i JOIN slack_native_forks f
            ON(f.channel=i.channel AND f.root_ts=i.root_ts) WHERE f.state='bound' AND i.due<=?
            AND NOT EXISTS(SELECT 1 FROM slack_native_fork_inputs older WHERE older.channel=i.channel
                           AND older.root_ts=i.root_ts AND older.rowid<i.rowid)
            ORDER BY i.rowid LIMIT 1""", (time.time(),)).fetchone()
        if row:
            cfg = self.config()
            if authorized(self.store, self.bindings, cfg, row['channel'], row['actor']):
                try:
                    await ingress.receive(json.loads(row['payload']), config=cfg)
                except Exception as exc:
                    self.store.incident('slack-fork-input:' + row['event_id'],
                        {'code':getattr(exc,'code',None) or type(exc).__name__})
                    self.store.db.execute('UPDATE slack_native_fork_inputs SET due=? WHERE event_id=?',
                        (time.time() + max(1, float(getattr(exc,'retry_after',1))), row['event_id']))
                    return True
            self.store.db.execute('DELETE FROM slack_native_fork_inputs WHERE event_id=?', (row['event_id'],))
            return True
        return False

    async def run(self, ingress, stop):
        while not stop.is_set():
            self.wake.clear()
            if await self.once(ingress):
                continue
            try:
                await asyncio.wait_for(self.wake.wait(), 1)
            except TimeoutError:
                pass

    async def hold_reply(self, payload, cfg):
        event = payload.get('event') or {}
        root, channel, actor = event.get('thread_ts'), event.get('channel'), event.get('user')
        if not root or not channel:
            return False
        row = self.store.db.execute('SELECT * FROM slack_native_forks WHERE channel=? AND root_ts=?',
                                    (channel, root)).fetchone()
        if row:
            if row['actor'] != actor or not authorized(self.store, self.bindings, cfg, channel, actor):
                return True
            if row['state'] != 'bound' or self.store.db.execute(
                'SELECT 1 FROM slack_native_fork_inputs WHERE channel=? AND root_ts=? LIMIT 1', (channel,root)
            ).fetchone():
                self.stage(payload, root, channel, actor)
                return True
            return False
        if not self.store.db.execute("""SELECT 1 FROM slack_native_forks
            WHERE channel=? AND state='posting' LIMIT 1""", (channel,)).fetchone():
            return False
        if not payload.get('event_id'):
            return False
        body = await asyncio.to_thread(self.web.conversations_replies, channel=channel, ts=root,
                                      limit=1, include_all_metadata=True)
        message = next((m for m in body.get('messages', ()) if m.get('ts') == root), {})
        if not message:
            raise CortexError('fork_reply_root_unconfirmed', category='transport', retryable=True)
        tag = message.get('metadata') or {}
        key = (tag.get('event_payload') or {}).get('key')
        if tag.get('event_type') != 'cortex_delivery' or not isinstance(key, str) or not key.endswith(':0'):
            return False
        with self.store.tx():
            row = self.store.db.execute('SELECT * FROM slack_native_forks WHERE delivery_id=? AND channel=?',
                                        (key[:-2], channel)).fetchone()
            if row is None:
                return False
            if row['actor'] != actor or not authorized(self.store, self.bindings, cfg, channel, actor):
                return True
            if row['state'] == 'bound':
                return False
            self.stage(payload, root, channel, actor)
        return True

    def stage(self, payload, root, channel, actor):
        self.store.db.execute("""INSERT OR IGNORE INTO slack_native_fork_inputs
            (event_id,root_ts,channel,actor,payload,created) VALUES(?,?,?,?,?,?)""",
            (payload['event_id'], root, channel, actor, dumps(payload), time.time()))
        self.wake.set()
