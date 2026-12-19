"""Project native collaboration events into per-agent Slack thread views."""
import asyncio
import hashlib
import json
from azimuthd.surfaces.slack.product.threads import store
from azimuthd.surfaces.slack.product.threads.descriptions import sentence

VERSION = '2026-10-07-subagent-threads-v2-description'
LABELS = {'pendingInit': '准备中', 'running': '进行中', 'completed': '已完成',
          'interrupted': '已中断', 'errored': '失败', 'shutdown': '已关闭',
          'notFound': '不可用'}


def enabled(cfg):
    return cfg.get('subagent_threads_enabled', True) is True


class Subagents:
    """Observe events on the existing app-server reader; never read its queue.

    Thread metadata or collaboration items must establish a descendant relationship
    before an event can become a Slack message. Reasoning, tools, and deltas are not
    displayed. View deliveries never become main-agent history anchors.
    """
    def __init__(self, cfg, ledger, task, session_id):
        self.cfg, self.ledger, self.task = cfg, ledger, task
        self.session_id, self.turn_id = session_id, ''

    def view(self, native_id):
        return self.ledger.db.execute('''select * from thread_views where purpose='subagent'
            and conversation=? and native_id=?''', (self.task['conversation'], native_id)).fetchone()

    def known(self, native_id):
        return native_id == self.session_id or self.view(native_id) is not None

    def ensure(self, native_id, parent, label=None, prompt=None, origin_turn=None):
        if not native_id or native_id == self.session_id or not self.known(parent):
            return None
        row = self.view(native_id)
        if row is not None:
            if origin_turn and not row['origin_turn']:
                self.ledger.db.execute('update thread_views set origin_turn=? where view_key=?',
                                       (origin_turn, row['view_key']))
                self.ledger.db.commit()
                row = self.view(native_id)
            if prompt:
                self.root(row, prompt)
            return row
        db = self.ledger.db
        number = db.execute('select count(*) from thread_views where conversation=?',
                            (self.task['conversation'],)).fetchone()[0] + 1
        label = ' '.join((label or f'子任务 {number}').split())[:120]
        view_key = store.key(self.task['conversation'], native_id)
        origin = self.view(parent) if parent != self.session_id else None
        source_ts = self.task['reply_thread'] or self.task['message_ts']
        if origin is not None:
            source_ts = origin['source_ts']
        db.execute('''insert into thread_views
            (view_key,purpose,conversation,native_id,parent_id,event_id,team,channel,
             source_ts,label,cycle,state,origin_turn) values(?,?,?,?,?,?,?,?,?,?,?,?,?)''',
            (view_key, 'subagent', self.task['conversation'], native_id, parent,
             origin['event_id'] if origin is not None else self.task['event_id'], self.cfg['team_id'], self.task['channel'],
             source_ts, label, self.turn_id, 'pendingInit', origin_turn or (self.turn_id if parent == self.session_id else '')))
        db.commit()
        if prompt:
            self.root(self.view(native_id), prompt)
        self.ledger.audit('thread.view_created', {'view_key': view_key,
            'native_id': native_id, 'parent_id': parent, 'event_id': self.task['event_id']})
        return self.view(native_id)

    def root(self, row, text):
        """Identity-only events wait for task content before publishing a root."""
        db = self.ledger.db
        if db.execute("select 1 from thread_outbox where view_key=? and kind='root'", (row['view_key'],)).fetchone():
            return
        description = sentence(text, row['label'])
        if description is None:
            return
        store.enqueue(db, row['view_key'], 'root', description)
        store.enqueue(db, row['view_key'], 'source',
            f'[返回主任务]({store.source_link(row["team"], row["channel"], row["source_ts"])})')
        self.ledger.audit('thread.description_selected', {'view_key': row['view_key']})

    def has_root(self, row):
        return self.ledger.db.execute("select 1 from thread_outbox where view_key=? and kind='root'",
                                      (row['view_key'],)).fetchone() is not None

    @staticmethod
    def prompt_text(prompt):
        return '任务说明：\n\n' + prompt[:1200] + ('\n\n（说明较长，已截取显示。）' if len(prompt) > 1200 else '')

    def state(self, native_id, state, message=None):
        row = self.view(native_id)
        if row is None or state not in LABELS:
            return
        db = self.ledger.db
        if state != row['state']:
            db.execute('update thread_views set state=? where view_key=?', (state, row['view_key']))
            db.commit()
            if self.has_root(row):
                store.enqueue(db, row['view_key'], 'status', f'状态：{LABELS[state]}', row['cycle'])
        if message and state in ('completed', 'errored'):
            self.output(native_id, message, 'final_answer' if state == 'completed' else 'error')

    def output(self, native_id, text, phase):
        row = self.view(native_id)
        if row is None or not isinstance(text, str) or not text.strip():
            return
        self.root(row, text)
        if not self.has_root(row):
            return
        title = '结果' if phase == 'final_answer' else '错误' if phase == 'error' else '进展'
        store.enqueue(self.ledger.db, row['view_key'], 'output',
                      title + '：\n\n' + text, row['cycle'])

    def observe(self, note):
        if not enabled(self.cfg):
            return
        p = note.get('params')
        if not isinstance(p, dict):
            return
        method, db = note.get('method'), self.ledger.db
        if method == 'thread/started':
            t = p.get('thread', {})
            source = t.get('source') or {}
            sub = source.get('subAgent', {}) if isinstance(source, dict) else {}
            spawn = sub.get('thread_spawn', {}) if isinstance(sub, dict) else {}
            parent = t.get('parentThreadId') or spawn.get('parent_thread_id')
            label = t.get('name') or t.get('agentNickname') or spawn.get('agent_path')
            self.ensure(t.get('id'), parent, label)
            return
        sender = p.get('threadId')
        if not self.known(sender):
            return
        native_turn = p.get('turnId') or (p.get('turn') or {}).get('id')
        if sender == self.session_id and not self.turn_id and native_turn:
            self.turn_id = native_turn
        if sender == self.session_id and self.turn_id and native_turn and native_turn != self.turn_id:
            return
        if method == 'turn/completed' and sender == self.session_id:
            for value in p.get('turn', {}).get('items', []):
                if value.get('type') in ('collabAgentToolCall', 'subAgentActivity'):
                    self.observe({'method': 'item/completed', 'params': {
                        'threadId': sender, 'turnId': native_turn, 'item': value}})
            return
        item = p.get('item', {})
        if (method in ('item/started', 'item/completed')
                and item.get('type') in ('collabAgentToolCall', 'subAgentActivity')):
            content_hash = hashlib.sha256(json.dumps(item, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
            cur = db.execute('insert or ignore into thread_native_items values(?,?,?,?,?,?)',
                (self.task['conversation'], sender, native_turn or self.turn_id,
                 item.get('id') or content_hash, method, content_hash))
            db.commit()
            if not cur.rowcount:
                return
        if method in ('item/started', 'item/completed') and item.get('type') == 'collabAgentToolCall':
            # Sender metadata cannot override the notification's trusted scope.
            if item.get('senderThreadId', sender) != sender:
                return
            tool = item.get('tool')
            states = item.get('agentsStates') or {}
            for child in dict.fromkeys([*(item.get('receiverThreadIds') or []), *states]):
                row = self.view(child)
                if row is None and tool == 'spawnAgent':
                    row = self.ensure(child, sender, prompt=item.get('prompt'), origin_turn=native_turn)
                elif row is not None and tool == 'spawnAgent':
                    row = self.ensure(child, sender, prompt=item.get('prompt'), origin_turn=native_turn)
                if row is None:
                    continue
                cycle = item.get('id') or self.turn_id
                if (tool in ('sendInput', 'followupTask', 'resumeAgent')
                        and method == 'item/completed' and item.get('status') == 'completed'
                        and row['cycle'] != cycle):
                    db.execute('update thread_views set cycle=? where view_key=?', (cycle, row['view_key']))
                    row = self.view(child)
                if item.get('prompt') and tool in ('spawnAgent', 'sendInput', 'followupTask', 'sendMessage'):
                    root = db.execute("select body from thread_outbox where view_key=? and kind='root'",
                                      (row['view_key'],)).fetchone()
                    body = self.prompt_text(item['prompt'])
                    if root and tool != 'spawnAgent':
                        store.enqueue(db, row['view_key'], 'instruction', body, cycle)
                state = states.get(child, {})
                self.state(child, state.get('status'), state.get('message'))
            db.commit()
            return
        if method == 'item/completed' and item.get('type') == 'subAgentActivity':
            child = item.get('agentThreadId')
            row = self.ensure(child, sender, item.get('agentPath'), origin_turn=native_turn)
            if row is None:
                return
            # Read snapshots on completion; that activity carries no result text.
            kind = item.get('kind')
            self.state(child, {'started': 'running', 'interrupted': 'interrupted',
                               'completed': 'completed'}.get(kind))
            if kind in ('interacted', 'completed', 'interrupted'):
                db.execute('update thread_views set snapshot=1 where view_key=?', (row['view_key'],))
                db.commit()
            return
        if sender == self.session_id:
            return
        if method == 'item/completed' and item.get('type') == 'agentMessage':
            self.output(sender, item.get('text'), item.get('phase'))
        elif method == 'turn/started':
            self.state(sender, 'running')
        elif method == 'turn/completed':
            turn = p.get('turn', {})
            for value in turn.get('items', []):
                if value.get('type') == 'agentMessage':
                    self.output(sender, value.get('text'), value.get('phase'))
            self.state(sender, {'completed': 'completed', 'interrupted': 'interrupted',
                                'failed': 'errored'}.get(turn.get('status')))

    async def refresh(self, server):
        """Read a known child's snapshot by RPC; do not subscribe/resume/steer it."""
        if not enabled(self.cfg):
            return
        row = self.ledger.db.execute('''select * from thread_views where purpose='subagent'
            and conversation=? and snapshot=1 order by rowid limit 1''',
            (self.task['conversation'],)).fetchone()
        if row is None:
            return
        self.ledger.db.execute('update thread_views set snapshot=0 where view_key=?', (row['view_key'],))
        self.ledger.db.commit()
        try:
            result = await server.request('thread/read', {'threadId': row['native_id'], 'includeTurns': True}, timeout=3)
            t = result.get('thread', {})
            if t.get('id') != row['native_id']:
                raise RuntimeError('snapshot thread ID mismatch')
            if self.view(row['native_id'])['cycle'] != row['cycle']:
                return
            # Forked parent turns are never republished; consume only the latest
            # native child turn. Native collaboration status remains authoritative.
            turns = t.get('turns') or []
            if turns and turns[-1].get('id') not in (self.turn_id, row['origin_turn']):
                for item in turns[-1].get('items', []):
                    if item.get('type') == 'agentMessage':
                        self.output(row['native_id'], item.get('text'), item.get('phase'))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.ledger.audit('thread.snapshot_unavailable', {
                'view_key': row['view_key'], 'error': type(exc).__name__})
            if row['state'] in ('completed', 'interrupted', 'errored') and self.has_root(row):
                store.enqueue(self.ledger.db, row['view_key'], 'notice',
                    '子任务结果暂时无法读取。主任务将在原会话汇总。', row['cycle'])
