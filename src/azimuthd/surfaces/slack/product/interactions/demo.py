"""Owner-scoped modal demo; does not create or steer model tasks."""
from azimuthd.core.edge.ports.paths import setting as host_setting
from contextlib import closing, contextmanager
import json
import logging
from pathlib import Path
import sqlite3
import time
import uuid

from slack_sdk.errors import SlackApiError
from slack_sdk.socket_mode.response import SocketModeResponse

log = logging.getLogger('azimuthd.core.interactions')
from azimuthd.surfaces.slack.product.runtime_paths import PROJECT_DATA
DEFAULT_DB = PROJECT_DATA / 'interaction-demo.sqlite3'
ACTION = host_setting('CORTEX_DEMO_ACTION', 'cortex_demo_open_v1')
CALLBACK = host_setting('CORTEX_DEMO_CALLBACK', 'cortex_demo_submit_v1')
STYLES = {'buttons': '直接点击选项按钮', 'form': '打开表单一起填写', 'text': '继续用文字回答'}
FEATURES = {'quick': '尽量少点几次', 'free_text': '能补充自由文本', 'in_place': '留在当前讨论里'}


def plain(text):
    return {'type': 'plain_text', 'text': text}


def options(values):
    return [{'text': plain(label), 'value': key} for key, label in values.items()]


def form(demo_id):
    return {'type': 'modal', 'callback_id': CALLBACK, 'private_metadata': demo_id,
            'title': plain('交互表单体验'), 'submit': plain('提交体验答案'), 'close': plain('取消'),
            'blocks': [
                {'type': 'section', 'text': plain('试试单选、多选和文字输入。提交后会显示你的答案；这里只收集体验反馈。')},
                {'type': 'input', 'block_id': 'style', 'label': plain('你更喜欢哪种回答方式？'),
                 'element': {'type': 'radio_buttons', 'action_id': 'answer', 'options': options(STYLES)}},
                {'type': 'input', 'block_id': 'features', 'optional': True, 'label': plain('你看重哪些体验？（可多选）'),
                 'element': {'type': 'checkboxes', 'action_id': 'answer', 'options': options(FEATURES)}},
                {'type': 'input', 'block_id': 'note', 'optional': True, 'label': plain('补充一句你的感受'),
                 'element': {'type': 'plain_text_input', 'action_id': 'answer', 'multiline': True,
                             'max_length': 1000, 'placeholder': plain('例如：这种方式比回复评论更清楚。')}}]}


def receipt(answers):
    selected = '、'.join(FEATURES[v] for v in answers['features']) or '未选择'
    text = f"已收到你的体验答案。\n\n回答方式：{STYLES[answers['style']]}\n看重的体验：{selected}\n补充：{answers['note'] or '未填写'}"
    return {'type': 'modal', 'title': plain('体验答案已收到'), 'close': plain('完成'),
            'blocks': [{'type': 'section', 'text': plain(text)}]}


class DemoForms:
    def __init__(self, web, cfg, path=DEFAULT_DB):
        self.web, self.cfg, self.path = web, cfg, Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.db() as db:
            db.executescript('''
                create table if not exists demos(
                    id text primary key, team text not null, channel text not null,
                    owner text not null, source_event text not null unique,
                    reply_thread text not null, status text not null,
                    slack_ts text, created real not null, answers text, submitted real,
                    opened real, open_error text);
                create table if not exists envelopes(
                    id text primary key, demo_id text not null, created real not null);
            ''')
            if 'questionnaire' not in {r[1] for r in db.execute('pragma table_info(demos)')}:
                db.execute('alter table demos add column questionnaire text')

    @contextmanager
    def db(self):
        db = sqlite3.connect(self.path, timeout=.5)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    def enqueue(self, channel, source_event, reply_thread=''):
        demo_id = str(uuid.uuid4())
        with self.db() as db:
            db.execute('insert or ignore into demos(id,team,channel,owner,source_event,reply_thread,status,created,questionnaire) values(?,?,?,?,?,?,?,?,?)',
                       (demo_id, self.cfg['team_id'], channel, self.cfg['owner_user_id'],
                        source_event, reply_thread, 'pending', time.time(), json.dumps(form(demo_id), ensure_ascii=False)))
            return dict(db.execute('select * from demos where source_event=?', (source_event,)).fetchone())

    def publish_pending(self, task_db, delivery_web=None):
        """Called only by the ready receiver, after the requesting task has replied."""
        with self.db() as db:
            rows = db.execute("select * from demos where status='pending' and team=? and owner=?",
                              (self.cfg['team_id'], self.cfg['owner_user_id'])).fetchall()
        for row in rows:
            # Read-only inspection; never instantiate the production Ledger here.
            from azimuthd.surfaces.slack.transport.state import connect
            with closing(connect(task_db)) as tasks:
                source = tasks.execute('select status,channel,sender,reply_thread from tasks where event_id=?',
                                       (row['source_event'],)).fetchone()
            if source is None or tuple(source) != ('completed', row['channel'], row['owner'], row['reply_thread']):
                continue
            with self.db() as db:
                changed = db.execute("update demos set status='publishing' where id=? and status='pending'", (row['id'],)).rowcount
            if not changed:
                continue
            blocks = [
                {'type': 'header', 'text': plain('交互表单体验')},
                {'type': 'section', 'text': plain('点击下面的按钮，试试单选、多选和自由输入。提交后会在弹窗里显示收到的答案。')},
                {'type': 'actions', 'block_id': 'demo_entry', 'elements': [
                    {'type': 'button', 'action_id': ACTION, 'text': plain('打开体验表单'),
                     'style': 'primary', 'value': row['id']}]}]
            kwargs = {'channel': row['channel'], 'text': '交互表单体验：点击「打开体验表单」，试试单选、多选和自由输入。',
                      'blocks': blocks, 'client_msg_id': row['id'], 'unfurl_links': False, 'unfurl_media': False}
            if row['reply_thread']:
                kwargs['thread_ts'] = row['reply_thread']
            try:
                result = (delivery_web or self.web).chat_postMessage(**kwargs)
                if not result.get('ok') or result.get('channel') != row['channel'] or not result.get('ts'):
                    raise RuntimeError('unconfirmed delivery')
                with self.db() as db:
                    db.execute("update demos set status='published',slack_ts=? where id=?", (result['ts'], row['id']))
            except Exception as exc:
                status = 'failed' if isinstance(exc, SlackApiError) else 'unknown'
                with self.db() as db:
                    db.execute('update demos set status=?,open_error=? where id=?', (status, type(exc).__name__, row['id']))
                log.warning('Demo publication %s: %s', status, type(exc).__name__)

    def _authorized(self, body, demo_id, *, button=False):
        actor = body.get('user', {}).get('id')
        if body.get('team', {}).get('id') != self.cfg['team_id'] or not actor:
            return None
        with self.db() as db:
            row = db.execute('select * from demos where id=? and team=? and owner=?',
                             (demo_id, self.cfg['team_id'], actor)).fetchone()
        if row is None or row['status'] not in ('published', 'submitted'):
            return None
        if button and (body.get('channel', {}).get('id') != row['channel'] or body.get('message', {}).get('ts') != row['slack_ts']):
            return None
        return row

    def handle(self, client, request):
        """Runs on the Socket Mode worker; ACKs buttons before the modal API call."""
        acked = False

        def ack(payload=None):
            nonlocal acked
            client.send_socket_mode_response(SocketModeResponse(envelope_id=request.envelope_id, payload=payload))
            acked = True

        try:
            body = request.payload or {}
            if body.get('type') == 'block_actions':
                actions = body.get('actions') or []
                if len(actions) != 1 or actions[0].get('action_id') != ACTION:
                    ack(); return
                row = self._authorized(body, actions[0].get('value'), button=True)
                if row is None or not body.get('trigger_id'):
                    ack(); return
                with self.db() as db:
                    fresh = db.execute('insert or ignore into envelopes values(?,?,?)',
                                       (request.envelope_id, row['id'], time.time())).rowcount
                ack()
                if not fresh:
                    return
                view = (receipt(json.loads(row['answers'])) if row['answers'] else
                        json.loads(row['questionnaire']) if row['questionnaire'] else form(row['id']))
                try:
                    result = self.web.views_open(trigger_id=body['trigger_id'], view=view)
                    if not result.get('ok'):
                        raise RuntimeError('modal not confirmed')
                    with self.db() as db:
                        db.execute('update demos set opened=?,open_error=null where id=?', (time.time(), row['id']))
                except Exception as exc:
                    # A trigger cannot be blindly retried; a fresh click gets a fresh trigger.
                    with self.db() as db:
                        db.execute('update demos set open_error=? where id=?', (type(exc).__name__, row['id']))
                    log.warning('Demo modal open failed: %s', type(exc).__name__)
                return
            view = body.get('view') or {}
            if body.get('type') != 'view_submission' or view.get('callback_id') != CALLBACK:
                ack(); return
            row = self._authorized(body, view.get('private_metadata'))
            if row is None:
                ack({'response_action': 'errors', 'errors': {'style': '这份体验表单不属于当前用户，或已不可用。'}}); return
            values = (view.get('state') or {}).get('values') or {}
            style = (values.get('style', {}).get('answer', {}).get('selected_option') or {}).get('value')
            features = [item.get('value') for item in (values.get('features', {}).get('answer', {}).get('selected_options') or [])]
            note = values.get('note', {}).get('answer', {}).get('value') or ''
            errors = {}
            if style not in STYLES:
                errors['style'] = '请选择一种回答方式。'
            if any(value not in FEATURES for value in features):
                errors['features'] = '请从列出的选项中选择。'
            if not isinstance(note, str) or len(note) > 1000:
                errors['note'] = '请填写不超过 1000 字的备注。'
            if errors:
                ack({'response_action': 'errors', 'errors': errors}); return
            answers = {'style': style, 'features': list(dict.fromkeys(features)), 'note': note}
            with self.db() as db:
                db.execute("update demos set status='submitted',answers=?,submitted=? where id=? and status='published'",
                           (json.dumps(answers, ensure_ascii=False), time.time(), row['id']))
                saved = json.loads(db.execute('select answers from demos where id=?', (row['id'],)).fetchone()[0])
            ack({'response_action': 'update', 'view': receipt(saved)})
        except Exception as exc:
            log.warning('Demo interaction failed: %s', type(exc).__name__)
            if not acked:
                if (request.payload or {}).get('type') == 'view_submission':
                    ack({'response_action': 'errors', 'errors': {'style': '暂时未能保存，请稍后再次提交。'}})
                else:
                    ack()
