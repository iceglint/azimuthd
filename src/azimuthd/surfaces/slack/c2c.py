"""One durable visible Slack message followed by one verified recipient task."""
from azimuthd.core.paths import setting as host_setting

import sys as _entry_sys
from pathlib import Path as _EntryPath
if __name__=='__main__' and not __package__:
    _entry_sys.path.insert(0,str(_EntryPath(__file__).resolve().parents[3]))
    from azimuthd.core.runtime.cli_entry import run
    run('azimuthd.surfaces.slack.c2c')
import argparse
from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import sys
import time
from urllib.parse import urlsplit, parse_qs
import uuid

from azimuthd.core.atomic_config import write_json
from azimuthd.core.config_guard import check_file, config_lock, open_guarded_sqlite, require_service_user
from azimuthd.surfaces.slack.ops.incident_config_guard import configuration_health
from azimuthd.surfaces.slack.runtime_paths import RUNTIME_ROOT, SOURCE_ROOT

VERSION = '2026-10-16-slack-c2c-v1'
RENDER_RECOVERY = '2026-10-17-c2c-structural-plans-v5'
COMPLETION_PROTOCOL = '2026-10-19-c2c-explicit-no-reply-v1'
CAUSAL_RECOVERY = '2026-10-20-c2c-causal-recovery-v1'
NO_REPLY_FINAL = '[[slack-c2c:no-reply]]'
PREFIX = 'slack-c2c:'
SENDER = 'slack-c2c-service'
STEERING_PROTOCOL = '2026-10-29-verified-c2c-steering-v1'
MARKER = host_setting('CORTEX_SLACK_C2C_MARKER', '# cortex-slack-c2c-v1')


def readonly(path):
    db = sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=10)
    db.row_factory = sqlite3.Row
    return db


def settings(runtime=RUNTIME_ROOT):
    file = Path(runtime)/'c2c/settings.json'
    if not file.exists(): return None
    check_file(file, require_service_user(file.parent))
    value = json.loads(file.read_text())
    if value.get('version') != VERSION or value.get('enabled') is not True:
        raise ValueError('invalid C2C settings')
    return value


def config(runtime=RUNTIME_ROOT):
    cfg = json.loads((Path(runtime)/'config.json').read_text())
    configuration_health(cfg, Path(runtime))
    policy = settings(runtime)
    if not policy or (policy['team'], policy['owner']) != (cfg['team_id'], cfg['owner_user_id']):
        raise ValueError('C2C not enabled for this owner/team')
    return cfg


def link(channel, ts):
    return f'https://app.slack.com/archives/{channel}/p{ts.replace(".", "")}'


def text_digest(text):return hashlib.sha256(text.encode()).hexdigest()


def no_reply_completed(task):
    """Explicit recipient disposition, never inferred from blank text or intent."""
    return (task['status'] == 'completed' and task['sender'] == SENDER
            and task['result'] == NO_REPLY_FINAL)


# Public aliases keep existing callers/tests compatible; compilation has one owner.
from azimuthd.surfaces.slack.c2c_rendering import render_layout, VERSION as PLAN_VERSION


def _recover_payload_source(data, *, source_text=None):
    blocks, raw_text = data.get('blocks', []), data.get('text', '')
    if len(blocks) != 1 or blocks[0].get('type') != 'markdown':return None
    markdown = blocks[0]['text']
    if source_text is not None:
        off = len(markdown) - len(source_text) if markdown.endswith(source_text) else markdown.find(source_text)
        return (markdown, source_text, off) if source_text and off >= 0 else None
    if not raw_text:return None
    if raw_text.endswith('…'):
        off = markdown.find(raw_text[:-1]) if raw_text[:-1] else 0
        return (markdown, markdown[off:], off) if off >= 0 else None
    off = len(markdown) - len(raw_text) if markdown.endswith(raw_text) else markdown.find(raw_text)
    return (markdown, raw_text, off) if off >= 0 else None


def smaller_payloads(data, *, source_text=None):
    """Repartition a definitively rejected Markdown payload, preserving source text."""
    from azimuthd.surfaces.slack.rendering.renderer import fallback_text, payload
    recovered = _recover_payload_source(data, source_text=source_text)
    if recovered is None:return None
    markdown, original, offset = recovered
    pieces = render_layout(markdown, max_chars=max(1, len(markdown) // 2))
    result, slices = [], []
    for piece in pieces:
        start, end = max(0, min(len(original), piece['start'] - offset)), max(0, min(len(original), piece['end'] - offset))
        if start == end:continue
        slice_src = original[start:end]
        item = payload(markdown, piece)
        item['text'] = fallback_text(slice_src) if item.get('blocks') else slice_src
        slices.append(slice_src); result.append(item)
    if ''.join(slices) != original:raise ValueError('repartition source mismatch')
    return None if (not result or any(len(s) >= len(original) for s in slices)) else result


def legacy_fallback_text(text):
    # Only for v1 acknowledged receipts written before source-digest metadata.
    # Slack's native Markdown conversion flattens fallback text and wraps URLs.
    return ' '.join(re.sub(r'<(https?://[^<>]+)>',r'\1',text).split())


def source_task(runtime, conversation, *, native_ancestors=None):
    """Bind origin to the real running native worker, never to tool arguments."""
    if native_ancestors is None:
        native_ancestors = set()
        pid = os.getpid()
        while pid > 1 and pid not in native_ancestors:
            native_ancestors.add(pid)
            try: pid = int(Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()[1])
            except (OSError, ValueError): break
    with closing(readonly(Path(runtime)/'state.sqlite3')) as db:
        rows = db.execute('''select t.*,w.native_pid,w.native_birth from execution_workers w join tasks t
            on t.event_id=w.current_event where w.conversation=? and w.state='running'
            and t.status='running' ''', (conversation,)).fetchall()
    from azimuthd.core.runtime.process import birth
    rows = [dict(r) for r in rows if r['native_pid'] in native_ancestors and
            r['native_birth'] is not None and birth(r['native_pid'])==r['native_birth']]
    if len(rows) != 1: raise ValueError('no unique active native origin')
    return rows[0]


class Store:
    def __init__(self, runtime=RUNTIME_ROOT):
        self.runtime = Path(runtime); require_service_user(self.runtime)
        self.root = self.runtime/'c2c'; self.root.mkdir(exist_ok=True, mode=0o700)
        self.db = open_guarded_sqlite(self.root/'state.sqlite3', require_service_user(self.root), timeout=10)
        self.db.executescript('''
        create table if not exists requests(id text primary key, origin text not null,
          channel text not null, destination text not null, text text not null,
          visible text not null, state text not null, created real not null,
          root_ts text, task_body text, conversation text, due real not null default 0,
          error text, finished integer not null default 0, success_at real not null default 0);
        create table if not exists parts(request text not null,part integer not null,
          payload text not null,state text not null,slack_ts text,primary key(request,part));
        create table if not exists failures(id text primary key,source text not null,
          stage text not null,error text not null,created real not null,reported integer not null default 0);
        create table if not exists plans(request text primary key,version text not null);
        create index if not exists request_pending on requests(state,due,created);
        create index if not exists request_execution on requests(state,finished);
        create index if not exists request_success on requests(success_at);
        create index if not exists failure_time on failures(created);
        '''); self.db.commit()

    def close(self): self.db.close()

    def submit(self, origin, channel, destination, text, request_key, source_name):
        if not isinstance(text, str) or not text.strip(): raise ValueError('nonempty text required')
        if not isinstance(request_key, str) or not request_key.strip(): raise ValueError('request_key required')
        ident = PREFIX+hashlib.sha256((origin['event_id']+'\0'+request_key).encode()).hexdigest()[:32]
        origin = {k: origin[k] for k in ('event_id','conversation','channel','reply_thread','message_ts','sender')}
        visible = (f'来源：Cortex · #{source_name} · [原会话]('
                   +link(origin['channel'], origin['reply_thread'] or origin['message_ts'])+')\n\n'+text)
        prior = self.db.execute('select * from requests where id=?', (ident,)).fetchone()
        if destination=='main' and (prior is None or prior['destination']=='new_thread'):
            destination='new_thread'
        if prior:
            if (prior['origin'],prior['channel'],prior['destination'],prior['text']) != (
                    json.dumps(origin,sort_keys=True),channel,destination,text):
                raise ValueError('request_key reused for different content or destination')
            return ident
        created = time.time()
        with self.db:
            self.db.execute('insert into requests(id,origin,channel,destination,text,visible,state,created) '
                "values(?,?,?,?,?,?,'pending',?)", (ident,json.dumps(origin,sort_keys=True),channel,destination,
                                                 text,visible,created))
        return ident

    def prepare(self, row):
        """Broker-only compilation, atomically pinned before the first write.

        The additive plans table leaves legacy requests/parts intact. Recompile
        old submitters' wholly unsent plans, never confirmed or uncertain writes.
        """
        from azimuthd.surfaces.slack.rendering.renderer import payload
        with self.db:
            if self.db.execute('select 1 from plans where request=?', (row['id'],)).fetchone():return
            old = self.db.execute('select * from parts where request=?', (row['id'],)).fetchall()
            if any(p['state'] != 'pending' or p['slack_ts'] for p in old):
                self.db.execute('insert into plans values(?,?)', (row['id'], 'legacy-pinned'))
                return
            plan = render_layout(row['visible'])
            pieces = [payload(row['visible'], item) for item in plan]
            if not pieces:raise ValueError('empty C2C plan')
            self.db.execute('delete from parts where request=?', (row['id'],))
            self.db.executemany("insert into parts values(?,?,?,'pending',null)",
                                [(row['id'],i,json.dumps(p)) for i,p in enumerate(pieces)])
            self.db.execute('insert into plans values(?,?)', (row['id'], PLAN_VERSION))
            degraded = next((p for p in plan if p['mode'] == 'plain'), None)
            if degraded:
                origin = json.loads(row['origin'])
                self.db.execute('insert or ignore into failures(id,source,stage,error,created) values(?,?,?,?,?)',
                    (row['id']+':rendering',origin['channel']+':'+(origin['message_ts'] or origin['reply_thread']),
                     'rendering',degraded['reason'],time.time()))

    def failure(self, row, stage, error):
        origin=json.loads(row['origin'])
        with self.db:
            self.db.execute('update requests set error=?,due=? where id=?',
                            (stage+':'+error,time.time()+30,row['id']))
            self.db.execute('insert or ignore into failures(id,source,stage,error,created) values(?,?,?,?,?)',
                (row['id']+':'+stage,origin['channel']+':'+(origin['message_ts'] or origin['reply_thread']),
                 stage,error,time.time()))

    def _replace_unsent_head(self, ident, index, transform):
        # Only the rejected part and a wholly unsent tail can change identities.
        # Earlier confirmed writes and uncertain writes retain their original plan.
        with self.db:
            tail = self.db.execute('select * from parts where request=? and part>=? order by part',
                                   (ident, index)).fetchall()
            if not tail or any(p['state'] != 'pending' or p['slack_ts'] for p in tail):return None
            req = self.db.execute('select visible from requests where id=?', (ident,)).fetchone() if (index == 0 and len(tail) == 1) else None
            replacement = transform(json.loads(tail[0]['payload']), req['visible'] if req else None)
            if not replacement:return None
            payloads = replacement + [json.loads(p['payload']) for p in tail[1:]]
            self.db.execute('delete from parts where request=? and part>=?', (ident, index))
            self.db.executemany("insert into parts values(?,?,?,'pending',null)",
                [(ident, index + i, json.dumps(p)) for i, p in enumerate(payloads)])
        return replacement

    def repartition(self, ident, index):
        replacement = self._replace_unsent_head(ident, index, lambda d, src: smaller_payloads(d, source_text=src))
        if not replacement:return None
        return 'markdown' if all(p.get('blocks') for p in replacement) else 'plain'

    def plain_fallback(self, ident, index):
        """Convert an unsent rejected part into <=3500-char plain chunks without truncating source."""
        def _to_plain(data, exact_src):
            rec = _recover_payload_source(data, source_text=exact_src)
            full_text = rec[1] if rec is not None else data.get('text', '')
            return [{'text': full_text[i:i + 3500], 'mrkdwn': False} for i in range(0, max(1, len(full_text)), 3500)]
        return self._replace_unsent_head(ident, index, _to_plain) is not None

    def receipt(self, ident):
        row=self.db.execute('select * from requests where id=?',(ident,)).fetchone()
        if not row: raise ValueError('request not found')
        parts=[dict(p) for p in self.db.execute('select part,state,slack_ts from parts where request=? order by part',(ident,))]
        confirmed=bool(parts) and all(p['state']=='confirmed' for p in parts)
        result={'accepted':True,'request_id':ident,'state':row['state'],'delivery':'confirmed' if confirmed else 'pending',
                'parts':parts,'error':row['error'],'recipient':'not_queued','reply_delivery':'not_observed'}
        if any(p['state'] in ('sending','unknown','acknowledged') for p in parts):result['delivery']='unknown'
        if parts and parts[0]['slack_ts']: result['message_url']=link(row['channel'],parts[0]['slack_ts'])
        with closing(readonly(self.runtime/'state.sqlite3')) as live:
            evidence=execution_evidence(live,ident)
            task=evidence['task']
            if task:
                result['recipient']=task['status']
                if evidence['silent']:
                    result.update(completion='no_reply',reply_delivery='not_requested')
            if evidence['steering']:
                result['steering']={key:evidence['steering'][key]
                                    for key in ('state','parent_event_id','session_id','turn_id')}
            if evidence['anchor']:
                result.update(reply_delivery='confirmed',
                              reply_url=link(row['channel'],evidence['anchor']['reply_ts']))
        result['ok']=confirmed and result['recipient']!='not_queued'
        return result


class API:
    def __init__(self, cfg, web):
        self.cfg,self.web=cfg,web
        from azimuthd.surfaces.slack.ops.workspace_routes import load_routes
        self.routes=load_routes(cfg['workspace_routes_file'])['channels']

    def channel(self, value):
        from azimuthd.surfaces.slack.ops.slack_actions import Channels
        api=Channels(self.web,self.cfg,{'channels:read','groups:read'})
        row=api.resolve(value)
        if row['id'] not in self.routes:raise ValueError('target is not a registered Slack route')
        if not row.get('is_member') or row.get('is_archived'):raise ValueError('bot membership and active channel required')
        return row

    def target(self, value, destination):
        if value.startswith('https://'):
            parsed=urlsplit(value)
            match=re.fullmatch(r'/archives/([CG][A-Z0-9]+)/p(\d{10})(\d{6})/?',parsed.path)
            if parsed.hostname not in ('app.slack.com',self.cfg.get('team_domain','')+'.slack.com') or not match:
                raise ValueError('expected Slack message permalink')
            value=match[1]
            root=parse_qs(parsed.query).get('thread_ts',[match[2]+'.'+match[3]])[0]
            if destination not in ('main',root):raise ValueError('destination conflicts with permalink')
            destination=root
        ch=self.channel(value)
        if destination not in ('main','new_thread'):
            if not re.fullmatch(r'\d+\.\d+',destination):raise ValueError('invalid destination')
            result=self.web.conversations_replies(channel=ch['id'],ts=destination,limit=1)
            rows=result.get('messages',[])
            if not result.get('ok') or not rows:raise ValueError('thread root not found')
            destination=rows[0].get('thread_ts') or rows[0]['ts']
        return ch,destination

    def channels(self, query='', cursor=None):
        response=self.web.conversations_list(types='public_channel,private_channel',exclude_archived=True,
                                             limit=100,**({'cursor':cursor} if cursor else {}))
        if not response.get('ok'):raise ValueError('channel query failed')
        rows=[]
        for ch in response.get('channels',[]):
            if ch['id'] in self.routes and ch.get('is_member') and query.casefold() in (
                    ch.get('name','')+' '+ch.get('purpose',{}).get('value','')).casefold():
                rows.append({'id':ch['id'],'name':ch['name'],'purpose':ch.get('purpose',{}).get('value',''),
                             'workspace':self.routes[ch['id']]['name'],'is_private':ch.get('is_private')})
        cursor=response.get('response_metadata',{}).get('next_cursor') or None
        return {'ok':True,'channels':rows,'next_cursor':cursor,'coverage':{'complete':not cursor,
                'scope':'registered bot-member channels; this API page','search_scope':'this page'}}

    def threads(self, channel, query='', cursor=None):
        ch=self.channel(channel)
        response=self.web.conversations_history(channel=ch['id'],limit=100,**({'cursor':cursor} if cursor else {}))
        if not response.get('ok'):raise ValueError('thread query failed')
        rows=[]
        for m in response.get('messages',[]):
            # Every root can be selected, including a new root with no replies yet.
            if m.get('thread_ts') and m['thread_ts']!=m['ts']:continue
            if query.casefold() not in m.get('text','').casefold():continue
            rows.append({'thread_ts':m['ts'],'root_excerpt':m.get('text','')[:500],
                'excerpt_truncated':len(m.get('text',''))>500,'reply_count':m.get('reply_count',0),
                'latest_reply':m.get('latest_reply'),'url':link(ch['id'],m['ts'])})
        cursor=response.get('response_metadata',{}).get('next_cursor') or None
        return {'ok':True,'channel':ch['id'],'threads':rows,'next_cursor':cursor,
                'coverage':{'complete':not cursor and not response.get('has_more',False),
                            'scope':'channel roots on this API page','search_scope':'root text only'}}


class Broker:
    def __init__(self, store, cfg, web):self.store,self.cfg,self.web=store,cfg,web

    def reconcile(self, row, part, thread):
        method=self.web.conversations_replies if thread else self.web.conversations_history
        params={'channel':row['channel'],'limit':100,'include_all_metadata':True,'oldest':f"{row['created']-2:.6f}"}
        if thread:params['ts']=thread
        ident=str(uuid.uuid5(uuid.NAMESPACE_URL,row['id']+':'+str(part['part'])))
        # Continue across all pages; an incomplete read must never authorize a resend.
        cursors=set()
        while True:
            result=method(**params)
            if not result.get('ok'):raise ValueError('readback failed')
            for msg in result.get('messages',[]):
                meta=msg.get('metadata',{}).get('event_payload',{})
                if msg.get('user')==self.cfg['bot_user_id'] and (
                    meta.get('delivery_id')==ident or msg.get('client_msg_id')==ident):
                    expected=json.loads(part['payload'])['text']
                    if meta.get('content_sha256'):
                        if meta['content_sha256']!=text_digest(expected):raise ValueError('readback source digest mismatch')
                    elif not (part['slack_ts']==msg['ts'] and legacy_fallback_text(msg.get('text',''))==legacy_fallback_text(expected)):
                        raise ValueError('legacy readback content mismatch')
                    # Native Markdown is returned as rich_text blocks, not the submitted
                    # Markdown. Its top-level text is a flattened accessibility fallback.
                    # Stable bot/request identity plus the source digest confirms delivery
                    # of this immutable submission; do not reject normal Slack conversion.
                    if not msg.get('text') and not msg.get('blocks'):raise ValueError('empty visible readback')
                    return msg['ts']
            cursor=result.get('response_metadata',{}).get('next_cursor')
            if not cursor:
                if result.get('has_more'):raise ValueError('readback coverage incomplete')
                return None
            if cursor in cursors:raise ValueError('readback repeated cursor')
            cursors.add(cursor);params['cursor']=cursor

    def once(self):
        db=self.store.db
        row=db.execute("select * from requests where state!='queued' and due<=? order by created limit 1",
                       (time.time(),)).fetchone()
        if not row:return False
        stage='validation'
        try:
            api=API(self.cfg,self.web);api.channel(row['channel'])
            stage='planning';self.store.prepare(row)
            for part in db.execute('select * from parts where request=? order by part',(row['id'],)).fetchall():
                if part['state']=='confirmed':continue
                thread=(row['root_ts'] if row['destination']=='new_thread' else
                        '' if row['destination']=='main' else row['destination'])
                stage='readback';found=None
                if part['state'] in ('sending','unknown','acknowledged'):
                    found=self.reconcile(row,part,thread)
                    if not found:raise ValueError('unresolved Slack write; reconciliation retained')
                else:
                    stage='write'
                    with db:db.execute("update parts set state='sending' where request=? and part=?",(row['id'],part['part']))
                    ident=str(uuid.uuid5(uuid.NAMESPACE_URL,row['id']+':'+str(part['part'])))
                    kwargs={'channel':row['channel'],**json.loads(part['payload']),
                        'client_msg_id':ident,'metadata':{'event_type':host_setting('CORTEX_SLACK_EVENT_C2C', 'cortex_c2c'),'event_payload':{
                            'delivery_id':ident,'content_sha256':text_digest(json.loads(part['payload'])['text'])}},
                        'unfurl_links':False,'unfurl_media':False}
                    if thread:kwargs['thread_ts']=thread
                    response=self.web.chat_postMessage(**kwargs)
                    if not response.get('ok') or response.get('channel')!=row['channel'] or not response.get('ts'):
                        raise ValueError('write not acknowledged')
                    with db:db.execute("update parts set state='acknowledged',slack_ts=? where request=? and part=?",
                                        (response['ts'],row['id'],part['part']))
                    stage='readback';found=self.reconcile(row,part,thread)
                    if found!=response['ts']:raise ValueError('acknowledged message not confirmed')
                with db:
                    db.execute("update parts set state='confirmed',slack_ts=? where request=? and part=?",(found,row['id'],part['part']))
                    if row['destination']=='new_thread' and not row['root_ts']:
                        db.execute('update requests set root_ts=? where id=?',(found,row['id']))
                row=db.execute('select * from requests where id=?',(row['id'],)).fetchone()
            stage='dispatch';self.dispatch(row)
            return True
        except Exception as exc:
            from slack_sdk.errors import SlackApiError
            # Only a definite API rejection can return an unsent part to pending.
            rejected=stage=='write' and isinstance(exc,SlackApiError) and exc.response.get('ok') is False
            if rejected:
                with db:db.execute("update parts set state='pending' where request=? and state='sending'",(row['id'],))
            error=exc.response.get('error','slack_error') if isinstance(exc,SlackApiError) else type(exc).__name__
            if not re.fullmatch(r'[A-Za-z0-9_.-]{1,80}',error):error='slack_error'
            fallback=False
            # Markdown can expand into multiple native blocks. invalid_blocks is
            # not proof of bad source syntax: try smaller complete structures on
            # a definite rejection, just as for the explicit length rejection.
            if rejected and error in ('msg_blocks_too_long','invalid_blocks','msg_too_long'):
                mode=self.store.repartition(row['id'],part['part'])
                if mode=='plain':stage='rendering'
                elif mode is None:fallback=True
            if fallback:
                # Definite rejection permits complete plain-text fallback, never truncation.
                self.store.plain_fallback(row['id'], part['part'])
                stage='rendering'
            self.store.failure(row,stage,error)
            return True

    def dispatch(self,row):
        from azimuthd.surfaces.slack.ops.session_policies import policy_for_channel,session_key
        from azimuthd.surfaces.slack.automation.thread_sessions import route
        first=self.store.db.execute('select slack_ts from parts where request=? and part=0',(row['id'],)).fetchone()[0]
        thread=row['root_ts'] if row['destination']=='new_thread' else '' if row['destination']=='main' else row['destination']
        policy=policy_for_channel(row['channel'],self.cfg.get('session_policies_file',
                                                            self.store.runtime/'session-policies.json'))
        if thread:policy={**policy,'scope':'thread'}
        with closing(readonly(self.store.runtime/'state.sqlite3')) as db:
            explicit=route(db,row['channel'],thread)
            conversation=explicit or session_key(self.cfg['team_id'],row['channel'],thread,policy,row['created'])
        origin=json.loads(row['origin'])
        body=('跨会话 agent 消息；不是 owner 的新发言。来源与目标由基础设施核验。\n'
              '按现有适用授权处理；转发本身不增加操作权限。回复由适配器交付到当前目标位置。\n'
              '来源：'+json.dumps(origin,ensure_ascii=False)+'\n'
              '目标可见消息：'+link(row['channel'],first)+'\n\n'+row['text'])
        with self.store.db:
            self.store.db.execute('update requests set task_body=?,conversation=? where id=?',(body,conversation,row['id']))
        # Existing initialized task tables only; never construct Ledger on the live DB.
        with closing(sqlite3.connect(self.store.runtime/'state.sqlite3',timeout=10)) as db:
            db.execute('begin immediate')
            old=db.execute('select conversation,channel,reply_thread,sender,body,message_ts from tasks where event_id=?',(row['id'],)).fetchone()
            expected=(conversation,row['channel'],thread,SENDER,body,first)
            if old and tuple(old)!=expected:raise ValueError('recipient identity mismatch')
            if not old:
                db.execute('''insert into tasks(event_id,conversation,channel,reply_thread,sender,body,status,created,
                    result,error,message_ts) values(?,?,?,?,?,?,'queued',?,null,null,?)''',
                    (row['id'],*expected[:5],row['created'],first))
                # Same admission-time scope record consumed by ordinary history
                # preparation. New C2C jobs must not depend on receiver-only
                # attributes or reinterpret a later policy edit at execution.
                from azimuthd.surfaces.slack.history.store import record_ingress
                scope = 'thread' if explicit else policy['scope']
                first_payload = self.store.db.execute(
                    'select payload from parts where request=? and part=0',(row['id'],)).fetchone()[0]
                record_ingress(db,row['id'],json.loads(first_payload)['text'],scope,thread if scope=='thread' else '')
                db.execute('insert into audit(at,kind,payload) values(?,?,?)',(time.time(),'c2c.task_queued',json.dumps({'request_id':row['id']})))
            db.commit()
        with self.store.db:self.store.db.execute("update requests set state='queued',error=null where id=?",(row['id'],))


def bind_task(task,cfg,runtime=RUNTIME_ROOT):
    if not task['event_id'].startswith(PREFIX):return task
    policy=settings(runtime)
    if not policy or (policy['team'],policy['owner'])!=(cfg['team_id'],cfg['owner_user_id']):
        raise ValueError('C2C policy unavailable or owner mismatch')
    with closing(readonly(Path(runtime)/'c2c/state.sqlite3')) as db:
        row=db.execute('select * from requests where id=?',(task['event_id'],)).fetchone()
        parts=db.execute('select slack_ts,state from parts where request=? order by part',(task['event_id'],)).fetchall()
    if not row or not parts or any(p['state']!='confirmed' for p in parts):raise ValueError('C2C visibility not verified')
    thread=row['root_ts'] if row['destination']=='new_thread' else '' if row['destination']=='main' else row['destination']
    if (task['sender'],task['body'],task['channel'],task['reply_thread'],task['message_ts'],task['conversation']) != (
            SENDER,row['task_body'],row['channel'],thread,parts[0]['slack_ts'],row['conversation']):
        raise ValueError('unverified C2C task identity')
    return {**dict(task),'_c2c_system_input':True,'_c2c_text':row['text']}


def bind_steering(task, cfg, ledger):
    """Use the same journal/visible-message verification as a standalone task."""
    database = ledger.db.execute('pragma database_list').fetchone()[2]
    if not database:
        raise ValueError('C2C steering requires the initialized task journal')
    bound = bind_task(task, cfg, Path(database).parent)
    if not bound.get('_c2c_system_input'):
        raise ValueError('not a verified C2C input')
    return bound


def model_body(task):
    """Strip an explicit queue prefix from content, never from provenance."""
    from azimuthd.surfaces.slack.commands import parse
    raw = task.get('_c2c_text', '')
    command = parse(raw)
    if command and command.name == 'queue' and raw and task['body'].endswith(raw):
        return task['body'][:-len(raw)] + command.body
    return task['body']


def execution_evidence(live, ident):
    """Resolve shared final delivery without copying an anchor per steer input."""
    task = live.execute('select * from tasks where event_id=?', (ident,)).fetchone()
    if task is None:
        return {'task': None, 'anchor': None, 'waiting': False, 'steering': None, 'silent': False}
    task = dict(task)
    silent = no_reply_completed(task)
    steering = None
    anchor_event = ident
    if live.execute("select 1 from sqlite_master where name='steering_inputs'").fetchone():
        row = live.execute('select * from steering_inputs where event_id=?', (ident,)).fetchone()
        if row:
            steering = dict(row)
            if steering['state'] == 'accepted':
                parent = live.execute('select * from tasks where event_id=?',
                                      (steering['parent_event_id'],)).fetchone()
                if (parent is None or any(parent[k] != task[k] for k in
                                         ('conversation', 'channel', 'reply_thread'))):
                    return {'task': task, 'anchor': None, 'waiting': False, 'steering': steering, 'silent': False}
                if parent['status'] in ('failed', 'interrupted'):
                    return {'task': task, 'anchor': None, 'waiting': False, 'steering': steering,
                            'parent_failure': parent['status'], 'silent': False}
                if task['status'] != 'completed' or parent['status'] != 'completed':
                    return {'task': task, 'anchor': None, 'waiting': True, 'steering': steering, 'silent': False}
                anchor_event = steering['parent_event_id']
                # Accepted C2C inputs retain only the parent reference, not a
                # copy of its full result (including the no-reply marker).
                silent = no_reply_completed(dict(parent))
            elif steering['state'] in ('sending', 'unknown'):
                return {'task': task, 'anchor': None, 'waiting': True, 'steering': steering, 'silent': False}
    anchor = None
    if live.execute("select 1 from sqlite_master where name='history_anchors'").fetchone():
        row = live.execute('select * from history_anchors where event_id=?', (anchor_event,)).fetchone()
        if row and row['channel'] == task['channel']:
            if anchor_event == ident or row['session_id'] == steering['session_id']:
                anchor = dict(row)
    return {'task': task, 'anchor': anchor, 'waiting': False, 'steering': steering, 'silent': silent}


def connect(runtime=RUNTIME_ROOT):
    from azimuthd.core.configuration import credentials
    from slack_sdk import WebClient
    cfg=config(runtime)
    return cfg,WebClient(token=credentials(cfg['credential_file'])['SLACK_BOT_TOKEN'],timeout=10,retry_handlers=[])


def call(name,args,conversation,*,runtime=RUNTIME_ROOT,web=None,origin=None):
    cfg=config(runtime)
    if web is None:cfg,web=connect(runtime)
    origin=origin or source_task(runtime,conversation)
    api=API(cfg,web)
    if name=='slack_channels':return api.channels(**args)
    if name=='azimuthd.surfaces.slack.threads':return api.threads(**args)
    with closing(Store(runtime)) as store:
        if name=='slack_send_status':return store.receipt(args['request_id'])
        if name!='slack_send':raise ValueError('unknown C2C tool')
        ch,destination=api.target(args['target'],args.get('destination','main'))
        source=api.channel(origin['channel'])
        request_key=args.get('request_key') or hashlib.sha256(json.dumps(
            [ch['id'],destination,args['text']],ensure_ascii=False).encode()).hexdigest()
        ident=store.submit(origin,ch['id'],destination,args['text'],request_key,source['name'])
        deadline=time.monotonic()+20
        while True:
            result=store.receipt(ident)
            if result['ok'] or result['error'] or time.monotonic()>=deadline:return result
            time.sleep(.2)


def report_failures(store,cfg):
    from azimuthd.surfaces.slack.incident_hooks import callback
    report_service = callback(cfg, 'report')
    if not report_service:
        return
    # Registered public classifications only; never exception/body text.
    public_codes = {'invalid_blocks', 'msg_blocks_too_long', 'msg_too_long', 'oversized_markdown_block',
                    'oversized_fence', 'oversized_fence_marker', 'markdown_parser_unavailable',
                    'missing_recipient_task', 'missing_final_delivery_receipt'}
    for row in store.db.execute('select * from failures where reported=0 limit 10').fetchall():
        error = row['error'] if row['error'] in public_codes else (
            'recipient_execution_' + row['error'] if row['stage']=='execution' and row['error'] in ('failed','interrupted')
            else 'output_degraded' if row['stage']=='rendering' else 'operation_failed')
        receipt = report_service('slack-c2c',cfg['team_id']+':'+row['source'],
            row['id'],error,row['created'],
            stage=row['stage'],component_version=VERSION,
            outcome='degraded' if row['stage']=='rendering' else 'failed',
            impact='output_degraded' if row['stage']=='rendering' else 'delayed')
        if (not isinstance(receipt,dict) or receipt.get('ok') is not True
                or receipt.get('delivery') not in ('journalled','center_journalled')):
            raise RuntimeError('C2C incident intake unconfirmed')
        with store.db:store.db.execute('update failures set reported=1 where id=?',(row['id'],))


def observe_execution(store):
    """Functional evidence is a confirmed final reply, not just task completed."""
    with closing(readonly(store.runtime/'state.sqlite3')) as live:
        for row in store.db.execute("select * from requests where state='queued' and finished=0 limit 50").fetchall():
            evidence=execution_evidence(live,row['id'])
            task=evidence['task']
            if not task:store.failure(row,'execution','missing_recipient_task');continue
            failure=evidence.get('parent_failure') or (
                task['status'] if task['status'] in ('failed','interrupted') else None)
            if failure:
                store.failure(row,'execution',failure)
                with store.db:store.db.execute('update requests set finished=1 where id=?',(row['id'],))
                continue
            if evidence['waiting']:continue
            anchor=evidence['anchor']
            if task['status']=='completed':
                silent=evidence['silent']
                if not anchor and not silent:store.failure(row,'reply','missing_final_delivery_receipt')
                with store.db:store.db.execute('update requests set finished=1,success_at=? where id=?',
                                              (anchor['confirmed_at'] if anchor and not silent else 0,row['id']))
    # Finished delivery history is immutable until this journal changes. Keep
    # observing live tasks above on every tick; avoid reparsing every historical
    # Markdown payload when neither this connection nor another writer changed
    # the journal. SQLite data_version covers external submitters, total_changes
    # covers this broker's own completion/failure writes.
    version = (store.db.total_changes, store.db.execute('pragma data_version').fetchone()[0])
    cached = getattr(store, '_execution_summary_cache', None)
    if cached is not None and cached[0] == version:
        return cached[1]
    result = _execution_summary(store)
    store._execution_summary_cache = (version, result)
    return result


def _execution_summary(store):
    failures = store.db.execute("""select f.stage,f.created,r.destination from failures f
        left join requests r on f.id=r.id||':'||f.stage""").fetchall()
    # Legacy initial fallbacks had no failure row. Preserve that evidence without
    # replaying messages or synthesizing historical incident reports.
    plain_fault = store.db.execute("""select coalesce(max(coalesce(cast(p.slack_ts as real),r.created)),0)
        from parts p join requests r on r.id=p.request
        where json_extract(p.payload,'$.mrkdwn')=0 and json_type(p.payload,'$.blocks') is null""").fetchone()[0]
    good = store.db.execute("""select r.id,r.destination,r.success_at,max(cast(p.slack_ts as real)) sent_at
        from requests r join parts p on p.request=r.id where r.state='queued' and r.success_at>0
        and not exists (select 1 from failures f where f.id=r.id||':rendering')
        and not exists (select 1 from parts q where q.request=r.id and
            (q.state!='confirmed' or (json_extract(q.payload,'$.mrkdwn')=0
             and json_type(q.payload,'$.blocks') is null)))
        group by r.id order by r.success_at desc""").fetchall()
    route_stages = {'dispatch', 'execution', 'reply'}
    faults = {'sender': max([plain_fault] + [f['created'] for f in failures if f['stage'] not in route_stages]),
              'main': max([0] + [f['created'] for f in failures
                                if f['stage'] in route_stages and f['destination'] == 'main']),
              'thread': max([0] + [f['created'] for f in failures
                                  if f['stage'] in route_stages and f['destination'] != 'main'])}
    capabilities = {}
    for name, fault in faults.items():
        evidence = next((r for r in good if r['success_at'] > fault and r['sent_at'] > fault
                         and (name == 'sender' or (r['destination'] == 'main') == (name == 'main'))), None)
        capabilities[name] = {'required': fault > 0, 'last_failure': fault,
                              'verified': evidence is not None,
                              'request_id': evidence['id'] if evidence else None,
                              'sent_at': evidence['sent_at'] if evidence else None,
                              'final_confirmed_at': evidence['success_at'] if evidence else None}
    unresolved = store.db.execute("select count(*) from requests where state!='queued' and error is not null").fetchone()[0]
    verified = bool(good) and not unresolved and all(
        c['verified'] for c in capabilities.values() if c['required'])
    # Service capability and each original business outcome remain separate.
    # Route evidence must exercise the failed route, and every sender recovery
    # must contain a post-fault send, not just a late reply to pre-fault traffic.
    return {'last_functional_success': good[0]['success_at'] if good else 0,
            'last_failure': max(faults.values()), 'functional_verified': bool(verified),
            'capabilities': capabilities}


def publish_runtime(store, functional, intake):
    pending=store.db.execute("select count(*) from requests where state!='queued'").fetchone()[0]
    failures=store.db.execute('select count(*) from failures where reported=0').fetchone()[0]
    write_json(store.root/'runtime.json',{'version':VERSION,'render_recovery':RENDER_RECOVERY,
        'steering_protocol':STEERING_PROTOCOL,
        'completion_protocol':COMPLETION_PROTOCOL,'causal_recovery':CAUSAL_RECOVERY,
        'source_root':str(Path(__file__).resolve().parent),
        'pid':os.getpid(),'birth':__import__('azimuthd.core.runtime.process', fromlist=["*"]).birth(os.getpid()),
        'heartbeat':time.time(),'ready':True,'incident_intake':intake,
        'unreported_failures':failures,'pending':pending,**functional})


def report_with_snapshot(store, cfg, functional, intake=True):
    # Publish the fault watermark before making its incident visible. The
    # independent checker must never see the old healthy snapshot after intake.
    publish_runtime(store,functional,intake)
    intake=True
    try:report_failures(store,cfg)
    except Exception:intake=False # Durable local rows remain for catch-up.
    publish_runtime(store,functional,intake)
    return intake


def daemon(runtime=RUNTIME_ROOT):
    root=Path(runtime)/'c2c';require_service_user(root)
    fd=os.open(root/'service.lock',os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:os.close(fd);return
    stop=False
    def finish(*_):
        nonlocal stop
        stop=True
    signal.signal(signal.SIGTERM,finish);signal.signal(signal.SIGINT,finish)
    store=Store(runtime);intake=True
    try:
        while not stop:
            policy=settings(runtime)
            if Path(policy['source_root']).resolve()!=Path(__file__).resolve().parent:break
            cfg,web=connect(runtime)
            broker=Broker(store,cfg,web)
            busy=broker.once()
            functional=observe_execution(store)
            intake=report_with_snapshot(store,cfg,functional,intake)
            time.sleep(.1 if busy else 1)
    finally:store.close();os.close(fd)


def ensure(runtime=RUNTIME_ROOT):
    from azimuthd.surfaces.slack.supervision import settings as native_settings
    if native_settings(runtime).get('native_c2c'):
        return {'ok':True,'state':'provided_by_cortex_message'}
    from azimuthd.surfaces.slack.incident_hooks import callback
    require_service_user(runtime);policy=settings(runtime)
    if not policy:return {'ok':True,'enabled':False}
    in_scope = callback(config(runtime), 'in_execution_scope')
    if in_scope and in_scope():return {'ok':True,'state':'awaiting_external_watchdog'}
    root=Path(runtime)/'c2c'
    with config_lock(root/'launcher.json'):
        fd=os.open(root/'service.lock',os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        try:
            try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:return {'ok':True,'state':'already_running'}
            # Child acquires its own singleton lock after launcher releases it.
            env=os.environ.copy();env['PYTHONDONTWRITEBYTECODE']='1'
            env['PYTHONPATH']=str(Path(policy['source_root']))+os.pathsep+str(Path(__file__).resolve().parents[3])
            p=subprocess.Popen([sys.executable,str(Path(policy['source_root'])/'c2c.py'),'daemon'],
                cwd=policy['source_root'],env=env,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,start_new_session=True)
        finally:os.close(fd)
    return {'ok':True,'state':'started','pid':p.pid}


def enable(source,release,runtime=RUNTIME_ROOT):
    from release_tools import verify,VALIDATION
    require_service_user(runtime)
    manifest=verify(Path(release),dependencies=True)
    checked=json.loads((VALIDATION/(manifest['release_id']+'-check.json')).read_text())
    if not checked['ok'] or checked['content_sha256']!=manifest['content_sha256']:raise ValueError('unchecked C2C release')
    cfg=json.loads((Path(runtime)/'config.json').read_text());configuration_health(cfg,Path(runtime))
    if not re.fullmatch(re.escape(cfg['team_id'])+r':[CG][A-Z0-9]+:\d+\.\d+',source):raise ValueError('invalid owner source')
    with closing(Store(runtime)) as store:
        with config_lock(store.root/'settings.json'):
            write_json(store.root/'settings.json',{'version':VERSION,'enabled':True,'team':cfg['team_id'],
                'owner':cfg['owner_user_id'],'source':source,'source_root':str(Path(release).resolve())})
        with config_lock(store.root/'cron.json'):
            current=subprocess.run(['crontab','-l'],capture_output=True,text=True)
            if current.returncode not in (0,1):raise ValueError('cannot read watchdog crontab')
            lines=[s for s in current.stdout.splitlines() if MARKER not in s]
            lines.append('* * * * * slackctl c2c ensure >/dev/null 2>&1 '+MARKER)
            text='\n'.join(lines)+'\n'
            result=subprocess.run(['crontab','-'],input=text,capture_output=True,text=True)
            if result.returncode:raise ValueError('cannot install C2C watchdog')
            read=subprocess.run(['crontab','-l'],capture_output=True,text=True)
            if read.returncode or read.stdout!=text:raise ValueError('C2C watchdog readback mismatch')
    return {'ok':True,'enabled':True,'source_root':str(release),'service_user_readable':True,**ensure(runtime)}


def main():
    p=argparse.ArgumentParser();sub=p.add_subparsers(dest='command',required=True)
    for name in ('daemon','ensure','status'):sub.add_parser(name)
    en=sub.add_parser('enable');en.add_argument('--source',required=True);en.add_argument('--release',required=True)
    invoke=sub.add_parser('call');invoke.add_argument('--tool',required=True);invoke.add_argument('--conversation',required=True)
    invoke.add_argument('--input-file',required=True)
    args=p.parse_args()
    try:
        if args.command=='daemon':daemon();return
        if args.command=='ensure':result=ensure()
        elif args.command=='enable':result=enable(args.source,args.release)
        elif args.command=='call':result=call(args.tool,json.loads(Path(args.input_file).read_text()),args.conversation)
        else:
            policy=settings();file=RUNTIME_ROOT/'c2c/runtime.json'
            record=json.loads(file.read_text()) if file.exists() else None
            from azimuthd.core.runtime.process import birth
            running=bool(record and record.get('birth') and birth(record['pid'])==record['birth'])
            result={'ok':True,'settings':policy,'runtime':record,'running':running,
                    'configured_release_loaded':bool(running and policy and record['source_root']==policy['source_root'])}
        print(json.dumps(result,ensure_ascii=False))
    except Exception as exc:
        print(json.dumps({'ok':False,'error':type(exc).__name__,
            **({'detail':str(exc)} if isinstance(exc,ValueError) else {})}));raise SystemExit(1)


if __name__=='__main__':main()
