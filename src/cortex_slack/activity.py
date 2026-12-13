"""Slack reactions and an editable latest tool card, driven by Cortex events."""
from contextlib import closing
from html import unescape
import json
from pathlib import Path
import sqlite3
import time
from cortex.contracts import CortexError
from cortex_im.indicators import Indicators
from cortex.store import dumps
from cortex.activity_settings import ActivitySettings
from .hot_policy import EMOJI

ENDED_LINE='本轮活动已结束。'
TERMINAL_SLACK_CARD_ERRORS={'slack:channel_not_found','slack:is_archived','slack:message_not_found','slack:cant_update_message'}


def _trim_line(line, char_budget, byte_budget):
    trimmed = line[:max(0, char_budget)]
    raw = trimmed.encode('utf-8')[:max(0, byte_budget)]
    return raw.decode('utf-8', errors='ignore')


def _card_payload(tools, commentary=None, *, char_budget=3000, byte_budget=3500):
    """Same activity window, with literal code in Slack's native shell block.

    Size from newest/active tools backward so an earlier large command never
    starves the currently running tool out of the 3000-char / 3500-byte window,
    while preserving chronological display order. Optional latest commentary
    folds into the same single editable card instead of spamming separate messages.
    """
    text='工具活动'
    header={'type':'rich_text_section','elements':[
        {'type':'text','text':'工具活动','style':{'bold':True}}]}
    raw_comm=(commentary.get('text') if isinstance(commentary,dict) else str(commentary or '')) if commentary else ''
    comm_compact=' '.join(raw_comm.strip().split())
    comm_line=''
    if comm_compact:
        comm_line=_trim_line(f'💬 {comm_compact}',600,900)
    rem_chars=char_budget-len(text)-(1+len(comm_line) if comm_line else 0)
    rem_bytes=byte_budget-len(text.encode('utf-8'))-(1+len(comm_line.encode('utf-8')) if comm_line else 0)
    chosen=[]
    for tool in reversed(tools):
        marker='◷' if tool.get('phase') in {'running','pending'} else '✓' if tool.get('phase')=='completed' else '!'
        command=tool.get('command')
        shell=tool.get('operation')=='execute' and isinstance(command,str) and bool(command)
        title=command if shell else str(tool.get('title') or tool.get('tool_name') or '')
        line=f'{marker} {title}'
        visible=_trim_line(line,rem_chars-1,rem_bytes-1)
        if not visible:break
        rem_chars-=1+len(visible)
        rem_bytes-=1+len(visible.encode('utf-8'))
        chosen.append((visible,shell))
    chosen.reverse()
    elements=[header]
    for visible,shell in chosen:
        text+='\n'+visible
        if shell:
            # Keep status, invocation and body on one code surface. A separate
            # status section would add an otherwise unnecessary display line.
            elements.append({'type':'rich_text_preformatted','language':'shell',
                'elements':[{'type':'text','text':visible}]})
        else:
            elements.append({'type':'rich_text_section','elements':[{'type':'text','text':visible}]})
    if comm_line:
        text+='\n'+comm_line
        elements.append({'type':'rich_text_section','elements':[{'type':'text','text':comm_line}]})
    return {'text':text,'mrkdwn':False,'blocks':[{'type':'rich_text','elements':elements}]}


def _ended_payload(payload, *, compact=False, ending=ENDED_LINE):
    footer={'type':'rich_text_section','elements':[{'type':'text','text':ending}]}
    raw_text=payload.get('text') or '工具活动'
    blocks=payload.get('blocks') or []
    block=blocks[0] if blocks and isinstance(blocks[0],dict) and blocks[0].get('type')=='rich_text' else None
    if compact:
        header={'type':'rich_text_section','elements':[{'type':'text','text':'工具活动','style':{'bold':True}}]}
        tail=block['elements'][-1:] if block and len(block.get('elements',[]))>1 else []
        trimmed=_trim_line(raw_text,2980,3450)
        return {'text':f'{trimmed}\n{ending}','mrkdwn':False,
                'blocks':[{'type':'rich_text','elements':[header,*tail,footer]}]}
    elems=list(block.get('elements',[])) if block else [{'type':'rich_text_section','elements':[{'type':'text','text':raw_text}]}]
    return {'text':f'{raw_text}\n{ending}','mrkdwn':False,
            'blocks':[{'type':'rich_text','elements':[*elems,footer]}]}


def _private_slack_c2c(session, row):
    """Recognize an ordinary private Slack work-thread input."""
    cfg = session.config
    if (session.target.platform != 'slack' or not session.target.thread or row.get('kind') != 'c2c'
            or any(cfg.get(k) for k in ('public', 'semi_public', 'observation', 'companion',
                                        'caller_service', 'hidden_c2c'))
            or 'managed_capabilities' in cfg or cfg.get('notice_projection') == 'local_only'):
        return False
    try:
        context = row.get('source_context') or {}
        if isinstance(context, str):
            context = json.loads(context)
    except ValueError:
        return False
    if not isinstance(context, dict):
        return False
    scope = str(context.get('execution_scope') or '')
    return not (context.get('caller_service') or scope.startswith(('incident:', 'companion:')))


class SlackActivity(Indicators):
    def __init__(self,store,provider,*,model_config=None):
        super().__init__(store,'slack');self.provider=provider;self.cards={};self.card_due={};self.ended_turns=set()
        self.unsaved_cards=set()
        self.settings = ActivitySettings(model_config, boundary='slack.activity', platform='slack')

    def _emoji(self, session, state):
        values = self.settings.values(session.target)
        return {**EMOJI, **values.get('slack.status_emoji', {})}.get(state, 'warning')

    async def activity(self,event):
        if event.get('kind')!='snapshot':
            key=(event['session_id'],event['turn_id'])
            phase=event.get('phase') if event.get('kind')=='lifecycle' else event.get('kind')
            if phase in {'completed','failed','interrupted'}:self.ended_turns.add(key)
            else:self.ended_turns.discard(key)
        else:
            for turn in event.get('turns',()):
                self.ended_turns.discard((turn['session_id'],turn['turn_id']))
        await super().activity(event)

    def _turn_still_active_in_store(self,turn_id):
        turn_row=self.store.db.execute('SELECT state FROM turns WHERE turn_id=?',(turn_id,)).fetchone()
        if not turn_row or turn_row['state']!='running':return False
        staged=self.store.db.execute('SELECT 1 FROM outputs WHERE turn_id=? LIMIT 1',(turn_id,)).fetchone()
        return staged is None

    def anchor(self,session,row):
        key=row['source_key']
        if key.startswith('slack:'):
            _,channel,ts=key.split(':',2)
            return channel,ts.split(':',1)[0]
        metadata=json.loads(row.get('source_context') or '{}')
        if metadata.get('message_ts'):
            target=json.loads(row['target']) if row.get('target') else {'channel':session.target.channel}
            return target['channel'],str(metadata['message_ts'])
        source=session.config.get('legacy_source')
        if source and Path(source).is_file():
            original=self.store.db.execute("SELECT source_id FROM imports WHERE source=? AND kind='input' AND dest_id=?",(str(Path(source).resolve()),row['item_id'])).fetchone()
            if original:
                with closing(sqlite3.connect(Path(source).resolve().as_uri()+'?mode=ro',uri=True)) as db:
                    value=db.execute('SELECT channel,message_ts FROM tasks WHERE event_id=?',(original[0],)).fetchone()
                    if value and value[1]:return value
        return None

    async def reaction(self,method,*,harmless,**payload):
        try:await self.provider.call(method,**payload)
        except CortexError as error:
            if error.code!='slack:'+harmless:raise

    async def project(self,session,row,state,saved,checkpoint):
        if saved.get('unavailable'):return
        anchor=self.anchor(session,row)
        if not anchor:return
        desired=None if state=='quiet_terminal' else self._emoji(session,state)
        active=set(saved.get('active',[]));confirmed=saved.get('confirmed')
        shown = {desired} if desired else set()
        if confirmed==desired and active==shown:return
        if desired:
            active.add(desired);await checkpoint({'active':sorted(active)})
        payload={'channel':anchor[0],'timestamp':anchor[1]}
        try:
            if desired:
                await self.reaction('reactions.add',harmless='already_reacted',name=desired,**payload)
            for old in active-shown:await self.reaction('reactions.remove',harmless='no_reaction',name=old,**payload)
        except CortexError as error:
            if error.code!='slack:message_not_found':raise
            await checkpoint({'unavailable':{'code':error.code}})
            return
        await checkpoint({'active':sorted(shown),'confirmed':desired})

    def settled(self,session,row,state,saved):
        if not self.anchor(session,row) or saved.get('unavailable'):return True
        desired=None if state=='quiet_terminal' else self._emoji(session,state)
        return saved.get('confirmed')==desired and saved.get('active',[])==([desired] if desired else [])

    def _persisted_cards(self):
        out={}
        for row in self.store.db.execute("SELECT source_id,dest_id FROM imports WHERE source=? AND kind='activity_card'",(self.source,)).fetchall():
            if '\0' not in row['source_id']:continue
            sid,tid=row['source_id'].split('\0',1)
            try:saved=json.loads(row['dest_id'])
            except ValueError:continue
            if isinstance(saved,dict) and saved.get('channel') and saved.get('ts'):
                out[(sid,tid)]=saved
        return out

    def _save_card(self,key,channel,ts,thread=None):
        self._write("INSERT OR REPLACE INTO imports VALUES(?,'activity_card',?,?)",
                    (self.source,f'{key[0]}\0{key[1]}',dumps({'channel':channel,'ts':ts,'thread':thread})))

    def _drop_card(self,key):
        self._write("DELETE FROM imports WHERE source=? AND kind='activity_card' AND source_id=?",
                    (self.source,f'{key[0]}\0{key[1]}'))

    def _flush_card(self,key):
        card=self.cards[key]
        self._save_card(key,card['channel'],card['ts'],card['thread'])
        self.unsaved_cards.remove(key)

    async def _post_card(self,key,route,payload):
        posted=await self.provider.call('chat.postMessage',channel=route['channel'],thread_ts=route.get('thread'),**payload)
        # After native acknowledgment we own this exact ts, even when Core is
        # temporarily read-only to us. Retry the receipt, never the post.
        self.cards[key]={'channel':route['channel'],'ts':posted['ts'],'thread':route.get('thread'),'payload':payload}
        self.unsaved_cards.add(key)
        self._flush_card(key)
        return self.cards[key]

    def show_local_failure(self, session, row):
        return _private_slack_c2c(session, row)

    def _ending(self, key):
        row = self.store.db.execute('SELECT * FROM inbox WHERE session_id=? AND turn_id=? AND kind=? '
                                    'ORDER BY created LIMIT 1',(key[0],key[1],'c2c')).fetchone()
        if not row or row['state'] not in {'failed','unknown'}:
            return ENDED_LINE
        try:
            session = self.store.session(key[0])
        except KeyError:
            return ENDED_LINE
        if not self.show_local_failure(session, dict(row)):
            return ENDED_LINE
        try:
            error = json.loads(row['error'] or '{}')
        except ValueError:
            error = {}
        from cortex.turn_pipeline import _format_channel_error_notice
        detail = _format_channel_error_notice(session, error)
        return '❌ 本轮执行失败：' + _trim_line(' '.join(detail.split()), 400, 800)

    async def _close_card_message(self,channel,ts,payload,ending=ENDED_LINE):
        try:
            await self.provider.call('chat.update',channel=channel,ts=ts,**_ended_payload(payload,ending=ending))
            return True
        except CortexError as error:
            if error.code=='slack:msg_too_long':
                try:
                    await self.provider.call('chat.update',channel=channel,ts=ts,**_ended_payload(payload,compact=True,ending=ending))
                    return True
                except CortexError as inner:
                    return inner.code in TERMINAL_SLACK_CARD_ERRORS
            return error.code in TERMINAL_SLACK_CARD_ERRORS

    async def present_current(self):
        for key in tuple(self.unsaved_cards):
            self._flush_card(key)
        current={tuple(key):value for key,value in self.hub.turns.items()}
        persisted=self._persisted_cards()
        # A failed C2C turn may never have emitted a tool or retry event.
        for key in self.ended_turns - set(current) - set(self.cards) - set(persisted):
            if self._ending(key) == ENDED_LINE:
                continue
            session = self.store.session(key[0])
            row = self.store.db.execute('SELECT target FROM turns WHERE turn_id=?', (key[1],)).fetchone()
            route = json.loads(row[0]) if row and row[0] else {
                'channel': session.target.channel, 'thread': session.target.thread}
            await self._post_card(key, route, _card_payload([]))
        for key,turn in current.items():
            try:session=self.store.session(turn['session_id'])
            except KeyError:continue
            if session.target.platform!='slack':continue
            cfg=session.config.get('tool_activity',{})
            private_retry = (not any(session.config.get(k) for k in
                ('public','semi_public','observation','companion','caller_service','hidden_c2c'))
                and 'managed_capabilities' not in session.config
                and turn.get('provider_retry'))
            if cfg.get('enabled',True) is False or not (turn.get('tools') or private_retry):continue
            interval=float(cfg.get('interval_seconds',1));now=time.monotonic()
            if now<self.card_due.get(key,0):continue
            active=[x for x in turn['tools'] if x.get('phase') in {'running','pending'}]
            recent=[x for x in turn['tools'] if x.get('phase') not in {'running','pending'}][-int(cfg.get('recent_tools',6)):]
            # This is a transient status summary, not final answer content.
            values = self.settings.values(session.target)
            payload=_card_payload([*recent,*active],commentary=private_retry or turn.get('commentary'),
                                  char_budget=values.get('slack.card_char_budget', 3000),
                                  byte_budget=values.get('slack.card_byte_budget', 3500))
            previous=self.cards.get(key)
            if previous is None and key in persisted:
                saved=persisted[key]
                previous={'channel':saved['channel'],'ts':saved['ts'],'thread':saved.get('thread'),'payload':None}
            if previous and previous['payload']==payload:continue
            route=None
            def resolve_route():
                target=session.target
                running=self.store.db.execute('SELECT target FROM turns WHERE turn_id=?',(turn['turn_id'],)).fetchone()
                return json.loads(running[0]) if running and running[0] else {'channel':target.channel,'thread':target.thread}
            try:
                if previous:
                    try:
                        await self.provider.call('chat.update',channel=previous['channel'],ts=previous['ts'],**payload)
                    except CortexError as update_err:
                        if previous['payload'] is None and update_err.code=='slack:message_not_found':
                            self._drop_card(key);previous=None
                            route=resolve_route()
                            previous=await self._post_card(key,route,payload)
                        else:raise
                else:
                    route=resolve_route()
                    previous=await self._post_card(key,route,payload)
                self.cards[key]={**previous,'payload':payload}
            except CortexError as error:
                if error.code=='slack:msg_too_long':
                    fallback=_card_payload(active[-1:] or recent[-1:],commentary=private_retry or turn.get('commentary'))
                    try:
                        if previous:await self.provider.call('chat.update',channel=previous['channel'],ts=previous['ts'],**fallback)
                        else:
                            route=route or resolve_route()
                            previous=await self._post_card(key,route,fallback)
                        if previous:self.cards[key]={**previous,'payload':fallback}
                    except CortexError:pass
                elif error.code in TERMINAL_SLACK_CARD_ERRORS:
                    pass
                else:raise
            finally:
                self.card_due[key]=now+interval
        for key in set(self.cards)-set(current):
            if key not in self.ended_turns and self._turn_still_active_in_store(key[1]):
                continue
            previous=self.cards[key]
            try:
                if await self._close_card_message(previous['channel'],previous['ts'],previous['payload'],self._ending(key)):
                    self._drop_card(key);self.ended_turns.discard(key)
            finally:
                self.cards.pop(key,None);self.card_due.pop(key,None)
        for key in set(persisted)-set(current)-set(self.cards):
            if key not in self.ended_turns and self._turn_still_active_in_store(key[1]):continue
            turn_row=self.store.db.execute('SELECT state,target FROM turns WHERE turn_id=?',(key[1],)).fetchone()
            saved=persisted[key]
            thread=saved.get('thread')
            if not thread and turn_row and turn_row['target']:
                try:thread=json.loads(turn_row['target']).get('thread')
                except ValueError:thread=None
            if not thread:
                try:thread=self.store.session(key[0]).target.thread
                except KeyError:thread=None
            try:
                if thread:
                    res=await self.provider.call('conversations.replies',channel=saved['channel'],ts=thread,
                        oldest=saved['ts'],latest=saved['ts'],inclusive=True,limit=1)
                else:
                    res=await self.provider.call('conversations.history',channel=saved['channel'],
                        oldest=saved['ts'],latest=saved['ts'],inclusive=True,limit=1)
                msg=next((m for m in res.get('messages',[]) if m.get('ts')==saved['ts']),None)
                text = unescape(msg.get('text') or '') if msg else ''
                if msg is None or ENDED_LINE in text or '❌ 本轮执行失败：' in text:
                    self._drop_card(key);self.ended_turns.discard(key);continue
                reconstructed={'text':unescape(msg.get('text') or '工具活动'),'blocks':msg.get('blocks') or []}
                if await self._close_card_message(saved['channel'],saved['ts'],reconstructed,self._ending(key)):
                    self._drop_card(key);self.ended_turns.discard(key)
            except CortexError as error:
                if error.code in TERMINAL_SLACK_CARD_ERRORS:
                    self._drop_card(key);self.ended_turns.discard(key)
        self.ended_turns.intersection_update(set(self.cards)|set(self._persisted_cards()))
