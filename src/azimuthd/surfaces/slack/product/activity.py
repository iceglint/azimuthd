"""Slack reactions and an editable latest tool card, driven by Cortex events."""
from contextlib import closing
from html import unescape
import json
from pathlib import Path
import sqlite3
import time
from azimuthd.core.edge.ports.contracts import CortexError, Target
from azimuthd.im.presentation.indicators import Indicators
from azimuthd.im.presentation.activity import ActivityProjection, ToolView
from azimuthd.core.edge.ports.wire import dumps
from azimuthd.core.policy.routes.activity_settings import ActivitySettings
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.custody.inbox.surface_ledger import first_input_of_kind, has_unstaged_running_turn, original_source_reference, persist_live_projection, source_projections, turn_target
from azimuthd.surfaces.slack.product.hot_policy import EMOJI

ENDED_LINE='本轮活动已结束。'
TERMINAL_SLACK_CARD_ERRORS={'slack:channel_not_found','slack:is_archived','slack:message_not_found','slack:cant_update_message'}


def _trim_line(line, char_budget, byte_budget):
    trimmed = line[:max(0, char_budget)]
    raw = trimmed.encode('utf-8')[:max(0, byte_budget)]
    return raw.decode('utf-8', errors='ignore')


def _card_payload(tools, commentary=None, *, stage='', char_budget=3000, byte_budget=3500):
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
    prefix = text + ('\n'+stage if stage else '')
    rem_chars=char_budget-len(prefix)-(1+len(comm_line) if comm_line else 0)
    rem_bytes=byte_budget-len(prefix.encode('utf-8'))-(1+len(comm_line.encode('utf-8')) if comm_line else 0)
    chosen=[]
    for tool in reversed(tools):
        if not isinstance(tool, ToolView):
            # Literal rendering contract for existing direct renderer callers.
            command = tool.get('command') if tool.get('operation') == 'execute' else None
            tool = ToolView(tool.get('phase'), str(tool.get('title') or tool.get('tool_name') or ''),
                            command if isinstance(command, str) else None)
        marker='◷' if tool.phase in {'started','running','pending'} else '✓' if tool.phase=='completed' else '!'
        shell=bool(tool.command)
        title=tool.command or tool.title
        line=f'{marker} {title}'
        visible=_trim_line(line,rem_chars-1,rem_bytes-1)
        if not visible:break
        rem_chars-=1+len(visible)
        rem_bytes-=1+len(visible.encode('utf-8'))
        chosen.append((visible,shell))
    chosen.reverse()
    elements=[header]
    if stage:
        text = prefix
        elements.append({'type':'rich_text_section','elements':[{'type':'text','text':stage}]})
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


def _private_slack_c2c(session, row, audience):
    """Recognize an ordinary private Slack work-thread input."""
    cfg = session.config
    if (audience != 'private' or session.target.platform != 'slack' or not session.target.thread
            or row.get('kind') != 'c2c'
            or any(cfg.get(k) for k in ('observation', 'companion', 'caller_service', 'hidden_c2c'))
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
    _presentation_source = "azimuthd.surfaces.slack.activity:presentation"

    def __init__(self,store,provider,*,model_config=None,route_config=None):
        super().__init__(store,'slack');self.provider=provider;self.cards={};self.card_due={};self.ended_turns=set()
        self.unsaved_cards=set()
        self.projection = ActivityProjection()
        self.route_config = route_config
        self.settings = ActivitySettings(model_config, boundary='slack.activity', platform='slack')

    def _card_target(self, session, turn_id):
        observed = turn_target(self.store, turn_id) if turn_id else None
        if observed:
            route = json.loads(observed)
            return Target(route['platform'], route['channel'], route.get('thread'))
        return session.target

    def _activity_config(self, session, target):
        # Cross-room targets cannot inherit the source room's audience.
        same_room = session.target.platform == target.platform and session.target.channel == target.channel
        route = self.route_config(target) if self.route_config is not None else None
        if not same_room and route is None:
            return {}, 'unknown', 'off'
        config = dict(session.config) if same_room else {}
        if route is not None:
            # The live, normalized destination route owns an absent value too:
            # removing a setting should restore its default, not stale raw_live.
            config.pop('activity_disclosure', None)
            config.update(route)
        audience = configured_field_access(config)
        mode = self.projection.mode(audience, config.get('activity_disclosure'))
        if session.config.get('hidden_c2c') or config.get('enabled') is False:
            mode = 'off'
        return config, audience, mode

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
        return has_unstaged_running_turn(self.store, turn_id)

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
            original=original_source_reference(self.store, str(Path(source).resolve()), 'input', row['item_id'])
            if original is not None:
                with closing(sqlite3.connect(Path(source).resolve().as_uri()+'?mode=ro',uri=True)) as db:
                    value=db.execute('SELECT channel,message_ts FROM tasks WHERE event_id=?',(original,)).fetchone()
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
        for key, value in source_projections(self.store, self.source, 'activity_card'):
            if '\0' not in key:continue
            sid,tid=key.split('\0',1)
            try:saved=json.loads(value)
            except ValueError:continue
            if isinstance(saved,dict) and saved.get('channel') and saved.get('ts'):
                out[(sid,tid)]=saved
        return out

    def _save_card(self,key,channel,ts,thread=None):
        persist_live_projection(self.store, self.source, 'activity_card', f'{key[0]}\0{key[1]}',
                                dumps({'channel':channel,'ts':ts,'thread':thread}))

    def _drop_card(self,key):
        persist_live_projection(self.store, self.source, 'activity_card', f'{key[0]}\0{key[1]}', None)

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
        _, audience, mode = self._activity_config(session, self._card_target(session, row.get('turn_id')))
        return mode == 'raw_live' and _private_slack_c2c(session, row, audience)

    def _card_mode(self, key, saved):
        try:
            session = self.store.session(key[0])
        except KeyError:
            return 'off'
        target = Target('slack', saved['channel'], saved.get('thread'))
        return self._activity_config(session, target)[2]

    async def _remove_card(self, key, saved):
        try:
            await self.provider.call('chat.delete', channel=saved['channel'], ts=saved['ts'])
        except CortexError as error:
            if error.code not in TERMINAL_SLACK_CARD_ERRORS | {'slack:cant_delete_message'}:
                raise
            if error.code == 'slack:cant_delete_message':
                # Remove the prior payload even if Slack will not delete it.
                await self._close_card_message(saved['channel'], saved['ts'], _card_payload([]))
        self._drop_card(key)
        self.cards.pop(key, None)
        self.card_due.pop(key, None)
        self.ended_turns.discard(key)

    def _ending(self, key, target=None):
        row = first_input_of_kind(self.store, key[0], key[1], 'c2c')
        if not row or row['state'] not in {'failed','unknown'}:
            return ENDED_LINE
        try:
            session = self.store.session(key[0])
        except KeyError:
            return ENDED_LINE
        target = target or self._card_target(session, key[1])
        _, audience, mode = self._activity_config(session, target)
        if mode != 'raw_live' or not _private_slack_c2c(session, dict(row), audience):
            return ENDED_LINE
        try:
            error = json.loads(row['error'] or '{}')
        except ValueError:
            error = {}
        from azimuthd.core.capabilities.media.error_presentation import format_channel_error_notice
        detail = format_channel_error_notice(session, error)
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
        self.projection.retain(set(current))
        persisted=self._persisted_cards()
        # A failed C2C turn may never have emitted a tool or retry event.
        for key in self.ended_turns - set(current) - set(self.cards) - set(persisted):
            if self._ending(key) == ENDED_LINE:
                continue
            session = self.store.session(key[0])
            target = self._card_target(session, key[1])
            route = {'channel': target.channel, 'thread': target.thread}
            await self._post_card(key, route, _card_payload([]))
        for key,turn in current.items():
            try:session=self.store.session(turn['session_id'])
            except KeyError:continue
            if session.target.platform!='slack':continue
            target = self._card_target(session, key[1])
            if target.platform != 'slack':
                continue
            config, audience, mode = self._activity_config(session, target)
            cfg = config.get('tool_activity') or {}
            previous=self.cards.get(key) or persisted.get(key)
            if previous and (mode=='off' or previous['channel'] != target.channel
                             or (previous.get('thread') and previous['thread'] != target.thread)):
                await self._remove_card(key, previous)
                previous = None
            if mode == 'off' or (config.get('activity_disclosure') is None and cfg.get('enabled',True) is False):
                self.projection.forget(key)
                continue
            private_retry = (audience == 'private' and mode == 'raw_live'
                and not any(session.config.get(k) for k in ('observation','companion','caller_service','hidden_c2c'))
                and 'managed_capabilities' not in session.config
                and turn.get('provider_retry'))
            if mode == 'raw_live' and config.get('activity_disclosure') is None and not (
                    turn.get('tools') or private_retry):
                # The private default folds commentary into a tool card;
                # explicit raw_live also displays commentary-only activity.
                continue
            interval=float(cfg.get('interval_seconds',1));now=time.monotonic()
            if previous and previous.get('mode') != mode:
                self.projection.forget(key)
            elif now<self.card_due.get(key,0):
                continue
            display_turn = turn
            if private_retry:
                display_turn = {**turn, 'commentary': {'text': private_retry}}
            elif session.config.get('explicit_final_turn_id') == key[1]:
                display_turn = {**turn, 'commentary': None}
            view = self.projection.project(key, display_turn, mode=mode, now=now,
                                           recent_tools=int(cfg.get('recent_tools',6)))
            if view is None or not (view.tools or view.stage or view.commentary):
                if previous and previous.get('mode') != mode:
                    # A reduced mode must not leave an active raw card behind.
                    await self._remove_card(key, previous)
                continue
            # This is a transient status summary, not final answer content.
            values = self.settings.values(target)
            payload=_card_payload(view.tools, commentary=view.commentary, stage=view.stage,
                                  char_budget=values.get('slack.card_char_budget', 3000),
                                  byte_budget=values.get('slack.card_byte_budget', 3500))
            if previous and previous.get('payload')==payload:
                self.projection.acknowledge(key, view, now=now)
                continue
            route={'channel':target.channel,'thread':target.thread}
            try:
                if previous:
                    try:
                        await self.provider.call('chat.update',channel=previous['channel'],ts=previous['ts'],**payload)
                    except CortexError as update_err:
                        if previous.get('payload') is None and update_err.code=='slack:message_not_found':
                            self._drop_card(key);previous=None
                            previous=await self._post_card(key,route,payload)
                        else:raise
                else:
                    previous=await self._post_card(key,route,payload)
                self.cards[key]={**previous,'payload':payload,'mode':mode}
                self.projection.acknowledge(key, view, now=now)
            except CortexError as error:
                if error.code=='slack:msg_too_long':
                    fallback=_card_payload(view.tools[-1:],commentary=view.commentary,stage=view.stage)
                    try:
                        if previous:await self.provider.call('chat.update',channel=previous['channel'],ts=previous['ts'],**fallback)
                        else:
                            previous=await self._post_card(key,route,fallback)
                        if previous:
                            self.cards[key]={**previous,'payload':fallback,'mode':mode}
                            self.projection.acknowledge(key, view, now=now)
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
                mode = self._card_mode(key, previous)
                if mode == 'off':
                    await self._remove_card(key, previous)
                    persisted.pop(key, None)
                    continue
                payload = previous['payload'] if mode == previous.get('mode') else _card_payload([])
                anchor = Target('slack', previous['channel'], previous.get('thread'))
                if await self._close_card_message(previous['channel'],previous['ts'],payload,self._ending(key, anchor)):
                    self._drop_card(key);self.ended_turns.discard(key)
                persisted.pop(key, None)
            finally:
                self.cards.pop(key,None);self.card_due.pop(key,None)
        for key in set(persisted)-set(current)-set(self.cards):
            if key not in self.ended_turns and self._turn_still_active_in_store(key[1]):continue
            observed_target=turn_target(self.store, key[1])
            saved=persisted[key]
            mode = self._card_mode(key, saved)
            if mode == 'off':
                await self._remove_card(key, saved)
                continue
            if mode != 'raw_live':
                # A restarted renderer has no proof that a recovered Slack
                # payload was projected under today's disclosure setting.
                if await self._close_card_message(saved['channel'], saved['ts'], _card_payload([])):
                    self._drop_card(key);self.ended_turns.discard(key)
                continue
            thread=saved.get('thread')
            if not thread and observed_target:
                try:thread=json.loads(observed_target).get('thread')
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
                anchor = Target('slack', saved['channel'], thread)
                if await self._close_card_message(saved['channel'],saved['ts'],reconstructed,self._ending(key, anchor)):
                    self._drop_card(key);self.ended_turns.discard(key)
            except CortexError as error:
                if error.code in TERMINAL_SLACK_CARD_ERRORS:
                    self._drop_card(key);self.ended_turns.discard(key)
        self.ended_turns.intersection_update(set(self.cards)|set(self._persisted_cards()))
