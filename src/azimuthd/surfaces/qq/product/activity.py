"""QQ reactions and transport for shared activity views."""
from contextlib import closing
import json
import logging
from pathlib import Path
import sqlite3
import time
from azimuthd.core.edge.ports.contracts import CortexError, Part
from azimuthd.im.presentation.indicators import Indicators
from azimuthd.im.presentation.activity import ActivityProjection
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.policy.models.surface_harness import TIMEOUT_CODES
from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
from azimuthd.surfaces.qq.product.progress_box import CoordinatorProgressReporter, strip_commentary_noise, turn_has_user_input
from azimuthd.core.policy.routes.activity_settings import ActivitySettings
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.surfaces.qq.product.hot_policy import DEFAULTS

log = logging.getLogger(__name__)

class QQActivity(Indicators):
    _presentation_source = "azimuthd.surfaces.qq.activity:presentation"

    def __init__(self,store,provider,groups,*,renderer_url=None,state_dir=None,progress_reporter=None,model_config=None,**kwargs):
        super().__init__(store,'qq',accepts=lambda s:s.target.platform=='qq' and s.target.channel in groups,**kwargs)
        self.provider,self.groups=provider,groups;self.last_tools={};self.due={}
        self.raw_seen={}
        self.commentary={}
        self.projection = ActivityProjection()
        self.settings = ActivitySettings(model_config, boundary='qq.activity', platform='qq', targets=groups)
        self.progress_reporter=progress_reporter or CoordinatorProgressReporter(
            store,self.hub,renderer_url=renderer_url,state_dir=state_dir,model_config=model_config,
        )

    def _activity_mode(self, session, config):
        if config is None or session.config.get('hidden_c2c'):
            return 'off'
        audience = configured_field_access({**session.config, **config})
        requested = config.get('activity_disclosure')
        coordinator = config.get('qq_thread_mode', session.config.get('qq_thread_mode')) == 'coordinator'
        return self.projection.mode(audience, requested, private_default='summarized' if coordinator else None)

    def _raw_commentary_allowed(self,session,config,turn_id):
        if self._activity_mode(session, config) != 'raw_live':
            return False
        # Preserve the old private-room defaults without making old optional
        # display toggles veto an explicit selection of raw_live.
        if config.get('activity_disclosure') == 'raw_live':
            return turn_has_user_input(self.store, session.session_id, turn_id)
        commentary_cfg=config.get('commentary') or {}
        if not config.get('commentary_projection',True) or not commentary_cfg.get('enabled',True):
            return False
        settings = getattr(self, 'settings', None)
        return ((settings is None or settings.values(session.target).get('commentary_projection', True))
                and turn_has_user_input(self.store, session.session_id, turn_id))
    def anchor(self,session,row):
        if row['source_key'].startswith('qq:'):return signed_message_id(row['source_key'].split(':')[-1])
        source=session.config.get('legacy_source')
        if source and Path(source).is_file():
            from azimuthd.core.custody.inbox.surface_ledger import original_source_reference
            original=original_source_reference(self.store, str(Path(source).resolve()), 'input', row['item_id'])
            if original is not None:
                with closing(sqlite3.connect(Path(source).resolve().as_uri()+'?mode=ro',uri=True)) as db:
                    record=db.execute('SELECT source_message_id FROM tasks WHERE task_id=?',(original,)).fetchone()
                    if record:return signed_message_id(record[0])
        return None
    def outbound(self,group):
        return self.provider[group] if isinstance(self.provider,dict) else self.provider

    async def activity(self,event):
        await super().activity(event)
        # Only a live complete semantic paragraph is eligible. Reconnect
        # snapshots update reactions/cards but never replay old commentary.
        if event['kind']=='commentary' and event.get('text') and not event.get('final'):
            try:session=self.store.session(event['session_id'])
            except KeyError:return
            config=self.groups.get(session.target.channel)
            if self._raw_commentary_allowed(session,config,event['turn_id']):
                cleaned=strip_commentary_noise(event.get('text'))
                if cleaned:
                    self.commentary[(event['session_id'],event['turn_id'])]={**event,'text':cleaned}

    def _timeout(self, row, state):
        if state not in {'failed', 'unknown'} or not row.get('turn_id') or not row.get('error'):
            return False
        return json.loads(row['error']).get('code') in TIMEOUT_CODES

    async def project(self,session,row,state,saved,checkpoint):
        config=self.groups.get(session.target.channel,{})
        process=config.get('agent_process_status_reactions',True)
        anchor=self.anchor(session,row)
        timed_out = process and anchor and self._timeout(row, state)
        if timed_out:
            # One durable hint per actual timed-out turn; no native reaction
            # capability is needed and no direct, non-idempotent send.
            Egress(self.store).send(session.session_id, 'qq-turn-timeout:' + row['turn_id'],
                                   session.target, (Part('text', text='这次处理超时了。需要的话，可以再发一次。'),))
        # Keep the small marker until the business input is terminal so
        # restart/recovery does not resurrect this unavailable native anchor.
        if saved.get('unavailable'):return
        if not process and config.get('working_reaction_emoji_id') is None and config.get('completion_reaction_emoji_id') is None:return
        if not anchor:return
        turn=self.hub.turns.get((session.session_id,row['turn_id']),{})
        active=set(saved.get('active',[]))
        # Execution is a turn milestone, not instantaneous tool occupancy.
        # The existing persisted reaction keeps it across empty/reconnect
        # snapshots; completed tools also prove execution after a missed start.
        executing=saved.get('executing',False) or 373 in active or bool(turn.get('tools'))
        if executing and not saved.get('executing'):
            saved['executing'] = True
            await checkpoint(dict(saved))
        emoji={**DEFAULTS, **self.settings.values(session.target).get('qq.status_emoji', {})}
        desired=emoji['executing'] if state in {'queued','running'} and executing else emoji['working'] if state in {'queued','running'} else emoji['interrupted'] if state=='interrupted' else None
        background = any(tool.get('call_id') == 'native-background-wait'
                         and tool.get('phase') not in {'completed', 'failed', 'interrupted'}
                         for tool in turn.get('tools', ()))
        if timed_out or background and state in {'queued','running'}:
            desired = emoji['background']
        if state=='completed':desired=config.get('completion_reaction_emoji_id')
        if not process:
            desired=config.get('working_reaction_emoji_id') if state in {'queued','running'} else config.get('completion_reaction_emoji_id') if state=='completed' else None
        provider=self.outbound(session.target.channel)
        if active==({desired} if desired else set()) and saved.get('converged'):return
        try:
            if desired:
                active.add(desired);await checkpoint({**saved,'active':sorted(active)})
                await provider.set_reaction(anchor,desired)
            for old in active-({desired} if desired else set()):await provider.set_reaction(anchor,old,set_reaction=False)
        except CortexError as exc:
            if exc.code not in {'qq_reaction_target_missing','qq_reaction_unsupported'}:raise
            await checkpoint({**saved,'unavailable':{'code':exc.code,'message_id':str(anchor)}})
            log.info('QQ reaction unavailable (%s): item=%s message=%s; business input retained',exc.code,row['item_id'],anchor)
            return
        await checkpoint({**saved,'active':[desired] if desired else [],'converged':True})

    def settled(self,session,row,state,saved):
        config=self.groups.get(session.target.channel,{})
        process=config.get('agent_process_status_reactions',True)
        if (not process and config.get('working_reaction_emoji_id') is None and config.get('completion_reaction_emoji_id') is None
                or not self.anchor(session,row) or saved.get('unavailable')):return True
        emoji={**DEFAULTS, **self.settings.values(session.target).get('qq.status_emoji', {})}
        desired=config.get('completion_reaction_emoji_id') if state=='completed' else emoji['interrupted'] if state=='interrupted' and process else None
        if process and self._timeout(row, state):desired=emoji['background']
        return saved.get('converged') is True and saved.get('active')==([desired] if desired else [])
    async def present_current(self):
        current=set(self.hub.turns)
        self.projection.retain(current)
        for key,event in list(self.commentary.items()):
            self.commentary.pop(key,None)
            if key not in current:continue
            session=self.store.session(key[0]);provider=self.outbound(session.target.channel)
            # Explicit finish owns the turn's visible output. AGY can still
            # publish its closing text as commentary while tools settle; this
            # transient path must honor the same ownership as Store.finish.
            # Read at send time: a paragraph may have queued before finish.
            config=self.groups.get(session.target.channel,{})
            if session.config.get('explicit_final_turn_id')==key[1] or not self._raw_commentary_allowed(session,config,key[1]):continue
            await provider.send(session.target,Part('text',text=event['text']),
                'commentary:'+key[1]+':'+str(event.get('sequence',0)),{},lambda _:None)
        if self.progress_reporter is not None:
            await self.progress_reporter.tick(self.groups,self.outbound)
        for key,turn in list(self.hub.turns.items()):
            try:session=self.store.session(turn['session_id'])
            except KeyError:continue
            config=self.groups.get(session.target.channel)
            mode = self._activity_mode(session, config)
            if mode == 'off':
                self.projection.forget(key)
                self.last_tools.pop(key, None)
                self.raw_seen.pop(key, None)
                self.due.pop(key, None)
                continue
            if mode == 'summarized':
                self.raw_seen.pop(key, None)
                if CoordinatorProgressReporter._enabled(config):
                    # Its whole-work wave includes this turn already.
                    continue
                summary_turn = turn
                if (session.config.get('explicit_final_turn_id') == key[1]
                        or not turn_has_user_input(self.store, session.session_id, key[1])):
                    summary_turn = {**turn, 'commentary': None}
                view = self.projection.project(key, summary_turn, mode=mode)
                if view:
                    body = '\n'.join(filter(None, (view.stage, view.commentary)))
                    wave = int(time.monotonic() // self.projection.heartbeat_seconds)
                    await self.outbound(session.target.channel).send(
                        session.target, Part('text', text=body),
                        f"activity:{key[1]}:summary:{turn.get('sequence', 0)}:{wave}", {}, lambda _: None)
                    self.projection.acknowledge(key, view)
                continue
            self.projection.forget(key)
            policy=config.get('tool_activity') or {}
            explicit = config.get('activity_disclosure') == 'raw_live'
            if not (explicit or policy.get('enabled',False)) or not turn.get('tools'):continue
            if explicit:
                if time.monotonic() < self.due.get(key, 0):
                    continue
                tools = turn['tools']
                seen = self.raw_seen.get(key, {})
                signatures = {tool['call_id']: (tool.get('phase'), tool.get('title'), tool.get('command'))
                              for tool in tools}
                changed = [tool for tool in tools if seen.get(tool['call_id']) != signatures[tool['call_id']]]
                if not changed:
                    continue
                view = self.projection.project(key, {**turn, 'tools': changed}, mode=mode,
                                               recent_tools=len(changed))
                lines = [f'工具活动：{tool.command or tool.title}（{tool.phase}）' for tool in view.tools]
                await self.outbound(session.target.channel).send(
                    session.target, Part('text', text='\n'.join(lines)),
                    f"activity:{key[1]}:raw:{turn.get('sequence', 0)}", {}, lambda _: None)
                self.raw_seen[key] = signatures
                self.due[key] = time.monotonic() + float(policy.get('interval_seconds', 5))
                continue
            latest=turn['tools'][-1];signature=(latest['call_id'],latest.get('phase'),latest.get('summary'))
            if self.last_tools.get(key)==signature or time.monotonic()<self.due.get(key,0):continue
            view = self.projection.project(key, {**turn, 'tools': (latest,)}, mode=mode)
            tool, = view.tools
            part=Part('text',text='工具活动：'+(tool.command or tool.title)+'（'+tool.phase+'）')
            await self.outbound(session.target.channel).send(session.target,part,'activity:'+turn['turn_id']+':'+str(latest.get('sequence')),{ },lambda _:None)
            self.last_tools[key]=signature;self.due[key]=time.monotonic()+float(policy.get('interval_seconds',5))
        for key in set(self.last_tools)-current:self.last_tools.pop(key,None);self.due.pop(key,None)
        for key in set(self.raw_seen)-current:self.raw_seen.pop(key,None);self.due.pop(key,None)
