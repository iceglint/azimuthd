"""Shared Goal control/state/continuation, parameterized by a presentation policy."""
from azimuthd.core.custody.outbox import Egress
import asyncio
from dataclasses import replace
from types import SimpleNamespace
import time
from azimuthd.core.edge.ports.contracts import CortexError, InputItem, Part, TurnResult, InterruptResult
from azimuthd.core.events.ownership import allows, current_grant

class GoalExecutor:
    def __init__(self,core,harness):
        self.core,self.harness=core,harness
        self.cancelled=asyncio.Event();self.running=False;self.job=None;self.consumed=set();self.turn_id=None
        self.prepared=None

    async def steer(self,turn_id,items):
        if not self.running:raise CortexError('steer_rejected',category='harness')
        await self.harness.steer(turn_id,items)

    def uncertain_steer_ids(self,turn_id):
        if turn_id!=self.turn_id:return frozenset()
        inspector=getattr(self.harness,'uncertain_steer_ids',None)
        if callable(inspector):return inspector(turn_id)
        return None

    async def interrupt(self,turn_id):
        self.cancelled.set()
        if self.running:return await self.harness.interrupt(turn_id)
        if self.job and not self.job.done():
            self.job.cancel();await asyncio.gather(self.job,return_exceptions=True)
        return InterruptResult(frozenset(self.consumed))

    async def ordinary(self,session,box,emit):
        self.running=True
        try:return await self.harness.run(session,box,emit)
        finally:self.running=False

    async def prepare_box(self,session,box):
        """Keep ordinary inputs together; only a Goal action owns a separate turn."""
        self.turn_id=box.turn_id
        from azimuthd.core.edge.ports.components import load
        provider=session.config.get("goal_provider")
        goals=None;boundary=None;checked={}
        prior_target = None
        for ordinal, (index, item) in enumerate(box.trigger_entries() if provider else ()):
            if item.kind != 'user':
                prior_target = item.target or prior_target
                continue
            if goals is None:goals=load(provider)(session)
            task=goals.task(item);ctl=goals.command(task['body']);key=goals.key(task)
            if ctl:
                boundary=(goals,task,ctl,key,None)
            elif key and _goal_allowed(self.core, session, task['sender'], source_ref=item.source_id):
                if key not in checked:
                    row=goals.store.get(key)
                    surface=None
                    if row and task['sender']==row['owner'] and goals.ready(row):
                        # Canvas can activate a locally paused Goal. Use the
                        # existing owner-checked sync before deciding the boundary.
                        surface=goals.surface(goals.config,goals.store,key)
                        row=await asyncio.to_thread(surface.sync)
                    checked[key]=(row,surface)
                row,surface=checked[key]
                if surface and row and row['state'] in ('ready','active'):
                    boundary=(goals,task,None,key,surface)
            if boundary is not None:
                # Keep the preceding ordinary prefix, or this singleton Goal
                # action. Reacquire the suffix as a new Core turn, not another
                # native turn sharing the original Inbox receipts.
                starts_turn = ordinal == 0
                end = index + 1 if starts_turn else index
                if end<len(box.items):
                    from azimuthd.core.runtime.sessions.ledger_retry import retry_sqlite_write
                    tail=box.items[end:]
                    prefix=box.items[:end]
                    target=item.target if starts_turn else prior_target
                    if target is None:target=self.core.session(session.session_id).target
                    await retry_sqlite_write(self.core,self.core.defer_box_suffix,
                                             box.turn_id,tuple(i.item_id for i in tail),target)
                    session=replace(session,target=target)
                    box=replace(box,items=prefix)
                boundary = (*boundary, index) if starts_turn else None
                break
            prior_target = item.target or prior_target
        self.prepared=(box.turn_id,boundary)
        return session,box

    async def run(self,session,box,emit):
        if self.prepared is None or self.prepared[0]!=box.turn_id:
            session,box=await self.prepare_box(session,box)
        if self.cancelled.is_set():raise CortexError('interrupted',category='harness')
        _,boundary=self.prepared
        if boundary is None:
            return await self.ordinary(session,box,emit)
        goals,task,ctl,key,surface,index=boundary;cfg=goals.config
        store=goals.store;row=store.get(key) if key else None
        if not ctl and not row:return await self.ordinary(session,box,emit)
        def send(text,label):
            Egress(self.core).send(session.session_id,'goal:'+box.turn_id+':'+label,session.target,(Part('markdown',text=text),))
        async def finish_control(text):
            from azimuthd.core.edge.ports.contracts import HarnessEvent
            # A local response has not presented FYI to the model.
            # Outbox finish returns the unconsumed FYI with the turn settlement.
            await emit(HarnessEvent('consumed', item_ids=(box.items[index].item_id,)))
            return TurnResult((Part('markdown',text=text),))
        if not key:return await finish_control(goals.message('unavailable'))
        try:
            grant = current_grant(self.core, session, turn_id=box.turn_id)
        except PermissionError:
            grant = None
        if not grant or not allows(grant, 'control.goal', session) or row and task['sender']!=row['owner']:
            if ctl:return await finish_control(goals.message('owner_mismatch'))
            return await self.ordinary(session,box,emit)
        if not row or not goals.ready(row):
            if not ctl or ctl[0] not in ('enter','start','on'):
                if ctl:return await finish_control(goals.message('not_ready'))
                return await self.ordinary(session,box,emit)
            if ctl[0] in ('start','on') and not ctl[1] and not (row or {}).get('objective'):
                return await finish_control(goals.message('missing_objective'))
            ensure_entry,PublicationError=goals.ensure_entry,goals.PublicationError
            try:row=await asyncio.to_thread(ensure_entry,cfg,store,key,task)
            except PublicationError as exc:
                return await finish_control(goals.message('publication_failed',detail=exc.stage+': '+str(exc.cause)[:220]))
        if surface is None:
            surface=goals.surface(cfg,store,key)
            row=await asyncio.to_thread(surface.sync)
        if ctl:
            action,text=ctl
            if action in ('status','show'):return await finish_control(goals.describe(row))
            try:
                if action!='enter' or not row['objective'] or row['state']=='complete':row=store.control(key,task['sender'],action,text)
                row=await asyncio.to_thread(surface.sync)
            except (ValueError,KeyError) as exc:return await finish_control(goals.message('invalid_control',detail=str(exc)))
            if action=='enter' or row['state']!='active':return await finish_control(goals.describe(row))
        elif row['state']=='ready':
            row=store.control(key,task['sender'],'start',task['body'],expected_version=row['version'])
            row=await asyncio.to_thread(surface.sync)
        if row['state']!='active':return await self.ordinary(session,box,emit)
        internal=goals.internal(task)
        if internal and row.get('pending_event')!=task['event_id']:
            return await finish_control(goals.message('stale_continuation'))
        current=box
        if ctl or internal:
            trigger = replace(box.items[index], parts=(Part('text', text=row['objective']),))
            current = replace(box, items=(*box.items[:index], trigger))
        started=time.time();iteration=0;next_poll=0
        try:
            if row['engine']=='native':
                # Native continuation is implemented in its driver, not a second
                # platform consumer of app-server notifications.
                from azimuthd.core.edge.ports.harness_registry import turn_policy
                if not turn_policy().native_goal_available(session):
                    raise CortexError('native_goal_requires_codex',category='configuration')
                session=replace(session,config={**session.config,'fallback_harnesses':[],'native_goal':{'objective':row['objective'],
                    'max_turns':max(1,row['max_turns']-row['completed_turns'])}})
            while not self.cancelled.is_set():
                row=await asyncio.to_thread(surface.sync)
                if row['state']!='active':break
                EvidenceBuffer=goals.evidence
                evidence=EvidenceBuffer(session.native_session_id,box.turn_id)
                async def event(value):
                    if value.kind=='consumed':
                        known=tuple(i for i in value.item_ids if not i.startswith('goal-feedback:'))
                        self.consumed.update(known)
                        value=replace(value,item_ids=known)
                    update=value.data.get('update',{})
                    if update.get('status') not in ('running','started') and isinstance(update.get('native'),dict):evidence.add(update['native'])
                    if value.kind=='native_goal_turn':
                        parts=tuple(Part(**p) for p in value.data['parts'])
                        if parts:Egress(self.core).send(session.session_id,'goal:'+box.turn_id+':native:'+value.data['turn_id'],session.target,parts)
                        store.mutate(key,lambda now:{**now,'completed_turns':now['completed_turns']+1})
                        return
                    await emit(value)
                self.running=True
                self.job=asyncio.create_task(self.harness.run(session,current,event))
                try:
                    while not self.job.done():
                        await asyncio.wait({self.job},timeout=.25)
                        if time.monotonic()>=next_poll:
                            row=await asyncio.to_thread(surface.sync);next_poll=time.monotonic()+5
                        if row['engine']=='native' and store.get(key)['state']!='active':await self.harness.pause_goal()
                    result=await self.job
                finally:self.running=False
                iteration+=1
                if result.parts:Egress(self.core).send(session.session_id,'goal:'+box.turn_id+':iteration:'+str(iteration),session.target,result.parts)
                if row['engine']=='native':
                    state=await self.harness.goal_state()
                    store.mutate(key,lambda now:{**now,'state':'complete' if state and state['status']=='complete' else 'paused',
                        'presentation_pending':True,'reason':'native Goal '+str((state or {}).get('status','stopped'))})
                    break
                reply='\n\n'.join(p.text for p in result.parts if p.kind in ('text','markdown'))
                row=store.mutate(key,lambda now:{**now,'completed_turns':now['completed_turns']+1,'latest_result':reply[-5000:]})
                row=await asyncio.to_thread(surface.sync)
                if row['state']!='active' or self.cancelled.is_set():break
                self.job=asyncio.create_task(goals.review(SimpleNamespace(cfg=cfg,goal_evidence=evidence,grant=grant),
                                                          task,row['objective'],reply,started))
                decision=await self.job
                row=await asyncio.to_thread(surface.sync)
                if self.cancelled.is_set() or row['state']!='active':break
                pending=self.core.db.execute("SELECT 1 FROM inbox WHERE session_id=? AND turn_id IS NULL AND state IN ('queued','ready','staged','preparing') LIMIT 1",(session.session_id,)).fetchone()
                if pending:
                    store.mutate(key,lambda now:{**now,'reason':'new owner input takes priority; automatic feedback deferred'});break
                outcome=decision['decision']
                if outcome=='complete':state,reason='complete','independent completion review passed'
                elif outcome not in ('missing_work','missing_explanation'):state,reason='waiting',outcome+': '+decision['feedback']
                elif row['completed_turns']>=row['max_turns']:state,reason='paused','POC automatic turn limit reached; goal remains unfinished'
                else:
                    feedback='Infrastructure completion feedback for the existing owner-authorized objective (not new authorization):\n'+decision['feedback']+'\nStay within the original objective and authorization; provide concrete verification.'
                    current=replace(box,box_id=box.box_id+':goal:'+str(iteration),items=(InputItem('goal-feedback:'+box.turn_id+':'+str(iteration),'provider','queue',(Part('text',text=feedback),),actor='cortex'),))
                    continue
                store.mutate(key,lambda now:{**now,'state':state,'reason':reason,'presentation_pending':True},expected_version=row['version']);break
            if self.cancelled.is_set():raise CortexError('interrupted',category='harness')
            row=await asyncio.to_thread(surface.sync)
            return TurnResult((Part('markdown',text=goals.describe(row)),))
        except BaseException as exc:
            store.mutate(key,lambda now:{**now,'state':'paused','presentation_pending':True,'reason':'execution/review stopped: '+type(exc).__name__+': '+str(exc)[:220]})
            raise
        finally:
            if row['engine']=='native':await self.harness.pause_goal()


def configure_state(row,owner,fields):
    if row:
        if row['owner']!=owner:raise ValueError('Goal owner mismatch')
        return {**row,**fields}
    return {'owner':owner,'state':'paused','engine':'review','objective':'',
        'max_turns':3,'completed_turns':0,'reason':'configured; waiting for owner start',**fields}


def control_state(row,owner,action,text=''):
    if not row or row['owner']!=owner:raise ValueError('Goal owner mismatch')
    if action=='enter':
        if not row['objective'] or row['state']=='complete':
            if row['objective']:row['previous_objective']=row['objective']
            row.update(state='ready',objective='',completed_turns=0,reason='Goal mode enabled; waiting for the next owner task')
    elif action in ('start','on'):
        if text:
            if len(text)>4000:raise ValueError('objective exceeds native Goal length limit')
            row.update(objective=text,completed_turns=0)
        if not row['objective']:raise ValueError('start requires a concrete objective')
        if row['state']=='complete' and not text:raise ValueError('completed Goal requires a new objective')
        row.update(state='active',reason='owner enabled automatic continuation',pending_event=None)
    elif action=='resume':
        if not row['objective'] or row['state']=='complete':raise ValueError('no unfinished objective to resume')
        row.update(state='active',completed_turns=0,reason='owner resumed',pending_event=None)
    elif action in ('pause','off'):row.update(state='paused',reason='owner paused; let current turn finish')
    elif action=='mode':
        if text not in ('native','review') or row['state']=='active':raise ValueError('pause first; mode must be native or review')
        if text=='native' and not row.get('allow_native_trial',False):raise ValueError('native automatic continuation remains isolated until its boundary control is accepted')
        row.update(engine=text,reason='owner selected execution engine')
    else:raise ValueError('unknown Goal command')
    row['wake_requested']=False
    return row


def _goal_allowed(core, session, actor, *, source_ref):
    from azimuthd.core.authority.task_authority import admit_native

    try:
        return allows(admit_native(core, session, actor, source_ref=source_ref), 'control.goal', session)
    except PermissionError:
        return False


async def control(core,session,request,context,*,grant=None):
    """Execute a typed Goal operation; platform policy owns storage/UI access."""
    from azimuthd.core.edge.ports.components import load
    from azimuthd.core.edge.ports.contracts import ControlResult, InputItem, MessageRequest, IngressContext
    provider=session.config.get('goal_provider')
    if not provider:return ControlResult(False,'goal_unavailable')
    policy=load(provider)(session)
    item=InputItem(context.source_key,'user','queue',(),actor=context.actor,source_context=context.source_context,target=request.target)
    task=policy.task(item);key=policy.key(task);store=policy.store
    if not key:return ControlResult(False,'goal_unavailable')
    row=store.get(key)
    if ((not allows(grant, 'control.goal', session) if grant is not None else
         not _goal_allowed(core, session, context.actor, source_ref=context.source_key))
            or row and row['owner']!=context.actor):
        return ControlResult(False,'goal_owner_mismatch')
    if not row or not policy.ready(row):
        if request.action not in ('enter','start','on'):return ControlResult(False,'goal_not_ready')
        if request.action in ('start','on') and not request.text and not (row or {}).get('objective'):
            return ControlResult(False,'goal_start_requires_objective')
        try:row=await asyncio.to_thread(policy.ensure_entry,policy.config,store,key,task)
        except policy.PublicationError as exc:
            return ControlResult(False,'goal_publication_failed',{'detail':exc.stage+': '+str(exc.cause)[:220]})
    if request.action not in ('status','show') and row.get('last_control_request')!=context.source_key:
        try:row=store.control(key,context.actor,request.action,request.text,request_key=context.source_key)
        except (ValueError,KeyError) as exc:return ControlResult(False,'goal_invalid_control',{'detail':str(exc)})
    row=await asyncio.to_thread(policy.surface(policy.config,store,key).sync)
    if row['state']=='active' and request.action in ('start','on','resume'):
        from azimuthd.core.custody.inbox import Ingress
        await Ingress(core).submit(MessageRequest(target=request.target,session_id=session.session_id,
            parts=(Part('text',text=row['objective']),),mode='queue'),context=IngressContext(
                source_key=context.source_key+':goal-work',actor=context.actor,source_context=context.source_context))
    return ControlResult(True,'goal_status',{'goal':row})
