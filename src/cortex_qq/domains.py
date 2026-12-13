"""Native schedule/PR orchestration over Core and read-only source references."""
from cortex.egress import Egress
from dataclasses import asdict
import json
from pathlib import Path
import time

from cortex.contracts import Part,Session,Target
from cortex.scheduling import ScheduleCoordinator, DispatchResult
from cortex.source_events import admit
from cortex.task_trigger import taskbook_message
from cortex_qq.protocol.scheduling import QQScheduleAdapter
from .business_store import BusinessStore


class SourceDomain:
    def __init__(self,host,origin,config):
        self.host,self.origin,self.config=host,str(origin),config
        self.store=BusinessStore(host.core.path,self.origin,admission_open=lambda:not host.stopping,
                                 unscoped_reader=getattr(host, 'unscoped_business_reader', None))
        self.schedules=ScheduleCoordinator(self.store,dispatcher=self,notices=self,poll_interval_seconds=config.schedule_poll_interval_seconds)
        from cortex.extensions import ExtensionError, hook, require_component
        self.source_work, self.source_error = None, None
        try:
            module = require_component(getattr(host, 'root', {}), 'qq.source', required=bool(config.pr_workflow))
            if module:
                self.source_work = hook(module, 'qq.source', 'source_work')(self)
        except ExtensionError as exc:
            self.source_error = str(exc)

    async def start(self):
        if getattr(self.host,'stopping',False):return
        if not getattr(self.host,'root',{}).get('unified_scheduler'):
            await self.schedules.start()
        if self.source_work: await self.source_work.start()

    async def stop(self):
        await self.schedules.stop()
        if self.source_work: await self.source_work.stop()

    async def dispatch(self,wakeup):
        if getattr(self.host,'stopping',False):
            return DispatchResult.deferred()
        target=wakeup.target;runtime=self.host.runtimes.get(target.scope_id)
        if runtime is None:return DispatchResult.denied({'error_kind':'ScheduledPermissionUnavailable','error':'execution route is unavailable'})
        binding=runtime.config.bindings[target.scope_id]
        if (binding.is_public and not binding.schedules_enabled
                or not binding.accepts_sender(target.principal_id,runtime.config.authorized_senders)):
            return DispatchResult.denied({'error_kind':'ScheduledPermissionUnavailable','error':'execution route or creator permission is unavailable'})
        key='scheduled:'+self.origin+':'+wakeup.run_id
        context={'origin':'scheduled','provider':'calendar','event_id':wakeup.run_id,'origin_source':self.origin,
                 'scheduled_run_id':wakeup.run_id,'taskbook_ref':wakeup.plan_id,
                 'source_message_id':target.source_ref,'allow_silent':wakeup.execution_model=='ordinary_silent',
                 'metadata':{'plan_id':wakeup.plan_id,'scheduled_for':wakeup.scheduled_for,'source_ref':target.source_ref}}
        with self.host.core.tx():
            # A run linked by the old owner continues in that exact Inbox,
            # even if an imported task used a different input kind/identity.
            run=self.host.core.db.execute(
                "SELECT state,execution_task_id FROM qq_scheduled_runs WHERE origin_source=? AND run_id=?",
                (self.origin,wakeup.run_id),
            ).fetchone()
            if run is None or run['state']!='queued':
                return DispatchResult.deferred()
            if run['execution_task_id']:
                return DispatchResult.accepted()
            choice = dict(wakeup.model_choice) if wakeup.model_choice else None
            if runtime.route.get('session_mode')=='per_request':
                from dataclasses import replace
                session=runtime.ingress.session(key,source_context=context)
                if not self.host.core.active_turn(session.session_id):
                    if choice is not None:
                        from cortex.model_selection import apply_choice
                        session=apply_choice(replace(session,config={**session.config,'scheduled_isolated':True}),choice,bind=True)
                    else:
                        session=replace(session,config={**session.config,'scheduled_isolated':True})
                    self.host.core.put_session(session,default_mode=session.config.get('input_mode','steer'))
                    session=self.host.core.session(session.session_id)
            else:
                from dataclasses import replace
                from .bindings import build_subthread_session
                session=build_subthread_session(
                    self.host.core,
                    runtime.route,
                    runtime.config,
                    self.host.root,
                    f'sched-{wakeup.plan_id}',
                    model_choice=choice,
                    clear_model_choice=(choice is None),
                    title=wakeup.title,
                    source_context=context,
                )
                has_pending=self.host.core.db.execute(
                    "SELECT 1 FROM inbox WHERE session_id=? AND source_key!=? AND state IN ('preparing','queued','staged','processing') LIMIT 1",
                    (session.session_id,key)).fetchone() is not None
                same_inflight=self.host.core.db.execute(
                    "SELECT 1 FROM inbox WHERE session_id=? AND source_key=? LIMIT 1",
                    (session.session_id,key)).fetchone() is not None
                if not self.host.core.active_turn(session.session_id) and not has_pending and not same_inflight:
                    clean_cfg={
                        **session.config,
                        'native_sessions':{},
                        'scheduled_isolated':True,
                        'context_epoch_at':time.time(),
                    }
                    clean_cfg.pop('context_snapshot',None)
                    clean_cfg.pop('context_rebuild_request',None)
                    mode_row=self.host.core.db.execute('SELECT default_mode FROM sessions WHERE session_id=?',(session.session_id,)).fetchone()
                    self.host.core.put_session(replace(session,native_session_id=None,config=clean_cfg),
                        default_mode=mode_row[0] if mode_row else clean_cfg.get('input_mode','steer'))
                    session=self.host.core.session(session.session_id)
            item=admit(self.host.core,session.session_id,key,
                (Part('text',text=taskbook_message(wakeup.body,source_description='此前确认的计划任务书')),),
                source='qq.schedule',event_type='time.schedule.due',
                scope=Target('qq',target.scope_id),subject=wakeup.plan_id,
                occurred_at=wakeup.scheduled_for,
                payload={'run_id':wakeup.run_id,'plan_id':wakeup.plan_id,'scheduled_for':wakeup.scheduled_for},
                kind='automatic',legacy_kind='provider',actor='cortex:qq_schedule',
                target=session.target,source_context={**context,'schedule_principal':target.principal_id})
            if not self.store.link_scheduled_run_task(wakeup.run_id,item,db=self.host.core.db):
                raise RuntimeError('scheduled run lost its reserved Inbox link')
        self.host.watch(item)
        return DispatchResult.accepted()

    def notice_session(self,group):
        runtime=self.host.runtimes[str(group)];binding=runtime.config.bindings[str(group)]
        sid='qq:'+str(group)+':service-notifications'
        state_dir=Path(self.host.root.get('state_dir',binding.workspace))
        session=Session(sid,Target('qq',str(group)),str(binding.workspace),binding.agent,None,
            {'public':binding.is_public,'ephemeral':True,'presentation_only':True,'native_binding_authority':'cortex',
             'renderer_url':binding.markdown_service_url or self.host.root.get('renderer_url'),
             'artifact_dir':str(state_dir/'artifacts'/sid.replace('/','_'))})
        self.host.core.put_session(session);return session

    async def send(self,notice):
        scope=str(notice.target.scope_id)
        runtime=self.host.runtimes.get(scope)
        binding=runtime.config.bindings[scope] if runtime is not None else None
        if binding is not None and (binding.is_public or binding.is_semi_public):
            # Scheduler diagnostics name plans and failure causes. Public and
            # semi-public groups have an audience beyond the plan creator, so
            # keep the notice in the service journal instead of the group.
            self.store.event('schedule.notice_suppressed_public',
                {'run_id':notice.run_id,'kind':notice.kind,'group_id':scope})
            return
        message,_=QQScheduleAdapter._render(notice)
        session=self.notice_session(scope)
        Egress(self.host.core).send(session.session_id,'schedule-notice:'+self.origin+':'+notice.run_id+':'+notice.kind,
            session.target,(Part('text',text=message),))

    @staticmethod
    def receipt(core,delivery_id,group):
        delivery=core.delivery(delivery_id)
        if delivery['state']!='delivered':return None
        for row in core.db.execute('SELECT receipt FROM delivery_parts WHERE delivery_id=? ORDER BY ordinal',(delivery_id,)):
            receipt=json.loads(row[0]);mid=receipt.get('message_id') or next((p.get('message_id') for p in receipt.get('messages',[]) if p.get('message_id')),None)
            if mid:return {'status':'ok','outcome':'confirmed','message_id':str(mid),'target_group_id':str(group),'delivery_id':delivery_id}
        return None
