"""Native schedule/PR orchestration over Core and read-only source references."""
from azimuthd.core.custody.outbox import Egress
from dataclasses import replace
import json
import logging
from pathlib import Path
import time

from azimuthd.core.authority.grant import Audience
from azimuthd.core.authority.task_authority import grant_for_task
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.events.scheduling.models import model_choice_from_record
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.events.scheduling import ScheduleCoordinator, DispatchResult
from azimuthd.core.custody.inbox.source_events import admit
from azimuthd.core.events.scheduling.task_trigger import taskbook_message
from azimuthd.surfaces.qq.gateway.protocol.scheduling import QQScheduleAdapter
from azimuthd.surfaces.qq.product.business_store import BusinessStore
from azimuthd.surfaces.qq.product.plan_authority import (
    PlanCaller, bound_task, capture, version_grant,
)


log = logging.getLogger(__name__)


class SourceDomain:
    def __init__(self,host,origin,config):
        self.host,self.origin,self.config=host,str(origin),config
        self.store=BusinessStore(host.core.path,self.origin,admission_open=lambda:not host.stopping,
                                 unscoped_reader=getattr(host, 'unscoped_business_reader', None))
        self.schedules=ScheduleCoordinator(self.store,dispatcher=self,notices=self,poll_interval_seconds=config.schedule_poll_interval_seconds)
        from azimuthd.core.capabilities.plugins.extensions import ExtensionError, hook, require_component
        self.source_work, self.source_error = None, None
        try:
            module = require_component(getattr(host, 'root', {}), 'qq.source', required=bool(config.pr_workflow))
            if module:
                self.source_work = hook(module, 'qq.source', 'source_work')(self)
        except ExtensionError as exc:
            self.source_error = str(exc)

    async def start(self):
        if getattr(self.host,'stopping',False):return
        scheduler = getattr(self.host, 'root', {}).get('unified_scheduler')
        if not scheduler:
            await self.schedules.start()
        elif (recurrence := scheduler.get('recurring') or {}).get('config'):
            try:
                self._migrate_recurring(recurrence['config'])
            except (OSError, ValueError, KeyError):
                log.exception('Unable to migrate the configured QQ recurring series')
        if self.source_work: await self.source_work.start()

    async def stop(self):
        await self.schedules.stop()
        if self.source_work: await self.source_work.stop()

    def _migrate_recurring(self, config_path):
        """Enroll the retained versions that the installed local series refers to.

        The minute callback operates off the host configuration on a different
        connection. It must not infer authority from the actor string in that
        configuration; take the legacy version through native admission here.
        """
        config = json.loads(Path(config_path).read_text())
        if config['origin_source'] != self.origin:
            return
        group = str(config['group_id'])
        runtime = self.host.runtimes.get(group)
        if runtime is None:
            return
        core = self.host.core
        with core.tx():
            for plan_id in config['plans'].values():
                row = core.db.execute("""SELECT p.group_id,p.creator_id,b.* FROM qq_scheduled_tasks p
                    JOIN qq_scheduled_taskbooks b ON b.origin_source=p.origin_source AND b.plan_id=p.plan_id
                                                 AND b.version=p.active_version
                    WHERE p.origin_source=? AND p.plan_id=? AND p.group_id=? AND p.creator_id=?""",
                    (self.origin, plan_id, group, str(config['actor']))).fetchone()
                if row is None or bound_task(core.db, self.origin, plan_id, row['version']) is not None:
                    continue
                basis = runtime.ingress.session('schedule-migration', persist=False)
                try:
                    cap = version_grant(core, core.db, basis, self.origin, row, row)
                except PermissionError:
                    continue
                if cap.allows('self_schedule', f'qq:{group}'):
                    capture(core, core.db, self.origin, plan_id, row['version'],
                            f'qq:{group}', cap, row['confirmed_message_id'])

    def schedule_caller(self, task, grant, *, management_scope):
        group = str(task['group_id'])
        key = task.get('_session_id')
        runtime = self.host.runtimes[group]
        session = (self.host.core.session(key) if key else
                   runtime.ingress.session('schedule-management', persist=False))
        actor = grant.prompt_profile.actor
        principal = actor.removeprefix('qq:')
        return PlanCaller(task_id=task['task_id'], scope_id=group,
                          principal_id=principal, source_ref=task['source_message_id'],
                          grant=grant, core=self.host.core, session=session,
                          management_scope=management_scope,
                          revalidate=(lambda: self.host.require_current(task)) if task.get('_lease_token') else None)

    async def dispatch(self, wakeup):
        if getattr(self.host, 'stopping', False):
            return DispatchResult.deferred()
        core = self.host.core
        key = 'scheduled:' + self.origin + ':' + wakeup.run_id
        with core.tx():
            # Read the reserved version and its authority in the same
            # transaction as Inbox admission. A newer draft/activation
            # cannot change an already claimed version's body or author.
            row = core.db.execute("""SELECT r.execution_task_id,r.taskbook_version,r.scheduled_for,
                       p.group_id,p.creator_id,b.*
                FROM qq_scheduled_runs r
                JOIN qq_scheduled_tasks p USING(origin_source,plan_id)
                JOIN qq_scheduled_taskbooks b ON b.origin_source=r.origin_source
                     AND b.plan_id=r.plan_id AND b.version=r.taskbook_version
                WHERE r.origin_source=? AND r.run_id=? AND r.plan_id=? AND r.state='queued'""",
                (self.origin, wakeup.run_id, wakeup.plan_id)).fetchone()
            if row is None:
                return DispatchResult.deferred()
            if row['execution_task_id']:
                return DispatchResult.accepted()
            group, plan_id = str(row['group_id']), row['plan_id']
            runtime = self.host.runtimes.get(group)
            if runtime is None:
                return self._permission_unavailable()
            target = Target('qq', group)
            field = f'qq:{group}'
            context = {'origin':'scheduled','provider':'calendar','event_id':wakeup.run_id,
                       'origin_source':self.origin,'scheduled_run_id':wakeup.run_id,'taskbook_ref':plan_id,
                       'source_message_id':row['confirmed_message_id'],
                       'allow_silent':row['execution_model']=='ordinary_silent',
                       'metadata':{'plan_id':plan_id,'scheduled_for':row['scheduled_for'],
                                   'source_ref':row['confirmed_message_id']}}
            basis = runtime.ingress.session(key, source_context=context, persist=False)
            try:
                cap = version_grant(core, core.db, basis, self.origin, row, row)
                authority = bound_task(core.db, self.origin, plan_id, row['version'])
                if authority is None:
                    authority = capture(core, core.db, self.origin, plan_id, row['version'],
                                        field, cap, row['confirmed_message_id'])
                grant = grant_for_task(core, basis, authority)
                if not grant.allows('self_schedule', field):
                    return self._permission_unavailable()
            except PermissionError:
                return self._permission_unavailable()
            choice = model_choice_from_record(dict(row)) if grant.allows('control.model', field) else None
            session = self._scheduled_session(runtime, key, plan_id, row['title'], context, choice)
            item = admit(core, session.session_id, key,
                (Part('text', text=taskbook_message(row['body'], source_description='此前确认的计划任务书')),),
                source='qq.schedule',event_type='time.schedule.due',
                scope=target,subject=plan_id,occurred_at=row['scheduled_for'],
                payload={'run_id':wakeup.run_id,'plan_id':plan_id,'scheduled_for':row['scheduled_for']},
                kind='automatic',legacy_kind='provider',actor='cortex:qq_schedule',
                target=session.target,source_context={**context,'task_authority_id':authority.task_id})
            if not self.store.link_scheduled_run_task(wakeup.run_id,item,db=core.db):
                raise RuntimeError('scheduled run lost its reserved Inbox link')
        self.host.watch(item)
        return DispatchResult.accepted()

    @staticmethod
    def _permission_unavailable():
        return DispatchResult.denied({'error_kind':'ScheduledPermissionUnavailable',
                                      'error':'execution route or creator permission is unavailable'})

    def _scheduled_session(self, runtime, key, plan_id, title, context, choice):
        core = self.host.core
        if runtime.route.get('session_mode')=='per_request':
            from azimuthd.core.policy.models.model_selection import apply_choice
            session = runtime.ingress.session(key, source_context=context)
            if not core.active_turn(session.session_id):
                session = replace(session,config={**session.config,'scheduled_isolated':True})
                if choice is not None:
                    session = apply_choice(session,choice,bind=True)
                core.put_session(session,default_mode=session.config.get('input_mode','steer'))
                session = core.session(session.session_id)
            return session

        from azimuthd.surfaces.qq.product.bindings import build_subthread_session
        from azimuthd.core.custody.inbox.surface_ledger import admitted_input_id, default_input_mode, other_pending_input
        session = build_subthread_session(core, runtime.route, runtime.config, self.host.root, f'sched-{plan_id}',
                                          model_choice=choice, clear_model_choice=(choice is None),
                                          title=title, source_context=context)
        if (not core.active_turn(session.session_id) and not other_pending_input(core, session.session_id, key)
                and admitted_input_id(core, session.session_id, key) is None):
            clean_cfg = {**session.config,'native_sessions':{},'scheduled_isolated':True,'context_epoch_at':time.time()}
            clean_cfg.pop('context_snapshot',None)
            clean_cfg.pop('context_rebuild_request',None)
            core.put_session(replace(session,native_session_id=None,config=clean_cfg),
                default_mode=default_input_mode(core, session.session_id, default=clean_cfg.get('input_mode','steer')))
            session = core.session(session.session_id)
        return session

    def notice_session(self,group):
        runtime=self.host.runtimes[str(group)];binding=runtime.config.bindings[str(group)]
        sid='qq:'+str(group)+':service-notifications'
        state_dir=Path(self.host.root.get('state_dir',binding.workspace))
        session=Session(sid,Target('qq',str(group)),str(binding.workspace),binding.agent,None,
            {'access':configured_field_access(runtime.route),'ephemeral':True,'presentation_only':True,'native_binding_authority':'cortex',
             'renderer_url':binding.markdown_service_url or self.host.root.get('renderer_url'),
             'artifact_dir':str(state_dir/'artifacts'/sid.replace('/','_'))})
        self.host.core.put_session(session);return session

    async def send(self,notice):
        scope=str(notice.target.scope_id)
        runtime=self.host.runtimes.get(scope)
        if runtime is None:
            return
        if configured_field_access(runtime.route) != Audience.PRIVATE:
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
        from azimuthd.core.custody.inbox.surface_ledger import ordered_delivery_receipts
        for raw in ordered_delivery_receipts(core, delivery_id):
            receipt=json.loads(raw);mid=receipt.get('message_id') or next((p.get('message_id') for p in receipt.get('messages',[]) if p.get('message_id')),None)
            if mid:return {'status':'ok','outcome':'confirmed','message_id':str(mid),'target_group_id':str(group),'delivery_id':delivery_id}
        return None
