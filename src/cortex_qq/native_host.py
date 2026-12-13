"""Native multi-group QQ host: routes, admission, business and IM presentation.

There is no AgentController, AuditStore, native worker or status projection in
this process. Stopping it leaves all Core workers and accepted deliveries alive.
"""
from cortex.egress import Egress
import asyncio
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import os
import time

from fastapi import FastAPI,HTTPException,Request
from cortex.contracts import Part,Target
from cortex.egress.ledger_retry import retry_sqlite_write
from cortex.runtime.host import BaseNativeHost
from cortex.store import ACTIVE_TURN_STATES, LIVE_INBOX_STATES, Store
from cortex.ingress.messages import media_recovery
from .business_migration import BusinessMigration
from .business_store import BusinessStore
from .configuration import parse_route
from .domains import SourceDomain
from .ingress import QQIngress,QQReliableIntake
from .media import MediaAdapter
from .transport_pool import QQTransportPool

log=logging.getLogger(__name__)


@dataclass
class Runtime:
    route:dict
    config:object
    ingress:object
    media:object
    gateway:object
    tasks:list
    protocol:object=None
    capabilities:object=None
    receiver:object=None


class NativeHost(BaseNativeHost):
    def __init__(self,root,scope):
        self.scope=scope;self.initialize_runtime(root,Store(root['db_path']))
        self.runtimes={};self.domains={};self.stopping=False;self.route_retry=False;self.tasks=[];self.indicators=None;self.activity_providers={};self.activity_groups={};self.onebot_ws=None
        self.applied_routes_mtime_ns=None
        self.admitting=set()
        self.transport_pool = QQTransportPool()
        from .business_store import SharedUnscopedReader
        self.unscoped_business_reader = SharedUnscopedReader(self.core.path)
        self._reload_lock=asyncio.Lock()
        self._schedule_lock=asyncio.Lock()
        self._schedule_due={}
        self.migration=BusinessMigration(self.core)
        self.app=self.build_app()

    def watch(self,item):
        if self.indicators:self.indicators.watch(item)

    def intake_failed(self,group,exc):
        from .provider import exception_detail
        receiver=self.runtimes[group].receiver
        self.core.incident('qq-intake:'+group,{**exception_detail(exc),
            'phase':(receiver.failure or {}).get('phase',receiver.phase),'reporter_path':__file__})

    def intake_polled(self,group,result):
        """A validated poll recovers transport, not failed event admission."""
        row=self.core.db.execute('SELECT code,detail FROM incidents WHERE incident_key=? AND resolved IS NULL',
            ('qq-intake:'+group,)).fetchone()
        if row is None:return
        from cortex.egress.retry_observer import transport_error_name
        phase=json.loads(row['detail']).get('phase')
        timeout=result['status']=='timeout'
        if phase in {'subscribe','poll'}:
            pass
        elif phase=='ack':
            # Gateway retains an event until durable admission and ACK. An empty
            # poll therefore proves the ACK whose response was lost committed;
            # a redelivered event still needs its own validated ACK.
            if not timeout or not transport_error_name(row['code']):return
        elif phase is None:
            # Before phase reporting, HTTP transport exceptions could arise at
            # subscribe, poll or ACK. A valid empty poll also proves there is no
            # pending matching event: Gateway retains it until durable admission
            # and ACK. An event response alone cannot establish that fact.
            if not timeout or not transport_error_name(row['code']):return
        else:
            return
        self.core.resolved('qq-intake:'+group,{'functional_check':'existing_consumer_validated_gateway_poll',
            'result':'passed','poll_status':result['status'],'consumer_id':result['consumer_id'],
            'previous_failure_phase':phase or 'legacy_transport','checked_at':time.time()})

    def intake_health(self):
        return {gid:runtime.receiver.health() for gid,runtime in self.runtimes.items()
                if getattr(runtime,'receiver',None) is not None}

    def spawn(self,coroutine,*,name,persistent=True,drain=False):
        task=asyncio.create_task(coroutine,name=name)
        task.qq_persistent=persistent
        task.qq_drain=drain
        if persistent:task.add_done_callback(self.loop_finished)
        return task

    def loop_finished(self,task):
        if self.stopping or task.cancelled() or not getattr(task,'qq_persistent',True):return
        error=task.exception()
        detail={'code':type(error).__name__ if error else 'loop_stopped',
            'detail':str(error) if error else 'persistent loop returned without shutdown',
            'loop':task.get_name(),'scope':self.scope,'reporter_path':__file__}
        log.error('QQ persistent loop exited: %s',task.get_name(),
            exc_info=(type(error),error,error.__traceback__) if error else None)
        try:self.core.incident('qq-loop:'+self.scope+':'+task.get_name(),detail)
        except Exception:log.exception('Could not persist QQ loop failure: %s',task.get_name())

    def current_task(self,task_id,group=None,*,required=True):
        row=self.core.db.execute("""SELECT i.* FROM inbox i LEFT JOIN imports m ON m.dest_id=i.item_id
            AND m.kind IN ('input','live-input') JOIN turns t ON t.turn_id=i.turn_id
            WHERE (i.item_id=? OR m.source_id=? OR i.turn_id=?) AND t.state='running' AND i.state='processing'
            ORDER BY i.created LIMIT 1""",(task_id,task_id,task_id)).fetchone()
        if row:
            runtime,domain,task=self.task_for_turn(row['session_id'],row['turn_id'],item_id=row['item_id'])
            if group and str(task['group_id'])!=str(group):raise HTTPException(403,detail='bound_group_mismatch')
            return runtime,domain,task
        if required:raise HTTPException(409,detail='task is no longer active')
        return None

    def task_for_turn(self,session_id,turn_id,*,item_id=None,member_preference=False):
        turn=self.core.db.execute("SELECT * FROM turns WHERE session_id=? AND turn_id=? AND state='running'",(session_id,turn_id)).fetchone()
        if not turn:raise HTTPException(409,detail='task is no longer active')
        if member_preference:
            # Check against the active inbox, including newly consumed steers.
            # An older prompt must not silently act as the newest speaker.
            rows = self.core.db.execute(
                "SELECT * FROM inbox WHERE turn_id=? AND state='processing' "
                "ORDER BY created DESC,rowid DESC LIMIT 2", (turn_id,),
            ).fetchall()
            row = rows[0] if rows else None
            if row and (item_id != row['item_id'] if item_id is not None else len(rows) > 1):
                raise HTTPException(409, detail='use source_item_id from the current consumed QQ input')
        else:
            row = self.core.db.execute(
                "SELECT * FROM inbox WHERE turn_id=? AND state='processing' AND (? IS NULL OR item_id=?) "
                "ORDER BY created,rowid LIMIT 1", (turn_id,item_id,item_id),
            ).fetchone()
        if row is None:raise HTTPException(409,detail='native consumption is not yet confirmed')
        session=self.core.session(session_id);runtime=self.runtimes.get(session.target.channel)
        if runtime is None:raise HTTPException(404,detail='QQ route is unavailable')
        context=json.loads(row['source_context'] or '{}')
        origin=context.get('origin_source') or runtime.route['archive_source']
        domain=self.domains.get(origin)
        if domain is None:raise HTTPException(404,detail='business source is unavailable')
        alias=self.core.db.execute("SELECT source_id FROM imports WHERE source=? AND kind IN ('input','live-input') AND dest_id=? ORDER BY kind LIMIT 1",(origin,row['item_id'])).fetchone()
        task=domain.store.get_task(alias[0] if alias else row['item_id'])
        if task is None:raise HTTPException(404,detail='task identity is unavailable')
        return runtime,domain,{**task,'_session_id':session_id,'_turn_id':turn_id,'_item_id':row['item_id'],
                               '_observation': bool(session.config.get('observation') or row['kind']=='observation'),
                               '_input_kind': row['kind']}

    async def configure(self, *, activate_receivers=False):
        if self.stopping:raise HTTPException(503,detail="qq_host_draining")
        self.routes.reload()
        from .bindings import resolved_route
        from .capabilities import Capabilities
        from .configuration import ensure_route_dirs
        from cortex_qq.protocol.client import QQClient

        entries={gid: resolved_route(self.routes, gid, route)
                 for gid, route in self.routes.qq_groups(scope=self.scope).items()}
        if self.routes.last_error:
            raise ValueError(self.routes.last_error)
        parsed_mtime_ns=self.routes._mtime_ns
        configs={gid:parse_route(route,self.root) for gid,route in entries.items()}
        source_configs={}
        source_groups={}
        for gid,cfg in configs.items():
            origin=entries[gid]['archive_source']
            source_groups.setdefault(origin,gid)
            if origin not in source_configs:source_configs[origin]=cfg
            else:
                prior=source_configs[origin]
                source_configs[origin]=prior.model_copy(update={'bindings':{**prior.bindings,**cfg.bindings},
                    'pr_workflow':cfg.pr_workflow or prior.pr_workflow})

        # A candidate owns only newly allocated resources. Existing runtimes
        # are reusable only if their route AND source domain are unchanged.
        domains={}
        for origin,cfg in source_configs.items():
            old=self.domains.get(origin)
            domains[origin]=old if old and old.config==cfg else SourceDomain(self,origin,cfg)
        runtimes={}
        staged={}
        media_adapters=[]
        discarded_tasks=[]
        try:
            for gid,route in entries.items():
                origin=route['archive_source']
                domain=domains[origin]
                old=self.runtimes.get(gid)
                same_route=old is not None and old.route==route
                if same_route and domain is self.domains.get(origin):
                    runtimes[gid]=old
                    continue
                if route.get('_schema_v3') and not same_route:
                    ensure_route_dirs(route)
                cfg=configs[gid]
                media=MediaAdapter.from_config(cfg.model_dump(mode='json'),
                    artifact_dir=str(Path(self.root['state_dir'])/'inbound-media'),transport_pool=self.transport_pool)
                media_adapters.append(media)
                ingress=QQIngress(self.core,None,prepare_media=media.prepare,prepare_immediately=False,
                    bot_user_id=cfg.bot_qq_id,route=route,config=cfg,root=self.root)
                # Track full in-flight admission, including media/ASR, without
                # changing source custody or creating another queue.
                async def receive(envelope, original=ingress.receive):
                    async with self.admission_scope():return await original(envelope)
                ingress.receive=receive
                runtime=Runtime(route,cfg,ingress,media,media.qq,[])
                runtime.protocol=QQClient(runtime.gateway.base_url,domain.store,
                    client=runtime.gateway.client,headers=runtime.gateway.headers,
                    requests_per_minute=cfg.qq_gateway_rate_limit_per_minute,stall_seconds=cfg.qq_gateway_stall_seconds)
                runtime.capabilities=Capabilities(self,runtime,domain)
                staged[gid]=runtimes[gid]=runtime
            groups,providers,indicators=self.prepare_activity(runtimes)

            def commit():
                if self.stopping:raise HTTPException(503,detail="qq_host_draining")
                if not staged:return
                try:
                    # Session creation uses nested savepoints, not a separate
                    # commit. A later conflict rolls back every candidate row.
                    with self.core.tx():
                        for runtime in staged.values():
                            if runtime.route.get('session_mode')=='persistent':
                                runtime.ingress.session('route-startup')
                        for origin,domain in domains.items():
                            if domain is not self.domains.get(origin):
                                self.migration.source_if_present(origin,source_groups[origin],
                                    migrate_extension=getattr(domain.source_work,'migrate',None))
                        if activate_receivers:
                            for gid,runtime in staged.items():
                                self._start_receiver(gid,runtime,domains)
                except BaseException:
                    # Do not let a task run on a rejected candidate, including
                    # while a busy SQLite commit is waiting to retry.
                    discarded_tasks.extend(self._cancel_receivers(staged.values()))
                    raise
            await retry_sqlite_write(self.core,commit)
        except BaseException:
            await self._close_route_resources(discarded_tasks,media_adapters)
            raise

        retired=[old for gid,old in self.runtimes.items() if old is not runtimes.get(gid)]
        retired_domains=[old for origin,old in self.domains.items() if old is not domains.get(origin)]
        # No await between commit and publication. Readers see the old route
        # until its fully prepared replacement is installed.
        self.runtimes,self.domains=runtimes,domains
        self.applied_routes_mtime_ns=parsed_mtime_ns
        self.activity_groups.clear();self.activity_groups.update(groups)
        self.activity_providers.clear();self.activity_providers.update(providers)
        self.indicators=indicators
        retired_tasks=self._cancel_receivers(retired)
        await self._close_route_resources(retired_tasks+discarded_tasks,[r.media for r in retired],retired_domains)
        self.indicators.settings.set_targets(groups)
        return {'groups':sorted(self.runtimes),'sources':len(self.domains)}

    @staticmethod
    def _cancel_receivers(runtimes):
        tasks=[]
        for runtime in runtimes:
            tasks.extend(runtime.tasks)
            for task in runtime.tasks:
                task.qq_persistent=False
                task.cancel()
            runtime.tasks.clear()
        return tasks

    @staticmethod
    async def _close_route_resources(tasks,media,domains=()):
        async def close_media():
            try:
                if tasks:await asyncio.gather(*tasks,return_exceptions=True)
            finally:
                results=await asyncio.gather(*(adapter.close() for adapter in media),return_exceptions=True)
                for result in results:
                    if isinstance(result,Exception):log.error('QQ route media cleanup failed',exc_info=result)
        if domains:
            results=await asyncio.gather(*(domain.stop() for domain in domains),close_media(),return_exceptions=True)
            for result in results:
                if isinstance(result,Exception):log.error('QQ route cleanup failed',exc_info=result)
        else:
            await close_media()

    def prepare_activity(self,runtimes):
        from .provider import QQProvider
        groups,providers={},{}
        for gid,runtime in runtimes.items():
            group_cfg=runtime.config.bindings[gid].model_dump(mode='json')
            group_cfg['public'] = runtime.route.get('access') == 'public'
            group_cfg['model_roles'] = runtime.route.get('model_roles')
            for opt in ('qq_thread_mode','coordinator_slack_channel','progress_box_interval_seconds',
                        'progress_box_render_image','codex_home','agy_home'):
                if runtime.route.get(opt) is not None:
                    group_cfg[opt]=runtime.route[opt]
            groups[gid]=group_cfg
            providers[gid]=QQProvider(runtime.gateway,bot_user_id=runtime.config.bot_qq_id)
        indicators=self.indicators
        if indicators is None:
            from .activity import QQActivity
            indicators=QQActivity(
                self.core,
                self.activity_providers,
                self.activity_groups,
                renderer_url=self.root.get('renderer_url'),
                state_dir=self.root.get('state_dir'),
                model_config=self.root,
            )
        return groups,providers,indicators

    async def start(self):
        await self.configure(activate_receivers=True)
        from cortex.egress.activity_client import consume
        self.tasks.extend([self.spawn(self.indicators.run(),name='qq-indicators'),
            self.spawn(consume(self.root.get('api_base_url','http://127.0.0.1:18184'),self.indicators,self._stop_event,
                credential_config=self.root,
                reconnect_grace_seconds=self.root.get('activity_reconnect_grace_seconds'),
                on_error=lambda error:self.core.incident('qq-activity:'+self.scope,{'code':type(error).__name__,'detail':str(error)}),
                on_recovered=lambda:self.core.resolved('qq-activity:'+self.scope,{'functional_check':'activity_snapshot_received_and_applied','result':'passed'})),name='qq-activity-stream')])
        for domain in self.domains.values():await domain.start()
        from .voice import Writeback
        self.tasks.append(self.spawn(Writeback(self).run(),name='qq-voice-writeback'))
        # Source custody belongs to cortex-qq-listener, not this mutable business
        # host. Gateway retains events while this host/Core is down for updates.
        self.tasks.append(self.spawn(self.reload_loop(),name='qq-routes-reload'))
        self.started_at=time.time()
        self._reconcile_loop_incidents()

    def _reconcile_loop_incidents(self):
        started_at=getattr(self,'started_at',0)
        if not started_at or self.stopping:return
        live={t.get_name() for t in self.tasks if not t.done()}
        for runtime in self.runtimes.values():
            live.update(t.get_name() for t in runtime.tasks if getattr(t,'qq_persistent',False) and not t.done())
        for name in live:
            key='qq-loop:'+self.scope+':'+name
            row=self.core.db.execute('SELECT last_seen FROM incidents WHERE incident_key=? AND resolved IS NULL',(key,)).fetchone()
            if row is not None and row['last_seen']<started_at:
                with self.core.tx():
                    self.core.resolved(key,{'functional_check':'qq_persistent_loop_running','result':'passed','scope':self.scope,'loop':name,'pid':os.getpid()})

    def _start_receiver(self,gid,runtime,domains):
        route,cfg=runtime.route,runtime.config;binding=cfg.bindings[gid]
        if binding.mobile_presence:
            from .mobile import consume
            runtime.tasks.append(self.spawn(consume(self,runtime),name='qq-mobile:'+gid,drain=True))
        else:
            identity=route.get('reliable_consumer_id');channel=route.get('reliable_consumer_channel')
            if not identity or not channel:raise ValueError('existing reliable consumer identity is missing: '+gid)
            modes=route.get('subscription_modes') or binding.subscription_modes
            receiver=QQReliableIntake(runtime.gateway,runtime.ingress,consumer_id=identity,group_id=gid,channel=channel,
                reconnect_grace_seconds=self.root.get('qq_intake_reconnect_grace_seconds'),
                modes=modes,actors=[str(cfg.bot_qq_id)] if list(modes)==['at'] else [],on_admitted=self.watch,
                on_error=lambda exc,group=gid:self.intake_failed(group,exc),
                on_polled=lambda result,group=gid:self.intake_polled(group,result),
                on_recovered=lambda item,group=gid:self.core.resolved('qq-intake:'+group,
                    {'functional_check':'gateway_event_admitted_and_callback_applied','result':'passed','item_id':item}))
            runtime.receiver=receiver
            runtime.tasks.append(self.spawn(receiver.run(self._stop_event),name='qq-intake:'+gid,drain=True))
        runtime.tasks.append(self.recovery_task(runtime.ingress,self._stop_event,name='qq-media:'+gid,drain=True))
        from cortex.extensions import ExtensionError, hook, require_component
        runtime.extension_error = None
        try:
            module = require_component(getattr(self, 'root', {}), 'qq.runtime', required=bool(route.get('repost_image_enabled')))
            if module:
                hook(module, 'qq.runtime', 'start_tasks')(self, runtime)
        except ExtensionError as exc:
            runtime.extension_error = str(exc)
            log.error('%s', exc)
        if binding.archives_history_images:
            from cortex_qq.protocol.history_images import HistoryImageArchive
            from .ancillary import archive_live,archive_backfill
            archive=HistoryImageArchive(cfg,domains[route['archive_source']].store)
            runtime.tasks.append(self.spawn(archive_live(self,runtime,archive),name='qq-history-images:'+gid))
            runtime.tasks.append(self.spawn(archive_backfill(self,runtime,archive),name='qq-history-backfill:'+gid,persistent=False))

    async def _apply_route_reload(self):
        try:
            result=await self.configure(activate_receivers=True)
            if self.stopping:raise HTTPException(503,detail='qq_host_draining')
            for domain in self.domains.values():await domain.start()
            self.core.resolved('qq-routes:'+self.scope,{'functional_check':'routes_configured_and_receivers_started','result':'passed'})
            self.route_retry=False
            return result
        except Exception as exc:
            if not self.stopping:
                self.route_retry=True
                self.core.incident('qq-routes:'+self.scope,{'code':'route_update_failed','detail':str(exc)})
            raise

    async def reload_loop(self):
        while not self.stopping:
            try:
                async with self._reload_lock:
                    self.routes.reload()
                    # Model/session readers also refresh RouteTable. Compare
                    # with the activated generation, not who parsed it first.
                    if self.routes._mtime_ns != self.applied_routes_mtime_ns or self.route_retry:
                        try:
                            await self._apply_route_reload()
                        except Exception:
                            pass  # Incident recorded; retry this candidate on the next tick.
                self._reconcile_loop_incidents()
            except asyncio.CancelledError:raise
            except Exception as exc:
                self.route_retry=True
                self.core.incident('qq-routes:'+self.scope,{'code':'route_update_failed','detail':str(exc)})
            await asyncio.sleep(2)

    def begin_drain(self):
        self.stopping=True
        for domain in self.domains.values():
            if domain.source_work: domain.source_work.drain()

    async def drain(self):
        self.begin_drain()
        # Keep transport admission alive while background reviews finish.
        # Freeze new background work, then stop polling for the short handoff.
        for domain in list(self.domains.values()):await domain.stop()
        self._stop_event.set()
        # Recovery finishes its current media batch; HTTP drain is uvicorn-owned.
        draining=[task for runtime in self.runtimes.values() for task in runtime.tasks
                  if getattr(task,'qq_drain',False)]
        if draining:await asyncio.gather(*draining,return_exceptions=True)
        await self.drain_admissions()

    async def stop(self):
        await self.drain()
        if self.indicators:self.indicators.stop.set()
        await self.cancel_tasks(self.tasks)
        for runtime in self.runtimes.values():
            for task in runtime.tasks:task.cancel()
            await asyncio.gather(*runtime.tasks,return_exceptions=True);await runtime.media.close()
        self.unscoped_business_reader.close()
        self.core.close()

    def build_app(self):
        app=FastAPI(title='Cortex native QQ '+self.scope)
        if self.root.get('qq_'+self.scope+'_http_socket'):
            from cortex.runtime.sockets import LocalUnixTransport
            app.add_middleware(LocalUnixTransport)
        self._stop_event=asyncio.Event()
        from .ancillary import install_registry
        install_registry(app,self)
        from .compatibility import install
        install(app,self)
        @app.get('/health')
        async def health():
            intake=self.intake_health()
            from .listener import read_health
            onebot=read_health(self.root) if self.scope=='private' else None
            degraded=bool(self.failed_loops() or any(p['state']=='degraded' for p in intake.values()) or (onebot and onebot['state']=='degraded'))
            return {'status':'degraded' if degraded else 'ok',
                'failed_loops':self.failed_loops(),'failed_loop_errors':self.failed_loop_errors(),'scope':self.scope,'pid':os.getpid(),'loaded_generation':self.root.get('_loaded_generation'),
                'groups':sorted(self.runtimes),'intake':intake,'onebot_ws':onebot,'mounted_configs':0,'audit_writers':0,'routes_mtime_ns':self.applied_routes_mtime_ns}
        @app.get('/groups/{group_id}/health')
        async def group_health(group_id:str):
            if group_id not in self.runtimes:raise HTTPException(404,detail='group_not_mounted')
            failed=self.failed_loops(group_id)
            intake=self.intake_health().get(group_id)
            runtime = self.runtimes[group_id]
            route = runtime.route
            domain = self.domains.get(route['archive_source'])
            errors = [error for error in (getattr(runtime, 'extension_error', None),
                      getattr(runtime.capabilities, 'component_error', None), getattr(domain, 'source_error', None)) if error]
            return {'extension_errors': errors, 'session_mode': route.get('session_mode'), 'qq_thread_mode': route.get('qq_thread_mode'),
                'intake_registered': bool(getattr(getattr(runtime, 'receiver', None), 'registered', False)), 'status':'degraded' if failed or intake and intake['state']=='degraded' else 'ok',
                'failed_loops':failed,'intake':intake,'scope':self.scope,'group_id':group_id,'loaded_generation':self.root.get('_loaded_generation')}
        @app.get('/api/status')
        async def status(group_id:str|None=None):
            groups=[group_id] if group_id else list(self.runtimes)
            if any(gid not in self.runtimes for gid in groups):raise HTTPException(404,detail='group_not_mounted')
            task_status=await self.core.read_snapshot(self._task_status, groups)
            lanes=[];intake=self.intake_health()
            for gid in groups:
                busy,active_tasks,queued_count,pending_count=task_status[gid]
                if active_tasks:
                    phase='running'
                elif queued_count:
                    phase='queued'
                elif pending_count>len(active_tasks):
                    phase='starting'
                else:
                    phase='idle'
                lanes.append({
                    'group_id':gid,
                    'codex_state':'busy' if (busy or phase!='idle') else 'idle',
                    'phase':phase,
                    'condition':'degraded' if (intake.get(gid,{}).get('state')=='degraded' or
                        self.failed_loops(gid)) else 'normal',
                    'intake':intake.get(gid),
                    'active_task_id':active_tasks[0]['task_id'] if active_tasks else None,
                    'pending_count':pending_count,
                    'queued_count':queued_count,
                    'active_tasks':active_tasks,
                })
            return {'status':'degraded' if any(l['condition']!='normal' for l in lanes) else 'ok','scope':self.scope,'observed_at':time.time(),'instance_id':'cortex-qq-'+self.scope,
                'failed_loops':self.failed_loops(group_id),'failed_loop_errors':self.failed_loop_errors(group_id),
                'codex_available':bool(lanes),'codex_state':'busy' if any(l['codex_state']=='busy' for l in lanes) else 'idle',
                'active_tasks':[t for lane in lanes for t in lane['active_tasks']],'lanes':lanes}
        app.get('/groups/{group_id}/api/status')(status)
        @app.post('/internal/routes/reload')
        async def reload_routes():
            if self.stopping:raise HTTPException(503,detail='qq_host_draining')
            async with self._reload_lock:
                if self.stopping:raise HTTPException(503,detail='qq_host_draining')
                result=await self._apply_route_reload()
                return {'ok':True,**result}
        @app.post('/internal/scheduler/tick')
        async def scheduler_tick(request:Request):
            if not request.scope.get('cortex_private_uds'):
                raise HTTPException(403,detail='private scheduler socket required')
            if not self.root.get('unified_scheduler'):
                raise HTTPException(409,detail='legacy scheduler owns this host')
            from cortex.scheduling.unified import TICK_HEADER, authenticated_tick
            # The local HTTP router also connects via this socket. The UID of
            # the last transport hop alone does not identify the clock owner.
            if not authenticated_tick(self.root['unified_scheduler'], request.headers.get(TICK_HEADER)):
                raise HTTPException(403,detail='scheduler identity required')
            async with self.admission_scope(), self._schedule_lock, self._reload_lock:
                if self.stopping:
                    raise HTTPException(503,detail='qq_host_draining')
                active=set(self.domains.values())
                self._schedule_due={domain:due for domain,due in self._schedule_due.items() if domain in active}
                now=time.monotonic()
                due=[domain for domain in self.domains.values() if self._schedule_due.get(domain,0)<=now]
                async def tick(domain):
                    try:
                        return await domain.schedules.tick()
                    except Exception as exc:
                        domain.store.event('schedule.loop_failed',{'error_kind':type(exc).__name__,'error':str(exc)})
                        return {'error_kind':type(exc).__name__}
                    finally:
                        self._schedule_due[domain]=time.monotonic()+domain.config.schedule_poll_interval_seconds
                receipts=await asyncio.gather(*(tick(domain) for domain in due))
                delay=max(0.01,min(self._schedule_due.values())-time.monotonic()) if self._schedule_due else 5.0
                return {'after_seconds':delay,'runs':{domain.origin:receipt for domain,receipt in zip(due,receipts) if receipt}}
        @app.post('/internal/operations')
        async def operations(request:Request):
            from ipaddress import ip_address
            try:local=bool(request.client and ip_address(request.client.host).is_loopback)
            except ValueError:local=False
            if not local:raise HTTPException(403,detail='local adapter bridge required')
            body=await request.json()
            from .operations import FORWARD_OPERATIONS
            if body.get('operation') in FORWARD_OPERATIONS:
                # This branch never uses the first inbox item or the supplied
                # session_id/turn_id to establish a caller.
                return await self.operation(None, None, None, body['operation'], body.get('payload') or {},
                                            task_token=request.headers.get('x-cortex-task'))
            name = str(body['operation'])
            payload = body.get('payload') or {}
            member_preference = name == 'personal_preferences'
            item_id = payload.get('source_item_id') if member_preference else None
            if item_id is not None and (not isinstance(item_id, str) or not item_id.strip()):
                raise HTTPException(422, detail='invalid source_item_id')
            runtime,domain,task=self.task_for_turn(
                str(body['session_id']), str(body['turn_id']), item_id=item_id,
                member_preference=member_preference,
            )
            try:return await self.operation(runtime,domain,task,name,payload)
            except PermissionError as exc:raise HTTPException(403,detail=str(exc)) from exc
            except (ValueError,KeyError) as exc:raise HTTPException(422,detail=str(exc)) from exc
        return app

    def _failed_loop_tasks(self,group_id=None):
        # Completed persistent loops are failures only while the host is serving.
        # All HTTP views share this fact, including host loops affecting a group.
        if self.stopping:return []
        runtimes=self.runtimes.values() if group_id is None else [self.runtimes[group_id]]
        return [task for task in [*self.tasks,*[t for runtime in runtimes for t in runtime.tasks]]
            if task.done() and getattr(task,'qq_persistent',True)]

    def failed_loops(self,group_id=None):
        return [task.get_name() for task in self._failed_loop_tasks(group_id)]

    def failed_loop_errors(self,group_id=None):
        errors={}
        for task in self._failed_loop_tasks(group_id):
            error=None if task.cancelled() else task.exception()
            errors[task.get_name()]={'code':type(error).__name__ if error else 'loop_stopped','detail':str(error) if error else 'persistent loop stopped'}
        return errors

    @staticmethod
    def _task_status(db, groups):
        lanes={}
        for gid in groups:
            active=[dict(row) for row in db.execute(
                "SELECT t.turn_id AS task_id,t.started AS started_at,t.state,t.session_id "
                f"FROM turns t JOIN sessions s USING(session_id) WHERE t.state IN {ACTIVE_TURN_STATES} "
                "AND json_extract(coalesce(t.target,json_extract(s.data,'$.target')),'$.channel')=?",(gid,)
            )]
            waiting,queued=db.execute(
                "SELECT count(*),count(*) FILTER (WHERE i.state IN ('queued','staged')) "
                f"FROM inbox i JOIN sessions s USING(session_id) WHERE i.state IN {LIVE_INBOX_STATES} "
                "AND i.state IN ('preparing','queued','staged') "
                "AND json_extract(coalesce(i.target,json_extract(s.data,'$.target')),'$.channel')=?",(gid,)
            ).fetchone()
            # Processing Inbox can make a lane busy even if the active task
            # and waiting counters are both zero. No need for turn history.
            busy=bool(active or waiting or Store._group_busy_detail(db,gid))
            lanes[gid]=(busy,active,queued,waiting+len(active))
        return lanes

    async def operation(self,runtime,domain,task,name,payload,*,task_token=None):
        from .operations import FORWARD_OPERATIONS
        if name in FORWARD_OPERATIONS:
            from .native_forward import operation
            return await operation(self,task_token,name,payload)
        gid=str(task['group_id']);binding=runtime.config.bindings[gid]
        if name in runtime.capabilities.paths:return await runtime.capabilities.operation(task,name,payload)
        if name in {'native.send','members.search'}:
            from .native_messages import operation
            return await operation(self,runtime,domain,task,name,payload)
        if name in {'reply.finish','observation.finish'}:
            if name=='observation.finish' and not self.core.session(self.current_task(task['task_id'],task['group_id'])[2]['_session_id']).config.get('observation'):raise PermissionError('current task is not an observation')
            from .compatibility import final
            return await final(self,runtime,task,payload)
        if name=='voice.send':
            path=Path(str(payload.get('audio_path') or '')).expanduser()
            session=self.core.session(task['_session_id']);workspace=Path(session.workspace).resolve()
            path=(path if path.is_absolute() else workspace/path).resolve(strict=True)
            if not path.is_relative_to(workspace):raise PermissionError('audio outside accepted workspace')
            if not str(payload.get('operation_id') or '').strip():raise ValueError('operation_id is required')
            metadata={'task_id':task['task_id'],'source_message_id':task['source_message_id'],'sender_id':task['sender_id']}
            delivery=Egress(self.core).send(session.session_id,'voice:'+task['task_id']+':'+str(payload['operation_id']),session.target,
                (Part('audio',path=str(path),name=path.name,source='qq:presentation:'+json.dumps(metadata)),),
                request={'source_turn_id':task['_turn_id']})
            return {'status':'pending','delivery_id':delivery,'status_url':'/cortex/v1/status/'+delivery}
        if name=='catalog':return runtime.capabilities.catalog()
        if name=='pr':
            if binding.is_public or not runtime.config.pr_workflow or runtime.config.pr_workflow.group_id != gid:
                raise HTTPException(404,detail='unknown QQ operation')
            if domain.source_work is None:
                raise HTTPException(503, detail=domain.source_error or 'QQ source extension unavailable')
            return await domain.source_work.operate(task, payload)
        if name.startswith('schedules.'):
            return await self.schedule_operation(runtime,domain,task,name.split('.',1)[1],payload)
        if name=='personal_preferences':
            from .protocol.personal_preferences import (
                effective_preferences, member_preference_route, read_preferences,
                verified_member_sender, write_preference,
            )
            from .protocol.identities import signed_message_id
            sender = str(task['sender_id'])
            if not (member_preference_route(public=binding.is_public, semi_public=binding.is_semi_public,
                                            member_context_enabled=binding.member_context_enabled,
                                            observation=task.get('_observation'))
                    and verified_member_sender(sender) and task.get('origin') == 'qq'
                    and task.get('_input_kind') == 'user'):
                raise PermissionError('personal preferences unavailable for this task')
            if payload.get('scope','self')!='self':raise PermissionError('only the current sender can edit their own preferences')
            action = payload.get('operation', 'read')
            if action == 'read':
                result = read_preferences(binding.workspace, sender)
            else:
                if not signed_message_id(task.get('source_message_id')):
                    raise PermissionError('personal preference writes require a live QQ member message')
                quote = payload.get('source_quote')
                if not isinstance(quote, str) or not quote.strip() or quote not in task['text']:
                    raise ValueError('current request source_quote is required')
                result = await asyncio.to_thread(
                    write_preference, binding.workspace, sender, operation=action,
                    key=str(payload.get('key') or ''), preference=str(payload.get('preference') or ''),
                    source_kind=payload.get('source_kind', 'explicit_request'), confidence=payload.get('confidence'),
                    source={'task_id': task['task_id'], 'message_id': task['source_message_id'],
                            'sender_id': sender, 'quote': quote},
                )
            return {'status': 'ok', 'scope': 'self', 'preferences': effective_preferences(result)}
        raise HTTPException(404,detail='unknown QQ operation')

    async def schedule_operation(self,runtime,domain,task,action,payload):
        from cortex.model_selection import resolve_spawn_choice
        from cortex.scheduling import UNSET_MODEL_CHOICE, normalize_schedule, ScheduleCaller
        from cortex_harness.dsh_provider import DSH_PROVIDERS
        from cortex_qq.protocol.scheduling import schedule_record_payload
        binding=runtime.config.bindings[str(task['group_id'])]
        allowed_origin=task['origin']=='qq' or binding.autonomous_scheduling and task['origin'] in {'scheduled','trigger:observation'}
        if binding.is_public and not binding.schedules_enabled or not allowed_origin:raise PermissionError('schedule management is not available in this context')
        caller=ScheduleCaller(task['task_id'],str(task['group_id']),task['sender_id'],task['source_message_id'],
            management_scope=binding.schedule_management_scope)
        if action=='list':
            rows=[]
            for source,entry in self.domains.items():
                rows.extend({**schedule_record_payload(record),'origin_source':source} for record in entry.schedules.list(caller=caller,include_inactive=payload.get('include_inactive',False)))
            return {'status':'ok','schedules':rows}
        source=payload.get('origin_source')
        plan=payload.get('plan_id')
        if source:
            if source not in self.domains:raise ValueError('unknown business source')
            selected=self.domains[source]
        elif plan:
            matches=[entry for entry in self.domains.values() if (record:=entry.store.get_schedule(plan)) and caller.includes(str(record['group_id']),str(record['creator_id']))]
            if len(matches)!=1:raise ValueError('plan source is missing or ambiguous; use origin_source from schedules.list')
            selected=matches[0]
        else:selected=domain
        if action=='draft':
            spec=normalize_schedule(kind=payload['schedule_kind'],timezone_name=payload.get('timezone'),default_timezone=runtime.config.timezone,
                run_at=payload.get('run_at'),local_time=payload.get('local_time'),weekday=payload.get('weekday'))
            model_choice=UNSET_MODEL_CHOICE
            if payload.get('reset_model'):
                model_choice=None
            elif isinstance(payload.get('model_choice'),dict):
                model_choice=dict(payload['model_choice'])
                if model_choice.get('backend')=='dsh' and model_choice.get('provider') and model_choice['provider'] not in DSH_PROVIDERS:
                    raise ValueError('unsupported DSH provider')
            elif any(payload.get(k) is not None for k in ('model','harness','provider')):
                base_session=runtime.ingress.session('schedule-model-check')
                resolved=await resolve_spawn_choice(self.core,base_session,target=Target('qq',str(task['group_id'])),
                    model=payload.get('model'),harness=payload.get('harness'))
                if resolved is None:raise ValueError('model_unavailable')
                req_provider=str(payload['provider']).strip() if payload.get('provider') is not None else None
                if req_provider:
                    if resolved.get('backend')!='dsh' or req_provider not in DSH_PROVIDERS:
                        raise ValueError('unsupported DSH provider')
                    resolved={**resolved,'provider':req_provider}
                model_choice=resolved
            record=selected.schedules.create_draft(caller=caller,title=payload['title'],body=payload['taskbook'],spec=spec,plan_id=plan,allow_silent=payload.get('allow_silent',False),model_choice=model_choice)
        elif action=='activate':record=selected.schedules.activate(caller=caller,plan_id=plan,version=payload.get('version'))
        elif action=='state':record=selected.schedules.change_state(caller=caller,plan_id=plan,action=payload['action'])
        else:raise ValueError('unknown schedule operation')
        return {'status':'ok','schedule':{**schedule_record_payload(record),'origin_source':selected.origin}}


def qq_server(native_host,root,scope,**settings):
    import uvicorn
    class Server(uvicorn.Server):
        def handle_exit(self,sig,frame):
            native_host.begin_drain()
            if getattr(self,'drain_task',None) is None:
                async def drain():
                    try:
                        try:await native_host.drain()
                        except Exception:log.warning('QQ %s host drain failed during shutdown; continuing exit',scope,exc_info=True)
                        try:
                            from cortex.runtime.sockets import suspend_router
                            await suspend_router(root,'qq-'+scope)
                        except Exception:log.warning('QQ %s router suspend failed during shutdown; continuing exit',scope,exc_info=True)
                        await asyncio.gather(*tuple(self.server_state.tasks),return_exceptions=True)
                    finally:
                        super(Server,self).handle_exit(sig,frame)
                self.drain_task=asyncio.create_task(drain())
            elif self.drain_task.done():
                super(Server,self).handle_exit(sig,frame)
    return Server(uvicorn.Config(native_host.app,**settings))


async def run(root,*,scope):
    host=NativeHost(root,scope)
    bind=str(root.get('qq_'+scope+'_bind') or ('127.0.0.1:18186' if scope=='public' else '127.0.0.1:18185'))
    address,port=bind.rsplit(':',1)
    try:
        await host.start()
        backend=root.get('qq_'+scope+'_http_socket')
        settings={'uds':backend} if backend else {'host':address,'port':int(port)}
        server=qq_server(host,root,scope,**settings,log_level='warning')
        if backend:
            from cortex.runtime.sockets import private_listener
            with private_listener(backend) as listener:await server.serve(sockets=[listener])
        else:await server.serve()
    finally:await host.stop()


async def run_private(root,**kwargs):
    await run(root,scope='private')

async def run_public(root,**kwargs):
    await run(root,scope='public')
