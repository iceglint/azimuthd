"""Native Slack receiver: SDK wire -> Core intake, not a WorkerPool/Ledger host."""
import asyncio
from contextlib import closing
import fcntl
import json
import logging
import os
from pathlib import Path
import signal
import socket
import struct
import time

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.host.lifecycle.host import BaseNativeHost
from azimuthd.core.host.composition.configuration import open_store, credentials
from azimuthd.core.host.lifecycle.health import write_snapshot
from azimuthd.core.custody.inbox.messages import media_recovery
from azimuthd.surfaces.slack.source.ingress import SlackIngress
from azimuthd.surfaces.slack.product.bindings import SlackBindings
from azimuthd.surfaces.slack.product.bootstrap import prepare
from azimuthd.surfaces.slack.transport.provider import create_provider
from azimuthd.surfaces.slack.transport.state import SourceLedger
from azimuthd.surfaces.slack.source.listener import ListenerConnection
from azimuthd.surfaces.slack.product.settings import config_path

log=logging.getLogger('cortex_slack')
# The SDK pings every 5 seconds and declares a connection stale after four
# missed ping intervals (20 seconds). Keep another 10 seconds for reconnect
# and URL replacement before turning an interruption into an incident.
SOCKET_RECONNECT_GRACE_SECONDS=30.0


class NativeHost(BaseNativeHost):
    def __init__(self,root,path):
        self.root,self.path=root,Path(path);prepare(self.path)
        self.cfg=json.loads(self.path.read_text());self.stop=asyncio.Event();self.tasks=[];self.admitting=set()
        self.socket_state_observed=False;self.socket_disconnected_since=None;self.socket_incident_active=False
        self.initialize_runtime(root,open_store(root))
        self.bindings=SlackBindings(self.core,self.path,routes=self.routes,root=root)
        self.provider=create_provider({**self.cfg,**root['providers']['slack']},root)
        from azimuthd.surfaces.slack.product.activity import SlackActivity
        self.indicators=SlackActivity(self.core,self.provider,model_config=root,
                                     route_config=self.bindings.activity_route)
        self.ledger=SourceLedger(self.core,self.path.parent/'state.sqlite3',self.bindings)
        self.socket=None;self.control=None;self.source_input=None;self.lock=None;self.range=None;self.range_task=None

    def config(self):
        latest=json.loads(self.path.read_text())
        for key in ('team_id','bot_user_id','credential_file'):latest[key]=self.cfg[key]
        return latest

    async def receive(self,payload):
        async with self.admission_scope():
            if self.stop.is_set():raise CortexError('slack_ingress_draining',category='transport',retryable=True)
            cfg=self.config()
            if payload.get('update_slash') is True:
                return await self.ingress.receive(payload, config=cfg)
            cutover=getattr(self,'event_cutover',None)
            legacy=bool(cutover and cutover.captured_before(payload.get('event_id')))
            nominated=self.range.admit(payload,cfg)
            # Nomination owns its durable business ID and platform effect.
            # Publish after its durable capture but before listener retires input.
            if not legacy and payload.get('event',{}).get('type') in ('reaction_added','reaction_removed'):
                from azimuthd.surfaces.slack.source.source_events import publish_reaction
                forks = getattr(self, 'forks', None)
                with self.core.tx():
                    fact = publish_reaction(self.core,payload,cfg)
                    if forks:
                        forks.admit(fact,cfg)
            if nominated:return
            from azimuthd.surfaces.slack.source.ingress import candidate
            if getattr(self, 'forks', None) and candidate(payload,cfg) and await self.forks.hold_reply(payload,cfg):
                return
            return await self.ingress.receive(payload,config=cfg,
                source_context={'legacy_event_admission':True} if legacy else None)

    def observe_socket_state(self,connected,*,now=None):
        now=time.monotonic() if now is None else now
        if connected:
            if not self.socket_state_observed or self.socket_incident_active or self.socket_disconnected_since is not None:
                self.core.resolved('slack-intake',{'functional_check':'socket_mode_connected','result':'passed'})
            if self.socket_incident_active:
                log.warning('Slack Socket Mode recovered after %.1fs; intake incident closed',now-self.socket_disconnected_since)
            elif self.socket_disconnected_since is not None:
                log.warning('Slack Socket Mode reconnected within %.1fs grace',now-self.socket_disconnected_since)
            self.socket_state_observed=True;self.socket_disconnected_since=None;self.socket_incident_active=False
            return True
        if self.socket_disconnected_since is None:
            self.socket_disconnected_since=now
            log.warning('Slack Socket Mode disconnected; waiting %.0fs for SDK reconnect before reporting an incident',
                        SOCKET_RECONNECT_GRACE_SECONDS)
        disconnected_for=now-self.socket_disconnected_since
        if not self.socket_incident_active and disconnected_for>=SOCKET_RECONNECT_GRACE_SECONDS:
            self.socket_incident_active=True
            self.core.incident('slack-intake',{'code':'slack_socket_disconnected',
                'disconnected_seconds':round(disconnected_for,1),
                'reconnect_grace_seconds':SOCKET_RECONNECT_GRACE_SECONDS})
            log.error('Slack Socket Mode remained disconnected for %.1fs; intake incident reported',disconnected_for)
        self.socket_state_observed=True
        return False

    async def status_loop(self):
        while not self.stop.is_set():
            connected=self.observe_socket_state(self.socket.is_connected())
            all_tasks=[*self.tasks,*([self.range_task] if self.range_task else [])]
            ended=[task for task in all_tasks if task.done() and not task.cancelled()]
            failed=[task.get_name() for task in ended]
            errors={task.get_name():{'code':type(task.exception()).__name__,'detail':str(task.exception())[:1000]} for task in ended}
            for name,error in errors.items():self.core.incident('slack-loop:'+name,error)
            started_at=getattr(self,'started_at',0)
            if started_at:
                for task in all_tasks:
                    if task.done():continue
                    key='slack-loop:'+task.get_name()
                    from azimuthd.core.custody.inbox.surface_ledger import unresolved_incident_seen_at
                    seen_at=unresolved_incident_seen_at(self.core, key)
                    if seen_at is not None and seen_at<started_at:
                        with self.core.tx():
                            self.core.resolved(key,{'functional_check':'slack_persistent_loop_running','result':'passed','loop':task.get_name(),'pid':os.getpid()})
            disconnected_seconds=None if connected else max(0.0,time.monotonic()-self.socket_disconnected_since)
            self.write_health('slack',running=bool(connected and not failed),socket_connected=connected,
                socket_state='connected' if connected else 'disconnected',
                socket_disconnected_seconds=disconnected_seconds,
                socket_incident_grace_seconds=SOCKET_RECONNECT_GRACE_SECONDS,
                failed_loops=failed,failed_loop_errors=errors,source_authority='Core Inbox/Outbox; original history read-only',audit_projection=False)
            try:await asyncio.wait_for(self.stop.wait(),5)
            except TimeoutError:pass

    async def start_control(self):
        path=self.path.parent/'execution-control.sock';path.unlink(missing_ok=True)
        async def handle(reader,writer):
            try:
                _,uid,_=struct.unpack('3i',writer.get_extra_info('socket').getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))
                if uid!=os.geteuid():raise PermissionError('control caller must be the receiver account')
                raw=await asyncio.wait_for(reader.readline(),10)
                if len(raw)>8192:raise ValueError('control request too large')
                request=json.loads(raw)
                if request.get('action')!='status':raise ValueError('Cortex versions are selected with cortexctl deploy, not legacy release control')
                workers=[]
                from azimuthd.core.custody.inbox.surface_ledger import registered_worker_bindings
                for row in registered_worker_bindings(self.core, 'slack'):
                    data=json.loads(row['data'])
                    turn=self.core.active_turn(row['session_id'])
                    workers.append({'conversation':data['config'].get('channel_session_key',data['config'].get('legacy_session',row['session_id'])),
                        'release_id':row['generation'],'pid':row['pid'],'state':row['state'],'current_event':turn['turn_id'] if turn else None})
                result={'ok':True,'receiver_pid':os.getpid(),'worker_protocol':'cortex-independent-uds',
                    'execution_release':self.root.get('_loaded_generation',{}).get('git_commit'),'source_root':self.root['checkout'],
                    'workers':workers,'handoff':None,'session_resources':{'managed_by':'Cortex runtime'},
                    'execution_features':self.features()}
            except Exception as exc:result={'ok':False,'error':type(exc).__name__,'detail':str(exc)[:300]}
            writer.write((json.dumps(result)+'\n').encode());await writer.drain();writer.close();await writer.wait_closed()
        self.control=await asyncio.start_unix_server(handle,path=path,limit=8193);path.chmod(0o600)

    async def start_source_input(self, forms):
        from azimuthd.surfaces.source.wire.wire import read, write
        from types import SimpleNamespace
        path=self.path.parent/'source-input.sock';path.unlink(missing_ok=True)
        async def handle(reader,writer):
            replied=False
            try:
                _,uid,_=struct.unpack('3i',writer.get_extra_info('socket').getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))
                if uid!=os.geteuid():raise PermissionError('source caller must be the receiver account')
                envelope=await read(reader)
                if envelope['type']=='events_api':
                    await self.receive(envelope['payload'])
                    result={'ok':True}
                elif envelope['type']=='interactive':
                    # Return the ACK at the point the existing handler emits
                    # it, not after a subsequent views.open HTTP call finishes.
                    # Track the entire handler so draining still preserves it.
                    loop=asyncio.get_running_loop();ack=loop.create_future()
                    def acknowledged(payload):
                        if not ack.done():ack.set_result(payload)
                    class Response:
                        def send_socket_mode_response(self,response):
                            loop.call_soon_threadsafe(acknowledged,response.payload)
                    async with self.admission_scope():
                        work=asyncio.create_task(asyncio.to_thread(forms.handle,Response(),SimpleNamespace(
                            payload=envelope['payload'],envelope_id=envelope['envelope_id'])))
                        try:
                            await asyncio.wait((ack,work),return_when=asyncio.FIRST_COMPLETED)
                            if not ack.done():
                                await work
                                raise RuntimeError('interactive handler ended without ACK')
                            await write(writer,{'ok':True,'response':ack.result()})
                            replied=True
                        finally:
                            await work
                else:raise ValueError('unknown source envelope type')
                if not replied:await write(writer,result)
            except Exception as exc:
                if not replied:await write(writer,{'ok':False,'error':type(exc).__name__,'detail':str(exc)})
                else:log.exception('Slack interaction failed after its ACK')
            finally:
                writer.close();await writer.wait_closed()
        self.source_input=await asyncio.start_unix_server(handle,path=path)
        path.chmod(0o600)

    def features(self):
        from azimuthd.surfaces.slack.product.audio import VERSION as audio
        from azimuthd.surfaces.slack.product.ops.reply_modes import VERSION as modes
        from azimuthd.surfaces.slack.product.history import VERSION as history
        from azimuthd.surfaces.slack.product.image_inputs import VERSION as images
        from azimuthd.surfaces.slack.product.rendering import VERSION as rendering
        from azimuthd.surfaces.slack.product.math import VERSION as math
        from azimuthd.surfaces.slack.product.interactions import VERSION as interactions
        from azimuthd.surfaces.slack.product.ops.channel_access import VERSION as public
        return {'version':modes,'session_policies':True,'workspace_routing':True,'workspace_parallelism':True,'session_parallelism':True,
            'independent_workers':True,'audio_ingestion':audio,'image_ingestion':images,'history_injection':history,
            'message_rendering':rendering,'math_rendering':math,'interaction_demo':interactions,'public_channel_members':public,
            'native_cortex':True,'audit_projection':False}

    async def start(self):
        from slack_sdk import WebClient
        from azimuthd.surfaces.slack.product.interactions.demo import DemoForms
        from azimuthd.surfaces.slack.product.automation.range_intake import Intake
        from azimuthd.core.edge.http.activity_client import consume
        self.lock=(self.path.parent/'service.lock').open('a+');fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        keys=credentials(self.cfg['credential_file']);web=WebClient(token=keys['SLACK_BOT_TOKEN'],timeout=20,retry_handlers=[])
        identity=await asyncio.to_thread(web.auth_test)
        if (identity['team_id'],identity['user_id'])!=(self.cfg['team_id'],self.cfg['bot_user_id']):raise ValueError('Slack receiver identity mismatch')
        loop=asyncio.get_running_loop()
        watch=lambda item:loop.call_soon_threadsafe(self.indicators.watch,item)
        self.ledger.watch=watch
        self.ingress=SlackIngress(self.core,self.bindings,self.cfg,web,prepare_media=self.provider.media_adapter.prepare,watch=watch,prepare_immediately=False)
        self.ingress.update_config_path = self.root.get('_config_path')
        self.ingress.login.clean_orphans()
        self.range=Intake(self.ledger,self.cfg,web,runtime=self.path.parent)
        from azimuthd.surfaces.slack.product.forks import Forks
        self.forks=Forks(self.core,self.bindings,web,self.config)
        forms=DemoForms(WebClient(token=keys['SLACK_BOT_TOKEN'],timeout=2,retry_handlers=[]),self.cfg)
        # The source owner persists/ACKs events independently of this mutable
        # admission/rendering host. Observe its connection without owning it.
        self.socket=ListenerConnection(self.root)
        from azimuthd.surfaces.slack.source.source_events import SlackEventCutover
        queue=Path(self.root['state_dir'])/'input-queue.sqlite3'
        if queue.is_file():
            self.event_cutover=SlackEventCutover(self.core,queue,self.cfg['team_id'])
        await self.start_control()
        await self.start_source_input(forms)
        self.tasks.extend([asyncio.create_task(self.indicators.run(),name='slack-indicators'),
            asyncio.create_task(consume(self.root.get('api_base_url','http://127.0.0.1:18184'),self.indicators,self.stop,
                credential_config=self.root,
                reconnect_grace_seconds=self.root.get('activity_reconnect_grace_seconds'),
                on_error=lambda error:self.core.incident('slack-activity',{'code':type(error).__name__,'detail':str(error)}),
                on_recovered=lambda:self.core.resolved('slack-activity',{'functional_check':'activity_snapshot_received_and_applied','result':'passed'})),name='slack-activity'),
            self.recovery_task(self.ingress,self.stop,name='slack-media'),
            asyncio.create_task(self.forks.run(self.ingress,self.stop),name='slack-native-forks')])
        self.range_task=asyncio.create_task(self.range.run(self.stop,asyncio.Event()),name='slack-range')
        self.started_at=time.time()
        self.ledger.audit('service.connected',{**self.features(),'receiver_pid':os.getpid(),**self.root.get('_loaded_generation',{})})
        self.tasks.append(asyncio.create_task(self.status_loop(),name='slack-health'))
        await asyncio.to_thread(forms.publish_pending,self.path.parent/'state.sqlite3',web)

    async def close(self):
        self.stop.set();self.indicators.stop.set()
        if self.socket:await asyncio.to_thread(self.socket.close)
        await self.drain_admissions()
        if self.range_task:await asyncio.gather(self.range_task,return_exceptions=True)
        if hasattr(self,'ingress'):await self.ingress.login.close()
        await self.cancel_tasks(self.tasks)
        if self.control:self.control.close();await self.control.wait_closed()
        if self.source_input:self.source_input.close();await self.source_input.wait_closed()
        await self.provider.media_adapter.close();await self.provider.close()
        self.ledger.close();self.core.close()
        if self.lock:self.lock.close()


async def run(root,*,host_config=None,**kwargs):
    host=NativeHost(root,host_config or config_path(root.get('providers', {}).get('slack', {})))
    loop=asyncio.get_running_loop()
    for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGUSR1):loop.add_signal_handler(sig,host.stop.set)
    try:await host.start();await host.stop.wait()
    finally:await host.close()
