"""Mobile presence custody around Core admission, independent of native workers."""
import asyncio
import json
from uuid import uuid4

from azimuthd.core.custody.inbox.surface_ledger import begin_external_admission, remove_source_projection, settle_external_admission, source_projections

SOURCE='cortex_qq.mobile'


async def admit(host,runtime,identity,inbound):
    metadata=inbound.get('metadata') or {}
    if isinstance(metadata,str):metadata=json.loads(metadata)
    dispatch=metadata.get('controller_dispatch') or {}
    if any(str(dispatch.get(key) or '')!=identity[key] for key in ('controller_id','instance_id','generation')):return None
    dispatch_id=str(dispatch.get('dispatch_id') or '')
    if not dispatch_id or not await runtime.protocol.controller_claim(identity,dispatch_id):return None
    item=await runtime.ingress.receive(inbound)
    if item is None:return None
    pointer=begin_external_admission(host.core, item, source=SOURCE, kind='mobile-pending',
                                     pointer={'identity':identity,'dispatch_id':dispatch_id})
    if pointer is not None:
        await settle_pending(host,runtime,item,pointer)
    return item


async def settle_pending(host,runtime,item,pointer):
    accepted=await runtime.protocol.controller_accept(pointer['identity'],pointer['dispatch_id'],item)
    receipt=('mobile-accepted', {'group_id':runtime.route['group_id'],
                                 'controller_id':pointer['identity']['controller_id']}) if accepted else None
    settle_external_admission(host.core, item, source=SOURCE, pending_kind='mobile-pending',
        target_state=pointer['restore_state'] if accepted else 'interrupted',
        error=None if accepted else {'code':'controller_dispatch_rejected'}, receipt=receipt)
    if accepted:host.watch(item)
    return accepted


async def terminals(host,runtime):
    gid=str(runtime.route['group_id']);store=host.domains[runtime.route['archive_source']].store
    for item, raw in source_projections(host.core, SOURCE, 'mobile-accepted'):
        pointer=json.loads(raw)
        if str(pointer['group_id'])!=gid:continue
        task=store.get_task(item)
        if task and task['state'] in {'completed','failed','ignored','interrupted'}:
            if await runtime.protocol.controller_terminal(group_id=gid,controller_id=pointer['controller_id'],task_id=task['task_id'],
                    status=task['state'],source_message_id=task['source_message_id'],sender_id=task['sender_id']):
                remove_source_projection(host.core, SOURCE, 'mobile-accepted', item)


async def consume(host,runtime):
    gid=str(runtime.route['group_id']);presence=runtime.config.bindings[gid].mobile_presence
    protocol=runtime.protocol;instance='cortex-'+uuid4().hex;delay=1
    async def terminal_loop():
        while not host.stopping:
            await terminals(host,runtime);await asyncio.sleep(.5)
    terminal=asyncio.create_task(terminal_loop(),name='qq-mobile-terminal:'+gid)
    try:
        while not host.stopping:
            identity=None
            try:
                identity=await protocol.controller_register(group_id=gid,controller_id=presence.controller_id,instance_id=instance,
                    channel='qq-agent-mobile-'+presence.controller_id+'-'+gid)
                for item, raw in source_projections(host.core, SOURCE, 'mobile-pending'):
                    pointer=json.loads(raw)
                    if str(pointer['identity']['group_id'])==gid:await settle_pending(host,runtime,item,pointer)
                last_success=asyncio.get_running_loop().time();delay=1
                while not host.stopping:
                    status,messages=await protocol.poll(identity['subscription_id'],min(runtime.config.poll_timeout_seconds,presence.heartbeat_seconds))
                    for inbound in messages:
                        await admit(host,runtime,identity,inbound)
                        from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
                        mid=signed_message_id(inbound.get('message_id'))
                        if mid:await protocol.ack(identity['subscription_id'],mid)
                    try:
                        if not await protocol.controller_heartbeat(identity):break
                        last_success=asyncio.get_running_loop().time()
                    except asyncio.CancelledError:raise
                    except Exception:
                        if asyncio.get_running_loop().time()-last_success>=presence.lease_seconds:break
            except asyncio.CancelledError:raise
            except Exception as exc:
                host.core.incident('qq-mobile:'+gid,{'code':type(exc).__name__,'detail':str(exc)})
                await asyncio.sleep(delay);delay=min(30,delay*2)
            finally:
                if identity:await protocol.controller_unregister(identity)
            # Losing/replacing the IM presence only stops new custody/admission;
            # already accepted independent Core workers are not cancelled.
    finally:
        terminal.cancel();await asyncio.gather(terminal,return_exceptions=True)
