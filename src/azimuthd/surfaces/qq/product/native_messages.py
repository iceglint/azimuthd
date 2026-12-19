"""Existing native mention capability over semantic Core Outbox, not AuditStore."""
from azimuthd.core.custody.outbox import Egress
from dataclasses import asdict
import json
import asyncio
import time
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.surfaces.qq.gateway.protocol.native_mentions import NativeMessageRequest, MemberSearchRequest, visible_parts
from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id

PREFIX='qq:native:'
REQUESTS = {'native.send': NativeMessageRequest, 'members.search': MemberSearchRequest}


def body(part):
    return json.loads(part.source[len(PREFIX):]) if part.source.startswith(PREFIX) else None


def require_available(binding, domain, task):
    if not binding.native_mentions_enabled or binding.auto_project_assistant_outputs:
        raise PermissionError('native mentions are not enabled for this binding')
    if task.get('origin')=='scheduled':
        run=domain.store.get('scheduled_runs',run_id=task.get('scheduled_run_id'))
        if not run or run['state'] not in {'running','completed'}:
            raise PermissionError('active scheduled run is required')


async def operation(host,runtime,domain,task,name,payload):
    host.require_action(task, 'qq.members' if name == 'members.search' else 'qq.reply')
    binding=runtime.config.bindings[str(task['group_id'])]
    require_available(binding, domain, task)
    req=REQUESTS[name].model_validate({**payload,'task_id':task['task_id']})
    if name=='members.search':
        members=[];cursor=str(req.cursor);remaining=req.limit;result={}
        while remaining:
            result=await runtime.protocol.native_gateway('/api/native-mentions/members/search',{
                'group_id':int(task['group_id']),'query':req.query,'limit':min(50,remaining),'cursor':cursor})
            if result.get('status')!='ok':return result
            page=result['members'];members.extend(page);remaining-=len(page)
            if not result.get('truncated') or not page:break
            cursor=result['next_cursor']
        host.require_current(task, 'qq.members')
        return {**result,'members':members}
    try:source=int(signed_message_id(task['source_message_id']))
    except (TypeError,ValueError):
        if req.reply_to_source:raise ValueError('source message cannot be quoted')
        source=0
    native={'task_id':str(task['task_id']),'delivery_kind':'native_result' if req.delivery=='result' else 'native_message',
        'group_id':int(task['group_id']),'source_message_id':source,'reply_to_source':req.reply_to_source,
        'parts':[p.model_dump() for p in req.parts]}
    text=visible_parts(native['parts']);core=host.core;session=core.session(task['_session_id'])
    with core.tx():
        host.require_current(task, 'qq.reply')
        key='native:'+str(task['task_id'])+':'+req.output_id
        prefix='native:'+str(task['task_id'])+':'
        if req.delivery=='result':
            from azimuthd.core.custody.inbox.surface_control import delivered_or_pending_outputs
            for row in delivered_or_pending_outputs(core, session.session_id, prefix):
                prior=body(Part(**json.loads(row['parts'])[0]))
                if prior and prior['delivery_kind']=='native_result' and row['request_key']!=key:
                    raise ValueError('this turn already has an explicit final output')
        previous=session.config.get('explicit_final_delivery_id') if session.config.get('explicit_final_turn_id')==task['_turn_id'] else None
        if req.delivery=='result' and previous:
            saved=core.delivery(previous)
            if saved['request_key']!=key:raise ValueError('this turn already has an explicit final output')
        part = Part('text', text=text, source=PREFIX+json.dumps(native, ensure_ascii=False))
        delivery=Egress(core).send(session.session_id,key,session.target,(part,),
            request={'source_turn_id':task['_turn_id'], 'original_parts':[asdict(part)]})
    saved=core.delivery(delivery)
    # Like the former native endpoint, return a confirmed effect when it is
    # available. Do not reserve the final reply for a definite member refusal:
    # the agent must still be able to explain that failure normally.
    deadline=time.monotonic()+120
    while saved['state'] not in {'delivered','delivery_failed'} and time.monotonic()<deadline:
        await asyncio.sleep(.05);saved=core.delivery(delivery)
    receipt=next((p['receipt'] for p in saved['receipts'] if p['receipt'].get('message_id')),{})
    confirmed=saved['state']=='delivered'
    if confirmed and req.delivery=='result':
        core.mark_explicit_final(session.session_id,task['_turn_id'],delivery_id=delivery,text=text,message_id=receipt['message_id'])
    return {'status':'delivered' if confirmed else saved['state'],'delivery_id':delivery,
        'status_url':'/v1/status/'+delivery,'message_id':receipt.get('message_id'),
        'history_recorded':bool(confirmed and receipt.get('history_recorded')),
        'completion':'result_recorded' if confirmed and req.delivery=='result' else 'pending',
        'delivered_message':text if confirmed else None}
