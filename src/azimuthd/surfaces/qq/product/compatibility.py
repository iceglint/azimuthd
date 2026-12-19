"""QQ explicit output and authenticated native wire aliases over Core custody."""
from azimuthd.core.custody.outbox import Egress
import asyncio
from dataclasses import asdict
from pathlib import Path
import json
import os
import time
from fastapi import HTTPException,Request
from fastapi.responses import JSONResponse
from azimuthd.core.edge.ports.contracts import Part
from azimuthd.core.authority.grants.files.authority import FileError, media_authority, source_file
from azimuthd.surfaces.qq.product.presentation_options import normalize_forward_meta
from azimuthd.surfaces.qq.product.presentation import pack_forward_bundle
from azimuthd.surfaces.qq.product.operation_models import FinalPayload


async def final(host,runtime,task,payload: FinalPayload,*,domain=None,request_key=None,explicit=True):
    action = 'qq.observation.reply' if task.get('_observation') else 'qq.reply'
    grant = host.require_action(task, action)
    core=host.core;session=core.session(task['_session_id'])
    silent=bool(payload.get('silent') or payload.get('outcome')=='silent')
    text=str(payload.get('message') or '')
    images=payload.get('image_paths') or []
    cat_image=bool(payload.get('cat_image'))
    forward=bool(payload.get('forward'))
    raw_forward_parts=payload.get('forward_parts')
    raw_forward_meta=payload.get('forward_meta')
    if raw_forward_parts is not None and not isinstance(raw_forward_parts,list):
        raise HTTPException(422,detail='forward_parts must be a list')
    if forward and raw_forward_parts:
        raise HTTPException(422,detail='specify either forward=true or forward_parts, not both')
    if raw_forward_meta is not None and not forward and not raw_forward_parts:
        raise HTTPException(422,detail='forward_meta requires forward=true or forward_parts')
    try:
        forward_meta=normalize_forward_meta(raw_forward_meta)
    except ValueError as exc:
        raise HTTPException(422,detail=str(exc)) from exc
    raw_reaction=payload.get('reaction')
    if isinstance(raw_reaction,str):raw_reaction=raw_reaction.strip() or None
    raw_emoji_id=payload.get('emoji_id')
    if isinstance(raw_emoji_id,str) and not raw_emoji_id.strip():raw_emoji_id=None
    if raw_reaction is not None and raw_emoji_id is not None:
        raise HTTPException(422,detail='specify at most one of reaction or emoji_id')
    has_reaction_param=raw_reaction is not None or raw_emoji_id is not None
    if silent and (
        text.strip() or images or cat_image or has_reaction_param
        or forward or raw_forward_parts or raw_forward_meta is not None
        or payload.get('reply_to_message_id') or payload.get('message_id') or payload.get('watch_followup')
    ):
        raise HTTPException(422,detail='silent output cannot contain visible material or followup')
    if cat_image and forward:
        raise HTTPException(422,detail='cat_image cannot be combined with forward=true; use forward_parts instead')
    binding=runtime.config.bindings[str(task['group_id'])]
    if cat_image and not binding.contextual_social_replies:
        raise HTTPException(403,detail='social reply is not enabled for this binding')
    has_visible_material=bool(text.strip() or images or cat_image or raw_forward_parts)
    confirmed_reactions=(
        list(session.config.get('confirmed_reactions') or ())
        if session.config.get('confirmed_reaction_turn_id')==task['_turn_id']
        else []
    )
    reaction_enabled=bool(binding.contextual_social_replies or binding.contextual_message_reactions)
    if has_reaction_param:
        if has_visible_material and not binding.contextual_social_replies:
            raise HTTPException(403,detail='social reply is not enabled for this binding')
        if not has_visible_material and not reaction_enabled:
            raise HTTPException(403,detail='social reply is not enabled for this binding')
    reaction_only=bool(explicit and not silent and not has_visible_material and (has_reaction_param or (confirmed_reactions and reaction_enabled)))
    if not silent and not has_visible_material and not reaction_only:
        raise HTTPException(422,detail='visible output required')
    resolved_emoji_id=None
    if has_reaction_param:
        from azimuthd.surfaces.qq.gateway.protocol.social_replies import SOCIAL_REACTION_IDS, reaction_emoji_id
        if raw_reaction is not None:
            if raw_reaction not in SOCIAL_REACTION_IDS:
                raise HTTPException(422,detail='invalid reaction')
            resolved_emoji_id=reaction_emoji_id(raw_reaction)
        else:
            try:
                if isinstance(raw_emoji_id,bool):raise ValueError('bool is not a valid emoji_id')
                resolved_emoji_id=int(raw_emoji_id)
            except (TypeError,ValueError) as exc:
                raise HTTPException(422,detail='invalid emoji_id') from exc
            if resolved_emoji_id<=0:
                raise HTTPException(422,detail='invalid emoji_id')
            lifecycle_ids={476}
            if binding.working_reaction_emoji_id is not None:lifecycle_ids.add(int(binding.working_reaction_emoji_id))
            if binding.completion_reaction_emoji_id is not None:lifecycle_ids.add(int(binding.completion_reaction_emoji_id))
            if binding.agent_process_status_reactions:lifecycle_ids.update({314,373,268,357,128064})
            if resolved_emoji_id in lifecycle_ids:
                raise HTTPException(403,detail='lifecycle_reaction_not_allowed')
    if silent and task['origin']=='scheduled':
        if domain is None:
            _, domain, _ = host.current_task(task['task_id'], task['group_id'])
        with domain.store._connect() as db:
            row=db.execute('SELECT b.execution_model FROM scheduled_runs r JOIN scheduled_taskbooks b ON r.plan_id=b.plan_id AND r.taskbook_version=b.version WHERE r.run_id=?',(task.get('scheduled_run_id'),)).fetchone()
        if not row or row[0]!='ordinary_silent':raise HTTPException(403,detail='taskbook does not permit silence')
    reply_to=payload.get('reply_to_message_id') or (payload.get('message_id') if reaction_only else None)
    implicit_reply = not reply_to
    if reply_to:
        from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
        reply_to=signed_message_id(reply_to)
        if not reply_to or not await runtime.gateway.message_by_id(session.target.channel,reply_to):raise HTTPException(404,detail='reply target not found')
    elif not silent:
        from azimuthd.core.custody.outbox.service import turn_reply_anchor
        reply_to = turn_reply_anchor(core, session, task['_turn_id'])
    if reaction_only:
        if session.config.get('observation') and core.direct_work_pending(session):
            raise HTTPException(409,detail='observation_reserved')
        if has_reaction_param:
            target_mid=reply_to
            if not target_mid:
                raise HTTPException(422,detail='reaction target message_id required')
            already_confirmed=any(
                str(entry.get('message_id'))==str(target_mid) and int(entry.get('emoji_id') or 0)==resolved_emoji_id
                for entry in confirmed_reactions
            )
            if not already_confirmed:
                from azimuthd.core.edge.ports.contracts import CortexError
                try:
                    if hasattr(runtime.gateway,'set_reaction'):
                        await runtime.gateway.set_reaction(target_mid,resolved_emoji_id,set_reaction=True)
                    else:
                        await runtime.protocol.message_reaction_by_id(str(target_mid),emoji_id=resolved_emoji_id,set_reaction=True)
                except CortexError as exc:
                    if exc.code=='qq_reaction_target_missing':
                        raise HTTPException(404,detail='reaction target not found') from exc
                    raise HTTPException(502,detail=exc.detail or exc.code) from exc
                core.mark_confirmed_reaction(
                    session.session_id,
                    task['_turn_id'],
                    emoji_id=resolved_emoji_id,
                    message_id=str(target_mid),
                    reaction=raw_reaction,
                )
            confirmed_entry={'reaction':raw_reaction,'emoji_id':resolved_emoji_id,'message_id':str(target_mid)}
        else:
            confirmed_entry=confirmed_reactions[-1]
        with core.tx():
            host.require_current(task, action)
            if session.config.get('observation') and core.direct_work_pending(session):
                raise HTTPException(409,detail='observation_reserved')
            core.mark_explicit_final(
                session.session_id,
                task['_turn_id'],
                delivery_id=None,
                silent=True,
                watch_followup=bool(payload.get('watch_followup')),
                text='',
            )
        if payload.get('watch_followup'):
            watch=Path(host.root['state_dir'])/'activity-watch.json'
            data=json.loads(watch.read_text()) if watch.exists() else {}
            data[session.target.channel]={'until':time.time()+300,'task_id':task['task_id'],'updated_at':time.time()}
            temporary=watch.with_name('.activity-watch.'+str(os.getpid())+'.tmp')
            temporary.write_text(json.dumps(data));temporary.replace(watch)
        return {'status':'reaction_only',**confirmed_entry}
    key=request_key or 'compat-final:'+task['task_id']
    file_authority=media_authority(session,grant)
    def _resolve_image(raw_path):
        if not str(raw_path or '').strip():
            raise HTTPException(422,detail='image path is required')
        if str(raw_path).startswith('asset://'):
            from azimuthd.core.authority.assets import AssetRef
            try:
                ref = AssetRef.parse(str(raw_path))
            except (FileError, ValueError):
                raise HTTPException(422, detail='invalid asset reference') from None
            if not grant.allows_asset(ref.namespace):
                raise HTTPException(403, detail='asset reference not allowed')
            return str(raw_path), ref.id
        p=Path(str(raw_path))
        p=p if p.is_absolute() else Path(session.workspace)/p
        try:
            with source_file(file_authority,p):
                pass
        except FileError as exc:
            raise HTTPException(exc.status,detail={'code':exc.code}) from None
        return str(p), p.name

    def _parse_forward_parts(entries):
        parsed=[]
        for entry in entries:
            if isinstance(entry,str):
                if not entry.strip():
                    raise HTTPException(422,detail='forward_parts text item must be non-empty')
                parsed.append(Part('text',text=entry))
                continue
            if not isinstance(entry,dict):
                raise HTTPException(422,detail='forward_parts items must be strings or objects')
            kind=str(entry.get('kind') or ('image' if entry.get('path') and not entry.get('text') else 'text')).strip().lower()
            if kind in {'text','markdown'}:
                body_text=str(entry.get('text') or '')
                if not body_text.strip():
                    raise HTTPException(422,detail='forward_parts text item must be non-empty')
                parsed.append(Part('text',text=body_text))
            elif kind=='image':
                img_path, basename=_resolve_image(entry.get('path') or '')
                parsed.append(Part('image',path=str(img_path),name=str(entry.get('name') or basename)))
            else:
                raise HTTPException(422,detail=f'unsupported forward_parts kind: {kind}')
        if not parsed:
            raise HTTPException(422,detail='forward_parts must be non-empty')
        return parsed

    parts=[]
    forward_part_objs=_parse_forward_parts(raw_forward_parts) if raw_forward_parts else []
    if forward:
        bundle_inputs=[]
        if text.strip():
            bundle_inputs.append(Part('text',text=text))
        for raw in images:
            path, basename=_resolve_image(raw)
            bundle_inputs.append(Part('image',path=str(path),name=basename))
        if not bundle_inputs:
            raise HTTPException(422,detail='visible output required')
        parts.append(pack_forward_bundle(bundle_inputs,reason='explicit',meta=forward_meta,source_part_count=1))
    else:
        if text:
            parts.append(Part('markdown',text=text))
        for raw in images:
            path, basename=_resolve_image(raw)
            parts.append(Part('image',path=str(path),name=basename))
    from dataclasses import replace
    options={}
    if cat_image:
        from azimuthd.surfaces.qq.gateway.protocol.social_replies import choose_cat_sticker
        if not binding.sticker_keys:
            raise HTTPException(422, detail='no sticker keys configured for this binding')
        options['sticker']=choose_cat_sticker(binding.sticker_keys)
        parts.append(Part('text',text='[动态猫图]',source='qq:presentation:'+json.dumps(options)))
    if forward_part_objs:
        parts.append(pack_forward_bundle(forward_part_objs,reason='explicit',meta=forward_meta,source_part_count=1))
    if has_reaction_param and parts:
        options={'reaction':resolved_emoji_id}
        first=parts[0]
        if first.source.startswith('qq:presentation:'):options={**json.loads(first.source.removeprefix('qq:presentation:')),**options}
        parts[0]=replace(first,source='qq:presentation:'+json.dumps(options))
    delivered_text=text or next((p.text for p in forward_part_objs if p.kind=='text'),'')
    request={'source_turn_id':task['_turn_id']}
    if reply_to:
        request['reply_to_message_id'] = reply_to
        if implicit_reply:
            request['implicit_reply_to'] = True
    with core.tx():
        host.require_current(task, action)
        if session.config.get('observation') and core.direct_work_pending(session):raise HTTPException(409,detail='observation_reserved')
        delivery=None
        if not silent:delivery=Egress(core).send(session.session_id,key,session.target,tuple(parts),request=request)
        if explicit:core.mark_explicit_final(session.session_id,task['_turn_id'],delivery_id=delivery,silent=silent,
            watch_followup=bool(payload.get('watch_followup')),text=delivered_text)
    if payload.get('watch_followup') and not silent:
        watch=Path(host.root['state_dir'])/'activity-watch.json'
        data=json.loads(watch.read_text()) if watch.exists() else {}
        data[session.target.channel]={'until':time.time()+300,'task_id':task['task_id'],'updated_at':time.time()}
        temporary=watch.with_name('.activity-watch.'+str(os.getpid())+'.tmp')
        temporary.write_text(json.dumps(data));temporary.replace(watch)
    if silent:return {'status':'silent'}
    deadline=time.monotonic()+120
    while time.monotonic()<deadline:
        record=core.delivery(delivery)
        if record['state']=='delivered':
            receipt=next((p['receipt'] for p in record['receipts'] if p['receipt'].get('message_id') or p['receipt'].get('messages')),{})
            message=receipt.get('message_id') or next((m.get('message_id') for m in receipt.get('messages',[]) if m.get('message_id')),None)
            if explicit:core.mark_explicit_final(session.session_id,task['_turn_id'],delivery_id=delivery,silent=False,text=delivered_text,message_id=message,
                watch_followup=bool(payload.get('watch_followup')))
            return {'status':'delivered','message_id':message,'delivery_id':delivery,'delivered_message':delivered_text}
        if record['state']=='delivery_failed':raise HTTPException(502,detail={'status':'delivery_failed','delivery_id':delivery,'error':record.get('error')})
        await asyncio.sleep(.25)
    return JSONResponse(status_code=202,content={'status':'pending','delivery_id':delivery,'status_url':'/v1/status/'+delivery})


def install(app,host):
    from azimuthd.surfaces.qq.product.task_grant import authorize_control
    from azimuthd.surfaces.qq.product.operation_models import ExternalTaskRequest

    @app.api_route('/internal/observation/{group_id}/parameters',methods=['GET','PATCH'])
    async def parameters(group_id:str,request:Request):
        write = request.method == 'PATCH'
        authorize_control(host, request, 'qq.observation.manage', group=group_id, manage=write)
        if group_id not in host.runtimes:
            raise HTTPException(404,detail='observation_not_enabled')
        from azimuthd.surfaces.qq.gateway.protocol.activity_parameters import ObservationParameterStore
        state=ObservationParameterStore(Path(host.root['state_dir'])/('observation-params-'+group_id+'.json'))
        try:
            result=state.update(await request.json()) if write else state.load()
        except ValueError as exc:
            raise HTTPException(422,detail=str(exc)) from exc
        return {'status':'ok','group_id':group_id,'parameters':result}

    @app.post('/internal/tasks')
    @app.post('/internal/sources/tasks')
    @app.post('/groups/{group_id}/internal/tasks')
    @app.post('/groups/{group_id}/internal/sources/tasks')
    async def submit(request:Request, group_id:str|None=None):
        if not (request.headers.get('x-azimuth-task') or request.headers.get('x-azimuth-service')):
            raise HTTPException(401, detail='QQ task or service credential required')
        try:
            value=ExternalTaskRequest.model_validate(await request.json()).model_dump()
        except ValueError:
            raise HTTPException(422, detail='invalid QQ source task') from None
        gid=str(value['group_id'])
        if group_id is not None and gid != group_id:
            raise HTTPException(403, detail='bound_group_mismatch')
        grant = authorize_control(host, request, 'service.dispatch', group=gid)
        runtime=host.runtimes.get(gid)
        if runtime is None:
            raise HTTPException(404, detail='group_not_mounted')
        try:
            result=await runtime.ingress.submit(value, grant=grant)
        except FileError as exc:
            raise HTTPException(exc.status, detail={'code':exc.code}) from None
        host.watch(result['task_id'])
        return result

    @app.post('/internal/mcp/{operation:path}')
    async def legacy(operation:str,request:Request):
        lease, session, grant = host.authorize_task(request.headers.get('x-azimuth-task'))
        try:
            body=await request.json()
            if not isinstance(body,dict):
                raise ValueError('invalid QQ operation request')
            runtime=host.runtimes.get(session.target.channel)
            if runtime is None:
                raise HTTPException(404, detail='group_not_mounted')
            names={path.removeprefix('/internal/mcp/'):name for name,path in runtime.capabilities.paths.items()}
            name=names.get(operation) or {
                'native-mentions/send':'native.send', 'native-mentions/search':'members.search',
                'voice/send':'voice.send', 'personal-preferences':'personal_preferences',
                'pr':'pr', 'final':'reply.finish', 'scheduled-runs/finish':'reply.finish',
            }.get(operation, operation.replace('schedules/','schedules.',1))
            runtime,domain,task=host.authorized_input(lease, session, grant, name, body)
            if body.get('task_id') not in (None, task['task_id']):
                raise PermissionError('QQ task and claim mismatch')
            if name == 'reply.finish' and task.get('_observation'):
                name = 'observation.finish'
            if operation in {'markdown-message','rich-message'}:
                return await final(host,runtime,task,{**body,'message':body.get('message') or body.get('markdown')},
                    domain=domain, request_key='compat-message:'+task['task_id']+':'+str(body['output_id']),explicit=False)
            if operation=='artifacts/upload':
                host.require_action(task, 'qq.reply')
                path=Path(session.workspace)/body['relative_path']
                with source_file(media_authority(session,grant),path):
                    pass
                delivery=Egress(host.core).send(session.session_id,'compat-artifact:'+task['task_id']+':'+str(path),session.target,
                    (Part('file',path=str(path),name=body.get('display_name') or path.name),),request={'source_turn_id':task['_turn_id']})
                return {'status':'pending','delivery_id':delivery,'status_url':'/v1/status/'+delivery}
            if operation=='progress':
                host.require_action(task, 'qq.reply')
                event={'kind':'commentary','session_id':task['_session_id'],'turn_id':task['_turn_id'],'text':str(body.get('message') or ''),'final':False}
                await host.indicators.activity(event)
                return {'status':'accepted'}
            return await host.operation(runtime,domain,task,name,body)
        except FileError as exc:
            raise HTTPException(exc.status, detail={'code':exc.code}) from None
        except PermissionError as exc:
            raise HTTPException(403, detail=str(exc)) from exc
        except (ValueError, KeyError) as exc:
            raise HTTPException(422, detail=str(exc)) from exc
