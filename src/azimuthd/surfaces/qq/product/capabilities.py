"""Preserved QQ capabilities behind task-bound native operations.

The old HTTP handlers for history/media and configured behavior stores contain
useful platform validation, not scheduling. They are reused over a read-through
BusinessStore/cache facade; task/final/delivery writers are not mounted.
"""
from azimuthd.surfaces.qq.gateway.protocol.history_protocol import ID_CURSOR, LEGACY_NAMESPACE
import httpx
from pathlib import Path
from contextvars import ContextVar
from fastapi import HTTPException
from azimuthd.surfaces.qq.product.media_store import MediaStore

# Operation catalogue, not a caller/object permission table. Each handler
# retains its existing task/group/source rules over the actual admitted task.
PATHS={
 'history.query':'/internal/mcp/history',
 'attachments.download':'/internal/mcp/attachments/download',
 'group_files.list':'/internal/mcp/group-files/list',
 'group_files.download':'/internal/mcp/group-files/download',
 'history_media.download':'/internal/mcp/history-media/download',
 'history_voice.transcribe':'/internal/mcp/history-voice/transcribe',
 'public_pdf.download':'/internal/mcp/public-pdf/download',
 'reaction':'/internal/mcp/reaction',

}


class Capabilities:
    def __init__(self,host,runtime,domain):
        from azimuthd.surfaces.qq.gateway.protocol.internal_api import create_internal_app
        from azimuthd.surfaces.qq.gateway.protocol.attachments import AttachmentService
        from azimuthd.surfaces.qq.gateway.protocol.public_pdf import PublicPdfService
        cfg=runtime.config;gid=runtime.route['group_id'];binding=cfg.bindings[gid]
        self.host,self.runtime,self.domain=host,runtime,domain
        self.store=MediaStore(domain.store)
        self.attachments=AttachmentService(cfg,self.store,qq=runtime.protocol)
        self.pdf=PublicPdfService(cfg,self.store)
        from azimuthd.core.capabilities.plugins.extensions import ExtensionError, hook, require_component
        self.component_error, registration = None, None
        try:
            module = require_component(getattr(host, 'root', {}), 'qq.capabilities',
                                       required=bool(cfg.group_behavior or cfg.workspace_tuning))
            if module:
                registration = hook(module, 'qq.capabilities', 'register')(runtime, host=host)
                if registration:
                    _, operations, endpoints = registration
                    if (PATHS.keys() & operations.keys()
                            or set(PATHS.values()) & (set(operations.values()) | set(endpoints))):
                        registration = None
                        raise ExtensionError('qq.capabilities: duplicate built-in operation or path')
        except ExtensionError as exc:
            self.component_error = str(exc)
        mount, extra_paths, endpoints = registration or (None, {}, ())
        self._request = ContextVar('qq_capability_request', default=None)
        app=create_internal_app(self.store,runtime.protocol,bot_qq_id=cfg.bot_qq_id,
            attachments=self.attachments,public_pdfs=self.pdf,
            public_group_ids=frozenset([gid]) if binding.is_public else frozenset(),
            public_history_sources={gid:binding.history_source_aliases},
            public_workspaces={gid:binding.workspace} if binding.is_public else {},
            social_reply_group_ids=frozenset([gid]) if binding.contextual_message_reactions or binding.contextual_social_replies else frozenset(),
            controller_owned_group_ids=frozenset([gid]) if binding.controller_owned_final else frozenset(),
            controller_owned_workspaces={gid:binding.workspace} if binding.controller_owned_final else {},
            is_native_task_active=self.active,is_delivery_owner=self.active,
            transcribe_history_voice=self.transcribe,
            mount_extension=mount, authorized_task=self.authorized_task)
        self.paths = {**PATHS, **extra_paths}
        selected = set(self.paths.values()) | set(endpoints)
        app.router.routes[:]=[r for r in app.router.routes if getattr(r,'path',None) in selected]
        self.app=app

    @staticmethod
    def action(name):
        if name in {'history.query', 'attachments.download', 'group_files.list',
                    'group_files.download', 'history_media.download',
                    'history_voice.transcribe', 'public_pdf.download'}:
            return 'qq.history'
        return 'qq.reply' if name == 'reaction' else 'qq.capability:' + name

    def authorized_task(self, task_id):
        request = self._request.get()
        if request is None or task_id != request[0]['task_id']:
            return None
        task, name = request
        try:
            lease, session, grant = self.host.authorize_task(task['_lease_token'])
        except HTTPException:
            return None
        if (session.session_id, lease['task_id']) != (task['_session_id'], task['_turn_id']):
            return None
        return {**task, '_grant': grant} if grant.allows(self.action(name)) else None

    def catalog(self, task):
        result={}
        for name,path in self.paths.items():
            if not task['_grant'].allows(self.action(name)):
                continue
            route=next(r for r in self.app.routes if r.path==path)
            body=route.dependant.body_params
            model=body[0].field_info.annotation if body else None
            result[name]={'payload_schema':model.model_json_schema() if model else {}}
            result[name]['payload_schema'].get('properties',{}).pop('task_id',None)
            if 'required' in result[name]['payload_schema']:
                result[name]['payload_schema']['required']=[key for key in result[name]['payload_schema']['required'] if key!='task_id']
        from azimuthd.surfaces.qq.product.native_forward import OPERATIONS as FORWARD_OPERATIONS, SearchResult
        if task['_grant'].allows('qq.forward') and task['_input_kind'] == 'user':
            result.update({name: {'payload_schema': model.model_json_schema()} for name, model in FORWARD_OPERATIONS.items()})
            result['forward.search']['response_schema'] = SearchResult.model_json_schema()
        return {'operations':result, **({'component_error': self.component_error} if self.component_error else {})}

    def active(self,task):
        return self.host.current_task(str(task['task_id']),str(task['group_id']),required=False) is not None

    async def operation(self,task,name,payload):
        if name not in self.paths:
            raise HTTPException(404, detail="unknown QQ operation")
        self.host.require_action(task, self.action(name))
        marker = self._request.set((task, name))
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),base_url='http://qq-capability.local',trust_env=False) as client:
                response=await client.post(self.paths[name],json={**payload,'task_id':task['task_id']},headers={'X-QQ-Agent-Bound-Group':str(task['group_id'])})
        finally:
            self._request.reset(marker)
        if not response.is_success:raise HTTPException(response.status_code,detail=response.json())
        self.host.require_current(task, self.action(name))
        result=response.json()
        if (
            name=='reaction'
            and isinstance(result,dict)
            and result.get('status')=='ok'
            and result.get('emoji_id') is not None
            and result.get('message_id')
            and task.get('_session_id')
            and task.get('_turn_id')
            and hasattr(getattr(self.host,'core',None),'mark_confirmed_reaction')
        ):
            self.host.core.mark_confirmed_reaction(
                task['_session_id'],
                task['_turn_id'],
                emoji_id=int(result['emoji_id']),
                message_id=str(result['message_id']),
                reaction=result.get('reaction'),
            )
        return result

    async def transcribe(self,task,group,message,index):
        from azimuthd.core.capabilities.media.audio import TurnTranscriber
        from azimuthd.surfaces.qq.product.voice import available, record
        runtime,domain,current=self.host.current_task(task['task_id'],task['group_id'])
        session=self.host.core.session(current['_session_id'])
        result=await self.attachments.download_history(task,source_group_id=group,source_message_id=message,media_index=index)
        ordinal='history:'+str(group)+':'+str(message)+':'+str(index)
        text=available(session,current['_item_id'],ordinal,result['path'])
        if text is not None:return {'status':'ok','text':text,'idempotent':True}
        transcriber=TurnTranscriber(session,session.harness)
        try:
            text=await transcriber.transcribe(Path(result['path']))
        finally:
            transcriber.record_metrics(session,current['_item_id'],ordinal,result['path'])
        from azimuthd.surfaces.qq.gateway.protocol.history_protocol import history_provider
        source=await runtime.gateway.message_by_id(str(group),str(message))
        namespace=LEGACY_NAMESPACE if history_provider(source or {})==ID_CURSOR else ''
        record(session,current['_item_id'],ordinal,result['path'],text,backend=transcriber.last_backend or session.harness,
            reference={'namespace':namespace,'chat_id':str(group),'message_id':str(message),'media_index':int(index)})
        return {'status':'ok','text':text}
