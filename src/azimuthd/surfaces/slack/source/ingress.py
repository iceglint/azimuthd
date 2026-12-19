"""Slack admission, grammar and media references composed with the Core ingress."""
import asyncio
from pathlib import Path
from azimuthd.core.edge.ports.contracts import CortexError, Part, Target, MessageRequest, IngressContext
from azimuthd.core.host.composition.ingress import Ingress
from azimuthd.core.custody.inbox.messages import local_media
from azimuthd.core.authority.field_policy import field_key
from azimuthd.im.interaction.commands import native_grant
from azimuthd.im.interaction.archive import ArchiveEvent
from azimuthd.im.interaction.inbound import Inbound
from azimuthd.im.interaction.triggers import reply_trigger


def candidate(payload,cfg):
    event=payload.get('event',{})
    return (payload.get('team_id')==cfg['team_id'] and event.get('type') in ('app_mention','message')
        and not (event.get('bot_id') or event.get('app_id') or event.get('user')==cfg['bot_user_id'] or event.get('hidden'))
        and event.get('subtype') in (None,'','file_share','thread_broadcast','me_message')
        and bool(event.get('channel') and event.get('user') and event.get('ts') and payload.get('event_id'))
        and (cfg.get('allow_joined_channels') or event['channel']==cfg.get('channel_id'))
        and (event.get('text') is None or isinstance(event['text'],str))
        and (event['type']!='message' or event.get('channel_type') in ('channel','group','im')))


def channel_member(web,event,*,bot_user_id,include_private=False):
    if event.get('channel_type') in ('im', 'mpim'):return False
    result=web.conversations_info(channel=event['channel'])
    if not result.get('ok'):raise RuntimeError('channel metadata unavailable')
    channel=result['channel']
    if (channel.get('id')!=event['channel'] or channel.get('is_im') or channel.get('is_mpim')
        or channel.get('is_archived') or channel.get('is_member') is False):return False
    public=channel.get('is_channel') is True and channel.get('is_private') is False
    private=channel.get('is_private') is True and (channel.get('is_channel') is True or channel.get('is_group') is True)
    if not (public or (include_private and private)):return False
    actor_found,bot_found=False,channel.get('is_member') is True
    cursor=None
    while True:
        page=web.conversations_members(channel=event['channel'],limit=200,cursor=cursor)
        if not page.get('ok'):raise RuntimeError('channel membership unavailable')
        members=page['members']
        actor_found=actor_found or event['user'] in members
        bot_found=bot_found or bot_user_id in members
        if actor_found and bot_found:return True
        cursor=page.get('response_metadata',{}).get('next_cursor')
        if not cursor:return False


class SlackIngress:
    def __init__(self,store,bindings,config=None,web=None,*,prepare_media=None,bot_user_id=None,prepare_immediately=True,watch=None,catalog=None,interrupt=None,force_stop=None):
        self.store,self.bindings,self.config,self.web=store,bindings,config,web
        from azimuthd.core.policy.models.surface_harness import LoginManager
        self.login=LoginManager(getattr(bindings,"root",None))
        self.login_command_lock=asyncio.Lock()
        self.watch=watch or (lambda item:None)
        self.bot_user_id=bot_user_id or (config or {}).get('bot_user_id')
        self.core=Ingress(store,None if hasattr(bindings,'resolve') else bindings,
            bindings=bindings if hasattr(bindings,'resolve') else None,prepare_media=prepare_media,
            prepare_immediately=prepare_immediately,catalog=catalog,interrupt=interrupt,force_stop=force_stop)
        self.core.messages.platform='slack'
        self.inbound=Inbound.for_store(self.core, store)

    async def receive(self,payload,*,config=None,mode=None,source_context=None):
        cfg=config or self.config
        event=payload.get('event',payload)
        should_reply = True
        template = None
        grant = None

        def action_allowed(action):
            nonlocal template, grant
            target = Target('slack', str(event['channel']))
            if grant is None:
                factory = getattr(self.bindings, 'template', None)
                if factory is not None:
                    template = factory(target)
                else:
                    candidates = self.store.sessions_at(target, durable=True)
                    template = candidates[0] if len(candidates) == 1 else None
                if template is None:
                    return False
                grant = native_grant(self.store, template, event.get('user'),
                                     source_ref='slack:' + str(event['channel']) + ':' + str(event['ts']))
            return grant.allows(action, field_key(target))

        if cfg:
            if not candidate(payload,cfg):return None
            routes = getattr(self.bindings, 'routes', None)
            if routes is not None:
                route = routes.slack_channel(event['channel'], enabled_only=False) or {}
                if route.get('enabled') is False:
                    return None
            route_policy = getattr(self.bindings, 'route_policy', None)
            if route_policy is None:
                from azimuthd.surfaces.slack.product.ops.session_policies import policy_for_channel
                from azimuthd.surfaces.slack.product.ops.reply_modes import effective_mode
                directory = Path(self.bindings.path).parent
                def route_policy(channel, config, *, register=False):
                    return (policy_for_channel(channel, config.get('session_policies_file', directory/'session-policies.json'),
                                               register=register),
                            effective_mode(channel, config.get('reply_modes_file', directory/'reply-modes-v2.json')), True)
            policy, reply_mode, enabled = route_policy(event['channel'], cfg)
            if not enabled:
                return None
            should_reply = reply_trigger(all_messages=reply_mode=='all',
                    mentioned=event['type']=='app_mention', direct=event.get('channel_type')=='im')
            member_access=cfg.get('channel_members_enabled') is True
            public_access=cfg.get('public_channel_members_enabled') is True
            legacy_allowlist = not cfg.get('owner_user_id') and event['user'] in cfg.get('allowed_user_ids', ())
            if (cfg.get('owner_user_id') or cfg.get('allowed_user_ids')) and not (
                    action_allowed('slack.native_intake') or legacy_allowlist):
                if not (member_access or public_access) or self.web is None:return None
                prior=self.inbound.existing('slack:'+event['channel']+':'+event['ts'], actor=event['user'])
                if prior:self.watch(prior['item_id']);return prior['item_id']
                if not await asyncio.to_thread(channel_member,self.web,event,bot_user_id=cfg['bot_user_id'],
                                               include_private=member_access):return None
        if event.get('type') not in ('message','app_mention') or event.get('subtype') not in (None,'','file_share','thread_broadcast','me_message'):return None
        if event.get('bot_id') or event.get('app_id') or event.get('hidden') or self.bot_user_id and event.get('user')==self.bot_user_id:return None
        channel,ts=event.get('channel'),event.get('ts')
        if not channel or not ts:raise CortexError('slack_input_identity_missing',category='input')
        archive_root = None if payload.get('update_slash') is True else event.get('thread_ts') or str(ts)
        target=Target('slack',str(channel),archive_root)
        archive_event=ArchiveEvent('slack:'+str(channel)+':'+str(ts),str(ts),'message_new',
                                   str(event.get('text') or ''))
        self.inbound.archive_only(target, archive_event)
        if not should_reply:
            from azimuthd.core.capabilities.plugins.plugin_registry import call
            receipt_reply = (cfg and event.get('thread_ts') and action_allowed('incident.resolve')
                             and call(cfg, 'receipt_bound_slack_reply', self.store, target, default=False))
            if not receipt_reply:
                if cfg and event.get('thread_ts') and not event.get('files'):
                    # Persist only a verified native candidate. The producer
                    # must still prove the exact displayed receipt and scope.
                    call(cfg,'record_detached_slack_reply',self.store,target,event,cfg)
                return None
        if cfg:
            if getattr(self.bindings,'source',Path('/nonexistent-slack-source')).is_file() and self.bindings._has('tasks'):
                prior=self.bindings._read('SELECT event_id FROM tasks WHERE event_id=? OR (channel=? AND message_ts=?) LIMIT 1',(payload['event_id'],event['channel'],event['ts']))
                if prior:
                    from azimuthd.core.custody.inbox.surface_ledger import migrated_input
                    original=migrated_input(self.store, str(self.bindings.source.resolve()), prior[0]['event_id'])
                    if original is not None:self.watch(original);return original
                    return None
            from azimuthd.surfaces.slack.product.audio.integration import select
            from azimuthd.surfaces.slack.product.image_inputs import select_files
            settings,audio=select(cfg,event);images=select_files(event)
            files={f['id']:f for f in images};files.update({f['id']:{**f,'kind':'audio'} for f in audio})
            for file in event.get('files',[]) or []:
                if not str(file.get('mimetype','')).startswith(('audio/','image/')) and file.get('id'):
                    files.setdefault(file['id'],{k:file[k] for k in ('id','name','mimetype','filetype') if k in file})
            policy, _, _ = route_policy(event['channel'], cfg, register=True)
            source_context={'event_id':payload['event_id'],'message_ts':event['ts'],'team_id':cfg['team_id'],
                'scope':policy['scope'],'scope_thread':event.get('thread_ts','') if policy['scope']=='thread' else '',
                'audio_files':audio,'audio_settings':settings,'image_files':images,**(source_context or {})}
            event={**event,'files':list(files.values())}
        references=tuple({'platform':'slack','file_id':f.get('id'),'name':f.get('name'),'mimetype':f.get('mimetype'),
            'kind':f.get('kind'),'team_id':payload.get('team_id'),'source_event_id':payload.get('event_id'),'source_message_ts':ts}
            for f in event.get('files',[]) if not f.get('local_path'))
        parts=local_media(event)+tuple(Part('image' if f.get('mimetype','').startswith('image/') else 'audio' if f.get('mimetype','').startswith('audio/') else 'file',path=f['local_path'],name=f.get('name',''),media_type=f.get('mimetype','')) for f in event.get('files',[]) if f.get('local_path'))
        text=str(event.get('text') or '')
        raw_text = text
        if self.bot_user_id:text=text.replace('<@'+self.bot_user_id+'>','').strip()
        from azimuthd.surfaces.slack.product.commands import calibration, parse, receive
        command=parse(text)
        if command and command.name == 'update':
            command = parse(raw_text)  # update requires a literal command at column one
        slash = payload.get('update_slash') is True
        if slash and (not command or command.name != 'update'):
            return None
        root = None if slash else event.get('thread_ts') or str(ts)
        target=Target('slack',str(channel),root)
        source_context={**(source_context or {}),'scope':'thread','scope_thread':root,'is_top_level':not bool(event.get('thread_ts'))}
        if event.get('thread_ts') and event.get('user'):
            from azimuthd.core.custody.outbox.lead_handoff import redirect_input, retired_session
            with self.store.tx():
                retired = retired_session(self.store, target)
                if retired is not None:
                    redirect_input(self.store, retired, 'slack:'+str(channel)+':'+str(ts))
                    return None
        if command and command.name in ('m','model','interrupt','stop','goal','h','help','login','calibrate','update'):
            item=await receive(self,command,target=target,ts=str(ts),actor=event.get('user'),parts=parts,references=references,mode=mode,source_context=source_context)
        elif event.get('thread_ts') and text and not parts and not references and not command:
            from azimuthd.core.capabilities.plugins.plugin_registry import call
            # Recognize the owned draft even after permission is withdrawn.
            # Otherwise "A" would escape this dialogue and become a new task.
            if call(cfg, 'calibration_has_draft', self.store, target, event.get('user'), default=False):
                context = IngressContext(source_key='slack:'+str(channel)+':'+str(ts), actor=event.get('user'),
                    source_context=source_context, presenter='azimuthd.surfaces.slack.product.commands:present')
                item = await calibration(self, target, context, 'reply', text)
                self.watch(item)
                return item
            item = None
        else:
            item = None
        if item is None and not (command and command.name in ('m','model','interrupt','stop','goal','h','help','login','calibrate','update')):
            context=IngressContext(source_key='slack:'+str(channel)+':'+str(ts),actor=event.get('user'),source_context=source_context or {})
            selected=None
            if not event.get('thread_ts'):
                from azimuthd.surfaces.slack.product.models.harness_selection import thread_input, ThreadOptionError
                from azimuthd.core.policy.models.model_selection import resolve_spawn_choice
                from azimuthd.core.edge.ports.contracts import ControlNotice
                try:
                    # Without model control, flags remain ordinary task text.
                    model = None
                    if text.startswith('-') and action_allowed('control.model'):
                        text,model=thread_input(text)
                    if model:
                        choice=await resolve_spawn_choice(self.store,template,target=target,model=model,catalog=self.core.catalog)
                        selected=self.core.bind(self.bindings.spawn_session(template,target,choice))
                except (ThreadOptionError,ValueError) as exc:
                    errors={'model_unavailable':'未在当前可读取的目录中找到该模型。请用 `!m list` 查看完整 ID 和简写。',
                        'model_ambiguous':'模型简写有多个匹配，请用 `!m list` 查看并补全模型名称。',
                        'unsupported_effort':'该模型不支持此推理档位。请用 `!m list` 查看模型。',
                        'model_backend_mismatch':'所选模型与 harness 不匹配，请核对 --model 和 --harness。'}
                    result=await self.core.submit(ControlNotice(target=target,text=errors.get(str(exc),str(exc))),context=IngressContext(
                        source_key=context.source_key,actor=context.actor,source_context=context.source_context,
                        presenter='azimuthd.surfaces.slack.product.commands:present'))
                    self.watch(result.item_id);return result.item_id
            if selected and not (text or parts or references):
                from azimuthd.core.runtime.sessions.thread_runtime import announce
                from azimuthd.surfaces.slack.product.commands import READY_TEXT
                announce(self.store,selected,suffix=READY_TEXT)
                return None
            from dataclasses import replace
            from azimuthd.core.edge.ports.contracts import AuthorInput
            author, quoted = [], []
            for line in text.splitlines():
                (quoted if line.lstrip().startswith(('>', '&gt;')) else author).append(line)
            context = replace(context, author_input=AuthorInput('\n'.join(author), '\n'.join(quoted)))
            item=await self.inbound.receive(target,archive_event,actor=event.get('user'),
                admission=context.source_context,parts=((Part('text',text=text),) if text else ())+parts,
                references=references,mode='queue' if command and command.name=='goal' else mode,
                session=selected,text='',author_input=context.author_input)
        self.watch(item);return item

    async def recover_preparing(self,**kwargs):return await self.core.recover_preparing(**kwargs)
    async def prepare_item(self,*args,**kwargs):return await self.core.prepare_item(*args,**kwargs)
async def run(config,store,stop):
    import asyncio
    from azimuthd.core.host.composition.configuration import credentials
    from azimuthd.core.host.composition.route_bindings import StoredBindings
    from azimuthd.core.custody.inbox.messages import media_recovery
    from slack_sdk.socket_mode import SocketModeClient
    from slack_sdk.socket_mode.response import SocketModeResponse
    from slack_sdk.web import WebClient
    from azimuthd.surfaces.slack.source.socket import update_slash
    cfg=config['ingress']['slack'];keys=credentials(cfg['credential_file'])
    from azimuthd.surfaces.slack.product.media import MediaAdapter
    media=MediaAdapter.from_config(cfg,artifact_dir=config['state_dir']+'/inbound-media')
    from azimuthd.surfaces.slack.product.bindings import spawn_session
    ingress=SlackIngress(store,StoredBindings(store,spawn=lambda base,target,model=None:spawn_session(store,base,target,model)),bot_user_id=cfg.get('bot_user_id'),prepare_media=media.prepare,prepare_immediately=False)
    ingress.update_config_path = config.get('_config_path')
    loop=asyncio.get_running_loop()
    async def accept(body):
        event=body.get('event',{})
        if cfg.get('team_id') and body.get('team_id')!=cfg['team_id']:
            return
        # Preserve the binding's existing actor restrictions; this is not a new
        # hardcoded list created for the unified architecture.
        if cfg.get('allowed_user_ids') and event.get('user') not in cfg['allowed_user_ids']:
            return
        await ingress.receive(body)
    def receive(client,request):
        try:
            body = request.payload if request.type == 'events_api' else (
                update_slash(request.payload) if request.type == 'slash_commands' else None)
            if body is not None:
                future=asyncio.run_coroutine_threadsafe(accept(body),loop)
                future.result(timeout=30)
            client.send_socket_mode_response(SocketModeResponse(envelope_id=request.envelope_id))
        except Exception as exc:
            # Runs on the loop: SQLite is never used by the Socket Mode thread.
            loop.call_soon_threadsafe(store.incident,'slack-intake',{'code':type(exc).__name__,'detail':str(exc)})
    client=SocketModeClient(app_token=keys['SLACK_APP_TOKEN'],web_client=WebClient(token=keys['SLACK_BOT_TOKEN']))
    client.socket_mode_request_listeners.append(receive)
    recovery=asyncio.create_task(media_recovery(ingress,store,stop))
    try:
        await asyncio.to_thread(client.connect)
        await stop.wait()
    finally:
        client.close();recovery.cancel();await asyncio.gather(recovery,return_exceptions=True);await ingress.login.close();await media.close()
