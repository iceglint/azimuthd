from __future__ import annotations

from azimuthd.surfaces.qq.gateway.protocol.history_protocol import ID_CURSOR, LEGACY_NAMESPACE
import json
import inspect
import logging
from pathlib import Path
from azimuthd.core.edge.ports.contracts import CortexError, Part, Target, MessageRequest, IngressContext
from azimuthd.core.edge.ports.transport import invoke
from azimuthd.core.host.composition.control_actions import interrupt_worker
from azimuthd.core.host.composition.ingress import Ingress
from azimuthd.core.custody.inbox.messages import local_media
from azimuthd.im.interaction.archive import ArchiveEvent
from azimuthd.im.interaction.inbound import Inbound
from azimuthd.core.edge.ports.retry_observer import RetryObserver, DEFAULT_RETRY_GRACE_SECONDS, retryable_transport, transport_error_name

log=logging.getLogger(__name__)


async def callback(function,*args):
    """Lightweight host callbacks own loop-bound SQLite/Event state, not I/O."""
    result=function(*args)
    return await result if inspect.isawaitable(result) else result


def mentions_bot(metadata, bot):
    """Only gateway-derived structured mentions, not CQ-looking user text."""
    if not bot:
        return False
    bot = str(bot)
    at_list = metadata.get('at_list')
    if isinstance(at_list, (list, tuple)) and any(str(qq) == bot for qq in at_list):
        return True
    return any(isinstance(part, dict) and part.get('type') == 'at'
               and isinstance(data := part.get('data', part), dict)
               and str(data.get('qq') or data.get('user_id') or data.get('id') or '') == bot
               for part in metadata.get('parts') or ())


def mention_required(policy, target):
    if policy is None:
        return False, None
    result = policy.explain(target, bypass_cache=True)
    policy._receipt(target, current=result['current'])
    return result['values'].get('require_mention') is True, result['version']

class QQIngress:
    platform='qq'
    def __init__(self, store, resolve_session=None, *, prepare_media=None, bot_user_id=None, prepare_immediately=True,route=None,config=None,root=None,router_fn=None,gateway=None):
        from azimuthd.core.policy.routes.live_policy import policy_from_config
        self.store,self.route,self.config,self.root=store,route,config,root
        self.live_policy = policy_from_config({**(root or {}), '_policy_boundary': 'qq.ingress',
                                               '_policy_on_demand': True})
        self.router_fn=router_fn
        self.gateway=gateway
        self.core=Ingress(store,resolve_session,prepare_media=prepare_media,prepare_immediately=prepare_immediately)
        self.core.messages.platform='qq'
        self.inbound=Inbound.for_store(self.core, store)
        if route:self.core.messages.preparation_target=Target('qq',str(route['group_id']))
        self.bot_user_id = str(bot_user_id) if bot_user_id is not None else None

    def session(self,source_key,*,source_context=None,persist=True):
        from azimuthd.surfaces.qq.product.bindings import build_session
        return build_session(self.store,self.route,self.config,self.root,request_key=source_key,
                             source_context=source_context,persist=persist)

    async def _resolve_inline_reply_prefix(self, group: str, reply_to_mid: str, session, workspace: Path | None) -> str:
        if not reply_to_mid:
            return ''
        sess_cfg = getattr(session, 'config', None) or {}
        from azimuthd.surfaces.qq.product.calibration_history import message_ids
        from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
        if signed_message_id(reply_to_mid) in message_ids(getattr(self.store, 'path', None), group):
            return ''
        qqbot_url = (
            getattr(self.gateway, 'base_url', None)
            or (getattr(self.config, 'qqbot_base_url', None) if self.config is not None else None)
            or sess_cfg.get('qqbot_base_url')
        )
        bot_qq_id = str(
            self.bot_user_id
            or (getattr(self.config, 'bot_qq_id', '') if self.config is not None else '')
            or sess_cfg.get('bot_qq_id')
            or ''
        )
        if qqbot_url:
            import httpx
            from azimuthd.surfaces.qq.product.context import _has_established_thread, _normalize_gateway_row, _thread_bot_message_ids
            from azimuthd.surfaces.qq.product.context_support.qq_view import format_reply_preview_snippet, resolve_member_roster
            from azimuthd.surfaces.qq.product.external_display import enrich_external_display_entry, lookup_external_display_by_message_id
            try:
                headers = (
                    getattr(self.gateway, 'headers', None)
                    or (getattr(self.config, 'qqbot_headers', None) if self.config is not None else None)
                    or sess_cfg.get('qqbot_headers')
                    or None
                )
                shared_client = getattr(self.gateway, 'client', None)
                if shared_client is not None:
                    resp = await shared_client.get(
                        f"{str(qqbot_url).rstrip('/')}/api/messages/get",
                        params={'chat_id': str(group), 'message_id': str(reply_to_mid)},
                        headers=headers,
                    )
                else:
                    async with httpx.AsyncClient(timeout=1.5, trust_env=False) as client:
                        resp = await client.get(
                            f"{str(qqbot_url).rstrip('/')}/api/messages/get",
                            params={'chat_id': str(group), 'message_id': str(reply_to_mid)},
                            headers=headers,
                        )
                if resp.is_success:
                    body = resp.json()
                    raw_msg = body.get('message') if isinstance(body, dict) and body.get('status') == 'ok' else None
                    norm = _normalize_gateway_row(raw_msg, str(group), bot_qq_id) if isinstance(raw_msg, dict) else None
                    if norm is not None:
                        clean_reply_mid = signed_message_id(reply_to_mid) or str(reply_to_mid).strip()
                        db_ref = getattr(self.store, 'db', None) if self.store is not None else sess_cfg.get('core_db')
                        ext_rec = lookup_external_display_by_message_id(db_ref, str(group), clean_reply_mid) if db_ref is not None else None
                        if ext_rec is not None:
                            norm = enrich_external_display_entry(
                                norm,
                                ext_rec,
                                is_public=sess_cfg.get('access') == 'public',
                                is_semi_public=sess_cfg.get('access') == 'semi_public',
                                visible_source_groups=sess_cfg.get('visible_source_groups'),
                                include_full_text_on_non_root=True,
                            )
                        t_sender = str(norm.get('sender_id') or 'unknown').strip() or 'unknown'
                        established = bool(session is not None and _has_established_thread(session))
                        own_bot_mids = _thread_bot_message_ids(session) if (established and session is not None) else set()
                        is_own_thread_bot = established and ext_rec is None and clean_reply_mid in own_bot_mids
                        _, by_id = resolve_member_roster([norm], workspace=workspace, bot_qq_id=bot_qq_id)
                        snippet = format_reply_preview_snippet(norm, by_id, omit_text=is_own_thread_bot)
                        if snippet:
                            escaped = snippet.replace('"', "'")
                            return f'(回复 {t_sender} "{escaped}") '
                        return f'(回复 {t_sender}) '
            except Exception:
                pass
        return f'(回复 msg:{reply_to_mid}) '

    async def receive(self, envelope, *, mode=None,session=None,self_quote_probe=False):
        event = envelope.get('message', envelope) if isinstance(envelope.get('message'), dict) else envelope
        metadata = event.get('metadata') or {}
        if isinstance(metadata, str):
            metadata = json.loads(metadata) if metadata.strip() else {}
        content = event.get('text', event.get('content', ''))
        wire_parts = content if isinstance(content, list) else event.get('parts') or []
        if not metadata.get('parts') and wire_parts:
            metadata = {**metadata, 'parts': wire_parts}
        from azimuthd.surfaces.qq.product.router import extract_reply_to, inflight_self_quote, route_private_message, route_public_message
        reply_to_mid = extract_reply_to(event, metadata)
        plain_text = (
            ''.join(p.get('data', {}).get('text', p.get('text', '')) for p in content if isinstance(p, dict) and p.get('type') == 'text')
            if isinstance(content, list)
            else str(content or '')
        )
        route_meta = None
        archived = False
        if self.route:
            gid=str(self.route['group_id']);binding=self.config.bindings[gid]
            if str(event.get('group_id') or event.get('chat_id'))!=gid:raise ValueError('QQ binding target mismatch')
            sender=str(event.get('sender_id') or '')
            if sender==str(self.config.bot_qq_id) or not binding.accepts_sender(sender,self.config.authorized_senders):return None
        elif self_quote_probe:
            return None
        if self.route:
            message_id = event.get('message_id') or event.get('id')
            if message_id is not None:
                self.inbound.archive_only(Target('qq',gid), ArchiveEvent(
                    'qq:'+gid+':'+str(message_id), str(message_id), 'message_new', plain_text))
                archived = True
            if not self_quote_probe:
                from azimuthd.surfaces.qq.product.commands import receive
                controlled=await receive(self,event,interrupt=lambda session,turn:interrupt_worker(self.store,session,turn))
                if controlled is not None:return controlled
        if self.bot_user_id is not None and str(event.get('sender_id')) == self.bot_user_id:
            return None
        group = event.get('group_id') or event.get('chat_id')
        message_id = event.get('message_id') or event.get('id')
        if not group or message_id is None:
            raise CortexError('qq_input_identity_missing', category='input')
        if not archived:
            self.inbound.archive_only(Target('qq',str(group)), ArchiveEvent(
                'qq:'+str(group)+':'+str(message_id), str(message_id), 'message_new', plain_text))
        target, source_key = Target('qq', str(group)), f'qq:{group}:{message_id}'
        actor = str(event.get('sender_id') or '')
        if not self.route:
            from azimuthd.core.host.lifecycle.update.im_commands import parse, host_config
            if (argument := parse(plain_text)) is not None:
                from azimuthd.core.edge.ports.contracts import UpdateCommand
                from azimuthd.surfaces.qq.product.commands import _attach_control_reply_to
                target = session.target if session else Target('qq', str(group))
                result = await self.core.submit(UpdateCommand(
                    target=target, session_id=session.session_id if session else None, argument=argument,
                    config_path=host_config(self.store, getattr(self, 'update_config_path', None))),
                    context=IngressContext(source_key=f'qq:{group}:{message_id}',
                        actor=str(event.get('sender_id') or ''), presenter='azimuthd.surfaces.qq.product.commands:present'))
                _attach_control_reply_to(self.store, result.session_id, result.item_id, str(message_id))
                return result.item_id
        required, version = mention_required(self.live_policy, target)
        if required:
            if not mentions_bot(metadata, self.bot_user_id or getattr(self.config, 'bot_qq_id', None)):
                log.debug("QQ chat left in archive: group=%s policy=%s reason=mention_required", group, version)
                return None
            log.debug("QQ structured mention: group=%s policy=%s", group, version)
        if self_quote_probe and not inflight_self_quote(self.store, gid, reply_to_mid, sender, metadata, self.route):
            return None
        if self.route and session is None:
            gid = str(self.route['group_id'])
            mid = str(message_id)
            sender = str(event.get('sender_id') or '')
            source_key = 'qq:' + gid + ':' + mid
            existing_row = self.inbound.existing(source_key)
            if existing_row is not None:
                session = self.store.session(existing_row['session_id'])
            else:
                src_ctx = {
                    'source_message_id': mid,
                    'metadata': metadata,
                    **({'reply_to_message_id': reply_to_mid} if reply_to_mid else {}),
                }
                if self.route.get('session_mode') == 'per_request':
                    if self_quote_probe:
                        routed_session = inflight_self_quote(self.store, gid, reply_to_mid, sender, metadata, self.route)
                        if routed_session is None:
                            return None
                        routed_mode, route_meta = 'steer', {'reason': 'self_quote_inflight'}
                    else:
                        routed_session, routed_mode, route_meta = await route_public_message(
                            self.store,
                            gid,
                            sender_id=sender,
                            text=plain_text,
                            reply_to_mid=reply_to_mid,
                            metadata=metadata,
                            route=self.route,
                            config=self.config,
                            root=self.root,
                            router_fn=self.router_fn,
                        )
                    if routed_session is not None:
                        from azimuthd.surfaces.qq.product.bindings import refresh_public_session
                        session = refresh_public_session(self.store, routed_session, self.route, self.config, self.root)
                        mode = mode or routed_mode
                    else:
                        # First publication is atomic with Inbox admission;
                        # inline reply/media enrichment below can await.
                        session = self.session(source_key, source_context=src_ctx,persist=False)
                else:
                    from azimuthd.surfaces.qq.product.bindings import qq_session_key
                    root_sid = qq_session_key(gid, self.route)
                    try:
                        self.store.session(root_sid)
                    except KeyError:
                        self.session('route-check')
                    binding = self.config.bindings.get(gid) if self.config is not None else None
                    qq_thread_mode = str(
                        self.route.get('qq_thread_mode')
                        or (getattr(binding, 'qq_thread_mode', None) if binding is not None else None)
                        or 'routed'
                    )
                    if qq_thread_mode in ('coordinator', 'direct'):
                        from azimuthd.surfaces.qq.product.bindings import refresh_private_session
                        session = refresh_private_session(
                            self.store,
                            root_sid,
                            self.route,
                            self.config,
                            self.root,
                        )
                        mode = mode or 'steer'
                        route_meta = {
                            'reason': 'coordinator_main_thread' if qq_thread_mode == 'coordinator' else 'direct_group_thread',
                            'session_id': session.session_id,
                            'reply_to_mid': reply_to_mid,
                        }
                    else:
                        routed_session, routed_mode, route_meta = await route_private_message(
                            self.store,
                            gid,
                            message_id=mid,
                            sender_id=sender,
                            text=plain_text,
                            reply_to_mid=reply_to_mid,
                            metadata=metadata,
                            source_context=src_ctx,
                            route=self.route,
                            config=self.config,
                            root=self.root,
                            router_fn=self.router_fn,
                        )
                        session = routed_session
                        mode = mode or routed_mode
        from azimuthd.surfaces.qq.gateway.protocol.history_protocol import history_provider
        namespace=LEGACY_NAMESPACE if history_provider(event)==ID_CURSOR else ''
        # Reuse the current QQ row/media vocabulary (image_url, qq_record,
        # voice, attachment), rather than requiring synthetic Cortex messages.
        from azimuthd.surfaces.qq.gateway.protocol.attachments import history_media_references
        raw_media_parts = [p for p in metadata.get('parts', []) if isinstance(p, dict)]
        # Exclude legacy cross-injected quoted media whose `source_message_id` belongs to another message.
        media_parts = [
            p for p in raw_media_parts
            if not (p.get('source_message_id') and str(p.get('source_message_id')).strip() != str(message_id))
        ]
        unprepared = [p for p in media_parts if not p.get('local_path')]
        refs = history_media_references({'metadata': {**metadata, 'parts': unprepared}})
        for p in unprepared:
            if ((p.get('type') == 'attachment' and p.get('kind') == 'audio')
                    or (p.get('type') == 'media' and p.get('kind') in {'image', 'audio', 'voice', 'file', 'video'})):
                refs.append({**p, 'index': p.get('media_index') or len(refs) + 1})
        refs = tuple({**p, 'platform': 'qq', 'source_group_id': str(p.get('source_group_id') or group),
                      'source_message_id': str(p.get('source_message_id') or message_id),
                      'message_namespace':namespace} for p in refs)
        prepared = local_media(event) + tuple(Part('image' if p.get('kind') == 'image' or p.get('type') == 'image_url' else
                                                  'audio' if p.get('kind') in {'voice', 'audio'} or p.get('type') in {'voice', 'qq_record'} else 'file',
                                                  path=str(p['local_path']), name=p.get('name', ''))
                                              for p in media_parts if p.get('local_path'))

        ref_session = session
        if ref_session is None:
            try:
                if self.store is not None:
                    try:
                        ref_session = self.store.session('qq:' + str(group))
                    except KeyError:
                        ref_session = None
                if ref_session is None and self.core.resolve_session is not None:
                    cand = self.core.resolve_session('qq', str(group), None)
                    ref_session = await cand if inspect.isawaitable(cand) else cand
            except Exception:
                ref_session = None

        from azimuthd.surfaces.qq.product.context_support.qq_view import resolve_member_roster, strip_raw_cq_codes, strip_synthetic_media_labels
        workspace_raw = (
            getattr(ref_session, 'workspace', None)
            or (self.route.get('workspace') if isinstance(self.route, dict) else None)
        )
        workspace_path = Path(workspace_raw) if workspace_raw else None
        bot_qq_str = str(
            self.bot_user_id
            or (getattr(self.config, 'bot_qq_id', '') if self.config is not None else '')
            or ((getattr(ref_session, 'config', None) or {}).get('bot_qq_id') or '')
        )

        # Preserve real @mentions inline and extract text deterministically from structured parts
        # so `_content_summary` placeholders (`[图片]`, `[语音：...]`, etc.) never leak.
        mentioned_ordered: list[tuple[str, str]] = []
        mentioned_set: set[str] = set()
        structured_texts: list[str] = []
        has_structured_text = False
        for part in media_parts:
            ptype = part.get('type')
            if ptype in {'at', 'mention'}:
                data = part.get('data') or part
                qq_val = str(data.get('qq') or data.get('user_id') or '').strip()
                if qq_val:
                    mentioned_set.add(qq_val)
                    if all(qq_val != existing_qq for existing_qq, _ in mentioned_ordered):
                        mentioned_ordered.append((qq_val, str(data.get('name') or '').strip()))
            elif ptype == 'text':
                t_val = str((part.get('data') or part).get('text') or '')
                if t_val:
                    has_structured_text = True
                    structured_texts.append(t_val)
            elif ptype in {'qq_face', 'qq_mface'}:
                data = part.get('data') or part
                f_val = str(data.get('alt') or data.get('summary') or '[表情]')
                if f_val:
                    has_structured_text = True
                    structured_texts.append(f_val)
        for values in (metadata.get('at_list'), event.get('at_list')):
            for x in (values or []):
                qq_val = str(x).strip()
                if qq_val:
                    mentioned_set.add(qq_val)
                    if all(qq_val != existing_qq for existing_qq, _ in mentioned_ordered):
                        mentioned_ordered.append((qq_val, ''))

        synth_msg = {
            'sender_id': str(event.get('sender_id') or ''),
            'parts': [{'type': 'at', 'qq': qq_val, **({'name': nm} if nm else {})} for qq_val, nm in mentioned_ordered],
        }
        _, roster_by_id = resolve_member_roster([synth_msg], workspace=workspace_path, bot_qq_id=bot_qq_str)

        if has_structured_text:
            raw_content_str = ''.join(structured_texts)
        elif isinstance(content, list):
            raw_content_str = ''.join(
                p.get('data', {}).get('text', p.get('text', '')) for p in content if isinstance(p, dict) and p.get('type') == 'text'
            )
        elif media_parts:
            # Structured parts exist without any `text` segment: strip `_content_summary` media noise from fallback `content`.
            raw_content_str = strip_synthetic_media_labels(str(content or ''))
        else:
            raw_content_str = str(content or '')

        content_cleaned = strip_raw_cq_codes(raw_content_str, roster_by_id=roster_by_id)
        has_subjects = bool(workspace_path is not None and (workspace_path / 'memory' / 'profiles' / 'subjects.json').is_file())
        at_tokens: list[str] = []
        for qq_val, nm in mentioned_ordered:
            if qq_val.lower() == 'all':
                tok = '@全体成员'
            elif has_subjects and qq_val in roster_by_id:
                tok = f'@{roster_by_id[qq_val].stable_name}'
            elif nm.lstrip('@'):
                tok = f"@{nm.lstrip('@')}"
            else:
                tok = f'@{qq_val}'
            if tok not in content_cleaned and f'@{qq_val}' not in content_cleaned:
                at_tokens.append(tok)

        only_mention = all(p.get('type') in {'at', 'mention', 'reply'} or
            (p.get('type') == 'text' and not str((p.get('data') or p).get('text') or '').strip())
            for p in media_parts)
        reply_prefix = await self._resolve_inline_reply_prefix(str(group), reply_to_mid, ref_session, workspace_path) if reply_to_mid else ''

        clean_body = str(content_cleaned or '').strip()
        text_parts: tuple[Part, ...] = ()
        if bot_qq_str and bot_qq_str in mentioned_set and only_mention and not clean_body and not prepared and not refs:
            bare_text = f"{reply_prefix}{' '.join(at_tokens) or f'@{bot_qq_str}'}".strip()
            text_parts = (Part('text', text=bare_text, source='qq:empty-bot-mention'),)
        elif clean_body:
            at_prefix = f"{' '.join(at_tokens)} " if at_tokens else ''
            full_text = f"{reply_prefix}{at_prefix}{clean_body}".strip()
            text_parts = (Part('text', text=full_text),)
        elif reply_prefix and (prepared or refs):
            at_prefix = f"{' '.join(at_tokens)} " if at_tokens else ''
            text_parts = (Part('text', text=f"{reply_prefix}{at_prefix}".strip()),)

        submit_target = session.target if session is not None else Target('qq', str(group))
        submit_source_context = {
            'source_message_id': str(message_id),
            'native_event_time': event.get('timestamp'),
            'message_namespace': namespace,
            'metadata': metadata,
            **({'reply_to_message_id': reply_to_mid} if reply_to_mid else {}),
            **({'routing': route_meta} if route_meta else {}),
        }
        from azimuthd.surfaces.qq.source.role_facts import ROLE_FACT, verified_role_fact
        # Top-level authority evidence is constructed here, never copied from the envelope.
        if fact := await verified_role_fact(self.store, self.route, submit_target, actor, source_key):
            submit_source_context[ROLE_FACT] = fact
        from azimuthd.core.edge.ports.contracts import AuthorInput
        if self_quote_probe:
            # The quoted input can move while we await reply/media enrichment.
            # Resolve custody again in the same write transaction as admission.
            from azimuthd.surfaces.qq.product.bindings import refresh_public_session
            with self.store.tx():
                if self.inbound.existing(source_key):
                    return None
                holder = inflight_self_quote(self.store, str(group), reply_to_mid, actor, metadata, self.route)
                if holder is None:
                    return None
                if session is None or holder.session_id != session.session_id:
                    holder = refresh_public_session(self.store, holder, self.route, self.config, self.root)
                item_id = self.core.messages.admit_parts(
                    platform='qq', channel=str(group), thread=holder.target.thread,
                    source_key=source_key, actor=actor, source_context=submit_source_context,
                    parts=text_parts+prepared, references=refs, mode='steer', session=holder,
                    author_input=AuthorInput(clean_body, reply_prefix) if
                    ('managed_capabilities' in holder.config or holder.config.get('access') == 'semi_public'
                     or self.route.get('admin_worker_target')) else None)
            if item_id and refs and self.core.messages.prepare_media and self.core.messages.prepare_immediately:
                await self.core.messages.prepare_item(item_id)
            return item_id
        return await self.inbound.receive(submit_target, ArchiveEvent(
                'qq:'+str(group)+':'+str(message_id), str(message_id), 'message_new', plain_text),
            actor=str(event.get('sender_id') or ''), admission=submit_source_context,
            parts=text_parts+prepared, references=refs, mode=mode, session=session, text='',
            author_input=AuthorInput(clean_body, reply_prefix) if session and
            ('managed_capabilities' in session.config or session.config.get('access') == 'semi_public'
             or (self.route or {}).get('admin_worker_target')) else None)

    async def submit(self,payload,*,origin_source=None,grant=None,local_automation=False):
        gid=str(payload['group_id'])
        if gid!=str(self.route['group_id']):raise ValueError('provider scope differs from configured route')
        provider=str(payload['source']);event=str(payload['source_event_id']);key='source:'+provider+':'+event
        context={'origin':'source:'+provider,'provider':provider,'event_id':event,
            'origin_source':origin_source or self.route.get('archive_source') or str(self.config.db_path),
            'source_message_id':'external:'+provider+':'+event,'metadata':payload.get('metadata') or {}}
        parts=[Part('text',text=str(payload['message']))]
        if payload.get('image_paths'):
            from azimuthd.core.authority.grants.files.authority import media_authority, source_file
            view = self.session(key, source_context=context, persist=False)
            authority = media_authority(view, grant)
            for raw in payload['image_paths']:
                path = Path(raw)
                if not path.is_absolute():
                    path = Path(view.workspace) / path
                with source_file(authority, path):
                    pass
                parts.append(Part('image',path=str(path),name=path.name))
        with self.store.tx():
            session=self.session(key,source_context=context)
            from azimuthd.core.custody.inbox.surface_control import input_by_source
            prior = input_by_source(self.store, key)
            if prior is not None and prior['session_id'] == session.session_id:
                return {'status': 'queued', 'task_id': prior['item_id']}
            actor='external:'+provider
            if local_automation:
                # This keyword is only supplied by an installed in-process
                # workflow. The external HTTP entry never binds local identity.
                from azimuthd.core.authority.grant import Audience
                from azimuthd.core.authority.field_policy import field_key
                from azimuthd.core.authority.model import TaskAuthority
                from azimuthd.core.authority.task_authority import capture_obligation, grant_for_task
                from azimuthd.core.edge.ports.wire import uid
                if session.config.get('access') != Audience.PRIVATE:
                    raise PermissionError('local automation requires its configured private target')
                actor = 'local:automation'
                task = TaskAuthority(uid(), actor, field_key(session.target), session.session_id,
                                     source_message_refs=(key,))
                captured = grant_for_task(self.store, session, task)
                if not captured.allows('service.dispatch', field_key(session.target)):
                    raise PermissionError('local automation dispatch is not granted')
                context['task_authority_id'] = capture_obligation(self.store, self.store.db, task, captured).task_id
            item_id=self.core.messages.admit_parts(platform=session.target.platform, channel=session.target.channel,
                thread=session.target.thread, source_key=key, parts=parts, actor=actor,
                kind='provider', session=session, source_context=context)
        return {'status':'queued','task_id':item_id}

    async def recover_preparing(self,**kwargs):return await self.core.recover_preparing(**kwargs)
    async def prepare_item(self,*args,**kwargs):return await self.core.prepare_item(*args,**kwargs)


class QQReliableIntake:
    """Gateway retains custody until SQLite admission has committed.

    Consumer identity/modes come from the existing binding configuration. This
    class adds no owner list, opens no harness, and never finally-ACKs a failed
    admission. A repeated event resolves to the same Inbox item.
    """
    def __init__(self, qq, ingress, *, consumer_id, group_id, channel,
                 modes=('all',), actors=(), admin_ids=(), poll_timeout=20,
                 on_admitted=None, on_error=None, on_recovered=None, on_polled=None,
                 reconnect_grace_seconds=None):
        self.qq, self.ingress = qq, ingress
        self.consumer_id, self.group_id, self.channel = consumer_id, str(group_id), channel
        self.modes, self.actors, self.admin_ids = modes, actors, admin_ids
        self.poll_timeout, self.on_admitted, self.on_error = poll_timeout, on_admitted, on_error
        self.on_recovered=on_recovered
        self.on_polled=on_polled
        self.registered = False
        self.phase = 'subscribe'
        self.failure = None
        self.reconnect_grace_seconds = reconnect_grace_seconds
        self.retry_observer = None

    def health(self):
        progress = dict(getattr(self.qq, 'poll_health', {}))
        observing = (self.failure and self.retry_observer is not None
                     and self.retry_observer.started is not None and self.retry_observer.reported is None)
        return {**progress, 'state': 'reconnecting' if observing else 'degraded' if self.failure else 'ok' if progress.get('last_success_at') else 'starting',
                'phase': self.phase, 'failure': self.failure}

    async def once(self):
        if not self.registered:
            self.phase = 'subscribe'
            await invoke(self.qq.reliable_subscribe, self.consumer_id, self.group_id, self.channel,
                         modes=self.modes, actors=self.actors, admin_ids=self.admin_ids)
            self.registered = True
        self.phase = 'poll'
        failed_phase = self.failure['phase'] if self.failure else None
        ack_response_lost = (failed_phase == 'ack' and transport_error_name(self.failure.get('code')))
        # A zero-timeout poll still checks the durable queue; it only skips
        # waiting for new messages. Don't spend the retry grace idle after
        # reconnect. Failures an empty poll cannot repair keep long polling.
        can_validate_recovery = failed_phase in {'subscribe', 'poll'} or ack_response_lost
        result = await invoke(self.qq.reliable_poll, self.consumer_id,
                              0 if can_validate_recovery else self.poll_timeout)
        if self.failure:
            # A validated poll repairs subscribe/poll transport. An empty poll
            # after a failed ACK also proves that ACK committed: Gateway retains
            # an event until durable admission and ACK, so no pending event
            # means the ACK whose response was lost took effect. A redelivered
            # event still has to pass admit/ACK/callback below.
            ack_committed = ack_response_lost and result['status'] == 'timeout'
            if failed_phase in {'subscribe', 'poll'} or ack_committed:
                self.failure = None
                if self.retry_observer is not None:self.retry_observer.applied()
        if self.on_polled:
            await callback(self.on_polled, result)
        if result['status'] == 'timeout':
            return None
        inbound = result['message']
        self.phase = 'admit'
        item = (await self.ingress.receive(inbound, self_quote_probe=True)
                if result.get('self_quote_probe') is True else await self.ingress.receive(inbound))
        # receive returns only after durable intake/preparing references exist.
        self.phase = 'ack'
        await invoke(self.qq.reliable_ack, self.consumer_id, result['position'], str(inbound['message_id']))
        self.phase = 'callback'
        if item is not None and self.on_admitted:
            await callback(self.on_admitted, item)
        if item is not None and self.on_recovered:
            await callback(self.on_recovered,item)
        self.failure = None
        return item

    async def run(self, stop):
        import asyncio
        delay = 1
        reports = set()

        async def finish_report(result):
            try:await result
            except Exception:log.exception('QQ intake error reporter failed for group %s',self.group_id)

        def report(exc):
            # Invoke loop-bound synchronous callbacks immediately: they inspect
            # the retained failed phase, not a later in-flight subscribe/poll.
            try:result = self.on_error(exc) if self.on_error else None
            except Exception:
                log.exception('QQ intake error reporter failed for group %s',self.group_id)
                return
            if inspect.isawaitable(result):
                task = asyncio.create_task(finish_report(result))
                reports.add(task)
                task.add_done_callback(reports.discard)

        grace = DEFAULT_RETRY_GRACE_SECONDS if self.reconnect_grace_seconds is None else self.reconnect_grace_seconds
        failures = self.retry_observer = RetryObserver(grace, report, None, stop,
                                                      label='QQ reliable intake '+self.group_id)
        try:
            while not stop.is_set():
                try:
                    await self.once()
                    # A successful empty poll does not repair a previous event
                    # admission/ACK/callback failure. once() owns that boundary.
                    if self.failure is None:failures.applied()
                    delay = 1
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    from azimuthd.surfaces.qq.product.provider import exception_detail
                    self.failure = {**exception_detail(exc), 'phase': self.phase}
                    self.registered = False
                    # ACK is an idempotent Gateway transport step: the message
                    # is already durably admitted, and Gateway replays the same
                    # position until the ACK commits. A single broken connection
                    # therefore belongs inside the retry grace exactly like
                    # subscribe/poll. Admission/callback failures stay immediate.
                    failures.failed(exc, retryable=self.phase in {'subscribe','poll','ack'} and retryable_transport(exc))
                    # With 1/2/4/8s backoff the next unbounded retry after t=15
                    # would be t=31, past the default 30s grace. Try at t=23
                    # while the episode is still unreported. Sustained faults
                    # resume the original backoff once the grace has elapsed.
                    wait = min(delay, 8) if failures.timer is not None else delay
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=wait)
                    except TimeoutError:
                        pass
                    delay = min(30, delay * 2)
        finally:
            failures.close()
            if reports:await asyncio.gather(*reports)

async def run(config,store,stop):
    import asyncio
    from azimuthd.core.host.composition.configuration import credentials
    from azimuthd.core.host.composition.route_bindings import StoredBindings
    from azimuthd.core.custody.inbox.messages import media_recovery
    from azimuthd.surfaces.qq.product.provider import QQGateway
    cfg=config['ingress']['qq'];keys=credentials(cfg['credential_file']) if cfg.get('credential_file') else {}
    gateway=QQGateway(cfg['base_url'],token=keys.get('QQ_API_TOKEN'))
    from azimuthd.surfaces.qq.product.media import MediaAdapter
    media=MediaAdapter.from_config(cfg,artifact_dir=config['state_dir']+'/inbound-media')
    ingress=QQIngress(store,StoredBindings(store),prepare_media=media.prepare,prepare_immediately=False,bot_user_id=cfg.get('bot_user_id') or cfg.get('bot_qq_id'),gateway=gateway)
    ingress.update_config_path = config.get('_config_path')
    def report(error):store.incident('qq-intake',{'code':type(error).__name__,'detail':str(error)})
    receivers=[QQReliableIntake(gateway,ingress,consumer_id=b['consumer_id'],group_id=b['group_id'],channel=b['channel'],
                               modes=b.get('modes',['all']),actors=b.get('actors',[]),admin_ids=b.get('admin_ids',[]),on_error=report,
                               reconnect_grace_seconds=config.get('qq_intake_reconnect_grace_seconds'))
               for b in cfg['bindings']]
    tasks=[asyncio.create_task(r.run(stop)) for r in receivers]
    tasks.append(asyncio.create_task(media_recovery(ingress,store,stop)))
    try:await stop.wait()
    finally:
        for task in tasks:task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True);await media.close();await gateway.close()
