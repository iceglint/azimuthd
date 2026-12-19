from __future__ import annotations
from azimuthd.surfaces.qq.gateway.endpoints import gateway_url
import asyncio
import json
import logging
import time
from pathlib import Path
import httpx
from azimuthd.core.edge.ports.contracts import CortexError, Part, ReadbackPending, Target, part_media_paths
from azimuthd.core.edge.ports.transport import invoke, error, ProviderTransform
from azimuthd.core.authority.grants.files.media_transport import source
from azimuthd.core.authority.grants.files.authority import FileError, PlatformRejected
from azimuthd.surfaces.qq.gateway.outbound_rejection import GroupSendTemporarilyRejected, group_membership_rejected, group_send_temporarily_rejected
from azimuthd.surfaces.qq.product.presentation import Presentation, prepare_parts, presentation_options

log = logging.getLogger(__name__)


def exception_detail(exc):
    """Preserve transport causes hidden by httpcore's exception mapping."""
    chain, seen = [], set()
    current = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        item = {'type': type(current).__name__, 'module': type(current).__module__, 'detail': str(current)}
        if getattr(current, 'errno', None) is not None:
            item['errno'] = current.errno
        chain.append(item)
        current = current.__cause__ or current.__context__
    return {'code': type(exc).__name__, 'detail': str(exc), 'exceptions': chain}

def legacy_target(target):
    return {'platform':'qq','group_id':target.channel}

class QQGateway:
    """Canonical qqbot outbound + existing message database read surfaces."""
    def __init__(self, base_url, *, client=None, token=None, headers=None):
        self.owned = client is None
        self.headers = headers or ({'Authorization': 'Bearer ' + token} if token else {})
        self.client = client or httpx.AsyncClient(timeout=30, trust_env=False)
        self.base_url = base_url.rstrip('/')
        # Current receiver progress only; no additional history or database.
        self.poll_health = {'successful_polls': 0, 'transport_errors': 0, 'transport_retries': 0,
                            'last_success_at': None, 'last_status': None, 'last_error_at': None, 'last_error': None}

    async def _request(self, method, path, **kwargs):
        result = await self.client.request(method, self.base_url + path, headers=self.headers or None, **kwargs)
        result.raise_for_status()
        return result.json()

    async def _post_outbound_write(
        self,
        path: str,
        payload: dict,
        *,
        expected_group: int,
        error_prefix: str,
        target_mismatch_code: str,
        require_ok_status: bool = False,
        include_verification: bool = False,
        timeout: float | None = None,
    ) -> dict:
        post_kwargs = {'headers': self.headers or None, 'json': payload}
        if timeout is not None:
            post_kwargs['timeout'] = timeout
        from azimuthd.core.edge.ports.managed_transport import before_write
        before_write()
        response = await self.client.post(self.base_url + path, **post_kwargs)
        try:
            body = response.json()
        except ValueError:
            body = response.text
        # Verification errors echo the wire payload. Media bytes are generated
        # from the original Part, not useful incident diagnostics or receipts.
        if isinstance(body, dict) and isinstance(body.get('error_detail'), dict):
            echoed = body['error_detail'].get('original_message')
            if isinstance(echoed, list):
                body = {**body, 'error_detail': {**body['error_detail'], 'original_message': [
                    {**part, 'data': '[image bytes omitted]'}
                    if isinstance(part, dict) and part.get('type') == 'image_base64' else part
                    for part in echoed]}}
        detail = json.dumps({'http_status': response.status_code, 'response': body}, ensure_ascii=False)
        # Both the current gateway (not_sent) and older ones (unknown) carry
        # the structured OneBot refusal. Free-form HTTP error text is not proof.
        if (response.status_code == 502 and isinstance(body, dict)
                and body.get('status') == 'error' and body.get('outcome') in ('not_sent', 'unknown')
                and group_send_temporarily_rejected(body)):
            raise GroupSendTemporarilyRejected(detail)
        outcome = body.get('outcome') if isinstance(body, dict) else None
        if outcome not in {'rejected', 'failed', 'confirmed'} and group_membership_rejected(body):
            raise CortexError(f'{error_prefix}:DeliveryRejectedError', detail, category='delivery')
        # Gateway explicit outcomes describe whether a write happened, even on 502.
        # Schema/auth errors have only HTTP status + detail; avoid retrying 422.
        if response.is_error and outcome not in {'rejected', 'failed', 'unknown'}:
            try:
                response.raise_for_status()
            except httpx.HTTPStatusError as exc:
                failure = error(exc, writing=True)
                failure.detail = detail
                raise failure from exc
        if not isinstance(body, dict):
            raise CortexError(f'{error_prefix}:invalid_response', detail, category='delivery', retryable=True, uncertain=True)
        status_bad = require_ok_status and body.get('status') != 'ok'
        if status_bad or outcome != 'confirmed' or not body.get('message_id'):
            rejected = outcome in {'rejected', 'failed'} or body.get('status') == 'rejected'
            failure = CortexError(
                f"{error_prefix}:{body.get('error_kind') or outcome or 'unconfirmed'}",
                detail,
                category='delivery',
                retryable=not rejected,
                uncertain=not rejected,
            )
            if include_verification or body.get('verification'):
                failure.delivery_context = {'qq_verification': body.get('verification') or {}}
            raise failure
        if body.get('target') != {'type': 'group', 'id': expected_group}:
            raise CortexError(target_mismatch_code, category='delivery', uncertain=True)
        return body

    async def send_canonical_group(self, group, message):
        return await self._post_outbound_write(
            '/api/outbound/send',
            {'target': {'type': 'group', 'id': int(group)}, 'message': message},
            expected_group=int(group),
            error_prefix='qq',
            target_mismatch_code='qq_target_mismatch',
            require_ok_status=True,
            include_verification=True,
        )

    async def message_by_id(self, group, message_id, *, recover_outbound=False):
        params = {'chat_id': group, 'message_id': message_id}
        if recover_outbound:
            params['recover_outbound'] = 'true'
        body = await self._request('GET', '/api/messages/get', params=params)
        if body.get('status') == 'not_found':
            return None
        row = body.get('message')
        if body.get('status') != 'ok' or not isinstance(row, dict):
            raise CortexError('qq_message_read_failed', category='history', retryable=True)
        return row

    async def controller_context(self, group, current_message_id, *, before=0):
        body = await self._request(
            'GET',
            '/api/controller-bridge/context',
            params={
                'group_id': int(group),
                'current_message_id': int(current_message_id),
                'before': min(10, max(0, int(before))),
            },
        )
        if (
            body.get('schema') != 'qq-controller-context.v1'
            or str(body.get('group_id') or '') != str(group)
            or str(body.get('current_message_id') or '') != str(current_message_id)
            or body.get('context_status') not in {'complete', 'partial', 'unavailable'}
        ):
            raise CortexError('qq_context_read_failed', category='history', retryable=True)
        return body

    async def native_message(self, body):
        return await self._post_outbound_write(
            '/api/native-mentions/send',
            body,
            expected_group=body['group_id'],
            error_prefix='qq_native',
            target_mismatch_code='qq_native_target_mismatch',
            timeout=45,
        )

    async def history_page(self, group, *, cursor=None, limit=100):
        offset = int(cursor or 0)
        body = await self._request('GET', '/api/messages/query', params={'chat_id': group, 'offset': offset, 'limit': limit})
        if body.get('status') != 'ok' or not isinstance(body.get('messages'), list):
            raise CortexError('qq_history_read_failed', category='history', retryable=True)
        rows = body['messages']
        more = body.get('has_more', len(rows) == limit)
        return {'messages': rows, 'next_cursor': str(offset + len(rows)) if more else None, 'has_more': bool(more)}

    async def reliable_subscribe(self, consumer_id, group_id, channel, *, modes=None, actors=None, admin_ids=None):
        body = await self._request('POST', '/api/reliable/subscribe', json={
            'consumer_id': consumer_id, 'chat_id': str(group_id), 'channel': channel,
            'modes': list(modes or ['all']), 'actors': list(actors or []), 'admin_ids': list(admin_ids or [])})
        if body.get('status') != 'ok' or body.get('consumer_id') != consumer_id:
            raise CortexError('qq_reliable_subscribe_failed', category='input', retryable=True)
        return body

    async def reliable_poll(self, consumer_id, timeout):
        # Poll only marks a durable pending position; it never ACKs. Replaying
        # after a broken HTTP connection therefore returns the same unACKed
        # event, unlike replaying an outbound send. httpcore discards the failed
        # connection. One retry handles that reconnect; sustained failure still
        # reaches the receiver's existing incident/backoff path.
        for attempt in range(2):
            try:
                body = await self._request('POST', '/api/reliable/poll', json={
                    'consumer_id': consumer_id, 'timeout': timeout, 'probe_self_quote': True},
                                           timeout=max(30, timeout + 15))
                break
            except (httpx.NetworkError, httpx.RemoteProtocolError) as exc:
                self.poll_health.update(last_error_at=time.time(), last_error=exception_detail(exc))
                self.poll_health['transport_errors'] += 1
                if attempt:
                    raise
                self.poll_health['transport_retries'] += 1
                log.warning('QQ durable poll reconnect for consumer %s: %s', consumer_id,
                            json.dumps(self.poll_health['last_error'], ensure_ascii=False))
        if body.get('consumer_id') != consumer_id or body.get('status') not in {'event', 'timeout'}:
            raise CortexError('qq_reliable_poll_invalid', category='input', retryable=True)
        if body['status'] == 'event' and (not isinstance(body.get('message'), dict)
                or type(body.get('position')) is not int or body['position'] <= 0):
            raise CortexError('qq_reliable_event_invalid', category='input', retryable=True)
        self.poll_health['successful_polls'] += 1
        self.poll_health.update(last_success_at=time.time(), last_status=body['status'])
        return body

    async def reliable_ack(self, consumer_id, position, message_id):
        body = await self._request('POST', '/api/reliable/ack', json={
            'consumer_id': consumer_id, 'position': position, 'message_id': str(message_id)})
        if body.get('status') != 'acknowledged' or body.get('consumer_id') != consumer_id or body.get('acknowledged_position') != position:
            raise CortexError('qq_reliable_ack_not_confirmed', category='input', retryable=True)
        return body

    async def set_reaction(self, message_id, emoji_id, *, set_reaction=True):
        try:
            body = await self._request('POST', '/api/delivery/reaction', json={
                'source_message_id': int(message_id), 'emoji_id': int(emoji_id), 'set_reaction': bool(set_reaction)})
        except httpx.HTTPStatusError as exc:
            # Gateway preserves the upstream response inside its HTTP 502.
            # A missing native target cannot acquire/remove a reaction. Keep
            # that distinct from a successful write and a retryable outage.
            try:
                body = exc.response.json()
            except ValueError:
                body = None
            action = body.get('gateway_action') if isinstance(body, dict) else None
            if (exc.response.status_code in (404, 501)
                    or isinstance(action, dict) and action.get('reason') == 'onebot_action_unavailable'
                    or isinstance(body, dict) and body.get('detail') == 'onebot_action_unavailable'):
                raise CortexError('qq_reaction_unsupported', category='presentation') from exc
            if (exc.response.status_code == 422 and isinstance(body, dict)
                    and body.get('detail') == 'reaction_target_missing'):
                raise CortexError('qq_reaction_target_missing', category='presentation') from exc
            native = action.get('response') if isinstance(action, dict) else None
            if (exc.response.status_code == 502 and isinstance(native, dict)
                    and action.get('type') == 'set_reaction' and action.get('status') == 'error'
                    and str(action.get('message_id')) == str(message_id)
                    and native.get('status') == 'failed' and native.get('retcode') == 100):
                if native.get('wording') == f'OIDB error 65018 on 0x9082_{1 if set_reaction else 2}: 群消息不存在':
                    raise CortexError('qq_reaction_target_missing', json.dumps(body, ensure_ascii=False),
                                      category='presentation') from exc
                # An add replay can be rejected precisely because the desired
                # reaction is already present. Preserve the native receipt as
                # its confirmation basis; it cannot confirm a removal.
                if set_reaction and native.get('wording') == 'OIDB error 65002 on 0x9082_1: 已经设置过该表情':
                    return {**body, 'status': 'ok', 'confirmation_basis': 'native_already_set'}
                if not set_reaction and native.get('wording') == 'OIDB error 65003 on 0x9082_2: 未设置过该表情':
                    return {**body, 'status': 'ok', 'confirmation_basis': 'native_already_absent'}
            raise
        if body.get('status') != 'ok':
            raise CortexError('qq_reaction_failed', str(body), category='delivery', retryable=True)
        return body

    async def close(self):
        if self.owned:
            await self.client.aclose()


class RecoverableQQFiles:
    """Keep the existing stream implementation, relax only its attribution gate.

    A catalogue delta with one new matching file is sufficient lightweight
    evidence for ordinary delivery. No unreceived upload ACK is invented.
    """
    def __new__(cls, registry_file, *, client_factory=httpx.AsyncClient):
        from azimuthd.surfaces.qq.gateway.file_transport import QQFiles
        return QQFiles(registry_file, client_factory=client_factory, allow_catalogue_delta=True)


class QQProvider(ProviderTransform):
    from azimuthd.core.edge.ports.managed_transport import send_managed
    presentation_prepare=staticmethod(prepare_parts)

    @staticmethod
    def normalize_target(target: Target) -> Target:
        if target.platform != 'qq':
            return target
        from azimuthd.surfaces.qq.product.bindings import normalize_qq_thread_id

        channel = str(target.channel or '').strip()
        thread = normalize_qq_thread_id(channel, target.thread)
        return Target('qq', channel, thread)

    async def prepare_parts(self,target,parts,*,session,force_markdown_images=False):
        return await prepare_parts(
            session,
            parts,
            force_markdown_images=force_markdown_images,
            allow_image_forward=self.forward_available,
            text_forward_threshold=self.text_forward_threshold(target, session=session),
        )
    async def live_member_role(self, route, actor):
        """Resolve the currently bound OneBot service, never ingress role hints."""
        from urllib.parse import urlsplit
        root = getattr(self, 'root_config', {}) or {}
        raw = route.get('configuration') or {}
        endpoint = raw.get('napcat_base_url') or (
            (root.get('providers') or {}).get('qq') or {}).get('napcat_base_url')
        if not endpoint:
            return None
        url = urlsplit(endpoint)
        if url.hostname not in {'127.0.0.1', '::1', 'localhost'} or url.scheme != 'http':
            return None
        group, user = int(route['group_id']), int(actor)
        async with httpx.AsyncClient(trust_env=False, timeout=4) as client:
            response = await client.post(endpoint.rstrip('/') + '/get_group_member_info',
                                         json={'group_id': group, 'user_id': user, 'no_cache': True})
            response.raise_for_status()
        payload = response.json()
        if payload.get('status') != 'ok' or payload.get('retcode') != 0:
            return None
        data = payload.get('data') or {}
        return data.get('role') if (str(data.get('group_id')), str(data.get('user_id'))) == (str(group), str(user)) else None

    def task_docs(self, session, *, grant=None):
        from azimuthd.core.authority.grant import session_grant
        from azimuthd.surfaces.qq.product.operations import DOCS
        grant = grant if grant is not None else session_grant(session)
        gates = {'pr:': 'qq.pr', 'personal_preferences:': 'personal_preferences',
                 'history views': 'qq.history', 'schedules.': 'self_schedule',
                 'voice.send:': 'qq.reply', 'reaction:': 'qq.reply',
                 'native.send:': 'qq.reply', 'members.search:': 'qq.members',
                 'forward.': 'qq.forward', 'reply.finish:': 'qq.reply',
                 'observation.finish:': 'qq.observation.reply'}
        return '\n'.join(line for line in DOCS.splitlines()
                         if all(not line.startswith('- ' + key) or any(grant.allows(name) for name in
                                  (action if isinstance(action, tuple) else (action,)))
                                for key, action in gates.items()))

    async def operation(self,context,session,operation,payload):
        from azimuthd.surfaces.qq.product.operations import forward
        return await forward(self,context,session,operation,payload)

    @staticmethod
    def native_quote_caller(store, token):
        from azimuthd.surfaces.qq.product.native_forward import caller

        return caller(store, token)

    def conversation_target(self, target: Target, confirmed: dict) -> Target:
        mid = confirmed.get('message_id') or next(
            (m.get('message_id') for m in (confirmed.get('messages') or []) if isinstance(m, dict) and m.get('message_id')),
            None,
        )
        if not mid:
            raise CortexError('conversation_target_invalid', category='routing')
        return Target('qq', target.channel, str(mid))

    def __init__(self, qq, *, file_backend=None, presentation=None, media_reader=None,
                 image_sender=None, registry_file=None, napcat_base_url=None, client_factory=httpx.AsyncClient,
                 bot_user_id=None, route_table=None, local_forward=False):
        self.qq = qq
        self.presentation = presentation or Presentation(native_markdown=False, native_diff=False,
                                                         markdown_images=True)
        if file_backend is None and (napcat_base_url or registry_file):
            file_backend = RecoverableQQFiles(registry_file or '/nonexistent-cortex-registry', client_factory=client_factory)
            # The active binding, not an unrelated static fleet list, selects
            # transport. target() is not needed because API resolved Target.
            file_backend.bound_transports = {}
        self.files, self.napcat_base_url = file_backend, napcat_base_url
        self.local_forward = local_forward
        self.bot_user_id = str(bot_user_id) if bot_user_id is not None else None
        self.route_table = route_table
        self.media_reader, self.image_sender = media_reader, image_sender or self._canonical_image

    @property
    def forward_available(self):
        return bool(self.local_forward or self.napcat_base_url or self.files)

    def text_forward_threshold(self, target, *, session=None) -> int | None:
        gid = str(target.channel)
        if self.route_table is not None:
            route = self.route_table.qq_group(gid)
            if isinstance(route, dict):
                raw = route.get('qq_text_forward_threshold')
                if raw is None:
                    raw = (((route.get('configuration') or {}).get('bindings') or {}).get(gid) or {}).get('qq_text_forward_threshold')
                if raw is not None:
                    value = int(raw)
                    return value if value > 0 else None
                return None
        if session is not None and session.config.get('qq_text_forward_threshold') is not None:
            value = int(session.config['qq_text_forward_threshold'])
            return value if value > 0 else None
        return None

    def _should_forward_text(self, target, part, payloads) -> bool:
        opts = self.options(part)
        if len(payloads) > 1 or opts.get('forward'):
            return True
        threshold = self.text_forward_threshold(target)
        return bool(threshold is not None and len(part.text) > threshold)

    @staticmethod
    def _metadata(row):
        metadata = row.get('metadata') or {}
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except ValueError:
                metadata = {}
        return metadata if isinstance(metadata, dict) else {}

    @staticmethod
    def _content_matches(row, payload, reply_to=None):
        metadata = QQProvider._metadata(row)
        candidates = {str(row.get('content') if ('content' in row and row.get('content') is not None) else (row.get('text') or ''))}
        if metadata.get('visible_text') is not None:
            candidates.add(str(metadata['visible_text']))
        if reply_to:
            if row.get('reply_to') and str(row.get('reply_to')) != str(reply_to):
                return False
            return bool(candidates & {payload, '[reply]' + payload, '[reply] ' + payload})
        return payload in candidates

    async def set_reaction(self, message_id, emoji_id, *, set_reaction=True):
        if hasattr(self.qq, 'set_reaction'):
            return await invoke(self.qq.set_reaction, message_id, emoji_id, set_reaction=set_reaction)
        return await invoke(self.qq.message_reaction_by_id, str(message_id), emoji_id=int(emoji_id), set_reaction=bool(set_reaction))

    async def _canonical_image(self, target, part, key, receipt, checkpoint):
        # The canonical sender's established image payload is also used by the
        # existing Markdown delivery path. Only one rendered page is in memory.
        import base64
        with source(part.path) as (path, _size):
            encoded = base64.b64encode(path.read_bytes()).decode('ascii')
        checkpoint({**receipt, 'stage': 'message', 'sent_at': receipt.get('sent_at', time.time())})
        reply_to = receipt.get('reply_to_message_id')
        segments = ([{'type': 'reply', 'message_id': str(reply_to)}] if reply_to else []) + [{'type': 'image_base64', 'data': encoded}]
        from azimuthd.core.edge.ports.managed_transport import before_write
        before_write()
        posted = await invoke(self.qq.send_canonical_group, target.channel, segments)
        return {**receipt, 'message_id': str(posted.get('message_id') or ''), 'kind': 'image',
                **({'history_pending': True} if posted.get('history_recorded') is False else {})}

    async def history(self, target, *, cursor=None, limit=100):
        try:
            if hasattr(self.qq, 'history_page'):
                return await invoke(self.qq.history_page, target.channel, cursor=cursor, limit=limit)
            # Existing QQClient exposes query + time-based history rather than
            # offset cursors; preserve that distinction in its projection.
            if cursor:
                raise CortexError('qq_legacy_cursor_unsupported', category='history')
            rows = await invoke(self.qq.message_history, target.channel, limit=limit)
            return {'messages': rows, 'next_cursor': None, 'has_more': False, 'source': 'qqbot'}
        except Exception as exc:
            raise error(exc) from exc

    async def history_view(self, session, *, view: str = 'meta', cursor: str | None = None,
                           before: str | None = None, around: str | None = None, limit: int = 50,
                           after=None, query=None, regex=None, sender=None, human_only=False,
                           include_activity=False, message_id=None, context=0, full=False,
                           max_bytes=0, governance=False):
        norm_view = str(view or 'meta').strip().lower()
        archive = any((governance, after, query, regex, sender, human_only, message_id, context,
                       before and ('.' in before or 'T' in before or before.startswith('ts:')),
                       norm_view == 'raw' and (before or around)))
        if norm_view == 'raw' and not archive:
            return await self.history(session.target, cursor=cursor, limit=limit)
        if norm_view not in {'pure', 'meta', 'meta-full', 'compact', 'raw'}:
            raise CortexError('qq_invalid_history_view', f'Unsupported QQ history view: {view!r} (expected pure, meta, meta-full, compact, or raw)', category='history')
        try:
            from pathlib import Path
            from azimuthd.surfaces.qq.product.context import _normalize_gateway_row, _sanitize_qq_snapshot, _sort_entries, fetch_qq_history_view
            from azimuthd.surfaces.qq.product.context_support.qq_view import project_qq_history_view

            cfg = dict(session.config or {})
            bot_qq_id = str(cfg.get('bot_qq_id') or self.bot_user_id or '')
            cfg.setdefault('bot_qq_id', bot_qq_id)
            ws = Path(session.workspace) if not governance and getattr(session, 'workspace', None) else None
            if hasattr(self.qq, 'base_url') and hasattr(self.qq, 'client'):
                cfg.setdefault('qqbot_base_url', self.qq.base_url)
                if getattr(self.qq, 'headers', None):
                    cfg.setdefault('qqbot_headers', self.qq.headers)
                if archive:
                    from azimuthd.surfaces.qq.product.task_history import archive_history
                    return await archive_history(
                        cfg, str(session.target.channel), client=self.qq.client, workspace=ws,
                        view=norm_view, cursor=cursor, before=before, after=after, around=around,
                        query=query, regex=regex, sender=sender, human_only=human_only,
                        message_id=message_id, context=context, full=full, max_bytes=max_bytes, limit=limit,
                        governance=governance)
                return await fetch_qq_history_view(
                    cfg,
                    session.target.channel,
                    view=norm_view,
                    cursor=cursor,
                    before=before,
                    around=around,
                    limit=limit,
                    workspace=ws,
                    client=self.qq.client,
                    max_bytes=max_bytes,
                    preview_chars=0 if full or norm_view == 'meta-full' else 500,
                )
            if archive:
                raise CortexError('qq_archive_unavailable', category='history')
            raw_res = await self.history(session.target, cursor=cursor, limit=limit)
            norm_rows = [
                n for r in (raw_res.get('messages') or [])
                if isinstance(r, dict) and (n := _normalize_gateway_row(r, session.target.channel, bot_qq_id)) is not None
            ]
            ordered = (_sanitize_qq_snapshot({'recent': _sort_entries(norm_rows)}).get('recent') or [])[-limit:]
            return project_qq_history_view(
                ordered,
                view=norm_view,
                group_id=str(session.target.channel),
                workspace=ws,
                bot_qq_id=bot_qq_id,
                next_cursor=raw_res.get('next_cursor'),
                has_more=bool(raw_res.get('has_more')),
            )
        except CortexError:
            raise
        except Exception as exc:
            raise error(exc) from exc

    async def governance_media(self, session, reference):
        from azimuthd.surfaces.qq.product.media import parse_qq_media_reference
        from azimuthd.surfaces.qq.product.task_history import in_group
        from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
        parsed = parse_qq_media_reference(reference)
        mid = signed_message_id(parsed['message_id'])
        if not mid or parsed['index'] is None or '/' in reference.split(':', 1)[0] and not parsed['forward_node']:
            raise CortexError('invalid_media_reference', category='media')
        row = await invoke(self.qq.message_by_id, session.target.channel, mid)
        if not in_group(row, session.target.channel) or str(row.get('message_id')) != str(mid):
            raise CortexError('qq_media_source_not_found', category='media')
        adapter = getattr(self, 'media_adapter', None)
        if adapter is None:
            raise CortexError('qq_media_transport_unavailable', category='media')
        refs = await adapter.references(session, reference)
        group = session.target.channel
        refs = [ref for ref in refs if str(ref.get('source_group_id')) == group
                and (str(ref.get('source_message_id')) == str(mid) or parsed['forward_node'] is not None)]
        if len(refs) != 1:
            raise CortexError('qq_media_source_not_found', category='media')
        from dataclasses import asdict
        parts = await adapter.prepare(session, tuple(refs), {'read': True})
        return {'parts': [asdict(p) for p in parts], 'source': 'qqbot'}

    async def media(self, target, reference):
        if self.media_reader:
            return await invoke(self.media_reader, target, reference)
        row = await invoke(self.qq.message_by_id, target.channel, reference)
        if not row:
            raise CortexError('qq_media_not_found', category='media')
        return {'reference': reference, 'message': row, 'source': 'qqbot.messages.get'}

    async def _sent_message(self, target, record):
        if record.get('history_pending'):
            return await invoke(self.qq.message_by_id, target.channel, record['message_id'], recover_outbound=True)
        return await invoke(self.qq.message_by_id, target.channel, record['message_id'])

    async def _text_inspect(self, target, part, key, receipt):
        payloads = self.presentation.qq_payloads(part)
        records = {int(r['segment']): dict(r) for r in receipt.get('messages', [])}
        reply_to = receipt.get('reply_to_message_id')
        if self._should_forward_text(target, part, payloads) and self.forward_available and set(records) <= {0}:
            if 0 in records and records[0].get('transport') == 'onebot_recovery':
                from azimuthd.surfaces.qq.product.forward_recovery import inspect
                found = await inspect(self, target, payloads, reply_to, records[0])
                if found:
                    return {**receipt, 'messages': [found], 'status': 'confirmed', 'confirmed': True}
                return None
            if not records and receipt.get('sent_at'):
                from azimuthd.surfaces.qq.product.forward_recovery import inspect
                probe = {'segment': 0, 'transport': 'onebot_recovery', 'sent_at': receipt['sent_at']}
                found = await inspect(self, target, payloads, reply_to, probe)
                if found:
                    return {**receipt, 'messages': [found], 'status': 'confirmed', 'confirmed': True}
        history = None
        for index, payload in enumerate(payloads):
            seg_reply = reply_to if index == 0 else None
            record = records.get(index)
            if record and record.get('transport') == 'onebot_recovery':
                from azimuthd.surfaces.qq.product.forward_recovery import inspect
                found = await inspect(self, target, payload, seg_reply, record)
                if not found:
                    return None
                records[index] = found
                continue
            if record is None:
                # On response loss, recover from existing QQ-visible records.
                # Attribution uses assistant identity plus text and send time;
                # uncertainty/ambiguity simply leaves a lightweight retry.
                if not receipt.get('sent_at'):
                    return None
                if history is None:
                    history = (await self.history(target, limit=100))['messages']
                matches = []
                for candidate in history:
                    metadata = candidate.get('metadata') or {}
                    if isinstance(metadata, str):
                        metadata = json.loads(metadata)
                    own = metadata.get('role') == 'assistant' or (self.bot_user_id is not None and
                            str(candidate.get('sender_id')) == self.bot_user_id)
                    try:
                        recent = float(candidate.get('timestamp', 0)) >= float(receipt['sent_at']) - 1
                    except (ValueError, TypeError):
                        recent = False
                    if (own and recent and str(candidate.get('chat_id') or candidate.get('group_id')) == target.channel
                            and self._content_matches(candidate, payload, seg_reply)):
                        matches.append(candidate)
                if len(matches) != 1:
                    return None
                record = {'segment': index, 'message_id': str(matches[0]['message_id'])}
                records[index] = record
            row = await self._sent_message(target, record)
            if (not row or str(row.get('chat_id') or row.get('group_id')) != target.channel
                    or str(row.get('message_id')) != record['message_id']
                    or not self._content_matches(row, payload, seg_reply)):
                return None
            if sequence := row.get('real_seq') or self._metadata(row).get('qq_real_seq_v1'):
                record['real_seq'] = sequence
            record.pop('history_pending', None)
        return {**receipt, 'messages': list(records.values()), 'status': 'confirmed', 'confirmed': True}

    @staticmethod
    def options(part):
        if part.source.startswith('qq:sticker:'):return {'sticker':part.source.removeprefix('qq:sticker:')}
        return presentation_options(part)

    async def decorate(self,part,receipt):
        emoji=self.options(part).get('reaction')
        if not emoji or receipt.get('reply_reaction_confirmed'):return receipt
        mid=receipt.get('message_id') or next((r.get('message_id') for r in receipt.get('messages',[]) if r.get('message_id')),None)
        if not mid:return receipt
        try:await self.set_reaction(mid,int(emoji))
        except Exception as exc:raise error(exc,writing=True) from exc
        return {**receipt,'reply_reaction_confirmed':True}

    async def inspect(self,target,part,key,receipt):
        self._assert_writable_target(target)
        found=await self._inspect(target,part,key,receipt)
        return await self.decorate(part,found) if found else None

    async def send(self,target,part,key,receipt,checkpoint):
        self._assert_writable_target(target)
        result = await self._send(target, part, key, receipt, checkpoint)
        checkpoint(result)
        return await self.decorate(part, result)

    def _assert_writable_target(self, target):
        archive_only = getattr(self.route_table, 'qq_archive_only', None)
        if target.platform == 'qq' and archive_only and archive_only(target.channel):
            raise CortexError('qq_archive_only', 'QQ group is configured for archive-only use.',
                              category='delivery', retryable=False)

    async def _inspect(self, target, part, key, receipt):
        try:
            from azimuthd.surfaces.qq.product import native_forward_delivery
            if quote := native_forward_delivery.body(part):
                return await native_forward_delivery.inspect(self, target, quote, receipt)
            from azimuthd.surfaces.qq.product.native_messages import body as native_body
            native=native_body(part)
            if native:
                # Existing Gateway history uses message_preview, which older
                # releases render as [mention]. The exact typed native Parts
                # and confirmed Gateway message/target remain in Core/receipt.
                preview=''.join(p['text'] if p['type']=='text' else '[mention]' for p in native['parts'])
                def matches(row):
                    if not row or str(row.get('chat_id') or row.get('group_id'))!=target.channel:return False
                    metadata=row.get('metadata') or {}
                    if isinstance(metadata,str):metadata=json.loads(metadata)
                    return (str(metadata.get('controller_task_id'))==native['task_id']
                        and metadata.get('controller_delivery_kind')==native['delivery_kind']
                        and metadata.get('visible_text',row.get('content',row.get('text',''))) in {part.text,preview})
                if receipt.get('message_id'):
                    row=await invoke(self.qq.message_by_id,target.channel,receipt['message_id'])
                    if not matches(row):return None
                else:
                    if not receipt.get('sent_at'):return None
                    cursor=None;candidates=[]
                    while True:
                        page=await invoke(self.qq.history_page,target.channel,cursor=cursor,limit=100)
                        candidates.extend(row for row in page['messages'] if matches(row) and float(row.get('timestamp') or 0)>=receipt['sent_at']-1)
                        if not page.get('next_cursor') or any(float(row.get('timestamp') or 0)<receipt['sent_at']-1 for row in page['messages']):break
                        cursor=page['next_cursor']
                    if len(candidates)!=1:return None
                    row=candidates[0]
                return {**receipt,'message_id':str(row['message_id']),'confirmed':True,'history_recorded':True,'status':'confirmed'}
            if self.options(part).get('sticker'):
                from azimuthd.surfaces.qq.product.sticker_delivery import inspect
                return await inspect(self, target, receipt)
            if self.options(part).get('forward_bundle'):
                if not self.forward_available:
                    return None
                from azimuthd.surfaces.qq.product.forward_recovery import inspect_forward_bundle
                return await inspect_forward_bundle(self, target, self.options(part).get('nodes') or [], receipt)
            if part.kind in {'text', 'markdown'}:
                return await self._text_inspect(target, part, key, receipt)
            if part.kind == 'image' and self.options(part).get('forward_images') and len(part_media_paths(part)) >= 2:
                if not self.forward_available:
                    return None
                from azimuthd.surfaces.qq.product.forward_recovery import inspect_forward_images
                return await inspect_forward_images(self, target, part_media_paths(part), receipt)
            if part.kind in {'image','audio'} and receipt.get('message_id'):
                row = await self._sent_message(target, receipt)
                if row and str(row.get('chat_id')) == target.channel:
                    return {**{k: v for k, v in receipt.items() if k != 'history_pending'},
                            'confirmed': True, 'status': 'confirmed'}
                return None
            if self.files and receipt.get('target'):
                # QQ's group file catalogue is positive user-visible evidence.
                # Reuse the existing provider, but also permit name/size/time
                # readback after a lost upload response (no permanent blockade).
                if self.napcat_base_url:
                    self.files.bound_transports[target.channel] = self.napcat_base_url
                candidate = await self.files.inspect(receipt)
                return {**candidate, 'confirmed': True} if candidate else None
            return None
        except Exception as exc:
            raise error(exc) from exc

    async def _send(self, target, part, key, receipt, checkpoint):
        if target.platform != 'qq':
            raise CortexError('wrong_provider', category='configuration')
        try:
            if receipt.get('history_pending'):
                confirmed = await self.inspect(target, part, key, receipt)
                if confirmed:
                    return confirmed
                raise ReadbackPending('qq_outbound_history_pending')
            from azimuthd.surfaces.qq.product import native_forward_delivery
            if quote := native_forward_delivery.body(part):
                return await native_forward_delivery.send(self, target, quote, receipt, checkpoint)
            from azimuthd.surfaces.qq.product.native_messages import body as native_body
            native=native_body(part)
            if native:
                if native['group_id']!=int(target.channel):raise CortexError('qq_native_target_mismatch',category='configuration')
                checkpoint({**receipt,'sent_at':receipt.get('sent_at',time.time())})
                try:
                    posted=await invoke(self.qq.native_message,native)
                except GroupSendTemporarilyRejected:
                    checkpoint(receipt)
                    raise
                return {**receipt,'message_id':str(posted['message_id']),'native':True,
                    'history_recorded':bool(posted.get('history_recorded')),'confirmed':True}
            if part.kind=='audio':
                from azimuthd.surfaces.qq.product.voice_output import send
                return await send(self,target,part,key,receipt,checkpoint)
            if sticker := self.options(part).get('sticker'):
                from azimuthd.surfaces.qq.product.sticker_delivery import send
                return await send(self, target, sticker, receipt, checkpoint)
            if self.options(part).get('forward_bundle'):
                if not self.forward_available:
                    raise CortexError('qq_forward_transport_unavailable', category='configuration')
                from azimuthd.surfaces.qq.product.forward_recovery import send_forward_bundle
                opts = self.options(part)
                return await send_forward_bundle(
                    self,
                    target,
                    opts.get('nodes') or [],
                    receipt,
                    checkpoint,
                    forward_meta=opts.get('forward_meta'),
                    source_part_count=opts.get('source_part_count'),
                )
            if part.kind in {'text', 'markdown'}:
                payloads = self.presentation.qq_payloads(part)
                records = {int(r['segment']): dict(r) for r in receipt.get('messages', [])}
                reply_to = receipt.get('reply_to_message_id')
                opts = self.options(part)
                should_forward = self._should_forward_text(target, part, payloads)
                if opts.get('forward') and opts.get('forward_reason') == 'explicit' and not self.forward_available:
                    raise CortexError('qq_forward_transport_unavailable', category='configuration')
                if should_forward and self.forward_available:
                    from azimuthd.surfaces.qq.product.forward_recovery import send
                    sent_at = receipt.get('sent_at', time.time())
                    record = dict(records.get(0) or {'segment': 0, 'transport': 'onebot_recovery', 'sent_at': sent_at})
                    record.setdefault('segment', 0)
                    record['transport'] = 'onebot_recovery'
                    record.setdefault('sent_at', sent_at)
                    receipt = {**receipt, 'stage': 'message', 'sent_at': sent_at, 'messages': [record]}
                    def native_checkpoint(value):
                        records[0] = value
                        checkpoint({**receipt, 'messages': [value]})
                    records[0] = await send(
                        self,
                        target,
                        payloads,
                        reply_to,
                        record,
                        native_checkpoint,
                        forward_meta=opts.get('forward_meta'),
                        allow_image_fallback=(opts.get('forward_reason') != 'explicit'),
                    )
                    receipt = {**receipt, 'messages': [records[0]]}
                    confirmed = await self.inspect(target, part, key, receipt)
                    if confirmed:
                        return confirmed
                    raise ReadbackPending('qq_message_not_observed')
                for index, payload in enumerate(payloads):
                    seg_reply = reply_to if index == 0 else None
                    def native_checkpoint(value):
                        records[index] = value
                        checkpoint({**receipt, 'messages': list(records.values())})
                    if index in records and records[index].get('transport') == 'onebot_recovery':
                        from azimuthd.surfaces.qq.product.forward_recovery import send
                        records[index] = await send(self, target, payload, seg_reply, records[index], native_checkpoint)
                        continue
                    if index in records:
                        row = await self._sent_message(target, records[index])
                        if row and str(row.get('chat_id') or row.get('group_id')) == target.channel and self._content_matches(row, payload, seg_reply):
                            continue
                        if records[index].get('history_pending'):
                            raise ReadbackPending('qq_outbound_history_pending')
                        del records[index]
                    receipt = {**receipt, 'stage': 'message', 'sent_at': receipt.get('sent_at', time.time()), 'messages': list(records.values())}
                    checkpoint(receipt)
                    wire_payload = ([{'type': 'reply', 'message_id': str(seg_reply)}, {'type': 'text', 'text': payload}]
                                    if seg_reply else payload)
                    try:
                        from azimuthd.core.edge.ports.managed_transport import before_write
                        before_write()
                        posted = await invoke(self.qq.send_canonical_group, target.channel, wire_payload)
                    except GroupSendTemporarilyRejected:
                        # Keep prior segment IDs; there is no new segment to
                        # search for by text and this attempt's timestamp.
                        receipt = {k: v for k, v in receipt.items() if k != 'sent_at'}
                        checkpoint(receipt)
                        raise
                    except CortexError as exc:
                        from azimuthd.surfaces.qq.product.forward_recovery import eligible, send
                        if not (self.napcat_base_url or self.files) or not eligible(exc, target):
                            raise
                        evidence = exc.delivery_context['qq_verification']
                        record = {'segment': index, 'transport': 'onebot_recovery',
                                  'original_message_id': str(evidence['message_id']),
                                  'sent_at': receipt['sent_at']}
                        native_checkpoint(record)
                        records[index] = await send(self, target, payload, seg_reply, record, native_checkpoint)
                        continue
                    if posted.get('outcome') != 'confirmed' or not posted.get('message_id'):
                        # Preserve enough context for history recovery; never
                        # start that segment again on a malformed response.
                        raise ReadbackPending('qq_message_id_missing')
                    records[index] = {'segment': index, 'message_id': str(posted['message_id'])}
                    if posted.get('history_recorded') is False:
                        records[index]['history_pending'] = True
                    receipt = {**receipt, 'messages': list(records.values())}
                    checkpoint(receipt)
                receipt = {**receipt, 'messages': list(records.values())}
                confirmed = await self.inspect(target, part, key, receipt)
                if confirmed:
                    return confirmed
                raise ReadbackPending('qq_message_not_observed')
            if part.kind == 'image' and self.options(part).get('forward_images') and len(part_media_paths(part)) >= 2:
                if not self.forward_available:
                    raise CortexError('qq_forward_transport_unavailable', category='configuration')
                from azimuthd.surfaces.qq.product.forward_recovery import send_forward_images
                return await send_forward_images(self, target, part_media_paths(part), receipt, checkpoint)
            if part.kind == 'image' and self.image_sender:
                result = await invoke(self.image_sender, target, part, key, receipt, checkpoint)
                if not result.get('message_id'):
                    raise CortexError('qq_image_id_missing', category='delivery', uncertain=True)
                checkpoint(result)
                confirmed = await self.inspect(target, part, key, result)
                if confirmed:
                    return confirmed
                raise ReadbackPending('qq_image_not_observed')
            if not self.files:
                raise CortexError('qq_file_transport_unavailable', category='configuration')
            if self.napcat_base_url:
                self.files.bound_transports[target.channel] = self.napcat_base_url
            with source(part.path) as (path, size):
                receipt = {**receipt, 'target': legacy_target(target), 'name': part.name or Path(part.path).name,
                           'size': size, 'kind': part.kind}
                checkpoint(receipt)
                result = await self.files.upload(path, receipt, '', checkpoint)
                return {**result, 'confirmed': True}
        except Exception as exc:
            failure = error(exc, writing=True)
            if failure is exc:
                raise
            raise failure from exc

    async def close(self):
        close = getattr(self.qq, 'close', None)
        if close:
            await invoke(close)


def qq_provider_from_config(config, *, client=None, headers=None, presentation=None, media_reader=None):
    """Build from the existing Controller config without copying credentials.

    `qqbot_base_url` selects canonical send/history. `napcat_base_url` selects
    the current binding's stream/group-file transport. For a unified fleet with
    different transports, pass `controller_registry` instead of a universal
    NapCat URL; QQFiles resolves each actual target's current binding.
    The root service supplies its already-resolved HTTP headers as `headers`.
    """
    get = config.get if isinstance(config, dict) else lambda key, default=None: getattr(config, key, default)
    gateway = QQGateway(get('qqbot_base_url', gateway_url()), client=client, headers=headers)
    return QQProvider(gateway, napcat_base_url=get('napcat_base_url'), registry_file=get('controller_registry'),
                      bot_user_id=get('bot_qq_id'), presentation=presentation, media_reader=media_reader)



def create_provider(cfg,root):
    from azimuthd.surfaces.qq.product.media import MediaAdapter
    media=MediaAdapter.from_config(cfg,artifact_dir=str(Path(root['state_dir'])/'inbound-media'))
    result=QQProvider(media.qq,registry_file=cfg.get('registry_file'),napcat_base_url=cfg.get('napcat_base_url'),bot_user_id=cfg.get('bot_user_id'),media_reader=media.get_callback(),
                      local_forward=isinstance(cfg.get('local_gateway'), dict))
    result.media_adapter=media;result.root_config=root;return result
