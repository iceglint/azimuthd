from azimuthd.surfaces.qq.gateway.endpoints import gateway_url
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from urllib.parse import quote
import httpx
from azimuthd.core.edge.ports.contracts import CortexError, Part
from azimuthd.core.edge.ports.transport import invoke
from azimuthd.core.capabilities.media.media import MediaAdapter as BaseMedia, credentials, existing_part, media_kind
from azimuthd.surfaces.qq.product.provider import QQGateway

_VALID_MEDIA_KINDS = frozenset({'image', 'file', 'video', 'voice', 'audio'})
_KNOWN_MEDIA_STATUSES = frozenset({
    'available_by_tool', 'ok', 'not_materialized', 'transcript_only',
    'not_found', 'insufficient_storage', 'task_transfer_limit',
    'source_unavailable', 'error', 'unavailable',
})


def _same_media_kind(actual: str, expected: str) -> bool:
    norm_a = 'audio' if actual in {'voice', 'audio'} else actual
    norm_b = 'audio' if expected in {'voice', 'audio'} else expected
    return norm_a == norm_b


def _is_signed_int(value: str) -> bool:
    text = str(value or '').strip()
    if not text:
        return False
    digits = text[1:] if text.startswith('-') else text
    return digits.isascii() and digits.isdigit()


def parse_qq_media_reference(reference: str) -> dict:
    """Parse `<msg_id>`, `<msg_id>:<idx>`, and compact prompt suffixes (`:kind:available_by_tool` / `:forward_node=...`)."""
    raw = str(reference or '').strip()
    if not raw:
        raise CortexError('invalid_media_reference', 'empty QQ media reference', category='media', retryable=False)
    tokens = raw.split(':')
    head = tokens[0].strip()
    if not head:
        raise CortexError('invalid_media_reference', f'missing message_id in media reference: {raw!r}', category='media', retryable=False)
    msg_part, slash, node_part = head.partition('/')
    if slash:
        if not msg_part.strip() or not node_part.strip():
            raise CortexError('invalid_media_reference', f'invalid forward node reference: {raw!r}', category='media', retryable=False)
        message_id = msg_part.strip()
        forward_node: str | None = node_part.strip()
    else:
        message_id = head
        forward_node = None
    if len(tokens) == 1:
        return {'message_id': message_id, 'index': None, 'kind': None, 'forward_node': forward_node}
    idx_raw = tokens[1].strip()
    if not (idx_raw.isascii() and idx_raw.isdigit()) or int(idx_raw) < 1:
        raise CortexError('invalid_media_reference', f'invalid positive media index in reference: {raw!r}', category='media', retryable=False)
    chosen = int(idx_raw)
    expected_kind: str | None = None
    for pos, extra in enumerate(tokens[2:], start=2):
        token = extra.strip()
        if not token:
            raise CortexError('invalid_media_reference', f'empty suffix in media reference: {raw!r}', category='media', retryable=False)
        if token.startswith('forward_node='):
            fn_val = token.split('=', 1)[1].strip()
            if not fn_val or (forward_node is not None and forward_node != fn_val):
                raise CortexError('invalid_media_reference', f'invalid forward_node in media reference: {raw!r}', category='media', retryable=False)
            forward_node = fn_val
            continue
        lowered = token.lower()
        if pos == 2 and lowered in _VALID_MEDIA_KINDS:
            expected_kind = lowered
            continue
        if lowered in _KNOWN_MEDIA_STATUSES:
            continue
        raise CortexError('invalid_media_reference', f'unsupported suffix in media reference: {raw!r}', category='media', retryable=False)
    return {'message_id': message_id, 'index': chosen, 'kind': expected_kind, 'forward_node': forward_node}


class MediaAdapter(BaseMedia):
    @classmethod
    def from_config(cls,cfg,*,artifact_dir,transport_pool=None):
        cfg=dict(cfg);secret=credentials(cfg.get('credential_file'));base=cfg.get('base_url') or cfg.get('qqbot_base_url') or gateway_url();headers=dict(cfg.get('headers') or {})
        if cfg.get('qq_gateway_credential_source'):
            from azimuthd.surfaces.qq.product.configs.credentials import load_qq_gateway_credentials
            auth=load_qq_gateway_credentials(cfg['qq_gateway_credential_source']);base=auth.api_proxy+cfg.get('qqbot_route_prefix','');headers['Authorization']='Bearer '+auth.api_key
        elif secret.get('QQ_API_TOKEN'):headers['Authorization']='Bearer '+secret['QQ_API_TOKEN']
        if transport_pool is None:
            qq = QQGateway(base, headers=headers)
            result = cls('qq', artifact_dir, config=cfg, qq=qq)
            result._owned_sources = [qq]
        else:
            gateway_client = transport_pool.client('gateway', base, headers, timeout=30)
            media_client = transport_pool.client('download', base, headers, timeout=60, follow_redirects=True)
            qq = QQGateway(base, client=gateway_client, headers=headers)
            result = cls('qq', artifact_dir, config=cfg, qq=qq, client=media_client)
            # Clients own their leases, not the shared underlying transport.
            qq.owned = result.own_client = True
            result._owned_sources = [qq]
        return result
    def _identity(self,session,ref):
        identity=str(ref.get('source_message_id') or ref.get('message_id') or '')+':'+str(ref.get('source_media_index') or ref.get('index') or ref.get('media_index') or '')
        if identity==':':raise CortexError('media_reference_incomplete',category='media')
        return self.directory/'qq'/quote(session.target.channel,safe='').replace('.','%2E')/quote(identity,safe='').replace('.','%2E')
    async def resolve(self,session,ref):return await self._qq_info(session,ref)
    async def _context_references(self, group_id: str, message_id: str) -> list[dict]:
        if (
            self.qq is None
            or not hasattr(self.qq, 'controller_context')
            or not _is_signed_int(group_id)
            or not _is_signed_int(message_id)
        ):
            return []
        from azimuthd.surfaces.qq.gateway.protocol.attachments import context_media_references
        snapshot = await invoke(self.qq.controller_context, group_id, message_id, before=0)
        return context_media_references((snapshot or {}).get('current'))
    async def references(self,session,reference):
        if not isinstance(reference, str) or reference.lstrip().startswith('{'):
            raise CortexError('invalid_media_reference', category='media', retryable=False)
        parsed = parse_qq_media_reference(str(reference))
        message_id = parsed['message_id']
        if not _is_signed_int(message_id):
            raise CortexError('invalid_media_reference', category='media', retryable=False)
        chosen = parsed['index']
        expected_kind = parsed['kind']
        forward_node = parsed['forward_node']
        from azimuthd.surfaces.qq.gateway.protocol.attachments import history_media_references, message_has_forward
        row = await invoke(self.qq.message_by_id, session.target.channel, message_id)
        if row and str(row.get('chat_id', session.target.channel)) != session.target.channel:
            raise CortexError('qq_media_source_not_found', category='media')
        refs = history_media_references(row) if row else []
        need_context = (
            forward_node is not None
            or (row is not None and message_has_forward(row))
            or (chosen is not None and chosen > len(refs))
            or not refs
            or any(
                r.get('kind') == 'image' and not r.get('url') and not r.get('file_id')
                for r in refs
            )
        )
        if need_context:
            try:
                expanded = await self._context_references(session.target.channel, message_id)
            except Exception:
                expanded = []
            if expanded:
                refs = expanded
        if not row and not refs:
            raise CortexError('qq_media_source_not_found', category='media')
        if chosen is not None:
            refs = [r for r in refs if int(r.get('index') or 0) == chosen]
        if forward_node is not None:
            refs = [r for r in refs if r.get('forward_node') == forward_node]
        if expected_kind is not None:
            refs = [r for r in refs if _same_media_kind(str(r.get('kind') or ''), expected_kind)]
        return tuple({**ref,'source_message_id':str(ref.get('source_message_id') or message_id),
                      'source_group_id':str(ref.get('source_group_id') or session.target.channel)} for ref in refs)
    def trusted_download_origins(self):
        urls = [getattr(self.qq, 'base_url', None), self.config.get('onebot_http_url'),
                self.config.get('napcat_base_url'), *(self.config.get('media_gateway_urls') or [])]
        return {self._origin(httpx.URL(url)) for url in urls if url}

    def _legacy_lookup(self,session,ref):
        if str(ref.get('source_group_id') or session.target.channel) != session.target.channel:
            raise CortexError('media_source_target_mismatch', category='media')
        local = ref.get('local_audio')
        if isinstance(local, str):
            local = {'path': local}
        candidate = existing_part(local or ref, ref, roots=self.local_roots(session))
        if candidate:
            return candidate
        for source in self._legacy_db_paths(session):
            path=Path(source)
            if not path.is_file():continue
            roots = [path.parent, self.directory, *(self.config.get('existing_media_dirs') or ())]
            with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
                db.row_factory=sqlite3.Row
                tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                if media_kind(ref) == 'audio' and 'voice_audit_materials' in tables:
                    identity = json.dumps({'namespace': ref.get('message_namespace', ''),
                        'chat_id': session.target.channel, 'message_id': str(ref.get('source_message_id') or '')}, sort_keys=True)
                    rows = db.execute("SELECT payload FROM voice_audit_materials WHERE identity=? AND media_index=? "
                                      "AND source='audio' ORDER BY updated_at DESC", (identity, int(ref.get('index', 1))))
                    for row in rows:
                        candidate = existing_part(json.loads(row[0]), ref, complete=True, roots=roots)
                        if candidate:
                            return candidate
                if not {'tasks', 'downloaded_attachments'} <= tables:
                    continue
                # group_id is indexed in the existing source. Subsequent
                # material reads use the existing task-prefixed primary key.
                tasks = db.execute('SELECT task_id FROM tasks WHERE group_id=? AND source_message_id=?',
                                   (session.target.channel, str(ref.get('source_message_id') or ''))).fetchall()
                for task in tasks:
                    if 'downloaded_history_media' in tables:
                        row = db.execute('SELECT path,bytes,kind,original_name AS name FROM downloaded_history_media '
                            'WHERE task_id=? AND source_group_id=? AND source_message_id=? AND media_index=? AND cleaned_at IS NULL',
                            (task[0], session.target.channel, str(ref.get('source_message_id')), int(ref.get('index', 1)))).fetchone()
                        candidate = existing_part(dict(row), ref, complete=True, roots=roots) if row else None
                        if candidate:
                            return candidate
                    row = db.execute('SELECT path,bytes,kind,original_name AS name FROM downloaded_attachments '
                                     'WHERE task_id=? AND part_index=? AND cleaned_at IS NULL', (task[0], int(ref.get('index', 1)))).fetchone()
                    candidate = existing_part(dict(row), ref, complete=True, roots=roots) if row else None
                    if candidate:
                        return candidate
        return None
    async def _qq_info(self, session, ref):
        if self.qq_resolver:
            return await invoke(self.qq_resolver, session, ref)
        if self.qq is None:
            raise CortexError('qq_media_transport_unavailable', category='configuration')
        source_message = str(ref.get('source_message_id') or ref.get('message_id') or '')
        source_group = str(ref.get('source_group_id') or session.target.channel)
        if source_group != session.target.channel:
            raise CortexError('media_source_target_mismatch', category='media')
        row = None if (ref.get('forward_origin') or ref.get('forward_node')) else await invoke(self.qq.message_by_id, source_group, source_message)
        if row:
            from azimuthd.surfaces.qq.gateway.protocol.attachments import history_media_references
            refs = history_media_references(row)
            index = int(ref.get('source_media_index') or ref.get('index') or ref.get('media_index') or 1)
            if not ref.get('source_media_index') and 0 < index <= len(refs):
                ref = {**ref, **refs[index - 1]}
            # Pre-provenance listener rows may contain a quoted image prepended
            # to the request. Recover only through the recorded reply edge and
            # a unique exact media match, never merely because a reply exists.
            metadata = row.get('metadata') or {}
            if isinstance(metadata, str):
                metadata = json.loads(metadata)
            reply = metadata.get('reply_to') or row.get('reply_to')
            if (media_kind(ref) == 'image' and reply and not ref.get('source_media_index')
                    and str(ref.get('source_message_id') or source_message) == source_message):
                quoted = await invoke(self.qq.message_by_id, source_group, str(reply))
                matches = [candidate for candidate in history_media_references(quoted or {})
                           if candidate.get('kind') == 'image' and candidate.get('url')
                           and candidate['url'] == ref.get('url')]
                if len(matches) == 1:
                    candidate = matches[0]
                    ref = {**ref, **candidate,
                           'source_message_id': str(candidate.get('source_message_id') or reply),
                           'source_media_index': candidate.get('source_media_index') or candidate['index']}
        source_message = str(ref.get('source_message_id') or source_message)
        if str(ref.get('source_group_id') or source_group) != session.target.channel:
            raise CortexError('media_source_target_mismatch', category='media')
        ref = {**ref, 'index': ref.get('source_media_index') or ref.get('index') or ref.get('media_index') or 1}
        task_id = str(ref.get('source_task_id') or 'cortex-media:' + source_message)
        payload = {'task_id': task_id, 'group_id': int(source_group), 'source_message_id': int(source_message),
                   'attachment_index': int(ref.get('source_media_index') or ref.get('index') or ref.get('media_index') or 1),
                   'kind': ref.get('kind', 'file'), 'include_images': True,
                   'file_id': ref.get('file_id'), 'busid': ref.get('busid'), 'url': ref.get('url')}
        if media_kind(ref) == 'audio':
            # The original bridge/archive owns QQ voice. Download its bytes;
            # no external transcriber is bound to the AGY native-audio path.
            return {**ref, '_request': ('POST', self.qq.base_url + '/api/controller-bridge/voice'),
                    '_json': {'task_id': task_id, 'group_id': int(source_group),
                              'source_message_id': int(source_message), 'media_index': payload['attachment_index']},
                    '_headers': getattr(self.qq, 'headers', getattr(self.qq, '_headers', {}))}
        if ref.get('forward_origin') or ref.get('forward_node'):
            if ref.get('_from_live_context') and ref.get('url'):
                return ref
            try:
                expanded = await self._context_references(source_group, source_message)
            except Exception:
                expanded = []
            wanted_idx = payload['attachment_index']
            wanted_node = ref.get('forward_node')
            for candidate in expanded:
                if int(candidate.get('index') or 0) != wanted_idx:
                    continue
                if wanted_node and candidate.get('forward_node') != wanted_node:
                    continue
                if candidate.get('url'):
                    return {**ref, **candidate, 'url': candidate['url']}
            if ref.get('url'):
                return ref
            raise CortexError('qq_media_url_unavailable', category='media', retryable=True)
        if hasattr(self.qq, 'resolve_attachment'):
            url = await invoke(self.qq.resolve_attachment, {'task_id': task_id, 'group_id': source_group,
                               'source_message_id': source_message}, ref, source_group_id=source_group,
                               source_message_id=source_message, history_media=True)
            return {**ref, 'url': url}
        try:
            resolved = await self.qq._request('POST', '/api/controller-bridge/attachments/resolve', json=payload)
            if resolved.get('status') == 'ok' and resolved.get('url'):
                return {**ref, 'url': resolved['url']}
        except (httpx.HTTPStatusError, CortexError):
            if not ref.get('url'):
                raise
        if ref.get('url'):
            return ref
        raise CortexError('qq_media_url_unavailable', category='media', retryable=True)
