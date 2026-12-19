"""Send and recover QQ merged-forward messages via OneBot (`send_group_forward_msg`)."""
import base64
import time
import httpx

from azimuthd.core.edge.ports.contracts import CortexError, ReadbackPending, signed_message_id
from azimuthd.core.edge.ports.transport import error
from azimuthd.core.authority.grants.files.media_transport import source
from azimuthd.surfaces.qq.gateway.outbound_rejection import GroupSendTemporarilyRejected, group_membership_rejected, group_send_temporarily_rejected


def eligible(exc, target):
    evidence = getattr(exc, 'delivery_context', {}).get('qq_verification') or {}
    return (exc.retryable and exc.uncertain and str(evidence.get('target_id')) == target.channel
            and evidence.get('message_seq') in (0, '0')
            and evidence.get('message_id') is not None
            and evidence.get('reason') in {'history_does_not_cover_send',
                                          'zero_sequence_absent_from_continuous_history'})


async def call(provider, target, action, payload, *, missing_ok=False, timeout=30):
    local = getattr(provider, 'local_forward', False)
    if local:
        url = provider.qq.base_url + f'/api/groups/{target.channel}/forward/{action}'
        headers = provider.qq.headers or None
    else:
        base = provider.napcat_base_url or provider.files.transport(target.channel)
        url, headers = base.rstrip('/') + '/' + action, None
    try:
        from azimuthd.core.edge.ports.managed_transport import before_write
        before_write()
        response = await provider.qq.client.post(url, **({'headers': headers} if local else {}),
                                                 json=payload, timeout=timeout)
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
        # No HTTP request crossed this transport. Read/write timeouts are
        # deliberately not in this branch.
        if action.startswith('send_'):
            raise CortexError('qq_recovery_connect', str(exc), category='delivery', retryable=True) from exc
        raise
    if local and missing_ok and response.status_code == 404:
        # Invisible and absent references have one bridge outcome.
        return None
    response.raise_for_status()
    body = response.json()
    if body.get('status') != 'ok' or body.get('retcode', 0) != 0:
        if missing_ok:
            return None
        if action == 'send_group_forward_msg' and group_send_temporarily_rejected(body):
            raise GroupSendTemporarilyRejected(str(body))
        if action == 'send_group_forward_msg' and group_membership_rejected(body):
            raise CortexError('qq:DeliveryRejectedError', str(body), category='delivery')
        if local and body.get('message') in {'onebot_rejected', 'onebot_auth_failed', 'onebot_action_unavailable'}:
            raise CortexError('qq_forward_bridge_rejected', category='delivery')
        raise CortexError('qq_recovery:' + action, str(body), category='delivery',
                          retryable=True, uncertain=action.startswith('send_'))
    return body['data']


async def _resolve_login(provider, target, *, verify_sender=False):
    if not verify_sender and provider.bot_user_id:
        return {'user_id': str(provider.bot_user_id)}
    login = await call(provider, target, 'get_login_info', {})
    if verify_sender and provider.bot_user_id and str(login['user_id']) != provider.bot_user_id:
        raise CortexError('qq_recovery_sender_mismatch', category='configuration')
    return login


def _forward_id_from_row(row):
    content = row.get('message')
    if not isinstance(content, list) or len(content) != 1 or content[0].get('type') != 'forward':
        return None
    return content[0].get('data', {}).get('id')


async def read_forward(provider, target, row, fid):
    payload = {'message_id': fid}
    if getattr(provider, 'local_forward', False):
        payload['source_message_id'] = row['message_id']
    return await call(provider, target, 'get_forward_msg', payload, missing_ok=True)


async def _find_forward_match(provider, target, own, record, *, check_row, seen_ids_out=None,
                              observation=None, history_only=False):
    async def matches_meta(row):
        if not row or str(row.get('group_id')) != target.channel:
            return False
        sender = row.get('user_id') or (row.get('sender') or {}).get('user_id')
        try:
            positive = int(row.get('message_seq') or 0) > 0
            recent = float(row.get('time') or 0) >= record['sent_at'] - 2
        except (TypeError, ValueError):
            return False
        if str(sender) != own or not positive or not recent:
            return False
        return await check_row(row)

    mid = record.get('message_id') or record.get('original_message_id')
    if mid and not history_only:
        row = await call(provider, target, 'get_msg', {'message_id': int(mid)}, missing_ok=True)
        if observation is not None:
            observation['echo'] = row
        if await matches_meta(row):
            return {**record, 'message_id': str(row['message_id']), 'confirmed': True}
    excluded = {str(x) for x in (record.get('before_forward_ids') or ())}
    history = await call(provider, target, 'get_group_msg_history',
                         {'group_id': int(target.channel), 'count': 100})
    rows = (history or {}).get('messages', [])
    if observation is not None:
        observation['history'] = rows
    if seen_ids_out is not None:
        seen_ids_out.extend(str(r['message_id']) for r in rows if r.get('message_id') is not None)
    for row in rows:
        row_id = row.get('message_id')
        if row_id is not None and str(row_id) in excluded:
            continue
        if await matches_meta(row):
            return {**record, 'message_id': str(row['message_id']), 'confirmed': True}
    return None


def _group_cursor(row, target):
    if not isinstance(row, dict) or str(row.get('group_id')) != target.channel:
        return None
    mid = signed_message_id(row.get('message_id'))
    try:
        seq = int(str(row.get('message_seq')))
    except (TypeError, ValueError):
        return None
    return (seq, mid) if mid and seq > 0 else None


def _zero_seq_forward_absent(observation, record, target, own):
    # A local echo alone is not proof. Require the same group, bot, message ID
    # and an uninterrupted history tail anchored at the pre-POST head.
    anchor = record.get('forward_history_anchor')
    row = observation.get('echo')
    mid = record.get('message_id')
    if not (anchor and row and mid and record.get('forward_post_started')
            and signed_message_id(row.get('message_id')) == mid
            and str(row.get('group_id')) == target.channel
            and str(row.get('user_id') or (row.get('sender') or {}).get('user_id')) == own
            and str(row.get('message_seq')) == '0' and _forward_id_from_row(row)):
        return False
    rows = observation.get('history', [])
    if any(signed_message_id(r.get('message_id')) == mid for r in rows):
        return False
    cursors = sorted(cursor for r in rows if (cursor := _group_cursor(r, target)) and cursor[0] >= anchor[0])
    return bool(cursors and cursors[0] == tuple(anchor)
                and all(b[0] == a[0] + 1 for a, b in zip(cursors, cursors[1:])))


def _apply_forward_meta(wire_payload: dict, forward_meta: dict | None) -> dict:
    if not forward_meta:
        return wire_payload
    result = dict(wire_payload)
    for field in ('source', 'summary', 'prompt'):
        val = forward_meta.get(field)
        if isinstance(val, str) and val.strip():
            result[field] = val.strip()
    news = forward_meta.get('news')
    if isinstance(news, list):
        items = []
        for entry in news:
            text = entry.strip() if isinstance(entry, str) else (entry.get('text', '').strip() if isinstance(entry, dict) and isinstance(entry.get('text'), str) else '')
            if text:
                items.append({'text': text})
        if items:
            result['news'] = items
    return result


async def _send_forward_bundle(provider, target, build_nodes, record, checkpoint, *,
                               inspect_fn, not_observed_code, timeout=30,
                               skip_initial_inspect=False, forward_meta=None, fold_text=False):
    seen_ids = []
    got_history = False
    observation = {}
    if record.get('folded_from_message_id'):
        found = await _inspect_folded_images(provider, target, record)
        if found:
            return found
        raise ReadbackPending('qq_folded_forward_not_observed')
    if not skip_initial_inspect:
        found = await inspect_fn(record, seen_ids_out=seen_ids,
                                 **({'observation': observation} if fold_text else {}))
        if found:
            return found
        got_history = True
    elif 'before_forward_ids' not in record and not record.get('message_id') and not record.get('original_message_id'):
        history = await call(provider, target, 'get_group_msg_history',
                             {'group_id': int(target.channel), 'count': 100}, missing_ok=True)
        if isinstance(history, dict):
            got_history = True
            observation['history'] = history.get('messages', [])
            seen_ids.extend(
                str(r['message_id'])
                for r in history.get('messages', [])
                if r.get('message_id') is not None
            )
    if got_history and 'before_forward_ids' not in record and not record.get('message_id') and not record.get('original_message_id'):
        record = {**record, 'before_forward_ids': seen_ids}
        if fold_text:
            anchor = max((c for row in observation.get('history', []) if (c := _group_cursor(row, target))),
                         default=None)
            if anchor is not None:
                record['forward_history_anchor'] = list(anchor)
    if record.get('forward_post_started') or record.get('message_id'):
        if fold_text:
            return await _recover_folded_text(provider, target, build_nodes, record, checkpoint,
                                              inspect_fn, observation, not_observed_code, forward_meta)
        raise ReadbackPending(not_observed_code)
    nodes = await build_nodes() if callable(build_nodes) else build_nodes
    record = await _post_forward(provider, target, nodes, record, checkpoint, timeout, forward_meta)
    observation.clear()
    found = await _read_after_post(inspect_fn, record, **({'observation': observation} if fold_text else {}))
    if found:
        return found
    if fold_text:
        return await _recover_folded_text(provider, target, nodes, record, checkpoint,
                                          inspect_fn, observation, not_observed_code, forward_meta)
    raise ReadbackPending(not_observed_code)


async def _post_forward(provider, target, nodes, record, checkpoint, timeout, forward_meta, *,
                        rejected_record=None):
    wire_payload = _apply_forward_meta({'group_id': int(target.channel), 'messages': nodes}, forward_meta)
    checkpoint({**record, 'forward_post_started': True})
    try:
        posted = await call(provider, target, 'send_group_forward_msg', wire_payload, timeout=timeout)
    except Exception as exc:
        failure = error(exc, writing=True)
        if failure.retryable and failure.uncertain:
            raise ReadbackPending(failure.code, failure.detail, retry_after=failure.retry_after) from exc
        if not failure.uncertain:
            checkpoint(record if rejected_record is None else rejected_record)
        raise
    record = {**record, 'forward_post_started': True}
    mid = signed_message_id(posted.get('message_id')) if isinstance(posted, dict) else ''
    if not mid:
        raise ReadbackPending('qq_forward_message_id_missing')
    record = {**record, 'message_id': mid}
    checkpoint(record)
    return record


async def _read_after_post(inspect_fn, record, **kwargs):
    try:
        return await inspect_fn(record, **kwargs)
    except Exception as exc:
        failure = error(exc)
        if failure.retryable:
            raise ReadbackPending(failure.code, failure.detail, retry_after=failure.retry_after) from exc
        raise


async def _recover_folded_text(provider, target, build_nodes, record, checkpoint, inspect_fn,
                               observation, not_observed_code, forward_meta):
    own = str((await _resolve_login(provider, target))['user_id'])
    if not _zero_seq_forward_absent(observation, record, target, own):
        raise ReadbackPending(not_observed_code)

    from azimuthd.core.capabilities.media.rendering import render_markdown

    renderer = getattr(provider, 'root_config', {}).get('renderer_url')
    if not renderer:
        raise CortexError('qq_folded_forward_renderer_unavailable', category='presentation')
    nodes = await build_nodes() if callable(build_nodes) else build_nodes
    images = []
    try:
        for node in nodes:
            data = node['data']
            text = next((item['data']['text'] for item in data['content'] if item['type'] == 'text'), None)
            if text is None:
                images.append(node)
                continue
            pages = await render_markdown(renderer, text, '')
            if not pages:
                raise ValueError('renderer returned no pages')
            for page in pages:
                content = [{'type': 'image', 'data': {'file': 'base64://' + base64.b64encode(page).decode('ascii')}}]
                images.append({'type': 'node', 'data': {**data, 'content': content}})
    except Exception as exc:
        raise CortexError('qq_folded_forward_render_failed', category='presentation') from exc

    # Rendering can take time; do not send if the original has appeared or
    # the anchored history no longer covers this send.
    observation = {}
    found = await _read_after_post(inspect_fn, record, observation=observation)
    if found:
        return found
    if not _zero_seq_forward_absent(observation, record, target, own):
        raise ReadbackPending(not_observed_code)

    fallback = {k: v for k, v in record.items() if k not in ('message_id', 'forward_post_started')}
    fallback.update(folded_from_message_id=record['message_id'], folded_image_count=len(images), sent_at=time.time())
    # Commit the representation and write intent together, before the POST.
    # If the response is lost, inspect must not replay or guess by image count.
    posted = await _post_forward(provider, target, images, fallback, checkpoint, 90, forward_meta,
                                 rejected_record=record)
    found = await _read_after_post(lambda rec: _inspect_folded_images(provider, target, rec), posted)
    if found:
        return found
    raise ReadbackPending('qq_folded_forward_not_observed')


def segments(payload, reply):
    return ([{'type': 'reply', 'data': {'id': str(reply)}}] if reply else []) + [
        {'type': 'text', 'data': {'text': payload}}]


def payload_nodes(payload):
    if isinstance(payload, (list, tuple)):
        return [str(item) for item in payload if str(item)]
    return [str(payload)]


def payload_text(payload):
    if isinstance(payload, (list, tuple)):
        return ''.join(str(item) for item in payload)
    return str(payload)


def normalized(parts):
    # Compare the ordered payload, not implementation-specific extra fields.
    if not isinstance(parts, list):
        return None
    result = []
    for part in parts:
        kind, data = part.get('type'), part.get('data', {})
        if kind not in {'text', 'reply'}:
            return None
        value = data.get('text' if kind == 'text' else 'id')
        if value is None:
            return None
        result.append((kind, str(value)))
    return result


async def inspect(provider, target, payload, reply, record, *, seen_ids_out=None, observation=None):
    if record.get('folded_from_message_id'):
        return await _inspect_folded_images(provider, target, record)
    if record.get('image_pages') is not None:
        return await inspect_images(provider, target, record)
    nodes_expected = payload_nodes(payload)
    expected = normalized(segments(nodes_expected[0], reply)) if len(nodes_expected) == 1 else None
    own = str((await _resolve_login(provider, target))['user_id'])

    def node_matches(node, seg_text):
        author = node.get('user_id') or (node.get('sender') or {}).get('user_id')
        # Forward-node reply IDs are rewritten by message-ID gateway. Keep the source
        # association in the original Outbox receipt; verify the complete bot
        # text independently of this non-portable in-node quote encoding.
        content = node.get('message')
        if not isinstance(content, list):
            return False
        text_content = [p for p in content if p.get('type') != 'reply']
        return str(author) == own and normalized(text_content) == normalized(segments(seg_text, None))

    async def matches(row):
        content = row.get('message')
        if expected is not None and normalized(content) == expected:
            return True
        fid = _forward_id_from_row(row)
        if not fid:
            return False
        forward = await read_forward(provider, target, row, fid)
        nodes = (forward or {}).get('messages', [])
        if len(nodes) == len(nodes_expected) and all(
                node_matches(node, seg_text) for node, seg_text in zip(nodes, nodes_expected)):
            return True
        if len(nodes_expected) > 1 and len(nodes) == 1:
            return node_matches(nodes[0], payload_text(payload))
        return False

    return await _find_forward_match(provider, target, own, record, check_row=matches,
                                     seen_ids_out=seen_ids_out, observation=observation)


async def send(provider, target, payload, reply, record, checkpoint, *, forward_meta=None, allow_image_fallback=True):
    if not allow_image_fallback:
        return await _send_forward_bundle(
            provider, target, lambda: _build_text_nodes(provider, target, payload), record, checkpoint,
            inspect_fn=lambda rec, **kw: inspect(provider, target, payload, reply, rec, **kw),
            not_observed_code='qq_forward_not_observed', forward_meta=forward_meta, fold_text=True,
        )
    found = await inspect(provider, target, payload, reply, record)
    if found:
        return found
    legacy_fallback = record.get('message_id') and not record.get('forward_post_started')
    if record.get('image_pages') is not None or legacy_fallback:
        renderer = getattr(provider, 'root_config', {}).get('renderer_url')
        if renderer:
            return await send_images(provider, target, payload, reply, record, checkpoint, renderer)
    if record.get('forward_post_started') or record.get('message_id'):
        raise ReadbackPending('qq_forward_not_observed')
    nodes = await _build_text_nodes(provider, target, payload)
    try:
        return await _send_forward_bundle(
            provider,
            target,
            nodes,
            record,
            checkpoint,
            inspect_fn=lambda rec, **kw: inspect(provider, target, payload, reply, rec, **kw),
            not_observed_code='qq_forward_not_observed',
            forward_meta=forward_meta,
        )
    except CortexError as exc:
        if exc.code == 'qq_forward_not_observed':
            renderer = getattr(provider, 'root_config', {}).get('renderer_url')
            if renderer:
                return await send_images(provider, target, payload, reply, record, checkpoint, renderer)
        raise


async def _build_text_nodes(provider, target, payload):
    login = await _resolve_login(provider, target, verify_sender=True)
    return [
        {'type': 'node', 'data': {
            'user_id': str(login['user_id']), 'nickname': login['nickname'],
            'content': segments(seg_text, None)}}
        for seg_text in payload_nodes(payload)
    ]


def _text_node_matches(node, own, seg_text):
    author = node.get('user_id') or (node.get('sender') or {}).get('user_id')
    content = node.get('message')
    if not isinstance(content, list):
        return False
    text_content = [p for p in content if isinstance(p, dict) and p.get('type') != 'reply']
    return str(author) == own and normalized(text_content) == normalized(segments(seg_text, None))


def _image_node_matches(node, own):
    author = node.get('user_id') or (node.get('sender') or {}).get('user_id')
    content = node.get('message')
    if str(author) != own or not isinstance(content, list):
        return False
    non_reply = [p for p in content if isinstance(p, dict) and p.get('type') != 'reply']
    return len(non_reply) == 1 and non_reply[0].get('type') == 'image'


async def _inspect_folded_images(provider, target, record):
    mid = record.get('message_id')
    if not mid:
        return None
    own = str((await _resolve_login(provider, target))['user_id'])

    async def matches(row):
        if signed_message_id(row.get('message_id')) != mid or not (fid := _forward_id_from_row(row)):
            return False
        nodes = ((await read_forward(provider, target, row, fid)) or {}).get('messages', [])
        return len(nodes) == record['folded_image_count'] and all(_image_node_matches(node, own) for node in nodes)

    found = await _find_forward_match(provider, target, own, record, check_row=matches, history_only=True)
    return {**found, 'status': 'confirmed'} if found else None


async def inspect_forward_bundle(provider, target, nodes_spec, record, *, seen_ids_out=None, observation=None):
    if record.get('folded_from_message_id'):
        return await _inspect_folded_images(provider, target, record)
    if not nodes_spec or (not record.get('message_id') and not record.get('original_message_id') and not record.get('sent_at')):
        return None
    own = str((await _resolve_login(provider, target))['user_id'])

    async def matches(row):
        fid = _forward_id_from_row(row)
        if not fid:
            return False
        forward = await read_forward(provider, target, row, fid)
        nodes = (forward or {}).get('messages', [])
        if len(nodes) != len(nodes_spec):
            return False
        for node, spec in zip(nodes, nodes_spec):
            kind = spec.get('kind')
            if kind == 'text':
                if not _text_node_matches(node, own, str(spec.get('text') or '')):
                    return False
            elif kind == 'image':
                if not _image_node_matches(node, own):
                    return False
            else:
                return False
        return True

    found = await _find_forward_match(provider, target, own, record, check_row=matches,
                                     seen_ids_out=seen_ids_out, observation=observation)
    return {**found, 'status': 'confirmed'} if found else None


async def send_forward_bundle(
    provider,
    target,
    nodes_spec,
    record,
    checkpoint,
    *,
    forward_meta=None,
    source_part_count=None,
):
    attempted = bool(record.get('message_id') or record.get('original_message_id') or 'sent_at' in record)
    sent_at = record.get('sent_at') if 'sent_at' in record else time.time()
    has_images = any(spec.get('kind') == 'image' for spec in nodes_spec)
    base_record = {
        **record,
        'transport': 'onebot_forward_bundle',
        'sent_at': sent_at,
        'node_count': len(nodes_spec),
        'node_kinds': [str(spec.get('kind') or '') for spec in nodes_spec],
        **({'source_part_count': int(source_part_count)} if source_part_count is not None else {}),
    }

    async def build_nodes():
        login = await _resolve_login(provider, target, verify_sender=True)
        nodes = []
        for spec in nodes_spec:
            kind = spec.get('kind')
            if kind == 'text':
                content = segments(str(spec.get('text') or ''), None)
            elif kind == 'image':
                with source(spec['path']) as (fd_path, _size):
                    encoded = base64.b64encode(fd_path.read_bytes()).decode('ascii')
                content = [{'type': 'image', 'data': {'file': 'base64://' + encoded}}]
            else:
                raise CortexError('qq_forward_unsupported_node_kind', str(kind), category='configuration')
            nodes.append({
                'type': 'node',
                'data': {
                    'user_id': str(login['user_id']),
                    'nickname': login['nickname'],
                    'content': content,
                },
            })
        return nodes

    return await _send_forward_bundle(
        provider,
        target,
        build_nodes,
        base_record,
        checkpoint,
        inspect_fn=lambda rec, **kw: inspect_forward_bundle(provider, target, nodes_spec, rec, **kw),
        not_observed_code='qq_forward_bundle_not_observed',
        timeout=90 if has_images else 30,
        skip_initial_inspect=not attempted,
        forward_meta=forward_meta,
        fold_text=any(spec.get('kind') == 'text' for spec in nodes_spec),
    )


async def inspect_forward_images(provider, target, paths, record, *, seen_ids_out=None):
    expected_count = int(record.get('image_count') or len(paths))
    if expected_count <= 0 or (not record.get('message_id') and not record.get('original_message_id') and not record.get('sent_at')):
        return None
    own = str((await _resolve_login(provider, target))['user_id'])

    async def matches(row):
        fid = _forward_id_from_row(row)
        if not fid:
            return False
        forward = await read_forward(provider, target, row, fid)
        nodes = (forward or {}).get('messages', [])
        return len(nodes) == expected_count and all(_image_node_matches(node, own) for node in nodes)

    found = await _find_forward_match(provider, target, own, record, check_row=matches, seen_ids_out=seen_ids_out)
    return {**found, 'status': 'confirmed'} if found else None


async def send_forward_images(provider, target, paths, record, checkpoint):
    attempted = bool(record.get('message_id') or record.get('original_message_id') or 'sent_at' in record)
    sent_at = record.get('sent_at') if 'sent_at' in record else time.time()
    base_record = {
        **record,
        'transport': 'onebot_forward_images',
        'sent_at': sent_at,
        'image_count': len(paths),
    }

    async def build_nodes():
        login = await _resolve_login(provider, target, verify_sender=True)
        nodes = []
        for image_path in paths:
            with source(image_path) as (fd_path, _size):
                encoded = base64.b64encode(fd_path.read_bytes()).decode('ascii')
            nodes.append({
                'type': 'node',
                'data': {
                    'user_id': str(login['user_id']),
                    'nickname': login['nickname'],
                    'content': [{'type': 'image', 'data': {'file': 'base64://' + encoded}}],
                },
            })
        return nodes

    return await _send_forward_bundle(
        provider,
        target,
        build_nodes,
        base_record,
        checkpoint,
        inspect_fn=lambda rec, **kw: inspect_forward_images(provider, target, paths, rec, **kw),
        not_observed_code='qq_forward_images_not_observed',
        timeout=90,
        skip_initial_inspect=not attempted,
    )


async def inspect_images(provider, target, record):
    pages = record.get('image_pages', [])
    if len(pages) != record.get('page_count') or not pages:
        return None
    for page in pages:
        row = await call(provider, target, 'get_msg', {'message_id': int(page['message_id'])}, missing_ok=True)
        sender = (row or {}).get('user_id') or ((row or {}).get('sender') or {}).get('user_id')
        if (not row or str(row.get('group_id')) != target.channel
                or (provider.bot_user_id and str(sender) != provider.bot_user_id)
                or int(row.get('message_seq') or 0) <= 0
                or not any(p.get('type') == 'image' for p in row.get('message', []))):
            return None
    return {**record, 'confirmed': True}


async def send_images(provider, target, payload, reply, record, checkpoint, renderer):
    from azimuthd.core.capabilities.media.rendering import render_markdown
    pages = await render_markdown(renderer, payload_text(payload), '')
    record = {**record, 'image_pages': record.get('image_pages', []), 'page_count': len(pages)}
    checkpoint(record)
    saved = {int(p['index']): p for p in record['image_pages']}
    for index, raw in enumerate(pages):
        if index in saved:
            partial = {**record, 'image_pages': [saved[index]], 'page_count': 1}
            if await inspect_images(provider, target, partial):
                continue
        message = ([{'type': 'reply', 'message_id': str(reply)}] if reply and index == 0 else [])
        message.append({'type': 'image_base64', 'data': base64.b64encode(raw).decode('ascii')})
        try:
            from azimuthd.core.edge.ports.managed_transport import before_write
            before_write()
            posted = await provider.qq.send_canonical_group(target.channel, message)
            mid = posted['message_id']
        except CortexError as exc:
            verification = getattr(exc, 'delivery_context', {}).get('qq_verification') or {}
            if verification.get('message_id') is not None:
                saved[index] = {'index': index, 'message_id': str(verification['message_id'])}
                checkpoint({**record, 'image_pages': list(saved.values())})
            raise
        saved[index] = {'index': index, 'message_id': str(mid)}
        record = {**record, 'image_pages': list(saved.values())}
        checkpoint(record)
    found = await inspect_images(provider, target, record)
    if found:
        return found
    raise ReadbackPending('qq_recovery_image_not_observed')
