"""Filtered task reads from the gateway's chat-scoped archive API."""
from datetime import datetime
import math

import httpx

from azimuthd.core.edge.ports.contracts import CortexError, Session
from azimuthd.core.edge.ports.history_query import fit_page, regex_hits
from azimuthd.surfaces.qq.product.context_support.qq_view import project_qq_history_view, resolve_member_roster

SCAN_ROWS = 200



def parse_around_cursor(cursor):
    from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
    if not cursor or not cursor.startswith('around:'):
        return None
    try:
        _, anchor, limit, last = cursor.split(':')
        limit = int(limit)
        if signed_message_id(anchor) and signed_message_id(last) and 1 <= limit <= 201:
            return anchor, limit, last
    except ValueError:
        pass
    raise CortexError('history_invalid_filter', 'Invalid QQ around cursor.', category='history')


def through_message(rows, mid):
    if mid is None:
        return rows
    index = next((i for i, row in enumerate(rows) if row['message_id'] == mid), None)
    if index is None:
        raise CortexError('history_invalid_filter', 'The around window changed; reopen it from the anchor.',
                          category='history')
    return rows[:index+1]


def around_cursor(anchor, limit, omitted):
    return f'around:{anchor}:{limit}:{omitted["message_id"]}'


async def archive_history(cfg, group, *, client, workspace, view, cursor, before, after,
                          around, query, regex, sender, human_only, message_id, context,
                          full, max_bytes, limit, governance=False):
    from azimuthd.surfaces.qq.product.context import _enrich_entries_with_external_displays, _fetch_bridge_window, _normalize_gateway_row, _sanitize_qq_snapshot, gateway_url
    from azimuthd.surfaces.qq.product.external_display import index_external_displays_by_mid, load_external_display_records
    from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id

    base = str(cfg.get('qqbot_base_url') or gateway_url()).rstrip('/')
    headers = cfg.get('qqbot_headers') or None
    bot = str(cfg.get('bot_qq_id') or '')
    expand = full or view in {'raw', 'meta-full'} or bool(message_id)
    norm_view = 'meta-full' if (full or view == 'meta-full') and view != 'raw' else view
    if message_id and norm_view in {'compact', 'pure'}:
        norm_view = 'meta'

    async def read(endpoint, **params):
        resp = await client.get(f'{base}/api/messages/{endpoint}', headers=headers,
                                params={'chat_id': group, **{k: v for k, v in params.items() if v is not None}})
        resp.raise_for_status()
        return resp.json()

    async def get(mid):
        signed = signed_message_id(mid)
        if not signed:
            raise CortexError('history_invalid_filter', 'Expected a QQ message ID.', category='history')
        return (await read('get', message_id=signed)).get('message')

    async def bound(spec):
        if spec is None:
            return None
        try:
            if 'T' in spec:
                stamp = datetime.fromisoformat(spec)
                if stamp.tzinfo is None:
                    raise ValueError
                number = stamp.timestamp()
            elif spec.startswith('ts:') or '.' in spec:
                number = float(spec.removeprefix('ts:'))
            else:
                row = await get(spec)
                if row is None:
                    raise CortexError('history_invalid_filter', 'QQ time-bound message was not found.', category='history')
                number = float(row['timestamp'])
            if math.isfinite(number):
                return number
        except (TypeError, ValueError):
            pass
        raise CortexError('history_invalid_filter', 'Use a QQ message ID, ts:<epoch seconds>, or ISO time with offset.',
                          category='history')

    def normalize(raw, index):
        if governance and not in_group(raw, group):
            return None
        norm = _normalize_gateway_row(raw, group, bot)
        if governance and norm is not None:
            norm = scoped_entry(norm, group)
        if norm is not None:
            norm['_archive_index'] = index
            if view == 'raw':
                norm['_archive_raw'] = raw
        return norm

    displays = None

    def enrich(rows):
        nonlocal displays
        if governance:
            return rows
        if displays is None:
            displays = index_external_displays_by_mid(load_external_display_records(cfg.get('core_db'), group))
        rows = _enrich_entries_with_external_displays(
            rows, displays, is_public=cfg.get('access') == 'public', is_semi_public=cfg.get('access') == 'semi_public')
        return _sanitize_qq_snapshot({'recent': rows}).get('recent') or []

    def project(rows, next_cursor=None, has_more=False):
        if norm_view == 'raw':
            return {'messages': [r['_archive_raw'] for r in rows], 'next_cursor': next_cursor,
                    'has_more': has_more, 'source': 'qqbot'}
        return project_qq_history_view(rows, view=norm_view, group_id=group, workspace=workspace,
                                      bot_qq_id=bot, next_cursor=next_cursor, has_more=has_more,
                                      max_text_chars=0 if expand else 500)

    async def expand_forward(norm):
        if (not norm or norm.get('forwards') or view == 'raw'
                or not any(part.get('type') == 'forward' for part in norm.get('parts', ()))):
            return
        bridge = await _fetch_bridge_window(client, base, headers or {}, group,
                                            norm['message_id'], 0, bot)
        current = (bridge or {}).get('current') or {}
        if (str(current.get('message_id')) == norm['message_id'] and current.get('forwards')
                and (not governance or in_group(current, group))):
            norm['forwards'] = current['forwards']
            if governance:
                norm.update(scoped_entry(norm, group))
        elif governance:
            norm['_governance_forward_unavailable'] = True

    async def expand_forwards(rows):
        if governance:
            import asyncio
            # The native bridge only expands exact messages; use it for visible
            # bundles present on this page, never for results outside it.
            for start in range(0, len(rows), 8):
                await asyncio.gather(*(expand_forward(row) for row in rows[start:start + 8]))

    async def exact(*, filtered=False):
        row = await get(message_id)
        norm = normalize(row, 0) if row else None
        if filtered and norm and not await filter_rows([norm]):
            norm = None
        await expand_forward(norm)
        page = project(enrich([norm]) if norm else [])
        if governance and context and norm:
            raw = (await read('context', message_id=message_id, before=context, after=context)).get('messages') or []
            context_rows = [item for i, r in enumerate(raw)
                            if (item := normalize(r, i)) and item['message_id'] != norm['message_id']]
            await expand_forwards(context_rows)
            page['messages'][0]['context'] = project(context_rows)['messages']
        if governance:
            page['coverage'] = {'source': 'qqbot:/api/messages/get', 'found': norm is not None}
        return page

    if message_id and not governance:
        return await exact()

    around_last = None
    if continuation := parse_around_cursor(cursor):
        around, limit, around_last = continuation
        cursor = None
    elif cursor and cursor.startswith('before:'):
        before, cursor, around = cursor[7:], None, None
    if around:
        limit = min(limit, 201)
    if cursor:
        try:
            offset = int(cursor.removeprefix('offset:'))
            if offset < 0:
                raise ValueError
        except ValueError:
            raise CortexError('history_invalid_filter', 'Invalid QQ history cursor.', category='history') from None
    else:
        offset = 0
    since, until = await bound(after), await bound(before)
    since = math.nextafter(since, math.inf) if since is not None else None
    until = math.nextafter(until, -math.inf) if until is not None else None
    id_sender = sender if sender and sender.isascii() and sender.isdecimal() else None
    endpoint = 'search' if query and len(query) <= 200 else 'query'
    def in_scope(row):
        ts = row.get('timestamp')
        if (since is not None and (ts is None or float(ts) < since)
                or until is not None and (ts is None or float(ts) > until)):
            return False
        return not human_only or (row['role'] == 'user' and row['sender_id'] and row['sender_id'] != bot)

    def accepts(row, author_names=None):
        if not in_scope(row):
            return False
        if sender:
            names = [row['sender_id'], row.get('sender_nickname'), row.get('sender_group_card')]
            if author_names:
                names.extend(author_names.get(row['sender_id'], []))
            if sender.casefold() not in {str(n).casefold() for n in names if n}:
                return False
        return not query or query.casefold() in (row.get('text') or '').casefold()

    async def filter_rows(batch):
        rows = enrich(batch)
        aliases = None
        if sender and not id_sender:
            triples, _ = resolve_member_roster(rows, workspace=workspace, bot_qq_id=bot)
            aliases = {t.qq_id: [t.current_name, t.stable_name] for t in triples}
        rows = [row for row in rows if accepts(row, aliases)]
        if regex:
            rows = [row for row, hit in zip(rows, await regex_hits(regex, [r.get('text') or '' for r in rows]))
                    if hit]
        return rows

    if message_id:
        return await exact(filtered=True)

    async def neighbors(mid, n_before, n_after):
        return (await read('context', message_id=mid, before=n_before, after=n_after)).get('messages') or []

    accepted = []
    consumed = 0
    observed_min = observed_max = None
    observed_count = 0
    exhausted = False
    fallback = bool(query and endpoint != 'search')
    if around and not cursor:
        anchor = signed_message_id(around)
        if not anchor:
            raise CortexError('history_invalid_filter', 'Expected a QQ message ID for around.', category='history')
        raw = await neighbors(anchor, min(limit // 2, 100), min((limit - 1) // 2, 100))
        batch = [row for i, r in enumerate(raw) if (row := normalize(r, i))]
        accepted = list(reversed(await filter_rows(through_message(batch, around_last))))
        consumed, exhausted = len(raw), True
        if batch:
            observed_min, observed_max = batch[0].get('timestamp'), batch[-1].get('timestamp')
            observed_count += len(batch)
        endpoint = 'context'
    else:
        ceiling = max(SCAN_ROWS, limit)
        while consumed < ceiling and len(accepted) < limit:
            # Request one extra row for an exact has_more when the selected page fills.
            ask = min(100, ceiling - consumed, limit - len(accepted) + 1)
            params = dict(since=since, until=until, sender_id=id_sender, limit=ask, offset=offset + consumed)
            if endpoint == 'search':
                # LIKE preserves substring semantics across tokens. Verify the
                # returned content literally as SQLite LIKE treats % and _ as wildcards.
                params.update(query=query, mode='like')
            try:
                raw = (await read(endpoint, **params)).get('messages') or []
            except httpx.HTTPStatusError as exc:
                if endpoint != 'search' or exc.response.status_code not in {404, 405, 501}:
                    raise
                endpoint, fallback = 'query', True
                continue
            batch = [row for i, r in enumerate(raw) if (row := normalize(r, offset + consumed + i))]
            if batch:
                observed_count += len(batch)
                observed_max = observed_max or batch[0].get('timestamp')
                observed_min = batch[-1].get('timestamp')
            accepted.extend(await filter_rows(batch))
            consumed += len(raw)
            if len(raw) < ask:
                exhausted = True
                break
    extra = accepted[limit:]
    items = list(reversed(accepted[:limit]))
    await expand_forwards(items)
    next_cursor = (f'offset:{extra[0]["_archive_index"]}' if extra else
                   f'offset:{offset + consumed}' if not exhausted else None)
    if context:
        # Expand only selected hits. Keep the list relative to the hit and do
        # not turn neighbors into search matches.
        import asyncio
        async def with_context(row):
            batch = await neighbors(row['message_id'], context, context)
            rows = [n for i,r in enumerate(batch) if (n := normalize(r, i)) and n['message_id'] != row['message_id']]
            scoped = [ctx for ctx in enrich(rows) if in_scope(ctx)]
            await expand_forwards(scoped)
            row['_archive_context'] = scoped
        for start in range(0, len(items), 8):
            await asyncio.gather(*(with_context(row) for row in items[start:start+8]))

    def response(rows):
        page = project(rows, next_cursor, bool(next_cursor))
        page['coverage'] = dict(source=f'qqbot:/api/messages/{endpoint}', scanned=observed_count,
                                oldest=observed_min, latest=observed_max, complete=exhausted and not extra and not around,
                                context=context, fallback=fallback)
        if context:
            by_mid = {}
            for row in rows:
                ctx = row.get('_archive_context') or []
                if view == 'raw':
                    by_mid[row['message_id']] = [c['_archive_raw'] for c in ctx]
                else:
                    by_mid[row['message_id']] = project_qq_history_view(
                        ctx, view=norm_view if governance else 'meta', group_id=group, workspace=workspace, bot_qq_id=bot,
                        max_text_chars=0 if expand else 500)['messages']
            if 'messages' in page:
                page['messages'] = [{**r, 'context': by_mid.get(str(r.get('msg_id') or r.get('message_id')), [])}
                                    for r in page['messages']]
            else:
                page['neighbor_context'] = by_mid
        return page

    def resume(kept, dropped):
        if around:
            return around_cursor(anchor, limit, dropped)
        return f'offset:{dropped["_archive_index"]}'

    return fit_page(response, items, max_bytes, resume)


def in_group(row, group):
    if not isinstance(row, dict):
        return False
    for key in ('group_id', 'chat_id'):
        if row.get(key) is not None and str(row[key]) != str(group):
            return False
    metadata = row.get('metadata') or {}
    if isinstance(metadata, str):
        import json
        try:
            metadata = json.loads(metadata)
        except ValueError:
            return False
    return (isinstance(metadata, dict) and metadata.get('qq_visible_v1') is not False
            and row.get('chat_type') not in ('private', 'friend')
            and metadata.get('chat_type') not in ('private', 'friend'))


def scoped_entry(entry, group):
    """Keep only material present in the native group, not expanded foreign sources."""
    def local(item):
        return (isinstance(item, dict) and in_group(item, group)
                and all(str(item[k]) == str(group) for k in ('source_group_id', 'source_chat_id')
                        if item.get(k) is not None))

    def forwards(items):
        return [{'nodes': [node(n) for n in item.get('nodes', ()) if local(n)]}
                for item in items if local(item)]

    def node(item):
        author = item.get('author') or {}
        return {**{k: item[k] for k in ('text', 'node_path', 'timestamp') if k in item},
                'author': {k: author[k] for k in ('id', 'name') if k in author},
                'parts': [{k: p[k] for k in ('kind', 'type', 'text', 'name', 'media_index') if k in p}
                          for p in item.get('parts', ()) if local(p)],
                'forwards': forwards(item.get('forwards', ()))}

    return {**entry, 'parts': [part for part in entry.get('parts', ()) if local(part)],
            'forwards': forwards(entry.get('forwards', ())), '_governance_native': True}


async def governance_history(ctx, body):
    if ctx.provider is None:
        raise CortexError('qq_history_unavailable', category='history', retryable=True)
    if 'media_ref' in body:
        return await _history_media(ctx, body)
    filters = {'before', 'after', 'around', 'cursor', 'message_id', 'context', 'sender',
               'query', 'limit', 'regex', 'human_only', 'max_bytes', 'full'}
    if body.keys() - filters or (body.get('message_id') and (body.get('cursor') or body.get('around'))):
        raise ValueError('invalid_qq_history_filter')
    opts = dict(body)
    for key in ('before', 'after'):
        if type(opts.get(key)) in (int, float):
            opts[key] = f'ts:{opts[key]}'
    numeric = {'limit': (1, 1000), 'context': (0, 100), 'max_bytes': (0, float('inf'))}
    for key, value in opts.items():
        if key in numeric:
            low, high = numeric[key]
            valid = type(value) is int and low <= value <= high
        elif key in {'human_only', 'full'}:
            valid = type(value) is bool
        else:
            valid = value is None or isinstance(value, str)
        if not valid:
            raise ValueError('invalid_qq_history_filter')
    opts.update(full=True, view='meta-full', governance=True)
    opts.setdefault('limit', 100)
    session = Session('field-history', ctx.target, '', config={})
    data = await ctx.provider.history_view(session, **opts)
    from datetime import datetime

    def adapt(row):
        when = row.get('ts')
        return {**row, 'time': datetime.fromisoformat(when).timestamp() if when else None,
                'actor': row['sender'][0], 'role': row.get('role', 'user'), 'text': [row['text']],
                **({'context': [adapt(item) for item in row['context']]} if 'context' in row else {})}

    rows = {}
    for row in data['messages']:
        rows.setdefault(row['msg_id'], adapt(row))
    ordered = sorted(rows.values(), key=lambda row: (row['time'] or 0, row.get('seq') or 0, row['msg_id']))
    return {**{k: data[k] for k in ('next_cursor', 'has_more', 'coverage', 'budget_omitted', 'budget_read') if k in data},
            'history': ordered, 'source': 'qqbot'}


async def _history_media(ctx, body):
    import base64
    import os
    from dataclasses import replace
    from pathlib import Path
    from azimuthd.core.policy.routes.route_view import require_enabled_route
    from azimuthd.core.runtime.sessions.transfers import record_media, media_lock, media_budget

    ref, offset, size = body['media_ref'], body.get('offset', 0), body.get('limit', 65536)
    if (body.keys() - {'media_ref', 'offset', 'limit'} or not isinstance(ref, str)
            or type(offset) is not int or offset < 0 or type(size) is not int or not 1 <= size <= 262144):
        raise ValueError('invalid_media_reference')
    lease = ctx.lease
    caller = ctx.store.session(ctx.caller['sid'])
    async with media_lock(ctx.caller['sid'], ctx.caller['tid']):
        bounded = media_budget(ctx.store, lease, caller)
        # The reader sees the target group, not its private workspace or the
        # caller's unrelated source/media references.
        session = replace(bounded, target=ctx.target, config={
            k: bounded.config[k] for k in ('download_limit_bytes', 'known_transfer_paths')
            if k in bounded.config})
        result = await ctx.provider.governance_media(session, ref)
        with ctx.store.tx(), ctx.policy.locked():
            ctx.check_field()
            if ctx.target_snapshot != require_enabled_route(ctx.route_table, ctx.target):
                raise PermissionError('field_read_binding_changed')
            if lease.get('token'):
                ctx.store.lease(lease['token'])
            record_media(ctx.store, lease, caller, result)
        if len(result.get('parts', ())) != 1 or not result['parts'][0].get('path'):
            raise CortexError('qq_media_unavailable', category='media', retryable=True)
        part = result['parts'][0]
        with Path(part['path']).open('rb') as stream:
            total = os.fstat(stream.fileno()).st_size
            stream.seek(offset)
            chunk = stream.read(size)
    return {'media_ref': ref, 'name': Path(part.get('name') or 'attachment').name, 'kind': part['kind'],
            'offset': offset, 'total_bytes': total, 'base64': base64.b64encode(chunk).decode('ascii'),
            'next_offset': offset + len(chunk) if offset + len(chunk) < total else None}
