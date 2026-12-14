"""Filtered task reads from the gateway's chat-scoped archive API."""
from datetime import datetime
import math

import httpx

from azimuthd.core.contracts import CortexError
from azimuthd.core.history_query import fit_page, regex_hits
from .context_support.qq_view import project_qq_history_view, resolve_member_roster

SCAN_ROWS = 200



def parse_around_cursor(cursor):
    from .protocol.identities import signed_message_id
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
                          full, max_bytes, limit):
    from .context import (_enrich_entries_with_external_displays, _fetch_bridge_window, _normalize_gateway_row,
                          _sanitize_qq_snapshot, gateway_url)
    from .external_display import index_external_displays_by_mid, load_external_display_records
    from .protocol.identities import signed_message_id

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
        norm = _normalize_gateway_row(raw, group, bot)
        if norm is not None:
            norm['_archive_index'] = index
            if view == 'raw':
                norm['_archive_raw'] = raw
        return norm

    displays = None

    def enrich(rows):
        nonlocal displays
        if displays is None:
            displays = index_external_displays_by_mid(load_external_display_records(cfg.get('core_db'), group))
        rows = _enrich_entries_with_external_displays(
            rows, displays, is_public=bool(cfg.get('public')), is_semi_public=bool(cfg.get('semi_public')))
        return _sanitize_qq_snapshot({'recent': rows}).get('recent') or []

    def project(rows, next_cursor=None, has_more=False):
        if norm_view == 'raw':
            return {'messages': [r['_archive_raw'] for r in rows], 'next_cursor': next_cursor,
                    'has_more': has_more, 'source': 'qqbot'}
        return project_qq_history_view(rows, view=norm_view, group_id=group, workspace=workspace,
                                      bot_qq_id=bot, next_cursor=next_cursor, has_more=has_more,
                                      max_text_chars=0 if expand else 500)

    if message_id:
        row = await get(message_id)
        norm = normalize(row, 0) if row else None
        if (norm and view != 'raw' and not norm.get('forwards')
                and any(part.get('type') == 'forward' for part in norm.get('parts', ()))):
            bridge = await _fetch_bridge_window(client, base, headers or {}, group,
                                                norm['message_id'], 0, bot)
            current = (bridge or {}).get('current') or {}
            if current.get('message_id') == norm['message_id'] and current.get('forwards'):
                norm['forwards'] = current['forwards']
        return project(enrich([norm]) if norm else [])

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
    next_cursor = (f'offset:{extra[0]["_archive_index"]}' if extra else
                   f'offset:{offset + consumed}' if not exhausted else None)
    if context:
        # Expand only selected hits. Keep the list relative to the hit and do
        # not turn neighbors into search matches.
        import asyncio
        async def with_context(row):
            batch = await neighbors(row['message_id'], context, context)
            rows = [n for i,r in enumerate(batch) if (n := normalize(r, i)) and n['message_id'] != row['message_id']]
            row['_archive_context'] = [ctx for ctx in enrich(rows) if in_scope(ctx)]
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
                        ctx, view='meta', group_id=group, workspace=workspace, bot_qq_id=bot,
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
