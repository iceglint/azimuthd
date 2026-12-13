"""History from Core's durable Surface input, turn and delivery records."""
from __future__ import annotations

import json

from .contracts import CortexError
from .history_query import fit_page, preview, regex_hits


async def history(store, session, *, view='meta', cursor=None, before=None, around=None, limit=100, **options):
    if view not in {'meta', 'compact', 'pure', 'raw', 'meta-full'}:
        raise CortexError('history_invalid_filter', 'Unknown history view', category='history')
    messages = []
    for row in store.db.execute('SELECT * FROM inbox WHERE session_id=? ORDER BY created,rowid', (session.session_id,)):
        parts = json.loads(row['parts'])
        messages.append({'message_id': 'inbox:' + row['item_id'], 'ts': row['created'], 'sender': row['actor'] or row['kind'],
            'human': row['kind'] == 'user', 'parts': parts, 'text': '\n'.join(p.get('text') or p.get('name') or p.get('path', '') for p in parts)})
    for row in store.db.execute('SELECT turn_id,finished,result FROM turns WHERE session_id=? AND result IS NOT NULL', (session.session_id,)):
        result = json.loads(row['result'])
        parts = result.get('parts', [])
        if parts:
            messages.append({'message_id': 'turn:' + row['turn_id'], 'ts': row['finished'], 'sender': 'assistant', 'human': False,
                'parts': parts, 'text': '\n'.join(p.get('text', '') for p in parts)})
    for row in store.db.execute("SELECT delivery_id,created,parts FROM deliveries WHERE json_extract(target,'$.platform')='surface' "
                               "AND json_extract(target,'$.channel')=? AND json_extract(target,'$.thread')=? AND mode='display' AND state='delivered'",
                               (session.target.channel, session.target.thread)):
        parts = json.loads(row['parts'])
        messages.append({'message_id': 'delivery:' + row['delivery_id'], 'ts': row['created'], 'sender': 'display', 'human': False,
            'parts': parts, 'text': '\n'.join(p.get('text') or p.get('name') or p.get('path', '') for p in parts)})
    messages.sort(key=lambda row: (row['ts'], row['message_id']))
    positions = {row['message_id']: i for i, row in enumerate(messages)}

    def bound(value):
        if value is None:
            return None
        if value in positions:
            return positions[value]
        try:
            stamp = float(value)
            return next((i for i, row in enumerate(messages) if row['ts'] >= stamp), len(messages))
        except ValueError:
            raise CortexError('history_invalid_filter', 'Unknown history anchor', category='history') from None

    start = bound(options.get('after'))
    stop = bound(cursor or before)
    anchor = options.get('message_id') or around
    if anchor:
        index = bound(anchor)
        radius = options.get('context', 0) if options.get('message_id') else limit // 2
        candidates = messages[max(0, index - radius):index + radius + 1]
    else:
        candidates = messages[0 if start is None else start + 1:stop]
    if options.get('human_only'):
        candidates = [row for row in candidates if row['human']]
    if options.get('sender'):
        candidates = [row for row in candidates if row['sender'] == options['sender']]
    if query := options.get('query'):
        candidates = [row for row in candidates if query.casefold() in row['text'].casefold()]
    if regex := options.get('regex'):
        hits = await regex_hits(regex, [row['text'] for row in candidates])
        candidates = [row for row, hit in zip(candidates, hits) if hit]
    has_more = len(candidates) > limit
    page_rows = candidates[-limit:]

    def project(rows):
        projected = []
        for row in rows:
            value = dict(row)
            if view not in {'raw', 'meta-full'} and not options.get('full') and not options.get('message_id'):
                value['text'] = preview(value['text'], value['message_id'])
            if view != 'raw':
                value.pop('parts')
            projected.append(value)
        return {'messages': projected, 'has_more': has_more,
            'next_cursor': rows[0]['message_id'] if rows and has_more else None,
            'coverage': {'source': 'core_surface_records', 'session_id': session.session_id,
                         'scope': 'Core-admitted inputs, settled replies and confirmed displays'}}

    return fit_page(project, page_rows, options.get('max_bytes', 0),
                    lambda remaining, omitted: remaining[0]['message_id'] if remaining else omitted['message_id'])
