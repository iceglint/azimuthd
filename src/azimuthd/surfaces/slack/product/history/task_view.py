"""Read-only task history over the same Slack Web API identity as delivery."""
import asyncio
import time

SCAN_PREFIX = "scan:"

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.edge.ports.history_query import fit_page, preview, regex_hits
from azimuthd.surfaces.slack.product.history.core import TaskHistoryReader, is_human, is_tool_activity, micros, slack_ts


async def task_history(provider, session, *, view, cursor, limit, before, around,
                       after=None, query=None, regex=None, sender=None, human_only=False,
                       include_activity=False, message_id=None, context=0, full=False,
                       max_bytes=0):
    from azimuthd.surfaces.slack.transport.provider import _compact_history_message

    target = provider.normalize_target(session.target)
    raw = view == 'raw'
    preserve = full or raw or bool(message_id)

    async def page(**kwargs):
        return await provider._history_page(target, **kwargs)

    def project_msg(msg):
        out = dict(msg) if raw or message_id else _compact_history_message(msg)
        if not preserve and view in {'compact', 'meta'}:
            out['text'] = preview(out.get('text') or '', msg['ts'])
        return out

    if message_id:
        try:
            point = slack_ts(micros(message_id))
        except ValueError as exc:
            raise CortexError('history_invalid_filter', str(exc), category='history') from None
        body = await page(oldest=point, latest=point, inclusive=True, limit=2)
        hits = [m for m in body.get('messages', ()) if m.get('ts') == point]
        if not hits and not target.thread:
            # Slack permits conversations.replies with the message's own ts.
            # On backends that only accept root ts, callers can target the thread.
            try:
                body = await provider.call('conversations.replies', channel=target.channel, ts=point,
                                           oldest=point, latest=point, inclusive=True, limit=2)
            except CortexError as exc:
                if exc.code not in {'slack:thread_not_found', 'slack:message_not_found'}:
                    raise
                body = {}
            hits = [m for m in body.get('messages', ()) if m.get('ts') == point]
        return {'messages': [project_msg(m) for m in hits[:1]], 'next_cursor': None, 'has_more': False}

    native_cursor = cursor if cursor and not cursor.startswith(('before:', SCAN_PREFIX)) else None
    pending = None
    try:
        upper = micros(before) if before else time.time_ns() // 1000 + 1
        if cursor and cursor.startswith('before:'):
            upper = min(upper, micros(cursor[7:]))
        lower = micros(after) + 1 if after else 0
        if target.thread:
            lower = max(lower, micros(target.thread))
        anchor = micros(around) if around else None
        if cursor and cursor.startswith(SCAN_PREFIX):
            # User-supplied cursors do not extend target permissions or bounds.
            pending = []
            segments = cursor[len(SCAN_PREFIX):].split(',')
            if len(segments) > 80:
                raise ValueError('invalid history scan cursor')
            for segment in segments:
                a, b = (int(x) for x in segment.split('-'))
                a, b = max(a, lower), min(b, upper)
                if a < b:
                    pending.append((a,b))
            if pending != sorted(pending) or any(a[1] > b[0] for a,b in zip(pending,pending[1:])):
                raise ValueError('invalid history scan cursor order')
    except ValueError as exc:
        raise CortexError('history_invalid_filter', str(exc), category='history') from None

    scanned = []
    boundary, complete, native = lower, True, {}
    reader = TaskHistoryReader(page, thread=target.thread)
    filtering = any((sender, human_only, query, regex, around, after, before, context))
    try:
        if native_cursor:
            # Compatibility with already-issued Slack opaque cursors.
            options = {'cursor': native_cursor, 'limit': limit}
            if before or after:
                options.update(oldest=after, latest=before, inclusive=False)
            native = await page(**options)
            scanned = native.get('messages', [])
        elif anchor is not None:
            left, edge, left_complete = await reader.scan(lower, min(upper, anchor), maximum=min(100, max(limit, 15)))
            right, _, right_complete = await reader.scan(max(lower, anchor), upper, newest=False,
                                                          maximum=min(100, max(limit, 15)))
            scanned, boundary, complete = left + right, edge, left_complete and right_complete
        else:
            wanted = (max(200, limit + context) if filtering or target.thread or view in {'compact','meta'}
                      else limit)
            scanned, boundary, complete = await reader.scan(lower, upper, maximum=wanted, pending=pending)
    except asyncio.TimeoutError:
        raise CortexError('history_scan_timeout', 'Slack history timed out; retry with a narrower time window.',
                          category='history', retryable=True) from None
    base = provider._history_result(native)
    visible = [r for r in scanned if (include_activity or view not in {'compact', 'meta'}
                                      or not is_tool_activity(r)) and (not human_only or is_human(r))]
    visible.sort(key=lambda m: micros(m['ts']))
    window = visible

    texts = [(_compact_history_message(m).get('text', '')) or ''
             for m in window] if query or regex else []
    matches = await regex_hits(regex, texts) if regex else None
    needle = query.casefold() if query else None
    accepted = []
    for i, msg in enumerate(window):
        author = {str(msg.get(k) or '').casefold() for k in ('user', 'bot_id', 'username')}
        author.add(str((msg.get('bot_profile') or {}).get('name') or '').casefold())
        if (sender and sender.casefold() not in author
                or needle and needle not in texts[i].casefold() or matches is not None and not matches[i]):
            continue
        selected = project_msg(msg)
        if context:
            neighbors = visible if anchor is not None else window
            idx = next(j for j, candidate in enumerate(neighbors) if candidate['ts'] == msg['ts'])
            selected['context'] = [project_msg(m) for m in neighbors[max(0, idx-context):idx]
                                   + neighbors[idx+1:idx+context+1]]
        accepted.append(selected)
    if anchor is not None:
        # Pick neighboring matches after filtering, not matching rows from only
        # an unfiltered limit-sized prefix.
        left = [m for m in accepted if micros(m['ts']) < anchor]
        right = [m for m in accepted if micros(m['ts']) >= anchor]
        left_count = min(len(left), limit // 2)
        right_count = min(len(right), limit - left_count)
        left_count = min(len(left), limit - right_count)
        chosen = (left[-left_count:] if left_count else []) + right[:right_count]
    else:
        chosen = accepted[:limit] if native_cursor and target.thread else accepted[-limit:]
    if native_cursor:
        continuation = base['next_cursor']
        has_more = base['has_more'] or bool(continuation)
    else:
        resume_intervals = reader.pending if anchor is None else []
        continuation = (f'before:{chosen[0]["ts"]}' if len(accepted) > limit else
                        SCAN_PREFIX + ','.join(f'{a}-{b}' for a,b in resume_intervals) if resume_intervals else
                        f'before:{slack_ts(boundary)}' if anchor is not None and boundary > lower else None)
        has_more = bool(continuation)

    if native_cursor and not target.thread:
        chosen.reverse()

    def project(items):
        result = {**(native or reader.native), 'messages': items} if raw else {'messages': items}
        result.update(next_cursor=continuation, has_more=has_more)
        if raw and not native_cursor:
            result['response_metadata'] = {'next_cursor': continuation or ''}
        if filtering or not complete or reader.limited or pending is not None:
            boundaries = sorted(scanned, key=lambda m: micros(m['ts']))
            lo, hi = (boundaries[0]['ts'], boundaries[-1]['ts']) if boundaries else (None, None)
            result['coverage'] = dict(source='slack', scanned=len(scanned), oldest=lo, latest=hi,
                                      complete=complete and not native_cursor and not reader.limited,
                                      context=context)
        return result

    def resume(kept, dropped):
        if native_cursor:
            # Opaque legacy pages can be retried without a budget; the
            # platform cursor would skip any trimmed rows within this page.
            return None
        return f'before:{kept[0]["ts"]}' if kept else None

    return fit_page(project, chosen, max_bytes, resume, oldest_first=not (native_cursor and not target.thread))
