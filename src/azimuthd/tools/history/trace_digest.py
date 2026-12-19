"""Channel progress cards from one read-only Core snapshot."""
import json
import sys
import time

from azimuthd.tools.history import trace_search as store
from azimuthd.tools.history import trace_status as status
from azimuthd.tools.history import trace_view as tv


def _card(a, c, row, now):
    sid = row['session_id']
    snapshot = status.inspect_session_status(a, sid, now=now, conn=c, core_only=True)
    title = tv._first_prompt_snippet(a.core, sid, max_chars=140, conn=c)
    reply = ' '.join(snapshot['primary_text'].split())
    return dict(session_id=sid, title=title, harness=row['harness'], turn_count=row['turn_count'],
                recent_ts=status._iso_utc(row['recent']), tail_status=snapshot['tail_status'],
                armed_wakeups=[{k: w[k] for k in ('kind', 'target', 'due_at')}
                                for w in snapshot['armed_wakeups']],
                latest_reply=reply[:199]+'…' if len(reply)>200 else reply,
                reply_source=snapshot['primary_source'])


def _render(card, as_json):
    if as_json:
        return json.dumps(card, ensure_ascii=False, separators=(',', ':'))
    wakeups = '; '.join(
        f"{w['kind']} {w['target']} @ {w['due_at'] or '-'}" for w in card['armed_wakeups']
    )
    return (f"{card['recent_ts'] or '-'} | {card['tail_status']} | {card['harness'] or '-'}"
            f" | turns={card['turn_count']} | {card['title'] or '(无标题)'}\n"
            f"  {card['session_id']}"
            + (f"\n  唤醒: {wakeups}" if wakeups else '')
            + (f"\n  最近回复: {card['latest_reply']}" if card['latest_reply'] else ''))


def run_digest(a):
    channel = store.resolve_channel_arg(a.channel, a.db) if a.channel else tv.infer_channel(a.core, a.exclude_session)
    limit = 10 if a.list_limit is None else a.list_limit
    now = time.time()
    used = 0
    with store.ro(a.core) as c:
        c.execute('BEGIN')
        rows = tv._channel_rows(a.core, channel, c, activity=True)
        if not rows:
            raise ValueError('no sessions found for channel: '+channel)
        rows = rows[a.skip:a.skip+limit if limit else None]
        for i, row in enumerate(rows):
            card = _card(a, c, row, now)
            line = _render(card, a.json)
            size = len(line.encode('utf-8'))+1
            if a.max_bytes and used+size>a.max_bytes:
                if i == 0:
                    raise ValueError(f'first digest card needs {size} bytes; raise --max-bytes')
                print(f'digest stopped at --max-bytes; continue with --skip {a.skip+i}', file=sys.stderr)
                break
            print(line)
            used += size
    return 0
