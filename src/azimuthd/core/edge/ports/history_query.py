"""Shared task history output contract; providers keep ownership of source cursors."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import re
import shlex
import sys

from azimuthd.core.edge.ports.contracts import CortexError

PREVIEW_CHARS = 500
DEFAULT_BYTES = 8500


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def preview(text, mid, maximum=PREVIEW_CHARS):
    if not maximum or len(text) <= maximum:
        return text
    return f'{text[:maximum]}…(+{len(text) - maximum} chars; --message {mid})'


async def regex_hits(pattern, texts):
    """Run backtracking regex outside Core (an asyncio/thread timeout cannot stop re)."""
    try:
        re.compile(pattern)
    except re.error as exc:
        raise CortexError('history_invalid_filter', str(exc), category='history') from None
    proc = await asyncio.create_subprocess_exec(
        sys.executable, '-IS', '-c',
        'import json,re,sys; p,x=json.load(sys.stdin); r=re.compile(p); '
        'json.dump([bool(r.search(s)) for s in x], sys.stdout)',
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    try:
        data, _ = await asyncio.wait_for(proc.communicate(encode([pattern, texts]).encode()), 2)
        if proc.returncode:
            raise CortexError('history_regex_failed', category='history')
        return json.loads(data)
    except TimeoutError:
        raise CortexError('history_invalid_filter', 'Regex exceeded the per-page time budget; narrow the pattern or time window.', category='history') from None
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()


def fit_page(project, rows, max_bytes, resume, *, oldest_first=True):
    """Drop only whole rows, in browse order; resume at the first omitted row."""
    page = project(rows)
    if not max_bytes or len(encode(page).encode()) + 1 <= max_bytes:
        return page
    for dropped in range(1, len(rows) + 1):
        remaining = rows[dropped:] if oldest_first else rows[:-dropped]
        cursor = resume(remaining, rows[dropped-1] if oldest_first else rows[-dropped])
        page = project(remaining)
        page.update(has_more=True, next_cursor=cursor, budget_omitted=dropped)
        if 'response_metadata' in page:
            page['response_metadata'] = {**page['response_metadata'], 'next_cursor': cursor}
        if len(encode(page).encode()) + 1 <= max_bytes and remaining:
            return page
    # If even the newest row will not fit, do not loop a cursor that cannot
    # make progress. Its exact identity is available for lossless readback.
    first = rows[-1] if oldest_first and rows else rows[0] if rows else None
    if first is not None:
        msg = first.get('message', first)
        mid = msg.get('ts') if not msg.get('message_id') else msg['message_id']
        if mid is not None:
            page['budget_read'] = 'Use --message=' + shlex.quote(str(mid)) + ' or --max-bytes 0'
    page['next_cursor'] = None
    if 'response_metadata' in page:
        page['response_metadata']['next_cursor'] = None
    if len(encode(page).encode()) + 1 > max_bytes:
        raise CortexError('history_invalid_filter', 'Byte budget cannot fit the history envelope; raise --max-bytes.', category='history')
    return page


def text_page(page):
    def flat(value):
        return ' '.join(str(value or '').split())

    def line(row):
        mid = row.get('msg_id') or row.get('message_id') or row.get('ts')
        stamp = row.get('ts') or row.get('timestamp') or ''
        try:
            stamp = datetime.fromtimestamp(float(stamp), timezone.utc).strftime('%m-%d %H:%MZ')
        except (ValueError, OverflowError, OSError):
            pass
        sender = row.get('sender') or row.get('user') or row.get('bot_id') or row.get('sender_id')
        if isinstance(sender, list):
            sender = f'{sender[1]}({sender[0]})' if len(sender) >= 2 else ' '.join(sender)
        tags = [f'{key}:{len(row[key])}' for key in ('media', 'files', 'reactions') if row.get(key)]
        if row.get('reply_count'):
            tags.append(f'replies:{row["reply_count"]}')
        if row.get('reply_to'):
            tags.append(f'reply:{row["reply_to"]}')
        if row.get('forward_summary'):
            tags.append(f'forward:{row["forward_summary"]["node_count"]} nodes')
        tag = ' [' + ', '.join(tags) + ']' if tags else ''
        return f'{flat(mid)} | {flat(stamp)} | {flat(sender)} | {flat(row.get("text", row.get("content")))}{tag}'

    if 'rendered' in page:
        lines = [page['rendered']] if page['rendered'] else []
    else:
        lines = []
        for row in page.get('messages', ()):
            lines.extend('  context: ' + line(ctx) for ctx in row.get('context', ()))
            lines.append(line(row))
    if coverage := page.get('coverage'):
        lines.insert(0, '# ' + ' '.join(f'{k}={v}' for k,v in coverage.items() if v is not None))
    if page.get('budget_omitted'):
        lines.append(f'# byte budget: {page["budget_omitted"]} rows omitted')
    if page.get('budget_read'):
        lines.append('# ' + page['budget_read'])
    if page.get('next_cursor'):
        lines.append('# more: repeat with --cursor ' + shlex.quote(page['next_cursor']))
    return '\n'.join(lines)
