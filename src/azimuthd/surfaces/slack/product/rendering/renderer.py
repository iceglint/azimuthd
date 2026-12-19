"""Keep model Markdown intact; Slack translates it into native message blocks."""
import hashlib
import html
import json
import re
import urllib.parse

VERSION = '2026-10-06-markdown-output-v1'
from azimuthd.core.capabilities.media.markdown_parts import MAX_MARKDOWN_CHARS, fenced_parts, part, plain_parts
SLACK_FALLBACK_TEXT_UTF8_BUDGET = 3500
SLACK_POST_TEXT_UTF8_BUDGET = 38000
MIN_FALLBACK_TEXT_UTF8_BUDGET = 120
_SLACK_URL_SAFE = "-._~:/?#[]@!$&'()*+,;=%"


def _slack_canonical_url(match):
    raw = match.group(0)
    encoded = urllib.parse.quote(raw, safe=_SLACK_URL_SAFE)
    return f'<{encoded}|{raw}>' if encoded != raw else f'<{raw}>'


def slack_canonical_utf8_len(text):
    """Conservative UTF-8 byte length after Slack HTML escaping and bare-URL autolinking."""
    escaped = html.escape(text, quote=False)
    canonical = re.sub(r'https?://[^\s<>]+', _slack_canonical_url, escaped)
    return len(canonical.encode('utf-8'))


def fallback_text(text, *, max_utf8_bytes=SLACK_FALLBACK_TEXT_UTF8_BUDGET):
    """Cap top-level Block Kit fallback text so chat.update stays under Slack's 4 KB canonical limit."""
    if slack_canonical_utf8_len(text) <= max_utf8_bytes:
        return text
    suffix = '…'
    if slack_canonical_utf8_len(suffix) >= max_utf8_bytes:
        return suffix
    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if slack_canonical_utf8_len(text[:mid] + suffix) <= max_utf8_bytes:
            lo = mid
        else:
            hi = mid - 1
    while lo > 0 and slack_canonical_utf8_len(text[:lo] + suffix) > max_utf8_bytes:
        lo -= 1
    return text[:lo] + suffix


def layout(text, *, max_chars=MAX_MARKDOWN_CHARS):
    if not isinstance(max_chars, int) or max_chars < 1:
        raise ValueError('positive Markdown part size required')
    if not text:
        return []
    if len(text) <= max_chars:
        return [part(0, len(text))]
    # Only long outputs require parsing. Keep normal output dependency-free;
    # a missing parser degrades long output to complete, unformatted text.
    try:
        from markdown_it import MarkdownIt
    except ImportError:
        return plain_parts(0, len(text), 'markdown_parser_unavailable', max_chars)
    tokens = MarkdownIt('commonmark').enable('table').parse(text)
    offsets = [0]
    for line in text.splitlines(keepends=True):
        offsets.append(offsets[-1] + len(line))
    top = {offsets[t.map[0]]: t.type for t in tokens
           if t.level == 0 and t.nesting != -1 and t.map}
    starts = sorted({0, len(text), *top})
    result = []
    for start, end in zip(starts, starts[1:]):
        if end - start <= max_chars:
            item = part(start, end)
            # Pack adjacent complete blocks, without breaking code, tables or lists.
            if (result and result[-1]['mode'] == 'markdown' and not result[-1]['prefix']
                    and not result[-1]['suffix'] and end - result[-1]['start'] <= max_chars):
                result[-1]['end'] = end
            else:
                result.append(item)
        elif top.get(start) == 'fence':
            result.extend(fenced_parts(text, start, end, max_chars))
        else:
            # A single oversized table/list/paragraph cannot be represented in
            # one Markdown block. Preserve its exact content without broken markup.
            result.extend(plain_parts(start, end, 'oversized_markdown_block', max_chars))
    return result


def install(db):
    db.executescript('''
    create table if not exists render_plans(
      delivery_key text primary key, source_hash text not null,
      renderer text not null, layout text not null);
    create table if not exists render_fallbacks(
      delivery_key text, part integer, reason text not null,
      primary key(delivery_key,part));
    ''')
    db.commit()


def reconstruct_parts(data):
    original_parts = data.get('original_parts', [])
    canonical_payloads = data.get('canonical_payloads', {})
    compact_parts = data.get('parts', [])
    reconstructed = []
    for p in compact_parts:
        if not p.get('is_subchunk'):
            orig_idx = p.get('original_part')
            if orig_idx is not None and isinstance(orig_idx, int) and orig_idx < len(original_parts):
                item = dict(original_parts[orig_idx])
                if 'client_msg_id' in p:
                    item['client_msg_id'] = p['client_msg_id']
                if 'mode' in p:
                    item['mode'] = p['mode']
                reconstructed.append(item)
            else:
                reconstructed.append(dict(p))
            continue

        orig_part = p['original_part']
        parent_payload = canonical_payloads.get(str(orig_part), {})
        parent_blocks = parent_payload.get('blocks', [])
        b_range = p.get('block_range')
        if b_range and len(b_range) == 2:
            sub_blocks = [dict(b) for b in parent_blocks[b_range[0]:b_range[1]]]
        else:
            sub_blocks = [dict(b) for b in parent_blocks]

        c_range = p.get('char_range')
        if c_range and sub_blocks and len(c_range) == 2:
            first_b = sub_blocks[0]
            raw_text = first_b.get('text', '')
            sub_blocks = [{'type': 'markdown', 'text': raw_text[c_range[0]:c_range[1]]}]

        sub_text = ''.join(b.get('text', '') if b.get('type') == 'markdown'
                           else (b.get('text', {}).get('text', '') if b.get('type') == 'section'
                           else b.get('alt_text', '')) for b in sub_blocks).strip()
        sub_text = sub_text or parent_payload.get('text', '')

        mode = p.get('mode', 'blocks')
        if mode == 'plain':
            image_blocks = [b for b in sub_blocks if b.get('type') == 'image']
            if image_blocks:
                plain_section = {'type': 'section', 'text': {'type': 'plain_text', 'text': sub_text or ' '}}
                final_blocks = [plain_section] + image_blocks
            else:
                final_blocks = None
        else:
            final_blocks = sub_blocks

        reconstructed.append({
            'original_part': orig_part,
            'is_subchunk': True,
            'blocks': final_blocks,
            'text': sub_text,
            'mode': mode,
            'client_msg_id': p.get('client_msg_id'),
            'reason': p.get('reason'),
            'block_range': p.get('block_range'),
            'char_range': p.get('char_range'),
        })
    return reconstructed


def prepare(db, delivery_key, text, *, presentation=None):
    digest = hashlib.sha256(text.encode('utf-8')).hexdigest()
    saved = db.execute('select source_hash,layout from render_plans where delivery_key=?',
                       (delivery_key,)).fetchone()
    if saved:
        if saved[0] != digest:
            raise RuntimeError('delivery key reused for different text')
        data = json.loads(saved[1])
        if isinstance(data, dict) and data.get('version') == '2026-10-31-compact-split-v1':
            return reconstruct_parts(data)
        return data
    legacy = db.execute('select 1 from deliveries where event_id=? limit 1', (delivery_key,)).fetchone()
    if legacy:
        # Previously sent pieces must retain their original boundaries across upgrades.
        pieces = [part(i, min(i + 3500, len(text)), mode='legacy_mrkdwn')
                  for i in range(0, len(text), 3500)]
    elif presentation == 'diff':
        from azimuthd.surfaces.slack.product.rendering.diffs import layout as diff_layout
        pieces = diff_layout(text)
    else:
        pieces = layout(text)
    version = VERSION
    if presentation == 'diff':
        from azimuthd.surfaces.slack.product.rendering.diffs import VERSION as version
    db.execute('insert into render_plans values(?,?,?,?)',
               (delivery_key, digest, 'legacy' if legacy else version, json.dumps(pieces)))
    db.commit()
    return pieces


def payload(text, item, *, fallback=False, bound_fallback_text=True, default_budget=SLACK_FALLBACK_TEXT_UTF8_BUDGET):
    original = text[item['start']:item['end']]
    if fallback or item['mode'] == 'plain':
        return {'text': original, 'mrkdwn': False}
    if item['mode'] == 'legacy_mrkdwn':
        return {'text': original}
    if item['mode'] == 'diff_container':
        from azimuthd.surfaces.slack.product.rendering.diffs import payload as diff_payload
        return diff_payload(text, item, bound_fallback_text=bound_fallback_text, default_budget=default_budget)
    # Keep full Markdown in blocks while bounding top-level fallback text to
    # Slack's canonical UTF-8 budget so chat.update does not fail with msg_too_long.
    # Synthetic fences are presentation-only; they never change the recorded source.
    budget = item.get('text_budget', default_budget)
    top_text = fallback_text(original, max_utf8_bytes=budget) if bound_fallback_text else original
    return {'text': top_text, 'blocks': [
        {'type': 'markdown', 'text': item['prefix'] + original + item['suffix']}]}


def record_fallback(db, delivery_key, index, reason):
    db.execute('insert or ignore into render_fallbacks values(?,?,?)', (delivery_key, index, reason))
    db.commit()
