"""Deterministic change-feed formatting from already-authorized event facts."""
import re


def _clean(value):
    # A URL can occur in the body or rationale, not only in evidence fields.
    return re.sub(r'(?i)(?:https?://)?(?:[\w-]+\.)*slack\.com(?:/[^\s>|]*)?|slack://\S+',
                  'Slack 来源', _line(value))


def _focus(a, b):
    if max(len(a), len(b)) <= 90:
        return a, b
    from os.path import commonprefix
    start = len(commonprefix([a, b]))
    tail = len(commonprefix([a[start:][::-1], b[start:][::-1]]))

    def excerpt(text):
        left, right = max(0, start - 22), min(len(text), len(text) - tail + 22)
        part = text[left:right]
        if len(part) > 150:
            part = part[:80] + '…' + part[-60:]
        return ('…' if left else '') + part + ('…' if right < len(text) else '')
    return excerpt(a), excerpt(b)


def render_revision(payload, *, markdown=False, body_only=False):
    rows = [f"偏好变更 · rev {payload['revision']}"]
    if payload.get('restored_from'):
        rows[0] += f" · 回滚至 rev {payload['restored_from']}"
    if markdown:
        rows[0] = '**' + rows[0].replace('rev ', f"rev {payload['previous_revision']} → ", 1) + '**'
    if body_only:
        rows.clear()
    quiet = payload.get('quiet_count', 0)
    count = 0
    for item in payload['changes']:
        if not isinstance(item, dict) or item.get('significance') in LOW:
            quiet += 1
            continue
        count += 1
        a, b = _clean(item.get('before')), _clean(item.get('after'))
        if a and b:
            a, b = _focus(a, b)
        heading = f"{count}. {_clean(item.get('action'))} · {_clean(item.get('scope'))}"
        if key := _clean(item.get('id')):
            title = _clean(item.get('title'))
            heading += f"\n{title[:28]}（{key}）" if title else f"（{key}）"
        rows.append('\n' + heading)
        if summary := _clean(item.get('summary')):
            rows.append(summary)
        elif a and b:
            rows.extend(['改前：' + a, '改后：' + b])
        elif a or b:
            rows.append(a or b)
        if (detail := _clean(item.get('detail'))) and detail != summary:
            rows.append(detail)
        for field, label in [('evidence', '证据'), ('reason', '理由'), ('review', '重评'), ('origin', '来源')]:
            if value := _clean(item.get(field)):
                rows.append(label + '：' + value[:120])
    if quiet:
        rows.append(f'另有 {quiet} 条补证据或无实质变更。')
    if not body_only and (handle := _clean(payload.get('rollback'))):
        rows.append('\n回滚本版：' + (f"`{handle}`" if markdown else handle))
    return _clean('\n'.join(rows))


def _line(value):
    return value.strip() if isinstance(value, str) else ''


def _code(value):
    return _line(value).replace('`', '').replace('\n', ' ')


LOW = ('low','noop','evidence_only')


def render(facts, *, evidence_link=None):
    """Render a digest without serializing arbitrary payload fields."""
    cards, low, delivered = [], 0, 0
    for order, fact in enumerate(facts):
        if 'quiet_count' in fact:
            low += fact['quiet_count']
            continue
        payload = fact['payload']
        private = 'source' in fact
        if not private and fact['type'] == 'mission.milestone' and payload == {'status': 'delivered'}:
            delivered += 1
            continue
        significance = payload.get('significance')
        if significance in LOW:
            low += 1
            continue
        if (private and fact['type'] == 'preference.revision.committed'
                and isinstance(payload.get('changes'), list) and isinstance(payload.get('revision'), int)):
            cards.append((1, order, render_revision(payload)))
            continue
        fields = [('之前', 'before'), ('之后', 'after'), ('说明', 'summary')]
        if not private:
            # The public projection has its own display vocabulary. Do not
            # print private diff/provenance/handles from a generic event body.
            fields = [('说明','summary'), ('状态','status')]
        title = (_line(payload.get('title')) or
                 ('任务里程碑' if fact['type'] == 'mission.milestone' else '变更通知'))
        action = _line(payload.get('action'))
        badges = ' / '.join(filter(None, (_line(payload.get('scope')),_line(payload.get('injection')),
                                            _line(payload.get('lifecycle'))))) if private else ''
        rows = [('▲ ' if significance == 'high' else '') + title + (f' · {action}' if action else '')]
        if badges:
            rows.append('范围：' + badges)
        for label, key in fields:
            if value := _line(payload.get(key)):
                rows.append(f'{label}：{value}')
        if private:
            for label,key in (('触发','trigger'),('立规理由','reason'),('重评条件','review_condition')):
                if value := _line(payload.get(key)):
                    rows.append(f'{label}：{value}')
            provenance = payload.get('provenance')
            if isinstance(provenance,list):
                for source in provenance:
                    if not isinstance(source,dict):
                        continue
                    quote = _line(source.get('quote'))
                    ref = evidence_link(source) if evidence_link else _line(source.get('label'))
                    if quote or ref:
                        rows.append('原话：' + quote + (f'（{ref}）' if ref else ''))
            handles = payload.get('actions')
            if isinstance(handles,dict):
                for name,label in (('rollback','撤销'),('narrow','收窄'),('promote','转正')):
                    if handle := _code(handles.get(name)):
                        rows.append(f'{label}：`{handle}`')
        if fact['type'] == 'mission.milestone' and len(rows) == 1 and private:
            if value := _line(payload.get('milestone')):
                rows.append(value)
        body = '\n'.join(rows)
        if fact['type'] == 'preference.revision.committed':
            body = _clean(body)
        cards.append((0 if significance == 'high' else 1, order, body))
    if delivered:
        cards.append((1, len(cards), f'已验交付：{delivered} 项'))
    text = '\n\n'.join(r[2] for r in sorted(cards))
    if low:
        text = (text + '\n\n' if text else '') + f'另有 {low} 条补证据或无实质变更。'
    return text
