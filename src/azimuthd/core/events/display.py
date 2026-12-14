"""Deterministic change-feed formatting from already-authorized event facts."""


def _line(value):
    return value.strip() if isinstance(value, str) else ''


def _code(value):
    return _line(value).replace('`', '').replace('\n', ' ')


LOW = ('low','noop','evidence_only')


def render(facts, *, evidence_link=None):
    """Render a digest without serializing arbitrary payload fields."""
    cards, low = [], 0
    for order, fact in enumerate(facts):
        if 'quiet_count' in fact:
            low += fact['quiet_count']
            continue
        payload = fact['payload']
        private = 'source' in fact
        significance = payload.get('significance')
        if significance in LOW:
            low += 1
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
        cards.append((0 if significance == 'high' else 1, order, '\n'.join(rows)))
    text = '\n\n'.join(r[2] for r in sorted(cards))
    if low:
        text = (text + '\n\n' if text else '') + f'另有 {low} 条补证据或无实质变更。'
    return text
