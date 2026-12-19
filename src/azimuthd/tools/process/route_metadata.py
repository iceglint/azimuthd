"""Canonicalize persisted audience metadata, without interpreting actor authority."""

AUDIENCES = ('public', 'semi_public', 'private')


def migrate_route_access(entry, *, inherited=(), origins=None):
    """Only legacy declaration ingress; remove aliases before policy projection."""
    defaults = {}
    for source in inherited:
        defaults.update(source)
    values = [entry.get('access'), entry.pop('trust_tier', None)]
    for flag in ('public', 'semi_public'):
        enabled = entry.pop(flag, defaults.get(flag, False))
        if type(enabled) is not bool:
            raise ValueError(f'{flag} must be boolean')
        if enabled:
            values.append(flag)
    if entry.get('scope') in ('public', 'semi_public'):
        values.append(entry['scope'])
    declared = [v for v in values if v is not None]
    if declared:
        entry['access'] = min(declared, key=AUDIENCES.index)
    if origins is not None:
        for key in ('trust_tier', 'public', 'semi_public'):
            source = origins.pop(key, None)
            if source:
                origins.setdefault('access', source)
