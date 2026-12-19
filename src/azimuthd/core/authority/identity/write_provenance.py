"""Shared write provenance; unclassified historical records stay unclassified."""
from datetime import datetime, timezone

SOURCES = ('immediate', 'dreaming', 'backend')
SOURCE_LABELS = dict(immediate='即时记录', dreaming='dreaming', backend='后台', legacy='历史导入')


def audit_fields(source, actor, *, why=None, source_ref=None):
    if source is not None and source not in SOURCES:
        raise ValueError('source must be one of: ' + ', '.join(SOURCES))
    fields = {'updated_at': datetime.now(timezone.utc).isoformat()}
    for key, value in (('source', source), ('actor', actor), ('why', why), ('source_ref', source_ref)):
        if value is not None:
            fields[key] = value
    return fields


def read_source(*records, refs=(), facts=()):
    for record in records:
        if isinstance(record.get('source'), str) and record['source'] in SOURCE_LABELS:
            return record['source']
    for ref in refs:
        if isinstance(ref, str) and ref.partition(':')[0] in SOURCES and ':' in ref:
            return ref.partition(':')[0]
    # The pre-domain Dreaming writer used this marker in hot source lists.
    for ref in refs:
        if isinstance(ref, str) and ref.startswith('preference-dream:'):
            return 'dreaming'
    for fact in (*records, *facts):
        if isinstance(fact, dict) and (
            fact.get('source') == 'dreaming' or fact.get('action') == 'dreaming'
            or (isinstance(fact.get('ref'), str) and fact['ref'].startswith(('dreaming:', 'preference-dream:')))
        ):
            return 'dreaming'
    return 'legacy'
