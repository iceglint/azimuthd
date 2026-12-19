"""Native-history-scoped static prompt watermarks, in existing inbox receipts."""
import json

from azimuthd.core.edge.ports.harness_registry import native_key


RECEIPT = 'prompt_static_receipts'


def scope_for(session, native_id: str) -> str:
    # The caller also scopes the inbox query to the Core session id. Keep backend
    # and provider explicit even if two backends happen to use the same id.
    return json.dumps((native_key(session.harness, session.config), native_id), separators=(',', ':'))


def seen_blocks(db, session, keys: set[str]) -> dict[str, str]:
    if not keys or not session.native_session_id:
        return {}
    scope = scope_for(session, session.native_session_id)
    seen = {}
    rows = db.execute(
        "SELECT json_extract(source_context, '$.prompt_static_receipts') FROM inbox "
        "WHERE session_id=? AND json_type(source_context, '$.prompt_static_receipts')='object' "
        "ORDER BY created DESC, rowid DESC",
        (session.session_id,),
    )
    for (raw,) in rows:
        for key, value in json.loads(raw).get(scope, {}).items():
            if key in keys:
                seen.setdefault(key, value)
        if keys <= seen.keys():
            break
    return seen


def record_receipt(source_context, session) -> None:
    receipt = session.config.get(RECEIPT)
    if receipt:
        source_context.setdefault(RECEIPT, {}).setdefault(receipt['scope'], {}).update(receipt['blocks'])


def separate_audience(store, session, turn_id):
    """Do not carry a native transcript across a known audience restriction."""
    from dataclasses import replace
    from azimuthd.core.cognition.projection.prompts import PromptPlan

    raw = session.config.get('prompt_plan')
    if not isinstance(raw, dict) or not session.native_session_id:
        return session, '', None
    plan = PromptPlan.from_dict(raw)
    label = plan.get('prompt_audience')
    if not label:
        return session, '', None
    current = label.metadata['static_version']
    previous = seen_blocks(store.db, session, {'prompt_audience'}).get('prompt_audience')
    if previous is None or previous == current:
        return session, '', None
    from azimuthd.core.cognition.projection.context_rebuild import record
    decision = {'decision': 'rebuild', 'reason': 'prompt_audience_changed',
                'old_native': session.native_session_id}
    record(store, turn_id, decision)
    return replace(session, native_session_id=None), '', decision
