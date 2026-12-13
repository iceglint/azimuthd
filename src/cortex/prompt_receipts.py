"""Native-history-scoped static prompt watermarks, in existing inbox receipts."""
import json

from cortex_harness.common import native_key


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
