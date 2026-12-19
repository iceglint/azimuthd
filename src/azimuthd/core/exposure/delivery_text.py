"""Shared outbound address and text-only message constraints."""
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.edge.ports.platform_registry import behavior


def display_target_allowed(grant, source, target, *, service=False, new_thread=False):
    """Test normalized addresses; a native quote is not a conversation change."""
    field = field_key(target)
    if not grant.allows('display', field):
        return False
    if service or grant.allows('cross_session', field):
        return True
    if new_thread:
        return False
    return (source == target or (field_key(source) == field
                                 and bool(behavior(source.platform, 'native_quote_prefix'))))


def address_kind(target, destination):
    if destination == 'new_thread':
        return 'new_thread' if not target.thread else None
    if destination != 'existing':
        return None
    thread = target.thread
    if thread is None:
        return 'channel'
    if not isinstance(thread, str) or not thread or thread.strip() != thread:
        return None
    if not behavior(target.platform, 'valid_thread_address', thread, default=True):
        return None
    return 'thread'


def plain_text_parts(parts):
    def get(part, key, default=None):
        return part.get(key, default) if isinstance(part, dict) else getattr(part, key, default)

    return bool(parts) and all(
        get(part, 'kind') in {'text', 'markdown'}
        and not any(get(part, key) for key in ('path', 'files', 'source', 'name', 'media_type'))
        for part in parts
    )


def plain_text_request(request, parts):
    """Verify the stored request's business options independently of rendering."""
    disallowed = (
        'reply_to_message_id', 'replace_message_id', 'implicit_reply_to', 'platform_options',
        'model', 'harness', 'effort', 'role', 'source_label', 'dispatch_kind', 'stage',
        'sandbox', 'narrow', 'completion', 'cancel_scope', 'intent_summary',
        'source_message_refs', 'coalesce_key', 'report_kind', 'session_role', 'mission_id',
        'execution_phase', 'explore', 'promote_to_execute', 'expected_revision',
        'route_to_mission', 'lead_handoff', 'action_authority',
    )
    return (isinstance(request, dict) and plain_text_parts(parts)
            and not any(request.get(key) for key in disallowed)
            and request.get('wake') in (None, 'now') and request.get('display') is None)
