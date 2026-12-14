"""Fixed message and receipt authority for a deployment-scoped producer."""
import re

OPERATIONS = frozenset({
    'POST /cortex/v1/send',
    'GET /cortex/v1/status/{delivery_id}',
    'POST /cortex/v1/retry/{delivery_id}',
})


def allows_http(method, path):
    return ((method == 'POST' and path == '/cortex/v1/send')
            or (method == 'GET' and re.fullmatch(r'/cortex/v1/status/[^/]+', path) is not None)
            or (method == 'POST' and re.fullmatch(r'/cortex/v1/retry/[^/]+', path) is not None))


def allows_send(body, **configured_targets):
    from .platform_registry import behavior
    target = body.target
    if (not target or body.replace_message_id is not None or body.reply_to_message_id is not None
            or any(getattr(body, field, None) is not None
                   for field in ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage'))
            or body.source_label
            or not all(part.kind in {'text', 'markdown'} and not (part.path or part.files or part.source)
                       for part in body.parts)):
        return False
    return behavior(target.platform, 'scoped_producer', body, configured_targets, default=False)
