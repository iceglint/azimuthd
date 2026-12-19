"""Native IM event projection shared by Surface adapters."""
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.custody.inbox.source_events import native_timestamp


def ingress_event(target, key, kind, *, actor=None, source_context=None, thread_scoped=False):
    ctx = source_context or {}
    prefix = f'{target.platform}:{target.channel}:'
    if (not ctx.get('legacy_event_admission')
            and key.startswith(prefix) and kind in ('user', 'control')):
        native_id = key.removeprefix(prefix)
        # Synthetic follow-up controls must not masquerade as another native
        # message (e.g. one stop command interrupting multiple subthreads).
        if ':' in native_id or not native_id:
            return None
        scope = Target(target.platform, target.channel,
                       (ctx.get('scope_thread') or target.thread) if thread_scoped else None)
        projection = {'message_id': native_id, 'subject': native_id}
        if scope.thread:
            projection['thread'] = scope.thread
        return dict(source=target.platform, event_type='im.message', scope=scope, subject=native_id,
                    occurred_at=native_timestamp(native_id if thread_scoped else ctx.get('native_event_time')),
                    payload={**projection, 'actor': actor},
                    # A routed message ID refers only to the already visible
                    # group/thread, not to actor privileges or private content.
                    public_payload=projection)
    return None
