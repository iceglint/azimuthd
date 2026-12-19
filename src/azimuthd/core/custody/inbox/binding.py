"""Resolve the durable session selected by a native ingress destination."""
from azimuthd.core.edge.ports.contracts import CortexError


def resolve_session(store, target, session_id=None, *, bindings=None):
    if session_id:
        session = store.session(session_id)
        if (session.target.platform, session.target.channel) != (target.platform, target.channel):
            raise CortexError('session_target_mismatch', category='routing')
        return session
    if bindings:
        value = bindings.resolve(target)
        if value:
            return value
    matches = store.sessions_at(target, durable=True)
    if len(matches) != 1:
        raise CortexError('session_route_not_unique', category='routing')
    return matches[0]
