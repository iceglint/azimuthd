"""QQ consumes the signed grant belonging to an explicit live task lease."""
from fastapi import HTTPException

from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.task_authority import live_grant_for
from azimuthd.core.edge.ports.contracts import Target


def authorize(store, token):
    if not token:
        raise HTTPException(401, detail='QQ task credential required')
    try:
        lease = store.lease(token)
        session = store.session(lease['session_id'])
        if session.target.platform != 'qq':
            raise PermissionError
        return lease, session, live_grant_for(store, session, context=lease)
    except (PermissionError, KeyError, TypeError, ValueError):
        raise HTTPException(403, detail='QQ task credential invalid or expired') from None


def field(group):
    return field_key(Target('qq', str(group)))


def permits_history(grant, group, target, alias=''):
    if group == target:
        return grant.allows('qq.history')
    if alias and grant.allows('qq.history.alias:' + alias):
        return grant.allows('qq.history')
    return grant.allows('cross_session', field(target)) and grant.allows('qq.history', field(target))


def authorize_control(host, request, action, *, group=None, manage=False):
    """Authenticate an explicit task or a registered local service before effects."""
    from azimuthd.core.authority.identity.service_auth import ServiceAuth, service_credential
    from azimuthd.core.authority.model import TaskAuthority
    from azimuthd.core.authority.task_authority import grant_for_task
    from azimuthd.core.edge.ports.contracts import Session

    token = request.headers.get('x-azimuth-task')
    credential = service_credential(request.headers)
    if token:
        _, _, grant = authorize(host.core, token)
    elif credential:
        try:
            identity = ServiceAuth(host.root).authenticate(
                credential, request.client.host if request.client else None)
            runtime = host.runtimes.get(str(group)) if group else None
            if group and runtime is None:
                raise PermissionError
            target = Target('qq', str(group) if group else '*')
            workspace = str(runtime.config.bindings[str(group)].workspace) if runtime else str(host.root['state_dir'])
            audience = runtime.route['access'] if runtime else 'private'
            sid = 'companion:' + identity.name
            session = Session(sid, target, workspace, config={'access': audience})
            task = TaskAuthority(sid, 'service:' + identity.name, field_key(target), sid)
            grant = grant_for_task(host.core, session, task, routes=host.routes)
        except PermissionError:
            raise HTTPException(403, detail='QQ service credential or target denied') from None
    else:
        raise HTTPException(401, detail='QQ task or service credential required')
    target_field = field(group) if group else None
    if not grant.allows(action, target_field) or (manage and not grant.manages(target_field or '*')):
        raise HTTPException(403, detail='QQ operation is not permitted by this turn')
    return grant
