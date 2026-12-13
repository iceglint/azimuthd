"""Task subscriptions and service-authenticated fact publication."""
from dataclasses import replace

from fastapi import Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, ValidationError

from ..contracts import Target
from . import publish
from .subscriptions import cancel, change, current_session, domain, list_subscriptions


class Envelope(BaseModel):
    model_config = ConfigDict(extra='forbid')
    event_id: str
    type: str
    subject: str
    payload: dict
    occurred_at: float | None = None


def code(status, name):
    return HTTPException(status, detail={'code': name})


def fact(principal, raw, operation):
    try:
        event = Envelope.model_validate(raw).model_dump()
    except ValidationError as exc:
        raise code(422, 'invalid_event') from exc
    policy = principal.config.get('events', {}).get(event['type'])
    if policy is None or operation not in policy.get('via', ('emit',)):
        raise code(403, 'event_type_not_allowed')
    scope = Target(**policy['scope']) if 'scope' in policy else None
    public_payload = None
    if scope is not None and 'public_fields' in policy:
        public_payload = {key: value for key, value in event['payload'].items()
                          if key in policy['public_fields'] and (value is None or type(value) in (str, int, float, bool))}
    return {**event, 'source': principal.name, 'scope': scope, 'public_payload': public_payload}


def event_error(exc):
    return code(409 if str(exc) in ('event_identity_conflict', 'request_key_conflict') else 422, str(exc))


def mount(app, store, *, service_principal, lease, permitted, bindings=None):
    @app.post('/cortex/v1/events', status_code=202)
    async def emit(body: Envelope, request: Request):
        original = fact(service_principal(request), body.model_dump(), 'emit')
        try:
            receipt = publish(store, **original)
        except ValueError as exc:
            raise event_error(exc) from exc
        return {field: receipt[field] for field in ('source', 'event_id', 'replayed')}

    async def owner(token):
        ctx = lease(token)
        try:
            route = current_session(store, ctx['session_id'])
        except KeyError as exc:
            raise code(403, 'task_context_access') from exc
        if ctx['context'].get('public'):
            route = replace(route, config={**route.config, 'public': True})
        await permitted(ctx, route.target, 'read', session_id=route.session_id)
        return ctx, route

    async def destination(ctx, route, sid):
        if sid is None or sid == route.session_id:
            session = route
        elif isinstance(sid, str):
            try:
                session = current_session(store, sid)
            except KeyError:
                session = bindings.by_id(sid) if bindings and not route.config.get('public') else None
        else:
            session = None
        if not session or (route.config.get('public') and domain(route.target) != domain(session.target)):
            raise code(404, 'subscription_target_not_found')
        try:
            await permitted(ctx, session.target, 'send', session_id=session.session_id)
        except HTTPException as exc:
            if route.config.get('public'):
                raise code(404, 'subscription_target_not_found') from exc
            raise
        return session

    @app.get('/cortex/v1/subscriptions')
    async def list_(x_cortex_task: str | None = Header(None)):
        _, route = await owner(x_cortex_task)
        return {'scope': dict(zip(('platform', 'channel'), domain(route.target))),
                'subscriptions': list_subscriptions(store, route)}

    @app.get('/cortex/v1/subscriptions/{subscription_id}')
    async def get_(subscription_id: str, x_cortex_task: str | None = Header(None)):
        _, route = await owner(x_cortex_task)
        records = list_subscriptions(store, route, subscription_id)
        if not records:
            raise code(404, 'subscription_not_found')
        return records[0]

    async def write(body, token, subscription_id=None):
        ctx, route = await owner(token)
        await permitted(ctx, route.target, 'send', session_id=route.session_id)
        target = await destination(ctx, route, body.get('session_id'))
        try:
            return change(store, route, target, body, subscription_id=subscription_id)
        except KeyError as exc:
            raise code(404, 'subscription_not_found') from exc
        except PermissionError as exc:
            raise code(404, 'subscription_target_not_found') from exc
        except ValueError as exc:
            raise event_error(exc) from exc

    @app.post('/cortex/v1/subscriptions', status_code=201)
    async def create_(body: dict, x_cortex_task: str | None = Header(None)):
        return await write(body, x_cortex_task)

    @app.put('/cortex/v1/subscriptions/{subscription_id}')
    async def update_(subscription_id: str, body: dict, x_cortex_task: str | None = Header(None)):
        return await write(body, x_cortex_task, subscription_id)

    @app.delete('/cortex/v1/subscriptions/{subscription_id}')
    async def cancel_(subscription_id: str, x_cortex_task: str | None = Header(None)):
        ctx, route = await owner(x_cortex_task)
        await permitted(ctx, route.target, 'send', session_id=route.session_id)
        try:
            return cancel(store, route, subscription_id)
        except KeyError as exc:
            raise code(404, 'subscription_not_found') from exc
