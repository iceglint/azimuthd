"""Task subscriptions and service-authenticated fact publication."""
from json import loads as json_load

from fastapi import Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, ValidationError

from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.authority.grant import Audience
from azimuthd.core.events.ownership import allows, audience, current_grant
from azimuthd.core.events.bus import publish
from azimuthd.core.events.bus.points import WaitpointCreate
from azimuthd.core.events.bus.subscriptions import cancel, change, current_session, domain, list_subscriptions
from azimuthd.core.exposure.discovery import route_disclosure

TASK_HEADER = 'X-Azimuth-Task'
_BARRIER = 'events.barrier'
_SUBSCRIPTION = 'events.subscribe'
_SUBSCRIPTION_ROUTES = (('read', _SUBSCRIPTION), ('read', _BARRIER))


class Envelope(BaseModel):
    model_config = ConfigDict(extra='forbid')
    event_id: str
    type: str
    subject: str
    payload: dict
    occurred_at: float | None = None


def _task_binding(store, ctx):
    from azimuthd.core.authority.task_authority import context_task
    if task := context_task(store, ctx):
        return dict(task_authority_id=task.task_id)
    return {}


class Resolution(Envelope):
    monitor_instance: dict | None = None


class Emission(Resolution):
    waitpoint_id: str | None = None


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
    if event['type'] == 'cancel.requested':
        raise code(403, 'event_type_not_allowed')
    if event['type'].startswith(('session.','job.')) or event['type']=='decision.resolved':
        raise code(403,'waitpoint_required')
    scope = Target(**policy['scope']) if 'scope' in policy else None
    public_payload = None
    if scope is not None and 'public_fields' in policy:
        public_payload = {key: value for key, value in event['payload'].items()
                          if key in policy['public_fields'] and (value is None or type(value) in (str, int, float, bool))}
    return {**event, 'source': principal.name, 'scope': scope, 'public_payload': public_payload}


def event_error(exc):
    return code(409 if str(exc) in ('event_identity_conflict', 'request_key_conflict') else 422, str(exc))


def mount(app, store, *, service_principal, lease, permitted, bindings=None, service_app=None,
          service_context=None):
    if service_app is None:
        service_app = app
    from azimuthd.core.events.bus import points
    from azimuthd.core.events.bus.wait import wait, poll
    from fastapi.responses import JSONResponse

    def resolved(key,body,**auth):
        try:
            return JSONResponse(points.resolve(store,key,**body,**auth))
        except KeyError as exc:
            raise code(404,'waitpoint_not_found') from exc
        except ValueError as exc:
            raise event_error(exc) from exc

    @service_app.post('/cortex/v1/waitpoints/{key}/resolve')
    async def callback(key:str,body:Resolution,x_callback_token:str|None=Header(None)):
        return resolved(key,body.model_dump(),token=x_callback_token)

    @service_app.get('/cortex/v1/jobs/local/{key}/cancel')
    async def local_cancel(key: str, x_callback_token: str | None = Header(None)):
        import hmac
        point = store.db.execute("SELECT * FROM event_waitpoints WHERE waitpoint_id=? AND kind='job'",
                                 (key,)).fetchone()
        if not point or not x_callback_token or not hmac.compare_digest(point['token_hash'], points.digest(x_callback_token)):
            raise code(404, 'waitpoint_not_found')
        requests = store.db.execute("""SELECT e.* FROM events e JOIN event_matches m USING(source,event_id)
            WHERE e.source='cortex.cancel' AND e.type='cancel.requested' AND e.waitpoint_id=?
              AND m.subscription='@cancel' AND m.state='control_pending'""", (key,)).fetchall()
        from azimuthd.core.events.bus.runs import _cancel_authorized
        requested = point['state'] == 'open' and any(_cancel_authorized(
            store, e['owner_sid'], point['owner_session_id'], parent_run=json_load(e['payload'])['parent_run'],
            point=key) for e in requests)
        return {'requested': requested}

    @service_app.post('/cortex/v1/events', status_code=202)
    async def emit(body: Emission, request: Request):
        if service_context is None:
            raise code(503, 'event_service_unavailable')
        principal = service_principal(request)
        policy = principal.config.get('events', {}).get(body.type)
        if policy is None or 'emit' not in policy.get('via', ('emit',)):
            raise code(403, 'event_type_not_allowed')
        destination = Target(**policy['scope']) if 'scope' in policy else None
        raw = body.model_dump(exclude={'waitpoint_id'})
        if body.waitpoint_id:
            point = store.db.execute("SELECT owner_session_id,allowed_publisher FROM event_waitpoints WHERE waitpoint_id=?",
                                     (body.waitpoint_id,)).fetchone()
            if not point or point['allowed_publisher'] != principal.name:
                raise code(404, 'waitpoint_not_found')
            try:
                destination = current_session(store, point[0]).target
            except KeyError as exc:
                raise code(404, 'waitpoint_not_found') from exc
        else:
            raw.pop('monitor_instance')
            original = fact(principal, raw, 'emit')
        # Service scope is granted at the same host admission as other surfaces.
        configured = principal.config.get('default_target')
        target = Target(**configured) if configured else destination or Target('service', principal.name)
        try:
            with store.tx():
                service_context(principal, default_target=target, action='events.publish', target=destination)
                if body.waitpoint_id:
                    return resolved(body.waitpoint_id, raw, publisher=principal.name)
                receipt = publish(store, **original)
        except ValueError as exc:
            raise event_error(exc) from exc
        return {field: receipt[field] for field in ('source', 'event_id', 'replayed')}

    def bound_grant(ctx, route):
        try:
            grant = current_grant(store, route, context=ctx)
        except (KeyError, PermissionError) as exc:
            raise code(403, 'task_grant_unavailable') from exc
        if grant.audience != audience(route):
            raise code(403, 'route_changed')
        return grant

    async def owner(token):
        ctx = lease(token)
        try:
            route = current_session(store, ctx['session_id'])
        except KeyError as exc:
            raise code(403, 'task_context_access') from exc
        grant = bound_grant(ctx, route)
        await permitted(ctx, route.target, 'read', session_id=route.session_id)
        return ctx, route, grant

    async def destination(ctx, route, sid, grant, action):
        if sid is None or sid == route.session_id:
            session = route
        elif isinstance(sid, str):
            try:
                session = current_session(store, sid)
            except KeyError:
                session = bindings.by_id(sid) if bindings and grant.audience != Audience.PUBLIC else None
        else:
            session = None
        if not session or (grant.audience == Audience.PUBLIC and session.session_id != route.session_id):
            raise code(404, 'subscription_target_not_found')
        try:
            await permitted(ctx, session.target, action, session_id=session.session_id)
        except HTTPException as exc:
            if grant.audience == Audience.PUBLIC:
                raise code(404, 'subscription_target_not_found') from exc
            raise
        return session

    @app.get('/cortex/v1/subscriptions')
    @route_disclosure(*_SUBSCRIPTION_ROUTES)
    async def list_(x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        from azimuthd.core.authority.task_authority import context_task
        ctx, route, grant = await owner(x_azimuth_task)
        return {'scope': dict(zip(('platform', 'channel'), domain(route.target))),
                'subscriptions': list_subscriptions(store, route, caller_task=context_task(store, ctx),
                                                    grant=grant, enforce_creator=True)}

    @app.get('/cortex/v1/subscriptions/{subscription_id}')
    @route_disclosure(*_SUBSCRIPTION_ROUTES)
    async def get_(subscription_id: str, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        from azimuthd.core.authority.task_authority import context_task
        ctx, route, grant = await owner(x_azimuth_task)
        records = list_subscriptions(store, route, subscription_id, caller_task=context_task(store, ctx),
                                     grant=grant, enforce_creator=True)
        if not records:
            raise code(404, 'subscription_not_found')
        return records[0]

    async def write(body, token, subscription_id=None):
        ctx, route, grant = await owner(token)
        binding = _task_binding(store, ctx)
        if body.get('wait_key') is not None and not binding:
            raise code(403, 'task_authority_unavailable')
        sid = body.get('session_id')
        if subscription_id is not None:
            from azimuthd.core.authority.task_authority import context_task
            prior = list_subscriptions(store, route, subscription_id, caller_task=context_task(store, ctx),
                                       grant=grant, enforce_creator=True)
            if not prior:
                raise code(404, 'subscription_not_found')
            if sid is None:
                sid = prior[0]['session_id']
        try:
            from azimuthd.core.events.bus.barrier import normalize
            _, _, fields = normalize(body, sid or route.session_id)
            action = _BARRIER if fields['barrier'] else _SUBSCRIPTION
            target = await destination(ctx, route, sid, grant, action)
            with store.tx():
                return change(store, route, target, body, subscription_id=subscription_id, task_turn=ctx['task_id'],
                              grant=bound_grant(ctx, current_session(store, route.session_id)),
                              enforce_creator=True, **binding)
        except KeyError as exc:
            raise code(404, 'subscription_not_found') from exc
        except PermissionError as exc:
            raise code(404, 'subscription_target_not_found') from exc
        except ValueError as exc:
            raise event_error(exc) from exc

    @app.post('/cortex/v1/subscriptions', status_code=201)
    @route_disclosure(*_SUBSCRIPTION_ROUTES)
    async def create_(body: dict, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        return await write(body, x_azimuth_task)

    @app.put('/cortex/v1/subscriptions/{subscription_id}')
    @route_disclosure(*_SUBSCRIPTION_ROUTES)
    async def update_(subscription_id: str, body: dict, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        return await write(body, x_azimuth_task, subscription_id)

    @app.delete('/cortex/v1/subscriptions/{subscription_id}')
    @route_disclosure(*_SUBSCRIPTION_ROUTES)
    async def cancel_(subscription_id: str, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        ctx, route, grant = await owner(x_azimuth_task)
        try:
            return cancel(store, route, subscription_id, grant=grant, enforce_creator=True, **_task_binding(store, ctx))
        except KeyError as exc:
            raise code(404, 'subscription_not_found') from exc

    @app.post('/cortex/v1/waitpoints')
    @route_disclosure(('read', 'events.waitpoint'))
    async def open_point(body: WaitpointCreate, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        ctx, route, grant = await owner(x_azimuth_task)
        try:
            return points.create(store, route, **body.model_dump(), grant=grant,
                                 **_task_binding(store, ctx))
        except (PermissionError,KeyError) as exc:
            raise code(403,'waitpoint_not_allowed') from exc
        except (TypeError,ValueError) as exc:
            raise code(422,'invalid_waitpoint') from exc

    @app.post('/cortex/v1/waitpoints/external', status_code=201)
    @route_disclosure(('read', 'events.waitpoint'))
    async def register_external(body: dict, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        ctx, route, grant = await owner(x_azimuth_task)
        try:
            return points.open_external(store, route, body, grant=grant, **_task_binding(store, ctx))
        except PermissionError:
            raise code(403,'waitpoint_not_allowed') from None
        except ValueError as exc:
            raise code(422,str(exc)) from None
        except TypeError:
            raise code(422,'invalid_external_descriptor') from None

    @app.post('/cortex/v1/jobs/local', status_code=201)
    @route_disclosure(('read', 'events.waitpoint', 'jobs.register'))
    async def register_job(body: dict, x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        from azimuthd.core.events.bus.job_monitor import register_local
        ctx, route, grant = await owner(x_azimuth_task)
        try:
            return register_local(store, route, ctx['task_id'], body, grant=grant, **_task_binding(store, ctx))
        except PermissionError:
            raise code(403, 'job_registration_not_allowed') from None
        except (ValueError, TypeError) as exc:
            raise event_error(exc) from exc

    @app.get('/cortex/v1/events/capabilities')
    @route_disclosure(('read',))
    async def capabilities(x_azimuth_task: str | None = Header(None, alias=TASK_HEADER)):
        _, route, grant = await owner(x_azimuth_task)
        enabled = allows(grant, _BARRIER, route)
        return {'event_completion':1 if enabled else 0}

    @app.get('/cortex/v1/events/health')
    @route_disclosure(('read', 'events.health'))
    async def health(x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        from azimuthd.core.authority.task_authority import context_task
        ctx, route, grant = await owner(x_azimuth_task)
        try:
            return points.health(store, route, caller_task=context_task(store,ctx), grant=grant, enforce_creator=True)
        except PermissionError as exc:
            raise code(403,'event_health_not_allowed') from exc

    @app.get('/cortex/v1/events/read_ref')
    @route_disclosure(('read',))
    async def read_ref(source:str,event_id:str,x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        ctx, route, grant = await owner(x_azimuth_task)
        try:
            return points.read_ref(store, route, source, event_id, reader_turn=ctx['task_id'], grant=grant)
        except KeyError as exc:
            raise code(404,'event_not_found') from exc

    @app.post('/cortex/v1/events/wait')
    @route_disclosure(('read', _BARRIER))
    async def waiter(body:dict,x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        ctx, route, grant = await owner(x_azimuth_task)
        if not allows(grant, _BARRIER, route):
            raise code(403, 'subscription_not_allowed')
        async def refresh():
            _, current, current_grant = await owner(x_azimuth_task)
            if current.session_id != route.session_id or current_grant != grant:
                raise code(403,'route_changed')
        try:
            return await wait(store, route, body, refresh, grant=grant, **_task_binding(store, ctx))
        except ValueError as exc:
            raise event_error(exc) from exc
        except PermissionError as exc:
            raise code(403,'subscription_target_not_found') from exc

    @app.post('/cortex/v1/events/ack')
    @route_disclosure(('read', _BARRIER))
    async def ack(body:dict,x_azimuth_task:str|None=Header(None, alias=TASK_HEADER)):
        ctx, route, grant = await owner(x_azimuth_task)
        if not allows(grant, _BARRIER, route):
            raise code(403, 'subscription_not_allowed')
        try:
            return poll(store, route, body.get('subscription_id'), body.get('claim_generation'),
                        ack=True, **_task_binding(store, ctx))
        except ValueError as exc:
            raise event_error(exc) from exc
