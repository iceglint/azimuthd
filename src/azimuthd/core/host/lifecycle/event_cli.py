from azimuthd.tools.process.environment import env_value
import json
import os
from contextlib import ExitStack


def register(sub):
    audit=sub.add_parser("wakeups").add_subparsers(dest="action",required=True).add_parser("audit-zombies")
    audit.add_argument("--db",required=True)
    audit.set_defaults(handler=_audit,json=True)
    actions = sub.add_parser("events").add_subparsers(dest="action", required=True)
    for name in ("publish", "subscriptions", "subscribe", "cancel", "schemas","health","wait","ack","waitpoint","read-ref"):
        p = actions.add_parser(name)
        backend = p.add_mutually_exclusive_group(required=name == "publish")
        backend.add_argument("--db")
        backend.add_argument("--api-url")
        p.add_argument("--session-id")
        p.add_argument("--json", action="store_true")
        if name == "publish":
            p.add_argument("--source", default="local")
            p.add_argument("--type", required=True)
            p.add_argument("--subject", required=True)
            p.add_argument("--payload", type=json.loads, default={})
            p.add_argument("--event-id")
        elif name in ("subscribe","waitpoint","wait","ack","read-ref"):
            p.add_argument("--spec", required=True, type=json.loads)
        elif name == "cancel":
            p.add_argument("subscription_id")
        p.set_defaults(handler=_command)


def _command(args):
    from azimuthd.core.events.bus.sdk import EVENT_TYPES, EventClient

    if not args.db and args.action not in ('publish', 'schemas'):
        from functools import partial
        from azimuthd.core.host.lifecycle.task_cli import event_request, get_result, segment, TaskError
        base = args.api_url or os.environ.get('AZIMUTH_TASK_API_URL') or 'http://127.0.0.1:18184'
        _request = partial(get_result, base=base, token=None)
        def request(*a, **kw):
            try:
                return _request(*a, **kw)
            except TaskError as exc:
                raise ValueError(exc.data['detail']) from None
        if args.action in ('health','wait','ack','waitpoint','read-ref'):
            return event_request(request,args.action,getattr(args,'spec',{}))
        path = '/v1/subscriptions'
        if args.action == 'subscribe':
            return request(path, method='POST', body=args.spec)
        if args.action == 'cancel':
            return request(path + '/' + segment(args.subscription_id), method='DELETE')
        return request(path)

    if args.action == "schemas":
        from azimuthd.core.events.bus.http import Envelope

        return {"types": EVENT_TYPES, "envelope": Envelope.model_json_schema()}
    with ExitStack() as stack:
        if args.db:
            from azimuthd.core.host.composition.ledger import Store

            store = Store(args.db)
            stack.callback(store.close)
            client = EventClient(
                store=store,
                session_id=args.session_id,
                source=getattr(args, "source", "local"),
            )
        else:
            from azimuthd.core.edge.http.service_client import ServiceClient
            from azimuthd.core.authority.identity.task_identity import resolve_task_token

            emit = args.action == "publish"
            credential = (
                env_value("AZIMUTH_SERVICE_TOKEN")
                if emit
                else resolve_task_token(os.environ.get("AZIMUTH_TASK_TOKEN"))
            )
            if not credential:
                raise ValueError(
                    "missing service credential" if emit else "missing task credential"
                )
            client = EventClient(
                transport=ServiceClient(
                    None,
                    api_url=args.api_url,
                    credential=credential,
                    credential_header="X-Azimuth-Service" if emit else "X-Azimuth-Task",
                )
            )
        if args.action in ('health','wait','ack','waitpoint','read-ref'):
            return _control(client,args.action,getattr(args,'spec',{}))
        if args.action == "publish":
            return client.publish(
                args.type, args.subject, args.payload, event_id=args.event_id
            )
        if args.action == "subscribe":
            return client.subscribe(args.spec)
        if args.action == "cancel":
            return client.cancel(args.subscription_id)
        return client.subscriptions()


def _audit(args):
    from pathlib import Path
    import sqlite3
    from contextlib import closing
    with closing(sqlite3.connect(Path(args.db).resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.row_factory=sqlite3.Row
        return [dict(r) for r in db.execute("""SELECT wakeup_id,session_id,request_key,state,updated_at,
            json_extract(runtime_state,'$.uncertainty_since') AS uncertain_since,
            json_extract(runtime_state,'$.review_required') AS review_required FROM wakeups
            WHERE state='quarantined' OR (state='armed' AND (uncertain_since IS NOT NULL
            OR json_extract(runtime_state,'$.reattached.state')='observer_lost'))""")]


def _control(client,action,spec):
    import asyncio
    from azimuthd.core.events.bus import points
    from azimuthd.core.events.bus.wait import wait, poll
    owner=client._owner()
    if action=='wait':
        return asyncio.run(wait(client.store,owner,spec))
    if action=='ack':
        return poll(client.store,owner,spec['subscription_id'],spec['claim_generation'],ack=True)
    if action=='waitpoint':
        return points.create(client.store, owner, **points.WaitpointCreate.model_validate(spec).model_dump())
    if action=='read-ref':
        return points.read_ref(client.store,owner,**spec)
    return points.health(client.store,owner)
