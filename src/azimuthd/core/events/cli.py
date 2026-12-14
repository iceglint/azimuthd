from azimuthd.tools.environment import env_value
import json
import os
from contextlib import ExitStack


def register(sub):
    actions = sub.add_parser("events").add_subparsers(dest="action", required=True)
    for name in ("publish", "subscriptions", "subscribe", "cancel", "schemas"):
        p = actions.add_parser(name)
        backend = p.add_mutually_exclusive_group(required=name != "schemas")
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
        elif name == "subscribe":
            p.add_argument("--spec", required=True, type=json.loads)
        elif name == "cancel":
            p.add_argument("subscription_id")
        p.set_defaults(handler=_command)


def _command(args):
    from .sdk import EVENT_TYPES, EventClient

    if args.action == "schemas":
        from .http import Envelope

        return {"types": EVENT_TYPES, "envelope": Envelope.model_json_schema()}
    with ExitStack() as stack:
        if args.db:
            from ..store import Store

            store = Store(args.db)
            stack.callback(store.close)
            client = EventClient(
                store=store,
                session_id=args.session_id,
                source=getattr(args, "source", "local"),
            )
        else:
            from ..service_client import ServiceClient
            from ..task_identity import resolve_task_token

            emit = args.action == "publish"
            credential = (
                env_value("AZIMUTH_SERVICE_TOKEN")
                if emit
                else resolve_task_token(env_value("AZIMUTH_TASK_TOKEN"))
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
                    credential_header="X-Cortex-Service" if emit else "X-Cortex-Task",
                )
            )
        if args.action == "publish":
            return client.publish(
                args.type, args.subject, args.payload, event_id=args.event_id
            )
        if args.action == "subscribe":
            return client.subscribe(args.spec)
        if args.action == "cancel":
            return client.cancel(args.subscription_id)
        return client.subscriptions()
