"""Local text ingress, deterministic harness and terminal Outbox provider."""
from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sys
import time

from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.edge.ports.platform_registry import PlatformAdapter

MOCK = PlatformAdapter('mock')
CHANNEL = 'local'


class TerminalProvider:
    def __init__(self, stream):
        self.stream = stream

    async def inspect(self, target, part, key, receipt):
        return receipt if receipt.get('confirmed') else None

    async def send(self, target, part, key, receipt, checkpoint):
        body = part.text or part.path
        if self.stream is not None:
            print(body, file=self.stream, flush=True)
        return {'confirmed': True, 'message_id': key, 'transport': 'terminal', 'text': body}

    async def close(self):
        pass


def bind(store, table, config, override):
    from azimuthd.core.edge.ports.harness_registry import get as harness_adapter

    platform = next((name for name in ('mock', 'cli') if table.route(name, CHANNEL)), None)
    if platform is None:
        raise ValueError('no enabled mock or cli local route; select one in cortexctl init')
    target = Target(platform, CHANNEL)
    route, defaults = table.route(platform, CHANNEL), table.defaults
    unified = table.data['schema_version'] == 3
    if unified:
        from azimuthd.core.policy.models.model_roles import as_choice
        from azimuthd.core.policy.models.model_selection import apply_choice, bind_choice, legacy_binding
        proposed, _, _ = table.model(platform, CHANNEL)
        harness = override or proposed['harness']
    else:
        harness = (override or route.get('preferred_harness') or defaults.get('preferred_harness')
                   or config.get('preferred_harness') or 'mock')
    adapter = harness_adapter(harness)
    if adapter is None or getattr(adapter, 'prepare_local', None) is None:
        raise ValueError(f'chat does not support {harness} in local mode')
    session_id = f'{platform}:{CHANNEL}'
    try:
        previous = store.session(session_id)
    except KeyError:
        previous = None
    workspace = str(Path(route['workspace']).expanduser().resolve())
    native = (previous.native_session_id
              if previous and previous.workspace == workspace and previous.harness == harness else None)
    cfg = {**{k: config[k] for k in ('profile_preferences_file', 'team_id', 'owner_user_id', 'state_dir', 'data_dir',
                                            'harnesses', 'custom_providers', 'environment') if k in config},
           **defaults, **route}
    cfg.pop('policy_packs', None)
    policy = table.session_policy(platform, CHANNEL)
    cfg.update(policy)
    from azimuthd.core.policy.routes.routes import sync_preferred_agy_account
    sync_preferred_agy_account(cfg, policy)
    session = Session(session_id, target, workspace, harness, native, cfg)
    if unified:
        binding = legacy_binding(previous) if (not override and previous and previous.workspace == workspace) else None
        spec, source, role = table.model(platform, CHANNEL, binding=binding, override=f'{override}/default' if override else None)
        choice = as_choice(spec, source, role)
        session = apply_choice(bind_choice(session, choice, pinned=bool(override or (binding or {}).get('pinned'))), choice)
    from azimuthd.core.edge.ports.harness_registry import runtime_credentials
    credentials = runtime_credentials()
    session.config['providers'] = credentials.definitions(config)
    if previous and previous.workspace == workspace:
        for field in ('_credential_account', 'native_sessions'):
            if field in previous.config:
                session.config[field] = previous.config[field]
    try:
        session = credentials.mount_session(session)
    except CortexError as exc:
        raise ValueError(exc.detail or exc.code) from None
    store.put_session(session)
    return store.session(session.session_id)


async def turn(store, table, config, override, text, stream=None, *, observe_plan=None):
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.edge.ports.harness_registry import get as harness_adapter
    from azimuthd.core.cognition.projection.prompts import build_plan_sync
    from azimuthd.core.edge.ports.wire import uid

    session = bind(store, table, config, override)
    if store.active_turn(session.session_id):
        raise ValueError('a local turn is already active in this state directory')
    actor = table.root[f'{session.target.platform}_owner_user_id']
    adapter = harness_adapter(session.harness)
    from azimuthd.core.edge.ports.harness_registry import create_session_runner
    part = Part('text', text=text)
    store.ingest(session.session_id, uid(), (part,), target=session.target, actor=actor)
    from azimuthd.core.host.composition.worker_inputs import WorkerInputs
    inputs = WorkerInputs(store)
    box = inputs.open_turn(session.session_id)
    if not box:
        raise RuntimeError('local input could not be claimed')

    async def emit(event):
        if event.kind == 'started' and event.native_session_id and event.data.get('credential_account'):
            store.bind_harness(session.session_id, event.data.get('harness', runtime.harness),
                               event.native_session_id, runtime=event.data)
        if event.kind == 'consumed':
            inputs.confirm_consumption(box.turn_id, event.item_ids)

    harness = None
    try:
        grant = grant_for(store, session, turn_id=box.turn_id)
        projected = replace(session, config={**session.config, 'turn_grant': grant.to_dict()})
        plan = build_plan_sync(projected, actor=actor)
        if observe_plan is not None:
            observe_plan(plan)
        runtime = adapter.prepare_local(replace(projected, config={
            **config, **projected.config, 'prompt_plan': plan.to_dict()}))
        harness = create_session_runner(runtime)
        result = await harness.run(runtime, box, emit)
        delivery_id = Egress(store).finish(box.turn_id, result)
    except CortexError as exc:
        store.fail_turn(box.turn_id, exc.to_dict(), unknown=exc.uncertain)
        raise RuntimeError(str(exc)) from exc
    except (Exception, asyncio.CancelledError) as exc:
        store.fail_turn(box.turn_id, {'code': 'local_turn_failed', 'detail': str(exc)},
                        unknown=getattr(adapter, 'local_failure_uncertain', True))
        raise
    finally:
        if harness is not None:
            await harness.close()

    if not delivery_id:
        return dict(ok=True, harness=session.harness, turn_id=box.turn_id, delivery_id=None, text='', receipts=[])
    outbox = Delivery(store, {p: TerminalProvider(stream) for p in ('mock', 'cli')})
    # Limit this runner to local destinations, even when the deployment also owns
    # an IM Outbox worker. Delivery.once still performs the regular wire/receipt path.
    found = outbox.providers
    while store.delivery(delivery_id)['state'] == 'pending':
        from azimuthd.core.custody.inbox.surface_ledger import ready_delivery_target
        head = ready_delivery_target(store, time.time())
        if head is not None and json.loads(head)['platform'] not in found:
            raise RuntimeError('the shared Outbox has an earlier IM delivery; use a dedicated local data directory')
        if not await outbox.once():
            break
    row = store.delivery(delivery_id)
    return dict(ok=row['state'] == 'delivered', harness=session.harness, turn_id=box.turn_id,
                delivery_id=delivery_id, text='\n'.join(p['text'] or p['path'] for p in row['parts']),
                receipts=[r['receipt'] for r in row['receipts']])


def chat(args):
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.host.lifecycle.onboarding import _read, config_path, runtime_paths
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.core.host.composition.configuration import open_store

    path = config_path(args.config)
    config = _read(path)
    data, routes, _ = runtime_paths(path, config)
    db = path.parent / (config.get('db') or config.get('db_path') or data / 'core.sqlite3')
    db = getattr(args, 'probe_db', None) or db
    if not routes.is_file():
        raise FileNotFoundError(routes)
    with closing(open_store({'db_path': db})) as store, Delivery(store, {}).owner():
        # Only the installation's terminal entry supplies this native identity.
        # A route or an old persisted session cannot choose its speaker.
        identity = config.get('owner_user_id') or 'local'
        table = RouteTable(routes, store=store, root={
            'cli_owner_user_id': identity, 'mock_owner_user_id': identity, **config})
        if args.once is not None:
            result = asyncio.run(turn(store, table, config, args.harness, args.once,
                                      observe_plan=getattr(args, 'observe_plan', None)))
            return result if args.json or not result['ok'] else result['text']
        for line in sys.stdin:
            if not (line := line.rstrip('\r\n')).strip():
                continue
            result = asyncio.run(turn(store, table, config, args.harness, line, None if args.json else sys.stdout))
            if args.json or not result['ok']:
                print(json.dumps(result, ensure_ascii=False), flush=True)
            if not result['ok']:
                raise SystemExit(1)
    return None


def register(sub):
    parser = sub.add_parser('chat', help='Run a local text turn through Cortex')
    parser.add_argument('--config', type=Path)
    parser.add_argument('--once')
    parser.add_argument('--harness')
    parser.add_argument('--json', action='store_true')
    parser.set_defaults(handler=chat)


def _route_migration(action, *args):
    from azimuthd.surfaces.legacy_route_migration import legacy_warnings, migrate_command

    return (migrate_command if action == 'migrate_legacy_routes' else legacy_warnings)(*args)


def verify_projection(_, config, probe_db, observe_plan):
    from types import SimpleNamespace
    return chat(SimpleNamespace(config=config, harness='mock', once='onboarding smoke',
                                json=True, observe_plan=observe_plan, probe_db=probe_db))


CLI = PlatformAdapter("cli", behaviors={
    "register_commands": lambda _, sub: register(sub),
    "verify_projection": verify_projection,
    "migrate_legacy_routes": _route_migration,
    "legacy_route_warnings": _route_migration,
})
