"""Local text ingress, deterministic harness and terminal Outbox provider."""
from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sys
import time

from ..contracts import CortexError, Part, Session, Target
from ..platform_registry import PlatformAdapter

MOCK = PlatformAdapter('mock')
CLI = PlatformAdapter('cli')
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
    from ..harness_registry import get as harness_adapter

    platform = next((name for name in ('mock', 'cli') if table.route(name, CHANNEL)), None)
    if platform is None:
        raise ValueError('no enabled mock or cli local route; select one in cortexctl init')
    target = Target(platform, CHANNEL)
    route, defaults = table.route(platform, CHANNEL), table.defaults
    unified = table.data['schema_version'] == 3
    if unified:
        from cortex.model_roles import as_choice
        from cortex.model_selection import apply_choice, bind_choice, legacy_binding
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
    cfg = {**{k: config[k] for k in ('profile_preferences_file', 'team_id', 'owner_user_id') if k in config},
           **defaults, **route}
    cfg.pop('policy_packs', None)
    cfg.update(table.session_policy(platform, CHANNEL))
    session = Session(session_id, target, workspace, harness, native, cfg)
    if unified:
        binding = legacy_binding(previous) if (not override and previous and previous.workspace == workspace) else None
        spec, source, role = table.model(platform, CHANNEL, binding=binding, override=f'{override}/default' if override else None)
        choice = as_choice(spec, source, role)
        session = apply_choice(bind_choice(session, choice, pinned=bool(override or (binding or {}).get('pinned'))), choice)
    store.put_session(session)
    return store.session(session.session_id)


async def turn(store, table, config, override, text, stream=None):
    from ..egress import Delivery, Egress
    from ..harness_registry import get as harness_adapter
    from ..prompts import build_plan_sync
    from ..store import uid

    session = bind(store, table, config, override)
    if store.active_turn(session.session_id):
        raise ValueError('a local turn is already active in this state directory')
    actor = session.config.get('owner_user_id')
    plan = build_plan_sync(session, actor=actor)
    runtime = replace(session, config={**config, **session.config, 'prompt_plan': plan.to_dict()})
    adapter = harness_adapter(session.harness)
    runtime = adapter.prepare_local(runtime)
    harness = adapter.create()
    part = Part('text', text=text)
    store.ingest(session.session_id, uid(), (part,), target=session.target, actor=actor)
    box = store.take_box(session.session_id)
    if not box:
        raise RuntimeError('local input could not be claimed')

    async def emit(event):
        if event.kind == 'consumed':
            store.consumed(box.turn_id, event.item_ids)

    try:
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
        await harness.close()

    if not delivery_id:
        return dict(ok=True, harness=session.harness, turn_id=box.turn_id, delivery_id=None, text='', receipts=[])
    outbox = Delivery(store, {p: TerminalProvider(stream) for p in ('mock', 'cli')})
    # Limit this runner to local destinations, even when the deployment also owns
    # an IM Outbox worker. Delivery.once still performs the regular wire/receipt path.
    found = outbox.providers
    while store.delivery(delivery_id)['state'] == 'pending':
        head = store.db.execute(
            "SELECT target FROM deliveries WHERE state IN ('pending','retrying','delivery_unknown') "
            "AND due<=? ORDER BY due,created LIMIT 1", (time.time(),)
        ).fetchone()
        if head is not None and json.loads(head['target'])['platform'] not in found:
            raise RuntimeError('the shared Outbox has an earlier IM delivery; use a dedicated local data directory')
        if not await outbox.once():
            break
    row = store.delivery(delivery_id)
    return dict(ok=row['state'] == 'delivered', harness=session.harness, turn_id=box.turn_id,
                delivery_id=delivery_id, text='\n'.join(p['text'] or p['path'] for p in row['parts']),
                receipts=[r['receipt'] for r in row['receipts']])


def chat(args):
    from ..egress import Delivery
    from ..onboarding import _read, config_path, runtime_paths
    from ..routes import RouteTable
    from ..store import Store

    path = config_path(args.config)
    config = _read(path)
    data, routes, _ = runtime_paths(path, config)
    db = path.parent / (config.get('db') or config.get('db_path') or data / 'core.sqlite3')
    if not routes.is_file():
        raise FileNotFoundError(routes)
    with closing(Store(db)) as store, Delivery(store, {}).owner():
        table = RouteTable(routes, store=store, root=config)
        if args.once is not None:
            result = asyncio.run(turn(store, table, config, args.harness, args.once))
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
