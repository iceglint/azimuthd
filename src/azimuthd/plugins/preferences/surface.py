"""Task-bound preference operations for authenticated native surfaces."""
from __future__ import annotations

import argparse
from dataclasses import replace
import json
from pathlib import Path
import time

from fastapi import APIRouter, Header, HTTPException
from starlette.concurrency import run_in_threadpool

from . import profiles
from .context import management_view, restricted


def _unavailable():
    return HTTPException(404, detail={'code': 'preference_unavailable'})


def _binding(store, session, context):
    from azimuthd.core.managed_actions import private_prompt_unavailable, prompt_route_configs
    from azimuthd.core.prompts import is_isolated_review, _minimal_context
    from azimuthd.core.update.im_commands import owner

    table = getattr(store, 'event_route_table', None)
    configs = prompt_route_configs(table, session.target)
    if (private_prompt_unavailable(*configs) or any(cfg.get('isolated_context') for cfg in configs)
            or 'origin_lease' in context['context']):
        raise _unavailable()
    if configs:
        session = replace(session, config={**session.config, **configs[-2]})
    if (restricted(session) or context['context'].get('public')
            or session.config.get('isolated_context') or _minimal_context(session.config)
            or is_isolated_review(session)):
        raise _unavailable()
    tid, sid = context['task_id'], session.session_id
    turn = store.active_turn(sid)
    if not turn or turn['turn_id'] != tid:
        raise _unavailable()
    if turn['target']:
        from dataclasses import asdict
        if json.loads(turn['target']) != asdict(session.target):
            raise _unavailable()
    rows = store.admitted_turn_principals(sid, tid)
    actors = set()
    for row in rows:
        facts = json.loads(row['source_context'] or '{}')
        if (row['kind'] == 'user' and facts.get('actor_role') == 'owner'
                and owner(session.config, row['actor'], platform=session.target.platform)):
            actors.add(row['actor'])
        elif row['kind'] == 'c2c' and facts.get('c2c_provenance') == 'owner':
            actors.add(None)
        else:
            raise _unavailable()
    if len(actors) != 1:
        raise _unavailable()
    projection = json.loads(turn['context_decision'] or '{}').get('preference_read')
    if not projection:
        raise _unavailable()
    return session, next(iter(actors)), projection


def _select(session, actor, offered, key, revision):
    from azimuthd.core.prompts import effective_role
    from azimuthd.core.instructions.policy_packs import capability_facts
    try:
        pack = management_view(session, actor)
    except Exception:
        raise _unavailable() from None
    binding = profiles._digest([session.config['profile_preferences_file'], pack['channel_id'],
                                pack['team_id'], pack['owner_user_id']])
    if pack.get('isolated_context') or binding != offered['binding']:
        raise _unavailable()
    candidates = []
    for layer, block in profiles.visible_blocks(pack, role=effective_role(session),
                                                gates=capability_facts(session, owner=True), index=True):
        full = profiles.scope_key(layer, block['id'])
        metric_key = profiles.projection_key(full)
        if (key in (full, block['id']) and metric_key in offered['rules']
                and block.get('tier', 'hot') == offered['rules'][metric_key]):
            candidates.append((full, block, metric_key))
    if len(candidates) != 1:
        raise _unavailable()
    full, block, metric_key = candidates[0]
    if revision != pack['revision'] or revision != offered['revision']:
        return None, metric_key
    return {'key': full, 'revision': revision, 'text': block['text'], 'complete': True}, metric_key


def router(services):
    app = APIRouter()
    store, lease = services.store, services.lease

    @app.post('/cortex/v1/preferences/read')
    async def preference_read(body: dict, x_cortex_task: str | None = Header(None)):
        context = lease(x_cortex_task)
        session = store.session(context['session_id'])
        session, actor, offered = _binding(store, session, context)
        key, revision = body.get('key'), body.get('revision')
        if (set(body) != {'key', 'revision'} or not isinstance(key, str) or not key
                or type(revision) is not int):
            raise HTTPException(422, detail={'code': 'invalid_preference_read'})
        start = time.monotonic()
        result, label = await run_in_threadpool(_select, session, actor, offered, key, revision)
        # Recheck the lease and current authority after the file read.
        current, current_actor, latest = _binding(store, store.session(context['session_id']), lease(x_cortex_task))
        if (current != session or current_actor != actor
                or any(latest[name] != offered[name] for name in ('binding', 'revision', 'rules'))):
            raise _unavailable()
        if latest['rules'].get(label) == 'index':
            try:
                latest['attempts'].setdefault(label, 1)
                if result:
                    latest['successes'].setdefault(label, {'ms': round((time.monotonic()-start)*1000, 3),
                                                           'bytes': len(result['text'].encode())})
                store.annotate_context_decision(context['task_id'], {'preference_read': latest})
            except Exception:
                pass  # Measurement cannot turn an authorized read into a failure.
        if result is None:
            raise HTTPException(409, detail={'code': 'preference_projection_changed'})
        return result

    @app.post('/cortex/v1/preferences')
    async def preferences(body: dict, x_cortex_task: str | None = Header(None)):
        from azimuthd.core.managed_actions import turn_identity
        from .cli import register

        context = lease(x_cortex_task)
        session = store.session(context['session_id'])
        origin, subject = turn_identity(store, session, context['task_id'])
        if session.target.platform != 'surface' or origin != 'owner':
            raise HTTPException(403, detail={'code': 'preference_owner_required'})
        root = session.config.get('profile_preferences_file')
        if not root:
            raise HTTPException(503, detail={'code': 'preference_store_unconfigured'})
        action = body.get('action', 'list')
        fields = {'action', 'scope', 'query', 'key', 'text', 'layer', 'target', 'why', 'to', 'limit', 'projection_json'}
        if set(body) - fields or action not in {'list', 'show', 'history', 'set', 'remove', 'rollback'}:
            raise HTTPException(422, detail={'code': 'invalid_preference_operation'})
        argv = ['pref', '--root', str(Path(root)), '--json', action]
        if action == 'show':
            argv.append(str(body.get('query', '')))
        for key in ('scope', 'key', 'text', 'layer', 'target', 'why', 'to', 'limit', 'projection_json'):
            if key in body:
                argv.extend(['--' + key.replace('_', '-'),
                             json.dumps(body[key]) if key == 'projection_json' else str(body[key])])
        if action in {'set', 'remove', 'rollback'}:
            argv.extend(['--actor', subject, '--source', 'backend'])
        parser = argparse.ArgumentParser(exit_on_error=False)
        register(parser.add_subparsers(dest='command', required=True))
        try:
            args = parser.parse_args(argv)
            return await run_in_threadpool(args.handler, args)
        except (SystemExit, argparse.ArgumentError, ValueError, KeyError) as error:
            raise HTTPException(422, detail={'code': 'invalid_preference_operation'}) from error

    return app
