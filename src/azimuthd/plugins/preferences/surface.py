"""Task-bound preference operations for authenticated native surfaces."""
from __future__ import annotations

import argparse
from dataclasses import replace
import json
from pathlib import Path
import time

from anyio import from_thread
from fastapi import APIRouter, Header, HTTPException
from starlette.concurrency import run_in_threadpool

from azimuthd.plugins.preferences import profiles
from azimuthd.plugins.preferences.context import legacy_profile_path, management_view, private_personalization, registry_config


def _unavailable():
    return HTTPException(404, detail={'code': 'preference_unavailable'})


def _authorized(store, context, *, action):
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.cognition.projection.instructions.policy_packs import sync_prompt_policy

    session = store.session(context['session_id'])
    if session is None:
        raise _unavailable()
    try:
        grant = grant_for(store, session, context=context)
    except PermissionError:
        raise HTTPException(403, detail={'code': 'preference_permission_denied'}) from None
    if not grant.allows(action):
        raise HTTPException(403, detail={'code': 'preference_permission_denied'})
    table = getattr(store, 'event_route_table', None)
    session = sync_prompt_policy(session, table)
    return replace(session, config={**session.config, 'turn_grant': grant.to_dict()}), grant


def _binding(store, context):
    from azimuthd.core.cognition.projection.prompts import is_isolated_review, _minimal_context

    session, grant = _authorized(store, context, action='preferences.read')
    from azimuthd.core.authority.grant import Audience
    from azimuthd.core.policy.routes.route_view import configured_field_access

    table = getattr(store, 'event_route_table', None)
    room = table.context_policy(session.target.platform, session.target.channel) if table else {}
    if (configured_field_access(room) != Audience.PRIVATE or room.get('disabled') or room.get('isolated_context')
            or configured_field_access(session.config) != Audience.PRIVATE):
        raise _unavailable()
    field = f'{session.target.platform}:{session.target.channel}'
    if (not grant.allows('preferences.read', field) or not legacy_profile_path(session.config)
            or not private_personalization(session) or _minimal_context(session.config)
            or is_isolated_review(session)):
        raise _unavailable()
    # The lease was validated by grant_for. Select this turn's actual
    # projection, not the inbox kind or the last user to speak.
    turn = store.active_turn(session.session_id)
    if not turn or turn['turn_id'] != context['task_id']:
        raise _unavailable()
    if turn['target']:
        from dataclasses import asdict
        if json.loads(turn['target']) != asdict(session.target):
            raise _unavailable()
    projection = json.loads(turn['context_decision'] or '{}').get('preference_read')
    if not projection:
        raise _unavailable()
    return session, projection


def _select(session, offered, key, revision):
    from azimuthd.core.cognition.projection.prompts import effective_role
    from azimuthd.core.cognition.projection.instructions.policy_packs import capability_facts
    try:
        pack = management_view(session, None)
    except Exception:
        raise _unavailable() from None
    binding = profiles._digest([session.config['profile_preferences_file'], pack['channel_id'],
                                pack['team_id'], pack['owner_user_id']])
    if pack.get('isolated_context') or binding != offered['binding']:
        raise _unavailable()
    candidates = []
    for layer, block in profiles.visible_blocks(pack, role=effective_role(session),
                                                gates=capability_facts(session), index=True):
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
    store = services.store

    def lease(token):
        try:
            return services.lease(token)
        except PermissionError as exc:
            raise HTTPException(401 if str(exc) == 'task_lease_unknown' else 410,
                                detail={'code': str(exc)}) from exc

    @app.post('/v1/preferences/read')
    async def preference_read(body: dict, x_azimuth_task: str | None = Header(None)):
        context = lease(x_azimuth_task)
        session, offered = _binding(store, context)
        key, revision = body.get('key'), body.get('revision')
        if (set(body) != {'key', 'revision'} or not isinstance(key, str) or not key
                or type(revision) is not int):
            raise HTTPException(422, detail={'code': 'invalid_preference_read'})
        start = time.monotonic()
        result, label = await run_in_threadpool(_select, session, offered, key, revision)
        # Recheck the lease and current authority after the file read.
        current, latest = _binding(store, lease(x_azimuth_task))
        if (current != session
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

    @app.post('/v1/preferences')
    async def preferences(body: dict, x_azimuth_task: str | None = Header(None)):
        from azimuthd.plugins.preferences.cli import register

        action = body.get('action', 'list')
        fields = {'action', 'scope', 'query', 'key', 'text', 'layer', 'target', 'why', 'to', 'limit',
                  'projection_json', 'summary', 'evidence'}
        if (set(body) - fields or not isinstance(action, str)
                or action not in {'list', 'show', 'history', 'set', 'remove', 'rollback'}):
            raise HTTPException(422, detail={'code': 'invalid_preference_operation'})
        writing = action in {'set', 'remove', 'rollback'}
        operation = 'preferences.write' if writing else 'preferences.read'
        context = lease(x_azimuth_task)
        session, grant = _authorized(store, context, action=operation)
        key = str(body.get('key') or '').strip()
        if writing and (key.startswith('sec-auth-') or action == 'rollback' and not key) and not grant.prompt_profile.human_authority:
            raise HTTPException(403, detail={'code': 'preference_permission_denied'})
        root = registry_config(session.config).get('profile_preferences_file')
        if not root:
            raise HTTPException(503, detail={'code': 'preference_store_unconfigured'})
        subject = grant.prompt_profile.actor
        if not grant.allows('preferences.registry') and not any(key in body for key in ('scope', 'layer', 'target')):
            body = {**body, 'scope': 'channel:' + session.target.channel}

        def check_scope(layer, target):
            # The ledger resolves friendly aliases under its own lock. A
            # channel has a physical field key, not the caller's alias.
            _, current = _authorized(store, lease(x_azimuth_task), action=operation)
            if current != grant:
                raise PermissionError('preference_authority_changed')
            if layer == 'channel':
                platform = 'qq' if target.isdecimal() else 'slack'
                field = f'{platform}:{target}'
                allowed = grant.allows(operation, field) and (not writing or grant.manages(field))
            else:
                allowed = grant.allows('preferences.registry')
            key = str(body.get('key') or '').strip()
            if not allowed or writing and key.startswith('sec-auth-') and not grant.prompt_profile.human_authority:
                raise PermissionError('preference_scope_denied')
            if writing and (layer is None or action == 'rollback' and not key) and not grant.prompt_profile.human_authority:
                # Keyless rollback can modify human authority rules across scopes.
                raise PermissionError('preference_scope_denied')

        argv = ['pref', '--root', str(Path(root)), '--format', 'legacy', '--json', action]
        if action == 'show':
            argv.append(str(body.get('query', '')))
        for key in ('scope', 'key', 'text', 'layer', 'target', 'why', 'to', 'limit', 'projection_json', 'summary', 'evidence'):
            if key in body:
                argv.extend(['--' + key.replace('_', '-'),
                             json.dumps(body[key]) if key == 'projection_json' else str(body[key])])
        if action in {'set', 'remove', 'rollback'}:
            argv.extend(['--actor', subject, '--source', 'backend'])
        parser = argparse.ArgumentParser(exit_on_error=False)
        register(parser.add_subparsers(dest='command', required=True))
        try:
            args = parser.parse_args(argv)
            # Registry I/O and its cooperative lock are on the worker;
            # the Core SQLite connection belongs to the request thread.
            args.preference_guard = lambda layer, target: from_thread.run_sync(check_scope, layer, target)
            result = await run_in_threadpool(args.handler, args)
            if not writing:
                updated, current = _authorized(store, lease(x_azimuth_task), action=operation)
                if current != grant or updated.target != session.target:
                    raise PermissionError('preference_authority_changed')
            return result
        except PermissionError:
            raise HTTPException(403, detail={'code': 'preference_permission_denied'}) from None
        except (SystemExit, argparse.ArgumentError, ValueError, KeyError) as error:
            raise HTTPException(422, detail={'code': 'invalid_preference_operation'}) from error

    return app
