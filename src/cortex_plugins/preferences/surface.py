"""Task-bound preference operations for authenticated native surfaces."""
from __future__ import annotations

import argparse
from pathlib import Path

from fastapi import APIRouter, Header, HTTPException
from starlette.concurrency import run_in_threadpool


def router(services):
    app = APIRouter()
    store, lease = services.store, services.lease

    @app.post('/cortex/v1/preferences')
    async def preferences(body: dict, x_cortex_task: str | None = Header(None)):
        from cortex.managed_actions import turn_identity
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
        fields = {'action', 'scope', 'query', 'key', 'text', 'layer', 'target', 'why', 'to', 'limit'}
        if set(body) - fields or action not in {'list', 'show', 'history', 'set', 'remove', 'rollback'}:
            raise HTTPException(422, detail={'code': 'invalid_preference_operation'})
        argv = ['pref', '--root', str(Path(root)), '--json', action]
        if action == 'show':
            argv.append(str(body.get('query', '')))
        for key in ('scope', 'key', 'text', 'layer', 'target', 'why', 'to', 'limit'):
            if key in body:
                argv.extend(['--' + key, str(body[key])])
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
