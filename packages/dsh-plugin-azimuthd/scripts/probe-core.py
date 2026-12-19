#!/usr/bin/env python3
"""Isolated Core fixture for the real DSH Surface protocol probes."""
import json
import os
from pathlib import Path
import socket
import time
import asyncio
from dataclasses import replace

from fastapi import Request
import uvicorn
from starlette.responses import JSONResponse
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Target
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.host.composition.ledger import Store
from azimuthd.plugins.preferences import profiles

root = Path(os.environ['PROBE_CORE_ROOT'])
root.mkdir(parents=True, exist_ok=True)
token_file = root / 'surface.token'
token_file.write_text('isolated-surface-probe')
token_file.chmod(0o600)
pref = root / 'preferences.json'
cfg = {'profile_preferences_file': str(pref), 'team_id': 'TTEST', 'owner_user_id': 'OWNER'}
data = {'schema_version': 1, 'revision': 1, 'team_id': 'TTEST', 'owner_user_id': 'OWNER',
        'profiles': {}, 'tags': {}, 'channels': {},
        'global': [{'id': 'sample', 'text': 'SURFACE_POLICY_A', 'sources': ['TTEST:local:1']}]}
profiles.initialize(pref, data, cfg)
store = Store(root / 'core.db')
delivery = Delivery(store, {})
app = create_app(store, delivery, service_config={'state_dir': str(root), **cfg,
    'surface_lease_ttl': 2, 'dsh_web': {'enabled': True}, 'components': {'surface': cfg}})
calls = []
faults = {}


@app.middleware('http')
async def trace(request, call_next):
    if request.url.path.startswith('/cortex/') and faults.get('offline'):
        return JSONResponse({'detail': {'code': 'probe_offline'}}, status_code=503)
    if request.url.path.endswith('/turns/begin') and faults.get('begin_delay'):
        await asyncio.sleep(faults.pop('begin_delay'))
    if request.url.path.endswith('/claim') and faults.get('claim_failure') == 'before':
        return JSONResponse({'detail': {'code': 'probe_claim_before_commit'}}, status_code=503)
    response = await call_next(request)
    if request.url.path.endswith('/claim') and faults.get('claim_failure') == 'after':
        return JSONResponse({'detail': {'code': 'probe_claim_response_lost'}}, status_code=503)
    if request.url.path.startswith('/v1/surfaces/'):
        calls.append({'path': request.url.path, 'status': response.status_code, 'time': time.time()})
    return response


@app.post('/__azimuthd_probe')
async def control(request: Request):
    body = await request.json()
    action = body['action']
    if action == 'faults':
        faults.update(body.get('values', {}))
        return {'configured': True}
    if action == 'restrict':
        session = store.session(body['session_id'])
        store.put_session(replace(session, config={**session.config, body['field']: True}))
        return {'restricted': True}
    if action == 'validate_token':
        from azimuthd.core.authority.grants.managed_actions import turn_identity
        try:
            context = store.lease(body['token'])
        except PermissionError:
            return {'valid': False}
        session = store.session(context['session_id'])
        origin, _ = turn_identity(store, session, context['task_id'])
        return {'valid': True, 'origin': origin}
    if action == 'policy':
        data['revision'] += 1
        data['global'][0]['text'] = body['text']
        pref.write_text(json.dumps(data))
        return {'changed': True}
    if action == 'inbox':
        item = store.ingest(body['session_id'], body['key'], (Part('text', text=body['text']),))
        return {'item_id': item}
    if action == 'display':
        target = store.session(body['session_id']).target
        did = Egress(store).send(body['session_id'], body['key'], target, (Part('text', text=body['text']),), mode='display')
        await delivery.once()
        return {'delivery_id': did}
    return {'calls': calls, 'turns': [dict(row) for row in store.db.execute('SELECT turn_id,native_turn_key,state,lease_expires FROM turns')],
            'inbox': [dict(row) for row in store.db.execute('SELECT item_id,state,turn_id,actor,source_context,disposition FROM inbox')],
            'deliveries': [dict(row) for row in store.db.execute('SELECT delivery_id,state FROM deliveries')]}


sock = socket.socket()
sock.bind(('127.0.0.1', 0))
sock.listen()
ready = root / 'core-ready.json'
tmp = ready.with_suffix('.tmp')
tmp.write_text(json.dumps({'url': f'http://127.0.0.1:{sock.getsockname()[1]}', 'token_file': str(token_file)}))
tmp.replace(ready)
uvicorn.Server(uvicorn.Config(app, log_level='warning')).run(sockets=[sock])
