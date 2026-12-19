"""Loopback HTTP and SSE entry points for the remote Surface SPI."""
from __future__ import annotations

import asyncio
from dataclasses import asdict, replace
import json
import time

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse

from azimuthd.core.edge.http.admin_auth import is_loopback
from azimuthd.core.edge.ports.contracts import IngressContext, InputBox, InputItem, MessageRequest, Part, Target
from azimuthd.core.edge.http.surface_auth import HEADER, authorized
from azimuthd.core.cognition.projection.prompts import build_plan_async
from azimuthd.core.edge.http.surface_protocol import SurfaceError, SurfaceProtocol, required


def create_surface_router(store, delivery, config, activity, broker, bindings=None, route_table=None, *, ingress_factory):
    router = APIRouter(prefix='/v1/surfaces/{surface}')
    protocol = SurfaceProtocol(store, config, route_table)

    def authenticate(request):
        if not request.client or not is_loopback(request.client.host):
            raise HTTPException(403, detail={'code': 'local_surface_required'})
        if not authorized(config, request.headers.get(HEADER, '')):
            raise HTTPException(403, detail={'code': 'surface_credential_required'})

    def perform(function, *args):
        try:
            return function(*args)
        except SurfaceError as exc:
            raise HTTPException(exc.status, detail={'code': exc.code}) from exc

    async def body_for(request):
        authenticate(request)
        body = await request.json()
        if not isinstance(body, dict):
            raise HTTPException(422, detail={'code': 'object_required'})
        return body

    @router.get('/sessions')
    async def sessions(surface: str, request: Request):
        authenticate(request)
        rows = store.db.execute("SELECT native_session_id FROM native_leases WHERE surface=? AND harness='dsh' AND owner_kind='surface_attach'", (surface,))
        return {'native_session_ids': [row['native_session_id'] for row in rows]}

    @router.post('/attach')
    async def attach(surface: str, request: Request):
        from pathlib import Path
        from azimuthd.core.capabilities.media.media import file_lock
        from azimuthd.core.runtime.sessions.native_lock import creation_lock_path

        body = await body_for(request)
        harness = perform(required, body, 'harness')
        state_dir = config.get('state_dir') or Path(store.path).parent
        async with file_lock(creation_lock_path(state_dir, harness)):
            return perform(protocol.attach, surface, body)

    @router.post('/lock-path')
    async def native_lock_path(surface: str, request: Request):
        from pathlib import Path
        from azimuthd.core.runtime.sessions.native_lock import lock_path

        body = await body_for(request)
        harness = perform(required, body, 'harness')
        native_id = perform(required, body, 'native_session_id')
        return {'native_lock_path': str(lock_path(config.get('state_dir') or Path(store.path).parent,
                                                  harness, native_id))}

    @router.post('/heartbeat')
    async def heartbeat(surface: str, request: Request):
        return perform(protocol.heartbeat, surface, await body_for(request))

    @router.post('/detach')
    async def detach(surface: str, request: Request):
        return perform(protocol.detach, surface, await body_for(request))

    @router.post('/reconcile')
    async def reconcile(surface: str, request: Request):
        return perform(protocol.reconcile, surface, await body_for(request))

    @router.post('/turns/begin')
    async def begin(surface: str, request: Request):
        body = await body_for(request)
        native_input = body.get('native_input') or []
        try:
            parts = tuple(Part(**part) for part in native_input)
        except (TypeError, ValueError) as exc:
            raise HTTPException(422, detail={'code': 'invalid_native_input'}) from exc
        sid, turn_id, task_token, rows = perform(protocol.begin, surface, body, parts)
        from azimuthd.core.authority.task_authority import grant_for, prompt_facts
        session = store.session(sid)
        try:
            grant = grant_for(store, session, turn_id=turn_id)
            facts = prompt_facts(store, session, turn_id, include_intent=grant.prompt_profile.private_context)
            if not facts:
                raise PermissionError('turn_grant_missing')
        except PermissionError as exc:
            raise HTTPException(403, detail={'code': 'task_grant_unavailable'}) from exc
        components = config.get('components', {}).get(session.target.platform, {})
        roles = {'model_roles': route_table.data['model_roles']} if route_table else {}
        plugins = {'plugins_enabled': config['plugins_enabled']} if 'plugins_enabled' in config else {}
        session = replace(session, config={**components, **session.config, **roles, **plugins, 'turn_grant': grant.to_dict()})
        from azimuthd.core.cognition.projection.instruction_sources import refresh_base
        session = refresh_base(session)
        items = [store.input_item(row) for row in rows]
        if parts:
            actor, source_context = protocol.input_identity(surface, session, body.get('input_principal'))
            items.insert(0, InputItem('native:'+body['native_turn_key'], 'user', 'steer', parts,
                                      session.target, actor, source_context=source_context))
        box = InputBox(turn_id, turn_id, sid, tuple(items))
        _, grant_context, origins = facts
        plan = await build_plan_async(session, box=box, task_api_variant='native-tools', grant=grant,
                                      grant_context=grant_context, authority_origins=origins)
        static, runtime = [], []
        for block in plan.blocks:
            if not block.included or not block.text or block.id in {'base_instructions', 'task_api'}:
                continue
            key = block.metadata.get('static_key')
            if key:
                static.append({'id': block.id, 'key': key, 'version': str(block.metadata['static_version']), 'text': block.text})
            else:
                runtime.append({'id': block.id, 'text': block.text})
        return {'session_id': sid, 'turn_id': turn_id, 'task_token': task_token,
                'static_sections': static, 'runtime_context': runtime}

    @router.post('/turns/{turn_id}/claim')
    async def claim(surface: str, turn_id: str, request: Request):
        body = await body_for(request)
        def apply():
            with store.tx():
                lease, turn = protocol.turn(surface, required(body, 'surface_instance_id'), turn_id, required(body, 'lease_token'))
                if turn['state'] != 'running':
                    raise SurfaceError('surface_turn_inactive')
                rows = protocol.claim(lease['session_id'], turn_id, body.get('inbox_ids', []))
                result = {'turn_id': turn_id, 'claimed_inbox_ids': [row['item_id'] for row in rows]}
                if 'native_messages' in body:
                    result['task_token'] = protocol.claim_native(surface, lease, turn, body['native_messages'])
                return result
        return perform(apply)

    @router.post('/turns/{turn_id}/activity')
    async def turn_activity(surface: str, turn_id: str, request: Request):
        body = await body_for(request)
        def apply():
            lease, turn = protocol.turn(surface, required(body, 'surface_instance_id'), turn_id, required(body, 'lease_token'))
            if turn['state'] != 'running':
                raise SurfaceError('surface_turn_inactive')
            return activity.publish(lease['session_id'], turn_id, body.get('event') or {'kind': 'progress'})
        return perform(apply)

    @router.post('/turns/{turn_id}/end')
    async def end(surface: str, turn_id: str, request: Request):
        body = await body_for(request)
        def apply():
            with store.tx():
                lease, turn = protocol.turn(surface, required(body, 'surface_instance_id'), turn_id, required(body, 'lease_token'))
                if turn['state'] == 'running':
                    protocol.claim(lease['session_id'], turn_id, body.get('inbox_ids', []))
                    if body.get('native_messages'):
                        protocol.claim_native(surface, lease, turn, body['native_messages'])
                    protocol.settle(turn, body)
                elif turn['state'] != body.get('outcome'):
                    raise SurfaceError('native_turn_already_settled')
                return {'turn_id': turn_id, 'state': body.get('outcome')}
        return perform(apply)

    @router.post('/outbox/{delivery_id}/parts/{ordinal}/ack')
    async def ack(surface: str, delivery_id: str, ordinal: int, request: Request):
        body = await body_for(request)
        def apply():
            with store.tx():
                lease = protocol.lease(surface, required(body, 'surface_instance_id'), required(body, 'lease_token'))
                delivery_row = store.db.execute('SELECT * FROM deliveries WHERE delivery_id=?', (delivery_id,)).fetchone()
                part = store.db.execute('SELECT * FROM delivery_parts WHERE delivery_id=? AND ordinal=?', (delivery_id, ordinal)).fetchone()
                target = json.loads(delivery_row['target']) if delivery_row else None
                if not part or target != asdict(Target('surface', surface, lease['native_session_id'])):
                    raise SurfaceError('surface_delivery_invalid', 403)
                if part['state'] != 'delivered' and not json.loads(part['receipt']).get('surface_ready'):
                    raise SurfaceError('surface_delivery_not_ready', 409)
                receipt = {'confirmed': body.get('confirmed') is True, 'receipt': body.get('receipt'),
                           'error': body.get('error'), 'readback': body.get('readback')}
                if part['state'] == 'delivered' and not receipt['confirmed']:
                    raise SurfaceError('surface_delivery_already_confirmed')
                store.checkpoint(delivery_id, ordinal, receipt, delivered=receipt['confirmed'])
                if receipt['confirmed']:
                    store.db.execute("UPDATE deliveries SET due=? WHERE delivery_id=? "
                                     "AND state IN ('pending','retrying','delivery_unknown')",
                                     (time.time(), delivery_id))
            delivery.wake.set()
            return {'delivery_id': delivery_id, 'ordinal': ordinal, 'confirmed': receipt['confirmed']}
        return perform(apply)

    @router.post('/inbound')
    async def inbound(surface: str, request: Request):
        body = await body_for(request)
        try:
            target = Target(**body['target'])
            parts = tuple(Part(**part) for part in body['parts'])
            source_key = required(body, 'source_key')
        except (KeyError, TypeError, ValueError, SurfaceError) as exc:
            raise HTTPException(422, detail={'code': 'invalid_surface_inbound'}) from exc
        if target.platform != surface:
            raise HTTPException(403, detail={'code': 'surface_target_mismatch'})
        ingress = ingress_factory(store, bindings=bindings)
        session = await ingress.resolve(target, body.get('session_id'))
        actor, source_context = protocol.input_identity(surface, session, body.get('input_principal'))
        result = await ingress.submit(
            MessageRequest(target=target, session_id=session.session_id, parts=parts, mode=body.get('mode')),
            context=IngressContext(source_key=source_key, actor=actor, source_context=source_context))
        return asdict(result)

    @router.get('/stream')
    async def stream(surface: str, request: Request, surface_instance_id: str):
        authenticate(request)
        def current_leases():
            return list(store.db.execute("SELECT * FROM native_leases WHERE owner_kind='surface_attach' AND surface=? "
                                         "AND surface_instance_id=? AND expires>?", (surface, surface_instance_id, time.time())))
        if not current_leases():
            raise HTTPException(403, detail={'code': 'surface_lease_invalid'})

        async def events():
            seen = set()
            async with broker.subscribe(surface, surface_instance_id) as queue:
                while not await request.is_disconnected():
                    leases = current_leases()
                    if not leases:
                        return
                    pending = []
                    for lease in leases:
                        for row in store.db.execute("SELECT * FROM inbox WHERE session_id=? AND state='queued' AND turn_id IS NULL ORDER BY created,rowid", (lease['session_id'],)):
                            item = asdict(store.input_item(row))
                            pending.append(('inbox_wakeup', {'native_session_id': lease['native_session_id'], 'item': item}, 'i:'+row['item_id']))
                        for row in store.db.execute("SELECT d.delivery_id,p.ordinal,p.transport_payload,d.parts FROM deliveries d JOIN delivery_parts p ON p.delivery_id=d.delivery_id "
                            "WHERE json_extract(d.target,'$.platform')='surface' AND json_extract(d.target,'$.channel')=? "
                            "AND json_extract(d.target,'$.thread')=? AND d.prepared=1 AND d.state IN ('pending','sending','retrying','delivery_unknown') "
                            "AND p.state!='delivered' AND json_extract(p.receipt,'$.surface_ready')=1",
                            (surface, lease['native_session_id'])):
                            part = json.loads(row['transport_payload']) if row['transport_payload'] else json.loads(row['parts'])[row['ordinal']]
                            data = {'native_session_id': lease['native_session_id'], 'delivery_id': row['delivery_id'], 'ordinal': row['ordinal'], 'part': part}
                            pending.append(('outbox_delivery', data, f"o:{row['delivery_id']}:{row['ordinal']}"))
                    present = {key for _, _, key in pending}
                    seen.intersection_update(present)
                    for kind, data, key in pending:
                        if key not in seen:
                            seen.add(key)
                            yield f'event: {kind}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n'
                    try:
                        await asyncio.wait_for(queue.get(), 1)
                    except TimeoutError:
                        pass
        return StreamingResponse(events(), media_type='text/event-stream', headers={'Cache-Control': 'no-cache'})

    return router
