"""Versioned protocol boundaries; adapters never accept a caller's Core event type."""
import json


_LIMIT = 128 * 1024
_A2A_TERMINAL = {'completed':'completed','failed':'failed','rejected':'failed','canceled':'cancelled'}
_A2A_PROGRESS = {'submitted','working','input-required','auth-required','unknown'}
_MCP_TERMINAL = {'completed':'completed','failed':'failed','cancelled':'cancelled'}
_MCP_PROGRESS = {'working','input_required'}
_MCP_NOTIFICATION = {'2026-07-28':'notifications/tasks','2025-11-25':'notifications/tasks/status'}


def require_binding(spec, packet, id_field, *, a2a=False):
    if not isinstance(packet, dict):
        raise ValueError('invalid_external_message')
    task_id = packet.get(id_field)
    if not isinstance(task_id,str) or not task_id:
        raise ValueError('invalid_external_task_identity')
    other_id = 'taskId' if id_field == 'id' else 'id'
    if other_id in packet and packet[other_id] != task_id:
        raise ValueError('conflicting_external_task_identity')
    if a2a and (not isinstance(packet.get('contextId'),str) or not packet['contextId']):
        raise ValueError('invalid_external_task_identity')
    if task_id != spec['task_id'] or ('context_id' in spec and packet.get('contextId') != spec['context_id']):
        raise KeyError(task_id)


def state_result(state, terminal, progress):
    if not isinstance(state,str) or state not in (terminal.keys() | progress):
        raise ValueError('invalid_external_state')
    return terminal.get(state)


def translate(spec, packet):
    if not isinstance(packet,dict):
        raise ValueError('invalid_external_message')
    if spec['protocol']=='a2a':
        if spec['version']=='1.0':
            variants = packet.keys() & {'task','statusUpdate','artifactUpdate','message'}
            if len(variants)!=1:
                raise ValueError('invalid_a2a_update')
            kind = next(iter(variants))
            task = packet[kind]
        else:
            kind, task = 'task', packet
        require_binding(spec,task,'id' if kind=='task' else 'taskId',a2a=True)
        if kind in ('artifactUpdate','message'):
            return None
        status = task.get('status')
        if not isinstance(status,dict):
            raise ValueError('invalid_a2a_update')
        state = status.get('state')
        if spec['version']=='1.0' and isinstance(state,str) and state.startswith('TASK_STATE_'):
            state = state.removeprefix('TASK_STATE_').lower().replace('_','-')
        return state_result(state,_A2A_TERMINAL,_A2A_PROGRESS)

    if 'method' in packet:
        if packet.get('jsonrpc')!='2.0' or packet['method']!=_MCP_NOTIFICATION[spec['version']]:
            raise ValueError('invalid_mcp_task_notification')
        packet = packet.get('params')
    require_binding(spec,packet,'taskId')
    return state_result(packet.get('status'),_MCP_TERMINAL,_MCP_PROGRESS)


def apply(store, key, token, protocol, tenant, peer, packet):
    from azimuthd.core.events.bus.points import external_descriptor, resolve
    with store.tx():
        subject,spec = external_descriptor(store,key,token,protocol,tenant,peer)
        status = translate(spec,packet)
        if status is None:
            old = store.db.execute("SELECT type FROM events WHERE source=? AND event_id='terminal'",
                                   ('waitpoint:'+key,)).fetchone()
            return {'state':old[0].split('.',1)[1] if old else 'pending'}
        receipt = resolve(store,key,token=token,external=True,event_id='terminal',subject=subject,
                          type='external_task.'+status,payload={'state':status})
        return {'state':status, **receipt}


def mount(app, store):
    from fastapi import Request as FastRequest, Header, HTTPException
    # FastAPI evaluates a runtime annotation only for the HTTP adapter.
    async def receive(protocol, tenant, peer, key, request: FastRequest, authorization: str | None = Header(None)):
        if not authorization or not authorization.startswith('Bearer '):
            raise HTTPException(404, detail={'code':'waitpoint_not_found'})
        raw = bytearray()
        async for chunk in request.stream():
            if len(raw) + len(chunk) > _LIMIT:
                raise HTTPException(413, detail={'code':'callback_too_large'})
            raw.extend(chunk)
        try:
            return apply(store,key,authorization.removeprefix('Bearer '),protocol,tenant,peer,json.loads(raw))
        except KeyError:
            raise HTTPException(404, detail={'code':'waitpoint_not_found'}) from None
        except (ValueError, TypeError, AttributeError) as exc:
            raise HTTPException(409 if str(exc)=='event_identity_conflict' else 422,
                                detail={'code':str(exc) if str(exc)=='event_identity_conflict' else 'invalid_external_message'}) from None

    @app.post('/v1/adapters/a2a/{tenant}/{peer}/{key}')
    async def a2a(tenant:str,peer:str,key:str,request:FastRequest,authorization:str|None=Header(None)):
        return await receive('a2a',tenant,peer,key,request,authorization)

    @app.post('/v1/adapters/mcp-tasks/{tenant}/{peer}/{key}')
    async def mcp(tenant:str,peer:str,key:str,request:FastRequest,authorization:str|None=Header(None)):
        # This is a Core bridge ingress, not a MCP webhook protocol.
        return await receive('mcp',tenant,peer,key,request,authorization)


class MCPTaskBridge:
    """Connect an authenticated MCP client's notifications and tasks/get to one Waitpoint."""
    def __init__(self, task_id, version, call, send):
        self.task_id, self.version, self.call, self.send = task_id, version, call, send

    async def reconcile(self):
        # Transport/session negotiation and Streamable HTTP routing headers belong to the caller.
        packet = await self.call('tasks/get', {'taskId':self.task_id})
        if not isinstance(packet,dict) or packet.get('taskId') != self.task_id:
            raise ValueError('unexpected_mcp_task')
        return await self.send(packet)

    async def notify(self, packet):
        method = 'notifications/tasks' if self.version == '2026-07-28' else 'notifications/tasks/status'
        if packet.get('method') != method or packet.get('params',{}).get('taskId') != self.task_id:
            return None
        return await self.send(packet)


async def waiting_tree(store, ctx, reader, root_run_id, permitted, *, limit, after):
    """Read only concrete, authorized edges. Counts never include skipped edges."""
    from fastapi import HTTPException
    from azimuthd.core.events.bus.subscriptions import current_session
    from azimuthd.core.authority.task_authority import context_task
    from azimuthd.core.events.bus.runs import dispatch_task, run_task
    from azimuthd.core.events.ownership import allows, current_grant, manages
    from azimuthd.core.events.bus.points import point_task_ref
    from azimuthd.core.storage.task_authority import subscription

    subject = context_task(store, ctx)
    grant = current_grant(store, reader, context=ctx)
    if not 1 <= limit <= 200:
        raise HTTPException(422, detail={'code':'invalid_tree_limit'})
    if not root_run_id or len(root_run_id) > 128:
        raise HTTPException(404, detail={'code':'wait_not_found'})
    db = store.db

    async def see(sid, run, *, edge=None):
        try:
            session = current_session(store, sid)
            # A tree starts at the reader's own run, then follows exact
            # delivered dispatch edges. Field read alone does not widen it.
            if sid != reader.session_id and edge is None:
                return None
            if not allows(grant, 'events.tree', session):
                return None
            actual = run_task(store, sid, run)
            creator = actual or edge
            if (not creator or (edge and actual and edge.task_id != actual.task_id)
                    or not manages(store, session, subject, creator.task_id, grant=grant)):
                return None
            await permitted(ctx, session.target, 'read', session_id=sid)
            return session
        except (KeyError, ValueError, PermissionError, HTTPException):
            return None

    row = db.execute('SELECT * FROM event_runs WHERE run_id=?',(root_run_id,)).fetchone()
    root_edge = None
    if row and row['session_id'] != reader.session_id:
        dispatch = db.execute("""SELECT d.event_run_id FROM deliveries d JOIN inbox i ON i.item_id=d.target_item
            WHERE d.source_session=? AND i.session_id=? AND d.mode='c2c'
              AND json_extract(d.request,'$.initial_run_id')=? LIMIT 1""",
                              (reader.session_id, row['session_id'], root_run_id)).fetchone()
        if dispatch and current_session(store, row['session_id']).config.get('c2c_parent_session_id') == reader.session_id:
            root_edge = dispatch_task(store, reader.session_id, dispatch[0], row['session_id'], root_run_id)
    if not row or not await see(row['session_id'], root_run_id, edge=root_edge):
        raise HTTPException(404, detail={'code':'wait_not_found'})
    layers, visited = [row], set()
    visible = []
    while layers:
        run = layers.pop()
        rid, sid = run['run_id'], run['session_id']
        if rid in visited:
            continue
        visited.add(rid)
        for sub in db.execute("""SELECT * FROM event_subscriptions WHERE run_id=? AND session_id=?
            AND manager=? AND barrier=1 AND mode!='dream_internal' ORDER BY id""", (rid,sid,sid)).fetchall():
            session = current_session(store, sid)
            if not manages(store, session, subject, subscription(db, sub['id']), grant=grant):
                continue
            members = []
            rows = db.execute("""SELECT * FROM event_subscription_members
                WHERE subscription_id=? ORDER BY member_key""", (sub['id'],)).fetchall()
            for member in rows:
                filters = json.loads(member['filters_json'])
                item = {'state':member['state']}
                if ref := filters.get('waitpoint_id'):
                    point = db.execute("SELECT * FROM event_waitpoints WHERE waitpoint_id=?",
                                       (ref,)).fetchone()
                    if (not point or point['owner_session_id'] != sid
                            or not manages(store, session, subject, point_task_ref(point), grant=grant)
                            or not await see(sid, rid, edge=run_task(store, sid, rid))):
                        continue
                    item.update(kind=point['kind'],waitpoint_id=ref,point_state=point['state'],
                                started_at=point['created_at'],finished_at=point['resolved_at'])
                elif ref := filters.get('run_id'):
                    child = db.execute("""SELECT r.*,json_extract(d.request,'$.cancel_scope') AS cancel_scope
                       FROM deliveries d JOIN event_runs r ON r.run_id=json_extract(d.request,'$.initial_run_id')
                       WHERE d.source_session=? AND d.event_run_id=? AND d.target_item IS NOT NULL
                         AND d.mode='c2c'
                         AND r.run_id=? AND r.session_id=? LIMIT 1""",
                                       (sid,rid,ref,member['subject'])).fetchone()
                    edge = dispatch_task(store, sid, rid, child['session_id'], ref) if child else None
                    route = await see(child['session_id'], ref, edge=edge) if edge else None
                    if not route or route.config.get('c2c_parent_session_id') != sid:
                        continue
                    item.update(kind='session',run_id=ref,run_state=child['state'],
                                started_at=child['started'],finished_at=child['finished'],
                                detached=child['cancel_scope']=='detach')
                    layers.append(child)
                elif json.loads(member['type_list_json']) == ['user.replied'] and member['subject'] in (None,sid):
                    item['kind'] = 'user_reply'
                else:
                    continue
                members.append(item)
            if members:
                visible.append(dict(id=sub['id'],run_id=rid,combinator=sub['combinator'],
                                    pending=sum(m['state']=='pending' for m in members),
                                    terminal=sum(m['state']!='pending' for m in members),
                                    state='waiting' if any(m['state']=='pending' for m in members) else 'observed',
                                    members=members))
    visible.sort(key=lambda node:node['id'])
    if after is not None and not any(node['id']==after for node in visible):
        raise HTTPException(404, detail={'code':'wait_not_found'})
    remaining = [node for node in visible if after is None or node['id'] > after]
    page = remaining[:limit]
    root_state = 'waiting' if any(node['run_id']==root_run_id and node['pending'] for node in visible) else 'observed'
    return {'run_id':root_run_id,'state':root_state,'waits':page,
            'next':page[-1]['id'] if len(remaining)>limit else None}
