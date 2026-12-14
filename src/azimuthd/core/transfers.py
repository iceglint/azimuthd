"""Configured per-turn media accounting, in existing lease/transport metadata."""
import json
from pathlib import Path
from .contracts import CortexError, part_media_paths


def _part_media_bytes(part) -> int:
    if part.kind == 'diff':
        return 0
    paths = part_media_paths(part)
    if not paths:
        return 0
    total = 0
    for media_path in paths:
        path = Path(media_path)
        if not path.is_file():
            raise CortexError('source_missing', media_path, category='artifact')
        total += path.stat().st_size
    return total


def _files(parts):
    return {str(Path(p['path']).resolve()):Path(p['path']).stat().st_size
            for p in parts if p.get('kind') in {'image','file','audio'} and p.get('path') and Path(p['path']).is_file()}


def input_usage(store,session_id,turn_id):
    paths={}
    for row in store.db.execute('SELECT parts FROM inbox WHERE session_id=? AND turn_id=?',(session_id,turn_id)):
        paths.update(_files(json.loads(row[0])))
    for row in store.db.execute('SELECT context FROM leases WHERE session_id=? AND task_id=?',(session_id,turn_id)):
        paths.update(json.loads(row[0]).get('transfer_inputs',{}))
    return paths


def outbound_usage(store,session_id,turn_id,*,excluding=''):
    total=0
    for row in store.db.execute("SELECT p.receipt FROM delivery_parts p JOIN deliveries d USING(delivery_id) WHERE d.source_session=? AND json_extract(d.request,'$.source_turn_id')=? AND d.delivery_id!=?",(session_id,turn_id,excluding)):
        total+=int(json.loads(row[0]).get('transfer_bytes') or 0)
    return total


def reserve_delivery(store,session,delivery,parts):
    limit=session.config.get('transfer_limit_bytes')
    if not limit:return [0 for p in parts]
    request=json.loads(delivery['request']) if delivery.get('request') else {}
    turn_id=request.get('source_turn_id') if isinstance(request,dict) else None
    if not turn_id:
        row=store.db.execute('SELECT turn_id FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 1',(session.session_id,)).fetchone()
        if row:turn_id=row[0]
    sizes=[_part_media_bytes(p) for p in parts]
    used=sum(input_usage(store,session.session_id,turn_id).values())+outbound_usage(store,session.session_id,turn_id,excluding=delivery['delivery_id'])
    if used+sum(sizes)>int(limit):
        raise CortexError('task_transfer_limit',f'{used+sum(sizes)} bytes requested; configured per-turn limit is {limit}',category='resources')
    return sizes


def record_media(store,lease,session,result):
    limit=session.config.get('transfer_limit_bytes')
    with store.tx():
        paths=input_usage(store,session.session_id,lease['task_id'])
        paths.update(_files(result.get('parts',[])))
        if limit:
            used=sum(paths.values())+outbound_usage(store,session.session_id,lease['task_id'])
            if used>int(limit):raise CortexError('task_transfer_limit',f'{used} bytes requested; configured per-turn limit is {limit}',category='resources')
        row=store.db.execute('SELECT context FROM leases WHERE token=?',(lease['token'],)).fetchone()
        if row is not None:
            context=json.loads(row[0]);context['transfer_inputs']=paths
            store.db.execute('UPDATE leases SET context=? WHERE token=?',(json.dumps(context),lease['token']))

# Keep only locks that have actual callers/waiters; no per-session registry grows.
import asyncio
from weakref import WeakValueDictionary
_media_locks=WeakValueDictionary()
def media_lock(session_id,turn_id):
    key=(session_id,turn_id)
    lock=_media_locks.get(key)
    if lock is None:
        lock=asyncio.Lock();_media_locks[key]=lock
    return lock


def media_budget(store,lease,session):
    from dataclasses import replace
    limit=session.config.get('transfer_limit_bytes')
    if not limit:return session
    paths=input_usage(store,lease['session_id'],lease['task_id'])
    remaining=max(0,int(limit)-sum(paths.values())-outbound_usage(store,lease['session_id'],lease['task_id']))
    return replace(session,config={**session.config,'download_limit_bytes':remaining,'known_transfer_paths':list(paths)})
