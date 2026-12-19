"""Minimal real route table for isolated ingress and binding tests."""
import json
from pathlib import Path

from azimuthd.core.host.composition.route_bindings import RouteTable


def install_routes(store, base, *, slack=None, qq=None, defaults=None, version=3):
    filename = Path(base)/'routes.json'
    filename.write_text(json.dumps({'schema_version':version,'defaults':defaults or {},
        'platforms':{'slack':{'channels':slack or {}}, 'qq':{'groups':qq or {}}}}))
    filename.chmod(0o600)
    return RouteTable(filename, store=store, root={'data_dir':str(Path(base)/'runtime'),'state_dir':str(Path(base)/'runtime')})


def private_rooms(store, root, *sessions, public=None):
    store.plugin_config = {'authority_policy': {'aliases': {'slack:OWNER': 'owner'}}}
    routes = install_routes(store, root,
        slack={s.target.channel: {'access': 'private', 'workspace': s.workspace} for s in sessions},
        qq={public.target.channel: {'access': 'public', 'workspace': public.workspace}} if public else {})
    store.event_route_table = routes
    for session in sessions:
        store.put_session(session)
    if public:
        store.put_session(public)
    return routes


def route_config(config, tmp_path, *, public=True, agent='agy'):
    from azimuthd.surfaces.qq.product.configuration import parse_route

    gid = '74023'
    raw = config.model_dump(mode='json')
    raw['bindings'] = {gid: raw['bindings'][gid]}
    workspace = config.bindings[gid].workspace
    workspace.mkdir(parents=True, exist_ok=True)
    raw['bindings'][gid].update(access='public' if public else 'private', agent=agent,
                               codex_thread_mode='per_request' if public else 'persistent')
    if public:
        raw['bindings'][gid]['env_path'] = str(workspace / 'env')
    route = {'group_id': gid, 'workspace': str(workspace), 'scope': 'public' if public else 'private',
             'session_mode': 'per_request' if public else 'persistent', 'agent': agent,
             'codex_home': str(tmp_path / 'home'), 'archive_source': str(config.db_path), 'configuration': raw}
    root = {'db_path': str(tmp_path / 'core.db'), 'state_dir': str(tmp_path / 'state')}
    return route, parse_route(route, root), root
