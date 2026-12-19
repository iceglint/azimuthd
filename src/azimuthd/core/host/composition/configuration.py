"""Shared configuration/store opening; no daemon composition imports."""
from pathlib import Path
from dataclasses import replace
from azimuthd.core.edge.ports.contracts import session_from_dict
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.edge.ports.credentials import credentials
from azimuthd.core.edge.ports.paths import read_config


def open_store(config):
    store=Store(config['db_path'])
    store.plugin_config=config
    for raw in config.get('sessions',[]):
        session=session_from_dict(raw)
        try:existing=store.session(session.session_id)
        except KeyError:existing=None
        if existing:
            if (existing.workspace,existing.target)!=(session.workspace,session.target):
                raise ValueError('existing session workspace/target binding changed: '+session.session_id)
            # Config sessions are bootstrap seeds. Live model/native/mode and
            # route bindings are Core state, never reset by a service restart.
            continue
        cfg=dict(session.config)
        cfg.setdefault('artifact_dir',str(Path(config['state_dir'])/'artifacts'/session.session_id.replace('/','_')))
        if config.get('renderer_url') and not config.get('_managed_renderer'):cfg.setdefault('renderer_url',config['renderer_url'])
        store.put_session(replace(session,config=cfg),default_mode=cfg.get('input_mode','steer'))
    return store


def route_table(config, *, store=None):
    """Open the configured route source, including explicit deployment overrides."""
    from azimuthd.core.policy.routes.routes import RouteTable
    return RouteTable(config.get('routes_file') or Path(config['state_dir'])/'routes.json', store=store, root=config)


def session_bindings(config,store):
    """Use the same binding sources for live intake, C2C and control recovery."""
    from azimuthd.core.host.composition.route_bindings import RouteBindings
    from azimuthd.core.edge.ports.components import load
    from azimuthd.core.runtime.sessions.sessions import record_declared_bindings
    table=route_table(config,store=store)
    record_declared_bindings(store, table)
    sources={platform:load(cfg['binding_factory'])(store,table,cfg,config)
        for platform,cfg in config.get('providers',{}).items() if cfg.get('binding_factory')}
    return RouteBindings(store,table,sources=sources)
