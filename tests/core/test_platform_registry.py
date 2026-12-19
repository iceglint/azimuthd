import json
from types import SimpleNamespace

import pytest

from azimuthd.core.edge.ports.platform_registry import PlatformAdapter, register, activate, get
from azimuthd.core.host.composition.route_bindings import RouteTable, validate_routes_payload
from azimuthd.core.events.scheduling.unified import UnifiedScheduler


def test_registered_route_and_tick(tmp_path, monkeypatch):
    from azimuthd.core.edge.ports import platform_registry as registry
    monkeypatch.setattr(registry, '_registry', dict(registry._registry))
    register(PlatformAdapter('example', validate_routes=lambda spec: {**spec, 'checked': True},
                             ticks={'example.calendar': ('example', lambda cfg, now: cfg['hour'] + now)}))
    route = {'routes': {'room': {'workspace': '/work'}}}
    file = tmp_path/'routes.json'
    file.write_text(json.dumps({'platforms': {key: route for key in ('cli', 'mock', 'example')}}))
    table = RouteTable(file)
    for name in ('cli','mock','example'):
        assert table.route(name,'room') == {'workspace':'/work'}
    assert table.data['platforms']['example']['checked']
    scheduler = UnifiedScheduler(None, {'unified_scheduler':{'platforms':['example'],'example':{'hour':3}}},
                                 SimpleNamespace(stop=None))
    assert scheduler.minute_sources['example.calendar'](10) == 13
    assert activate('slack').bind_root and activate('qq').continuation


def test_invalid_platform_declarations():
    with pytest.raises(ValueError):
        validate_routes_payload({'platforms':{'unregistered':{}}})
    with pytest.raises(ValueError):
        validate_routes_payload({'platforms':{'mock':{'routes':{'room':{}}}}})
    with pytest.raises(ValueError):
        validate_routes_payload({'slack':{'channels':{}},'platforms':{'slack':{'channels':{'X':{}}}}})


def test_slack_policy_packs_persist_refresh_and_clear(tmp_path):
    from azimuthd.core.edge.ports.contracts import Target
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.surfaces.slack.product.bindings import SlackBindings
    store = Store(tmp_path/'core.db')
    home = tmp_path/'home'
    home.mkdir()
    config = tmp_path/'slack.json'
    config.write_text(json.dumps({'team_id':'T1','workspace':str(tmp_path),'codex_home':str(home)}))
    file = tmp_path/'routes.json'
    channel = {'workspace':str(tmp_path),'codex_home':str(home)}
    declarations = {'defaults':{'slack':{'policy_packs':'all'}},'platforms':{'slack':{'channels':{'C1':channel}}}}
    file.write_text(json.dumps(declarations))
    table = RouteTable(file)
    bindings = SlackBindings(store,config,routes=table)
    target = Target('slack','C1','1.2')
    try:
        first = bindings.resolve(target)
        assert first.config['policy_packs'] == 'all'
        for override in ('none', []):
            channel['policy_packs'] = override
            file.write_text(json.dumps(declarations))
            table.reload(force=True)
            assert bindings.resolve(target).config['policy_packs'] == override
            assert store.session(first.session_id).config['policy_packs'] == override
        del channel['policy_packs']
        del declarations['defaults']
        file.write_text(json.dumps(declarations))
        table.reload(force=True)
        assert 'policy_packs' not in bindings.resolve(target).config
        assert 'policy_packs' not in store.session(first.session_id).config
    finally:
        store.close()
