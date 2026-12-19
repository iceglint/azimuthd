"""Read-only policy inspection. No provider startup, delivery or approval."""
from pathlib import Path
import tempfile

from azimuthd.core.authority.assets import AssetService
from azimuthd.core.authority.field_policy import shared_grant
from azimuthd.core.authority.grant import GrantContext, Principal, TurnGrant, compile_grant
from azimuthd.core.edge.ports.contracts import Target, Session, CortexError
from azimuthd.core.edge.ports.media_errors import FileError
from azimuthd.core.authority.field_operations import authorize_operation, merge_behavior, operations
from azimuthd.core.policy.routes.live_policy import DELEGABLE_BEHAVIOR_LEAVES, PROTECTED
from azimuthd.core.policy.routes.route_view import RouteView, configured_field_access, AUDIENCES
from azimuthd.core.policy.routes.routes import RouteTable


def explain(config, path, policy, selected, audience):
    table = RouteTable(path, root=config)
    if not path.is_file():
        raise ValueError('routes unavailable')
    owner = audience == 'owner'
    provider = AssetService.from_config(config)
    from azimuthd.core.capabilities.plugins.plugins.registry import Registry
    registry = Registry.scan(config.get('plugins_dir'))
    rows = {}
    for platform in sorted(table.data['platforms']):
        for channel, entry in sorted(table.entries(platform).items()):
            name = f'{platform}:{channel}'
            if selected and selected != name:
                continue
            target = Target(platform, channel)
            effective = {**table.session_policy(platform,channel),**entry}
            level = configured_field_access(effective)
            if not owner and AUDIENCES.index(level) > AUDIENCES.index(audience):
                continue
            session = Session(name, target, effective.get('workspace', ''), config=effective)
            grant = shared_grant(None, session, routes=table)
            catalog = registry.catalog([grant])
            cards = provider.search(grant, name) if grant.allows_target(name) else []
            row = {'trust_tier': level, 'assets': cards, 'plugins': {
                key: [form['invocation'] for form in value['commands']] for key, value in catalog.items()}}
            rows[name] = row
            if not owner:
                continue
            from azimuthd.core.host.lifecycle.inspect_cli import capability_spec, fallback_facts
            model = table.model(platform, channel)[0]
            row['model_attempts'] = fallback_facts(
                config, table, model, platform, channel, runtime_spec=capability_spec(config, table, model, platform, channel))
            row['scoped_admin'] = dict(actor_roles=effective.get('actor_roles', {}),
                worker=effective.get('admin_worker_target'), source=effective.get('admin_worker_source'),
                authorized_actors_only=effective.get('authorized_actors_only', False),
                operations=operations.list_operations(), leaves=sorted(DELEGABLE_BEHAVIOR_LEAVES),
                overlay='target_only')
            tags = entry.get('tags',[])
            row.update(tags=tags, fields=effective, field_origins=entry.get('field_origins') or {
                k:'route' if k in entry else 'defaults' for k in effective}, permissions={})
            if policy:
                row['behavior'] = policy.explain(target,bypass_cache=True)
                data,current = policy._read()
                if current:
                    row['permissions'] = data['groups'].get(name,{}).get('capabilities',{})
    if selected and not rows:
        raise ValueError('route unavailable')
    return {'audience':audience,'routes':rows}


def deny(fn):
    try:
        fn()
    except (PermissionError, CortexError, FileError):
        return
    raise ValueError('negative authorization probe failed')


def probe():
    field = 'surface:A'
    grant = compile_grant(Principal('probe:actor'), field, 'public', GrantContext(route={'access': 'public'}))
    if grant.allows('host_ops') or grant.allows_target('surface:B') or grant.fs.mode == 'host_unrestricted':
        raise ValueError('public boundary failed')
    scoped = TurnGrant(api_surfaces={'cross_field_manage'}, target_fields={field},
                       allowed_actions={'policy.read', 'policy.write'})
    target = Target('surface', 'A')
    authorize_operation(scoped, target, 'policy.read', True)
    deny(lambda: authorize_operation(scoped, target, 'policy.write', False))
    deny(lambda: authorize_operation(scoped, Target('surface', 'B'), 'policy.read', True))
    for leaf in PROTECTED | {'capabilities','access','trust','constraints','overlay'}:
        deny(lambda: merge_behavior({}, field, {leaf: True}))
    doc = {'archetypes':{'high':{'access':'private'}},
           'platforms':{'probe':{'routes':{'A':{'archetype':'high'}}}}}
    if configured_field_access(RouteView.compile(doc).route('probe','A')) != 'public':
        raise ValueError('unbound route promoted')
    with tempfile.TemporaryDirectory() as scratch:
        path = Path(scratch) / 'sample.txt'
        path.write_bytes(b'probe')
        assets = AssetService.from_config({'asset_catalogs': {'probe': scratch}})
        grant = TurnGrant(asset_scopes={'probe'}, target_fields={field})
        handle = assets.search(grant, field)[0]['handle']
        deny(lambda: assets.stat(grant, 'surface:B', handle))
        deny(lambda: assets.stat(TurnGrant(target_fields={field}), field, handle))
        with assets.open_stream(grant, field, handle) as opened:
            if b''.join(opened.chunks()) != b'probe':
                raise ValueError('asset stream mismatch')
        path.write_bytes(b'changed')
        deny(lambda: assets.stat(grant, field, handle))


def verify(config,path,*,validators=()):
    if not path.is_file():
        raise ValueError('routes unavailable')
    table = RouteTable(path,root=config)
    assets = AssetService.from_config(config)
    field = 'probe:catalog'
    grant = TurnGrant(target_fields={field}, asset_scopes=set(config.get('asset_catalogs', {})))
    for directory in config.get('asset_catalogs', {}).values():
        if not Path(directory).is_dir():
            raise ValueError('asset directory unavailable')
    cards = assets.search(grant, field)
    for card in cards:
        with assets.open_stream(grant, field, card['handle']) as opened:
            for _ in opened.chunks():
                pass
    count = len(cards)
    probe()
    from azimuthd.core.edge.ports.harness_registry import runtime_credentials
    from azimuthd.core.host.lifecycle.inspect_cli import capability_spec
    from azimuthd.core.policy.routes.routes import sync_preferred_agy_account
    from azimuthd.core.policy.models.model_roles import roles_for_target
    for platform, channel, entry in table.effective_targets():
        policy = table.session_policy(platform, channel)
        if not any(policy.get(k) for k in ('account', 'account_pool', 'account_policy')):
            continue
        model = table.model(platform, channel)[0]
        effective = {**config, **entry, **capability_spec(config, table, model, platform, channel)}
        for key in ('account', 'account_pool', 'account_policy'):
            effective.pop(key, None)
            if key in policy:
                effective[key] = policy[key]
        sync_preferred_agy_account(effective, policy)
        effective['routes_file'] = str(path)
        effective['access'] = configured_field_access(entry)
        effective['model_roles'] = roles_for_target(table.data, platform, channel)
        result = runtime_credentials().check_route(effective, model['harness'], Target(platform, channel))
        if not result['ok']:
            raise ValueError(f'{platform}:{channel}: {result["detail"]}')
        for purpose, result in runtime_credentials().check_purposes(effective, model['harness'],
                                                                   Target(platform, channel)).items():
            if not result['ok']:
                raise ValueError(f'{platform}:{channel} ({purpose}): {result["detail"]}')
    for validate in validators:
        validate(config,table)
    return {'ok':True,'assets':count,'routes':sum(len(table.entries(p)) for p in table.data['platforms']),
            'checks':['compile','stream','projection','target_scope','behavior','ceiling','asset_scope','version_switch','scoped_admin','accounts']}
