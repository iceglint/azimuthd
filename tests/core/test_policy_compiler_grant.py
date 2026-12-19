"""Admission contracts: same rooms, varying subjects and plugin policies."""
import json
from dataclasses import FrozenInstanceError, replace
from types import SimpleNamespace

import pytest

from azimuthd.core.authority.field_policy import FieldPolicy, runtime_grant
from azimuthd.core.authority.grant import (
    Audience, FileSystem, GrantContext, Network, Principal, PromptProfile,
    TurnGrant, compile_grant, session_grant,
)
from azimuthd.core.authority.model import Field, TaskAuthority
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.exposure.profile import profile_from_grant, published
from azimuthd.core.policy.routes.routes import validate_routes_payload


class Departments:
    def compile(self, principal, field, audience, context):
        actor = principal.actor
        if actor in {'org:chief', 'org:backup'}:
            return TurnGrant(Audience.PRIVATE, FileSystem('host_unrestricted'), Network('direct'),
                             *[{'*'} for _ in range(7)], prompt_profile=PromptProfile(True, True))
        admin = actor == 'org:lead'
        roots = ('/dept/a', '/dept/team') if admin else ('/dept/a',) if actor == 'org:staff' else ()
        return TurnGrant(audience, FileSystem('bwrap_rw' if roots else 'bwrap_ro', roots),
                         api_surfaces={'memory', 'self_schedule', 'c2c_send'},
                         allowed_actions={'preferences.write', 'self_schedule', 'c2c_send'} if admin else {'read'},
                         target_fields={field}, management_fields={field} if admin else ())


def test_enterprise_compiler_and_host_ceiling(tmp_path):
    context = GrantContext(route={'exposure': {'asset_scopes': ['shared']}},
                           plugins={'one', 'one:secret'}, public_plugins={'one'},
                           asset_roots={'shared': tmp_path, 'secret': '/private'})
    def issue(name, room='semi_public'):
        return compile_grant(Principal('org:' + name), 'org:a', room, context, compiler=Departments())
    assert issue('intern').fs.mode == 'bwrap_ro'
    assert issue('staff').fs.rw_roots == ('/dept/a',)
    lead = issue('lead')
    assert lead.fs.rw_roots == ('/dept/a', '/dept/team') and lead.manages('org:a')
    assert lead.allows('preferences.write', 'org:a') and not lead.allows('c2c_send', 'org:b')
    assert all(issue(name).fs.mode == 'host_unrestricted' for name in ('chief', 'backup'))
    locked = issue('chief', 'public')
    assert locked.audience == Audience.PUBLIC and locked.fs.mode == 'bwrap_rw'
    assert locked.fs.ro_roots == (str(tmp_path),) and locked.network.egress_mode == 'netns_socket_proxy'
    assert not locked.allows_plugin('one:secret') and locked.allows_plugin('one')
    assert locked.allows('input_transfer', 'org:a') and not locked.allows('input_transfer', 'org:b')
    assert not locked.prompt_profile.human_authority and not locked.prompt_profile.private_context
    assert locked.activity_ceiling == 'summarized'
    for action in ('control.stop', 'control.goal', 'control.model', 'assets.issue',
                   'host_ops', 'cross_session', 'preferences.learn', 'c2c_send'):
        assert not locked.allows(action)
    assert not locked.covers(lead)
    assert lead.covers(lead) and not lead.covers(issue('chief'))
    assert TurnGrant.from_dict(json.loads(json.dumps(locked.to_dict()))) == locked
    with pytest.raises(FrozenInstanceError):
        locked.audience = 'private'


def test_default_native_service_and_unverified(tmp_path):
    config = {'plugins_enabled': False,
              'authority_policy': {'aliases': {'qq:1': 'owner', 'qq:2': 'owner'},
                                   'subjects': {'automation:x': {'allowed_actions': ['service.status'],
                                                                 'target_fields': ['qq:a']}}},
              'workspace_upstream_enforces_public_dns': True,
              'services': {'any': {'enabled': True}, 'off': {'enabled': False},
                           'narrow': {'delegate': 'automation:x'}}}
    store = SimpleNamespace(plugin_config=config)
    session = Session('s', Target('qq', 'a'), str(tmp_path), config={'access': 'semi_public'})

    def issue(actor, target=session):
        return runtime_grant(store, target, TaskAuthority('t', actor, 'qq:a', 's'))

    for actor in ('qq:1', 'qq:2'):
        result = issue(actor)
        assert result.allows('host_ops') and result.fs.mode == 'host_unrestricted'
        assert result.prompt_profile.human_authority and not result.prompt_profile.private_context
        assert result.allows('preferences.learn') and result.allows('events.waitpoint')
        assert result.allows('preferences.registry')
        narrowed = runtime_grant(store, session, Principal(actor), target_fields=['qq:a'])
        assert not narrowed.allows('preferences.registry')
        assert profile_from_grant(result).asset_scopes == {'*'}
    private = replace(session, config={'access': 'private'})
    for actor in ('unverified', 'qq:3'):
        grant = issue(actor, private)
        assert grant.fs.mode == 'bwrap_rw' and grant.network.upstream_enforces_public_dns
        assert not grant.allows('cross_session') and not grant.allows('host_ops')
    assert issue('local:automation', private).allows('host_ops')
    assert not issue('local:automation').allows('host_ops')
    assert not session_grant(private).allows('host_ops')
    service = issue('service:any')
    assert service.allows('integration') and not service.prompt_profile.human_authority
    assert not service.allows('preferences.learn')
    assert service.prompt_profile.actor == 'service:any'
    assert issue('service:narrow').allows('service.status', 'qq:a')
    assert not issue('service:narrow').allows('integration')
    for actor in ('service:off', 'service:missing'):
        with pytest.raises(PermissionError):
            issue(actor)


def test_shared_writer_private_dispatch_is_not_delegated(tmp_path):
    from azimuthd.core.authority.grant import DefaultPersonalCompiler

    cfg = {'access': 'semi_public', 'exposure': {'allowed_c2c_fields': ['room:here']}}
    session = Session('root', Target('room', 'here'), str(tmp_path), config=cfg)
    store = SimpleNamespace(plugin_config={
        'plugins_enabled': False, 'services': {'agent': {'enabled': True}},
        'authority_policy': {'aliases': {'room:a': 'owner'},
                             'fields': {'room:work': {}, 'room:peer': {'access': 'semi_public'},
                                        'room:public': {'access': 'public'}, 'room:deny': {}},
                             'rules': [{'user': 'owner', 'field': 'room:deny', 'level': 'read'}]}})
    task = TaskAuthority('t', 'room:a', 'room:here', 'root', source_message_refs=('input',))

    def issue(request=task, **options):
        return runtime_grant(store, session, request, **options)

    native = issue()
    assert native.allows('c2c_send', 'room:work')
    assert not any(native.allows('c2c_send', field) for field in (
        'room:public', 'room:peer', 'room:unknown', 'room:deny'))
    class Enterprise(DefaultPersonalCompiler):
        pass

    for limited in (issue(delegated=True), issue(replace(task, writer_session_id='other')),
                    issue(replace(task, allowed_target_fields=('room:here',))),
                    issue(replace(task, origin_actor='service:agent')),
                    issue(compiler=Enterprise()), issue(replace(task, source_message_refs=()))):
        assert not limited.allows('c2c_send', 'room:work')
    cfg['exposure']['allowed_c2c_fields'] = ['room:work']
    back = issue()
    assert back.allows('c2c_return', 'room:here') and not back.allows('c2c_send', 'room:here')
    assert not back.allows('c2c_return', 'room:work')
    cfg['exposure']['allowed_management_fields'] = ['room:here']
    cfg['exposure']['allowed_c2c_fields'] = ['room:here']
    assert not issue().allows('c2c_send', 'room:work')


def test_bound_private_writer_only_supplies_return_proof(tmp_path):
    writer = Session('root', Target('room', 'original', 'thread'), str(tmp_path))
    worker = Session('child', Target('room', 'work', 'child'), str(tmp_path))
    store = SimpleNamespace(plugin_config={'plugins_enabled': False, 'room_owner_user_id': 'a'},
                            session={'root': writer}.__getitem__)
    task = TaskAuthority('t', 'room:a', 'room:original', 'root', source_message_refs=('input',))
    grant = runtime_grant(store, worker, task)
    origin = task.origin_field
    assert grant.allows('c2c_return', origin) and not grant.allows('c2c_return', 'room:work')
    assert not any(grant.allows(action, origin) for action in ('display', 'cross_session', 'read', 'c2c_send'))
    assert not grant.manages(origin)
    for other in (replace(task, writer_session_id='missing'), replace(task, origin_field='room:other'),
                  replace(task, allowed_target_fields=('room:work',))):
        assert not runtime_grant(store, worker, other).allows_target(other.origin_field)
    first, second = (replace(grant, return_edges={edge}) for edge in ('dispatch', 'relay'))
    both = first.intersect(second)
    assert both.return_edges == {'dispatch', 'relay'} and first.covers(both) and not both.covers(first)
    assert TurnGrant.from_dict(json.loads(json.dumps(both.to_dict()))) == both
    legacy = grant.to_dict()
    legacy.pop('return_edges')
    assert TurnGrant.from_dict(legacy) == grant


@pytest.mark.parametrize('platform', ['slack', 'qq'])
def test_physical_route_binding_survives_reopen_and_rejects_replacement(tmp_path, platform):
    from contextlib import closing
    from route_test_support import install_routes
    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.surfaces.qq.product.bindings import QQBindings
    from azimuthd.surfaces.slack.product.bindings import SlackBindings

    config = tmp_path / 'config.json'
    root = {'team_id': 'T1', 'owner_user_id': '41', 'workspace': str(tmp_path),
            'state_dir': str(tmp_path / 'runtime'),
            'providers': {'qq': {'bot_user_id': '90', 'owner_user_id': '41'}}}
    config.write_text(json.dumps(root))
    entry = dict(workspace=str(tmp_path), access='private', codex_home=str(tmp_path))
    db = tmp_path / 'core.db'
    target = Target(platform, '100')
    with closing(Store(db)) as core:
        core.plugin_config = root
        table = install_routes(core, tmp_path, defaults={'slack': entry},
                               slack={'100': entry}, qq={'100': dict(entry, bot_qq_id='90')})
        bindings = (SlackBindings(core, config, routes=table) if platform == 'slack'
                    else QQBindings(core, table, root))
        session = bindings.resolve(target)
        assert admit_native(core, session, '41').allows('host_ops')
        core.update_native(session.session_id, 'kept-native')
        doc = json.loads(table.path.read_text())
        entries = doc['platforms'][platform]['channels' if platform == 'slack' else 'groups']
        del entries['100']
        table.path.write_text(json.dumps(doc))
        with pytest.raises(PermissionError, match='inactive_field'):
            admit_native(core, session, '41')
        if platform == 'slack':
            refreshed = bindings.resolve(target)
            assert refreshed.session_id == session.session_id
            with pytest.raises(PermissionError, match='inactive_field'):
                admit_native(core, refreshed, '41')
            fresh = bindings.resolve(Target('slack', '100', '2.000001'))
            assert fresh.session_id != session.session_id
            assert admit_native(core, fresh, '41').allows('host_ops')

    with closing(Store(db)) as core:
        table = RouteTable(tmp_path / 'routes.json', store=core, root=root)
        current = core.session(session.session_id)
        assert current.native_session_id == 'kept-native'
        forged = replace(current, config={'_route_binding': ['default'], 'access': 'private'})
        core.put_session(forged)
        for candidate in (current, forged, core.session(session.session_id)):
            with pytest.raises(PermissionError, match='inactive_field'):
                admit_native(core, candidate, '41')
        for edit in (dict(enabled=False), dict(workspace=str(tmp_path / 'next')),
                     dict(workspace_generation=10)):
            entries['100'] = {**entry, **edit}
            table.path.write_text(json.dumps(doc))
            table.reload(force=True)
            assert not table.last_error
            with pytest.raises(PermissionError, match='inactive_field'):
                admit_native(core, current, '41')
        entries['100'] = entry
        table.path.write_text(json.dumps(doc))
        assert admit_native(core, current, '41').allows('host_ops')
        moved = replace(current, workspace=str(tmp_path / 'next'))
        entries['100'] = dict(entry, workspace=moved.workspace)
        table.path.write_text(json.dumps(doc))
        core.put_session(moved)
        with pytest.raises(PermissionError, match='inactive_field'):
            admit_native(core, core.session(session.session_id), '41')


def test_upgrade_distinguishes_declared_default_and_independent_sessions(tmp_path):
    from contextlib import closing
    import sqlite3
    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.core.host.composition.configuration import session_bindings
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.core.runtime.sessions.sessions import record_declared_bindings

    root = {'state_dir': str(tmp_path), 'slack_owner_user_id': '41'}
    default = {'workspace': str(tmp_path), 'access': 'private'}
    entries = {'active': default, 'past': default}
    doc = {'schema_version': 3, 'defaults': {'slack': default},
           'platforms': {'slack': {'channels': entries}}}
    previous = tmp_path / 'before.json'
    previous.write_text(json.dumps(doc))
    routes = tmp_path / 'routes.json'

    def native(channel, thread):
        key = f'T1:{channel}:{thread}'
        return Session('slack:' + key, Target('slack', channel, thread), str(tmp_path),
                       native_session_id='native:' + key, config={'channel_session_key': key})

    active, past = native('active', '1.1'), native('past', '1.2')
    reused = native('past', '1.3')
    later, normal = native('past', '2.1'), native('other', '2.2')
    independent = Session('standalone', Target('slack', 'other', '3.1'), str(tmp_path / 'own'))
    before = tmp_path / 'before.db'
    with closing(Store(tmp_path / 'core.db')) as core:
        core.plugin_config = root
        for session in (active, past, reused):
            core.put_session(session)
        with closing(sqlite3.connect(before)) as snapshot:
            core.db.backup(snapshot)
        del entries['past']
        reused = replace(reused, target=replace(reused.target, thread='2.3'))
        for session in (later, normal, independent, reused):
            core.put_session(session)
        routes.write_text(json.dumps(doc))
        bindings = session_bindings(root, core)
        historical = RouteTable(previous, root=root)
        with pytest.raises(ValueError, match='binding_snapshot_required'):
            record_declared_bindings(core, historical)
        with pytest.raises(ValueError, match='binding_snapshot_required'):
            record_declared_bindings(core, historical, snapshot=core.db)
        with closing(sqlite3.connect((tmp_path / 'core.db').as_uri() + '?mode=ro', uri=True)) as current:
            with pytest.raises(ValueError, match='binding_snapshot_required'):
                record_declared_bindings(core, historical, snapshot=current)
        # A pre-cutover metadata refresh cannot certify default provenance.
        core.put_session(past)
        assert record_declared_bindings(core, bindings.routes) == 0
        with closing(sqlite3.connect(before.as_uri() + '?mode=ro', uri=True)) as snapshot:
            with pytest.raises(RuntimeError, match='abort'):
                with core.tx():
                    assert record_declared_bindings(core, historical, snapshot=snapshot) == 1
                    raise RuntimeError('abort')
            assert record_declared_bindings(core, historical, snapshot=snapshot) == 1
            assert record_declared_bindings(core, historical, snapshot=snapshot) == 0
        assert admit_native(core, active, '41').allows('host_ops')
        entries.clear()
        routes.write_text(json.dumps(doc))
        for session in (past, active):
            assert core.session(session.session_id).native_session_id == session.native_session_id
            with pytest.raises(PermissionError, match='inactive_field'):
                admit_native(core, session, '41')
        for session in (later, normal, independent):
            assert admit_native(core, session, '41').allows('host_ops')
        assert '_route_binding' not in core.session(reused.session_id).config
        doc['defaults']['slack']['workspace'] = str(tmp_path / 'moved')
        routes.write_text(json.dumps(doc))
        with pytest.raises(PermissionError, match='inactive_field'):
            admit_native(core, normal, '41')
        core.put_session(replace(normal, workspace=doc['defaults']['slack']['workspace']))
        with pytest.raises(PermissionError, match='inactive_field'):
            admit_native(core, core.session(normal.session_id), '41')
        assert admit_native(core, independent, '41').allows('host_ops')
        bindings.close()


def test_platform_default_and_native_default_follow_the_real_slack_binding(tmp_path):
    from contextlib import closing
    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.surfaces.slack.product.bindings import SlackBindings

    config, routes = tmp_path / 'config.json', tmp_path / 'routes.json'
    config.write_text(json.dumps({'team_id': 'T1', 'owner_user_id': '41'}))
    other = tmp_path / 'other'
    other.mkdir()
    section = {'default_workspace': {'workspace': str(tmp_path), 'access': 'private'}}
    doc = {'schema_version': 3, 'defaults': {'slack': {'workspace': str(other)}},
           'platforms': {'slack': section}}
    routes.write_text(json.dumps(doc))
    with closing(Store(tmp_path / 'core.db')) as core:
        bindings = SlackBindings(core, config, routes=RouteTable(routes, store=core))
        first = bindings.resolve(Target('slack', 'C1', '1.000001'))
        assert first.workspace == str(tmp_path)
        assert admit_native(core, first, '41').allows('host_ops')
        section.clear()
        routes.write_text(json.dumps(doc))
        with pytest.raises(PermissionError, match='inactive_field'):
            admit_native(core, first, '41')
        second = bindings.resolve(Target('slack', 'C1', '2.000001'))
        assert second.workspace == str(other)
        assert admit_native(core, second, '41').allows('host_ops')
        doc['defaults'].clear()
        routes.write_text(json.dumps(doc))
        with pytest.raises(PermissionError, match='inactive_field'):
            admit_native(core, second, '41')


def test_only_host_service_identity_has_an_independent_producer_workspace(tmp_path):
    from contextlib import closing
    from route_test_support import install_routes
    from azimuthd.core.authority.field_policy import require_current_binding
    from azimuthd.core.authority.task_authority import ensure_service_session
    from azimuthd.core.host.composition.ledger import Store

    with closing(Store(tmp_path / 'core.db')) as core:
        table = install_routes(core, tmp_path, slack={'C1': {'workspace': str(tmp_path)}})
        address = Target('slack', 'C1')
        own = str(tmp_path / 'own')
        producer = ensure_service_session(core, 'notify', address, own)
        require_current_binding(core, producer)
        fake = Session('source', address, own, config={**producer.config, 'execution_base_session': 'source'})
        core.put_session(fake)
        with pytest.raises(PermissionError, match='inactive_field'):
            require_current_binding(core, fake)
        doc = json.loads(table.path.read_text())
        del doc['platforms']['slack']['channels']['C1']
        table.path.write_text(json.dumps(doc))
        with pytest.raises(PermissionError, match='inactive_field'):
            require_current_binding(core, core.session(fake.session_id))
        require_current_binding(core, core.session(producer.session_id))


def test_native_member_preferences_and_channel_default_are_orthogonal(tmp_path):
    from azimuthd.core.edge.ports.platform_registry import activate

    store = SimpleNamespace(plugin_config={'plugins_enabled': False, 'authority_policy': {
        'aliases': {'qq:11': 'owner', 'qq:22': 'owner'},
        'fields': {'qq:44': {}},
        'rules': [{'user': 'qq:55', 'field': 'qq:33', 'level': 'full'}]}})

    def issue(actor='qq:11', access='public', origin='qq:33', **route):
        config = activate('qq').normalize_route(
            '33', {'access': access, 'workspace': str(tmp_path), **route}, {}, {}, strict=False)
        session = Session('s', Target('qq', '33'), str(tmp_path), config=config)
        return runtime_grant(store, session, TaskAuthority('t', actor, origin, 's'))

    prefs, model = 'personal_preferences', 'control.model.channel'
    enabled = {'configuration': {'bindings': {'33': {
        'public_owner_model_switch': True, 'member_context_enabled': True}}}}
    for actor in ('qq:11', 'qq:22', 'qq:55', 'qq:66'):
        grant = issue(actor, **enabled)
        assert grant.allows(model, 'qq:33') == (actor in ('qq:11', 'qq:22'))
        assert grant.allows(prefs, 'qq:33')
        assert not grant.allows(model, 'qq:44') and not grant.allows(prefs, 'qq:44')
        assert grant.fs.mode == 'bwrap_rw' and grant.network.egress_mode == 'netns_socket_proxy'
        assert not any(grant.allows(action) for action in (
            'preferences.write', 'member_preferences.set', 'control.model', 'host_ops', 'control.update',
            'task_authority'))
    assert issue(preset='az_like').allows(model)
    assert not issue(preset='az_like', channel_model_switch=False).allows(model)
    assert not issue().allows(model) and not issue().allows(prefs)
    original = issue()
    assert original.allows('context_rebuild', 'qq:33') and not original.allows('context_rebuild', 'qq:44')
    assert 'context_ctl' not in original.api_surfaces
    assert not any(original.allows(key) for key in ('context_preview', 'context_history', 'cross_session'))
    assert not issue('slack:11').allows('context_rebuild')
    assert not issue(exposure={'api_surfaces': {'remove': ['self_chat']}}).allows('context_rebuild')
    assert not issue(access='private', **enabled).allows(prefs)
    shared = issue(access='semi_public')
    assert shared.allows(prefs, 'qq:33') and not shared.allows(prefs, 'qq:44')
    for denied in (issue('unverified', **enabled), issue(origin='qq:44', **enabled),
                   issue(observation=True, **enabled)):
        assert not denied.allows(model) and not denied.allows(prefs)
        assert not denied.allows('context_rebuild')


def test_alias_actions_and_managed_sources():
    policy = FieldPolicy(rules={('u:a', 'dept'): 'admin', ('u:a', 'u:b'): 'read'},
                         field_aliases={'u:team': 'dept'}, fields={'dept': Field(), 'u:b': Field()})
    context = GrantContext(policy=policy, operations=(('task.write', False), ('task.read', True)))
    def issue(room, **route):
        return compile_grant(Principal('u:a'), 'u:team', room, replace(context, route=route))
    g = issue('semi_public')
    assert g.allows('task.write', 'u:team') and not g.allows('task.write', 'u:b')
    assert g.allows('task.read', 'u:b') and not g.manages('u:b')
    managed = issue('semi_public', managed_capabilities={'collaborator': ['search']})
    assert managed.managed_origin == 'collaborator' and managed.managed_subject == 'a'
    assert managed.allowed_actions == {'search'} and managed.allows('search', 'u:team')
    cal = issue('public', allow_member_calibration=True)
    assert cal.prompt_profile.calibration and cal.allows('calibration', 'u:team')
    assert not issue('public').allows('calibration')


@pytest.mark.parametrize('selector', ['qq:102', 'field:dest', 'tag:team', '*'])
@pytest.mark.parametrize('reverse', [False, True])
def test_scoped_operation_keeps_its_own_level_and_target(selector, reverse):
    rules = [
        dict(user='qq:42', field=selector, level='admin', operations=['overlay.write']),
        dict(user='group:lead', field=selector, level='read', operations=['policy.write', 'overlay.read']),
    ]
    config = {'aliases': {'qq:42': 'group:lead'}, 'field_aliases': {'qq:102': 'field:dest'},
              'fields': {'field:dest': {'access': 'semi_public', 'tags': ['team']}},
              'rules': rules[::-1] if reverse else rules}
    policy = FieldPolicy.from_runtime_config({}, config)
    ctx = GrantContext(policy=policy, related_fields={'qq:101', 'qq:102'},
                       operations=(('overlay.read', True), ('overlay.write', False),
                                   ('policy.read', True), ('policy.write', False)))
    grant = compile_grant(Principal('qq:42'), 'qq:101', 'semi_public', ctx)
    for field in ('field:dest', 'qq:102'):
        assert grant.allows('overlay.write', field) and grant.allows('overlay.read', field)
        assert not grant.manages(field)
        assert not any(grant.allows(action, field) for action in (
            'policy.write', 'policy.read', 'c2c_send', 'cross_field_manage', 'control.model',
            'control.goal', 'control.queue', 'control.stop', 'resource_admin',
            'preferences.read', 'preferences.write'))
    assert grant.prompt_profile.actor == 'qq:42'
    assert grant.allows('c2c_send', 'qq:101') and grant.allows('control.stop_own', 'qq:101')
    assert not grant.allows('host_ops')


def test_scoped_admin_does_not_inherit_management_or_remove_local_capabilities():
    def issue(*rules, **route):
        policy = FieldPolicy.from_runtime_config({}, {
            'fields': {'qq:101': {'access': 'semi_public', 'tags': ['team']}},
            'rules': [dict(user='qq:42', field='qq:101', **rule) for rule in rules]})
        return compile_grant(Principal('qq:42'), 'qq:101', 'semi_public', GrantContext(
            route=route, policy=policy, operations=(('overlay.write', False), ('runtime.read', True)),
            native_member_preferences=True))

    field = 'qq:101'
    narrow = dict(level='admin', operations=['overlay.write'])
    baseline, scoped, full = issue(), issue(narrow), issue(dict(level='admin'))
    assert baseline.allowed_actions <= scoped.allowed_actions
    assert scoped.allowed_actions - baseline.allowed_actions == {'overlay.write'}
    assert scoped.allows('personal_preferences', field) and not scoped.manages(field)
    assert full.manages(field) and full.allows('control.model', field)
    assert full.allows('resource_admin', field) and full.allows('runtime.read', field)
    assert issue(dict(level='admin'), narrow) == full
    assert issue(dict(level='admin', operations=[])).allowed_actions == baseline.allowed_actions
    assert not issue(narrow, exposure={'allowed_management_fields': []}).allows('overlay.write', field)
    assert not issue(narrow, managed_capabilities={'collaborator': ['overlay.write']}).operation_writes
    assert scoped.operation_writes == {(field, 'overlay.write')}
    assert full.covers(scoped) and full.intersect(scoped) == scoped.intersect(full) == scoped
    assert not scoped.covers(full)
    assert TurnGrant.from_dict(json.loads(json.dumps(scoped.to_dict()))) == scoped
    legacy = scoped.to_dict()
    legacy.pop('operation_writes')
    action_only = TurnGrant.from_dict(legacy)
    assert not action_only.allows_operation(field, 'overlay.write', readonly=False)
    assert not action_only.covers(scoped) and scoped.covers(action_only)
    assert scoped.intersect(action_only) == action_only.intersect(scoped) == action_only
    assert not scoped.allows_operation(field, None, readonly=False)
    for cap in (replace(scoped, target_fields=[]), replace(scoped, api_surfaces=[]),
                replace(scoped, field_actions={field: {'history.read'}})):
        assert not scoped.intersect(cap).operation_writes


def test_scoped_full_and_specific_rules_cannot_borrow_another_role():
    def issue(*rules):
        policy = FieldPolicy.from_runtime_config({}, {
            'fields': {'qq:102': {'access': 'semi_public', 'tags': ['team']}},
            'rules': [dict(user='qq:42', **rule) for rule in rules]})
        return compile_grant(Principal('qq:42'), 'qq:101', 'semi_public', GrantContext(
            policy=policy, operations=(('overlay.write', False), ('policy.read', True))))

    exact = dict(field='qq:102', level='admin', operations=['overlay.write'])
    host = dict(field='*', level='full')
    for role in (host, dict(field='tag:team', level='admin')):
        scoped = issue(role, exact)
        assert scoped.allows_operation('qq:102', 'overlay.write', readonly=False)
        assert not scoped.manages('qq:102')
        assert not any(scoped.allows(name, 'qq:102') for name in (
            'policy.read', 'control.model', 'cross_session', 'history.read', 'display', 'host_ops'))
        assert scoped.allows('host_ops', 'qq:101') == (role == host)
    limited = issue(dict(host, operations=['overlay.write']))
    assert not limited.prompt_profile.human_authority and limited.fs.mode == 'bwrap_rw'
    assert not limited.allows('host_ops') and not limited.management_fields
    member = issue(dict(field='qq:102', level='member'), exact)
    assert member.allows('policy.read', 'qq:102') and not member.manages('qq:102')
    assert member.allows_operation('qq:102', 'overlay.write', readonly=False)


def test_scoped_operation_matches_physical_task_origin_before_target_aliases(tmp_path):
    config = {
        'field_aliases': {'qq:101': 'field:team', 'qq:104': 'field:team', 'qq:102': 'field:dest'},
        'fields': {'field:team': {'access': 'semi_public'}, 'field:dest': {'tags': ['managed']}},
        'rules': [
            dict(user='qq:42', field='field:dest', level='read', operations=['policy.read']),
            dict(user='qq:42', field='qq:102', level='admin', operations=['overlay.write'], origin_field='qq:101'),
            dict(user='qq:42', field='tag:managed', level='admin', operations=['policy.write'], origin_field='qq:104'),
        ],
    }
    store = SimpleNamespace(plugin_config={'plugins_enabled': False, 'authority_policy': config})
    policy = FieldPolicy.from_runtime_config({}, config)
    assert not policy.operation_allowed('qq:42', 'qq:102', 'overlay.write')
    selected = policy.for_origin('qq:101')
    assert selected.operation_allowed('qq:42', 'field:dest', 'overlay.write', required_level='admin')
    assert not selected.for_origin('qq:104').operation_allowed('qq:42', 'qq:102', 'overlay.write')

    def issue(here, origin, **options):
        session = Session('s', Target('qq', here), str(tmp_path), config={'access': 'semi_public'})
        return runtime_grant(store, session, TaskAuthority('t', 'qq:42', origin, 's'), **options)

    for here in ('101', '104'):
        granted = issue(here, 'qq:101')
        assert granted.allows_operation('qq:102', 'overlay.write', readonly=False)
        assert granted.allows('policy.read', 'qq:102') and not granted.manages('qq:102')
        for origin in ('qq:104', 'field:team', ''):
            other = issue(here, origin, policy=selected)
            assert not other.allows('overlay.write', 'qq:102')
            assert not other.allows('policy.write', 'qq:102')
            assert other.allows('policy.read', 'qq:102')
    for invalid in (None, [], '', '*', 'qq:*', 'qq:101:post', 'field:team', 'tag:team'):
        rule = dict(config['rules'][1], origin_field=invalid)
        with pytest.raises(ValueError):
            FieldPolicy.from_runtime_config({}, {'rules': [rule]})
    with pytest.raises(ValueError):
        FieldPolicy.from_runtime_config({}, {'rules': [
            dict(user='qq:42', field='qq:102', level='admin', origin_field='qq:101')]})


@pytest.mark.asyncio
@pytest.mark.parametrize('isolated', [False, True])
async def test_scoped_local_operation_keeps_real_resource_creator(tmp_path, isolated):
    from contextlib import closing
    import httpx
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.edge.ports.contracts import Part, TurnResult
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.message_app import create_app

    session = Session('shared', Target('qq', '101'), str(tmp_path), config={'access': 'semi_public'})
    root = {'state_dir': str(tmp_path), 'authority_policy': {
        'aliases': {'qq:42': 'group:lead', 'qq:43': 'group:lead'},
        'rules': [dict(user='group:lead', field='qq:101', level='admin', operations=['overlay.write']),
                  dict(user='qq:44', field='qq:101', level='admin')]}}
    with closing(Store(tmp_path / 'core.db')) as store:
        app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=root)
        store.put_session(session)
        for index, actor in enumerate(('42', '43', '42', '44')):
            store.ingest('shared', f'qq:101:{index + 1}', (Part('text', text='timer'),),
                         actor=actor, target=session.target)
            turn = store.take_box('shared')
            token = store.issue_lease('shared', turn.turn_id)
            grant = grant_for(store, session, context=store.lease(token))
            assert grant.prompt_profile.actor == 'qq:' + actor
            surface = app.state.build_scoped_app(profile_from_grant(grant), binding=session) if isolated else app
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=surface), base_url='http://test',
                                         headers={'X-Azimuth-Task': token}) as api:
                if index == 0:
                    timer = await api.post('/v1/wakeups', json={
                        'kind': 'timer', 'request_key': 'own',
                        'spec': {'delay_seconds': 300, 'message': 'original'}})
                    assert timer.status_code == 201, timer.text
                    key = timer.json()['wakeup_id']
                else:
                    rows = (await api.get('/v1/wakeups')).json()['wakeups']
                    assert [row['wakeup_id'] for row in rows] == ([] if actor == '43' else [key])
                    if actor != '42':
                        result = await api.delete('/v1/wakeups/' + key)
                        assert result.status_code == (404 if actor == '43' else 200)
            store.consumed(turn.turn_id, [item.item_id for item in turn.items])
            Egress(store).finish(turn.turn_id, TurnResult(disposition='no_reply'))
        assert store.db.execute('SELECT state FROM wakeups').fetchone()[0] == 'cancelled'


@pytest.mark.asyncio
@pytest.mark.parametrize('isolated', [False, True])
async def test_scoped_operation_signed_discovery_and_commit(tmp_path, isolated, monkeypatch):
    from contextlib import closing
    import httpx
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter
    from azimuthd.core.policy.routes.routes import RouteTable

    source = Session('steward', Target('qq', '101'), str(tmp_path), config={'access': 'semi_public'})
    target = {'platform': 'qq', 'channel': '102'}
    scope = dict(user='group:lead', field='field:dest', level='admin', origin_field='qq:101',
                 operations=['overlay.read', 'overlay.write'])
    config = {'authority_policy': {'aliases': {'qq:42': 'group:lead'},
                                   'field_aliases': {'qq:102': 'field:dest', 'qq:101': 'field:team',
                                                     'qq:104': 'field:team'},
                                   'rules': [scope]},
              'platforms': {'qq': {'groups': {
                  '101': {'workspace': str(tmp_path), 'access': 'semi_public', 'authorized_senders': ['42']},
                  '102': {'workspace': str(tmp_path), 'access': 'public'},
                  '103': {'workspace': str(tmp_path), 'access': 'public'},
                  '104': {'workspace': str(tmp_path), 'access': 'semi_public', 'authorized_senders': ['42']},
              }}}}
    path = tmp_path / 'routes.json'
    path.write_text(json.dumps(config))
    with closing(Store(tmp_path / 'core.db')) as store:
        table = RouteTable(path, store=store)
        policy = LivePolicy(tmp_path / 'policy.json', platforms=('qq',))
        PolicyWriter(policy, store.db).publish({'qq:102': {'require_mention': True}}, expected_version=0)
        app = create_app(store, Delivery(store, {}, live_policy=policy), route_table=table, run_delivery=False,
                         service_config={'state_dir': str(tmp_path)})
        def admit(session, actor):
            store.put_session(session)
            store.ingest(session.session_id, f'qq:{session.target.channel}:{actor}',
                         (Part('text', text='edit overlay'),), actor=actor, target=session.target)
            turn = store.take_box(session.session_id)
            token = store.issue_lease(session.session_id, turn.turn_id)
            signed = grant_for(store, session, context=store.lease(token))
            surface = app.state.build_scoped_app(profile_from_grant(signed), binding=session) if isolated else app
            return signed, httpx.AsyncClient(transport=httpx.ASGITransport(app=surface), base_url='http://test',
                                             headers={'X-Azimuth-Task': token})

        body = {'target': target, 'expected_version': 1, 'set': {'notes': 'exact scope'}}
        for sid, channel, actor in [('other-speaker', '101', '43'), ('other-room', '104', '42')]:
            other = replace(source, session_id=sid, target=Target('qq', channel))
            grant, client = admit(other, actor)
            assert not grant.allows_target('qq:102')
            assert grant.has_surface('cross_field_manage') == (actor == '42')
            expected = 403 if grant.has_surface('cross_field_manage') or not isolated else 404
            async with client as api:
                assert (await api.get('/v1/delegate', params=target)).status_code == expected
                for op in scope['operations']:
                    assert (await api.post('/v1/delegate/' + op, json=body)).status_code == expected

        signed, client = admit(source, '42')
        assert signed.allows_operation('qq:102', 'overlay.write', readonly=False)
        assert not signed.allows_operation('qq:102', 'overlay.read', readonly=False)
        assert not signed.allows_operation('qq:103', 'overlay.write', readonly=False)
        async with client as api:
            view = (await api.get('/v1/grant', params={'field': 'qq:102'})).json()
            assert view['target_allowed'] and not view['management_allowed']
            detail = await api.get('/v1/delegate', params=target)
            assert set(detail.json()['operations']) == set(scope['operations'])
            help_data = (await api.get('/v1/help')).json()
            assert set(help_data['management_operations']['field:dest']) == set(scope['operations'])
            for op in ('policy.write', 'policy.read', 'history.read', 'schedules.manage', 'runtime.read'):
                assert (await api.post('/v1/delegate/' + op, json=body)).status_code == 403
            write = '/v1/delegate/overlay.write'
            for channel in ('101', '103'):
                other = dict(body, target=dict(target, channel=channel))
                assert (await api.post(write, json=other)).status_code == 403
            # The historical behavior-patch spelling must not grant policy.write.
            alias = {'target': target, 'expected_version': 1, 'patch': {'require_mention': False}}
            assert (await api.post(write, json=alias)).status_code == 422
            result = await api.post(write, json=body)
            assert result.status_code == 200 and result.json()['version'] == 2
            read = await api.post('/v1/delegate/overlay.read', json={'target': target})
            assert read.json()['overlay']['notes'] == 'exact scope'
            # Change the operation after admission but before the locked CAS.
            publish = PolicyWriter.publish_document
            def revoke(writer, *args, **kwargs):
                scope['operations'] = ['overlay.read', 'policy.write']
                path.write_text(json.dumps(config))
                table.reload(force=True)
                return publish(writer, *args, **kwargs)

            with monkeypatch.context() as patch:
                patch.setattr(PolicyWriter, 'publish_document', revoke)
                result = await api.post(write, json=dict(body, expected_version=2, set={'notes': 'revoked'}))
                assert result.status_code == 403
            assert (await api.post('/v1/delegate/policy.write', json=dict(alias, expected_version=2))).status_code == 403
            assert set((await api.get('/v1/delegate', params=target)).json()['operations']) == {'overlay.read'}
            state = policy.explain(Target(**target))
            assert state['version'] == 2 and state['values']['require_mention'] is True
            assert state['values']['overlay']['notes'] == 'exact scope'
            assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0


def test_managed_public_turn_keeps_only_compiler_approved_view_leaves(tmp_path):
    from contextlib import closing

    from azimuthd.core.authority.task_authority import admit_native, grant_for
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.core.isolation.workspace import grant_layout
    from azimuthd.surfaces.qq.product.bindings import build_session
    from azimuthd.surfaces.qq.product.configuration import parse_route

    shared, workspace = tmp_path / 'shared', tmp_path / 'local'
    local, topic = shared / 'impressions/for-local', shared / 'public-ro/topics'
    for directory in (workspace, local, topic, shared / 'private-ledgers', shared / 'impressions/for-other'):
        directory.mkdir(parents=True)
    root = {'state_dir': str(tmp_path / 'runtime'),
            'providers': {'qq': {'bot_user_id': '90', 'owner_user_id': '91'}},
            'qq_resource_bindings': {'100': {'root': str(shared), 'assets': ['topics']}}}
    route = {'access': 'public', 'workspace': str(workspace), 'agent': 'codex',
             'managed_capabilities': {'public_frontend': ['read', 'host_ops']},
             'exposure_ro_roots': [str(shared)], 'exposure': {'fs_ro_roots': [str(shared)]},
             'cross_group_impressions_dir': str(local), 'shared_readonly_assets': ['topics']}
    document = {'schema_version': 3, 'model_roles': {'default': 'codex/default'},
                'platforms': {'qq': {'groups': {'100': route}}}}
    path = tmp_path / 'routes.json'
    path.write_text(json.dumps(document))
    with closing(Store(tmp_path / 'core.db')) as core:
        table = RouteTable(path, store=core, root=root)
        live = table.qq_group('100')
        session = build_session(core, live, parse_route(live, root), root)
        core.ingest(session.session_id, 'qq:100:1', (Part('text', text='Read our group notes'),),
                    actor='41', target=session.target)
        turn = core.take_box(session.session_id)
        token = core.issue_lease(session.session_id, turn.turn_id)
        signed = grant_for(core, session, context=core.lease(token))
        assert signed.managed_origin == 'public_frontend' and signed.allowed_actions == {'read'}
        assert signed.fs == FileSystem('bwrap_ro', ro_roots=(str(local), str(topic)))
        layout = grant_layout(signed, session.workspace)
        assert {(rule.path, rule.mode) for rule in layout.rules} == {
            (str(directory), 'ro') for directory in (workspace, local, topic)}

        class TopicsOnly:
            def compile(self, principal, field, audience, context):
                return replace(signed, fs=FileSystem('bwrap_ro', ro_roots=(str(topic), str(shared))))

        core.policy_compiler = TopicsOnly()
        restricted = admit_native(core, session, '41')
        assert restricted.fs == FileSystem('bwrap_ro', ro_roots=(str(topic),))
        route['shared_readonly_assets'] = []
        path.write_text(json.dumps(document))
        table.reload(force=True)
        assert admit_native(core, session, '41').fs == FileSystem('bwrap_ro')


def test_separate_publication_subkeys_and_exposure():
    ctx = GrantContext(service_mounts={'tools', 'tools:secret', 'tools:data'}, public_mounts={'tools'},
                       service_routes={'tools': 'v1', 'tools:secret': 'v1/secret'},
                       route={'exposure': {'service_mounts': {'add': ['tools:data']}}})
    grant = compile_grant(Principal('u:a'), 'u:team', 'semi_public', ctx)
    assert grant.services == {'tools', 'tools:data'}
    profile = profile_from_grant(grant)
    assert published(profile, '/v1/chat') and not published(profile, '/v1/secret/x')
    assert not published(profile, '/v1/%73ecret/x')
    assert not compile_grant(Principal('u:a'), 'u:team', 'public', ctx).allows_service('tools:data')


@pytest.mark.parametrize('access', ['private', 'semi_public', 'public'])
def test_invalid_exposure_all_audiences(tmp_path, access):
    with pytest.raises(ValueError, match='invalid exposure'):
        validate_routes_payload({'platforms': {'slack': {'channels': {
            'c': {'workspace': str(tmp_path), 'access': access, 'exposure': {'unknown': 1}}}}}})



def test_route_only_data_and_schedule_require_both_declarations():
    p = Principal('room:a')
    ctx = GrantContext(service_mounts={'feed', 'feed:beta', 'feed:private'},
                       route_data_services={'feed:beta'}, public_mounts={'feed'})
    ordinary = compile_grant(p, 'room:x', 'public', ctx)
    assert ordinary.services == {'feed'} and not ordinary.allows('self_schedule')
    selected = replace(ctx, route={'schedules_enabled': True, 'exposure': {
        'service_mounts': {'add': ['feed:private', 'feed:beta']}}})
    grant = compile_grant(p, 'room:x', 'public', selected)
    assert grant.services == {'feed', 'feed:beta'}
    assert grant.allows('self_schedule', 'room:x') and grant.has_surface('self_schedule')
    assert not grant.allows('self_schedule', 'room:y') and not grant.allows('wakeups')
    assert not grant.intersect(ordinary).allows_service('feed:beta')


def test_store_and_storeless_choose_the_same_installed_compiler(monkeypatch, tmp_path):
    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.core.capabilities.plugins import plugin_registry
    from azimuthd.core.capabilities.plugins.plugin_registry import Plugin
    from azimuthd.core.host.composition.ledger import Store
    from contextlib import closing

    plugin = Plugin(hooks={'policy_compiler': lambda config: Departments()})
    monkeypatch.setattr(plugin_registry, 'enabled', lambda config: (plugin,))
    routes = SimpleNamespace(root={}, data={})
    session = Session('s', Target('org', 'a'), str(tmp_path), config={'access': 'semi_public'})
    with closing(Store(tmp_path/'core.db')) as store:
        for actor in ('lead', 'chief', 'backup'):
            native = admit_native(None, session, actor, routes=routes)
            assert admit_native(store, session, actor, routes=routes) == native
            assert native.fs.mode == ('bwrap_rw' if actor == 'lead' else 'host_unrestricted')


def test_private_route_without_egress_still_restricts_access():
    context = GrantContext(route={'exposure': {'api_surfaces': ['self_chat'], 'plugins': []}},
                           plugins={'host'})
    grant = compile_grant(Principal('owner'), 'org:a', 'private', context)
    assert grant.api_surfaces == {'self_chat'}
    assert not grant.allows('preferences.write') and not grant.allows('host_ops')
    assert not grant.plugins and not grant.allows('wakeups')


def test_isolated_credentials_are_signed_without_changing_private_execution(tmp_path, monkeypatch):
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.ledger import Store

    store = Store(tmp_path / 'grants.db')
    store.plugin_config = {'authority_policy': {'aliases': {'room:a': 'owner'}}}

    def start(key, **config):
        session = Session(key, Target('room', 'x', key), str(tmp_path), config=config)
        store.put_session(session)
        store.ingest(key, key, (Part('text', text='choose a model'),), actor='a', target=session.target)
        turn = store.take_box(key)
        return session, store.issue_lease(key, turn.turn_id)

    try:
        # Issue the previous wire format through the same lease and signature path.
        serialize = TurnGrant.to_dict
        with monkeypatch.context() as legacy:
            legacy.setattr(TurnGrant, 'to_dict', lambda g: {
                k: v for k, v in serialize(g).items() if k != 'isolated_credentials'})
            plain, old_token = start('existing')
        session, token = start('isolated', isolated_context=True)
        base = grant_for(store, plain, context=store.lease(old_token))
        isolated = grant_for(store, session, context=store.lease(token))
        assert base.fs.mode == 'host_unrestricted' and base.network.egress_mode == 'direct'
        assert base.allows('control.model') and not base.isolated_credentials
        assert isolated == replace(base, isolated_credentials=True)
        assert base.intersect(isolated) == isolated.intersect(base) == isolated
        assert base.covers(isolated) and not isolated.covers(base)
        store.put_session(replace(session, config={}))
        assert grant_for(store, session, context=store.lease(token)) == isolated
        store.db.execute("UPDATE turn_grants SET grant_json=json_remove(grant_json, '$.isolated_credentials') "
                         "WHERE turn_id=?", (store.lease(token)['task_id'],))
        with pytest.raises(PermissionError, match='turn_grant_invalid'):
            grant_for(store, session, context=store.lease(token))
    finally:
        store.close()



def test_migration_and_physical_alias_never_relax_public(tmp_path):
    from azimuthd.core.policy.routes.route_view import RouteView, relation_targets

    document = {'platforms': {'slack': {'channels': {
        'source': {'workspace': str(tmp_path)},
        'outside': {'workspace': str(tmp_path), 'public': True, 'access': 'private'},
        'inside': {'workspace': str(tmp_path), 'semi_public': True},
    }}}, 'c2c_relations': {'edges': [{'from': 'slack:source', 'to': 'field:mixed'}]}}
    normalized = validate_routes_payload(document)
    view = RouteView.compile(normalized, normalized=True)
    outside = view.route('slack', 'outside')
    assert outside['access'] == 'public' and 'public' not in outside
    assert view.route('slack', 'inside')['access'] == 'semi_public'
    policy = FieldPolicy.from_runtime_config(normalized, {'field_aliases': {
        'slack:inside': 'field:mixed', 'slack:outside': 'field:mixed'}})
    assert relation_targets(normalized, view, 'slack:source', policy) == {'slack:inside'}


def test_verified_group_approval_is_not_model_control():
    grant = compile_grant(Principal('qq:7', verified_roles=frozenset({'group_owner'})),
                          'qq:10', 'public', GrantContext())
    assert grant.allows('qq.governance', 'qq:10')
    assert not grant.allows('control.model') and not grant.allows('c2c_send')
    assert not compile_grant(Principal('qq:7'), 'qq:10', 'public', GrantContext(
        route={'actor_role': 'owner', 'sender_role': 'owner'})).allows('qq.governance')



def test_public_tool_forms_require_live_route_and_manifest(monkeypatch, tmp_path):
    from azimuthd.core.capabilities.plugins import plugin_support

    safe = {'feed:read', 'feed:images', 'feed:search'}
    all_forms = safe | {'feed:write', 'feed', 'open'}
    operations = {selector.split(':')[1]: {'access': 'public', 'route_only': True}
                  for selector in safe}
    operations['write'] = {'access': 'private'}
    plugin = {'enabled': True, 'access': 'private', 'operations': operations}
    catalog = SimpleNamespace(
        read_index=lambda: [plugin], publications=lambda: (),
        forms=lambda row: [(SimpleNamespace(selector='feed:' + key, operation=key), None)
                           for key in row['operations']],
    )
    monkeypatch.setattr(plugin_support, 'registry', lambda config: catalog)
    public = plugin_support.manifest_inventory()['public_plugins']
    assert not public & all_forms
    route = {'access': 'public', 'exposure': {'plugins': {'add': sorted(all_forms)}}}
    routes = SimpleNamespace(root={'plugins_enabled': False}, data={},
                             route=lambda platform, channel: route if channel == 'selected'
                             else {'access': 'public'})

    def issue(channel):
        session = Session('s', Target('room', channel), str(tmp_path),
                          config={'access': 'public', 'exposure': {'plugins': sorted(all_forms)}})
        return runtime_grant(None, session, Principal('room:user'), routes=routes)

    granted = issue('selected')
    assert granted.plugins == safe | public
    assert not granted.allows_plugin('feed') and not granted.allows_plugin('feed:write')
    assert not granted.allows('host_ops') and not granted.allows('c2c_send')
    other = issue('other')
    assert other.plugins == public
    assert granted.intersect(other).plugins == public
    plugin['enabled'] = False
    assert issue('selected').plugins == public
    plugin['enabled'] = True
    route['exposure'] = {'plugins': ['feed:read']}
    assert issue('selected').plugins == {'feed:read'}
    route.pop('exposure')
    assert issue('selected').plugins == public


def test_text_send_limits_preserve_exact_actions_and_prefix_intersection():
    rule = dict(field='slack:alerts', mode='c2c', address='thread')
    send = ('slack:alerts', 'c2c', 'thread')
    base = TurnGrant(allowed_actions={'display', 'c2c_send'}, target_fields={'*'})
    assert base.send_limits is None and base.allows_text_send(*send, 'other')
    limited = replace(base, send_limits=[dict(rule, key_prefix='alert:')])
    narrow = replace(base, send_limits=[dict(rule, key_prefix='alert:gpu:')])
    for left, right in ((limited, narrow), (narrow, limited), (base, narrow)):
        common = left.intersect(right)
        assert common == narrow
        assert common.allows_text_send(*send, 'alert:gpu:1')
        for key in ('alert:gpu:', 'alert:gpu: ', 'alert:other', 'other:gpu:1', None):
            assert not common.allows_text_send(*send, key)
    assert base.covers(limited) and limited.covers(narrow)
    assert not narrow.covers(limited) and not limited.covers(base)
    assert not limited.allows_text_send('slack:other', 'c2c', 'thread', 'alert:1')
    assert not limited.allows_text_send('slack:alerts', 'display', 'thread', 'alert:1')
    assert not limited.allows_text_send('slack:alerts', 'c2c', 'new_thread', 'alert:1')
    for cap in (replace(base, send_limits=[]), replace(base, target_fields={'qq:1'}),
                replace(base, allowed_actions={'display'}),
                replace(base, field_actions={'slack:alerts': {'display'}}),
                replace(base, send_limits=[dict(rule, key_prefix='other:')])):
        grant = limited.intersect(cap)
        assert grant.send_limits == () and not grant.allows_text_send(*send, 'alert:1')
    for invalid in (dict(key_prefix=''), dict(field='*'), dict(field='slack:*'),
                    dict(mode='*'), dict(address='any'), dict(prefix='typo')):
        with pytest.raises(ValueError):
            replace(base, send_limits=[rule | invalid])


def test_subject_limits_survive_public_ingress_and_wildcard_compiler():
    field = 'qq:1'
    permit = dict(field=field, mode='display', address='channel')
    subject = {'allowed_actions': ['display'], 'target_fields': [field], 'send_limits': [permit]}
    context = GrantContext(subjects={'org:chief': subject})
    for audience in ('private', 'public'):
        grant = compile_grant(Principal('org:chief'), field, audience, context, compiler=Departments())
        assert grant.allows_text_send(field, 'display', 'channel', 'daily')
        assert not grant.allows_text_send(field, 'display', 'thread', 'daily')
        assert not grant.allows_text_send('qq:2', 'display', 'channel', 'daily')
        assert not grant.allows_text_send(field, 'c2c', 'channel', 'daily')


def test_wakeup_namespaces_are_orthogonal_to_delivery_and_bound_steering():
    field = 'local:publisher'
    timer = dict(field=field, kind='timer', key_prefix='job:')
    event = dict(field=field, kind='event', key_prefix='ready:')
    base = TurnGrant(allowed_actions={'wakeups'}, target_fields={'*'}, send_limits=[])
    limited = replace(base, wakeup_limits=[timer, event])
    narrower = replace(base, wakeup_limits=[timer | {'key_prefix': 'job:daily:'}])
    assert base.allows_wakeup(field, 'timer', 'other')
    assert limited.allows_wakeup(field, 'event', 'ready:1')
    assert not limited.allows_wakeup(field, 'event', 'job:1')
    assert not limited.allows_wakeup(field, 'timer', 'job:')
    assert not limited.allows_wakeup('local:other', 'timer', 'job:1')
    assert not limited.allows_text_send(field, 'display', 'channel', 'job:1')
    assert limited.intersect(narrower) == narrower.intersect(limited) == narrower
    assert base.covers(limited) and limited.covers(narrower) and not narrower.covers(limited)
    assert not limited.covers(base)
    assert replace(limited, wakeup_limits=[event, timer, timer]).covers(limited)
    for cap in (replace(base, wakeup_limits=[]), replace(base, allowed_actions={'display'}),
                replace(base, target_fields={'local:other'}), replace(base, field_actions={field: set()}),
                replace(base, wakeup_limits=[timer | {'key_prefix': 'other:'}])):
        narrowed = limited.intersect(cap)
        assert narrowed.wakeup_limits == () and not narrowed.allows_wakeup(field, 'timer', 'job:1')
    for invalid in ({'kind': '*'}, {'field': 'local:*'}, {'key_prefix': ''}, {'key_prefix': None}):
        with pytest.raises(ValueError):
            replace(base, wakeup_limits=[timer | invalid])


@pytest.mark.parametrize('removed', ['send_limits', 'wakeup_limits'])
def test_signed_delivery_cap_survives_reentry_and_revocation(tmp_path, removed):
    from azimuthd.core.authority import task_authority as auth
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.ledger import Store

    target = 'slack:alerts'
    rule = dict(field=target, mode='c2c', address='thread', key_prefix='daily:')
    poster = dict(field='qq:1', mode='display', address='channel')
    source_field = 'local:publisher'
    timers = [dict(field=source_field, kind=kind, key_prefix='job:') for kind in ('timer', 'event')]
    spec = {'allowed_actions': ['display', 'c2c_send', 'wakeups'], 'target_fields': [target, 'qq:1', source_field],
            'send_limits': [rule, poster], 'wakeup_limits': timers}
    core = Store(tmp_path / 'core.db')
    core.plugin_config = {'authority_policy': {'subjects': {'automation:publisher': spec}},
                          'services': {'publisher': {'delegate': 'automation:publisher'}}}
    try:
        source = auth.ensure_service_session(core, 'publisher', Target('local', 'publisher'), str(tmp_path))
        with core.tx():
            task = auth.bind_service(core, source.session_id, 'publisher', task_id='job:issue')
            initial = auth.grant_for_task(core, source, task)
            auth.capture_obligation(core, core.db, task, initial)
        assert initial.allows_text_send('qq:1', 'display', 'channel', 'poster')
        assert not initial.allows_text_send('qq:1', 'c2c', 'channel', 'poster')
        assert TurnGrant.from_dict(json.loads(json.dumps(initial.to_dict()))) == initial
        rule['key_prefix'] = 'later:'
        spec.pop('send_limits')
        spec.pop('wakeup_limits')
        core.ingest(source.session_id, 'scheduled', (Part('text', text='tick'),), kind='automatic',
                    source_context={'task_authority_id': task.task_id})
        turn = core.take_box(source.session_id)
        signed = auth.grant_for(core, source, turn_id=turn.turn_id)
        assert signed.allows_text_send(target, 'c2c', 'thread', 'daily:1')
        assert not signed.allows_text_send(target, 'c2c', 'thread', 'later:1')
        assert signed.allows_wakeup(source_field, 'timer', 'job:1')
        assert signed.allows_wakeup(source_field, 'event', 'job:2')
        assert not signed.allows_wakeup(source_field, 'timer', 'daily:1')
        core.consumed(turn.turn_id, [item.item_id for item in turn.items])

        def steer(key):
            incoming = core.ingest(source.session_id, key, (Part('text', text=key),),
                                   kind='automatic', mode='steer',
                                   source_context={'task_authority_id': task.task_id})
            return incoming, core.stage_steers(turn.turn_id)

        same, staged = steer('same-ceiling')
        assert [item.item_id for item in staged] == [same]
        core.consumed(turn.turn_id, [same])
        spec['wakeup_limits'] = [timers[0] | {'key_prefix': 'job:daily:'}]
        narrow, staged = steer('narrow-timer')
        assert not staged
        assert core.db.execute("SELECT state FROM inbox WHERE item_id=?", (narrow,)).fetchone()[0] == 'queued'
        spec['send_limits'] = []
        spec['wakeup_limits'] = []
        revoked = auth.grant_for_task(core, source, task)
        assert revoked.send_limits == revoked.wakeup_limits == ()
        core.db.execute("UPDATE turn_grants SET grant_json=json_remove(grant_json, ?)", ('$.' + removed,))
        with pytest.raises(PermissionError, match='turn_grant_invalid'):
            auth.grant_for(core, source, turn_id=turn.turn_id)
    finally:
        core.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('isolated', [False, True])
async def test_default_audience_preset_preserves_full_and_scoped_governance_and_schedules(tmp_path, isolated):
    from contextlib import closing
    import httpx
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter
    from azimuthd.core.policy.routes.routes import RouteTable

    config = {
        'authority_policy': {
            'field_aliases': {'qq:102': 'field:mock-pepper'},
            'fields': {'field:mock-pepper': {'access': 'public'}},
            'rules': [
                {'user': 'qq:42', 'field': 'field:mock-pepper', 'level': 'admin'},
                {'user': 'qq:45', 'field': 'field:mock-pepper', 'level': 'admin',
                 'origin_field': 'qq:101', 'operations': ['overlay.read', 'overlay.write']},
            ],
        },
        'platforms': {'qq': {'groups': {
            '101': {'workspace': str(tmp_path), 'access': 'semi_public',
                    'exposure': {'preset': 'semi_public_default'}},
            '102': {'workspace': str(tmp_path), 'access': 'public', 'schedules_enabled': True,
                    'exposure': {'preset': 'public_strict'}},
            '103': {'workspace': str(tmp_path), 'access': 'public',
                    'exposure': {'preset': 'public_strict'}},
            '104': {'workspace': str(tmp_path), 'access': 'semi_public',
                    'exposure': {'preset': 'semi_public_default'}},
        }}},
    }
    path = tmp_path / 'routes.json'
    path.write_text(json.dumps(config))
    with closing(Store(tmp_path / 'core.db')) as store:
        table = RouteTable(path, store=store)
        policy = LivePolicy(tmp_path / 'policy.json', platforms=('qq',))
        PolicyWriter(policy, store.db).publish({}, expected_version=0)
        app = create_app(store, Delivery(store, {}, live_policy=policy), route_table=table,
                         run_delivery=False, service_config={'state_dir': str(tmp_path)})

        def admit(sid, channel, actor):
            route = table.declared_route('qq', channel)
            session = Session(sid, Target('qq', channel), str(tmp_path), config=dict(route))
            store.put_session(session)
            store.ingest(sid, f'qq:{channel}:{sid}', (Part('text', text='govern'),),
                         actor=actor, target=session.target)
            turn = store.take_box(sid)
            token = store.issue_lease(sid, turn.turn_id)
            signed = grant_for(store, session, context=store.lease(token))
            surface = app.state.build_scoped_app(profile_from_grant(signed), binding=session) if isolated else app
            return signed, httpx.AsyncClient(transport=httpx.ASGITransport(app=surface), base_url='http://test',
                                             headers={'X-Azimuth-Task': token})

        target = {'platform': 'qq', 'channel': '102'}
        foreign = {'platform': 'qq', 'channel': '103'}
        version = 1
        for room in ('101', '104'):
            signed, client = admit(f'full-{room}', room, '42')
            assert signed.has_surface('cross_field_manage')
            assert signed.manages('qq:102') and signed.manages('field:mock-pepper')
            async with client as api:
                read = await api.post('/v1/delegate/overlay.read', json={'target': target})
                assert read.status_code == 200 and read.json()['version'] == version
                write = await api.post('/v1/delegate/overlay.write', json={
                    'target': target, 'expected_version': version, 'patch': {'notes': f'from-{room}'}})
                assert write.status_code == 200 and write.json()['version'] == version + 1
                version += 1
                assert (await api.post('/v1/delegate/overlay.read', json={'target': foreign})).status_code == 403

        scoped_ok, ok_client = admit('scoped-101', '101', '45')
        assert scoped_ok.has_surface('cross_field_manage') and not scoped_ok.manages('qq:102')
        async with ok_client as api:
            assert (await api.post('/v1/delegate/overlay.read', json={'target': target})).status_code == 200
            write = await api.post('/v1/delegate/overlay.write', json={
                'target': target, 'expected_version': version, 'patch': {'notes': 'scoped-101'}})
            assert write.status_code == 200 and write.json()['version'] == version + 1
            version += 1
            assert (await api.post('/v1/delegate/policy.read', json={'target': target})).status_code == 403

        scoped_other, other_client = admit('scoped-104', '104', '45')
        assert not scoped_other.allows_target('qq:102') and not scoped_other.has_surface('cross_field_manage')
        unmounted = 404 if isolated else 403
        async with other_client as api:
            assert (await api.post('/v1/delegate/overlay.read', json={'target': target})).status_code == unmounted
            assert (await api.post('/v1/delegate/overlay.write', json={
                'target': target, 'expected_version': version, 'patch': {'notes': 'denied'}})).status_code == unmounted

        outsider, out_client = admit('outsider-104', '104', '99')
        assert not outsider.has_surface('cross_field_manage')
        async with out_client as api:
            assert (await api.post('/v1/delegate/overlay.read', json={'target': target})).status_code == unmounted

        public_grant, _ = admit('public-102', '102', '99')
        assert public_grant.has_surface('self_schedule')
        assert public_grant.allows('self_schedule', 'qq:102') and public_grant.allows('events.subscribe')

    downgraded = compile_grant(Principal('owner'), 'slack:p', 'private',
                               GrantContext(route={'exposure': {'preset': 'semi_public_default'}}))
    assert downgraded.fs.mode == 'bwrap_rw' and downgraded.network.egress_mode == 'filtered_proxy'
    assert not downgraded.allows('host_ops')


def test_private_native_workspace_write_keeps_host_grant_until_explicitly_isolated():
    from azimuthd.harnesses.common.execution import backend_config, scoped_credentials

    policy = FieldPolicy.from_runtime_config({}, {'aliases': {'qq:1': 'owner'}})

    def issue(actor='qq:1', audience='private', compiler=None, **route):
        return compile_grant(Principal(actor), 'qq:priv', audience,
                             GrantContext(policy=policy, route={'access': audience, **route}),
                             compiler=compiler)

    native = issue(sandbox='workspace-write')
    assert native.fs.mode == 'host_unrestricted' and native.network.egress_mode == 'direct'
    assert native.allows('host_ops') and native.allows('control.model')
    projected = {'turn_grant': native.to_dict(), 'sandbox': 'workspace-write'}
    assert not scoped_credentials(projected)
    assert backend_config(projected, {})['sandbox'] == 'workspace-write'

    assert issue(sandbox='workspace-write', isolated_context=True).isolated_credentials
    assert scoped_credentials({'turn_grant': issue(sandbox='workspace-write', isolated_context=True).to_dict()})

    for rw in (
        issue(sandbox='workspace-write', thread_sandbox_override='workspace-write'),
        issue(sandbox='workspace-write', exposure={'egress_mode': 'filtered_proxy'}),
    ):
        assert rw.fs.mode == 'bwrap_rw' and rw.network.egress_mode != 'direct'
        assert scoped_credentials({'turn_grant': rw.to_dict(), 'sandbox': 'workspace-write'})

    for rw in (
        issue(sandbox='workspace-write', exposure={'preset': 'semi_public_default'}),
        issue('qq:1', 'public', sandbox='workspace-write'),
        issue('qq:2', 'private', sandbox='workspace-write'),
        issue('qq:2', 'semi_public', sandbox='workspace-write'),
        issue('org:lead', 'private', compiler=Departments(), sandbox='workspace-write'),
    ):
        assert rw.fs.mode == 'bwrap_rw' and rw.network.egress_mode != 'direct'
        assert scoped_credentials({'turn_grant': rw.to_dict(), 'sandbox': 'workspace-write'})
        assert not rw.allows('host_ops')

    for ro in (
        issue(sandbox='read-only'),
        issue(sandbox='workspace-write', thread_sandbox_override='read-only'),
        issue(sandbox='workspace-write', explore_delivery=True),
    ):
        assert ro.fs.mode == 'bwrap_ro' and ro.network.egress_mode == 'netns_socket_proxy'
        assert scoped_credentials({'turn_grant': ro.to_dict(), 'sandbox': 'read-only'})


def test_unbounded_subject_never_expands_on_public_observation_or_custom_compiler(tmp_path):
    shared = tmp_path / 'shared-media'
    secret = tmp_path / 'private-assets'
    subjects = {
        'automation:alumni-inbox': {
            'allowed_actions': ['events.publish'],
            'target_fields': ['service:alumni-inbox'],
            'management_fields': [],
        },
        'org:chief': {
            'allowed_actions': ['display'],
            'target_fields': ['qq:101'],
        },
    }
    base_ctx = GrantContext(
        subjects=subjects,
        services={'alumni-inbox': {'delegate': 'automation:alumni-inbox'}},
        plugins={'one', 'one:secret'},
        public_plugins={'one'},
        service_mounts={'feed', 'feed:secret'},
        public_mounts={'feed'},
        asset_roots={'shared': shared, 'secret': secret},
        route={'exposure_ro_roots': [str(shared)],
               'exposure': {'fs_ro_roots': [str(shared)], 'asset_scopes': ['shared']}},
    )
    inbox_principal = Principal('service:alumni-inbox', human=False, caller_service='alumni-inbox')
    for audience, extra_route, source_public, compiler in (
        ('public', {}, False, None),
        ('semi_public', {'observation': True}, False, None),
        ('private', {}, True, None),
        ('private', {}, False, Departments()),
        ('public', {}, False, Departments()),
    ):
        ctx = replace(base_ctx, source_public=source_public,
                      route={**base_ctx.route, **extra_route})
        inbox_grant = compile_grant(inbox_principal, 'qq:101', audience, ctx, compiler=compiler)
        assert inbox_grant.target_fields == frozenset()
        assert not inbox_grant.plugins and not inbox_grant.services and not inbox_grant.asset_scopes
        for forbidden in ('display', 'qq.reply', 'qq.history', 'qq.observation.reply',
                          'workspace_exec', 'plugin.invoke', 'web.search'):
            assert not inbox_grant.allows(forbidden)

        media_grant = compile_grant(Principal('org:chief'), 'qq:101', audience, ctx, compiler=compiler)
        assert media_grant.target_fields == frozenset({'qq:101'})
        assert media_grant.allowed_actions == frozenset({'display'})
        assert not media_grant.plugins and not media_grant.services and not media_grant.asset_scopes
        assert media_grant.fs.mode == 'bwrap_rw'
        assert media_grant.fs.ro_roots == (str(shared),)
        assert str(secret) not in media_grant.fs.ro_roots


def test_multi_admin_and_route_compatibility_preserve_general_roles_with_scoped_rules():
    routes = {
        'platforms': {
            'qq': {
                'owner_user_id': '1',
                'groups': {
                    '101': {
                        'access': 'semi_public',
                        'tags': ['team'],
                        'authorized_senders': ['1', '2', '3', '5'],
                        'actor_roles': {'2': ['collaborator'], '4': ['admin']},
                    },
                    '102': {
                        'access': 'semi_public',
                        'tags': ['team'],
                        'authorized_senders': ['4'],
                    },
                    '103': {'access': 'semi_public'},
                },
            }
        }
    }
    policy_cfg = {
        'aliases': {'qq:2': 'co_admin', 'qq:3': 'team_lead'},
        'rules': [
            {'user': 'co_admin', 'field': '*', 'level': 'full'},
            {'user': 'team_lead', 'field': 'tag:team', 'level': 'admin'},
            {'user': 'qq:4', 'field': '*', 'level': 'read', 'operations': ['runtime.read']},
            {'user': 'qq:4', 'field': 'tag:team', 'level': 'admin', 'operations': ['policy.write']},
            {'user': 'qq:4', 'field': 'qq:102', 'level': 'admin',
             'origin_field': 'qq:101', 'operations': ['overlay.write']},
            {'user': 'owner', 'field': 'qq:103', 'level': 'admin',
             'origin_field': 'qq:101', 'operations': ['overlay.write']},
        ],
    }
    policy = FieldPolicy.from_runtime_config(routes, policy_cfg)
    ops = (('runtime.read', True), ('policy.write', False), ('overlay.write', False), ('history.read', True))

    for full_actor in ('qq:1', 'qq:2'):
        assert policy.resolve_level(full_actor, 'qq:101') == 'full'
        assert policy.unrestricted(full_actor, 'qq:101', 'full')
        priv = compile_grant(Principal(full_actor), 'qq:101', 'private',
                             GrantContext(policy=policy, operations=ops))
        assert priv.fs.mode == 'host_unrestricted' and priv.network.egress_mode == 'direct'
        assert priv.prompt_profile.human_authority and priv.allows('host_ops')

    enterprise = FieldPolicy.from_runtime_config(routes, {
        'personal': False,
        'aliases': {'qq:2': 'superadmin'},
        'rules': [{'user': 'superadmin', 'field': '*', 'level': 'full'}],
    })
    ent_grant = compile_grant(Principal('qq:2'), 'qq:101', 'private', GrantContext(policy=enterprise))
    assert ent_grant.fs.mode == 'host_unrestricted' and ent_grant.prompt_profile.human_authority

    assert policy.resolve_level('qq:3', 'qq:101') == 'admin'
    assert policy.unrestricted('qq:3', 'qq:101', 'admin')

    from_101 = compile_grant(
        Principal('qq:4'), 'qq:101', 'semi_public',
        GrantContext(policy=policy, origin_field='qq:101',
                     related_fields=frozenset({'qq:101', 'qq:102', 'qq:103'}), operations=ops),
    )
    assert from_101.manages('qq:101') and from_101.allows('control.model', 'qq:101')
    assert not from_101.manages('qq:102')
    assert from_101.allows('c2c_send', 'qq:102') and from_101.allows('history.read', 'qq:102')
    assert from_101.allows_operation('qq:102', 'policy.write', readonly=False)
    assert from_101.allows_operation('qq:102', 'overlay.write', readonly=False)
    assert from_101.allows('runtime.read', 'qq:103') and not from_101.allows('c2c_send', 'qq:103')

    from_103 = compile_grant(
        Principal('qq:4'), 'qq:101', 'semi_public',
        GrantContext(policy=policy, origin_field='qq:103',
                     related_fields=frozenset({'qq:101', 'qq:102', 'qq:103'}), operations=ops),
    )
    assert from_103.manages('qq:101')
    assert from_103.allows('c2c_send', 'qq:102') and from_103.allows('history.read', 'qq:102')
    assert from_103.allows_operation('qq:102', 'policy.write', readonly=False)
    assert not from_103.allows_operation('qq:102', 'overlay.write', readonly=False)

    owner_from_101 = compile_grant(
        Principal('qq:1'), 'qq:101', 'private',
        GrantContext(policy=policy, origin_field='qq:101', operations=ops),
    )
    assert owner_from_101.fs.mode == 'host_unrestricted' and owner_from_101.manages('qq:102')
    assert owner_from_101.allows_operation('qq:103', 'overlay.write', readonly=False)
    assert owner_from_101.manages('qq:103')
    owner_from_102 = compile_grant(
        Principal('qq:1'), 'qq:101', 'private',
        GrantContext(policy=policy, origin_field='qq:102', operations=ops),
    )
    assert owner_from_102.manages('qq:103')


def test_overlapping_rw_and_ro_roots_preserve_semilattice_laws_and_delegated_writer_evidence(tmp_path):
    from contextlib import closing
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.storage import task_authority as ledger, turn_grants

    fs = FileSystem('bwrap_rw', rw_roots=('/srv/domain', '/srv/work'), ro_roots=('/srv/domain', '/srv/read'))
    assert fs.rw_roots == ('/srv/domain', '/srv/work')
    assert fs.ro_roots == ('/srv/read',)
    assert fs.intersect(fs) == fs
    with pytest.raises(ValueError, match='expected canonical absolute named root'):
        FileSystem('bwrap_rw', rw_roots=('/srv/domain',), ro_roots=('/srv/../bad',))

    class DomainCompiler:
        def compile(self, principal, field, audience, context):
            return TurnGrant(
                audience,
                FileSystem('bwrap_rw', rw_roots=('/srv/domain',)),
                api_surfaces={'assets', 'self_schedule'},
                allowed_actions={'read', 'self_schedule'},
                asset_scopes={'domain'},
                target_fields={field},
            )

    ctx = GrantContext(
        asset_roots={'domain': '/srv/domain'},
        route={'exposure_ro_roots': ['/srv/domain', '/srv/read'],
               'exposure': {'fs_ro_roots': ['/srv/domain', '/srv/read'], 'asset_scopes': ['domain']}},
    )
    grant = compile_grant(Principal('org:staff'), 'org:a', 'semi_public', ctx, compiler=DomainCompiler())
    assert grant.fs.rw_roots == ('/srv/domain',)
    assert grant.fs.ro_roots == ('/srv/read',)
    assert grant.intersect(grant) == grant
    assert grant.covers(grant)
    assert TurnGrant.from_dict(json.loads(json.dumps(grant.to_dict()))) == grant

    with closing(Store(tmp_path / 'evidence.db')) as store:
        from azimuthd.core.edge.ports.contracts import Part

        store.plugin_config = {'authority_policy': {'aliases': {'slack:U1': 'owner'}}}
        writer = Session('writer-sid', Target('slack', 'A'), str(tmp_path))
        worker = Session('worker-sid', Target('slack', 'B'), str(tmp_path))
        store.put_session(writer)
        store.put_session(worker)
        store.ingest('writer-sid', 'msg-root', (Part('text', text='root'),), actor='U1', target=writer.target)
        writer_box = store.take_box('writer-sid')
        root_task = ledger.turn(store.db, 'writer-sid', writer_box.turn_id)
        assert root_task.writer_session_id == 'writer-sid'
        store.ingest('worker-sid', 'msg-child', (Part('text', text='child'),), kind='automatic',
                     source_context={'task_authority_id': root_task.task_id}, target=worker.target)
        worker_box = store.take_box('worker-sid')
        recorded_task, _, retired = turn_grants.evidence(store, 'worker-sid', worker_box.turn_id)
        assert not retired
        assert recorded_task.task_id == root_task.task_id
        assert recorded_task.writer_session_id == 'writer-sid'


@pytest.mark.asyncio
async def test_activity_ceiling_constant_table_help_dedup_and_qq_groups_route_disclosure(tmp_path):
    from contextlib import closing
    from types import MappingProxyType
    import httpx
    from azimuthd.core.authority.grant import ACTIVITY_CEILINGS, activity_ceiling
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.policy.routes.live_policy import LivePolicy
    from azimuthd.core.policy.routes.routes import RouteTable

    assert isinstance(ACTIVITY_CEILINGS, MappingProxyType)
    assert dict(ACTIVITY_CEILINGS) == {
        Audience.PRIVATE: 'raw_live',
        Audience.SEMI_PUBLIC: 'raw_live',
        Audience.PUBLIC: 'summarized',
    }
    assert activity_ceiling('unknown') == 'off'

    ws_priv = tmp_path / 'ws_priv'
    ws_pub = tmp_path / 'ws_pub'
    ws_priv.mkdir()
    ws_pub.mkdir()
    routes_file = tmp_path / 'routes.json'
    routes_file.write_text(json.dumps({
        'schema_version': 3,
        'platforms': {
            'qq': {
                'owner_user_id': '10001',
                'groups': {
                    '100000011': {'access': 'private', 'workspace': str(ws_priv), 'enabled': True},
                    '100000022': {'access': 'public', 'workspace': str(ws_pub), 'enabled': True},
                },
            },
        },
    }))
    cfg = {'qq_owner_user_id': '10001'}
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        store.plugin_config = cfg
        table = RouteTable(routes_file, root=cfg)
        store.event_route_table = table
        delivery = Delivery(store, {})
        delivery.live_policy = LivePolicy(tmp_path / 'live-policy.json')
        app = create_app(store, delivery, route_table=table, service_config=cfg, run_delivery=False)

        priv_sess = Session('qq:100000011', Target('qq', '100000011'), str(ws_priv), config={'access': 'private'})
        pub_sess = Session('qq:100000022', Target('qq', '100000022'), str(ws_pub), config={'access': 'public'})
        store.put_session(priv_sess)
        store.put_session(pub_sess)

        store.ingest(priv_sess.session_id, 'qq:100000011:1', (Part('text', text='owner help'),),
                     actor='10001', target=priv_sess.target, source_context={'source_message_id': '1'})
        owner_token = store.issue_lease(priv_sess.session_id, store.take_box(priv_sess.session_id).turn_id)

        store.ingest(pub_sess.session_id, 'qq:100000022:2', (Part('text', text='member help'),),
                     actor='20002', target=pub_sess.target, source_context={'source_message_id': '2'})
        pub_token = store.issue_lease(pub_sess.session_id, store.take_box(pub_sess.session_id).turn_id)

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            owner_text = (await client.get('/v1/help', params={'format': 'text'},
                                           headers={'X-Azimuth-Task': owner_token})).text
            assert owner_text.count('GET /v1/task-authority 查询当前任务') == 1
            assert owner_text.count('Governance operations:') == 1
            owner_routes = set((await client.get('/v1/help', headers={'X-Azimuth-Task': owner_token})).json()['routes'])
            assert {'GET /v1/qq/groups', 'POST /v1/qq/groups/preview', 'POST /v1/qq/groups/apply', 'GET /v1/subthreads'} <= owner_routes

            pub_routes = set((await client.get('/v1/help', headers={'X-Azimuth-Task': pub_token})).json()['routes'])
            for admin_route in ('GET /v1/qq/groups', 'POST /v1/qq/groups/preview', 'POST /v1/qq/groups/apply', 'GET /v1/subthreads'):
                assert admin_route not in pub_routes
            pub_docs = (await client.get('/v1/docs', headers={'X-Azimuth-Task': pub_token})).text
            assert '/v1/qq/groups' not in pub_docs and '/v1/subthreads' not in pub_docs


def test_for_origin_preserves_inherited_tag_and_wildcard_grants_without_resurrecting_overrides():
    policy_cfg = {
        'personal': False,
        'aliases': {'qq:10': 'lead', 'qq:20': 'global_member'},
        'field_aliases': {'qq:202': 'field:shared'},
        'fields': {
            'qq:101': {'access': 'semi_public', 'tags': ['team']},
            'field:shared': {'access': 'semi_public', 'tags': ['team']},
            'qq:203': {'access': 'semi_public', 'tags': ['team', 'restricted']},
        },
        'rules': [
            # Unrestricted tag admin must not be downgraded or stripped by a narrow origin_field rule.
            {'user': 'lead', 'field': 'tag:team', 'level': 'admin'},
            {'user': 'lead', 'field': 'qq:202', 'level': 'read',
             'origin_field': 'qq:101', 'operations': ['instructions.read']},
            # Unrestricted wildcard member + narrow tag op must both survive an origin_field narrow rule.
            {'user': 'global_member', 'field': '*', 'level': 'member'},
            {'user': 'global_member', 'field': 'tag:restricted', 'level': 'read', 'operations': ['policy.read']},
            {'user': 'global_member', 'field': 'tag:team', 'level': 'admin',
             'origin_field': 'qq:101', 'operations': ['policy.write']},
            {'user': 'global_member', 'field': 'qq:202', 'level': 'admin',
             'origin_field': 'qq:101', 'operations': ['overlay.write']},
        ],
    }
    policy = FieldPolicy.from_runtime_config({}, policy_cfg)
    selected = policy.for_origin('qq:101')

    assert selected.resolve_level('qq:10', 'qq:202') == 'admin'
    assert selected.unrestricted('qq:10', 'qq:202', 'admin')
    assert selected.operation_allowed('qq:10', 'qq:202', 'instructions.read', required_level='read')

    # On field:shared (no tag:restricted override), wildcard 'member' is preserved alongside tag/field origin ops.
    assert selected.resolve_level('qq:20', 'qq:202') == 'admin'
    assert selected.unrestricted('qq:20', 'qq:202', 'member')
    assert not selected.unrestricted('qq:20', 'qq:202', 'admin')
    assert selected.operation_allowed('qq:20', 'qq:202', 'policy.write', required_level='admin')
    assert selected.operation_allowed('qq:20', 'qq:202', 'overlay.write', required_level='admin')

    # On qq:203 (explicit non-origin tag:restricted override blocked '*'), '*' is NOT resurrected.
    assert selected.resolve_level('qq:20', 'qq:203') == 'admin'
    assert not selected.unrestricted('qq:20', 'qq:203', 'member')
    assert selected.operation_allowed('qq:20', 'qq:203', 'policy.read', required_level='read')
    assert selected.operation_allowed('qq:20', 'qq:203', 'policy.write', required_level='admin')


@pytest.mark.asyncio
async def test_managed_grant_strips_core_privileges_and_narrows_surfaces_and_help(tmp_path):
    from contextlib import closing
    import httpx
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.exposure.profile import PUBLIC
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.message_app import create_app

    policy = FieldPolicy.from_runtime_config({}, {
        'aliases': {'slack:U_OWN': 'owner'},
        'fields': {'slack:C_SEMI': {'access': 'semi_public'}, 'slack:C_PRIV': {'access': 'private'}},
        'rules': [{'user': 'slack:U_COL', 'field': 'slack:C_SEMI', 'level': 'member'}],
    })
    sneaky = ['custom.op', 'search', 'host_ops', 'control.login', 'preferences.write',
              'c2c_send', 'qq.groups', 'calibration', 'service_admin', 'memory']

    collab_grant = compile_grant(
        Principal('slack:U_COL'), 'slack:C_SEMI', 'semi_public',
        GrantContext(policy=policy, route={'managed_capabilities': {'collaborator': sneaky}}),
    )
    assert collab_grant.managed_origin == 'collaborator'
    assert collab_grant.api_surfaces == PUBLIC
    assert collab_grant.allowed_actions == frozenset({'custom.op', 'search'})
    for forbidden in ('host_ops', 'control.login', 'preferences.write', 'c2c_send', 'qq.groups', 'calibration'):
        assert not collab_grant.allows(forbidden)

    for bg_origin in ('observer', 'scheduled'):
        bg_grant = compile_grant(
            Principal('slack:U_OWN'), 'slack:C_PRIV', 'private',
            GrantContext(policy=policy, route={
                'managed_origin': bg_origin,
                'managed_capabilities': {bg_origin: sneaky},
            }),
        )
        assert bg_grant.managed_origin == bg_origin
        assert bg_grant.api_surfaces == PUBLIC
        assert bg_grant.allowed_actions == frozenset({'custom.op', 'search'})

    owner_managed = compile_grant(
        Principal('slack:U_OWN'), 'slack:C_PRIV', 'private',
        GrantContext(policy=policy, route={'managed_capabilities': {'owner': [*sneaky]}}),
    )
    assert owner_managed.managed_origin == 'owner'
    assert owner_managed.api_surfaces == PUBLIC
    assert {'custom.op', 'search', 'qq.groups', 'preferences.write', 'calibration'} <= owner_managed.allowed_actions
    for surface_blocked in ('host_ops', 'control.login', 'c2c_send', 'service_admin', 'memory'):
        assert not owner_managed.allows(surface_blocked)

    with closing(Store(tmp_path / 'managed-help.db')) as store:
        store.plugin_config = {'slack_owner_user_id': 'U_OWN', 'plugins_enabled': False}
        sess = Session('slack:C_SEMI', Target('slack', 'C_SEMI', '1.1'), str(tmp_path), config={
            'access': 'semi_public',
            'managed_capabilities': {'collaborator': sneaky},
        })
        store.put_session(sess)
        store.ingest(sess.session_id, 'slack:C_SEMI:1.1', (Part('text', text='hi'),),
                     actor='U_COL', target=sess.target, source_context={'message_ts': '1.1'})
        turn_id = store.take_box(sess.session_id).turn_id
        token = store.issue_lease(sess.session_id, turn_id)
        app = create_app(store, Delivery(store, {}), service_config=store.plugin_config, run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                     headers={'X-Azimuth-Task': token}) as client:
            help_json = (await client.get('/v1/help')).json()
            assert set(help_json['surfaces']) <= set(PUBLIC)
            for route_str in help_json['routes']:
                method, path = route_str.split(' ', 1)
                assert (
                    (method, path) in {('POST', '/v1/operation'), ('POST', '/v1/transfer-input'),
                                       ('GET', '/v1/media'), ('GET', '/v1/grant'),
                                       ('GET', '/v1/help'), ('GET', '/v1/docs')}
                    or (method == 'POST' and path.startswith('/v1/assets/'))
                )


def test_qq_revocable_route_selections_delegated_to_surface_behavior(tmp_path):
    from contextlib import closing
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.policy.routes.routes import RouteTable

    routes_file = tmp_path / 'routes.json'
    routes_file.write_text(json.dumps({
        'schema_version': 3,
        'platforms': {'qq': {'groups': {'100000011': {'access': 'private', 'workspace': str(tmp_path)}}}},
    }))
    root = {'qq_owner_user_id': '10001', 'qq_legacy_behavior_key': 'legacy_persona_slot', 'plugins_enabled': False}
    with closing(Store(tmp_path / 'core.db')) as store:
        store.plugin_config = root
        table = RouteTable(routes_file, root=root)
        store.event_route_table = table
        captured = {}

        class InspectingCompiler:
            def compile(self, principal, field, audience, context):
                captured.update(context.route)
                return TurnGrant(audience)

        sess = Session('qq:100000011', Target('qq', '100000011'), str(tmp_path), config={
            'access': 'private',
            'group_behavior': {'role': 'frontstage'},
            'workspace_tuning': {'group_id': '100000011'},
            'legacy_persona_slot': {'old': True},
        })
        store.put_session(sess)
        runtime_grant(store, sess, TaskAuthority('t1', 'qq:10001', 'qq:100000011', sess.session_id),
                      compiler=InspectingCompiler())
        for revoked in ('group_behavior', 'workspace_tuning', 'legacy_persona_slot'):
            assert revoked not in captured
