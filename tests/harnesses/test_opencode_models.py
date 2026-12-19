"""OpenCode selection stays opt-in and every advertised alias round-trips."""
from dataclasses import asdict, replace

import pytest

from azimuthd.core.edge.ports.contracts import IngressContext, ModelCommand, Session, SpawnSession, Target
from azimuthd.core.host.composition.control_actions import ControlExecutor
from azimuthd.core.policy.models.model_roles import normalize_spec, pack_session, unpack_session
from azimuthd.harnesses.common.model_policy import apply_choice, model_matches, model_shorthands, opencode_choice, resolve_spawn_choice
from azimuthd.core.host.composition.ledger import Store


def _installation_owner(store, platform):
    actor = 'U_OWNER' if platform == 'slack' else '10001'
    store.plugin_config = {f'{platform}_owner_user_id': actor}
    return IngressContext(source_key=f'{platform}:channel:1', actor=actor)


def choices():
    return {'oc/' + model: {'backend': 'opencode', 'provider': 'google-ai-plan', 'model': model,
                            'opencode_variants': ['low', 'medium', 'high', 'xhigh']}
            for model in ('gemini-4-neon', 'gemini-4-carbon', 'gemini-4-hydrogen',
                          'gemini-3.5-flash-lite', 'gemini-flash-lite-latest', 'gpt-6.2-sol')}


@pytest.mark.parametrize('token,model,effort', [
    ('oc/4n', 'gemini-4-neon', None), ('OC:4c', 'gemini-4-carbon', None),
    ('opencode/4h', 'gemini-4-hydrogen', None), ('OpenCode:3.5fl', 'gemini-3.5-flash-lite', None),
    ('oc/fl-latest', 'gemini-flash-lite-latest', None), ('oc/fll', 'gemini-flash-lite-latest', None),
    ('oc/4nxh', 'gemini-4-neon', 'xhigh'), ('oc/4nh', 'gemini-4-neon', 'high'),
    ('oc/4nm', 'gemini-4-neon', 'medium'), ('oc/4nl', 'gemini-4-neon', 'low'),
    ('oc/gemini-4-neon-xhigh', 'gemini-4-neon', 'xhigh'),
    ('oc/google-ai-plan/4n', 'gemini-4-neon', None), ('oc/6.2s', 'gpt-6.2-sol', None),
    ('oc/4-ne', 'gemini-4-neon', None),
])
async def test_explicit_selectors(token, model, effort):
    session = Session('s', Target('cli', 'local'), '.', 'codex', config={})
    result = await resolve_spawn_choice(None, session, model=token, catalog=lambda _: (choices(), []))
    assert result['model'] == model and result['provider'] == 'google-ai-plan'
    assert result.get('effort') == effort


def test_all_aliases_and_bare_isolation():
    pool = choices()
    for name, aliases in model_shorthands(pool).items():
        assert aliases
        for alias in aliases:
            assert alias.startswith('oc/')
            assert model_matches(alias, pool) == [name]
    for token in ('4n', '4c', '4h', '3.5fl', 'fll', 'gemini-4-neon'):
        assert model_matches(token, pool) == []
    limited = choices()
    limited['oc/gemini-4-neon']['opencode_variants'] = ['high']
    with pytest.raises(ValueError, match='unsupported_effort'):
        opencode_choice('4nxh', limited)


def test_collision_needs_provider():
    route = choices()['oc/gemini-4-neon']
    pool = {'oc/' + provider + '/gemini-4-neon': {**route, 'provider': provider}
            for provider in ('google-ai-plan', 'other')}
    assert len(model_matches('oc/4n', pool)) == 2
    with pytest.raises(ValueError, match='model_ambiguous'):
        opencode_choice('4n', pool)
    assert opencode_choice('other/4n', pool)['provider'] == 'other'
    for name, aliases in model_shorthands(pool).items():
        for alias in aliases:
            assert model_matches(alias, pool) == [name]


@pytest.mark.parametrize('path,config,expected', [
    ('provider', {}, 20),
    ('model', {}, 20),
    ('config', {}, 20),
    ('integration', {}, 20),
    ('provider', {'opencode_catalog_timeout': 90}, 90),
    ('model', {'opencode_catalog_timeout': 90}, 90),
    ('config', {'opencode_catalog_timeout': 90}, 90),
    ('integration', {'opencode_catalog_timeout': 90}, 90),
    ('provider', {'harnesses': {'opencode': {'catalog_timeout': 90}}}, 90),
    ('model', {'harnesses': {'opencode': {'catalog_timeout': 90}}}, 90),
    ('config', {'harnesses': {'opencode': {'catalog_timeout': 90}}}, 90),
    ('integration', {'harnesses': {'opencode': {'catalog_timeout': 90}}}, 90),
    ('integration', {'opencode_catalog_timeout': 45,
                     'harnesses': {'opencode': {'catalog_timeout': 90}}}, 45),
    ('session?limit=1', {'opencode_catalog_timeout': 90}, 10),
])
async def test_catalog_request_honors_initialization_timeout(path, config, expected):
    import httpx
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness

    def respond(request):
        assert request.extensions['timeout']['read'] == expected
        return httpx.Response(200, json={'data': []})

    run = OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode', config=config)
    async with httpx.AsyncClient(base_url='http://opencode/api/', timeout=10,
                                 transport=httpx.MockTransport(respond)) as client:
        run.client = client
        assert await run._request('GET', path) == {'data': []}


async def test_catalog_waits_for_provider_and_model_snapshots():
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    run = OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode', config={
        'opencode_config': {'providers': {'mock': {}}}, 'opencode_catalog_timeout': 1})
    snapshots = iter(([], [{'id': 'mock'}]))
    calls = []

    async def request(method, path):
        calls.append(path)
        if path == 'config':
            return []
        if path == 'integration':
            return {'data': []}
        if path == 'provider':
            return {'data': next(snapshots)}
        return {'data': [{'providerID': 'mock', 'id': 'probe', 'enabled': True}]}

    run._request = request
    providers, models = await run._catalog_rows()
    assert providers == [{'id': 'mock'}]
    assert models[0]['id'] == 'probe'
    assert calls == ['config', 'provider', 'model', 'integration'] * 2


@pytest.mark.parametrize('config,expected', [
    ({}, 20),
    ({'harnesses': {'opencode': {'catalog_timeout': 90}}}, 90),
    ({'opencode_catalog_timeout': 45,
      'harnesses': {'opencode': {'catalog_timeout': 90}}}, 45),
])
@pytest.mark.parametrize('target', [None, {'providerID': 'mock', 'id': 'probe'}])
async def test_catalog_wait_honors_initialization_timeout(monkeypatch, config, expected, target):
    import azimuthd.harnesses.opencode.opencode as opencode
    run = opencode.OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode', config=config)
    original_timeout = opencode.asyncio.timeout
    budgets = []

    def timeout(delay):
        budgets.append(delay)
        return original_timeout(delay)

    async def request(method, path):
        if path == 'config':
            return [{'info': {'providers': {'mock': {}}}}]
        if path == 'integration':
            return {'data': [{'id': 'builtin', 'connections': []}]}
        if path == 'provider':
            return {'data': [{'id': 'mock'}]}
        return {'data': [{'providerID': 'mock', 'id': 'probe', 'enabled': True}]}

    monkeypatch.setattr(opencode.asyncio, 'timeout', timeout)
    run._request = request
    await run._catalog_rows(target=target)
    assert budgets == [expected]


@pytest.mark.parametrize('configured', [False, True])
async def test_catalog_cold_start_timeout_raises_when_no_model_is_ready(configured):
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    run = OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode', config={
        'opencode_config': {'providers': {'mock': {}}} if configured else {},
        'opencode_catalog_timeout': .01})

    async def request(method, path):
        if path == 'config':
            return []
        if path == 'integration':
            return {'data': []}
        return {'data': []}

    run._request = request
    with pytest.raises(TimeoutError):
        await run._catalog_rows()


async def test_catalog_initialized_without_connected_provider_returns_without_waiting():
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    run = OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode', config={
        'opencode_catalog_timeout': 1})
    calls = []

    async def request(method, path):
        calls.append(path)
        if path == 'config':
            return []
        if path == 'integration':
            return {'data': [{'id': 'builtin', 'connections': []}]}
        if path == 'provider':
            return {'data': [{'id': 'builtin'}]}
        return {'data': []}

    run._request = request
    providers, rows = await run._catalog_rows()
    assert providers == [{'id': 'builtin'}]
    assert rows == []
    assert calls == ['config', 'provider', 'model', 'integration']


async def test_catalog_waits_for_integration_registry_before_returning_empty_profile():
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    run = OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode', config={
        'opencode_catalog_timeout': 1})
    snapshots = 0

    async def request(method, path):
        nonlocal snapshots
        if path == 'config':
            return []
        if path == 'provider':
            return {'data': [{'id': 'builtin'}, {'id': 'google-ai-plan'}]}
        if path == 'model':
            return {'data': [{'providerID': 'google-ai-plan', 'id': 'probe', 'enabled': True}]}
        snapshots += 1
        integrations = [] if snapshots == 1 else [{'id': 'google-ai-plan', 'connections': [{}]}]
        return {'data': integrations}

    run._request = request
    _, rows = await run._catalog_rows()
    assert snapshots == 2
    assert rows[0]['id'] == 'probe'
    assert run._catalog_allowed == {'google-ai-plan'}


async def test_catalog_timeout_adds_unavailable_note(tmp_path, monkeypatch):
    import azimuthd.harnesses.common.model_policy as selection
    import azimuthd.harnesses.agy.gemini_api as gemini_api
    import azimuthd.harnesses.opencode.opencode as opencode

    async def unavailable(_):
        raise TimeoutError

    monkeypatch.setattr(opencode, 'catalog', unavailable)
    monkeypatch.setattr(gemini_api, 'catalog', lambda _: {})
    monkeypatch.setattr(selection, 'codex_catalog_routes', lambda *args, **kwargs: {})
    monkeypatch.setattr(selection, '_fetch_dsh_models', lambda *args: ({}, []))
    session = Session('s', Target('cli', 'local'), str(tmp_path), 'codex', config={
        'codex_executable': str(tmp_path / 'missing-codex'),
        'agy_executable': str(tmp_path / 'missing-agy'), 'harnesses': {'opencode': {}}})
    _, notes = await selection.catalogs(session)
    assert 'OpenCode catalog unavailable: TimeoutError' in notes


async def test_control_persistence_spawn_and_scope(tmp_path):
    store = Store(str(tmp_path / 'core.db'))
    target = Target('slack', 'channel', 'thread')
    session = Session('s', target, str(tmp_path), 'codex', config={'model': 'gpt-6.2-sol'})
    store.put_session(session)
    owner = _installation_owner(store, 'slack')
    executor = ControlExecutor(store, catalog=lambda _: (choices(), []), context=owner)
    try:
        result = await executor.execute(ModelCommand(target=target, session_id='s', argument='oc/4nxh'))
        assert result.ok, result
        saved = store.session('s')
        assert saved.harness == 'opencode'
        assert saved.config['provider'] == 'google-ai-plan'
        assert saved.config['effort'] == 'xhigh'
        restored = unpack_session(pack_session(asdict(saved)))
        assert restored['config']['provider'] == 'google-ai-plan'
        assert restored['config']['effort'] == 'xhigh'
        result = await executor.execute(SpawnSession(target=Target('slack', 'channel', 'new'), base_session_id='s',
            model_name='oc/4c', new_session_id='child'))
        assert result.ok, result
        assert store.session('child').config['model'] == 'gemini-4-carbon'
        for boundary, context in [
            ({'access': 'public'}, owner),
            ({'access': 'semi_public'}, replace(owner, actor='U_COLLABORATOR')),
            ({'isolated_context': True}, owner),
        ]:
            scoped = replace(session, config={**session.config, **boundary})
            store.put_session(scoped)
            result = await ControlExecutor(store, catalog=lambda _: (choices(), []), context=context).execute(
                ModelCommand(target=target, session_id='s', argument='oc/4n'))
            assert not result.ok, (boundary, result)
            assert store.session('s') == scoped
    finally:
        store.close()


async def test_no_native_default_and_normalization():
    session = Session('s', Target('cli', 'local'), '.', 'codex', config={})
    with pytest.raises(ValueError, match='model_unavailable'):
        await resolve_spawn_choice(None, session, model='oc')
    configured = replace(session, config={'harnesses': {'opencode': {'model':'4n'}}})
    choice = await resolve_spawn_choice(None, configured, model='opencode', catalog=lambda _: (choices(), []))
    assert choice['model'] == 'gemini-4-neon' and choice['provider'] == 'google-ai-plan'
    assert normalize_spec('OC:mock/probe') == {'harness':'opencode', 'provider':'mock', 'model':'probe'}
    assert normalize_spec({'harness': 'OC', 'model': 'mock/probe'}) == {
        'harness':'opencode', 'provider':'mock', 'model':'probe'}


async def test_configured_bare_oc_command_resolves_provider(tmp_path):
    store = Store(str(tmp_path / 'bare.db'))
    target = Target('slack', 'channel', 'thread')
    session = Session('s', target, str(tmp_path), 'codex', config={
        'harnesses': {'opencode': {'model': '4n'}}})
    store.put_session(session)
    try:
        result = await ControlExecutor(store, catalog=lambda _: (choices(), []),
                                       context=_installation_owner(store, 'slack')).execute(
            ModelCommand(target=target, session_id='s', argument='oc'))
        assert result.ok, result
        assert store.session('s').config['provider'] == 'google-ai-plan'
    finally:
        store.close()


async def test_role_resolves_qualified_opencode_model(monkeypatch):
    from types import SimpleNamespace
    import azimuthd.harnesses.common.model_policy as selection
    route = choices()['oc/gemini-4-neon']
    pool = {'oc/' + provider + '/gemini-4-neon': {**route, 'provider': provider}
            for provider in ('google-ai-plan', 'other')}
    table = SimpleNamespace(data={'model_roles': {'worker': {
        'harness': 'opencode', 'provider': 'other', 'model': '4n', 'effort': 'high'}}})
    monkeypatch.setattr(selection, '_routes', lambda _: table)
    session = Session('s', Target('cli', 'local'), '.', 'codex', config={})
    choice = await resolve_spawn_choice(None, session, model='role:worker', catalog=lambda _: (pool, []))
    assert (choice['provider'], choice['model'], choice['effort']) == ('other', 'gemini-4-neon', 'high')


def test_explicit_google_plan_role_fallback_is_honored():
    from azimuthd.core.policy.models.model_roles import resolve_effective_model
    primary = {'harness': 'codex', 'model': 'gpt-6.2-sol', 'fallbacks': [
        {'harness': 'opencode', 'provider': 'google-ai-plan', 'model': 'gemini-4-neon'},
        {'harness': 'opencode', 'provider': 'other', 'model': 'probe'}]}
    selected, source, _ = resolve_effective_model({'model_roles': {'default': primary}},
        'slack', 'channel', available=lambda spec: spec['harness'] == 'opencode')
    assert selected['provider'] == 'google-ai-plan'
    assert source.endswith(':fallback')


async def test_fallback_isolated_from_google_plan_and_agy_cooldown(tmp_path):
    from azimuthd.core.edge.ports.contracts import CortexError
    from azimuthd.harnesses import FallbackHarness
    from azimuthd.harnesses.common.availability import ProviderAvailability, availability_domain
    from harness_test_support import Backend, box, discard, session

    availability = ProviderAvailability(tmp_path / 'availability.json')
    calls = []
    current = session(preferred_harness='codex', transient_retry={'max_retries': 0}, model_fallbacks=[
        {'harness': 'opencode', 'provider': 'google-ai-plan', 'model': 'gemini-4-neon'},
        {'harness': 'opencode', 'provider': 'other', 'model': 'probe'}])
    harness = FallbackHarness(current, factories={
        'codex': lambda: Backend('codex', calls, error=CortexError('capacity_unavailable', category='harness')),
        'opencode': lambda: Backend('opencode', calls)}, availability=availability)
    try:
        result = await harness.run(current, box(), discard)
        assert result.parts[0].text == 'opencode answer'
        assert calls[-1][1].config['provider'] == 'google-ai-plan'
        domain = availability_domain('opencode', 'gemini-4-neon', 'google-ai-plan')
        assert domain == 'opencode:google-ai-plan:gemini-4-neon'
        availability.record_failure('opencode', 'quota_exhausted', domain=domain)
        assert availability.cooldown('agy', 'gemini-4-neon') is None
    finally:
        await harness.close()


async def test_bare_fast_path_excludes_configured_opencode():
    session = Session('s', Target('cli', 'local'), '.', 'opencode', config={
        'model':'gemini-4-neon', 'provider':'google-ai-plan',
        'harnesses':{'opencode':{'model':'gemini-4-neon', 'provider':'google-ai-plan'}}})
    async def no_models(_session, *, store=None, include_efforts=False, harness=None):
        assert harness == 'native'
        return {}, []
    from unittest.mock import patch
    with patch('azimuthd.harnesses.common.model_policy.catalogs', no_models):
        with pytest.raises(ValueError, match='model_unavailable'):
            await resolve_spawn_choice(None, session, model='gemini-4-neon')


async def test_help_keeps_one_selector_per_model_and_hides_shared_rows(tmp_path):
    from azimuthd.core.cognition.projection.task_help import snapshot
    store = Store(str(tmp_path / 'help.db'))
    owner = _installation_owner(store, 'slack')
    session = Session('s', Target('slack','channel','thread'), str(tmp_path), 'codex')
    store.put_session(session)
    try:
        data = await snapshot(store, session, actor=owner.actor, topic='models',
                              catalog_reader=lambda _: (choices(), []))
        assert len(data['models']) == len(choices())
        assert {item['switch_command'] for item in data['models']} == {'!m ' + name for name in choices()}
        for scope in ('public', 'semi_public'):
            scoped = replace(session, config={'access': scope, 'public_model_list_enabled':True})
            data = await snapshot(store, scoped, actor='U_COLLABORATOR', topic='models',
                                  catalog_reader=lambda _: (choices(), []))
            assert data['models'] == []
    finally:
        store.close()


@pytest.mark.parametrize('other', ['disabled', 'empty'])
async def test_catalog_and_validation_keep_healthy_provider(other):
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    run = OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode', config={
        'opencode_config': {'providers': {'healthy': {}, 'other': {}}}, 'opencode_catalog_timeout': .25})
    row = {'providerID': 'healthy', 'id': 'probe', 'enabled': True, 'variants': [{'id': 'high'}]}

    async def request(method, path):
        if path == 'config':
            return []
        if path == 'integration':
            return {'data': []}
        if path == 'provider':
            return {'data': [{'id': 'healthy'}, {'id': 'other', 'activation': 'disabled' if other == 'disabled' else 'active'}]}
        return {'data': [row]}

    run._request = request
    await run._validate_model({'providerID': 'healthy', 'id': 'probe', 'variant': 'high'})
    _, models = await run._catalog_rows()
    assert models == [row]
    assert 'healthy' in run._catalog_allowed
    assert ('other' in run._catalog_allowed) == (other == 'empty')


async def test_catalog_waits_for_oauth_models_after_builtin_snapshot():
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    run = OpenCodeHarness()
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'codex', config={'opencode_catalog_timeout': 1})
    snapshots = 0

    async def request(method, path):
        nonlocal snapshots
        if path == 'config':
            return [{'info': {'providers': {'opencode': {}}}}]
        if path == 'integration':
            return {'data': [{'id': 'google-ai-plan', 'connections': [{'id': 'connected'}]}]}
        if path == 'provider':
            return {'data': [{'id': 'opencode'}, {'id': 'google-ai-plan'}]}
        snapshots += 1
        rows = [{'providerID': 'opencode', 'id': 'builtin', 'enabled': True}]
        if snapshots >= 3:
            rows.append({'providerID': 'google-ai-plan', 'id': 'oauth-model', 'enabled': True})
        return {'data': rows}

    run._request = request
    _, rows = await run._catalog_rows()
    assert snapshots == 3
    assert {row['providerID'] for row in rows} == {'opencode', 'google-ai-plan'}


@pytest.mark.parametrize('platform', ['slack', 'qq'])
@pytest.mark.parametrize('argument', ['oc/4nxh', 'list'])
async def test_opencode_selection_failure_keeps_catalog_notes(tmp_path, platform, argument):
    from importlib import import_module
    store = Store(str(tmp_path / 'notes.db'))
    session = Session('s', Target(platform, 'local'), str(tmp_path), 'codex', config={})
    store.put_session(session)
    try:
        result = await ControlExecutor(
            store, context=_installation_owner(store, platform),
            catalog=lambda _: ({}, ['OpenCode catalog unavailable: TimeoutError'])
        ).execute(ModelCommand(target=session.target, session_id=session.session_id, argument=argument))
        assert result.ok == (argument == 'list')
        assert result.code == ('catalog' if argument == 'list' else 'model_unavailable')
        assert result.data['notes'] == ['OpenCode catalog unavailable: TimeoutError']
        rendered = import_module(f'azimuthd.surfaces.{platform}.product.commands').present(store, session, result, None)
        assert 'OpenCode catalog unavailable: TimeoutError' in rendered[0].text
        assert store.session('s') == session
    finally:
        store.close()


@pytest.mark.parametrize('action', ['status', 'models'])
def test_cli_uninitialized_profile_is_read_only(tmp_path, capsys, action):
    import json
    from azimuthd.harnesses.opencode.opencode_cli import main
    root = tmp_path / 'new-profile'
    assert main([action, '--profile-dir', str(root)]) == 0
    assert json.loads(capsys.readouterr().out)['initialized'] is False
    assert not root.exists()


@pytest.mark.parametrize('extra', [[], ['google-ai-plan', '--method', 'oauth', '--answer', 'key=value']])
def test_cli_login_uses_standalone_and_forwards_arguments(tmp_path, monkeypatch, extra):
    from azimuthd.harnesses.opencode import opencode_cli
    calls = []

    def login(command, *, env):
        calls.append(command)
        assert env['HOME'] == str(tmp_path / 'profile' / 'home')
        return 0

    monkeypatch.setattr(opencode_cli.subprocess, 'call', login)
    assert opencode_cli.main(['login', '--profile-dir', str(tmp_path / 'profile'),
                              '--executable', 'native-opencode', *extra]) == 0
    assert calls == [['native-opencode', '--standalone', 'auth', 'login', *extra]]


async def test_catalog_uninitialized_profile_is_zero_touch(tmp_path, monkeypatch):
    from azimuthd.core.edge.ports.contracts import CortexError
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness, catalog

    async def unexpected_start(*args, **kwargs):
        pytest.fail('Uninitialized catalog started OpenCode')

    monkeypatch.setattr(OpenCodeHarness, '_start', unexpected_start)
    root = tmp_path / 'new-profile'
    session = Session('s', Target('cli', 'local'), str(tmp_path), 'codex', config={
        'harnesses': {'opencode': {'profile_dir': str(root)}}})
    assert await catalog(session) == {}
    assert not root.exists()
    foreign = tmp_path / 'foreign'
    foreign.mkdir(mode=0o755)
    foreign.chmod(0o755)
    sentinel = foreign / 'sentinel'
    sentinel.write_text('KEEP')
    root.symlink_to(foreign, target_is_directory=True)
    with pytest.raises(CortexError) as error:
        await catalog(session)
    assert error.value.code == 'validation_error'
    assert foreign.stat().st_mode & 0o777 == 0o755
    assert sentinel.read_text() == 'KEEP'
    assert list(foreign.iterdir()) == [sentinel]


@pytest.mark.parametrize('server', [False, True])
def test_managed_environment_applies_harness_variables_before_isolation(tmp_path, server):
    import json
    from azimuthd.harnesses.opencode.opencode_profile import managed_environment
    root = tmp_path / 'profile'
    configured = {
        'HTTP_PROXY': 'http://proxy.example:8080', 'HTTPS_PROXY': 'http://proxy.example:8081',
        'HOME': '/foreign-home', 'XDG_DATA_HOME': '/foreign-data', 'XDG_CONFIG_HOME': '/foreign-config',
        'XDG_STATE_HOME': '/foreign-state', 'XDG_CACHE_HOME': '/foreign-cache', 'XDG_RUNTIME_DIR': '/foreign-runtime',
        'OPENCODE_CONFIG_CONTENT': 'foreign-config', 'OPENCODE_SERVER_PASSWORD': 'foreign-password',
        'OPENCODE_CONFIG': '/foreign-file', 'OPENCODE_CONFIG_PROJECT_DISABLE': '0',
        'ALL_PROXY': 'socks5://foreign:8080', 'all_proxy': 'socks5://foreign:8081',
        'NO_PROXY': 'upper.example', 'no_proxy': 'lower.example', 'CORTEX_TASK_TOKEN': 'stale-lease',
    }
    native_config = {'providers': {'mock': {}}}
    session = Session('s', Target('cli', 'local'), str(tmp_path), 'opencode', config={
        'opencode_profile_dir': str(root), 'opencode_config': native_config,
        'environment': {'HTTP_PROXY': 'http://session.example:8080'},
        'harnesses': {'opencode': {'environment': configured}}})
    env = managed_environment(session, server=server)
    assert env['HTTP_PROXY'] == configured['HTTP_PROXY']
    assert env['HTTPS_PROXY'] == configured['HTTPS_PROXY']
    for key, directory in (('HOME', 'home'), ('XDG_DATA_HOME', 'data'), ('XDG_CONFIG_HOME', 'config'),
                           ('XDG_STATE_HOME', 'state'), ('XDG_CACHE_HOME', 'cache')):
        assert env[key] == str(root / directory)
    assert not {'ALL_PROXY', 'all_proxy', 'XDG_RUNTIME_DIR', 'OPENCODE_CONFIG', 'CORTEX_TASK_TOKEN'} & env.keys()
    assert env['OPENCODE_CONFIG_PROJECT_DISABLE'] == '1'
    assert json.loads(env['OPENCODE_CONFIG_CONTENT']) == native_config
    if server:
        assert env['OPENCODE_SERVER_PASSWORD'] != configured['OPENCODE_SERVER_PASSWORD']
    else:
        assert 'OPENCODE_SERVER_PASSWORD' not in env
    assert env['NO_PROXY'] == env['no_proxy'] == 'upper.example,lower.example,127.0.0.1,localhost'


@pytest.mark.parametrize('action', ['login', 'status', 'models'])
def test_cli_config_passes_harness_environment_to_native_commands(tmp_path, monkeypatch, action):
    import json
    from azimuthd.harnesses.opencode import opencode_cli
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    from azimuthd.harnesses.opencode.opencode_profile import managed_environment, profile_dir
    cfg = {'harnesses': {'opencode': {'profile_dir': str(tmp_path / 'profile'),
        'executable': 'native-opencode', 'environment': {'HTTPS_PROXY': 'http://proxy.example:8080'}}}}
    config_path = tmp_path / 'root.json'
    config_path.write_text(json.dumps(cfg))
    profile_dir(cfg, initialize=True)
    native_environments = []

    def login(command, *, env):
        assert command == ['native-opencode', '--standalone', 'auth', 'login']
        native_environments.append(env)
        return 0

    async def start(run, session, *, include_mcp):
        assert include_mcp is False
        native_environments.append(managed_environment(session, include_mcp=include_mcp))

    async def catalog_rows(run):
        run._catalog_allowed = set()
        return [], []

    monkeypatch.setattr(opencode_cli.subprocess, 'call', login)
    monkeypatch.setattr(OpenCodeHarness, '_start', start)
    monkeypatch.setattr(OpenCodeHarness, '_catalog_rows', catalog_rows)
    assert opencode_cli.main([action, '--config', str(config_path)]) == 0
    assert len(native_environments) == 1
    assert native_environments[0]['HTTPS_PROXY'] == 'http://proxy.example:8080'


@pytest.mark.parametrize('scope', [None, 'public', 'semi_public', 'isolated_context'])
def test_slack_bindings_sync_root_and_runtime_opencode_config(tmp_path, scope):
    import json
    from azimuthd.core.host.lifecycle.daemon import load_config
    from azimuthd.surfaces.slack.product.bindings import SlackBindings
    root_path = tmp_path / 'root.json'
    root_path.write_text(json.dumps({'harnesses': {'opencode': {
        'model': 'probe', 'environment': {'HTTPS_PROXY': 'http://root.example:8080'}}},
        'opencode_profile_dir': str(tmp_path / 'profile'), 'opencode_executable': 'root-opencode'}))
    root = load_config(root_path)
    (tmp_path / 'home').mkdir()
    runtime = {'team_id': 'T1', 'bot_user_id': 'B1', 'workspace': str(tmp_path),
        'codex_home': str(tmp_path / 'home'),
        'harnesses': {'opencode': {'environment': {'HTTPS_PROXY': 'http://runtime.example:8080'}}},
        'opencode_executable': 'runtime-opencode'}
    if scope == 'isolated_context':
        runtime['isolated_context'] = True
    elif scope:
        runtime['access'] = scope
    runtime_path = tmp_path / 'slack.json'
    runtime_path.write_text(json.dumps(runtime))
    store = Store(tmp_path / 'slack.db')
    bindings = SlackBindings(store, runtime_path, root=root)
    try:
        session = bindings.resolve(Target('slack', 'C1', '1.000001'))
        expected = {'model': 'probe', 'environment': {'HTTPS_PROXY': 'http://runtime.example:8080'}}
        if scope is None:
            assert session.config['harnesses']['opencode'] == expected
            assert session.config['opencode_profile_dir'] == str(tmp_path / 'profile')
            assert session.config['opencode_executable'] == 'runtime-opencode'
        else:
            assert 'opencode' not in session.config['harnesses']
            assert not {'opencode_profile_dir', 'opencode_executable'} & session.config.keys()
        model_before = session.config['model_binding']
        codex_options = {'executable': 'keep-codex', 'environment': {'KEEP_CODEX': 'yes'}}
        stale = {**session.config, 'harnesses': {**session.config['harnesses'],
            'opencode': {'model': 'stale'}, 'codex': codex_options,
            'agy': {'model': 'keep-agy'}, 'dsh': {'model': 'keep-dsh'}},
            'opencode_profile_dir': '/stale-profile', 'opencode_executable': 'stale-opencode'}
        session = bindings.refresh(replace(session, config=stale))
        if scope is None:
            assert session.config['harnesses']['opencode'] == expected
            assert session.config['opencode_executable'] == 'runtime-opencode'
            runtime.pop('harnesses')
            runtime.pop('opencode_executable')
            runtime_path.write_text(json.dumps(runtime))
            session = bindings.refresh(session)
            assert session.config['harnesses']['opencode'] == root['harnesses']['opencode']
            root.pop('harnesses')
            root.pop('opencode_profile_dir')
            root.pop('opencode_executable')
            session = bindings.refresh(session)
        assert 'opencode' not in session.config['harnesses']
        assert not {'opencode_profile_dir', 'opencode_executable'} & session.config.keys()
        assert session.config['model_binding'] == model_before
        assert session.config.get('model', 'default') == model_before['model']
        assert session.config['harnesses']['codex'] == codex_options
        assert session.config['harnesses']['dsh'] == {'model': 'keep-dsh'}
        assert session.config['harnesses']['agy'] == {'model': 'keep-agy'}
        assert store.session(session.session_id) == session
    finally:
        bindings.close()
        store.close()


@pytest.mark.parametrize('access', ['private', 'public', 'semi_public'])
def test_qq_bindings_sync_root_opencode_config(config, tmp_path, access):
    import json
    from azimuthd.core.host.lifecycle.daemon import load_config
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.surfaces.qq.product.bindings import QQBindings, build_persistent_qq_session, build_session, refresh_public_session
    from azimuthd.surfaces.qq.product.configuration import parse_route
    from route_test_support import route_config
    route, _, root_data = route_config(config, tmp_path, public=access == 'public', agent='codex')
    route['access'] = access
    root_path = tmp_path / 'root.json'
    root_data.update(harnesses={'opencode': {'model': 'probe',
        'environment': {'HTTPS_PROXY': 'http://proxy.example:8080'}}},
        opencode_profile_dir=str(tmp_path / 'profile'), opencode_executable='native-opencode')
    root_path.write_text(json.dumps(root_data))
    root = load_config(root_path)
    parsed = parse_route(route, root)
    store = Store(root['db_path'])
    routes_path = tmp_path / 'routes.json'
    routes_path.write_text(json.dumps({'schema_version': 2, 'qq': {'groups': {route['group_id']: route}}}))
    bindings = QQBindings(store, RouteTable(routes_path, store=store), root)
    try:
        if access != 'public':
            base = build_persistent_qq_session(store, route, root)
            assert ('opencode' in base.config['harnesses']) is (access == 'private')
        session = (build_session(store, route, parsed, root) if access == 'public'
                   else bindings.resolve(Target('qq', route['group_id'])))
        if access == 'private':
            assert session.config['harnesses']['opencode'] == root['harnesses']['opencode']
            assert session.config['opencode_profile_dir'] == str(tmp_path / 'profile')
            assert session.config['opencode_executable'] == 'native-opencode'
        else:
            assert 'opencode' not in session.config['harnesses']
            assert not {'opencode_profile_dir', 'opencode_executable'} & session.config.keys()
        stale = {**session.config, 'harnesses': {**session.config['harnesses'], 'opencode': {'model': 'stale'}},
            'opencode_profile_dir': '/stale-profile', 'opencode_executable': 'stale-opencode'}
        if access == 'private':
            root.pop('harnesses')
            root.pop('opencode_profile_dir')
            root.pop('opencode_executable')
        session = refresh_public_session(store, replace(session, config=stale), route, parsed, root)
        assert 'opencode' not in session.config['harnesses']
        assert not {'opencode_profile_dir', 'opencode_executable'} & session.config.keys()
        assert {'codex', 'agy', 'dsh'} <= session.config['harnesses'].keys()
    finally:
        store.close()


def test_qq_legacy_bindings_inherit_root_opencode_config(tmp_path):
    import json
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.surfaces.qq.product.bindings import QQBindings
    routes_path = tmp_path / 'routes.json'
    routes_path.write_text(json.dumps({'schema_version': 2, 'qq': {'groups': {'74023': {
        'group_id': '74023', 'workspace': str(tmp_path), 'scope': 'private',
        'session_mode': 'persistent', 'agent': 'codex'}}}}))
    root = {'state_dir': str(tmp_path / 'state'), 'harnesses': {'opencode': {'model': 'probe'}}}
    store = Store(tmp_path / 'legacy.db')
    bindings = QQBindings(store, RouteTable(routes_path, store=store), root)
    try:
        session = bindings.resolve(Target('qq', '74023'))
        assert session.config['harnesses']['opencode'] == root['harnesses']['opencode']
        resumed = bindings.resolve(Target('qq', '74023', 'main'))
        assert resumed.session_id == session.session_id
        assert resumed.config['harnesses']['opencode'] == root['harnesses']['opencode']
        root.pop('harnesses')
        refreshed = bindings.resolve(Target('qq', '74023'))
        assert 'opencode' not in refreshed.config['harnesses']
    finally:
        store.close()


async def test_running_poll_counts_only_current_native_progress(monkeypatch):
    from types import SimpleNamespace
    import azimuthd.harnesses.opencode.opencode as transport

    clock = 0.0
    attempts = 0
    monkeypatch.setattr(transport, '_poll_clock', lambda: clock)
    monkeypatch.setattr(transport, '_POLL_RETRY_DELAYS', (0, 0))
    monkeypatch.setattr(transport, '_POLL_MAX_BACKOFF', 0)
    run = transport.OpenCodeHarness()
    run.proc = SimpleNamespace(returncode=None)
    run.native_session_id = 'current'
    run._prior_messages = {'prior'}

    async def request(method, path):
        nonlocal clock, attempts
        attempts += 1
        clock += 64
        if attempts == 2:
            for message in (
                {'type': 'server.heartbeat', 'data': {'sessionID': 'current'}},
                {'type': 'session.text.delta', 'data': {'sessionID': 'other'}},
                {'type': 'session.text.delta', 'data': {'sessionID': 'current', 'assistantMessageID': 'prior'}},
            ):
                run._note_poll_progress(message)
            assert run._poll_progress_at == 0
            run._note_poll_progress({'type': 'session.tool.success', 'data': {'sessionID': 'current'}})
            assert run._poll_progress_at == 128
        if attempts == 3:
            return {'data': []}
        raise transport._LocalRequestTimeout('transport_error', 'ReadTimeout')

    run._request = request
    assert await run._poll('session/current/inbox', active_turn=True) == {'data': []}
    assert attempts == 3


@pytest.mark.parametrize('pending,inbox,uncertain', [
    (True, [], frozenset()), (False, [{'id': 'native-queued'}], frozenset()),
    (False, [], frozenset({'queued'})), (False, [], frozenset()),
])
async def test_terminal_interrupt_preserves_native_uncertainty(pending, inbox, uncertain):
    from azimuthd.harnesses.opencode.opencode import OpenCodeHarness
    run = OpenCodeHarness()
    run.control_turn_id = 'turn'
    run._turn_session = Session('s', Target('cli', 'local'), '.', 'opencode')
    run.client = object()
    run.native_session_id = 'native'
    run.terminal = True
    run.consumed = {'first'}
    run._submitted_ids = {'first', 'queued'} if pending else {'first'}
    run._uncertain_steer_ids = uncertain

    async def reconcile():
        return [], inbox

    run._reconcile = reconcile
    receipt = await run.interrupt('turn')
    expected = None if pending or inbox or uncertain else frozenset({'first'})
    assert receipt.consumed_item_ids == expected
    assert run._interrupt_stopped.is_set()


@pytest.mark.parametrize('layout', ['unmanaged', 'root_symlink', 'child_symlink'])
def test_profile_rejects_foreign_directories_without_mutation(tmp_path, layout):
    from azimuthd.core.edge.ports.contracts import CortexError
    from azimuthd.harnesses.opencode.opencode_cli import main
    from azimuthd.harnesses.opencode.opencode_profile import managed_environment
    foreign = tmp_path / 'foreign'
    foreign.mkdir(mode=0o755)
    foreign.chmod(0o755)
    (foreign / 'sentinel').write_text('KEEP')
    root = tmp_path / 'profile'
    if layout == 'unmanaged':
        root = foreign
    elif layout == 'root_symlink':
        root.symlink_to(foreign, target_is_directory=True)
    else:
        root.mkdir(mode=0o755)
        (root / '.azimuthd-opencode-profile').touch()
        (root / 'data').symlink_to(foreign, target_is_directory=True)
    before = sorted(str(path.relative_to(tmp_path)) for path in tmp_path.rglob('*'))
    for action in ('status', 'models'):
        assert main([action, '--profile-dir', str(root)]) == 1
    session = Session('s', Target('cli', 'local'), str(tmp_path), 'opencode',
                      config={'opencode_profile_dir': str(root)})
    with pytest.raises(CortexError, match='OpenCode') as error:
        managed_environment(session)
    assert error.value.code == 'validation_error'
    assert foreign.stat().st_mode & 0o777 == 0o755
    assert (foreign / 'sentinel').read_text() == 'KEEP'
    assert sorted(str(path.relative_to(tmp_path)) for path in tmp_path.rglob('*')) == before


@pytest.mark.parametrize('suffix', ['', '.local/share/opencode', '.config/opencode', '.state/opencode', '.cache/opencode'])
def test_profile_rejects_host_defaults(tmp_path, monkeypatch, suffix):
    from pathlib import Path
    from azimuthd.core.edge.ports.contracts import CortexError
    from azimuthd.harnesses.opencode.opencode_profile import profile_dir
    monkeypatch.setattr(Path, 'home', lambda: tmp_path)
    with pytest.raises(CortexError):
        profile_dir({'opencode_profile_dir': str(tmp_path / suffix)}, initialize=True)
    with pytest.raises(CortexError):
        profile_dir({'opencode_profile_dir': '/'}, initialize=True)
    assert list(tmp_path.iterdir()) == []


def test_catalog_environment_skips_task_mcp(tmp_path):
    import json
    from azimuthd.harnesses.opencode.opencode_profile import managed_environment
    session = Session('s', Target('cli', 'local'), str(tmp_path), 'opencode', config={
        'opencode_profile_dir': str(tmp_path / 'profile'),
        'native_http_context': {'database': 'unused', 'session_id': 's', 'api_url': 'http://127.0.0.1:1'},
        'native_mcp_servers': [{'name': 'extra', 'command': 'unused'}]})
    env = managed_environment(session, include_mcp=False)
    assert env['OPENCODE_SERVER_PASSWORD']
    assert 'mcp' not in json.loads(env.get('OPENCODE_CONFIG_CONTENT', '{}'))


@pytest.mark.parametrize('code', ['model_status', 'model_updated'])
@pytest.mark.parametrize('scope', ['session', 'channel'])
def test_collision_selector_preserved_on_slack_and_qq(tmp_path, code, scope):
    from azimuthd.core.edge.ports.contracts import ControlResult
    from azimuthd.surfaces.slack.product.commands import present as slack_present
    from azimuthd.surfaces.qq.product.commands import present as qq_present
    route = {'backend': 'opencode', 'provider': 'other', 'model': 'gemini-4-neon'}
    data = {'before': route, 'after': route, 'current_choice': route, 'choice': route, 'scope': scope}
    result = ControlResult(True, code, data)
    session = Session('s', Target('slack', 'channel', 'thread'), str(tmp_path), 'opencode')
    for present in (slack_present, qq_present):
        text = present(None, session, result, None)[0].text
        assert 'oc/other/gemini-4-neon' in text
