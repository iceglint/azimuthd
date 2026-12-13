"""Deterministic policy, actual attempts and read-only CLI evidence."""
import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from cortex.contracts import CortexError
from cortex.inspect_cli import run as inspect
from cortex.model_roles import fallback_policy, resolve_effective_model
from cortex.model_selection import apply_choice
from cortex.routes import RouteTable, canonical_document, validate_routes_payload
from cortex_harness import FallbackHarness
from cortex_harness.availability import ProviderAvailability, availability_domain, gateway_auth_domain
from harness_test_support import Backend, box, discard, session

PRIMARY = {'harness': 'codex', 'model': 'primary'}
ROLES = {'default': PRIMARY, 'worker': {'harness': 'dsh', 'model': 'worker'},
         'fast': {'harness': 'agy', 'model': 'fast'}}


@pytest.mark.parametrize('selector,preferred', [
    ({'model': {'harness': 'agy'}, 'harness': 'codex'}, 'agy'),
    ({'model': {'harness': 'codex'}, 'harness': 'agy'}, 'codex'),
    ({'model': 'role:default', 'harness': 'codex', 'preferred_harness': 'agy'}, 'codex'),
    ({'preferred_harness': 'codex', 'agent': 'agy'}, 'codex'),
    ({'agent': 'codex'}, 'codex'),
])
def test_fast_role_prefers_group_subscription_without_mutation(selector, preferred):
    from cortex_qq.fast_role import configured

    fast = {'harness': 'agy', 'model': 'fast-agy', 'fallbacks': [
        {'harness': 'dsh', 'model': 'intermediate'},
        {'harness': 'codex', 'model': 'fast-codex', 'effort': 'low'},
        {'harness': 'codex', 'model': 'another-codex'},
    ]}
    root = {'model_roles': {**ROLES, 'fast': fast}}
    route = deepcopy(selector)
    original = deepcopy((route, root))
    result = configured(route, root)
    assert (route, root) == original
    if preferred == 'agy':
        assert result == fast
    else:
        assert result == {'harness': 'codex', 'model': 'fast-codex', 'effort': 'low', 'fallbacks': [
            {'harness': 'agy', 'model': 'fast-agy'},
            {'harness': 'dsh', 'model': 'intermediate'},
            {'harness': 'codex', 'model': 'another-codex'},
        ]}


@pytest.mark.parametrize('selector,stop', [
    ({'harness': 'opencode'}, False), ({}, False), ({'harness': 'codex'}, True),
])
def test_fast_role_keeps_declared_chain_when_unmatched_or_stopped(selector, stop):
    from cortex_qq.fast_role import configured

    fast = {'harness': 'agy', 'model': 'fast', 'fallbacks': [
        {'harness': 'codex', 'model': 'backup', 'effort': 'low'},
    ], 'no_fallback': stop}
    route = {**selector, 'model_roles': {**ROLES, 'fast': fast}}
    before = deepcopy(route)
    assert configured(route) == ({**fast, 'fallbacks': []} if stop else fast)
    assert route == before


@pytest.mark.asyncio
async def test_progress_fast_call_receives_group_credentials(tmp_path, monkeypatch):
    from cortex_qq.progress_box import summarize_progress_box

    route = {'codex_home': str(tmp_path / 'codex'), 'agy_home': str(tmp_path / 'agy')}
    calls = []

    async def fast(**kwargs):
        calls.append(kwargs)
        return {'title': 'Progress', 'markdown': 'Work is advancing'}

    monkeypatch.setattr('cortex_qq.progress_box.call_fast_structured', fast)
    result = await summarize_progress_box({}, role=ROLES['fast'], route=route, state_dir=tmp_path)
    assert result['markdown'] == 'Work is advancing'
    assert calls[0]['route'] == route


@pytest.mark.parametrize('config,primary,source,expected', [
    ({}, PRIMARY, 'none (stop on error)', []),
    ({'default_fallbacks': ['codex/primary', 'codex/backup', 'role:worker']}, PRIMARY,
     'default_fallbacks', [('codex', 'backup'), ('dsh', 'worker')]),
    ({'fallback_rules': [{'match': {'harness': 'co*', 'model': 'pri*'}, 'fallbacks': ['agy/backup']},
                         {'match': {}, 'fallbacks': ['dsh/other']}],
      'default_fallbacks': ['dsh/default']}, PRIMARY, 'fallback_rules[0]', [('agy', 'backup')]),
    ({'fallback_rules': [{'match': {'provider': 'hub'}, 'no_fallback': True}],
      'default_fallbacks': ['agy/default']}, {**PRIMARY, 'provider': 'hub'}, 'fallback_rules[0]', []),
    ({'default_fallbacks': ['agy/default']}, {**PRIMARY, 'fallbacks': ['codex/backup']},
     'local fallbacks', [('codex', 'backup')]),
    ({'default_fallbacks': ['agy/default']}, {**PRIMARY, 'fallbacks': []}, 'no_fallback', []),
    ({'default_fallbacks': ['agy/default']}, {**PRIMARY, 'no_fallback': True}, 'no_fallback', []),
    ({'fallback_harnesses': []}, {**PRIMARY, 'fallbacks': ['agy/backup']}, 'no_fallback', []),
    ({'fallback_harnesses': ['dsh'], 'harnesses': {'dsh': {'model': 'legacy'}}}, PRIMARY,
     'legacy fallback_harnesses', [('dsh', 'legacy')]),
    ({'fallback_harnesses': ['dsh', 'codex'],
      'harnesses': {'dsh': {'model': 'deepseek-flash'}, 'codex': {'model': None}}},
     {'harness': 'agy', 'model': 'gemini-4-neon-xhigh'},
     'legacy fallback_harnesses', [('dsh', 'deepseek-flash'), ('codex', 'default')]),
])
def test_exclusive_policy(config, primary, source, expected):
    result = fallback_policy({'model_roles': ROLES, **config}, primary)
    assert result['source'] == source
    assert [(s['harness'], s['model']) for s in result['fallbacks']] == expected


@pytest.mark.parametrize('version', [1, 2, 3])
def test_global_policy_validation_roundtrip(version):
    raw = {'schema_version': version, 'model_roles': ROLES,
           'default_fallbacks': ['role:worker'],
           'fallback_rules': [{'match': {'model': 'primary*'}, 'no_fallback': True}]}
    checked = validate_routes_payload(raw)
    canonical = canonical_document(raw)
    assert canonical['default_fallbacks'] == checked['default_fallbacks']
    assert canonical['fallback_rules'] == checked['fallback_rules']
    assert validate_routes_payload(canonical)['default_fallbacks'] == ['role:worker']


@pytest.mark.parametrize('fields', [
    {'default_fallbacks': 'agy/x'}, {'default_fallbacks': ['role:missing']},
    {'fallback_rules': {}}, {'fallback_rules': [{'match': {'secret': '*'}, 'fallbacks': []}]},
    {'fallback_rules': [{'match': {}, 'no_fallback': 'yes'}]},
    {'fallback_rules': [{'match': {}}]},
])
def test_invalid_policy(fields):
    with pytest.raises(ValueError):
        validate_routes_payload({'schema_version': 3, **fields})


@pytest.mark.parametrize('local', [{}, {'fallbacks': []}, {'no_fallback': True}])
def test_isolated_pool_never_uses_outer_policy(local):
    config = {'custom_providers': {'hub': {'isolate_fallback': True}},
              'default_fallbacks': ['agy/outer'], 'model_roles': ROLES}
    primary = {**PRIMARY, 'provider': 'hub', **local}
    result = fallback_policy(config, primary)
    assert result['fallbacks'] == []
    if not local:
        with pytest.raises(ValueError, match='isolated'):
            fallback_policy(config, {**primary, 'fallbacks': ['agy/outer']})


@pytest.mark.asyncio
@pytest.mark.parametrize('backend', ['codex', 'agy', 'dsh', 'opencode'])
@pytest.mark.parametrize('code,detail,uncertain,effects,expected', [
    ('quota_exhausted', '', False, False, True),
    ('authentication_required', '', False, False, True),
    ('turn_failed', 'HTTP 429 Too many requests', False, False, True),
    ('turn_failed', 'HTTP 503 service unavailable', False, False, True),
    ('turn_failed', 'connection reset by peer', False, False, True),
    ('invalid_request', '', False, False, False),
    ('contextWindowExceeded', '', False, False, False),
    ('content_refused', '', False, False, False),
    ('model_unavailable', '', False, False, False),
    ('canceled', '', False, False, False),
    ('quota_exhausted', '', True, False, False),
    ('quota_exhausted', '', False, True, False),
    ('turn_failed', 'HTTP 429', False, True, False),
])
async def test_failure_classes_through_actual_loop(tmp_path, backend, code, detail, uncertain, effects, expected):
    calls = []
    current = session(str(tmp_path), backend=backend, model='primary', preferred_harness=backend,
                      provider='custom' if backend == 'opencode' else None,
                      model_fallbacks=[{'harness': 'dsh' if backend != 'dsh' else 'codex', 'model': 'backup'}],
                      agy_accounts_file=str(tmp_path/'absent-accounts.json'), transient_retry={'max_retries': 0})
    backup = current.config['model_fallbacks'][0]['harness']
    failure = CortexError(code, detail, uncertain=uncertain)
    factories = {backend: lambda: Backend(backend, calls, error=failure, effects=effects),
                 backup: lambda: Backend(backup, calls)}
    state = ProviderAvailability(tmp_path/'availability.json')
    runner = FallbackHarness(current, factories=factories, availability=state)
    try:
        if expected:
            assert (await runner.run(current, box(), discard)).parts[0].text == backup + ' answer'
        else:
            with pytest.raises(CortexError) as error:
                await runner.run(current, box(), discard)
            assert error.value is failure
        assert [name for name, _ in calls] == [backend, *([backup] if expected else [])]
        if code not in {'quota_exhausted', 'authentication_required'} or uncertain:
            assert state.snapshot()['providers'] == {}
    finally:
        await runner.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('backend', ['codex', 'agy', 'dsh', 'opencode'])
async def test_no_policy_one_attempt_even_with_fast_role(tmp_path, backend):
    current = session(str(tmp_path), backend=backend, model='primary', preferred_harness=backend,
                      agy_accounts_file=str(tmp_path/'absent.json'), model_roles=ROLES,
                      agy_family_fallback_model='other-family', transient_retry={'max_retries': 0})
    calls = []
    runner = FallbackHarness(current, factories={backend: lambda: Backend(backend, calls, error=CortexError('quota_exhausted'))},
                             availability=ProviderAvailability(tmp_path/'availability.json'))
    try:
        with pytest.raises(CortexError):
            await runner.run(current, box(), discard)
        assert len(calls) == 1 and calls[0][1].config['model'] == 'primary'
    finally:
        await runner.close()


def test_inspect_chain_cooldown_and_no_writes(tmp_path):
    routes = tmp_path/'routes.json'
    routes.write_text(json.dumps({'schema_version': 3, 'model_roles': ROLES,
                                 'default_fallbacks': ['role:default', 'codex/backup', 'role:worker']}))
    state = ProviderAvailability(tmp_path/'availability.json')
    state.record_failure('codex', 'quota_exhausted')
    config = tmp_path/'config.json'
    config.write_text(json.dumps({'state_dir': str(tmp_path), 'routes_path': str(routes),
                                 'provider_failover_state': str(state.path)}))
    before = state.path.read_bytes()
    args = SimpleNamespace(action='target', target='slack:C', config=config, json=True)
    facts = inspect(args)['predicted']['fallback']
    assert facts['source'] == 'default_fallbacks'
    assert [r['model']['model'] for r in facts['candidates']] == ['primary', 'backup', 'worker']
    assert [r['cooldown']['state'] for r in facts['candidates']] == ['cooling', 'cooling', 'ready']
    assert facts['candidates'][0]['cooldown']['remaining_seconds'] > 0
    args.json = False
    text = inspect(args)
    assert 'Fallback policy default_fallbacks' in text and 'quota=codex' in text and 'code=quota_exhausted' in text
    assert state.path.read_bytes() == before
    assert not (tmp_path/'core.sqlite3').exists()


def test_switch_preserves_explicit_legacy_and_has_no_model_family_special_case():
    current = session(fallback_harnesses=['dsh'])
    selected = apply_choice(current, {'backend': 'agy', 'model': 'gemini-4-carbon-high'})
    assert selected.config['fallback_harnesses'] == ['dsh']
    assert fallback_policy(selected.config, {'harness': 'agy', 'model': 'gemini-4-carbon-high'})['fallbacks']


@pytest.mark.parametrize('stop', [{'fallbacks': []}, {'no_fallback': True}])
@pytest.mark.parametrize('bound', [False, True])
def test_model_stop_survives_route_overlay(stop, bound):
    selected = {**PRIMARY, **stop}
    document = {'model_roles': {'default': selected}, 'slack': {'channels': {
        'C': {'model': 'role:default', 'fallbacks': ['agy/route-backup']}}}}
    binding = {**selected, 'role': 'default', 'source': 'route:slack:C'} if bound else None
    effective, _, _ = resolve_effective_model(document, 'slack', 'C', binding=binding)
    assert fallback_policy({}, effective)['fallbacks'] == []


@pytest.mark.parametrize('selection', ['explicit', 'pinned', 'foreign-binding'])
@pytest.mark.parametrize('route_policy', [
    {'fallbacks': ['agy/route-backup']}, {'no_fallback': True},
])
def test_explicit_model_does_not_inherit_channel_policy(selection, route_policy):
    document = {'model_roles': ROLES, 'slack': {'channels': {
        'C': {'model': 'role:default', **route_policy}}},
        'custom_providers': {'example-hub': {
            'isolate_fallback': True, 'wire_api': ['responses'],
            'fallback_routes': {'codex': [{'backend': 'codex', 'model': 'backup'}]},
        }}}
    selected = {'harness': 'codex', 'model': 'example-hub/primary', 'provider': 'example-hub'}
    kwargs = ({'override': selected} if selection == 'explicit' else
              {'binding': {**selected, 'pinned': selection == 'pinned',
                           'source': 'route:slack:C' if selection == 'pinned' else 'explicit'}})
    effective, _, _ = resolve_effective_model(document, 'slack', 'C', **kwargs)
    assert effective == selected
    policy = fallback_policy(document, effective)
    assert policy['source'] == 'isolated pool'
    assert [candidate['provider'] for candidate in policy['fallbacks']] == ['example-hub']


@pytest.mark.parametrize('bound', [False, True])
@pytest.mark.parametrize('policy', [{'fallbacks': ['agy/route-backup']}, {'no_fallback': True}])
def test_channel_default_and_unpinned_binding_inherit_channel_policy(bound, policy):
    document = {'model_roles': ROLES, 'slack': {'channels': {
        'C': {'model': 'role:default', **policy}}}}
    binding = {**PRIMARY, 'source': 'route:slack:C', 'pinned': False} if bound else None
    effective, _, _ = resolve_effective_model(document, 'slack', 'C', binding=binding)
    for key, value in policy.items():
        assert effective[key] == value


@pytest.mark.parametrize('policy', [{'fallbacks': ['codex/chosen-backup']}, {'no_fallback': True}])
def test_explicit_local_policy_survives_channel_policy(policy):
    document = {'model_roles': ROLES, 'slack': {'channels': {
        'C': {'model': 'role:default', 'fallbacks': ['agy/route-backup'], 'no_fallback': True}}}}
    effective, _, _ = resolve_effective_model(document, 'slack', 'C', override={**PRIMARY, **policy})
    assert fallback_policy({}, effective)['fallbacks'] == (
        [{'harness': 'codex', 'model': 'chosen-backup'}] if 'fallbacks' in policy else [])
    assert effective.get('no_fallback') == policy.get('no_fallback')


@pytest.mark.parametrize('backend', ['opencode', 'codex', 'dsh'])
def test_gateway_quota_and_auth_scopes(tmp_path, backend):
    config = {'custom_providers': {'hub': {'wire_api': ['responses', 'openai-completions']}}}
    auth = gateway_auth_domain(backend, 'hub', config)
    domain = availability_domain(backend, 'first', 'hub', cfg=config)
    other_model = availability_domain(backend, 'second', 'hub', cfg=config)
    other_provider = availability_domain(backend, 'first', 'elsewhere', cfg=config)
    state = ProviderAvailability(tmp_path/'availability.json')
    state.record_failure(backend, CortexError('turn_failed', 'HTTP 403 model denied'),
                         domain=domain, auth_domain=auth)
    assert state.cooldown(backend, domain=domain, auth_domain=auth)['code'] == 'model_forbidden'
    assert not state.cooldown(backend, domain=other_model, auth_domain=auth)
    state.record_failure(backend, CortexError('authentication_required'), domain=domain, auth_domain=auth)
    assert state.cooldown(backend, domain=other_model, auth_domain=auth)['code'] == 'authentication_required'
    assert not state.cooldown(backend, domain=other_provider,
                              auth_domain=gateway_auth_domain(backend, 'elsewhere', config))


@pytest.mark.asyncio
async def test_declared_same_harness_chain_reaches_actual_models(tmp_path):
    calls = []
    class ModelBackend(Backend):
        async def run(self, current, incoming, emit):
            self.error = CortexError('turn_failed', 'HTTP 503') if current.config['model'] == 'primary' else None
            return await super().run(current, incoming, emit)
    current = session(str(tmp_path), model='primary', preferred_harness='codex',
                      default_fallbacks=['codex/primary', 'codex/backup'],
                      transient_retry={'max_retries': 0})
    runner = FallbackHarness(current, factories={'codex': lambda: ModelBackend('codex', calls)},
                             availability=ProviderAvailability(tmp_path/'availability.json'))
    try:
        await runner.run(current, box(), discard)
        assert [selected.config['model'] for _, selected in calls] == ['primary', 'backup']
    finally:
        await runner.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('inherited', ['platform', 'role'])
@pytest.mark.parametrize('channel_policy,expected', [
    ({'no_fallback': True}, ['primary']),
    ({'fallbacks': ['codex/backup']}, ['primary', 'backup']),
])
async def test_inherited_primary_channel_policy_executes_as_inspected(tmp_path, inherited, channel_policy, expected):
    document = {'schema_version': 3, 'model_roles': ROLES,
                'default_fallbacks': ['codex/global'],
                'platforms': {'slack': {'channels': {'C': {'workspace': str(tmp_path), **channel_policy}}}}}
    if inherited == 'platform':
        document['defaults'] = {'slack': {'model': 'codex/primary'}}
    routes = tmp_path/'routes.json'
    routes.write_text(json.dumps(document))
    state = tmp_path/'availability.json'
    root = {'state_dir': str(tmp_path), 'routes_path': str(routes),
            'provider_failover_state': str(state)}
    config = tmp_path/'config.json'
    config.write_text(json.dumps(root))
    facts = inspect(SimpleNamespace(action='target', target='slack:C', config=config, json=True))
    assert [row['model']['model'] for row in facts['predicted']['fallback']['candidates']] == expected
    selected, source, role = resolve_effective_model(document, 'slack', 'C')
    from cortex.model_roles import as_choice
    current = apply_choice(session(str(tmp_path), transient_retry={'max_retries': 0},
                                   default_fallbacks=document['default_fallbacks']), as_choice(selected, source, role))
    calls = []
    class Models(Backend):
        async def run(self, current, incoming, emit):
            self.error = CortexError('turn_failed', 'HTTP 503') if current.config['model'] == 'primary' else None
            return await super().run(current, incoming, emit)
    runner = FallbackHarness(current, factories={'codex': lambda: Models('codex', calls)},
                             availability=ProviderAvailability(state))
    try:
        if len(expected) == 1:
            with pytest.raises(CortexError):
                await runner.run(current, box(), discard)
        else:
            await runner.run(current, box(), discard)
        assert [chosen.config['model'] for _, chosen in calls] == expected
    finally:
        await runner.close()


@pytest.mark.parametrize('old_policy,new_policy', [
    ({'fallbacks': ['agy/removed']}, {}),
    ({'fallbacks': []}, {'fallbacks': ['agy/current']}),
    ({'no_fallback': True}, {'fallbacks': ['agy/current']}),
])
@pytest.mark.parametrize('active', [False, True])
def test_refresh_recomputes_channel_policy_and_persistence(tmp_path, old_policy, new_policy, active):
    from dataclasses import asdict, replace
    from cortex.model_roles import as_choice, make_binding, pack_session, unpack_session
    from cortex.model_selection import refresh_model
    document = {'schema_version': 3, 'model_roles': ROLES, 'platforms': {'slack': {'channels': {
        'C': {'workspace': str(tmp_path), 'model': 'codex/primary', **old_policy}}}}}
    selected, source, role = resolve_effective_model(document, 'slack', 'C')
    current = apply_choice(session(str(tmp_path)), as_choice(selected, source, role))
    current = replace(current, target=replace(current.target, platform='slack', channel='C'),
                      config={**current.config, 'model_binding': make_binding(selected, source, role)})
    # A completed fallback may own a different actual native route.
    current = replace(current, config={**current.config, 'model': 'completed-backup'})
    document['platforms']['slack']['channels']['C'] = {'workspace': str(tmp_path), 'model': 'codex/primary', **new_policy}
    path = tmp_path/'routes.json'
    path.write_text(json.dumps(document))
    store = SimpleNamespace(event_route_table=RouteTable(path), active_turn=lambda _: {'turn_id': 'active'} if active else None)
    refreshed = refresh_model(store, current)
    assert refreshed.config['model'] == 'completed-backup'
    expected = [{'harness': 'agy', 'model': 'current'}] if new_policy.get('fallbacks') else None
    for data in (asdict(refreshed), unpack_session(pack_session(asdict(refreshed)))):
        cfg = data['config']
        assert cfg.get('model_fallbacks') == expected
        assert cfg.get('no_fallback') == new_policy.get('no_fallback')
        assert cfg['model_binding'].get('fallbacks') == expected
        assert fallback_policy(cfg, {'harness': 'codex', 'model': 'primary'})['fallbacks'] == (
            [{'harness': 'agy', 'model': 'current'}] if new_policy.get('fallbacks') else [])


@pytest.mark.parametrize('pinned,source', [(True, 'route:slack:C'), (False, 'explicit'), (False, 'route:slack:other')])
def test_owned_binding_retains_local_policy(pinned, source):
    binding = {**PRIMARY, 'source': source, 'role': 'default', 'pinned': pinned, 'fallbacks': ['codex/owned']}
    doc = {'model_roles': ROLES, 'platforms': {'slack': {'channels': {'C': {'no_fallback': True}}}}}
    selected, _, _ = resolve_effective_model(doc, 'slack', 'C', binding=binding)
    assert selected['fallbacks'] == ['codex/owned'] and not selected.get('no_fallback')


@pytest.mark.asyncio
@pytest.mark.parametrize('cooled', [False, True])
@pytest.mark.parametrize('keyword_only', [False, True])
async def test_structured_codex_executes_selected_full_spec(tmp_path, cooled, keyword_only):
    from cortex_harness.availability import run_structured_with_failover
    first = {**PRIMARY, 'provider': 'one', 'effort': 'low', 'executable': '/first'}
    second = {'harness': 'codex', 'model': 'backup', 'provider': 'two', 'effort': 'high', 'executable': '/second'}
    config = {'model_roles': {'fast': {**first, 'fallbacks': [second]}}}
    state = ProviderAvailability(tmp_path/'availability.json')
    if cooled:
        state.record_failure('codex', 'quota_exhausted',
                             domain=availability_domain('codex', 'primary', 'one', cfg=config),
                             auth_domain=gateway_auth_domain('codex', 'one', config))
    seen = []
    async def execute(timeout, spec, /):
        seen.append(dict(spec))
        assert timeout > 0
        if spec['model'] == 'primary':
            raise CortexError('turn_failed', 'HTTP 503')
        return {'ok': True}
    async def keyword(timeout, *, spec):
        return await execute(timeout, spec)
    value, provider, model = await run_structured_with_failover(
        prompt='read', codex_call=keyword if keyword_only else execute,
        provider_config=config, state_path=state.path)
    assert (value, provider, model) == ({'ok': True}, 'codex', 'backup')
    assert seen == ([second] if cooled else [{**first, 'fallbacks': [second]}, second])


@pytest.mark.asyncio
@pytest.mark.parametrize('cooled', [False, True])
async def test_legacy_structured_codex_never_impersonates_backup(tmp_path, cooled):
    from cortex_harness.availability import run_structured_with_failover
    config = {'model_roles': {'fast': {**PRIMARY, 'fallbacks': [{'harness': 'codex', 'model': 'backup'}]}}}
    state = ProviderAvailability(tmp_path/'availability.json')
    if cooled:
        state.record_failure('codex', 'quota_exhausted')
    seen = []
    async def legacy(timeout):
        seen.append(timeout)
        raise CortexError('turn_failed', 'HTTP 503')
    before = state.snapshot()
    with pytest.raises((CortexError, RuntimeError)) as error:
        await run_structured_with_failover(prompt='read', codex_call=legacy,
                                           provider_config=config, state_path=state.path)
    assert len(seen) == (0 if cooled else 1)
    assert all(item['model'] == 'primary' for item in getattr(error.value, 'provider_attempts', []))
    assert state.snapshot() == before


@pytest.mark.parametrize('inherited', ['platform', 'role'])
@pytest.mark.parametrize('stop', [{'no_fallback': True}, {'fallbacks': []}])
def test_inherited_model_stop_precedes_channel_backups(inherited, stop):
    selected = {**PRIMARY, **stop}
    document = {'model_roles': {'default': selected}, 'slack': {'channels': {
        'C': {'fallbacks': ['agy/channel']}}}}
    if inherited == 'platform':
        document['defaults'] = {'slack': {'model': selected}}
    effective, source, role = resolve_effective_model(document, 'slack', 'C')
    assert fallback_policy(document, effective)['fallbacks'] == []
    binding = {**effective, 'source': source, 'role': role}
    assert resolve_effective_model(document, 'slack', 'C', binding=binding)[0] == effective


@pytest.mark.parametrize('stop', [False, True])
def test_inherited_isolated_provider_ignores_foreign_channel_backups(stop):
    document = {'model_roles': {'default': {**PRIMARY, 'provider': 'hub'}},
                'custom_providers': {'hub': {'isolate_fallback': True, 'wire_api': ['responses'],
                    'fallback_routes': {'codex': [{'backend': 'codex', 'model': 'inside'}]}}},
                'slack': {'channels': {'C': {'fallbacks': ['agy/outside'], 'no_fallback': stop}}}}
    effective, _, _ = resolve_effective_model(document, 'slack', 'C')
    policy = fallback_policy(document, effective)
    assert [candidate['provider'] for candidate in policy['fallbacks']] == ([] if stop else ['hub'])


def test_inline_model_policy_is_reloaded_without_moving_native_provider():
    binding = {**PRIMARY, 'source': 'route:slack:C', 'fallbacks': ['agy/removed'], 'no_fallback': True}
    document = {'slack': {'channels': {'C': {'model': {**PRIMARY, 'fallbacks': ['agy/current']}}}}}
    selected, _, _ = resolve_effective_model(document, 'slack', 'C', binding=binding)
    assert selected == {**PRIMARY, 'fallbacks': [{'harness': 'agy', 'model': 'current'}]}
    document['slack']['channels']['C']['model']['model'] = 'new-session-default'
    selected, _, _ = resolve_effective_model(document, 'slack', 'C', binding=binding)
    assert selected == {**PRIMARY, 'fallbacks': [{'harness': 'agy', 'model': 'current'}]}
    document['slack']['channels']['C']['model'] = {'harness': 'codex', 'model': 'elsewhere', 'provider': 'other'}
    selected, _, _ = resolve_effective_model(document, 'slack', 'C', binding=binding)
    assert selected == PRIMARY


def _isolated_qq_policy(fast):
    return {'schema_version': 3,
            'model_roles': {'default': 'role:fast', 'fast': fast},
            'custom_providers': {'hub': {'isolate_fallback': True,
                'wire_api': ['responses', 'openai-completions'],
                'fallback_routes': {'codex': [{'backend': 'codex', 'model': 'inside'}]}}}}


@pytest.mark.parametrize('override,expected', [
    ({}, ['local']),
    ({'fallbacks': []}, []),
    ({'no_fallback': True}, []),
    ({'fallbacks': ['agy/outside']}, ['local']),
    ({'fallbacks': [{'harness': 'codex', 'provider': 'hub', 'model': 'hub/selected'}]}, ['hub/selected']),
])
@pytest.mark.parametrize('local', [False, True])
def test_isolated_channel_policy_on_first_resolution_and_refresh(override, expected, local, tmp_path):
    from cortex.model_roles import as_choice, make_binding
    primary = {'harness': 'codex', 'provider': 'hub', 'model': 'hub/primary'}
    if local:
        primary['fallbacks'] = [{'harness': 'codex', 'provider': 'hub', 'model': 'local'}]
    raw = _isolated_qq_policy(primary)
    raw['platforms'] = {'slack': {'channels': {'C': {'model': 'role:default'}}}}
    raw['platforms']['slack']['channels']['C']['workspace'] = '/work'
    before = validate_routes_payload(raw)
    binding = make_binding(*resolve_effective_model(before, 'slack', 'C'))
    raw['platforms']['slack']['channels']['C'].update(override)
    current = validate_routes_payload(raw)
    expected = ['hub/inside' if model == 'local' and not local else model for model in expected]
    for prior in (None, binding):
        spec, source, role = resolve_effective_model(current, 'slack', 'C', binding=prior)
        chosen = apply_choice(session(str(tmp_path), custom_providers=current['custom_providers']),
                              as_choice(spec, source, role))
        plan = FallbackHarness(chosen).fallback_plan(chosen)
        assert [item['model'] for item in plan['fallbacks']] == expected


@pytest.mark.parametrize('preferred', ['codex', 'agy'])
@pytest.mark.asyncio
async def test_qq_fast_conflicting_pool_refuses_before_io(preferred, tmp_path):
    from cortex_qq.fast_role import FastUnavailable, call, configured
    fast = {'harness': 'codex', 'provider': 'hub', 'model': 'hub/primary', 'fallbacks': ['agy/outer']}
    config = validate_routes_payload(_isolated_qq_policy(fast))
    route = {'harness': preferred}
    assert configured(route, config) is None
    with pytest.raises(FastUnavailable, match='policy is invalid'):
        await call(prompt='demo', system_prompt='', schema={}, route=route, role=fast,
                   root=config, work_root=tmp_path/'not-created')
    assert not (tmp_path/'not-created').exists()


@pytest.mark.asyncio
@pytest.mark.parametrize('stop', [{}, {'fallbacks': []}, {'no_fallback': True}])
async def test_qq_fast_pool_reordering_and_success_stop(stop, tmp_path, monkeypatch):
    from cortex_qq.fast_role import call, configured
    fast = {'harness': 'codex', 'provider': 'hub', 'model': 'hub/primary',
            'fallbacks': [{'harness': 'dsh', 'provider': 'hub', 'model': 'hub/selected'}], **stop}
    config = validate_routes_payload(_isolated_qq_policy(fast))
    route = {'harness': 'dsh'}
    spec = configured(route, config)
    expected = 'codex' if stop else 'dsh'
    assert spec['harness'] == expected
    assert [s['harness'] for s in spec['fallbacks']] == ([] if stop else ['codex'])
    calls = []

    async def codex(**kw):
        calls.append('codex')
        return {'ok': True}, kw['model']

    async def dsh(*args, **kw):
        calls.append('dsh')
        return {'ok': True}

    monkeypatch.setattr('cortex_harness.availability.run_codex_ephemeral_json', codex)
    monkeypatch.setattr('cortex_harness.availability.run_dsh_structured', dsh)
    assert await call(prompt='demo', system_prompt='', schema={}, role=spec, root=config,
                      route=route, work_root=tmp_path) == {'ok': True}
    assert calls == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize('case,expected', [
    ('no-fast', None), ('dsh-only', None), ('subscription-reorder', None),
    ('explicit-stop', None), ('group-grant', 'group'), ('private-default', 'host'),
    ('custom-group-grant', 'group'), ('empty-codex-home', None), ('empty-agy-home', None),
    ('direct-http-without-grant', None),
])
async def test_qq_fast_scoped_credential_boundary(case, expected, tmp_path, monkeypatch):
    from cortex_harness import availability
    from cortex_harness import dsh_driver, dsh_provider
    from cortex_qq.fast_role import call, configured
    from cortex_qq.router import classify_public_inflight_followup

    key_path = tmp_path / 'group.env'
    key_path.touch()
    host_path = tmp_path / 'host.env'
    host_path.touch()
    empty_home = tmp_path / 'empty'
    empty_home.mkdir()
    reads, runs = [], []
    host_env = {'DEEPSEEK_API_KEY': 'ambient-marker', 'DEEPSEEK_BASE_URL': 'https://ambient.example.invalid'}
    official = dsh_provider.DEFAULT_DSH_PROVIDER
    monkeypatch.setitem(dsh_provider.DSH_PROVIDERS, official,
                        dsh_provider.DshProvider(official, 'Example', 'DEEPSEEK_API_KEY',
                            'DEEPSEEK_BASE_URL', 'https://host.example.invalid', host_path))
    monkeypatch.setattr(availability, 'DEFAULT_DSH_API_KEY_FILE', host_path)

    def load_key(path, env):
        reads.append((path, env))
        return 'group-marker' if path == str(key_path) else 'host-marker'

    async def run(driver, *args, **kwargs):
        runs.append(driver)
        if expected == 'group':
            assert driver.env[driver.provider.api_key_env] == 'group-marker'
            assert driver.base_url == 'https://group.example.invalid/v1'
            assert driver.provider_api == 'openai-completions'
            patch_text = driver._write_patch_file().read_text()
            assert 'https://group.example.invalid/v1' in patch_text
            assert 'https://host.example.invalid' not in patch_text
            assert 'https://ambient.example.invalid' not in patch_text
        else:
            assert driver.env[driver.provider.api_key_env] == 'host-marker'
        return {'response': '{"decision":"new_request","reason":"synthetic model result"}'}

    forbidden = []
    async def not_called(*args, **kwargs):
        forbidden.append(True)
        raise ValueError('must not launch without a group login')

    monkeypatch.setattr(dsh_driver, 'load_api_key', load_key)
    monkeypatch.setattr(dsh_driver.DshDriver, 'run', run)
    monkeypatch.setattr(availability, 'run_codex_ephemeral_json', not_called)
    monkeypatch.setattr(availability, 'run_agy_structured', not_called)
    monkeypatch.setattr(availability, 'run_deepseek_http_structured', not_called)

    fast = {'harness': 'dsh', 'model': 'example'}
    root = {'model_roles': {'default': 'codex/example'}}
    route = {'scope': 'public', 'harness': 'dsh', 'codex_home': str(empty_home), 'agy_home': str(empty_home)}
    if case in ('subscription-reorder', 'explicit-stop'):
        fast = {'harness': 'codex', 'model': 'example', 'fallbacks': ['dsh/example'],
                'no_fallback': case == 'explicit-stop'}
    if case == 'empty-codex-home':
        fast['harness'] = 'codex'
    if case == 'empty-agy-home':
        fast['harness'] = 'agy'
    if case == 'direct-http-without-grant':
        fast['harness'] = 'deepseek_http'
    if case == 'custom-group-grant':
        fast['provider'] = 'example-provider'
        root['custom_providers'] = {'example-provider': {
            'wire_api': 'openai-completions', 'api_key_env': 'UNUSED_HOST_LABEL',
            'base_url': 'https://host.example.invalid', 'api_key_file': str(host_path)}}
    if expected == 'group':
        route['fast_provider_access'] = {fast.get('provider') or official: {
            'api_key_file': str(key_path), 'base_url': 'https://group.example.invalid/v1'}}
    if case != 'no-fast':
        root['model_roles']['fast'] = fast
    root = validate_routes_payload(root)
    if case == 'subscription-reorder':
        assert configured(route, root)['harness'] == 'dsh'

    if case == 'private-default':
        route['scope'] = 'private'
        parsed = await call(prompt='demo', system_prompt='', schema={}, timeout=3,
                            role=configured(route, root), root=root, route=route,
                            env={}, work_root=tmp_path)
        assert parsed['reason'] == 'synthetic model result'
    else:
        _, reason = await classify_public_inflight_followup(
            prior_messages=['first fake message', 'second fake message'], new_text='example follow up',
            elapsed_seconds=1, timeout=3, root=root, route=route,
            env=host_env, state_path=tmp_path / 'state.json')
        assert (reason == 'synthetic model result') == (expected == 'group')
    assert not forbidden
    assert len(runs) == bool(expected)
    assert [x[0] for x in reads] == ([str(key_path if expected == 'group' else host_path)] if expected else [])


@pytest.mark.asyncio
async def test_scoped_dsh_rejects_host_registry_without_reading_it(tmp_path, monkeypatch):
    from cortex_harness import availability, custom_provider

    def unexpected(*args, **kwargs):
        raise AssertionError('host registry must not be read for scoped DSH')

    monkeypatch.setattr(custom_provider, 'definitions', unexpected)
    with pytest.raises(ValueError, match='unsupported DSH provider'):
        await availability.run_dsh_structured('demo', dsh_provider='host-provider',
            provider_config={}, allow_host_defaults=False, explicit_base_url='https://group.example.invalid',
            api_key_file=tmp_path/'group.env', temp_root=tmp_path)
    assert not list(tmp_path.iterdir())
