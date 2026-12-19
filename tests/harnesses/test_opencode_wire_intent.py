"""Catalog readiness and terminal custody through the actual OpenCode HTTP client."""
import asyncio
from dataclasses import replace
import json
from pathlib import Path
import sys

import pytest

from azimuthd.core.edge.ports.contracts import CortexError, InputBox, InputItem, Part, Session, Target
from azimuthd.harnesses.opencode.opencode import OpenCodeHarness, catalog


@pytest.fixture
def open_peer(tmp_path):
    return peer_at(tmp_path)


def peer_at(tmp_path):
    source = Path(__file__).resolve().parents[1] / 'fixtures/cortex/opencode_peer.py'
    exe = tmp_path / 'open-peer'
    exe.write_text(f'#!{sys.executable}\n' + source.read_text().split('\n', 1)[1])
    exe.chmod(0o700)

    def launch(spec, **config):
        (tmp_path / 'oc-scenario.json').write_text(json.dumps(spec))
        return Session('s', Target('cli', 'local'), str(tmp_path), 'opencode', config={
            'opencode_executable': str(exe), 'opencode_profile_dir': str(tmp_path / 'profile'),
            'turn_timeout': 30, **config,
        })
    return launch


def calls(root):
    return [json.loads(line) for line in (root / 'oc-wire.jsonl').read_text().splitlines()]


async def test_catalog_waits_for_usable_native_state(tmp_path):
    async with asyncio.TaskGroup() as group:
        cases = []
        for stage in ('configured', 'oauth', 'oauth-model', 'disabled', 'empty'):
            root = tmp_path / stage
            root.mkdir()
            cases.append(group.create_task(_catalog(root, stage), name=stage))
    for case in cases:
        case.result()


async def test_partial_and_cold_catalogs_obey_independent_profile_deadlines(tmp_path):
    async with asyncio.TaskGroup() as group:
        cases = []
        for stage in ('partial', 'cold', 'notice'):
            root = tmp_path / stage
            root.mkdir()
            cases.append(group.create_task(_catalog(root, stage), name=stage))
    for case in cases:
        case.result()


async def _catalog(tmp_path, stage):
    from azimuthd.harnesses.common.model_policy import catalogs

    provider = {'id': 'native-provider'}
    model = {'id': 'probe', 'providerID': provider['id'], 'enabled': True}
    builtin = {'id': 'builtin', 'connections': []}
    active = {'id': provider['id'], 'connections': [{}]}
    other = {'id': 'other', 'activation': 'disabled' if stage == 'disabled' else 'active'}
    builtin_model = {'id': 'builtin-model', 'providerID': 'builtin', 'enabled': True}
    spec = {
        'configured': {'provider': [[], [provider]], 'model': [[model]], 'integration': [[]]},
        'oauth': {'provider': [[provider]], 'model': [[model]], 'integration': [[], [active]]},
        'oauth-model': {'provider': [[{'id': 'builtin'}, provider]],
                        'model': [[builtin_model], [builtin_model, model]], 'integration': [[active]]},
        'disabled': {'provider': [[provider, other]], 'model': [[model]], 'integration': [[]]},
        'partial': {'provider': [[provider, other]], 'model': [[model]], 'integration': [[]]},
        'empty': {'provider': [[{'id': 'builtin'}]], 'model': [[]], 'integration': [[builtin]]},
        'cold': {'provider': [[]], 'model': [[]], 'integration': [[]]},
    }['cold' if stage == 'notice' else stage]
    configured = {
        'configured': {provider['id']: {}}, 'oauth-model': {'builtin': {}},
        'disabled': {provider['id']: {}, 'other': {}}, 'partial': {provider['id']: {}, 'other': {}},
    }.get(stage, {})
    config = {'opencode_config': {'providers': configured}, 'opencode_catalog_timeout': 12}
    if stage == 'partial':
        config.pop('opencode_catalog_timeout')
        config['harnesses'] = {'opencode': {'catalog_timeout': 2}}
    elif stage in ('cold', 'notice'):
        config.update(opencode_catalog_timeout=1.5, harnesses={'opencode': {'catalog_timeout': 30}})
        if stage == 'notice':
            config.update(codex_executable=str(tmp_path / 'missing-codex'),
                          agy_executable=str(tmp_path / 'missing-agy'))
    run = peer_at(tmp_path)({'catalog': {**spec, 'config': [[]]}}, **config)
    if not configured:
        from azimuthd.harnesses.opencode.opencode_profile import profile_dir
        profile_dir(run.config, initialize=True)
    if stage in ('cold', 'notice'):
        async with asyncio.timeout(20) as guard:
            if stage == 'notice':
                _, notes = await catalogs(replace(run, harness='codex'))
                assert 'OpenCode catalog unavailable: TimeoutError' in notes
            else:
                with pytest.raises(TimeoutError):
                    await catalog(run)
            assert not guard.expired(), 'the top-level catalog limit must win over the 30s nested limit'
    else:
        expected = {} if stage == 'empty' else {'oc/probe': {
            'backend': 'opencode', 'provider': provider['id'], 'model': 'probe',
            'opencode_variants': [],
        }}
        if stage == 'oauth-model':
            expected['oc/builtin-model'] = {**expected['oc/probe'], 'provider': 'builtin', 'model': 'builtin-model'}
        assert await catalog(run) == expected
    endpoint = 'provider' if stage == 'configured' else 'integration'
    observed = [path for method, path, _ in calls(tmp_path) if path == '/api/' + endpoint]
    assert len(observed) >= (1 if stage in {'empty', 'cold', 'notice', 'disabled'} else 2)
    assert not [path for method, path, _ in calls(tmp_path) if method != 'GET']


async def test_catalog_uninitialized_profile_is_zero_touch(open_peer, tmp_path):
    root = tmp_path / 'new-profile'
    run = replace(open_peer({'cli': True}, opencode_profile_dir=None,
                            harnesses={'opencode': {'profile_dir': str(root)}}), harness='codex')
    assert await catalog(run) == {}
    assert not root.exists()
    foreign = tmp_path / 'foreign'
    foreign.mkdir()
    foreign.chmod(0o755)
    sentinel = foreign / 'sentinel'
    sentinel.write_text('KEEP')
    root.symlink_to(foreign, target_is_directory=True)
    with pytest.raises(CortexError) as error:
        await catalog(run)
    assert error.value.code == 'validation_error'
    assert foreign.stat().st_mode & 0o777 == 0o755
    assert sentinel.read_text() == 'KEEP' and list(foreign.iterdir()) == [sentinel]
    assert not (tmp_path / 'oc-launch.json').exists()


async def test_storage_failure_does_not_replay_the_owner_prompt(tmp_path):
    specs = [
        ('stop', True, 'durable reply'), ('tool-calls', True, None),
        ('error', False, None), ('length', True, 'continued reply'),
    ]
    async with asyncio.TaskGroup() as group:
        tasks = []
        for finish, retryable, answer in specs:
            sub = tmp_path / finish
            sub.mkdir()
            tasks.append(group.create_task(_storage_failure_arm(peer_at(sub), sub, finish, retryable, answer),
                                           name=finish))
    for task in tasks:
        task.result()


async def _storage_failure_arm(open_peer, tmp_path, finish, retryable, answer):
    session = open_peer({
        'catalog': {'provider': [[{'id': 'mock'}]], 'model': [[
            {'providerID': 'mock', 'id': 'probe', 'enabled': True},
        ]]},
        'finish': finish, 'gap': True, 'allow_continuation': finish == 'length',
        'error': {'type': 'unknown', 'message': 'Failed to execute statement' if retryable else 'Agent not found'},
    }, model='probe', provider='mock')
    run = OpenCodeHarness()
    events = []

    async def emit(event):
        events.append(event)

    box = InputBox('b', 't', session.session_id, (
        InputItem('owner', 'user', 'steer', (Part('text', text='Do this once'),)),
    ))
    try:
        if answer:
            result = await run.run(session, box, emit)
            assert [part.text for part in result.parts] == [answer]
        else:
            with pytest.raises(CortexError) as error:
                await run.run(session, box, emit)
            assert error.value.retryable is retryable
            assert error.value.code in {'native_execution_failed', 'turn_failed'}
        assert run.consumed == {'owner'}
        writes = [(path, payload) for method, path, payload in calls(tmp_path) if method == 'POST']
        assert [path for path, _ in writes] == ['/api/session', '/api/session/native/prompt'] + (
            ['/api/session/native/synthetic'] if finish == 'length' else [])
        assert 'Do this once' in writes[1][1]['text']
        if finish == 'length':
            assert writes[-1][1]['resume'] is True
            assert 'Do this once' not in writes[-1][1]['text']
    finally:
        await run.close()


async def test_model_control_to_native_wire(tmp_path):
    async with asyncio.TaskGroup() as group:
        tasks = []
        for scope in (None, 'public', 'semi_public', 'isolated_context'):
            label = scope or 'private'
            sub = tmp_path / label
            sub.mkdir()
            tasks.append(group.create_task(_model_control_arm(peer_at(sub), sub, scope), name=label))
    for task in tasks:
        task.result()


async def _model_control_arm(open_peer, tmp_path, scope):
    from dataclasses import asdict
    from azimuthd.core.edge.ports.contracts import IngressContext, ModelCommand, SpawnSession
    from azimuthd.core.host.composition.control_actions import ControlExecutor
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.policy.models.model_roles import pack_session, unpack_session
    from azimuthd.harnesses.common.model_policy import catalogs
    from azimuthd.surfaces.slack.product.commands import parse, present
    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.harnesses.common.execution import scoped_credentials

    model = {'providerID': 'mock', 'id': 'probe'}
    catalog_wire = {'provider': [[{'id': 'mock'}]], 'model': [[
        {**model, 'enabled': True, 'variants': [{'id': 'high'}]},
        {'providerID': 'mock', 'id': 'child-model', 'enabled': True},
    ]], 'integration': [[]], 'config': [[]]}
    expected = {**model, 'variant': 'high'}
    source = open_peer({'catalog': catalog_wire, 'reply': 'answer on selected route',
                        'required_model': expected},
                       opencode_config={'providers': {'mock': {}}})
    source = replace(source, harness='codex', target=Target('slack', 'C1', '1.0'),
                     config={**source.config, **({'isolated_context': True} if scope == 'isolated_context'
                                                else {'access': scope} if scope else {})})
    store = Store(tmp_path / 'model.db')
    store.plugin_config = {'slack_owner_user_id': 'U1'}
    store.put_session(source)

    async def current_catalog(session):
        return await catalogs(session, harness='opencode')

    executor = ControlExecutor(store, catalog=current_catalog,
                               context=IngressContext(source_key='model-command', actor='U1'))

    async def control(argument):
        return await executor.execute(ModelCommand(target=source.target, session_id=source.session_id,
                                                    argument=argument))

    run = OpenCodeHarness()
    try:
        grant = admit_native(store, source, 'U1', source_ref='native-launch')
        projected = replace(source, config={**source.config, 'turn_grant': grant.to_dict()})
        if scoped_credentials(projected.config):
            assert not (await control('oc/probe')).ok
            async def unused(_):
                pass
            with pytest.raises(CortexError) as failure:
                await run.run(replace(projected, harness='opencode'), InputBox('b', 't', source.session_id, ()), unused)
            assert failure.value.code == 'policy_stop'
            assert store.session(source.session_id) == source
            assert not (tmp_path / 'oc-wire.jsonl').exists()
            return
        listing = await control('list')
        visible = present(store, source, listing, None)[0].text
        assert listing.ok, (scope, listing)
        if grant.audience == 'private' and grant.prompt_profile.private_context:
            assert 'oc/probe' in visible
        else:
            assert listing.code == 'adapter_reply' and '当前' in visible
            assert 'mock' not in visible and 'oc/probe' not in visible
        assert (await control(parse('!m oc/probe-high').body)).ok
        selected = store.session(source.session_id)
        selected = replace(selected, config={**selected.config, 'turn_grant': grant.to_dict()})
        assert (selected.harness, selected.config['provider'], selected.config['effort']) == (
            'opencode', 'mock', 'high')
        restored = unpack_session(pack_session(asdict(selected)))['config']
        assert (restored['provider'], restored['effort']) == ('mock', 'high')
        result = await executor.execute(SpawnSession(
            target=Target('slack', 'C1', '2.0'), base_session_id=selected.session_id,
            model_name='oc/mock/child-model', new_session_id='child'))
        assert result.ok and store.session('child').config['model'] == 'child-model'
        for key in ('first', 'second'):
            events = []

            async def emit(event):
                events.append(event)

            box = InputBox(key, key, selected.session_id, (InputItem(
                key, 'user', 'steer', (Part('text', text='Native input ' + key),)),))
            try:
                reply = await run.run(selected, box, emit)
            except CortexError:
                sent = [payload['model'] for method, path, payload in calls(tmp_path)
                        if method == 'POST' and path == '/api/session']
                assert sent == [expected], 'session creation must send the selected native model and variant'
                raise
            assert reply.native_session_id == 'native'
            assert reply.parts[0].text == 'answer on selected route'
            assert ''.join(event.text for event in events
                           if event.kind == 'progress' and event.data.get('phase') == 'assistant') == reply.parts[0].text
            assert run.consumed == {key}
            selected = replace(selected, native_session_id=reply.native_session_id)
        writes = [(path, payload) for method, path, payload in calls(tmp_path) if method == 'POST']
        assert [path for path, _ in writes] == ['/api/session', *(['/api/session/native/prompt'] * 2)]
        assert all(payload['model'] == expected for _, payload in writes)
        assert [payload['text'].count('Native input ' + key)
                for (_, payload), key in zip(writes[1:], ('first', 'second'))] == [1, 1]
    finally:
        await run.close()
        store.close()


@pytest.mark.parametrize('action,extra', [
    ('login', []), ('login', ['google-ai-plan', '--method', 'oauth', '--answer', 'key=value']),
    ('status', []), ('models', []),
])
def test_profile_cli_launches_only_the_bound_native_peer(open_peer, tmp_path, capsys, action, extra):
    from azimuthd.harnesses.opencode.opencode_cli import main
    from azimuthd.harnesses.opencode.opencode_profile import profile_dir

    session = open_peer({'cli': True, 'catalog': {
        'provider': [[{'id': 'builtin'}]], 'model': [[]],
        'integration': [[{'id': 'builtin', 'connections': []}]], 'config': [[]],
    }})
    proxy = 'http://127.0.0.1:1'
    config = {'harnesses': {'opencode': {
        'executable': session.config['opencode_executable'],
        'profile_dir': session.config['opencode_profile_dir'],
        'environment': {'HTTPS_PROXY': proxy},
    }}, 'native_mcp_servers': [{'name': 'extra', 'command': 'unused'}]}
    config_path = tmp_path / 'root.json'
    config_path.write_text(json.dumps(config))
    profile = profile_dir(config, initialize=True)
    assert main([action, '--config', str(config_path), *extra]) == 0
    launch = json.loads((tmp_path / 'oc-launch.json').read_text())
    assert (launch['home'], launch['proxy'], launch['mcp']) == (str(profile / 'home'), proxy, False)
    if action == 'login':
        assert launch['args'] == ['--standalone', 'auth', 'login', *extra]
        assert not (tmp_path / 'oc-wire.jsonl').exists()
    else:
        result = json.loads(capsys.readouterr().out)
        assert result['initialized'] and result['providers'] == []
        assert launch['args'] == ['serve', '--hostname', '127.0.0.1', '--port', '0']
