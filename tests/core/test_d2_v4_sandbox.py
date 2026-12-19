"""V4 dispatch binds the requested sandbox without confusing it with identity."""
from contextlib import closing
from dataclasses import asdict
import json
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.authority.identity.thread_sandbox import effective_sandbox
from azimuthd.harnesses import AgyHarness, CodexHarness, FallbackHarness
from azimuthd.core.host.composition.route_bindings import RouteBindings
from azimuthd.surfaces.slack.product.bindings import SlackBindings
from route_test_support import install_routes
from azimuthd.core.authority.task_authority import admit_native, grant_for
from test_d2_authority import DummySurface


@pytest.mark.asyncio
@pytest.mark.parametrize('source_limit,target_mode,override,status,bound_limit,error', [
    # A semi-public collaborator starts workspace-write; a thread limit can
    # narrow it further. Omission inherits the tighter effective boundary.
    # When both actor grants already have the same ceiling, it is not a
    # permanent thread restriction. Verify the effective grant after reopen.
    (None, None, None, 202, None, None),
    (None, None, 'workspace-write', 202, 'workspace-write', None),
    (None, None, 'read-only', 202, 'read-only', None),
    (None, 'read-only', None, 202, None, None),
    ('workspace-write', None, 'workspace-write', 202, 'workspace-write', None),
    ('read-only', 'workspace-write', None, 202, 'read-only', None),
    ('read-only', None, 'workspace-write', 403, None, 'sandbox_widens_source'),
    ('read-only', 'read-only', 'workspace-write', 422, None, 'sandbox_widens_target'),
    (None, 'read-only', 'workspace-write', 422, None, 'sandbox_widens_target'),
    (None, None, 'danger-full-access', 422, None, None),
    (None, None, 'typo', 422, None, None),
])
async def test_c2c_sandbox_at_admission_and_persisted_thread(
    tmp_path, source_limit, target_mode, override, status, bound_limit, error,
):
    with closing(Store(tmp_path / 'core.db')) as store:
        workspace = tmp_path / 'work'
        workspace.mkdir()
        router = Session('router', Target('qq', '74023'), str(workspace), config={
            'access': 'semi_public', 'thread_sandbox_override': source_limit, 'qq_thread_mode': 'coordinator',
            'coordinator_slack_channel': 'CWORK',
        })
        store.put_session(router)
        table = install_routes(
            store, tmp_path,
            qq={'74023': {'workspace': str(workspace), 'access': 'semi_public',
                          'qq_thread_mode': 'coordinator', 'coordinator_slack_channel': 'CWORK',
                          'authorized_senders': ['10002'],
                          'exposure': {'allowed_c2c_fields': ['slack:CWORK']}}},
            slack={'CWORK': {'workspace': str(workspace), 'sandbox': target_mode}},
        )
        cfg = tmp_path / 'slack.json'
        cfg.write_text(json.dumps(dict(team_id='T1', owner_user_id='U1', codex_home=str(tmp_path))))
        bindings = RouteBindings(store, table, sources={'slack': SlackBindings(store, cfg, routes=table)})
        target = Target('slack', 'CWORK')
        baseline = bindings.template(target)
        assert baseline.config.get('sandbox') == target_mode
        assert baseline.target == target
        surface = DummySurface()
        delivery = Delivery(store, {'slack': surface, 'qq': DummySurface()}, session_bindings=bindings)
        app = create_app(store, delivery, route_table=table, session_bindings=bindings, run_delivery=False,
                         service_config={'authority_policy': {'rules': [
                             {'user': 'qq:10002', 'field': 'slack:CWORK', 'level': 'member'},
                         ]}})
        store.ingest(router.session_id, 'request', (Part('text', text='please run'),), actor='10002')
        box = store.take_box(router.session_id)
        auth = {'X-Azimuth-Task': store.issue_lease(router.session_id, box.turn_id)}
        payload = dict(mode='c2c', destination='new_thread', request_key='open', target=asdict(target),
                       parts=[dict(kind='text', text='work')])
        if override is not None:
            payload['sandbox'] = override
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api:
            result = await api.post('/v1/send', json=payload, headers=auth)
            assert result.status_code == status, result.text
            if status != 202:
                if error is not None:
                    assert result.json()['detail']['code'] == error, result.text
                else:
                    assert any(item['loc'] == ['body', 'sandbox']
                               for item in result.json()['detail']), result.text
                assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()
                return
            source_grant = grant_for(store, router, turn_id=box.turn_id)
            assert not source_grant.allows('host_ops')
            assert source_grant.allows('c2c_send', 'slack:CWORK')
            did = result.json()['delivery_id']
            assert await delivery.once()
            row = store.delivery(did)
            assert row['state'] == 'delivered', row['error']
            worker = store.session(json.loads(row['request'])['target_session'])
            assert worker.config.get('thread_sandbox_override') == bound_limit
            assert worker.config.get('sandbox') == (bound_limit or target_mode)
            assert bindings.resolve(worker.target).config.get('sandbox') == (bound_limit or target_mode)
            assert bindings.template(target).config.get('sandbox') == target_mode
            workbox = store.take_box(worker.session_id)
            grant = grant_for(store, worker, turn_id=workbox.turn_id)
            assert grant.prompt_profile.actor == 'qq:10002' and not grant.allows('host_ops')
            assert grant.fs.mode == ('bwrap_ro' if (bound_limit or target_mode) == 'read-only' else 'bwrap_rw')
            # Scopes carry preference provenance only. No extra grant travels with them.
            assert workbox.items[0].source_context['authority_scopes'] == [
                {**asdict(router.target), 'shared': True}]
            assert not grant.allows_target('slack:CPRIVATE')
            with closing(Store(store.path)) as reopened:
                reopened.plugin_config = store.plugin_config
                from azimuthd.core.host.composition.route_bindings import RouteTable
                RouteTable(table.path, store=reopened, root=table.root)
                assert grant_for(reopened, reopened.session(worker.session_id), turn_id=workbox.turn_id) == grant
            guest = {'X-Azimuth-Task': store.issue_lease(worker.session_id, workbox.turn_id)}
            from azimuthd.core.exposure.profile import profile_from_grant
            scoped = app.state.build_scoped_app(profile_from_grant(grant), binding=worker)
            before = store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0]
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=scoped), base_url='http://test') as child:
                bad = await child.post('/v1/send', json={**payload, 'request_key':'unrelated',
                                       'target': {'platform': 'slack', 'channel':'CPRIVATE'}}, headers=guest)
            assert bad.status_code == 403 and bad.json()['detail']['code'] == 'task_context_access', bad.text
            assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == before
            if override is not None:
                retry = await api.post('/v1/send', json=payload, headers=auth)
                assert retry.json()['delivery_id'] == did
                conflict = dict(payload)
                conflict.pop('sandbox')
                retry = await api.post('/v1/send', json=conflict, headers=auth)
                assert retry.status_code == 409


@pytest.mark.parametrize('mode,destination', [('display','new_thread'), ('c2c','existing')])
def test_sandbox_only_on_explicit_c2c_new_threads(mode, destination):
    from pydantic import ValidationError
    from azimuthd.core.edge.http.api import SendBody
    with pytest.raises(ValidationError, match='sandbox_requires_c2c_new_thread'):
        SendBody(request_key='test', parts=[{'kind':'text','text':'text'}], sandbox='read-only',
                 mode=mode, destination=destination)


def test_null_override_is_not_a_sandbox():
    from pydantic import ValidationError
    from azimuthd.core.edge.http.api import SendBody
    with pytest.raises(ValidationError, match='invalid_thread_sandbox'):
        SendBody(request_key='test', parts=[{'kind':'text','text':'text'}], sandbox=None,
                 mode='c2c', destination='new_thread')


def test_public_ceiling_and_owner_default(tmp_path):
    from azimuthd.core.authority.identity.thread_sandbox import check
    with closing(Store(tmp_path / 'case.db')) as store:
        store.plugin_config = {'slack_owner_user_id': 'U1'}
        def native(channel, **config):
            s = Session(channel, Target('slack', channel), str(tmp_path), config=config)
            return admit_native(store, s, 'U1')
        public = native('open', access='public')
        target = native('private')
        limited = native('limited', thread_sandbox_override='read-only', sandbox='read-only')
        assert target.fs.mode == 'host_unrestricted'
        with pytest.raises(PermissionError, match='sandbox_widens_source'):
            check(public, target, None)
        check(public, target, 'workspace-write')
        check(limited, limited, None)
        with pytest.raises(PermissionError, match='sandbox_widens_source'):
            check(limited, target, 'workspace-write')


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['workspace-write', 'read-only'])
async def test_native_launch_receives_thread_sandbox(tmp_path, mode, monkeypatch):
    fake_bin = '/usr/bin/bwrap'
    monkeypatch.setattr(shutil, 'which', lambda name, **kwargs: fake_bin if name == 'bwrap' else None)
    workspace = tmp_path / 'work'
    workspace.mkdir()
    from public_test_support import fake_native_login
    fake_native_login(tmp_path / 'auth.json', {'tokens': {'access_token': 'test-codex'}})
    fake_native_login(tmp_path / '.gemini/antigravity-cli/antigravity-oauth-token', {'token': 'test-agy'})
    base = Session('worker', Target('slack', 'CWORK', '123.456'), str(workspace), config={
        'sandbox': mode, 'thread_sandbox_override': mode, 'approval_policy': 'never',
        'environment': {'HOME': str(tmp_path)}, 'codex_home': str(tmp_path),
        'harnesses': {'agy': {'sandbox': 'danger-full-access', 'approval_policy': 'on-request'}},
    })
    with closing(Store(tmp_path / 'launch.db')) as store:
        store.plugin_config = {'slack_owner_user_id': 'U1'}
        grant = admit_native(store, base, 'U1')
        from azimuthd.core.exposure.profile import profile_from_grant
        from azimuthd.core.host.composition.workspace_surfaces import wire
        base.config['turn_grant'] = grant.to_dict()
        base.config['native_http_context'] = dict(
            api_url='http://127.0.0.1:1', database=store.path, session_id=base.session_id,
            exposure=dict(workspace_api=str(tmp_path/'api'), workspace_gateway=str(tmp_path/'gateway'),
                          profile=wire(profile_from_grant(grant)), command_names={},
                          visible_fields=[], management_fields=[], surface_routes={}))
    native = SimpleNamespace(start=AsyncMock(), initialize=AsyncMock(), close=AsyncMock(),
                             request=AsyncMock(return_value={'thread':{'id':'native'}}))
    h = CodexHarness(server_factory=lambda *a, **kw: native)
    await h.start(base)
    try:
        method, options = native.request.await_args.args
        assert method == 'thread/start'
        from azimuthd.harnesses.common.capabilities import _codex_profile
        assert 'sandbox' not in options
        _, profile = _codex_profile(h.bound_session.config)
        assert h.bound_session.config['codex_permission_profile'] == 'cortex-workspace'
        assert profile['filesystem'][str(workspace)] == ('read' if mode == 'read-only' else 'write')
        assert profile['network']['enabled'] is False
        assert options['approvalPolicy'] == 'never'
    finally:
        await h.close()

    actual = {}
    def core(args, **kwargs):
        actual.update(args=args, **kwargs)
        return SimpleNamespace(start=AsyncMock(return_value='agy-native'), close=AsyncMock())
    h = AgyHarness(core_factory=core)
    worker = FallbackHarness(base).backend_session(base, 'agy')
    assert effective_sandbox(worker.config) == mode
    assert worker.config['approval_policy'] == 'never'
    await h.start(worker)
    try:
        assert actual['args'][-2:] == ['acp', '--sandbox']
        assert actual['sandbox_mode'] == mode
        request = {'toolCall': {'kind': 'edit', 'locations': [{'path': str(workspace / 'new')}]}}
        if mode == 'read-only':
            assert actual['args'][0] == fake_bin
            assert ['--ro-bind', str(workspace), str(workspace)] == actual['args'][5:8]
            assert actual['require_acp'] is True
            assert not await actual['on_permission'](request)
        else:
            assert actual['args'][0] != fake_bin
            assert await actual['on_permission'](request)
    finally:
        await h.close()


def test_codex_named_profile_preserves_read_deny_and_network_policy(tmp_path):
    from azimuthd.harnesses.common.custom_provider import codex_launch_command
    fs = 'permissions.bound.filesystem={":minimal"="read","/work"="write","/secret"="none"}'
    network = 'permissions.bound.network.enabled=true'
    cmd = codex_launch_command({'codex_permission_profile':'bound', 'thread_sandbox_override':'read-only',
        'sandbox':'read-only','codex_raw_args':['-c', fs, '-c', network]}, {})
    assert network in cmd
    assert cmd[-1].startswith('permissions.bound.filesystem=')
    assert '"/work" = "read"' in cmd[-1] and '"/secret" = "none"' in cmd[-1]


def test_linux_readonly_agy_mount(tmp_path):
    from azimuthd.harnesses.common.isolation import readonly_workspace_command
    if not shutil.which('bwrap'):
        pytest.skip('bubblewrap unavailable')
    check = subprocess.run(['bwrap', '--bind', '/', '/', '--', 'true'], capture_output=True)
    if check.returncode:
        pytest.skip('mount namespaces unavailable')
    original = tmp_path / 'original'
    original.write_text('keep')
    command = readonly_workspace_command(['/bin/sh', '-c', 'cat "$1"; ! echo changed > "$1"', '--',
                                          str(original)], Path(tmp_path))
    proc = subprocess.run(command, capture_output=True, text=True, check=True)
    assert proc.stdout == 'keep'
    assert original.read_text() == 'keep'
