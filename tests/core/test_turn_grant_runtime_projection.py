"""Signed runtime projection across speaker and transport changes."""
from contextlib import closing
from dataclasses import asdict, replace
import json
from types import SimpleNamespace

import pytest

from azimuthd.harnesses.common.common import environment
from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.composition.turns import TurnBoundaries, TurnCognition, _prepare_turn
from azimuthd.core.host.composition.workspace_surfaces import WorkspaceSurfaces
from azimuthd.core.runtime.turns.turn_pipeline import _build_authorized_plan, _execution_config, _execution_history


@pytest.mark.asyncio
@pytest.mark.parametrize('access', ['private', 'semi_public'])
async def test_unconfirmed_native_isolation_and_full_launch(tmp_path, access):
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        store.plugin_config = {'providers': {'slack': {'owner_user_id': 'lead'}}}
        session = Session('chat', Target('slack', 'room'), str(tmp_path),
                          config={'access': access, 'environment': {'PATH': '/tools'},
                                  'harnesses': {'codex': {'environment': {'PATH': '/backend'}}}})
        store.put_session(session)
        handler = SimpleNamespace(store=store, harness=None, config={})
        store.ingest('chat', 'one', (Part('text', text='draft'),), actor='guest')
        first = store.take_box('chat')
        token = store.issue_lease('chat', first.turn_id)
        assert grant_for(store, session, context=store.lease(token)).fs.mode.startswith('bwrap_')
        store.bind_harness('chat', 'codex', 'guest-native')
        store.fail_turn(first.turn_id, {'code': 'interrupted'})
        store.ingest('chat', 'two', (Part('text', text='continue'),), actor='lead')
        second = store.take_box('chat')
        with pytest.raises(PermissionError):
            store.lease(token)
        _, projected, _ = await _prepare_turn(handler, {'box': asdict(second)})
        assert projected.native_session_id == 'guest-native'
        assert projected.config['turn_grant']['fs']['mode'] == 'host_unrestricted'
        assert projected.config['turn_grant']['audience'] == access
        assert 'turn_grant' not in store.session('chat').config
        fresh, history, decision = _execution_history(store, projected, second.turn_id, cognition=TurnCognition())
        assert fresh.native_session_id is None and not history
        assert decision['reason'] == 'execution_partition_changed'

        token = store.issue_lease('chat', second.turn_id)
        host = SimpleNamespace(state=SimpleNamespace(authority_store=store))
        surfaces = WorkspaceSurfaces(host, None, {})
        admission = await surfaces.admission(session, token, turn_id=second.turn_id)
        assert 'exposure_profile' not in admission
        admission.update(task_token=token, api_base_url='http://127.0.0.1:9999', execution_generation='two')
        launch = _execution_config(fresh, admission, store.path)
        for env in (launch['environment'], launch['harnesses']['codex']['environment']):
            assert env['AZIMUTH_TASK_TOKEN'] == token
            assert env['AZIMUTH_TASK_API_URL'] == admission['api_base_url']
            assert 'CORTEX_TASK_TOKEN' not in env and 'AZIMUTH_SEMI_PUBLIC_SESSION' not in env
        env = environment(replace(fresh, config={**fresh.config, **launch}), shared_python_env=None)
        assert env['AZIMUTH_HOST_OPS'] == '1' and '/tools' in env['PATH'].split(':')
        assert env['AZIMUTH_TASK_TOKEN'] == token
        assert env['AZIMUTH_TASK_API_URL'] == admission['api_base_url']
        # Ephemeral avoids any external continuity sources while rendering the real prompt.
        prompt_session = replace(fresh, config={**fresh.config, **launch,
                                                'ephemeral': True, 'plugins_enabled': False})
        plan = await _build_authorized_plan(store, prompt_session, second, second, admission, None,
                                            TurnCognition().prompts.build_plan_async, TurnBoundaries())
        assert 'slack:lead' in plan.get('host_authority').text
        assert 'guest' not in plan.get('host_authority').text
        assert admission['api_base_url'] in plan.get('task_api').text
        store.bind_harness('chat', 'codex', 'lead-native')
        store.fail_turn(second.turn_id, {'code': 'interrupted'})
        store.ingest('chat', 'three', (Part('text', text='continue'),), actor='lead')
        third = store.take_box('chat')
        _, same, _ = await _prepare_turn(handler, {'box': asdict(third)})
        reused, _, decision = _execution_history(store, same, third.turn_id, cognition=TurnCognition())
        assert reused.native_session_id == 'lead-native' and decision is None


@pytest.mark.asyncio
async def test_live_scoped_socket_and_direct_turn_do_not_rewrite_workspace(tmp_path):
    import httpx
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.custody.outbox.delivery import Delivery

    workspace = tmp_path / 'work'
    index = workspace / '.cortex' / 'plugins' / 'INDEX.md'
    index.parent.mkdir(parents=True)
    index.write_text('shared')
    before = index.stat().st_mtime_ns
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        config = {'providers': {'slack': {'owner_user_id': 'lead'}}, 'state_dir': str(tmp_path)}
        app = create_app(store, Delivery(store, {}), run_delivery=False, service_config=config)
        surfaces = WorkspaceSurfaces(app, None, config)
        session = Session('chat', Target('slack', 'room'), str(workspace), config={'access': 'semi_public'})
        store.put_session(session)
        try:
            async with httpx.AsyncClient(trust_env=False) as client:
                for actor in ('member', 'lead', 'member'):
                    store.ingest('chat', actor + str(store.db.total_changes), (Part('text', text='hello'),), actor=actor)
                    box = store.take_box('chat')
                    token = store.issue_lease('chat', box.turn_id)
                    admission = await surfaces.admission(session, token, turn_id=box.turn_id)
                    if actor == 'lead':
                        assert 'host_api' not in admission
                    else:
                        assert 'host_gateway' in admission
                        grant = grant_for(store, session, turn_id=box.turn_id)
                        projected = replace(session, config={**session.config, 'turn_grant': grant.to_dict()})
                        wire = json.loads(json.dumps(dict(admission, task_token=token)))
                        launch = _execution_config(projected, wire, store.path)
                        plan = await _build_authorized_plan(
                            store, replace(projected, config={**projected.config, **launch,
                                                              'ephemeral': True, 'plugins_enabled': False}),
                            box, box, wire, None, TurnCognition().prompts.build_plan_async, TurnBoundaries())
                        assert 'slack:member' in plan.get('host_authority').text
                        assert token not in json.dumps(plan.to_dict())
                        assert 'GET /v1/docs' in plan.render_context()
                        assert launch['native_http_context']['token'] == token
                        assert 'AZIMUTH_TASK_TOKEN' not in launch['environment']
                        assert launch['native_mcp_servers'] == []
                        env = environment(replace(projected, config={**projected.config, **launch}),
                                          shared_python_env=None)
                        assert env['AZIMUTH_HOST_OPS'] == '0'
                        assert 'AZIMUTH_TASK_TOKEN' not in env and 'AZIMUTH_TASK_API_URL' not in env
                        response = await client.get(admission['host_api'] + '/v1/grant',
                                                    headers={'X-Azimuth-Task': token})
                        assert response.status_code == 200, response.text
                        assert response.json()['fs_mode'] == grant.fs.mode
                    assert index.stat().st_mtime_ns == before
                    assert list(index.parent.iterdir()) == [index]
                    store.fail_turn(box.turn_id, {'code': 'interrupted'})
        finally:
            await surfaces.close()


@pytest.mark.asyncio
async def test_model_command_rechecks_actor_without_persisting_grant(tmp_path):
    from azimuthd.core.edge.ports.contracts import IngressContext, ModelCommand, SetModelChoice
    from azimuthd.core.host.composition.control_actions import ControlExecutor

    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        store.plugin_config = {'providers': {'slack': {'owner_user_id': 'lead'}}}
        target = Target('slack', 'room')
        session = Session('chat', target, str(tmp_path), config={'access': 'semi_public'})
        store.put_session(session)
        for actor in ('lead', 'member'):
            executor = ControlExecutor(store, context=IngressContext(source_key=actor, actor=actor))
            read = await executor.execute(ModelCommand(target=target, session_id='chat'))
            assert read.ok and read.code == 'model_status'
            mutation = await executor.execute(SetModelChoice(target=target, session_id='chat', reset=True))
            if actor == 'lead':
                assert mutation.ok, mutation
            else:
                assert not mutation.ok and mutation.code == 'control_forbidden'
            assert 'turn_grant' not in store.session('chat').config


@pytest.mark.asyncio
async def test_interrupt_service_rechecked_between_admission_and_execution(tmp_path, monkeypatch):
    import httpx
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.host.composition.ingress import Ingress
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.host.composition.route_bindings import StoredBindings

    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        target = Target('slack', 'room')
        store.put_session(Session('chat', target, str(tmp_path)))
        store.ingest('chat', 'input', (Part('text', text='continue'),), actor='speaker')
        turn = store.take_box('chat').turn_id
        actions = ['control.stop', 'cross_session']
        config = {'services': {'bot': {'credential': 'secret', 'delegate': 'automation:bot',
                                      'default_target': asdict(target)}},
                  'authority_policy': {'subjects': {'automation:bot': {
                      'target_fields': ['slack:room'], 'allowed_actions': actions}}}}
        app = create_app(store, Delivery(store, {}), run_delivery=False,
                         session_bindings=StoredBindings(store), service_config=config)
        interrupted = []
        execute = Ingress.execute_item

        async def interrupt(session, turn_id):
            interrupted.append((session.session_id, turn_id))

        async def after_admission(ingress, row):
            ingress.interrupt = interrupt
            if row['source_key'].endswith(':revoked'):
                actions.remove('control.stop')
            return await execute(ingress, row)

        monkeypatch.setattr(Ingress, 'execute_item', after_admission)
        transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1))
        async with httpx.AsyncClient(transport=transport, base_url='http://core') as client:
            for key, expected in [('allowed', 'interrupted'), ('revoked', 'interrupt_forbidden')]:
                response = await client.post('/v1/service/sessions/chat/interrupt',
                                             headers={'X-Azimuth-Service': 'secret'},
                                             json={'expected_turn_id': turn, 'request_key': key})
                assert response.status_code == 200, response.text
                assert response.json()['result']['code'] == expected, response.text
                assert interrupted == [('chat', turn)]
        assert 'control.stop' not in actions


def test_worker_replay_uses_host_policy_inputs_without_credentials(tmp_path):
    from azimuthd.core.host.composition.service_workers import worker_route_root

    projected = worker_route_root({
        'plugins_enabled': False,
        'services': {'catalog': {'delegate': 'worker', 'secret': 'not-for-workers'},
                     'retired': {'enabled': False}},
        'asset_catalogs': {'data': str(tmp_path)}, 'workspace_upstream_enforces_public_dns': True,
    })
    assert projected['plugins_enabled'] is False
    assert projected['services'] == {'catalog': {'delegate': 'worker'}, 'retired': {'enabled': False}}
    assert projected['asset_catalogs'] == {'data': str(tmp_path)}
    assert projected['workspace_upstream_enforces_public_dns'] is True
