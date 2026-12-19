"""The task's actual HTTP entry points share the signed-grant boundary."""
from contextlib import closing
from dataclasses import asdict
import json

import httpx
import pytest
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host

from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.exposure.profile import profile_from_grant
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.policy.routes.routes import RouteTable


class CapturedSlack:
    def __init__(self):
        self.sent = []

    async def send(self, target, part, key, receipt, checkpoint):
        self.sent.append((target, part.text))
        return {'confirmed': True, 'message_id': 'fixture-message'}

    async def history(self, target, cursor=None, limit=100):
        return {"messages": [{"channel": target.channel, "text": "fixture-history"}]}


def native(store, session, actor):
    store.ingest(session.session_id, f'{actor}-message', (Part('text', text='check'),), actor=actor)
    box = store.take_box(session.session_id)
    return store.issue_lease(session.session_id, box.turn_id), box.turn_id


def client(app, token=None):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://task',
                             headers={'X-Azimuth-Task': token} if token else {})


@pytest.mark.asyncio
async def test_same_http_controls_on_both_listeners(tmp_path):
    store = Store(tmp_path / 'core.sqlite3')
    try:
        config = {'slack_owner_user_id': 'U1', 'plugins_enabled': False}
        store.plugin_config = config
        workspace = str(tmp_path)
        source = Session('sender', Target('slack', 'C1', '101'), workspace, config={'access': 'semi_public'})
        target = Session('target', Target('slack', 'C2', '102'), workspace, config={'access': 'private'})
        store.put_session(source)
        store.put_session(target)
        routes = tmp_path / 'routes.json'
        routes.write_text(json.dumps({'platforms': {'slack': {'channels': {
            'C1': {'workspace': workspace, 'access': 'semi_public'},
            'C2': {'workspace': workspace, 'access': 'private'},
        }}}}))
        table = RouteTable(routes, store=store)
        token, turn = native(store, source, 'U1')
        grant = grant_for(store, source, turn_id=turn)
        transport = CapturedSlack()
        delivery = Delivery(store, {'slack': transport})
        app = create_app(store, delivery, route_table=table, service_config=config, run_delivery=False)
        scoped = app.state.build_scoped_app(profile_from_grant(grant), binding=source)

        for surface in (app, scoped):
            async with client(surface, token) as http:
                data = await http.get('/v1/grant', params={'include_catalog': 'false'})
                assert data.status_code == 200, data.text
                assert 'cross_session' in data.json()['allowed_actions']
                authority = await http.get('/v1/task-authority')
                assert authority.status_code == 200, authority.text
                assert (authority.json()['session_id'], authority.json()['turn_id']) == (source.session_id, turn)
                history = await http.get('/v1/history', params={'session_id': target.session_id})
                assert history.status_code == 200, history.text
                assert history.json()['messages'][0]['channel'] == 'C2'
                plan = await http.post('/v1/send', json={
                    'request_key': 'preview', 'mode': 'display', 'preflight': True,
                    'target': {'platform': 'slack', 'channel': 'C2', 'thread': '102'},
                    'parts': [{'kind': 'text', 'text': 'fixture-only'}],
                })
                assert plan.status_code == 202, plan.text
                assert plan.json() == {'authorized': True, 'target_audience': 'private'}
                assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
        async with client(scoped, token) as http:
            send = await http.post('/v1/send', json={
                'request_key': 'deliver', 'mode': 'display',
                'parts': [{'kind': 'text', 'text': 'capture this'}],
            })
            assert send.status_code == 202, send.text
            assert await delivery.once()
            status = await http.get(send.json()['status_url'])
            assert status.status_code == 200 and status.json()['state'] == 'delivered', status.text
            assert transport.sent == [(source.target, 'capture this')]
        async with client(scoped) as http:
            denied = await http.get('/v1/grant', headers={'X-Cortex-Task': token})
            assert denied.status_code == 401, denied.text
    finally:
        store.close()


@pytest.mark.asyncio
async def test_scoped_surface_refuses_unrelated_lease_and_preserves_local_history(tmp_path):
    store = Store(tmp_path/'core.sqlite3')
    try:
        config = {'plugins_enabled': False}
        store.plugin_config = config
        source = Session('low', Target('slack', 'C1', '101'), str(tmp_path), config={'access': 'semi_public'})
        other = Session('other', Target('slack', 'C1', '102'), str(tmp_path), config={'access': 'semi_public'})
        store.put_session(source)
        store.put_session(other)
        one, turn = native(store, source, 'U2')
        two, _ = native(store, other, 'U2')
        delivery = Delivery(store, {'slack': CapturedSlack()})
        app = create_app(store, delivery, service_config=config, run_delivery=False)
        scoped = app.state.build_scoped_app(profile_from_grant(grant_for(store, source, turn_id=turn)),
                                            binding=source)
        async with client(scoped, one) as http:
            own = await http.get('/v1/history')
            assert own.status_code == 200, own.text
            denied = await http.get('/v1/history', params={'session_id': other.session_id})
            assert denied.status_code == 404, denied.text
        async with client(scoped, two) as http:
            denied = await http.get('/v1/grant')
            assert denied.status_code == 403, denied.text
            assert denied.json()['detail']['code'] == 'task_surface_mismatch'
        from azimuthd.core.host.composition.workspace_surfaces import WorkspaceSurfaces
        WorkspaceSurfaces(app, None, config)
        async with client(app, one) as http:
            view = await http.get('/v1/grant', params={'include_catalog': 'false'})
            assert view.status_code == 200, view.text
            assert 'cross_session' not in view.json()['allowed_actions']
            assert not ({'roots', 'prompt_profile', 'target_fields', 'session_id'} & view.json().keys())
            for method, path in [('GET', '/v1/history'), ('GET', '/v1/task-authority'),
                                 ('POST', '/v1/grant'), ('GET', '/v1/docs')]:
                denied = await http.request(method, path)
                assert denied.status_code == 404, (method, path, denied.text)
            store.db.execute('UPDATE leases SET active=0 WHERE token=?', (one,))
            expired = await http.get('/v1/grant')
            assert expired.status_code == 410, expired.text
    finally:
        store.close()


@pytest.mark.asyncio
async def test_service_identity_without_path_allowlist_and_pure_preflight(tmp_path):
    store = Store(tmp_path/'core.sqlite3')
    try:
        target = Target('slack', 'C1')
        store.put_session(Session('root', target, str(tmp_path), config={'access': 'private'}))
        config = {'plugins_enabled': False, 'services': {'custom': {
            'credential': 'fixture-local', 'default_target': {'platform': 'slack', 'channel': 'C1'},
            'workspace': str(tmp_path), 'delegate': 'automation:custom',
        }, 'custom-no-default': {'credential': 'fixture-no-default'},
            'status-only': {'credential': 'fixture-status-only', 'delegate': 'automation:status-only',
                            'default_target': {'platform': 'slack', 'channel': 'C1'}}},
            'authority_policy': {'subjects': {
                'automation:custom': {'target_fields': ['slack:C1'],
                                      'allowed_actions': ['display', 'status', 'service.receipts']},
                'automation:status-only': {'target_fields': ['slack:C1'], 'allowed_actions': ['status']},
            }}}
        app = create_app(store, Delivery(store, {}), service_config=config, run_delivery=False)
        headers = {'X-Azimuth-Service': 'fixture-local'}
        async with client(app) as http:
            response = await http.post('/v1/send', headers=headers, json={
                'request_key': 'preview', 'mode': 'display', 'preflight': True,
                'parts': [{'kind': 'text', 'text': 'validation only'}],
            })
            assert response.status_code == 202, response.text
            assert response.json() == {'authorized': True, 'target_audience': 'private'}
            assert store.db.execute("SELECT count(*) FROM sessions WHERE session_id='companion:custom'").fetchone()[0] == 0
            assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
            visible = await http.get('/v1/service/deliveries', headers=headers)
            assert visible.status_code == 200, visible.text
            minimal = await http.get('/v1/service/deliveries',
                                     headers={'X-Azimuth-Service': 'fixture-no-default'})
            assert minimal.status_code == 200, minimal.text
            for query in ({}, {'request_key': 'service-delivery'}):
                status_only = await http.get('/v1/service/deliveries', params=query,
                                             headers={'X-Azimuth-Service': 'fixture-status-only'})
                assert status_only.status_code == 403, status_only.text
            queued = await http.post('/v1/send', headers=headers, json={
                'request_key': 'service-delivery', 'mode': 'display',
                'parts': [{'kind': 'text', 'text': 'fixture queued only'}],
            })
            assert queued.status_code == 202, queued.text
            from azimuthd.core.storage.task_authority import get
            from azimuthd.core.storage.turn_grants import ceiling
            request = json.loads(store.delivery(queued.json()['delivery_id'])['request'])
            task = get(store.db, request['task_authority_id'])
            assert task.origin_actor == 'service:custom'
            assert ceiling(store, task).allows('display', 'slack:C1')
            config['services']['custom']['enabled'] = False
            denied = await http.get('/v1/service/deliveries', headers=headers)
            assert denied.status_code == 401, denied.text
    finally:
        store.close()


@pytest.mark.asyncio
async def test_service_interrupt_binds_explicit_null_before_signing(tmp_path, monkeypatch):
    from azimuthd.core.host.composition import ingress

    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        target = Target('slack', 'C1')
        for sid in ('work', 'idle'):
            store.put_session(Session(sid, target, str(tmp_path)))
        store.ingest('work', 'native message', (Part('text', text='work'),), actor='U1')
        turn_id = store.take_box('work').turn_id
        config = {'plugins_enabled': False, 'services': {'fixture': {
            'credential': 'fixture-local', 'delegate': 'automation:interrupt',
            'default_target': {'platform': 'slack', 'channel': 'C1'}},
        }, 'authority_policy': {'subjects': {'automation:interrupt': {
            'target_fields': ['slack:C1'], 'allowed_actions': ['cross_session', 'control.stop'],
        }}}}
        interrupted = []

        async def interrupt(_store, session, turn):
            interrupted.append((session.session_id, turn))

        monkeypatch.setattr(ingress, 'interrupt_worker', interrupt)
        app = create_app(store, Delivery(store, {}), service_config=config, run_delivery=False)
        headers = {'X-Azimuth-Service': 'fixture-local'}
        async with client(app) as http:
            missing = await http.post('/v1/service/sessions/work/interrupt', headers=headers,
                                      json={'request_key': 'missing'})
            assert missing.status_code == 422, missing.text
            for sid, result in (('work', 'interrupted'), ('idle', 'already_idle')):
                response = await http.post(f'/v1/service/sessions/{sid}/interrupt', headers=headers,
                                           json={'expected_turn_id': None, 'request_key': sid})
                assert response.status_code == 200, response.text
                assert response.json()['result']['code'] == result, response.text
        assert interrupted == [('work', turn_id)]


@pytest.mark.asyncio
async def test_asset_stream_and_budget_use_the_same_bound_mount(tmp_path):
    from azimuthd.core.authority.assets import AssetService

    store = Store(tmp_path/'core.sqlite3')
    try:
        root = tmp_path/'shared'
        root.mkdir()
        (root/'note.txt').write_bytes(b'abcde')
        (root/'extra.txt').write_bytes(b'1234')
        config = {'plugins_enabled': False, 'asset_catalogs': {'docs': str(root)}}
        store.plugin_config = config
        session = Session('local', Target('qq', '101'), str(tmp_path), config={
            'access': 'public', 'exposure': {'asset_scopes': ['docs']}, 'transfer_limit_bytes': 8,
        })
        store.put_session(session)
        token, turn = native(store, session, '42')
        assets = AssetService.from_config(config)
        app = create_app(store, Delivery(store, {}, assets=assets), service_config=config, run_delivery=False)
        scoped = app.state.build_scoped_app(profile_from_grant(grant_for(store, session, turn_id=turn)),
                                            binding=session)
        async with client(scoped, token) as http:
            first = await http.get('/v1/media', params={'reference': 'asset://docs/note.txt'})
            assert first.status_code == 200, first.text
            assert first.content == b'abcde'
            assert 'asset://docs/note.txt@' in str(store.lease(token)['context']['transfer_inputs'])
            over_limit = await http.get('/v1/media', params={'reference': 'asset://docs/extra.txt'})
            assert over_limit.status_code == 413, over_limit.text
    finally:
        store.close()


@pytest.mark.asyncio
async def test_managed_dispatch_and_live_revocation_are_shared(tmp_path):
    from azimuthd.core.authority.grants.managed_actions import make_lease
    from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter

    store = Store(tmp_path/'core.sqlite3')
    try:
        config = {'plugins_enabled': False}
        store.plugin_config = config
        cap = 'member_preferences.read'
        source = Session('managed', Target('slack', 'C1', '101'), str(tmp_path), config={
            'access': 'semi_public', 'managed_capabilities': {'collaborator': [cap]},
            'member_preferences': {'root': str(tmp_path/'prefs'), 'axes': {}},
        })
        store.put_session(source)
        _, turn = native(store, source, 'U2')
        lease = make_lease(store, source, turn)
        token = store.issue_lease(source.session_id, turn, context={'origin_lease': lease.encode()})
        policy = LivePolicy(tmp_path/'policy.json')
        writer = PolicyWriter(policy, store.db)
        writer.publish({'slack:C1': {'capabilities': {'collaborator': {'U2': [cap]}}}}, expected_version=0)
        app = create_app(store, Delivery(store, {}, live_policy=policy), service_config=config, run_delivery=False)
        scoped = app.state.build_scoped_app(profile_from_grant(grant_for(store, source, turn_id=turn)),
                                            binding=source)
        operation = {'operation': cap, 'payload': {}}
        for surface in (app, scoped):
            async with client(surface, token) as http:
                allowed = await http.post('/v1/operation', json=operation)
                assert allowed.status_code == 200, allowed.text
                assert allowed.json().get('preferences') == [], allowed.text
        writer.publish({'slack:C1': {}}, expected_version=1)
        for surface in (app, scoped):
            async with client(surface, token) as http:
                revoked = await http.post('/v1/operation', json=operation)
                assert revoked.status_code == 403, revoked.text
    finally:
        store.close()


@pytest.mark.asyncio
async def test_real_worker_registration_uses_one_signed_grant(tmp_path):
    import os
    from azimuthd.core.edge.http.control_server import Control
    from azimuthd.core.edge.ports.control import process_birth, register

    store = Store(tmp_path/'core.sqlite3')
    control = Control(store, tmp_path/'control.sock', api_base_url='http://task')
    await control.start()
    try:
        config = {'slack_owner_user_id': 'U1', 'plugins_enabled': False}
        store.plugin_config = config
        source = Session('worker-session', Target('slack', 'C1', '101'), str(tmp_path),
                         config={'access': 'semi_public'})
        store.put_session(source)
        store.db.execute("""INSERT INTO workers(session_id,generation,pid,birth,state,updated)
                           VALUES(?,?,?,?,'running',0)""",
                         (source.session_id, 'worker', os.getpid(), process_birth(os.getpid())))
        app = create_app(store, Delivery(store, {}), service_config=config, run_delivery=False)
        _, first = native(store, source, 'U1')
        owner = await register(control.path, source.session_id, first)
        assert (await register(control.path, source.session_id, first))['task_token'] == owner['task_token']
        store.fail_turn(first, {'code': 'fixture_done'})
        _, second = native(store, source, 'U2')
        member = await register(control.path, source.session_id, second)
        assert owner['execution_generation'] != member['execution_generation']
        async with client(app, owner['task_token']) as http:
            assert (await http.get('/v1/grant')).status_code == 410
        async with client(app, member['task_token']) as http:
            current = await http.get('/v1/grant', params={'include_catalog': 'false'})
            assert current.status_code == 200, current.text
            assert current.json()['fs_mode'] == 'bwrap_rw'
            assert 'host_ops' not in current.json()['allowed_actions']
        store.db.execute("UPDATE workers SET birth='other-instance' WHERE session_id=?", (source.session_id,))
        async with client(app, member['task_token']) as http:
            assert (await http.get('/v1/grant')).status_code == 410
    finally:
        await control.close()
        store.close()


@pytest.mark.asyncio
async def test_managed_asset_image_returns_authorized_bytes_and_honors_revocation(tmp_path):
    import base64
    from io import BytesIO
    from PIL import Image

    from azimuthd.core.authority.assets import AssetService
    from azimuthd.core.authority.grants.managed_actions import make_lease
    from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter

    store = Store(tmp_path/'core.sqlite3')
    try:
        root = tmp_path/'pictures'
        root.mkdir()
        image = BytesIO()
        Image.new('RGB', (2, 2), 'blue').save(image, format='PNG')
        (root/'sample.png').write_bytes(image.getvalue())
        config = {'plugins_enabled': False, 'asset_catalogs': {'pictures': str(root)}}
        store.plugin_config = config
        cap = 'media.read'
        session = Session('visual', Target('slack', 'C1', '101'), str(tmp_path), config={
            'access': 'semi_public', 'managed_capabilities': {'collaborator': [cap]},
            'exposure': {'asset_scopes': ['pictures']},
        })
        store.put_session(session)
        _, turn = native(store, session, 'U2')
        origin = make_lease(store, session, turn)
        token = store.issue_lease(session.session_id, turn, context={'origin_lease': origin.encode()})
        policy = LivePolicy(tmp_path/'policy.json')
        writer = PolicyWriter(policy, store.db)
        writer.publish({'slack:C1': {'capabilities': {'collaborator': {'U2': [cap]}}}}, expected_version=0)
        delivery = Delivery(store, {}, live_policy=policy, assets=AssetService.from_config(config))
        app = create_app(store, delivery, service_config=config, run_delivery=False)
        scoped = app.state.build_scoped_app(profile_from_grant(grant_for(store, session, turn_id=turn)),
                                            binding=session)
        body = {'operation': cap, 'payload': {'reference': 'asset://pictures/sample.png'}}
        async with client(scoped, token) as http:
            allowed = await http.post('/v1/operation', json=body)
            assert allowed.status_code == 200, allowed.text
            assert base64.b64decode(allowed.json()['parts'][0]['data']) == image.getvalue()
            writer.publish({'slack:C1': {}}, expected_version=1)
            denied = await http.post('/v1/operation', json=body)
            assert denied.status_code == 403, denied.text
    finally:
        store.close()


@pytest.mark.asyncio
async def test_public_route_blocks_cross_session_resources_with_a_private_snapshot(tmp_path):
    workspace = str(tmp_path)
    config = {'slack_owner_user_id': 'U1', 'plugins_enabled': False}
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        store.plugin_config = config
        source = Session('source', Target('slack', 'C1', '101'), workspace)
        target = Session('target', Target('slack', 'C2', '102'), workspace)
        store.put_session(source)
        store.put_session(target)
        routes = tmp_path / 'routes.json'
        routes.write_text(json.dumps({'platforms': {'slack': {'channels': {
            'C1': {'workspace': workspace, 'access': 'private'},
            'C2': {'workspace': workspace, 'access': 'public'},
        }}}}))
        table = RouteTable(routes, store=store)
        token, _ = native(store, source, 'U1')
        app = create_app(store, Delivery(store, {}), route_table=table,
                         service_config=config, run_delivery=False)
        async with client(app, token) as http:
            status = await http.get('/v1/resources', params={'session_id': target.session_id})
            change = await http.post('/v1/memory', json={'session_id': target.session_id, 'tier': '2g'})
            for response in (status, change):
                assert response.status_code == 403, response.text
                assert response.json()['detail']['code'] == 'public_target_isolation'
        assert 'memory_limit_bytes' not in store.session(target.session_id).config


@pytest.mark.asyncio
async def test_restricted_slack_display_requires_own_thread_on_both_listeners(tmp_path):
    store = Store(tmp_path/'core.sqlite3')
    try:
        config = {'plugins_enabled': False, 'slack_owner_user_id': 'U1'}
        source = Session('public', Target('slack', 'C1', '101.000001'), str(tmp_path), config={'access': 'public'})
        sibling = Session('sibling', Target('slack', 'C1', '102.000001'), str(tmp_path), config={'access': 'public'})
        same_address = Session('distinct', source.target, str(tmp_path), config={'access': 'public'})
        owner = Session('owner', Target('slack', 'C2', '103.000001'), str(tmp_path))
        other_thread = Target('slack', 'C2', '104.000001')
        for session in (source, sibling, same_address, owner):
            store.put_session(session)
        store.plugin_config = config
        token, turn = native(store, source, 'U2')
        transport = CapturedSlack()
        delivery = Delivery(store, {'slack': transport})
        app = create_app(store, delivery, service_config=config, run_delivery=False)
        scoped = app.state.build_scoped_app(profile_from_grant(grant_for(store, source, turn_id=turn)),
                                            binding=source)
        body = {'mode': 'display', 'parts': [{'kind': 'text', 'text': 'captured shared result'}]}
        for index, listener in enumerate((app, scoped)):
            async with client(listener, token) as http:
                for n, target in enumerate((sibling.target, Target('slack', 'C1'), other_thread)):
                    for preflight in (True, False):
                        denied = await http.post('/v1/send', json={**body, 'request_key': f'outside-{index}-{n}',
                            'target': {'platform': target.platform, 'channel': target.channel, 'thread': target.thread},
                            'preflight': preflight})
                        assert denied.status_code == 403, denied.text
                assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == index
                accepted = await http.post('/v1/send', json={**body, 'request_key': f'own-{index}'})
                assert accepted.status_code == 202, accepted.text
                assert await delivery.once()
                status = await http.get(accepted.json()['status_url'])
                assert status.json()['state'] == 'delivered'
                for session in (sibling, same_address):
                    denied = await http.get('/v1/history', params={'session_id': session.session_id})
                    assert denied.status_code == 404, denied.text
        assert transport.sent == [(source.target, 'captured shared result')] * 2
        from azimuthd.core.custody.outbox import Egress
        receipt = Egress(store).send(same_address.session_id, 'other-receipt', same_address.target,
                                    (Part('text', text='other'),))
        async with client(scoped, token) as http:
            denied_status = await http.get(f'/v1/status/{receipt}')
            assert denied_status.status_code == 404, denied_status.text
        store.set_delivery(receipt, 'delivery_failed')
        full_token, full_turn = native(store, owner, 'U1')
        assert grant_for(store, owner, turn_id=full_turn).allows('cross_session', 'slack:C2')
        async with client(app, full_token) as http:
            authorized = await http.post('/v1/send', json={**body, 'request_key': 'authorized-other-thread',
                'target': {'platform': other_thread.platform, 'channel': other_thread.channel, 'thread': other_thread.thread}})
            assert authorized.status_code == 202, authorized.text
            assert await delivery.once()
        assert transport.sent[-1] == (other_thread, 'captured shared result')
    finally:
        store.close()


@pytest.mark.asyncio
async def test_text_send_limit_applies_to_defaults_and_preflight_before_file_io(tmp_path):
    store = Store(tmp_path/'core.sqlite3')
    try:
        target = {'platform': 'slack', 'channel': 'C1', 'thread': '101.000001'}
        cfg = {'plugins_enabled': False, 'services': {'notice': {
            'credential': 'fixture-notice', 'delegate': 'automation:notice',
            'default_target': target, 'workspace': str(tmp_path),
        }}, 'authority_policy': {'subjects': {'automation:notice': {
            'allowed_actions': ['display', 'status'],
            'target_fields': ['slack:C1'],
            'send_limits': [{'field': 'slack:C1', 'mode': 'display', 'address': 'thread',
                             'key_prefix': 'notice:'}],
        }}}}
        app = create_app(store, Delivery(store, {}), service_config=cfg, run_delivery=False)
        headers = {'X-Azimuth-Service': 'fixture-notice'}
        body = {'request_key': 'notice:1', 'parts': [{'kind': 'markdown', 'text': 'fixture'}]}
        async with client(app) as http:
            for change in (
                {'request_key': 'notice:'},
                {'parts': [{'kind': 'file', 'path': '/fixture-is-never-opened'}]},
                {'target': {**target, 'thread': 'main'}},
                {'target': {**target, 'thread': '101.00001'}},
                {'target': {**target, 'thread': None}, 'destination': 'new_thread'},
                {'reply_to_message_id': '101.000000'},
                {'platform_options': {'special': True}},
            ):
                for preview in (False, True):
                    response = await http.post('/v1/send', headers=headers,
                                               json={**body, **change, 'preflight': preview})
                    assert response.status_code == 403, response.text
                    assert response.json()['detail']['code'] == 'message_capability_denied'
            preview = await http.post('/v1/send', headers=headers, json={**body, 'preflight': True})
            assert preview.status_code == 202, preview.text
            assert preview.json()['authorized']
            assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
            assert not store.db.execute("SELECT 1 FROM sessions WHERE session_id='companion:notice'").fetchone()
    finally:
        store.close()


_SUBSCRIPTION_ROUTES = {
    'GET /v1/subscriptions', 'GET /v1/subscriptions/{subscription_id}',
    'POST /v1/subscriptions', 'PUT /v1/subscriptions/{subscription_id}',
    'DELETE /v1/subscriptions/{subscription_id}', 'GET /v1/events/capabilities',
    'GET /v1/events/read_ref',
}
_OTHER_EVENT_ROUTES = {
    'POST /v1/events/wait', 'POST /v1/events/ack', 'GET /v1/events/health',
    'GET /v1/events/tree', 'POST /v1/jobs/local', 'POST /v1/waitpoints',
    'POST /v1/waitpoints/external',
}


@pytest.mark.asyncio
async def test_event_discovery_matches_public_and_full_task_http(tmp_path):
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        cfg = {'plugins_enabled': False, 'slack_owner_user_id': 'U1'}
        app = create_app(store, Delivery(store, {}), service_config=cfg, run_delivery=False)
        public = Session('public', Target('slack', 'C1', '101.000001'), str(tmp_path), config={'access': 'public'})
        owner = Session('owner', Target('slack', 'C2', '102.000001'), str(tmp_path))
        for session in (public, owner):
            store.put_session(session)
        token, turn = native(store, public, 'U2')
        grant = grant_for(store, public, turn_id=turn)
        assert grant.allows('events.subscribe', 'slack:C1') and not grant.allows('events.barrier', 'slack:C1')
        scoped = app.state.build_scoped_app(profile_from_grant(grant), binding=public)
        for listener in (app, scoped):
            async with client(listener, token) as http:
                help_response = await http.get('/v1/help', params={'topic': 'commands'})
                assert help_response.status_code == 200, help_response.text
                routes = set(help_response.json()['routes'])
                assert _SUBSCRIPTION_ROUTES <= routes
                assert not _OTHER_EVENT_ROUTES & routes
                assert not {'GET /v1/update', 'GET /v1/task-authority', 'POST /v1/task-authority'} & routes
                docs = await http.get('/v1/docs')
                assert docs.status_code == 200, docs.text
                assert all(route in docs.text for route in _SUBSCRIPTION_ROUTES)
                assert not any(route in docs.text for route in _OTHER_EVENT_ROUTES)
                assert 'GET /v1/update' not in docs.text
                assert 'task-authority' not in docs.text
                for method in ('GET', 'POST'):
                    missing = await http.request(method, '/v1/task-authority', json={} if method == 'POST' else None)
                    assert (missing.status_code, missing.json()) == (404, {'detail': 'Not Found'})
                if listener is scoped:
                    for absent in ('/v1/update', '/v1/targets', '/v1/service/deliveries'):
                        missing = await http.get(absent)
                        assert (missing.status_code, missing.json()) == (404, {'detail': 'Not Found'})
                    missing = await http.post('/v1/send', json={'request_key': 'unmounted-c2c', 'mode': 'c2c',
                        'parts': [{'kind': 'text', 'text': 'not a dispatch'}]})
                    assert (missing.status_code, missing.json()) == (404, {'detail': 'Not Found'})
                assert (await http.get('/v1/events/capabilities')).json() == {'event_completion': 0}
                accepted = await http.post('/v1/subscriptions', json={'type': 'test.fact'})
                assert accepted.status_code == 201, accepted.text
                assert (await http.get('/v1/events/health')).status_code == 403
                rejected = await http.post('/v1/waitpoints', json={'kind': 'decision', 'subject': 'fixture'})
                assert rejected.status_code == 403, rejected.text
        full_token, _ = native(store, owner, 'U1')
        async with client(app, full_token) as http:
            data = (await http.get('/v1/help')).json()
            assert _SUBSCRIPTION_ROUTES | _OTHER_EVENT_ROUTES <= set(data['routes'])
            assert {'GET /v1/update', 'GET /v1/task-authority'} <= set(data['routes'])
            docs = (await http.get('/v1/docs')).text
            assert all(route in docs for route in _OTHER_EVENT_ROUTES)
            assert 'Reliable barriers: combinator' in docs
            assert (await http.get('/v1/events/capabilities')).json() == {'event_completion': 1}
            accepted = await http.post('/v1/waitpoints', json={'kind': 'decision', 'subject': 'fixture'})
            assert accepted.status_code == 200, accepted.text


@pytest.mark.asyncio
async def test_event_discovery_matches_admission_prompt_and_real_mcp_help(tmp_path):
    from pathlib import Path
    import sys

    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    from azimuthd.core.exposure.discovery import prompt_block
    from azimuthd.core.host.composition.workspace_surfaces import WorkspaceSurfaces

    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        cfg = {'plugins_enabled': False}
        app = create_app(store, Delivery(store, {}), service_config=cfg, run_delivery=False)
        session = Session('public', Target('slack', 'C1', '101.000001'), str(tmp_path), config={'access': 'public'})
        store.put_session(session)
        token, turn = native(store, session, 'U1')
        grant = grant_for(store, session, turn_id=turn)
        profile = profile_from_grant(grant)
        workspace = WorkspaceSurfaces(app, None, cfg)
        try:
            admission = await workspace.admission(session, token, turn_id=turn)
            block = prompt_block(profile, {**admission, 'task_token': token}, 'native-tools',
                                 routes=admission['surface_routes'])
            assert all(route in block.text for route in _SUBSCRIPTION_ROUTES)
            assert not any(route in block.text for route in _OTHER_EVENT_ROUTES)
            script = Path(__file__).resolve().parents[2] / 'bin' / 'cortex-task-mcp.py'
            params = StdioServerParameters(command=sys.executable, args=[
                '-I', str(script), '--database', store.path, '--session', session.session_id,
                '--api-url', admission['host_api']])
            async with stdio_client(params) as (read, write):
                async with ClientSession(read, write) as mcp:
                    await mcp.initialize()
                    help_result = await mcp.call_tool('help', {'topic': 'overview'})
                    assert not help_result.isError, help_result.content
                    routes = set(json.loads(help_result.content[0].text)['routes'])
                    assert _SUBSCRIPTION_ROUTES <= routes
                    assert not _OTHER_EVENT_ROUTES & routes
                    docs = await mcp.call_tool('request', {'method': 'GET', 'path': '/v1/docs'})
                    assert not docs.isError, docs.content
                    assert 'POST /v1/subscriptions' in docs.content[0].text
                    assert not any(route in docs.content[0].text for route in _OTHER_EVENT_ROUTES)
                    created = await mcp.call_tool('request', {
                        'method': 'POST', 'path': '/v1/subscriptions', 'body': {'type': 'test.fact'}})
                    assert not created.isError, created.content
                    rejected = await mcp.call_tool('request', {'method': 'GET', 'path': '/v1/events/health'})
                    assert rejected.isError and 'HTTP 403' in rejected.content[0].text
        finally:
            await workspace.close()


@pytest.mark.asyncio
async def test_event_discovery_keeps_a_signed_cross_field_route(tmp_path):
    workspace = str(tmp_path)
    cfg = {'plugins_enabled': False, 'slack_owner_user_id': 'U1'}
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        source = Session('source', Target('slack', 'C1', '101.000001'), workspace)
        target = Session('target', Target('slack', 'C2', '102.000001'), workspace)
        for session in (source, target):
            store.put_session(session)
        routes = tmp_path / 'routes.json'
        routes.write_text(json.dumps({'platforms': {'slack': {'channels': {
            channel: {'workspace': workspace, 'access': 'private'} for channel in ('C1', 'C2')
        }}}}))
        table = RouteTable(routes, store=store)
        app = create_app(store, Delivery(store, {}), route_table=table, service_config=cfg, run_delivery=False)
        token, turn = native(store, source, 'U1')
        async with client(app, token) as http:
            authority = (await http.get('/v1/task-authority')).json()
            narrowed = await http.post('/v1/task-authority', json={
                'expected_revision': authority['revision'], 'allowed_target_fields': ['slack:C2'],
            })
            assert narrowed.status_code == 200, narrowed.text
            grant = grant_for(store, source, turn_id=turn)
            assert grant.allows('wakeups', 'slack:C2') and not grant.allows('wakeups', 'slack:C1')
            advertised = set((await http.get('/v1/help')).json()['routes'])
            assert {'GET /v1/wakeups', 'GET /v1/sessions/related'} <= advertised
            assert 'GET /v1/wakeups/origin/brief' not in advertised
            assert 'POST /v1/subscriptions' not in advertised
            cross = await http.get('/v1/wakeups', params={'session_id': target.session_id})
            assert cross.status_code == 200 and cross.json()['session_id'] == target.session_id, cross.text
            local = await http.get('/v1/wakeups')
            assert local.status_code == 403, local.text


@pytest.mark.asyncio
@pytest.mark.parametrize(('access', 'actor'), [('public', 'U1'), ('private', 'U2')])
async def test_context_status_only_is_available_on_both_http_listeners(tmp_path, access, actor):
    workspace = str(tmp_path)
    cfg = {'plugins_enabled': False, 'slack_owner_user_id': 'U1'}
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        spec = {'workspace': workspace, 'access': access, 'authorized_senders': ['U2']}
        source = Session('source', Target('slack', 'C1', '101.000001'), workspace, config=spec)
        sibling = Session('sibling', Target('slack', 'C1', '102.000001'), workspace, config=spec)
        for session in (source, sibling):
            store.put_session(session)
        routes = tmp_path / 'routes.json'
        routes.write_text(json.dumps({'platforms': {'slack': {'channels': {'C1': spec}}}}))
        table = RouteTable(routes, store=store)
        app = create_app(store, Delivery(store, {}), route_table=table, service_config=cfg, run_delivery=False)
        token, turn = native(store, source, actor)
        grant = grant_for(store, source, turn_id=turn)
        assert grant.allows('context_status', 'slack:C1')
        assert not any(grant.allows(action, 'slack:C1') for action in (
            'context_ctl', 'context_history', 'context_preview', 'context_rebuild', 'lead_handoff', 'cross_session',
        ))
        scoped = app.state.build_scoped_app(profile_from_grant(grant), binding=source)
        for listener in (app, scoped):
            async with client(listener, token) as http:
                own = await http.get('/v1/context/status')
                assert own.status_code == 200, own.text
                assert set(own.json()) == {'input_tokens', 'peak_input_tokens', 'turns_since_reset',
                                           'active_watches_count', 'pending_rebuild', 'recommended_action'}
                others = [await http.get('/v1/context/status', params={'session_id': sid})
                          for sid in (sibling.session_id, 'not-present')]
                assert [(o.status_code, o.json()) for o in others] == [(404, {'detail': {'code': 'session_not_found'}})] * 2
                help_routes = (await http.get('/v1/help')).json()['routes']
                assert [r for r in help_routes if '/v1/context/' in r] == ['GET /v1/context/status']
                docs = (await http.get('/v1/docs')).text
                assert 'GET /v1/context/status (omit session_id for this session)' in docs
                assert 'POST /v1/context/rebuild' not in docs
                for method, path in (('GET', 'history'), ('GET', 'preview'), ('POST', 'rebuild')):
                    body = {'request_key': 'never-rebuild', 'mode': 'task_close'} if method == 'POST' else None
                    hidden = await http.request(method, f'/v1/context/{path}', json=body)
                    if grant.has_surface('context_ctl'):
                        expected = 404 if method == 'GET' else 403
                    else:
                        expected = 403 if listener is app else 404
                    assert hidden.status_code == expected, hidden.text
        assert 'context_rebuild_request' not in store.session(source.session_id).config


@pytest.mark.asyncio
@pytest.mark.parametrize('scoped', [False, True], ids=['main', 'scoped'])
async def test_native_public_qq_can_rebuild_only_its_own_context(tmp_path, monkeypatch, scoped):
    workspace = str(tmp_path)
    spec = {'workspace': workspace, 'access': 'public'}
    source = Session('qq:1234', Target('qq', '1234'), workspace, 'agy', 'native-old', spec)
    sibling = Session('qq:1234:child', Target('qq', '1234', 'child'), workspace, config=spec)
    other_platform = Session('slack:C1', Target('slack', 'C1'), workspace, config=spec)
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        for session in (source, sibling, other_platform):
            store.put_session(session)
        store.ingest(source.session_id, 'qq:1234:2001', (Part('text', text='check'),), actor='74010',
                     target=source.target, source_context={'source_message_id': '2001'})
        box = store.take_box(source.session_id)
        token = store.issue_lease(source.session_id, box.turn_id)
        grant = grant_for(store, source, turn_id=box.turn_id)
        assert grant.allows('context_rebuild', 'qq:1234')
        assert not grant.has_surface('context_ctl')
        assert not any(grant.allows(action, 'qq:1234') for action in (
            'context_ctl', 'context_history', 'context_preview', 'lead_handoff', 'cross_session',
        ))
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        listener = app.state.build_scoped_app(profile_from_grant(grant), binding=source) if scoped else app
        async with client(listener, token) as http:
            help_routes = (await http.get('/v1/help')).json()['routes']
            assert {r for r in help_routes if '/v1/context/' in r} == {
                'GET /v1/context/status', 'POST /v1/context/rebuild',
            }
            docs = (await http.get('/v1/docs')).text
            assert 'POST /v1/context/rebuild' in docs
            assert 'GET /v1/context/preview' not in docs and 'GET /v1/context/history' not in docs
            for sid in (sibling.session_id, other_platform.session_id, 'not-present'):
                rejected = await http.post('/v1/context/rebuild', json={'request_key': 'no', 'session_id': sid})
                assert (rejected.status_code, rejected.json()) == (404, {'detail': {'code': 'session_not_found'}})
            assert 'context_rebuild_request' not in store.session(source.session_id).config
            with monkeypatch.context() as exempt:
                exempt.setenv('CORTEX_CONTEXT_EXEMPT_WORKSPACES', workspace)
                blocked = await http.post('/v1/context/rebuild', json={'request_key': 'exempt'})
                assert (blocked.status_code, blocked.json()) == (
                    409, {'detail': {'code': 'context_control_unavailable'}},
                )
                assert 'context_rebuild_request' not in store.session(source.session_id).config
            rebuilt = await http.post('/v1/context/rebuild', json={'request_key': 'own', 'mode': 'epoch'})
            assert rebuilt.status_code == 200, rebuilt.text
            result = rebuilt.json()
            assert result['state'] == 'pending' and result['active_turn_preserved']
            assert result['session_id'] == source.session_id and 'native_session_id' not in result
        saved = store.session(source.session_id)
        assert saved.native_session_id == 'native-old'
        assert saved.config['context_rebuild_request']['request_key'] == 'own'
        assert saved.config['context_rebuild_request']['mode'] == 'epoch'
        for sid in (sibling.session_id, other_platform.session_id):
            assert 'context_rebuild_request' not in store.session(sid).config


@pytest.mark.asyncio
async def test_legacy_c2c_replay_is_an_acknowledgement_for_the_same_sender(tmp_path):
    workspace = str(tmp_path)
    config = {'plugins_enabled': False, 'slack_owner_user_id': 'U1',
              'authority_policy': {'aliases': {'slack:U2': 'owner'}}}
    channels = {ch: {'workspace': workspace, 'access': 'private'} for ch in ('C1', 'C2')}
    routes = tmp_path / 'routes.json'

    def save_routes():
        routes.write_text(json.dumps({'platforms': {'slack': {'channels': channels}}}))

    save_routes()
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        store.plugin_config = config
        RouteTable(routes, store=store)
        source = Session('sender', Target('slack', 'C1', '101.000001'), workspace)
        target = Target('slack', 'C2')
        store.put_session(source)
        store.put_session(Session('recipient', target, workspace))

        def admit(actor, key):
            store.ingest(source.session_id, key, (Part('text', text='check'),), actor=actor,
                         target=source.target)
            box = store.take_box(source.session_id)
            store.consumed(box.turn_id, [item.item_id for item in box.items])
            grant = grant_for(store, source, turn_id=box.turn_id)
            assert grant.allows('c2c_send', 'slack:C2')
            return store.issue_lease(source.session_id, box.turn_id), box.turn_id

        _, first_turn = admit('U1', 'native-first')
        outbox = Egress(store)
        parts = (Part('text', text='already accepted'),)
        did = outbox.send(source.session_id, 'legacy-replay', target, parts, mode='c2c',
                          request={'source_turn_id': first_turn})
        store.db.execute('UPDATE deliveries SET request=? WHERE delivery_id=?',
                         (json.dumps([asdict(part) for part in parts]), did))
        saved = store.delivery(did)
        outbox.finish(first_turn, TurnResult(disposition='no_reply'))
        same_token, next_turn = admit('U1', 'native-continuation')
        transport = CapturedSlack()
        delivery = Delivery(store, {'slack': transport})
        app = create_app(store, delivery, service_config=config, run_delivery=False)
        payload = {'request_key': 'legacy-replay', 'mode': 'c2c', 'target': asdict(target),
                   'parts': [{'kind': 'text', 'text': 'already accepted'}]}
        changed = {**payload, 'parts': [{'kind': 'text', 'text': 'different request'}]}
        async with client(app, same_token) as http:
            accepted = await http.post('/v1/send', json=payload)
            assert accepted.status_code == 202, accepted.text
            assert accepted.json() == {'delivery_id': did, 'state': saved['state'],
                                       'status_url': f'/v1/status/{did}', 'c2c_provenance': None}
            conflict = await http.post('/v1/send', json=changed)
            assert conflict.status_code == 409, conflict.text
            channels['C2']['access'] = 'public'
            save_routes()
            hidden = await http.post('/v1/send', json=payload)
            assert hidden.status_code in (403, 404), hidden.text
            assert 'delivery_id' not in hidden.json()
        channels['C2']['access'] = 'private'
        save_routes()
        outbox.finish(next_turn, TurnResult(disposition='no_reply'))
        other_token, _ = admit('U2', 'native-other')
        async with client(app, other_token) as http:
            for submitted in (payload, changed):
                hidden = await http.post('/v1/send', json=submitted)
                assert (hidden.status_code, hidden.json()) == (404, {'detail': {'code': 'delivery_not_found'}})
            hidden = await http.get(f'/v1/status/{did}')
            assert (hidden.status_code, hidden.json()) == (404, {'detail': {'code': 'delivery_not_found'}})
        assert not delivery.wake.is_set() and transport.sent == []
        assert store.delivery(did) == saved
        assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 1
        assert store.db.execute('SELECT count(*) FROM sessions').fetchone()[0] == 2


@pytest.mark.asyncio
async def test_router_worker_can_only_return_internally_to_the_bound_thread(slack_task_host, wire, tmp_path):
    shared = tmp_path / 'shared'
    private = tmp_path / 'private'
    shared.mkdir()
    private.mkdir()
    url, audience = wire
    audience['slack_parents'] = [
        {'channel': 'C1', 'ts': '31.000001', 'text': 'Work here; report back without sharing the source.'},
        {'channel': 'C1', 'ts': '32.000001', 'text': 'Unrelated thread'},
    ]
    channels = {
        'C1': {'workspace': str(shared), 'access': 'semi_public', 'sandbox': 'workspace-write',
               'exposure': {'allowed_c2c_fields': ['slack:CWORK']}},
        'CWORK': {'workspace': str(private), 'access': 'private'},
    }
    async with slack_task_host(url, channels=channels) as host:
        ledger = host.store
        router, sibling = [await host.receive(parent['channel'], parent['ts'], parent['text'])
                           for parent in audience['slack_parents']]
        router_box = ledger.take_box(router.session_id)
        ledger.consumed(router_box.turn_id, [item.item_id for item in router_box.items])
        async with host.client(router, router_box.turn_id) as api:
            opened = await api.post('/v1/send', json={
                'mode': 'c2c', 'destination': 'new_thread', 'request_key': 'open',
                'target': {'platform': 'slack', 'channel': 'CWORK'},
                'parts': [{'kind': 'text', 'text': 'Check the local file'}],
            })
            assert opened.status_code == 202, opened.text
        while await host.delivery.once():
            pass
        child = ledger.delivery(opened.json()['delivery_id'])
        assert child['state'] == 'delivered' and child['target_item'], child['error']
        worker = ledger.session(json.loads(child['request'])['target_session'])
        job = ledger.take_box(worker.session_id)
        ledger.consumed(job.turn_id, [item.item_id for item in job.items])
        token = ledger.issue_lease(worker.session_id, job.turn_id)
        grant = grant_for(ledger, worker, turn_id=job.turn_id)
        app = create_app(ledger, host.delivery, session_bindings=host.bindings, run_delivery=False)
        scoped = app.state.build_scoped_app(profile_from_grant(grant), binding=worker)
        before = {row[0] for row in ledger.db.execute('SELECT delivery_id FROM deliveries')}

        def message(key, mode, target):
            return {'request_key': key, 'mode': mode, 'target': asdict(target),
                    'parts': [{'kind': 'text', 'text': 'Internal finding'}]}

        for listener in (app, scoped):
            async with client(listener, token) as api:
                for invalid in (message('bypass', 'display', router.target),
                                message('sibling', 'c2c', sibling.target)):
                    denied = await api.post('/v1/send', json=invalid)
                    assert denied.status_code == 403, denied.text
                for sid in (router.session_id, sibling.session_id):
                    hidden = await api.get('/v1/history', params={'session_id': sid})
                    assert hidden.status_code == 404, hidden.text
        assert {row[0] for row in ledger.db.execute('SELECT delivery_id FROM deliveries')} == before

        async with client(scoped, token) as api:
            local = await api.post('/v1/send', json=message('local', 'display', worker.target))
            assert local.status_code == 202, local.text
            back = await api.post('/v1/send', json=message('return', 'c2c', router.target))
            assert back.status_code == 202, back.text
        while await host.delivery.once():
            pass
        returned = ledger.delivery(back.json()['delivery_id'])
        assert returned['state'] == 'delivered' and returned['target_item'], returned['error']
        item = ledger.db.execute('SELECT session_id,parts FROM inbox WHERE item_id=?',
                                 (returned['target_item'],)).fetchone()
        assert item['session_id'] == router.session_id and 'Internal finding' in item['parts']
        async with client(app, token) as api:
            replay = await api.post('/v1/send', json=message('return', 'c2c', router.target))
            assert replay.status_code == 202 and replay.json()['delivery_id'] == returned['delivery_id'], replay.text
        assert not await host.delivery.once()
        assert not [post for post in audience['slack'] if post['channel'] == 'C1']
        assert any(post['text'] == 'Internal finding' and post['thread_ts'] == worker.target.thread
                   for post in audience['slack'])


@pytest.mark.asyncio
@pytest.mark.parametrize('scoped', [False, True])
@pytest.mark.parametrize('at_commit', [False, True])
@pytest.mark.parametrize('same_workspace', [False, True])
async def test_removed_binding_refuses_new_http_mail_before_outbox_commit(
        slack_task_host, wire, tmp_path, monkeypatch, scoped, at_commit, same_workspace):
    from azimuthd.core.edge.http import api as task_http

    worker_root = tmp_path / 'worker'
    worker_root.mkdir()
    url, captured = wire
    captured['slack_parents'] = [
        {'channel': 'C1', 'ts': '31.000001', 'text': 'First request'},
        {'channel': 'C1', 'ts': '33.000001', 'text': 'New request'},
    ]
    channels = {'C1': {'workspace': str(tmp_path), 'access': 'private'},
                'CWORK': {'workspace': str(tmp_path if same_workspace else worker_root), 'access': 'private'}}
    policy = {'field_aliases': {'slack:CWORK': 'field:work'},
              'fields': {'field:work': {'access': 'private'}}}
    async with slack_task_host(url, channels=channels, policy=policy) as host:
        store = host.store
        table = store.event_route_table
        source = await host.receive('C1', '31.000001', 'First request')
        turn = store.take_box(source.session_id)
        store.consumed(turn.turn_id, [item.item_id for item in turn.items])
        async with host.client(source, turn.turn_id) as http:
            opened = await http.post('/v1/send', json={
                'mode': 'c2c', 'destination': 'new_thread', 'request_key': 'open-worker',
                'target': {'platform': 'slack', 'channel': 'CWORK'},
                'parts': [{'kind': 'text', 'text': 'Accepted task'}],
            })
            assert opened.status_code == 202, opened.text
        while await host.delivery.once():
            pass
        accepted = store.delivery(opened.json()['delivery_id'])
        assert accepted['state'] == 'delivered' and accepted['target_item'], accepted['error']
        worker = store.session(json.loads(accepted['request'])['target_session'])
        job = store.take_box(worker.session_id)
        store.consumed(job.turn_id, [item.item_id for item in job.items])
        assert grant_for(store, worker, turn_id=job.turn_id).allows('host_ops')

        def remove_route():
            document = json.loads(table.path.read_text())
            del document['platforms']['slack']['channels']['CWORK']
            table.path.write_text(json.dumps(document))
            table.reload(force=True)
            assert not table.last_error
            assert table.declared_route('slack', 'CWORK') is None
            assert table.defaults['slack']['workspace'] == str(tmp_path)

        original_writer = task_http._ledger_writer

        def writer_after_removal(*args):
            write = original_writer(*args)

            async def commit(callback):
                remove_route()
                return await write(callback)

            return commit

        if at_commit:
            monkeypatch.setattr(task_http, '_ledger_writer', writer_after_removal)
        app = create_app(store, host.delivery, session_bindings=host.bindings, run_delivery=False)
        signed = grant_for(store, source, turn_id=turn.turn_id)
        listener = app.state.build_scoped_app(profile_from_grant(signed), binding=source) if scoped else app
        token = store.issue_lease(source.session_id, turn.turn_id)
        if not at_commit:
            remove_route()
        body = {'mode': 'c2c', 'request_key': 'fresh-live', 'target': asdict(worker.target),
                'parts': [{'kind': 'text', 'text': 'New work after revocation'}]}
        deliveries = list(store.db.execute('SELECT * FROM deliveries'))
        inbox = list(store.db.execute('SELECT * FROM inbox'))
        posts = list(captured['slack'])
        async with client(listener, token) as http:
            preview = await http.post('/v1/send', json={**body, 'preflight': True})
            assert preview.status_code == (202 if at_commit else 403), preview.text
            denied = await http.post('/v1/send', json=body)
            assert denied.status_code == 403, denied.text
            assert denied.json()['detail']['code'] == 'c2c_target_unavailable'
        assert list(store.db.execute('SELECT * FROM deliveries')) == deliveries
        assert list(store.db.execute('SELECT * FROM inbox')) == inbox
        assert captured['slack'] == posts
        assert not await host.delivery.once()

        fresh = await host.receive('C1', '33.000001', 'New request')
        fresh_turn = store.take_box(fresh.session_id)
        store.consumed(fresh_turn.turn_id, [item.item_id for item in fresh_turn.items])
        async with host.client(fresh, fresh_turn.turn_id) as http:
            denied = await http.post('/v1/send', json={**body, 'request_key': 'fresh-new'})
            assert denied.status_code == 403, denied.text
        assert list(store.db.execute('SELECT * FROM deliveries')) == deliveries
        assert store.delivery(accepted['delivery_id'])['target_item'] == accepted['target_item']
        assert captured['slack'] == posts
