"""QQ authority acceptance over an isolated Core database and captured gateway."""
from contextvars import ContextVar
import json
from types import SimpleNamespace

import httpx
import pytest

from azimuthd.core.authority.grant import Audience, PromptProfile, TurnGrant
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.storage import task_authority, turn_grants
from azimuthd.surfaces.qq.gateway.protocol import internal_api
from azimuthd.surfaces.qq.product import native_forward
from azimuthd.surfaces.qq.product.capabilities import Capabilities
from azimuthd.surfaces.qq.product.native_host import NativeHost
from azimuthd.surfaces.qq.product.operations import forward


@pytest.fixture
def host(tmp_path):
    host = NativeHost({'db_path': str(tmp_path / 'core.db'), 'state_dir': str(tmp_path)}, 'private')
    yield host
    host.unscoped_business_reader.close()
    host.core.close()


def admit(host, workspace, *, mid, actor, cross=False):
    core = host.core
    if cross:
        core.plugin_config = {
            'authority_policy': {
                'aliases': {f'qq:{actor}': 'owner'},
                'fields': {'qq:100': {'access': 'semi_public'}, 'qq:200': {'access': 'private'}},
            }
        }
    target = Target('qq', '100')
    sid = 'qq:100'
    core.put_session(Session(sid, target, str(workspace), config={'access': 'semi_public'}))
    item = core.ingest(sid, f'qq:100:{mid}', (Part('text', text='hello'),),
                       kind='user', target=target, actor=actor,
                       source_context={'message_namespace': native_forward.NAMESPACE,
                                       'source_message_id': mid})
    box = core.take_box(sid)
    core.consumed(box.turn_id, [item])
    token = core.issue_lease(sid, box.turn_id)
    return item, token, box.turn_id


@pytest.mark.asyncio
async def test_shared_group_history_and_quote_use_lease_not_body(host, tmp_path, monkeypatch):
    seen = []

    async def history(*_args, group_id, **_kwargs):
        seen.append(('history', group_id))
        return [{'text': 'private capture'}]

    class Archive:
        def __init__(self, group):
            self.group = str(group)
            seen.append(('archive', self.group))

        async def search(self, req):
            return {'status': 'ok', 'messages': [{'preview': 'verified quote source'}]}

        async def lookup(self, mid):
            if mid == '-8':
                return {'message_id': mid, 'seq': '12', 'timestamp': 100, 'sender_id': '41'}

    async def lookup_native(_transport, _target, action, fields, **_kwargs):
        seen.append((action, fields['message_id']))
        return {'message_id': -8, 'message_seq': 12, 'group_id': 200, 'user_id': 41,
                'time': 100, 'message_type': 'group',
                'message': [{'type': 'text', 'data': {'text': 'original'}}]}

    monkeypatch.setattr(internal_api, 'load_history', history)
    monkeypatch.setattr(native_forward, 'Archive', Archive)
    monkeypatch.setattr(native_forward, 'call', lookup_native)
    # Disable an old test dependency on any specific names/actors/env variables.
    monkeypatch.setenv('CORTEX_QQ_FORWARD_ACTORS', '999')
    monkeypatch.setenv('CORTEX_QQ_FORWARD_SOURCES', '{"100":["200"]}')

    cap = Capabilities.__new__(Capabilities)
    cap.host, cap.paths = host, {'history.query': '/internal/mcp/history',
        'history_media.download': '/internal/mcp/history-media/download',
        'history_voice.transcribe': '/internal/mcp/history-voice/transcribe'}
    cap._request = ContextVar('q_fixture', default=None)
    async def media(_task, *, source_group_id, **_kwargs):
        seen.append(('media', source_group_id))
        return {'status': 'ok', 'path': 'captured.png', 'bytes': 17, 'filename': 'capture.png'}

    async def voice(_task, group, _message, _index):
        seen.append(('voice', group))
        return {'status': 'ok', 'text': 'captured voice'}

    cap.app = internal_api.create_internal_app(
        SimpleNamespace(event=lambda *_args, **_kwargs: None), None, bot_qq_id='77',
        attachments=SimpleNamespace(download_history=media), transcribe_history_voice=voice,
        authorized_task=cap.authorized_task)

    business = {}
    runtime = SimpleNamespace(route={'archive_source': 'fixture'}, capabilities=cap, gateway=object(),
                              config=SimpleNamespace(bindings={'100': SimpleNamespace()},
                                                     napcat_base_url='http://fixture', bot_qq_id='77'))
    host.runtimes['100'] = runtime
    host.domains['fixture'] = SimpleNamespace(store=SimpleNamespace(get_task=business.get))
    transport = httpx.ASGITransport(app=host.app)
    async with httpx.AsyncClient(transport=transport, base_url='http://qq') as client:
        async def request(op, payload, token=None):
            return await client.post('/internal/operations',
                headers={'X-Azimuth-Task': token} if token else {},
                # Untrusted legacy session and turn selectors cannot change the binding.
                json={'session_id': 'qq:200', 'turn_id': 'foreign', 'operation': op, 'payload': payload})
        async def user(mid, actor, cross):
            item, token, turn = admit(host, tmp_path, mid=mid, actor=actor, cross=cross)
            business[item] = {'task_id': item, 'group_id': '100', 'agent': 'codex', 'sender_id': actor}
            return token, turn

        token, tid = await user('11', '999', False)
        assert (await request('history.query', {'group_id': '200'})).status_code == 401
        assert (await request('history.query', {'group_id': '200'}, 'not-a-lease')).status_code == 403
        assert (await request('history.query', {'group_id': '200'}, token)).status_code == 403
        for op in ('history_media.download', 'history_voice.transcribe'):
            assert (await request(op, {'group_id': '200', 'message_id': '8'}, token)).status_code == 403
        assert (await request('forward.search', {'source_group_id': 200}, token)).status_code == 403
        assert not seen
        own = await request('history.query', {'group_id': '100'}, token)
        assert own.status_code == 200 and seen == [('history', '100')]
        host.core.db.execute("UPDATE turns SET state='completed' WHERE turn_id=?", (tid,))
        higher, _ = await user('12', '888', True)
        assert (await request('history.query', {'group_id': '100'}, token)).status_code == 403
        async def common_path(op, payload):
            return await forward(SimpleNamespace(root_config={}, qq=SimpleNamespace(client=client)),
                                 host.core.lease(higher), host.core.session('qq:100'), op, payload)
        assert (await common_path('history.query', {'group_id': '200'}))['messages'][0]['text'] == 'private capture'
        assert (await common_path('forward.search', {'source_group_id': 200}))['messages'][0]['preview'] == 'verified quote source'
        assert (await common_path('history_voice.transcribe', {'group_id': '200', 'message_id': '8'}))['text'] == 'captured voice'
        assert seen == [('history', '100'), ('history', '200'), ('archive', '200'), ('voice', '200')]
        quote = await common_path('forward.quote', {'source_group_id': '200', 'message_ids': ['-8'],
                                                  'request_key': 'fixture-quote'})
        assert quote['selected_message_ids'] == ['-8'] and quote['status'] == 'pending'
        outbox = host.core.delivery(quote['delivery_id'])
        assert outbox['target']['channel'] == '100'
        assert seen[-2:] == [('archive', '200'), ('get_msg', -8)]


@pytest.mark.asyncio
async def test_no_bare_loopback_on_native_aliases(host):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=host.app), base_url='http://qq') as client:
        for method, path in (
            ('POST', '/internal/routes/reload'),
            ('POST', '/internal/tasks'),
            ('POST', '/groups/100/internal/tasks'),
            ('POST', '/internal/mcp/final'),
            ('GET', '/internal/observation/100/parameters'),
            ('POST', '/internal/scheduler/tick'),
        ):
            response = await client.request(method, path, json={})
            assert response.status_code in (401, 403), (path, response.text)


@pytest.mark.asyncio
async def test_shared_group_preview_uses_grant_scope(host, tmp_path, monkeypatch):
    from fastapi import FastAPI
    from azimuthd.core.authority.task_authority import grant_for, set_plan
    from azimuthd.core.policy.routes.routes import RouteTable
    from azimuthd.surfaces.qq.product import task_controls

    route_file = tmp_path / 'routes.json'
    route = {'access': 'semi_public', 'session_mode': 'persistent', 'qq_thread_mode': 'routed'}
    bound = {'100': route, '200': {'access': 'private'}, '400': {'access': 'private', 'enabled': False}}
    raw = {'schema_version': 3, 'platforms': {'qq': {'groups': bound}},
           'authority_policy': {'aliases': {'qq:56': 'owner'}}}
    route_file.write_text(json.dumps(raw))
    core = host.core
    table = core.event_route_table = RouteTable(route_file, store=core, root={'state_dir': str(tmp_path)})
    assert table.qq_group('100'), table.last_error
    session = Session('qq:100', Target('qq', '100'), table.qq_group('100')['workspace'], config=route)
    core.put_session(session)

    def native(mid, actor):
        core.ingest(session.session_id, f'qq:100:{mid}', (Part('text', text='preview'),),
                    actor=actor, target=session.target, source_context={'source_message_id': mid})
        box = core.take_box(session.session_id)
        return core.issue_lease(session.session_id, box.turn_id), box.turn_id

    from azimuthd.surfaces.qq.product import adapter
    monkeypatch.setattr(adapter, 'discover_routes',
                        lambda _config: {'300': {'group_name': 'fixture'}, '400': {'group_name': 'disabled'}})
    previewed = []
    def preview(_raw, _root, group, **_args):
        previewed.append(group)
        return {'platforms': {'qq': {'groups': {group: {'access': 'private'}}}}}, {
            'name': 'fixture', 'access': 'private', 'group_id': group, 'mode': 'direct'
        }, None
    monkeypatch.setattr(task_controls, 'candidate', preview)
    app = FastAPI()
    task_controls.mount(app, host.core, table, host.core.lease, None)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        async def run(token, group, action='set-mode'):
            return await client.post('/v1/qq/groups/preview',
                headers={'X-Azimuth-Task': token},
                json={'action': action, 'group_id': group, 'mode': 'direct'})
        token, turn = native('20', '55')
        assert (await run(token, '200')).status_code == 403
        assert not previewed
        core.fail_turn(turn, {'code': 'fixture_done'})
        token, turn = native('21', '56')
        task = task_authority.turn(core.db, session.session_id, turn)
        set_plan(core, core.lease(token), task.revision, {'allowed_target_fields': ['qq:100', 'qq:200']})
        restricted = grant_for(core, session, turn_id=turn)
        assert restricted.manages('qq:200') and not restricted.allows('qq.groups.create')
        assert (await run(token, '300')).status_code == 403
        result = await run(token, '200')
        assert result.status_code == 200, result.text
        assert result.json()['group_id'] == '200' and previewed == ['200']
        assert (await run(token, '300', 'add-group')).status_code == 403
        core.fail_turn(turn, {'code': 'fixture_done'})
        wide, _ = native('22', '56')
        assert (await run(wide, '400', 'add-group')).status_code == 403
        created = await run(wide, '300', 'add-group')
        assert created.status_code == 200, created.text
        assert created.json()['approval_required'] and previewed == ['200', '300']
        # The issuing speaker is no longer a manager. The live check must
        # veto further previews even though the original lease is still valid.
        raw['authority_policy']['aliases'].clear()
        route_file.write_text(json.dumps(raw))
        table.reload(force=True)
        assert (await run(wide, '200')).status_code == 403
        assert previewed == ['200', '300']


@pytest.mark.parametrize('access', ['private', 'semi_public'])
@pytest.mark.parametrize('account', ['legacy', 'managed'])
def test_agy_uses_restricted_historical_attempt_home(host, tmp_path, access, account):
    from dataclasses import replace
    from contextlib import closing
    from hashlib import sha256
    import sqlite3

    from azimuthd.core.edge.ports.harness_registry import apply_native_binding
    from azimuthd.surfaces.qq.product.router import _inspect_session_tool_activity
    from azimuthd.tools.process.agy_account_paths import public_account_home

    _, _, tid = admit(host, tmp_path, mid='40', actor='41')
    session = host.core.session('qq:100')
    native = 'native-41'
    base = tmp_path / 'route-agy'
    config = {'access': access, 'agy_home': str(base), 'state_dir': str(tmp_path)}
    if account == 'managed':
        apply_native_binding('agy', config, {'credential_account': 'alternate'})
        scope = sha256(b'qq:100').hexdigest()[:24]
        account_home = tmp_path / 'credential-homes' / scope / 'alternate'
    else:
        config['agy_account_id'] = 'alternate'
        account_home = public_account_home(base, 'alternate')
    session = replace(session, native_session_id=native, harness='agy', config=config)
    name = '.gemini/antigravity-cli/conversations/' + native + '.db'
    expected = account_home / name
    for path in (expected, base / name):
        path.parent.mkdir(parents=True)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER)')
            db.executemany('INSERT INTO steps VALUES (?, ?, ?)', [(1, 14, 3), (2, 132, 0)])
    assert _inspect_session_tool_activity(host.core, session, is_running=True) == (False, False)
    host.core.db.execute('UPDATE turns SET native_session_id=? WHERE turn_id=?', (native, tid))
    assert _inspect_session_tool_activity(host.core, session, is_running=True) == (True, True)
    expected.unlink()
    assert _inspect_session_tool_activity(host.core, session, is_running=True) == (False, False)


def test_qq_current_route_overrides_bound_public_readonly_views(tmp_path):
    from contextlib import closing
    from dataclasses import replace
    import json

    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.surfaces.qq.product.bindings import build_session
    from azimuthd.surfaces.qq.product.configuration import parse_route

    root = {'state_dir': str(tmp_path / 'runtime'),
            'providers': {'qq': {'bot_user_id': '90', 'owner_user_id': '91'}}}
    shared = tmp_path / 'shared'
    topic = shared / 'public-ro/topics'
    local = shared / 'impressions/for-local'
    for path in (topic, local, shared / 'impressions/for-neighbor', shared / 'private-ledgers'):
        path.mkdir(parents=True)
    workspace = tmp_path / 'local'
    workspace.mkdir()
    root['qq_resource_bindings'] = {'100': {'root': str(shared), 'assets': ['topics']}}
    declaration = {'access': 'public', 'workspace': str(workspace), 'agent': 'codex',
                   'cross_group_impressions_dir': str(local), 'shared_readonly_assets': ['topics']}
    routes = tmp_path / 'routes.json'
    doc = {'schema_version': 3, 'model_roles': {'default': 'codex/default'},
           'platforms': {'qq': {'groups': {'100': declaration}}}}
    routes.write_text(json.dumps(doc))
    with closing(Store(tmp_path / 'core.db')) as core, closing(Store(':memory:')) as standalone:
        table = RouteTable(routes, store=core, root=root)
        route = table.qq_group('100')
        session = build_session(core, route, parse_route(route, root), root, persist=False)
        assert set(admit_native(core, session, '41').fs.ro_roots) == {str(local), str(topic)}
        assert set(admit_native(standalone, session, '41').fs.ro_roots) == {str(local), str(topic)}
        foreign = replace(session, target=Target('qq', '101'))
        assert not admit_native(standalone, foreign, '41').fs.ro_roots
        declaration['shared_readonly_assets'] = []
        declaration.pop('cross_group_impressions_dir')
        routes.write_text(json.dumps(doc))
        table.reload(force=True)
        assert not admit_native(core, session, '41').fs.ro_roots
        doc['platforms']['qq']['groups'].pop('100')
        routes.write_text(json.dumps(doc))
        table.reload(force=True)
        assert table.qq_group('100') is None and not admit_native(core, session, '41').fs.ro_roots


@pytest.mark.asyncio
async def test_native_schedule_draft_keeps_explicit_dsh_provider(config, tmp_path):
    import json
    import sqlite3
    from contextlib import closing
    from pathlib import Path

    from legacy_sources import SCHEMA
    from route_test_support import route_config

    route, _, root = route_config(config, tmp_path, public=False, agent='agy')
    group = route['group_id']
    route.update(access='semi_public', session_mode='persistent')
    route['configuration']['bindings'][group].update(access='semi_public', schedules_enabled=True)
    archive = Path(route['archive_source'])
    archive.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(archive)) as db:
        db.executescript(SCHEMA)
    routes = tmp_path / 'routes.json'
    root.update(routes_file=str(routes), qq_owner_user_id='74022')
    routes.write_text(json.dumps({'schema_version': 2, 'qq': {'groups': {group: route}}}))
    host = NativeHost(root, 'private')
    try:
        await host.configure()
        runtime = host.runtimes[group]
        original = host.core.session(f'qq:{group}')
        assert original.harness == 'agy'
        item = await runtime.ingress.receive({'group_id': group, 'sender_id': '74022',
                                              'message_id': '101', 'text': '草拟一个独立计划'})
        sid = host.core.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone()[0]
        box = host.core.take_box(sid)
        host.core.consumed(box.turn_id, [item])
        headers = {'X-Azimuth-Task': host.core.issue_lease(sid, box.turn_id)}
        payload = {'title': '晨报', 'taskbook': '播报天气', 'schedule_kind': 'daily',
                   'local_time': '07:30', 'harness': 'dsh', 'model': 'deepseek-flash',
                   'provider': 'volcengine-ark'}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=host.app),
                                     base_url='http://fixture') as client:
            allowed = await client.post('/internal/operations', headers=headers,
                json={'operation': 'schedules.draft', 'payload': payload})
            assert allowed.status_code == 200, allowed.text
            plan = allowed.json()['schedule']
            assert plan['model_choice'] == {'backend': 'dsh', 'model': 'deepseek-flash',
                                            'provider': 'volcengine-ark', 'catalog_static_fallback': True}
            store = host.domains[str(archive)].store
            before = store.get_schedule(plan['plan_id'])
            denied = await client.post('/internal/operations', headers=headers,
                json={'operation': 'schedules.draft', 'payload': {**payload, 'plan_id': plan['plan_id'],
                      'provider': 'unconfigured-test-provider', 'taskbook': '不应覆盖'}})
            assert denied.status_code == 422, denied.text
            assert denied.json()['detail'] == 'unsupported DSH provider: unconfigured-test-provider'
            assert store.get_schedule(plan['plan_id']) == before and before['body'] == '播报天气'
            assert host.core.session(f'qq:{group}').harness == original.harness
    finally:
        await host.stop()


@pytest.mark.asyncio
async def test_revoked_calibration_draft_reply_is_not_ordinary_chat(host, tmp_path, monkeypatch):
    from azimuthd.core.capabilities.plugins import plugin_registry
    from azimuthd.core.runtime.sessions.store_queries import calibration_draft, put_calibration_draft
    from azimuthd.plugins.calibration.im_flow import has_draft
    from azimuthd.surfaces.qq.product.commands import receive

    session = Session('qq:100', Target('qq', '100'), str(tmp_path), config={'access': 'public', 'allow_member_calibration': False})
    host.core.put_session(session)
    entry = '{"audience":"public","dialogue":{"draft":null}}'
    put_calibration_draft(host.core, 'qq:100', '', '55', entry, 'qq:100:230', 'draft prompt')
    call = plugin_registry.call
    def hooks(route, name, *args, **kwargs):
        if name == 'calibration_has_draft':
            return has_draft(*args)
        return call(route, name, *args, **kwargs)
    monkeypatch.setattr(plugin_registry, 'call', hooks)
    ingress = SimpleNamespace(store=host.core, route={'group_id': '100'},
                              session=lambda _source, **_kwargs: session)
    answer = {'message_id': '231', 'sender_id': '55', 'text': 'A'}
    item = await receive(ingress, answer)
    assert item and await receive(ingress, answer) == item
    row = host.core.db.execute('SELECT kind, control FROM inbox WHERE item_id=?', (item,)).fetchone()
    assert row['kind'] == 'control' and '当前身份未获此群校准权限' in row['control']
    assert json.loads(calibration_draft(host.core, 'qq:100', '', '55')['state'])['dialogue'] is None
    assert not has_draft(host.core, Target('qq', '100'), '55')
    assert await receive(ingress, {'message_id': '232', 'sender_id': '56', 'text': 'A'}) is None
    assert await receive(ingress, {'message_id': '233', 'sender_id': '55', 'text': '继续普通群聊'}) is None


@pytest.mark.asyncio
async def test_compiled_qq_create_commits_only_after_native_confirmation(tmp_path, monkeypatch):
    import json
    from fastapi import FastAPI
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.surfaces.qq.product import adapter, group_routes, task_controls

    path = tmp_path / 'routes.json'
    root = {'state_dir': str(tmp_path), 'providers': {'qq': {
        'owner_user_id': '55', 'bot_user_id': '99', 'base_url': 'http://fixture'}}}
    path.write_text(json.dumps({
        'schema_version': 3, 'model_roles': {'default': 'codex/default'},
        'platforms': {'qq': {'groups': {'100': {
            'access': 'semi_public', 'session_mode': 'persistent', 'qq_thread_mode': 'routed'
        }}}},
    }))
    core = Store(tmp_path / 'isolated.sqlite3')
    table = RouteTable(path, store=core, root=root)
    core.event_route_table = table
    checks = []
    monkeypatch.setattr(adapter, 'discover_routes', lambda _config: {'200': {'group_name': 'fixture'}})

    async def check(_root, route):
        checks.append(route['group_id'])
        return 'mounted'

    monkeypatch.setattr(group_routes, 'check_runtime', check)
    app = FastAPI()
    task_controls.mount(app, core, table, core.lease, None)
    target = Target('qq', '100')
    core.put_session(Session('qq:100', target, table.qq_group('100')['workspace'], config={'access': 'semi_public'}))

    def turn(text, mid):
        item = core.ingest('qq:100', f'qq:100:{mid}', (Part('text', text=text),),
            target=target, actor='55', source_context={'source_message_id': mid})
        box = core.take_box('qq:100')
        core.consumed(box.turn_id, [item])
        token = core.issue_lease('qq:100', box.turn_id)
        return box.turn_id, {'X-Azimuth-Task': token}

    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            tid, headers = turn('请接入 fixture', '301')
            signed = grant_for(core, core.session('qq:100'), turn_id=tid)
            assert signed.allows('qq.groups.create')
            preview = await client.post('/v1/qq/groups/preview', headers=headers,
                json={'action': 'add-group', 'group_name': 'fixture', 'mode': 'direct'})
            assert preview.status_code == 200, preview.text
            payload = {'preview_id': preview.json()['preview_id']}
            assert (await client.post('/v1/qq/groups/apply', headers=headers, json=payload)).status_code == 409
            assert table.qq_group('200') is None and not checks
            core.db.execute("UPDATE turns SET state='completed' WHERE turn_id=?", (tid,))
            core.db.execute("UPDATE inbox SET state='completed' WHERE turn_id=?", (tid,))
            _, confirmed = turn(preview.json()['confirmation_short'], '302')
            applied = await client.post('/v1/qq/groups/apply', headers=confirmed, json=payload)
            assert applied.status_code == 200, applied.text
            assert table.qq_group('200')['name'] == 'fixture' and checks == ['200']
    finally:
        core.close()


@pytest.mark.asyncio
async def test_trusted_private_producer_binds_without_human_authority(config, tmp_path):
    import json
    from azimuthd.core.authority.task_authority import grant_for
    from route_test_support import route_config

    route, _, root = route_config(config, tmp_path, public=False, agent='codex')
    gid = route['group_id']
    path = tmp_path / 'routes.json'
    path.write_text(json.dumps({'schema_version': 2, 'qq': {'groups': {gid: route}}}))
    root.update(routes_file=str(path), qq_owner_user_id='74022')
    host = NativeHost(root, 'private')
    try:
        await host.configure()
        ingress = host.runtimes[gid].ingress
        payload = {'group_id': gid, 'source': 'fixture', 'source_event_id': 'one',
                   'message': 'captured automation input'}
        response = await ingress.submit(payload, local_automation=True)
        retry = await ingress.submit(payload, local_automation=True)
        assert retry == response
        sid = host.core.db.execute('SELECT session_id FROM inbox WHERE item_id=?',
                                   (response['task_id'],)).fetchone()[0]
        box = host.core.take_box(sid)
        grant = grant_for(host.core, host.core.session(sid), turn_id=box.turn_id)
        assert grant.prompt_profile.actor == 'local:automation' and grant.allows('qq.pr')
        assert not grant.prompt_profile.human_authority and not grant.allows('control.login')
    finally:
        await host.stop()
