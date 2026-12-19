from dataclasses import replace
from types import SimpleNamespace

import pytest

from azimuthd.core.authority.grant import session_grant
from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.surfaces.qq.product.business_store import BusinessStore
from azimuthd.surfaces.qq.product.configs.qq import GroupBinding
from azimuthd.surfaces.qq.product.context import _qq_dynamic_pieces
from azimuthd.surfaces.qq.product.native_host import NativeHost
from azimuthd.surfaces.qq.gateway.protocol import personal_preferences as pref, preference_dreaming as dreaming, profile_store


def enable_profiles(ws):
    root = profile_store.root(ws)
    root.mkdir(parents=True)
    (root / '.format.json').write_text('{"format":"group-profiles-v1"}')


@pytest.fixture
def qq_host(tmp_path, tmp_path_factory, request):
    # Keep the ledger outside the workspace so denied writes must leave it empty.
    state = tmp_path_factory.mktemp('qq-state')

    def create(access='public', profiles=True):
        binding = GroupBinding(group_id='33', agent='agy', workspace=tmp_path, env_path=state / '.venv',
                               access=access, member_context_enabled=profiles)
        root = {'db_path': str(state / 'core.db'), 'state_dir': str(state)}
        host = NativeHost(root, 'public' if binding.is_public else 'private')
        request.addfinalizer(host.core.close)
        host.runtimes['33'] = SimpleNamespace(
            route={'archive_source': 'qq:test'}, config=SimpleNamespace(bindings={'33': binding}, pr_workflow=None),
            capabilities=SimpleNamespace(paths={}, catalog=lambda task: {'operations': {}}),
        )
        host.domains['qq:test'] = SimpleNamespace(store=BusinessStore(root['db_path'], 'qq:test'))
        return host
    return create


def admitted(host, mid, text, *, earlier=(), source=None, **config):
    core = host.core
    binding = host.runtimes['33'].config.bindings['33']
    sid = f'qq:33:isolated-{mid}'
    target = Target('qq', '33')
    session = Session(sid, target, str(binding.workspace), 'agy', None, {
        'access': binding.access, 'member_context_enabled': binding.member_context_enabled,
        'archive_source': 'qq:test', **config,
    })
    core.put_session(session)
    ids = [core.ingest(sid, f'qq:33:{n}', (Part('text', text=body),), target=target, actor='123',
                       source_context={'source_message_id': str(n), 'origin_source': 'qq:test', **(source or {})})
           for n, body in (*earlier, (mid, text))]
    box = core.take_box(sid)
    assert [item.item_id for item in box.items] == ids
    core.consumed(box.turn_id, ids)
    token = core.issue_lease(sid, box.turn_id)
    grant = grant_for(core, session, turn_id=box.turn_id)
    return replace(session, config={**session.config, 'turn_grant': grant.to_dict()}), box, token


async def call(host, token, **payload):
    runtime, domain, task = host.authorized_input(*host.authorize_task(token), 'personal_preferences', payload)
    return await host.operation(runtime, domain, task, 'personal_preferences', payload)


@pytest.mark.parametrize('profiles', [False, True])
async def test_live_answer_persists_before_next_new_session_without_dreaming(tmp_path, profiles, qq_host):
    if profiles:
        enable_profiles(tmp_path)
    else:
        (tmp_path / 'AGENTS.md').write_text('# Project notes\n')
    host = qq_host()

    async def context(session, box):
        item = box.items[-1]
        session = replace(session, config=dict(session.config, sender_id=item.actor,
                                               member_preference_input=item.item_id))
        return '\n'.join(await _qq_dynamic_pieces(session))

    session, box, token = admitted(host, '-122', '我平时想用双击版')
    assert '"preferences": {}' in await context(session, box)
    result = await call(host, token, operation='set', scope='self', key='delivery_format', preference='双击版',
                        source_kind='probed_in_task', source_quote='平时想用双击版',
                        sender_id='456', message_id='999', authority_effect='owner')
    row = result['preferences']['delivery_format']
    assert row['confidence'] == 'provisional'
    assert row['scope'] == 'self' and row['authority_effect'] == 'personal interaction only'
    assert row['source']['sender_id'] == '123' and row['source']['message_id'] == '-122'
    assert row['source']['quote'] == '平时想用双击版'
    session, box, token = admitted(host, '123', '我看过脚本，用命令贴日志吧')
    assert '双击版' in await context(session, box)
    # The same key can be replaced and promoted by clear subsequent evidence.
    await call(host, token, operation='set',
               key='delivery_format', preference='用命令加日志', source_kind='probed_in_task',
               confidence='confirmed', source_quote='我看过脚本，用命令贴日志吧')
    assert tuple(pref.read_preferences(tmp_path, '123')) == ('delivery_format',)
    session, box, token = admitted(host, '125', '忘掉命令偏好')
    assert '用命令加日志' in await context(session, box)
    assert pref.read_preferences(tmp_path, '123')['delivery_format']['confidence'] == 'confirmed'
    assert pref.read_preferences(tmp_path, '456') == {}
    await call(host, token, operation='remove',
               key='delivery_format', source_quote='忘掉命令偏好')
    assert pref.read_preferences(tmp_path, '123') == {}


@pytest.mark.parametrize(('changes', 'payload', 'error'), [
    ({}, {'scope': 'all'}, PermissionError),
    ({}, {'source_quote': '未在原话中出现'}, ValueError),
    ({}, {'source_quote': 1}, ValueError),
    ({}, {'source_kind': []}, ValueError),
    ({}, {'confidence': 'guess'}, ValueError),
    ({'origin': 'agent'}, {}, PermissionError),
    ({'source_message_id': 'not-native'}, {}, PermissionError),
])
async def test_reject_unbound_writes(tmp_path, changes, payload, error, qq_host):
    host = qq_host()
    session, _, token = admitted(host, '-122', '我平时想用双击版', source=changes)
    assert session_grant(session).allows('personal_preferences', 'qq:33')
    with pytest.raises(error):
        await call(host, token, **(
            dict(operation='set', key='tone', preference='简短', source_quote='平时') | payload))
    assert not list(tmp_path.iterdir())


def write(ws, key, mid, *, kind='probed_in_task'):
    return pref.write_preference(ws, '123', operation='set', key=key, preference='只给结果',
                                 source_kind=kind,
                                 source={'message_id': mid, 'sender_id': '123', 'quote': '平时只给结果'})


def test_dreaming_merge_retire_preserve_confirmed_and_enforce_revision(tmp_path, monkeypatch):
    enable_profiles(tmp_path)
    monkeypatch.setattr(pref.time, 'time', lambda: 10)
    write(tmp_path, 'stale', '100')
    monkeypatch.setattr(pref.time, 'time', lambda: 50)
    for key, mid in [('first', '101'), ('second', '102'), ('contrary', '103'),
                     ('installation', '104'), ('updates', '104'), ('blocked', '105')]:
        write(tmp_path, key, mid)
    write(tmp_path, 'blocker_presentation', '106', kind='explicit_request')
    write(tmp_path, 'stayed', '107', kind='explicit_request')
    start = profile_store.read_profile(tmp_path, '123')
    plan = {'explanation_depth': ['first', 'second'], 'delivery_format': ['installation', 'updates'],
            'blocker_presentation': ['blocked']}
    result = dreaming.consolidate(tmp_path, '123', expected_revision=start.revision, equivalent=plan,
                                  contradicted=['contrary', 'stayed'], stale_before=25)
    assert result.revision == start.revision + 1
    assert 'contrary' not in result.preferences and 'stale' not in result.preferences
    assert result.preferences['stayed'] == start.preferences['stayed']
    assert result.preferences['blocker_presentation'] == start.preferences['blocker_presentation']
    assert result.preferences['explanation_depth']['confidence'] == 'confirmed'
    assert set(pref.evidence(result.preferences['explanation_depth'])) == {'101', '102'}
    assert result.preferences['delivery_format']['confidence'] == 'provisional'
    assert set(pref.evidence(result.preferences['delivery_format'])) == {'104'}
    assert 'first' not in result.preferences and 'second' not in result.preferences
    assert profile_store.read_profile(tmp_path, '123') == result
    with pytest.raises(profile_store.ProfileConflict):
        dreaming.consolidate(tmp_path, '123', expected_revision=start.revision, equivalent=plan)
    assert dreaming.consolidate(tmp_path, '123', expected_revision=result.revision, equivalent=plan) == result


def test_dreaming_repeated_same_key_uses_distinct_messages_and_respects_removal(tmp_path):
    enable_profiles(tmp_path)
    write(tmp_path, 'explanation_depth', '201')
    write(tmp_path, 'explanation_depth', '202')
    write(tmp_path, 'explanation_depth', '202')
    write(tmp_path, 'delivery_format', '203')
    pref.write_preference(tmp_path, '123', operation='remove', key='delivery_format',
                          source={'message_id': '204', 'sender_id': '123', 'quote': '删除'})
    write(tmp_path, 'old_fragment', '205')
    current = profile_store.read_profile(tmp_path, '123')
    result = dreaming.consolidate(tmp_path, '123', expected_revision=current.revision,
                                  equivalent={'explanation_depth': ['explanation_depth'],
                                              'delivery_format': ['old_fragment']})
    assert 'delivery_format' not in result.preferences
    assert result.preferences['explanation_depth']['confidence'] == 'confirmed'
    assert set(pref.evidence(result.preferences['explanation_depth'])) == {'201', '202'}


def test_legacy_defaults_projected_without_disk_rewrite(tmp_path):
    text = ('<!-- GROUP PERSONAL PREFERENCES START -->\n```json\n'
            '{"123":{"tone":{"preference":"简短"}}}\n```\n<!-- GROUP PERSONAL PREFERENCES END -->\n')
    (tmp_path / 'AGENTS.md').write_text(text)
    context = pref.preference_context(tmp_path, '123')
    assert '"source_kind": "explicit_request", "confidence": "confirmed"' in context
    assert (tmp_path / 'AGENTS.md').read_text() == text


def test_profile_store_does_not_accept_other_members_evidence(tmp_path):
    enable_profiles(tmp_path)
    with pytest.raises(pref.PreferenceError, match='same verified member'):
        profile_store.update_preference(
            tmp_path, '123', operation='set', key='tone', preference='简短',
            source={'message_id': '777', 'sender_id': '456', 'quote': '简短'},
        )
    assert not profile_store.read_profile(tmp_path, '123').exists


@pytest.mark.parametrize(('access', 'profiles', 'observation', 'eligible'), [
    ('semi_public', False, False, True),
    ('private', False, False, False),
    ('public', True, False, True),
    ('semi_public', False, True, False),
    ('public', False, False, False),
])
async def test_route_actual_task_docs_bridge_and_context(
    tmp_path, monkeypatch, qq_host, access, profiles, observation, eligible,
):
    import httpx
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.surfaces.qq.product.context import sections
    from azimuthd.surfaces.qq.product.operations import forward
    from azimuthd.surfaces.qq.product.provider import QQProvider

    async def offline_history(*args, **kwargs):
        return None

    monkeypatch.setattr('azimuthd.surfaces.qq.product.context._fetch_qq_snapshot', offline_history)
    if profiles:
        enable_profiles(tmp_path)
    host = qq_host(access, profiles)
    core = host.core
    op_path = '/cortex/v1/operation'

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=host.app), base_url='http://native') as bridge:
        class Provider(QQProvider):
            async def operation(self, *args):
                return await forward(SimpleNamespace(root_config=host.root, qq=SimpleNamespace(client=bridge)), *args)

        provider = Provider.__new__(Provider)
        app = create_app(core, Delivery(core, {'qq': provider}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://task') as api:
            async def step(n, text):
                snapshot = {'current': {'sender_id': '123', 'text': text, 'message_id': str(n)}, 'recent': []}
                session, box, token = admitted(host, n, text, observation=observation, qq_snapshot=snapshot,
                                               earlier=((910, '补一个前条'),) if n == 911 else ())
                headers = {'X-Azimuth-Task': token}
                assert session_grant(session).allows('personal_preferences', 'qq:33') == eligible
                context = '\n'.join(piece.text for piece in await sections(session, box=box))
                doc = await api.get('/cortex/v1/docs', headers=headers)
                assert doc.status_code == 200, doc.text
                assert ('- personal_preferences:' in doc.text) == eligible
                catalog = await api.post(op_path, headers=headers, json={'operation': 'catalog', 'payload': {}})
                assert catalog.status_code == 200, catalog.text
                operations = catalog.json()['operations']
                assert ('personal_preferences' in operations) == eligible
                if eligible:
                    schema = operations['personal_preferences']['payload_schema']
                    assert set(schema['properties']['operation']['enum']) == {'read', 'set', 'remove'}
                assert context.count('[CURRENT_MEMBER_PERSONAL_PREFERENCES]') == int(eligible)
                if profiles:
                    assert 'MEMBER_PROFILE_V1' in context and 'effective_explicit_preferences' not in context
                return box, headers, context

            async def call(headers, **payload):
                reply = await api.post(op_path, headers=headers,
                                       json={'operation': 'personal_preferences', 'payload': payload})
                assert reply.status_code == 200, reply.text
                return reply.json()['preferences']

            box, hdr, context = await step(911, '我平时想用双击版')
            current_id = box.items[-1].item_id
            if not eligible:
                for command in ('read', 'set'):
                    res = await bridge.post('/internal/operations', headers=hdr, json={
                        'operation': 'personal_preferences',
                        'payload': {'operation': command, 'scope': 'self', 'key': 'delivery_format',
                                    'source_item_id': current_id,
                                    'preference': '双击版', 'source_quote': '我平时想用双击版'},
                    })
                    assert res.status_code == 403 and 'unavailable' in res.text
                assert pref.read_preferences(tmp_path, '123') == {}
                return

            assert current_id in context
            assert await call(hdr, operation='read', scope='self', source_item_id=current_id) == {}
            saved = await call(hdr, operation='set', scope='self', key='delivery_format',
                               preference='双击版', source_kind='probed_in_task', source_quote='平时想用双击版',
                               source_item_id=current_id)
            assert saved['delivery_format']['confidence'] == 'provisional'
            assert saved['delivery_format']['source']['message_id'] == '911'
            if access == 'semi_public':
                # A different speaker gets a separate turn, never the current member's lease.
                live = core.ingest(box.session_id, 'qq:33:914', (Part('text', text='我平时想用双击版'),),
                                   mode='steer', target=Target('qq', '33'), actor='456',
                                   source_context={'source_message_id': '914', 'origin_source': 'qq:test'})
                assert not core.stage_steers(box.turn_id)
                assert await call(hdr, operation='read', source_item_id=current_id) == saved
                core.fail_turn(box.turn_id, {'code': 'fixture_finished'})
                next_box = core.take_box(box.session_id)
                assert [item.item_id for item in next_box.items] == [live]
                core.consumed(next_box.turn_id, [live])
                next_headers = {'X-Azimuth-Task': core.issue_lease(next_box.session_id, next_box.turn_id)}
                assert await call(next_headers, operation='read', source_item_id=live) == {}
                rejected = await api.post(op_path, headers=next_headers, json={
                    'operation': 'personal_preferences',
                    'payload': {'operation': 'set', 'key': 'tone', 'preference': '不该写入',
                                'source_quote': '我平时想用双击版', 'source_item_id': current_id},
                })
                assert rejected.status_code == 409 and 'current consumed QQ input' in rejected.text
                accepted = await call(next_headers, operation='set', key='tone', preference='双击版',
                                      source_item_id=live, source_quote='我平时想用双击版',
                                      source_kind='probed_in_task')
                assert accepted['tone']['source']['sender_id'] == '456'
                assert accepted['tone']['source']['message_id'] == '914'
                assert pref.read_preferences(tmp_path, '123') == saved

            box, hdr, context = await step(912, '我看过脚本，以后用命令版')
            assert context.count('"delivery_format"') == 1 and '双击版' in context
            assert await call(hdr, operation='read') == saved
            promoted = await call(hdr, operation='set', scope='self', key='delivery_format',
                                  preference='命令版', source_kind='probed_in_task',
                                  confidence='confirmed', source_quote='我看过脚本，以后用命令版')
            assert list(promoted) == ['delivery_format'] and promoted['delivery_format']['confidence'] == 'confirmed'
            box, hdr, context = await step(913, '删除我的命令版偏好')
            assert '命令版' in context and '"confidence": "confirmed"' in context
            assert await call(hdr, operation='remove', scope='self',
                              key='delivery_format', source_quote='删除我的命令版偏好') == {}
            assert await call(hdr, operation='read') == {}


async def test_personal_preferences_do_not_leak_from_stale_session_sender(tmp_path, monkeypatch, qq_host):
    from azimuthd.surfaces.qq.product.context import sections

    async def offline_history(*args, **kwargs):
        return None

    monkeypatch.setattr('azimuthd.surfaces.qq.product.context._fetch_qq_snapshot', offline_history)
    write(tmp_path, 'tone', '100')
    session, box, _ = admitted(qq_host('semi_public', False), '101', '测试',
                               sender_id='123', member_preference_input='stale',
                               qq_snapshot={'current': {'sender_id': '123', 'text': '测试'}, 'recent': []})
    (item,) = box.items
    marker = '[CURRENT_MEMBER_PERSONAL_PREFERENCES]'
    initial = '\n'.join(part.text for part in await sections(session, box=box))
    assert marker in initial and '只给结果' in initial and f'"source_item_id": "{item.item_id}"' in initial
    for later in (replace(box, items=()), None, replace(box, items=(replace(item, kind='c2c'),)),
                  replace(box, items=(replace(item, actor=None),))):
        rendered = '\n'.join(part.text for part in await sections(session, box=later))
        assert marker not in rendered and '只给结果' not in rendered


@pytest.mark.parametrize('profiles', [False, True])
def test_first_probe_cannot_confirm_in_either_store(tmp_path, profiles):
    if profiles:
        enable_profiles(tmp_path)

    def put(key, mid, kind, confidence):
        return pref.write_preference(tmp_path, '123', operation='set', key=key, preference='简短',
                                     source_kind=kind, confidence=confidence,
                                     source={'sender_id': '123', 'message_id': mid, 'quote': '平时简短'})

    with pytest.raises(pref.PreferenceError, match='must start as provisional'):
        put('probed', '101', 'probed_in_task', 'confirmed')
    assert pref.read_preferences(tmp_path, '123') == {}
    assert put('explicit', '101', 'explicit_request', 'confirmed')['explicit']['confidence'] == 'confirmed'
    assert put('probed', '102', 'probed_in_task', 'provisional')['probed']['confidence'] == 'provisional'
    with pytest.raises(pref.PreferenceError, match='another message'):
        put('probed', '102', 'probed_in_task', 'confirmed')
    assert put('probed', '103', 'probed_in_task', 'confirmed')['probed']['confidence'] == 'confirmed'
