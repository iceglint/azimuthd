"""Cross-field governance authorizes by target, then commits one CAS."""
import json
from pathlib import Path
import time

import pytest

from azimuthd.core.edge.ports.contracts import Session, Target, Part
from azimuthd.core.authority.model import FieldAuthorityDenied
from azimuthd.core.authority.field_operations import InvalidOperation, execute
from azimuthd.core.policy.routes.live_policy import LivePolicy, PolicyWriter
from azimuthd.core.policy.routes.hot_document import DocumentConflictError
from azimuthd.core.policy.routes.routes import RouteTable
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.storage import task_authority


def test_target_policy_and_document_cas(tmp_path):
    store = Store(":memory:")
    try:
        store.plugin_config = {"slack_owner_user_id": "U1"}
        session = Session("origin", Target("slack", "A"), str(tmp_path), config={"owner_user_id": "U1"})
        store.put_session(session)
        store.put_session(Session("dest", Target("slack", "C"), str(tmp_path)))
        path = tmp_path / "routes.json"
        rules = [{"user": "owner", "field": "slack:B", "level": "read"},
                 {"user": "owner", "field": "slack:C", "level": "admin"}]
        doc = {"platforms": {"slack": {"channels": {k: {"workspace": str(tmp_path)} for k in "ABC"}}},
               "authority_policy": {"rules": rules}}
        path.write_text(json.dumps(doc))
        routes = RouteTable(path, store=store)
        store.ingest("origin", "native", (Part("text", text="do"),), actor="U1")
        turn = store.take_box("origin").turn_id
        ctx = store.lease(store.issue_lease("origin", turn))
        policy = LivePolicy(tmp_path / "policy.json")
        PolicyWriter(policy, store.db).publish({f"slack:{k}": {"notice_projection": "user_summary"} for k in "ABC"}, expected_version=0)

        def call(k, body, op="policy.write"):
            return execute(store, policy, routes, ctx, Target("slack", k), op, body)

        assert call("B", {}, "history.read") == {"history": []}
        edit = {"patch": {"notice_projection": "local_only"}, "expected_version": 1}
        with pytest.raises(FieldAuthorityDenied, match="field_authority_denied"):
            call("B", dict(edit, expected_version=0))
        for patch in ({"capabilities": {}}, {"groups": {}}, {"model": "other"}):
            with pytest.raises(PermissionError):
                call("C", dict(edit, patch=patch))
        with pytest.raises(InvalidOperation, match="invalid_behavior_value"):
            call("C", dict(edit, patch={"require_mention": None}))
        assert call("C", edit)["version"] == 2
        with pytest.raises(DocumentConflictError):
            call("C", edit)
        assert call("C", {"rollback": 1, "expected_version": 2})["version"] == 3

        job = call("C", dict(action="create", key="wake", message="test", due_at=time.time() + 300),
                   "schedules.manage")
        saved = json.loads(store.db.execute("SELECT runtime_state FROM wakeups WHERE wakeup_id=?",
                                           (job["id"],)).fetchone()[0])
        assert saved["field_job"] == ["slack:U1", "slack:C"]
        stored = task_authority.wakeup(store.db, job["id"])
        snapshot = task_authority.get(store.db, stored)
        assert stored != ctx["task_id"] and snapshot.writer_session_id == stored
        assert snapshot.origin_actor == "slack:U1"
        from azimuthd.core.storage.turn_grants import ceiling
        assert ceiling(store, snapshot).allows('schedules.manage', 'slack:C')

        from azimuthd.core.authority.task_authority import context_task, set_plan
        live = context_task(store, ctx)
        set_plan(store, ctx, live.revision, {'allowed_target_fields': ['slack:A', 'slack:B']})
        ctx = store.lease(ctx['token'])
        with pytest.raises(FieldAuthorityDenied):
            call("C", dict(edit, expected_version=3))
        with pytest.raises(FieldAuthorityDenied):
            call("C", {}, "history.read")
        assert policy.explain(Target("slack", "C"))["version"] == 3
    finally:
        store.close()


@pytest.fixture
def qq_field(tmp_path):
    store = Store(tmp_path/'core.sqlite3')
    source, target = Target('qq', '101'), Target('qq', '102')
    store.put_session(Session('router', source, str(tmp_path), config={'access': 'semi_public'}))
    ctx = {}
    routes = tmp_path / 'routes.json'
    site_operations = ['qq.member_pref.read', 'qq.schedule.read', 'qq.schedule.write', 'qq.activity_parameters.read', 'qq.evaluation.run']
    doc = {'platforms': {'qq': {'groups': {
        source.channel: {'workspace': str(tmp_path), 'access': 'semi_public',
                         'actor_roles': {'42': ['collaborator']}},
        target.channel: {'workspace': str(tmp_path), 'access': 'public', 'field_operations': site_operations},
        '103': {'workspace': str(tmp_path), 'access': 'public'},
    }}}}
    routes.write_text(json.dumps(doc))
    table = RouteTable(routes, store=store)
    policy = LivePolicy(tmp_path/'policy.json', platforms=('qq',))
    PolicyWriter(policy, store.db).publish({'qq:103': {'require_mention': True}}, expected_version=0)
    try:
        yield store, policy, table, ctx, target
    finally:
        store.close()


def scope_field(env, names):
    store, _, table, ctx, target = env
    document = json.loads(table.path.read_text())
    document['authority_policy'] = {'rules': [{
        'user': 'qq:42', 'field': f'qq:{target.channel}', 'level': 'admin', 'operations': names,
    }]}
    table.path.write_text(json.dumps(document))
    table.reload(force=True)
    source = store.session('router')
    store.ingest('router', 'qq:101:71', (Part('text', text='govern target'),), actor='42', target=source.target)
    turn = store.take_box('router').turn_id
    ctx.update(store.lease(store.issue_lease('router', turn)))


def test_exact_snow_operations(qq_field):
    from azimuthd.core.authority.field_operations import OperationSpec, operations
    from types import SimpleNamespace

    store, policy, table, ctx, target = qq_field
    allowed = ['history.read', 'policy.read', 'policy.write', 'overlay.read', 'overlay.write']
    forbidden = [
        'qq.member_pref.read', 'qq.member_pref.write', 'qq.member_profile.read',
        'qq.schedule.read', 'qq.schedule.write', 'qq.activity_parameters.read',
        'qq.activity_parameters.write', 'qq.evaluation.run', 'schedules.manage',
        'instructions.read', 'runtime.read',
    ]
    scope_field(qq_field, allowed)
    invoked = []

    def handler(op):
        return lambda *a: invoked.append(op) or {}

    def spec(op):
        return OperationSpec(op, op.endswith('.read'), handler(op)) if op != 'history.read' else operations.get(op)

    class Registry:
        get = staticmethod(spec)

    # Native data authorization goes through the same operation before consulting the provider.
    async def history_view(*args, **kwargs):
        invoked.append('history.read')
        return {'messages': []}

    for op in allowed:
        execute(store, policy, table, ctx, target, op, {}, registry=Registry(),
                provider={'qq': SimpleNamespace(history_view=history_view)})
    for op in forbidden:
        with pytest.raises(FieldAuthorityDenied):
            execute(store, policy, table, ctx, target, op, {}, registry=Registry())
    with pytest.raises(FieldAuthorityDenied):
        execute(store, policy, table, ctx, Target('qq', '103'), 'policy.read', {})
    assert invoked == allowed


@pytest.mark.asyncio
async def test_first_overlay_publish_and_revocation_in_real_prompt(qq_field, tmp_path):
    from azimuthd.core.authority.field_operations import execute_async
    from azimuthd.core.cognition.projection.prompts import build_plan_async, build_plan_sync
    from azimuthd.core.policy.routes.live_policy import UnsupportedPolicyWrite

    store, policy, table, ctx, target = qq_field
    scope_field(qq_field, ['overlay.write', 'instructions.read', 'policy.write'])
    original = policy.path.read_bytes()
    rules = [{'id': 'sample', 'title': '称呼', 'body': '叫小林，不要叫妈妈。', 'enabled': True}]
    config = {'live_policy_file': str(policy.path), 'live_policy_platforms': ['qq']}
    session = Session('target', target, str(tmp_path), 'codex', config=config)

    async def call(op, **body):
        return await execute_async(store, policy, table, ctx, target, op, body)

    with pytest.raises(UnsupportedPolicyWrite, match='debounce_ms'):
        await call('policy.write', patch={'require_mention': True, 'debounce_ms': 99}, expected_version=1)
    assert policy.path.read_bytes() == original
    written = await call('overlay.write', set={'rules': rules, 'notes': 'edit-only-notes'}, expected_version=1)
    assert written['changed'] == ['overlay'] and written['consumers'] == {'overlay': 'qq.prompt'}
    assert 'capabilities' not in json.loads(policy.path.read_bytes())['groups']['qq:102']
    assert policy.explain(Target('qq', '103'))['values']['require_mention'] is True
    for plan in [build_plan_sync(session), await build_plan_async(session)]:
        block, = [b for b in plan.blocks if b.id == 'target_behavior']
        assert block.role == 'user' and rules[0]['body'] in plan.render_context()
        assert 'edit-only-notes' not in plan.render_context()
        assert str(policy.path) not in plan.render_context()
    other = Session('other', Target('qq', '103'), str(tmp_path), 'codex', config=config)
    assert rules[0]['body'] not in (await build_plan_async(other)).render_context()
    info = await call('instructions.read')
    assert info['target_behavior'] == {'version': 2, 'current': True, 'rules': rules}
    seen = plan.receipt_blocks(task_api_variant='shell')
    await call('overlay.write', patch={'rules': [dict(rules[0], enabled=False)]}, expected_version=2)
    after = (await build_plan_async(session)).render_context(continuation=True, seen=seen)
    assert '已撤回' in after and rules[0]['body'] not in after
    assert (await call('instructions.read'))['target_behavior']['rules'] == []
    await call('overlay.write', rollback=1, expected_version=3)
    assert json.loads(policy.path.read_bytes())['groups'] == json.loads(original)['groups']
    assert rules[0]['body'] not in build_plan_sync(session).render_context()
    await call('overlay.write', set={'rules': rules}, expected_version=4)
    await call('overlay.write', remove=True, expected_version=5)
    assert json.loads(policy.path.read_bytes())['groups'] == json.loads(original)['groups']


@pytest.mark.asyncio
async def test_qq_history_reads_native_rows_and_media_bytes(qq_field, tmp_path):
    import base64
    import httpx

    from azimuthd.core.authority.field_operations import execute_async
    from azimuthd.surfaces.qq.product.media import MediaAdapter
    from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider

    store, policy, table, ctx, target = qq_field
    scope_field(qq_field, ['history.read'])
    rows = [
        {'chat_id': '102', 'message_id': '11', 'sender_id': '51', 'timestamp': 60, 'content': '普通群聊\n第二行',
         'metadata': {'nickname': '小林', 'parts': [{'type': 'image_url', 'url': 'http://sandbox/attachment.png'}]}},
        {'chat_id': '102', 'message_id': '12', 'sender_id': '52', 'timestamp': 61, 'content': '回复', 'reply_to': '11'},
        {'chat_id': '777', 'message_id': '13', 'sender_id': '51', 'timestamp': 62, 'content': 'foreign-private'},
        {'chat_id': '102', 'message_id': '14', 'sender_id': '51', 'timestamp': 63, 'content': 'hidden-host-message',
         'metadata': {'qq_visible_v1': False}},
    ]
    png = base64.b64decode('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aJ/0AAAAASUVORK5CYII=')
    requests = []

    def wire(req):
        requests.append(req.url.path)
        if req.url.path == '/attachment.png':
            return httpx.Response(200, content=png, headers={'Content-Type': 'image/png'})
        if req.url.path.endswith('/attachments/resolve'):
            return httpx.Response(200, json={'status': 'ok', 'url': 'http://sandbox/attachment.png'})
        assert req.url.params['chat_id'] == target.channel
        if req.url.path.endswith('/get'):
            row = next(r for r in rows if r['message_id'] == req.url.params['message_id'])
            return httpx.Response(200, json={'status': 'ok', 'message': row})
        return httpx.Response(200, json={'status': 'ok', 'messages': list(reversed(rows))})

    async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as client:
        gateway = QQGateway('http://sandbox', client=client)
        provider = QQProvider(gateway)
        provider.media_adapter = MediaAdapter('qq', tmp_path/'media', qq=gateway, client=client)

        async def call(**body):
            return await execute_async(store, policy, table, ctx, target, 'history.read', body, provider={'qq': provider})

        page = await call()
        assert [row['msg_id'] for row in page['history']] == ['11', '12']
        text = page['history'][0]['text'][0]
        assert '普通群聊' in text and '第二行' in text
        assert page['history'][0]['media'] == ['11:1:image']
        assert page['history'][1]['reply_to'] == '11'
        assert not any(secret in str(page) for secret in ('foreign-private', 'hidden-host-message', 'sandbox/'))
        filtered = await call(sender='51')
        assert [(row['msg_id'], row['actor']) for row in filtered['history']] == [('11', '51')]
        assert (await call(message_id='12', sender='51'))['history'] == []
        assert (await call(message_id='12', sender='52'))['history'][0]['msg_id'] == '12'
        assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 1  # Router only
        attachment = await call(media_ref='11:1:image')
        assert base64.b64decode(attachment['base64']) == png
        assert attachment['next_offset'] is None and str(tmp_path) not in str(attachment)
        assert '/attachment.png' in requests
        from azimuthd.core.edge.ports.contracts import CortexError
        with pytest.raises(CortexError, match='qq_media_source_not_found'):
            await call(media_ref='13:1:image')


@pytest.mark.asyncio
async def test_delegate_missing_consumer_has_structured_422_without_write(qq_field):
    import httpx
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.host.composition.message_app import create_app

    store, policy, table, ctx, target = qq_field
    scope_field(qq_field, ['policy.write'])
    before = policy.path.read_bytes()
    delivery = Delivery(store, {}, live_policy=policy)
    app = create_app(store, delivery, route_table=table, run_delivery=False)
    token = store.issue_lease(ctx['session_id'], ctx['task_id'])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://task',
                                 headers={'X-Azimuth-Task': token}) as http:
        response = await http.post('/cortex/v1/delegate/policy.write', json={
            'target': {'platform': target.platform, 'channel': target.channel},
            'patch': {'debounce_ms': 99}, 'expected_version': 1,
        })
    assert response.status_code == 422, response.text
    assert response.json()['detail'] == {'code': 'no_live_policy_consumer', 'field': 'debounce_ms'}
    assert policy.path.read_bytes() == before


@pytest.mark.asyncio
async def test_existing_worker_renders_hot_overlay_disable_and_rollback(qq_field, tmp_path):
    from dataclasses import asdict
    from types import SimpleNamespace

    from azimuthd.core.authority.field_operations import execute_async
    from azimuthd.core.cognition.projection.prompts import build_plan_async
    from azimuthd.core.host.composition.turns import TurnCognition
    from azimuthd.core.runtime.turns.turn_pipeline import _prepare_turn

    store, policy, table, ctx, target = qq_field
    scope_field(qq_field, ['overlay.write'])
    # The persisted worker predates this config. The running turn must use
    # the host's policy location without rewriting the durable session.
    original = Session('existing-qq-worker', target, str(tmp_path), 'codex')
    store.put_session(original)
    store.ingest(original.session_id, 'sample', (Part('text', text='你好'),), actor='42')
    box = store.take_box(original.session_id)
    runner = SimpleNamespace(store=store, harness=None, config={
        'live_policy_file': str(policy.path), 'live_policy_platforms': ['qq'],
    })
    rule = {'id': 'paw', 'title': '结尾', 'body': '回复末尾加猫爪印。', 'enabled': True}

    async def publish(**body):
        return await execute_async(store, policy, table, ctx, target, 'overlay.write', body)

    async def plan():
        _, session, _ = await _prepare_turn(runner, {'box': asdict(box)}, cognition=TurnCognition())
        assert session.config['live_policy_platforms'] == ['qq']
        return await build_plan_async(session, box=box)

    await publish(set={'rules': [rule]}, expected_version=1)
    enabled = await plan()
    assert rule['body'] in enabled.get('target_behavior').text
    seen = enabled.receipt_blocks(task_api_variant='shell')
    await publish(patch={'rules': [dict(rule, enabled=False)]}, expected_version=2)
    assert '已撤回' in (await plan()).render_context(continuation=True, seen=seen)
    await publish(rollback=1, expected_version=3)
    assert rule['body'] not in (await plan()).render_context()
    assert 'live_policy_file' not in store.session(original.session_id).config


@pytest.mark.asyncio
async def test_history_discards_read_when_authority_changes_during_gateway_wait(qq_field):
    import asyncio
    from types import SimpleNamespace
    from azimuthd.core.authority.field_operations import execute_async

    store, policy, table, ctx, target = qq_field
    scope_field(qq_field, ['history.read'])
    entered, proceed = asyncio.Event(), asyncio.Event()

    async def retrieve(*args, **kwargs):
        entered.set()
        await proceed.wait()
        return {'messages': []}

    task = asyncio.create_task(execute_async(store, policy, table, ctx, target, 'history.read', {},
                               provider={'qq': SimpleNamespace(history_view=retrieve)}))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        store.db.execute('UPDATE leases SET active=0 WHERE token=?', (ctx['token'],))
    finally:
        proceed.set()
    with pytest.raises(PermissionError, match='task_lease_inactive'):
        await task


@pytest.mark.asyncio
@pytest.mark.parametrize('bridge_ok', [True, False])
async def test_qq_search_context_matches_direct_forward_context(qq_field, bridge_ok):
    import httpx

    from azimuthd.core.authority.field_operations import execute_async
    from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider

    store, policy, table, ctx, target = qq_field
    scope_field(qq_field, ['history.read'])
    hit = {'chat_id': target.channel, 'message_id': '11', 'sender_id': '51',
           'timestamp': 60, 'content': '搜这个词'}
    neighbor = {**hit, 'message_id': '12', 'timestamp': 61, 'content': '合并转发',
                'metadata': {'parts': [{'type': 'forward', 'id': 'fixture-forward'}]}}
    forward = {'nodes': [{'text': '群内转发节点', 'node_path': '1', 'author': {'id': '51'},
                          'parts': [{'type': 'image', 'media_index': 2}]}]}

    def wire(req):
        if req.url.path.endswith('/search'):
            return httpx.Response(200, json={'messages': [hit]})
        if req.url.path.endswith('/get'):
            return httpx.Response(200, json={'message': hit})
        if req.url.path == '/api/messages/context':
            return httpx.Response(200, json={'messages': [hit, neighbor]})
        if req.url.path == '/api/controller-bridge/context':
            assert req.url.params['current_message_id'] == '12'
            if not bridge_ok:
                return httpx.Response(404)
            return httpx.Response(200, json={'schema': 'qq-controller-context.v1', 'current': {
                'group_id': target.channel, 'message_id': '12', 'sender_id': '51',
                'timestamp': 61, 'sender_nickname': '小林', 'forwards': [forward],
            }})
        raise AssertionError(req.url.path)

    async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as client:
        provider = QQProvider(QQGateway('http://sandbox', client=client))

        async def select(**query):
            result = await execute_async(store, policy, table, ctx, target, 'history.read',
                                         {'context': 1, **query}, provider={'qq': provider})
            row, = result['history']
            adjacent, = row['context']
            return adjacent

        by_search = await select(query='搜这个词')
        by_id = await select(message_id='11')
        assert by_search == by_id
        if bridge_ok:
            node, = by_search['forwards'][0]['nodes']
            assert node['text'] == '群内转发节点'
            assert node['parts'] == [{'type': 'image', 'media_index': 2}]
            assert not by_search.get('forward_unavailable')
        else:
            assert by_search['forward_unavailable'] is True
            assert 'forwards' not in by_search


@pytest.mark.asyncio
async def test_memo_only_receipt_does_not_claim_prompt_consumption(qq_field):
    from azimuthd.core.authority.field_operations import execute_async

    store, policy, table, ctx, target = qq_field
    scope_field(qq_field, ['overlay.write', 'instructions.read'])

    async def call(op, **body):
        return await execute_async(store, policy, table, ctx, target, op, body)

    rules = [{'id': 'greet', 'title': '称呼', 'body': '叫小林。', 'enabled': True}]
    await call('overlay.write', set={'rules': rules}, expected_version=1)
    result = await call('overlay.write', patch={'notes': '内部备注，仅编辑可见'}, expected_version=2)
    assert result['effect'] == 'metadata_saved'
    assert result['consumers'] == {}
    current = await call('instructions.read')
    assert current['target_behavior']['rules'] == rules
    assert '内部备注' not in str(current)


def legacy_room_plan(store, tmp_path):
    """A confirmed predecessor plan, with a route but no QQ session yet."""
    from azimuthd.surfaces.qq.product.business_store import SCHEMA

    config = {'slack_owner_user_id': 'U1', 'qq_owner_user_id': '42'}
    store.plugin_config = config
    target = {'platform': 'qq', 'channel': '102'}
    file = tmp_path/'routes.json'
    file.write_text(json.dumps({'platforms': {
        'slack': {'channels': {'A': {'workspace': str(tmp_path), 'access': 'private'}}},
        'qq': {'groups': {'102': {'workspace': str(tmp_path), 'access': 'private',
                                 'field_operations': ['qq.schedule.read', 'qq.schedule.write']}}},
    }}))
    table = RouteTable(file, store=store)
    source = Session('origin', Target('slack', 'A'), str(tmp_path), config={'access': 'private'})
    store.put_session(source)
    store.ingest('origin', 'slack:A:1.0', (Part('text', text='pause the plan'),), actor='U1')
    token = store.issue_lease('origin', store.take_box('origin').turn_id)
    store.db.executescript(SCHEMA)
    origin = str(tmp_path/'historical')
    store.db.execute("""INSERT INTO qq_scheduled_tasks
        (origin_source,plan_id,group_id,creator_id,agent,state,active_version,created_at,updated_at)
        VALUES (?, 'legacy', '102', '42', '', 'active', 1, 1, 1)""", (origin,))
    store.db.execute("""INSERT INTO qq_scheduled_taskbooks
        (origin_source,plan_id,version,title,body,schedule_kind,timezone,status,created_at,
         source_message_id,confirmed_message_id,confirmed_at)
        VALUES (?, 'legacy', 1, 'legacy', 'original body', 'once', 'UTC', 'confirmed', 1, '71', '71', 2)""",
                     (origin,))
    return config, table, target, token, origin
