"""Exercise native input custody and the public task endpoint on an isolated ledger."""
import asyncio
import json
from contextlib import closing
from dataclasses import replace
from types import SimpleNamespace
from pathlib import Path

import httpx
import pytest

from azimuthd.core.custody.outbox.delivery import Delivery
from azimuthd.core.custody.outbox.service import Egress, turn_reply_anchor
from azimuthd.core.edge.ports.contracts import AuthorInput, Part, Session, Target, TurnResult
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.host.composition.route_bindings import RouteBindings
from azimuthd.core.runtime.turns.task_response import all_user_inputs_transferred
from azimuthd.surfaces.qq.product.router import lookup_session_by_message_id


class Routes:
    last_error = None

    def __init__(self, path, entries):
        self.path = path
        self.path.touch()
        self.entries = entries
        self.data = {'platforms': {}}
        for (platform, channel), entry in entries.items():
            self.data['platforms'].setdefault(platform, {'routes':{}})['routes'][channel] = entry

    def reload_if_changed(self):
        pass

    def declared_route(self, p, c):
        return self.entries.get((p, c))

    route = declared_route

    def session_policy(self, p, c):
        return {}


def native(store, session, mid, *, actor, parts=None, extra=None, bind=True):
    address = session.target
    if address.platform == 'slack':
        if not getattr(store, 'event_route_table', None):
            store.event_route_table = Routes(Path(store.path).parent/'routes', {
                ('slack', c): {'access': session.config.get('access','private') if c==address.channel else 'private'}
                for c in ('CA','CB')})
        store.plugin_config = {'slack_owner_user_id': 'U1'}
    entry = {'actor_role': 'owner' if address.platform == 'slack' else 'collaborator'}
    if address.platform == 'slack':
        entry.update(message_ts=mid, team_id='T1')
    else:
        entry.update(source_message_id=mid)
    item = store.ingest(session.session_id, f'{address.platform}:{address.channel}:{mid}',
                        parts or (Part('text', text='verbatim'),),
                        target=address, actor=actor, source_context={**entry, **(extra or {})},
                        author_input=AuthorInput('verbatim', 'quote'))
    if not bind:
        return item
    box = store.take_box(session.session_id)
    store.consumed(box.turn_id, [item])
    return item, box, store.issue_lease(session.session_id, box.turn_id)


def endpoint(store, delivery, routes, token, bindings=None):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(
        store, delivery, route_table=routes, session_bindings=bindings, run_delivery=False)),
        base_url='http://test', headers={'X-Azimuth-Task': token})


async def post(client, **body):
    return await client.post('/v1/transfer-input', json={'request_key': 'key', **body})


@pytest.mark.asyncio
async def test_qq_native_steer_preserves_input_and_makes_one_anchored_reply(tmp_path):
    with closing(Store(tmp_path/'core.db')) as store:
        routes = Routes(tmp_path/'routes', {('qq', '7'): {'access': 'public', 'workspace': str(tmp_path)}})
        target = Session('qq:7:req:old', Target('qq', '7'), str(tmp_path),
                         config={'access': 'public', 'sandbox': 'workspace-write'})
        source = replace(target, session_id='qq:7:req:new')
        store.put_session(target)
        store.put_session(source)
        _, old_box, _ = native(store, target, '14', actor='2')
        media = tmp_path/'original.png'
        media.write_bytes(b'image-bytes')
        original = (Part('text', text='verbatim\nextra'), Part('image', path=str(media), name='original.png'))
        item, box, token = native(store, source, '15', actor='2', parts=original)
        provider = SimpleNamespace(media_adapter=SimpleNamespace(local_roots=lambda _: (tmp_path,)))
        delivery = Delivery(store, {'qq': provider})
        async with endpoint(store, delivery, routes, token) as api:
            first = await post(api, target_session_id=target.session_id, routing_note='not user text')
            assert first.status_code == 200, first.text
            assert (await post(api, target_session_id=target.session_id, routing_note='not user text')).json() == first.json()
            assert (await post(api, target_session_id=target.session_id, routing_note='changed')).status_code == 409
            assert (await post(api, target_session_id=target.session_id, parts=[])).status_code == 422
        moved, = store.stage_steers(old_box.turn_id)
        assert moved.parts == original and moved.actor == '2' and moved.kind == 'user'
        assert moved.source_context['handoff_hops'] == 1 and 'routing_note' not in moved.source_context
        assert moved.source_context['transferred_from']['item_id'] == item
        assert lookup_session_by_message_id(store, '7', '15') == target.session_id
        store.consumed(old_box.turn_id, [moved.item_id])
        assert turn_reply_anchor(store, target, old_box.turn_id) == '15'
        assert all_user_inputs_transferred(store.db, box.turn_id)
        assert Egress(store).finish(box.turn_id, TurnResult((Part('text', text='duplicate'),))) is None
        answer = Egress(store).finish(old_box.turn_id, TurnResult((Part('text', text='target only'),)))
        assert json.loads(store.delivery(answer)['request'])['reply_to_message_id'] == '15'
        assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('case,reason', [
    ('actor', 'transfer_target_unavailable'), ('younger', 'transfer_direction_denied'),
    ('governance', 'transfer_governance_denied'), ('second-hop', 'transfer_hop_limit'),
    ('compacted', 'transfer_target_unavailable'), ('ordinary-draft', 'transfer_input_unavailable'),
])
async def test_qq_rejection_never_releases_source(tmp_path, case, reason):
    with closing(Store(tmp_path/'core.db')) as store:
        source = Session('qq:7:req:new', Target('qq', '7'), str(tmp_path),
                         config={'access': 'public', 'sandbox': 'workspace-write'})
        target = replace(source, session_id='qq:7:req:old',
                         config={**source.config, **({'public_approver_ids':['2']} if case == 'governance' else {}), **({'compacted': True} if case == 'compacted' else {})})
        store.put_session(source)
        store.put_session(target)

        def target_input():
            native(store, target, '14', actor='3' if case == 'actor' else '2')
        if case != 'younger':
            target_input()
        item, box, token = native(store, source, '15', actor='2',
                                  extra={'handoff_hops': 1} if case == 'second-hop' else None)
        if case == 'younger':
            target_input()
        if case == 'ordinary-draft':
            store.db.execute("UPDATE inbox SET state='staged' WHERE item_id=?", (item,))
        routes = Routes(tmp_path/'routes', {('qq', '7'): {'access': 'public', 'workspace': str(tmp_path)}})
        async with endpoint(store, Delivery(store, {}), routes, token) as api:
            response = await post(api, target_session_id=target.session_id, item_id=item)
        assert response.status_code == 409 and response.json()['detail']['code'] == reason, response.text
        assert not all_user_inputs_transferred(store.db, box.turn_id)
        assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 2


class SlackWire:
    def __init__(self, root):
        self.media_adapter = SimpleNamespace(local_roots=lambda _: (root,))
        self.posts = []
        self.ephemeral = []
        self.audiences = {'CA': ['U1', 'U2'], 'CB': ['U1', 'U2']}

    async def call(self, method, *, channel, **params):
        if method == 'conversations.info':
            return {'channel': {'id': channel, 'is_private': True, 'is_member': True}}
        if method == 'conversations.members':
            return {'members': self.audiences[channel]}
        if method == 'chat.getPermalink':
            mid = params['message_ts'].replace('.', '')
            return {'permalink': f'https://fixture.slack.com/archives/{channel}/p{mid}'}
        if method == 'chat.postEphemeral':
            self.ephemeral.append((channel, params))
            return {'ok': True}
        raise AssertionError(method)

    def conversation_target(self, target, receipt):
        return Target(target.platform, target.channel, receipt['ts'])

    async def send(self, target, part, key, receipt, checkpoint):
        self.posts.append((target, part, receipt))
        return {'confirmed': True, 'ts': f'{100+len(self.posts)}.000001'}

    async def inspect(self, target, part, key, receipt):
        return receipt


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['existing', 'new', 'narrow_new', 'wider', 'crossed',
                                  'missing_actor', 'restricted_source', 'restricted_equal', 'unmanaged_media'])
async def test_slack_outbox_and_exact_media_across_workspaces(tmp_path, mode):
    with closing(Store(tmp_path/'core.db')) as store:
        a, b = tmp_path/'a', tmp_path/'b'
        a.mkdir()
        b.mkdir()
        config = {'team_id': 'T1', 'owner_user_id': 'U1'}
        source = Session('source', Target('slack', 'CA', '50.000001'), str(a),
                         config={**config, 'access': 'semi_public' if mode.startswith('restricted_') else 'private'})
        target = Session('target', Target('slack', 'CB', '60.000001'), str(b), config=config)
        store.put_session(source)
        store.put_session(target)
        img, pdf = a/'image.png', a/'doc.pdf'
        img.write_bytes(b'image')
        pdf.write_bytes(b'%PDF-fixture')
        parts = (Part('text', text='verbatim'), Part('image', path=str(img), name=img.name),
                 Part('file', path=str(pdf), name=pdf.name, media_type='application/pdf'))
        item, box, token = native(store, source, '51.000001', actor='U1', parts=parts)
        routes = Routes(tmp_path/'routes', {('slack', 'CA'): {'workspace': str(a), 'access': source.config['access']},
                                           ('slack', 'CB'): {'workspace': str(b)}})
        provider = SlackWire(b if mode == 'unmanaged_media' else a)
        surface = SimpleNamespace(template=lambda address: replace(target, target=address, session_id='template'),
                                  transfer_thread=lambda address: replace(target, target=address, session_id='new'))
        bindings = RouteBindings(store, routes, sources={'slack': surface})
        delivery = Delivery(store, {'slack': provider}, session_bindings=bindings)
        new_thread = mode in ('new', 'narrow_new')
        if mode in ('narrow_new', 'restricted_source'):
            provider.audiences['CB'] = ['U1']
        elif mode == 'wider':
            provider.audiences['CB'].append('U3')
        elif mode == 'crossed':
            provider.audiences['CB'] = ['U1', 'U3']
        elif mode == 'missing_actor':
            provider.audiences['CB'] = ['U2']
        async with endpoint(store, delivery, routes, token, bindings) as api:
            args = (dict(target_channel='CB', destination='new_thread') if new_thread
                    else dict(target_session_id='target'))
            request = asyncio.create_task(post(api, **args))
            if new_thread:
                for _ in range(30):
                    await asyncio.sleep(.025)
                    if await delivery.once():
                        break
            result = await request
            denied = {
                'wider': 'transfer_audience_denied',
                'crossed': 'transfer_audience_denied',
                'missing_actor': 'transfer_target_unavailable',
                'restricted_equal': 'transfer_audience_denied',
                'unmanaged_media': 'transfer_media_unavailable',
            }
            if mode in denied:
                assert result.status_code == 409 and result.json()['detail']['code'] == denied[mode], result.text
                assert not provider.posts and store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
                assert store.db.execute("SELECT state FROM inbox WHERE item_id=?", (item,)).fetchone()[0] == 'processing'
                return
            assert result.status_code == 200 and result.json()['state'] == 'transferred', result.text
            assert (await post(api, **args)).json() == result.json()
        moved_box = store.take_box(result.json()['target_session_id'])
        moved, = moved_box.items
        assert moved.parts == parts and moved.kind == 'user' and moved.actor == 'U1'
        assert [img.read_bytes(), pdf.read_bytes()] == [b'image', b'%PDF-fixture']
        assert moved.source_context['transferred_from']['permalink'].endswith('/CA/p51000001')
        assert 'authority' not in moved.source_context
        assert Egress(store).finish(box.turn_id, TurnResult((Part('text', text='duplicate'),))) is None
        await delivery.once()
        await delivery.once()
        assert len(provider.posts) == (3 if new_thread else 2)
        if new_thread:
            assert provider.posts[0][0] == Target('slack', 'CB') and provider.posts[0][1].text == '入站消息移交'
        addr, receipt, flags = provider.posts[-2]
        assert addr == source.target
        if mode in ('narrow_new', 'restricted_source'):
            assert receipt.text == '已移交后台处理'
            (channel, jump), = provider.ephemeral
            assert (channel, jump['thread_ts'], jump['user']) == ('CA', source.target.thread, 'U1')
            assert ('archives/CB/p101000001' if new_thread else 'archives/CB/p60000001') in json.dumps(jump)
        else:
            assert 'fixture.slack.com/archives/CB/' in receipt.text
            assert not provider.ephemeral
        assert flags['no_unfurl'] is True
        assert provider.posts[-1][0].channel == 'CB' and 'archives/CA/' in provider.posts[-1][1].text


@pytest.mark.asyncio
async def test_partial_move_keeps_source_reply_and_terminal_target_queues(tmp_path):
    with closing(Store(tmp_path/'core.db')) as store:
        cfg = {'access': 'public', 'sandbox': 'workspace-write'}
        old = Session('qq:7:req:old', Target('qq', '7'), str(tmp_path), config=cfg)
        new = replace(old, session_id='qq:7:req:new')
        store.put_session(old)
        store.put_session(new)
        old_item, old_box, _ = native(store, old, '14', actor='2')
        Egress(store).finish(old_box.turn_id, TurnResult(disposition='no_reply'))
        first = native(store, new, '15', actor='2', bind=False)
        second = native(store, new, '16', actor='2', bind=False)
        box = store.take_box(new.session_id)
        store.consumed(box.turn_id, [first, second])
        token = store.issue_lease(new.session_id, box.turn_id)
        routes = Routes(tmp_path/'routes', {('qq', '7'): {'access': 'public', 'workspace': str(tmp_path)}})
        async with endpoint(store, Delivery(store, {}), routes, token) as api:
            assert (await post(api, target_session_id=old.session_id)).status_code == 409
            assert (await post(api, target_session_id=old.session_id, item_id=first)).status_code == 200
        assert not all_user_inputs_transferred(store.db, box.turn_id)
        next_box = store.take_box(old.session_id)
        assert next_box.items[0].source_id == 'qq:7:15'
        delivery_id = Egress(store).finish(box.turn_id, TurnResult((Part('text', text='remaining work'),)))
        assert delivery_id and store.delivery(delivery_id)['parts'][0]['text'] == 'remaining work'


def test_sibling_index_zero_and_active_only(tmp_path, monkeypatch):
    from azimuthd.surfaces.qq.product import router

    probes = []
    monkeypatch.setattr(router, '_inspect_session_tool_activity',
                        lambda *a, **kw: (True, probes.append(a[1].session_id) is None))
    with closing(Store(tmp_path/'core.db')) as store:
        cfg = {'access': 'public', 'sandbox': 'workspace-write'}
        source = Session('qq:7:req:new', Target('qq', '7'), str(tmp_path), config=cfg)
        prior = replace(source, session_id='qq:7:req:old')
        stranger = replace(source, session_id='qq:7:req:other')
        for session in (source, prior, stranger):
            store.put_session(session)
        native(store, stranger, '11', actor='9')
        item, box, _ = native(store, source, '15', actor='2')
        import time
        assert router.inflight_sibling_index(store, source, box.items[0], box.turn_id, now=time.time()) == []
        assert not probes
        old_item, _, _ = native(store, prior, '14', actor='2')
        store.db.execute('UPDATE inbox SET created=created-20 WHERE item_id=?', (old_item,))
        result, = router.inflight_sibling_index(store, source, box.items[0], box.turn_id, now=time.time())
        assert result['session_id'] == prior.session_id and result['status'] == 'running'
        assert result['excerpt'] == 'verbatim' and result['in_tool_execution'] is True
        assert probes == [prior.session_id]


@pytest.mark.asyncio
async def test_pending_slack_root_remains_uncommitted_and_is_not_posted_after_source_finishes(tmp_path):
    with closing(Store(tmp_path/'core.db')) as store:
        config = {'team_id': 'T1', 'owner_user_id': 'U1'}
        source = Session('source', Target('slack', 'CA', '50.000001'), str(tmp_path), config=config)
        target = replace(source, session_id='template', target=Target('slack', 'CB'))
        store.put_session(source)
        item, box, token = native(store, source, '51.000001', actor='U1')
        routes = Routes(tmp_path/'routes', {('slack', c): {'workspace': str(tmp_path)} for c in ('CA', 'CB')})
        wire = SlackWire(tmp_path)
        surface = SimpleNamespace(template=lambda address: target,
                                  transfer_thread=lambda address: replace(target, session_id='new', target=address))
        bindings = RouteBindings(store, routes, sources={'slack': surface})
        delivery = Delivery(store, {'slack': wire}, session_bindings=bindings)
        async with endpoint(store, delivery, routes, token, bindings) as api:
            reply = await post(api, target_channel='CB', destination='new_thread')
            assert reply.json()['state'] == 'pending', reply.text
            assert store.db.execute("SELECT count(*) FROM inbox WHERE state='processing'").fetchone()[0] == 1
            root = store.db.execute('SELECT delivery_id FROM deliveries').fetchone()[0]
            assert Egress(store).finish(box.turn_id, TurnResult((Part('text', text='answered here'),)))
            await delivery.once()
            await delivery.once()
            assert store.delivery(root)['state'] == 'delivery_failed'
            assert [post[1].text for post in wire.posts] == ['answered here']
            assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('ephemeral', ['ok', 'not_supported', 'timed_out', 'no_longer_member'])
async def test_slack_narrow_audience_renders_real_public_and_private_payloads(tmp_path, ephemeral):
    """Use the actual Slack provider renderer/readback, faking only Slack's Web API."""
    from azimuthd.surfaces.slack.transport.provider import SlackProvider

    with closing(Store(tmp_path/'core.db')) as store:
        config = {'team_id': 'T1', 'owner_user_id': 'U1'}
        source = Session('source', Target('slack', 'CA', '50.000001'), str(tmp_path), config=config)
        target = replace(source, session_id='target', target=Target('slack', 'CB', '60.000001'))
        store.put_session(source)
        store.put_session(target)
        item, box, token = native(store, source, '51.000001', actor='U1')
        from azimuthd.core.storage import task_authority as ledger
        source_task = ledger.turn(store.db, source.session_id, box.turn_id)
        from azimuthd.core.authority.task_authority import set_plan
        source_task = set_plan(store, store.lease(token), source_task.revision,
                               {'allowed_target_fields':['slack:CB'], 'intent_summary':'source router plan'})

        snapshots = {'CA': ['U1', 'U2', 'U3'], 'CB': ['U1', 'U2']}
        posted, private, methods, observed = [], [], [], []
        if ephemeral == 'no_longer_member':
            # Keep the destination nonempty so a revoke is distinguished from
            # an unavailable membership API.
            snapshots['CB'] = ['U1', 'U2']

        async def web(method, *, channel, **payload):
            methods.append(method)
            if method == 'conversations.info':
                return {'channel': {'id': channel, 'name': 'private-destination-name',
                                    'is_private': True, 'is_member': True}}
            if method == 'conversations.members':
                if ephemeral == 'no_longer_member' and posted and channel == 'CB':
                    return {'members': ['U2']}
                return {'members': snapshots[channel]}
            if method == 'chat.getPermalink':
                mid = payload['message_ts'].replace('.', '')
                return {'permalink': f'https://fixture.slack.com/archives/{channel}/p{mid}'}
            if method == 'chat.postMessage':
                record = {'channel': channel, **payload, 'ts': f'{101+len(posted)}.000001'}
                posted.append(record)
                return {'ts': record['ts'], 'message': record}
            if method == 'conversations.replies':
                root = {'ts': payload['ts']}
                rows = [p for p in posted if p['channel'] == channel and p['thread_ts'] == payload['ts']]
                observed.extend(rows)
                return {'messages': [root, *rows]}
            if method == 'chat.postEphemeral':
                private.append({'channel': channel, **payload})
                if ephemeral == 'timed_out':
                    raise httpx.ReadTimeout('fixture dropped the response')
                if ephemeral == 'not_supported':
                    return {'ok': False, 'error': 'method_not_supported_for_channel_type'}
                return {'ok': True, 'message_ts': '200.000001'}
            pytest.fail(f'unexpected Slack method: {method}')

        routes = Routes(tmp_path/'routes', {('slack', c): {'workspace': str(tmp_path)} for c in snapshots})
        provider = SlackProvider(web)
        delivery = Delivery(store, {'slack': provider})
        try:
            async with endpoint(store, delivery, routes, token) as api:
                response = await post(api, target_session_id='target')
                assert response.status_code == 200, response.text
                assert response.json()['state'] == 'transferred'
                assert (await post(api, target_session_id='target')).json() == response.json()
            target_box = store.take_box('target')
            assert target_box.items[0].source_context['transferred_from']['item_id'] == item
            target_task = ledger.turn(store.db, target.session_id, target_box.turn_id)
            assert target_task == source_task
            assert target_task.origin_actor == 'slack:U1' and target_task.origin_field == 'slack:CA'
            assert tuple(target_task.allowed_target_fields) == ('slack:CB',)
            await delivery.once()
            await delivery.once()
            assert not await delivery.once()
            neutral, = [msg for msg in posted if msg['channel'] == 'CA']
            assert neutral['thread_ts'] == '50.000001'
            assert neutral['text'] == '已移交后台处理' and neutral['unfurl_links'] is neutral['unfurl_media'] is False
            assert neutral in observed
            visible = json.dumps(neutral, ensure_ascii=False)
            assert not any(secret in visible for secret in ('CB', 'private-destination-name', 'https://'))
            if ephemeral == 'no_longer_member':
                assert not private
                return
            jump, = private
            assert (jump['channel'], jump['thread_ts'], jump['user']) == ('CA', '50.000001', 'U1')
            assert jump['unfurl_links'] is jump['unfurl_media'] is False
            assert jump['blocks'][0]['text']['text'] == '<https://fixture.slack.com/archives/CB/p60000001|打开目标线程>'
            assert methods.index('chat.postMessage') < methods.index('chat.postEphemeral')
            anchor, = [msg for msg in posted if msg['channel'] == 'CB']
            assert 'archives/CA/p51000001' in json.dumps(anchor)
            assert 'conversations.open' not in methods
            assert Egress(store).finish(box.turn_id, TurnResult((Part('text', text='duplicate'),))) is None
        finally:
            await provider.close()


@pytest.mark.asyncio
async def test_pending_root_keeps_inferred_first_input_after_steer(tmp_path):
    with closing(Store(tmp_path/'core.db')) as store:
        cfg = {'team_id': 'T1', 'owner_user_id': 'U1'}
        source = Session('source', Target('slack', 'CA', '50.000001'), str(tmp_path), config=cfg)
        target = replace(source, session_id='new', target=Target('slack', 'CB'))
        store.put_session(source)
        first, box, token = native(store, source, '51.000001', actor='U1')
        routes = Routes(tmp_path/'routes', {('slack', c): {'workspace': str(tmp_path)} for c in ('CA', 'CB')})
        wire = SlackWire(tmp_path)
        surface = SimpleNamespace(template=lambda address: replace(target, target=address),
                                  transfer_thread=lambda address: replace(target, target=address))
        bindings = RouteBindings(store, routes, sources={'slack': surface})
        sv = Delivery(store, {'slack': wire}, session_bindings=bindings)
        async with endpoint(store, sv, routes, token, bindings) as api:
            args = {'target_channel': 'CB', 'destination': 'new_thread'}
            assert (await post(api, **args)).json()['state'] == 'pending'
            second = native(store, source, '52.000001', actor='U1', bind=False)
            assert [i.item_id for i in store.stage_steers(box.turn_id)] == [second]
            store.consumed(box.turn_id, [second])
            await sv.once()
            result = (await post(api, **args)).json()
            assert result['state'] == 'transferred'
            assert (await post(api, **args)).json() == result
        assert len(wire.posts) == 1 and wire.posts[0][0].thread is None
        moved, = store.take_box('new').items
        assert moved.source_context['transferred_from']['item_id'] == first
        assert store.db.execute('SELECT state FROM inbox WHERE item_id=?', (second,)).fetchone()[0] == 'processing'
        assert Egress(store).finish(box.turn_id, TurnResult((Part('text', text='respond to second'),)))


@pytest.mark.asyncio
async def test_unseen_targets_have_identical_response_and_source_may_answer(tmp_path):
    with closing(Store(tmp_path/'core.db')) as store:
        cfg = {'team_id': 'T1', 'owner_user_id': 'U1'}
        source = Session('source', Target('slack', 'CA', '50.000001'), str(tmp_path), config=cfg)
        for session in (source, replace(source, session_id='different-platform', target=Target('qq', '7')),
                        replace(source, session_id='invisible', target=Target('slack', 'CB', '60.000001'))):
            store.put_session(session)
        _, box, token = native(store, source, '51.000001', actor='U1')
        routes = Routes(tmp_path/'routes', {('slack', c): {'workspace': str(tmp_path)} for c in ('CA', 'CB')})
        wire = SlackWire(tmp_path)
        wire.audiences['CB'] = ['U2']
        async with endpoint(store, Delivery(store, {'slack': wire}), routes, token) as api:
            results = [await post(api, target_session_id=sid) for sid in ('absent', 'different-platform', 'invisible')]
        assert [(r.status_code, r.content) for r in results] == [
            (409, b'{"detail":{"code":"transfer_target_unavailable"}}')] * 3
        assert not wire.posts and not store.db.execute('SELECT 1 FROM deliveries').fetchone()
        assert Egress(store).finish(box.turn_id, TurnResult((Part('text', text='local response'),)))


@pytest.mark.asyncio
async def test_equal_audience_channel_root_receipt_replies_under_original(tmp_path):
    with closing(Store(tmp_path/'core.db')) as store:
        cfg = {'team_id': 'T1', 'owner_user_id': 'U1'}
        source = Session('source', Target('slack', 'CA'), str(tmp_path), config=cfg)
        dest = replace(source, session_id='dest', target=Target('slack', 'CB', '60.000001'))
        store.put_session(source)
        store.put_session(dest)
        _, _, token = native(store, source, '51.000001', actor='U1')
        routes = Routes(tmp_path/'routes', {('slack', c): {'workspace': str(tmp_path)} for c in ('CA', 'CB')})
        wire = SlackWire(tmp_path)
        delivery = Delivery(store, {'slack': wire})
        async with endpoint(store, delivery, routes, token) as api:
            result = await post(api, target_session_id='dest')
        assert result.json()['state'] == 'transferred'
        await delivery.once()
        assert wire.posts[0][0] == Target('slack', 'CA', '51.000001')
        assert 'archives/CB/' in wire.posts[0][1].text
