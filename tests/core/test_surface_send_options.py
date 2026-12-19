import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.host.composition.ledger import Store


def _slack_send_lease(store, session):
    store.plugin_config = {'providers': {'slack': {'owner_user_id': 'U1'}}}
    store.put_session(session)
    store.ingest(session.session_id, 'native-options', (Part('text', text='send options'),), actor='U1')
    return store.issue_lease(session.session_id, store.take_box(session.session_id).turn_id)


def test_surface_preserves_v042_positional_constructor_and_reference_contract():
    from azimuthd.core.edge.ports.contracts import Reference
    from azimuthd.core.custody.outbox.audience import Reference as LegacyReference
    from azimuthd.core.edge.ports.platform_registry import PlatformAdapter, SurfaceAdapter

    validate, bind = object(), object()
    adapter = PlatformAdapter('example', validate, bind)
    assert isinstance(adapter, SurfaceAdapter)
    assert adapter.validate_routes is validate
    assert adapter.bind_root is bind
    assert LegacyReference is Reference


@pytest.mark.asyncio
async def test_prepared_markdown_image_retains_implicit_reply_suppression(tmp_path):
    class Provider:
        async def send(self, target, part, key, receipt, checkpoint):
            assert 'reply_to_message_id' not in receipt
            return {'confirmed': True, 'message_id': key}

    store = Store(tmp_path / 'core.sqlite3')
    target = Target('qq', '12', '34')
    store.put_session(Session('source', target, str(tmp_path)))
    image = tmp_path / '.qq-image-delivery' / 'page.png'
    image.parent.mkdir()
    image.write_bytes(b'prepared')
    try:
        identifier = Egress(store).send(
            'source', 'prepared-card', target, (Part('image', path=str(image)),), prepared=True,
            request={'reply_to_message_id': '34', 'implicit_reply_to': True})
        await Delivery(store, {'qq': Provider()}).once()
        assert store.delivery(identifier)['state'] == 'delivered'
    finally:
        store.close()


@pytest.mark.asyncio
async def test_foreign_legacy_send_option_is_rejected_before_delivery_admission(tmp_path):
    store = Store(tmp_path / 'core.sqlite3')
    session = Session('slack:C1', Target('slack', 'C1'), str(tmp_path))
    token = _slack_send_lease(store, session)
    app = create_app(store, Delivery(store, {}), run_delivery=False)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url='http://test',
        ) as client:
            response = await client.post(
                '/v1/send',
                headers={'X-Azimuth-Task': token},
                json={
                    'request_key': 'foreign-qq-forward',
                    'qq_forward': True,
                    'parts': [{'kind': 'text', 'text': 'must not be admitted'}],
                },
            )

        assert response.status_code == 422
        assert response.json()['detail']['code'] == 'qq_forward_requires_qq_target'
        assert store.db.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0] == 0
    finally:
        store.close()


@pytest.mark.asyncio
async def test_send_keeps_legacy_extra_fields_and_inactive_foreign_option_compatible(tmp_path):
    store = Store(tmp_path / 'core.sqlite3')
    session = Session('slack:C1', Target('slack', 'C1'), str(tmp_path))
    token = _slack_send_lease(store, session)
    app = create_app(store, Delivery(store, {}), run_delivery=False)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url='http://test',
        ) as client:
            response = await client.post(
                '/v1/send',
                headers={'X-Azimuth-Task': token},
                json={
                    'request_key': 'legacy-extension',
                    'qq_forward': False,
                    'legacy_extension_hint': 'kept-compatible',
                    'parts': [{'kind': 'text', 'text': 'accepted'}],
                },
            )

        assert response.status_code == 202, response.text
        assert store.db.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0] == 1
    finally:
        store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(('kind', 'config', 'message_id', 'expected'), [
    ('user', {}, '-1000002', '-1000002'),
    ('user', {'reply_to_message_id': None}, '1000003', '1000003'),
    ('user', {'reply_to_message_id': '1000001'}, 'not-a-qq-id', None),
    ('user', {'reply_to_message_id': '1000001'}, None, None),
    ('automatic', {'reply_to_message_id': '1000001'}, '1000003', None),
    ('legacy-scheduled-user', {}, '1000003', None),
    ('c2c', {'reply_to_message_id': '1000001'}, '1000003', None),
    ('observation', {'observation': True, 'native_binding_authority': 'cortex'}, '1000003', None),
])
async def test_same_turn_display_and_native_final_share_reply_anchor(tmp_path, kind, config,
                                                                  message_id, expected):
    import json

    from azimuthd.core.edge.ports.contracts import TurnResult

    store = Store(tmp_path / 'core.sqlite3')
    target = Target('qq', '100000011', '1000001')
    store.plugin_config = {'providers': {'qq': {'owner_user_id': '70001'}}}
    session = Session('qq:100000011:s:1000001', target, str(tmp_path), config=config)
    try:
        store.put_session(session)
        # The old thread root and another turn's valid inbox input are not candidates.
        old_item = store.ingest(session.session_id, 'old', (Part('text', text='old root'),),
                                source_context={'source_message_id': target.thread}, kind='user', actor='70001')
        old_box = store.take_box(session.session_id)
        store.consumed(old_box.turn_id, (old_item,))
        Egress(store).finish(old_box.turn_id, TurnResult())
        source_context = {'source_message_id': message_id}
        if kind == 'legacy-scheduled-user':
            source_context['origin'] = 'scheduled'
            kind = 'user'
        item_id = store.ingest(session.session_id, 'next', (Part('text', text='current'),), kind=kind,
                               source_context=source_context, actor='70001' if kind == 'user' else None)
        box = store.take_box(session.session_id)
        token = store.issue_lease(session.session_id, box.turn_id)
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                     headers={'X-Azimuth-Task': token}) as client:
            for key in ('before-consumption', 'after-consumption'):
                response = await client.post('/v1/send', json={
                    'request_key': key, 'parts': [{'kind': 'text', 'text': key}]})
                assert response.status_code == 202, response.text
                request = json.loads(store.delivery(response.json()['delivery_id'])['request'])
                assert request.get('reply_to_message_id') == expected
                assert bool(request.get('implicit_reply_to')) == bool(expected)
                store.consumed(box.turn_id, (item_id,))
        did = Egress(store).finish(box.turn_id, TurnResult((Part('text', text='final'),)))
        assert json.loads(store.delivery(did)['request']).get('reply_to_message_id') == expected
    finally:
        store.close()


@pytest.mark.asyncio
async def test_qq_send_retry_keeps_first_quote_then_final_follows_consumed_steer(tmp_path):
    import json

    from azimuthd.core.edge.ports.contracts import TurnResult
    from azimuthd.core.host.lifecycle.maintenance import Maintenance
    from route_test_support import install_routes

    sent = []

    class Provider:
        async def send(self, target, part, key, receipt, checkpoint):
            sent.append((target.channel, part.text, receipt.get('reply_to_message_id')))
            return {**receipt, 'confirmed': True, 'message_id': str(len(sent))}

    store = Store(tmp_path / 'core.sqlite3')
    target = Target('qq', '100000011', '1000001')
    session = Session('qq:100000011:s:1000001', target, str(tmp_path), config={'qq_owner_user_id': '70001'})
    store.plugin_config = {'qq_owner_user_id': '70001'}
    install_routes(store, tmp_path, qq={
        channel: {'workspace': str(tmp_path), 'access': 'private'}
        for channel in (target.channel, '202')
    })
    delivery = Delivery(store, {'qq': Provider()})
    try:
        store.put_session(session)
        first = store.ingest(session.session_id, 'new', (Part('text', text='new'),), kind='user', actor='70001',
                             source_context={'source_message_id': '-1000002'})
        box = store.take_box(session.session_id)
        store.consumed(box.turn_id, (first,))
        steer = store.ingest(session.session_id, 'steer', (Part('text', text='steer'),), kind='user', mode='steer', actor='70001',
                             source_context={'source_message_id': '-1000004'})
        assert [i.item_id for i in store.stage_steers(box.turn_id)] == [steer]
        token = store.issue_lease(session.session_id, box.turn_id)
        app = create_app(store, delivery, run_delivery=False)

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                     headers={'X-Azimuth-Task': token}) as client:
            async def post(key, **options):
                response = await client.post('/v1/send', json={
                    'request_key': key, 'parts': [{'kind': 'text', 'text': key}], **options})
                assert response.status_code == 202, response.text
                return response.json()['delivery_id']

            did = await post('split')
            await delivery.once()
            assert sent == [(target.channel, 'split', '-1000002')]
            store.consumed(box.turn_id, (steer,))
            malformed = store.ingest(session.session_id, 'invalid-steer', (Part('text', text='import'),),
                                     kind='user', mode='steer', actor='70001', source_context={'source_message_id': '0'})
            store.stage_steers(box.turn_id)
            store.consumed(box.turn_id, (malformed,))
            assert await post('split') == did

            store.db.execute('UPDATE deliveries SET updated=0 WHERE delivery_id=?', (did,))
            Maintenance(store, grace_seconds=1).once()
            saved = store.delivery(did)
            # QA retains a human display until its owning turn can be projected.
            assert not saved['released'] and json.loads(saved['request'])['implicit_reply_to'] is True
            assert await post('split') == did
            assert sent == [(target.channel, 'split', '-1000002')]

            for options in ({'reply_to_message_id': '-1000002'},
                            {'target': {'platform': 'qq', 'channel': '202'}}):
                conflict = await client.post('/v1/send', json={
                    'request_key': 'split', 'parts': [{'kind': 'text', 'text': 'split'}], **options})
                assert conflict.status_code == 409, conflict.text

            explicit = {'platform': 'qq', 'channel': target.channel, 'thread': target.thread}
            cross_group = {'platform': 'qq', 'channel': '202'}
            await post('explicit-old-root', target=explicit)
            await post('explicit-quote', reply_to_message_id='778899')
            await post('cross-group-poster', target=cross_group)
            await post('cross-group-quote', target={**cross_group, 'thread': '-5566'})
            await post('same-group-poster', target={'platform': 'qq', 'channel': target.channel})
            await post('synthetic-thread', target={**cross_group, 'thread': 'sched-isolated'})
            await post('second-bubble')
        Egress(store).finish(box.turn_id, TurnResult((Part('text', text='final'),)))
        maintenance = Maintenance(store, grace_seconds=1)
        maintenance.once()
        saved = store.delivery(did)
        assert saved['released'] and json.loads(saved['request'])['implicit_reply_to'] is True
        from contextlib import closing
        from azimuthd.tools.history import ro
        with closing(ro(maintenance.qa_path)) as qa:
            preserved = qa.execute('SELECT text FROM qa_events WHERE source_event_key=?',
                                   ('delivery:' + did,)).fetchone()
        assert preserved is not None and preserved['text'] == 'split'
        while await delivery.once():
            pass
        assert sent == [
            (target.channel, 'split', '-1000002'),
            (target.channel, 'explicit-old-root', '1000001'),
            (target.channel, 'explicit-quote', '778899'),
            ('202', 'cross-group-poster', None),
            ('202', 'cross-group-quote', '-5566'),
            (target.channel, 'same-group-poster', None),
            ('202', 'synthetic-thread', None),
            (target.channel, 'second-bubble', '-1000004'),
            (target.channel, 'final', '-1000004'),
        ]
    finally:
        store.close()
