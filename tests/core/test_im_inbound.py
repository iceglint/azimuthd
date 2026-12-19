"""Shared IM custody preserves raw archive text and normalized admitted parts."""
import json

import pytest

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store


@pytest.mark.asyncio
async def test_slack_untriggered_authorized_input_is_archived_without_turn(tmp_path):
    from types import SimpleNamespace
    from azimuthd.surfaces.slack.source.ingress import SlackIngress

    store = Store(tmp_path / 'core.sqlite3')
    store.plugin_config = {'providers': {'slack': {'owner_user_id': 'example-owner'}}}
    bindings = SimpleNamespace(
        route_policy=lambda *_args, **_kwargs: ({'scope': 'thread'}, 'mention', True),
        template=lambda target: Session('example-template', target, str(tmp_path)),
    )
    ingress = SlackIngress(store, bindings, config={
        'team_id': 'example-team', 'bot_user_id': 'example-bot', 'owner_user_id': 'example-owner',
        'channel_id': 'example-channel',
    })
    payload = {'team_id': 'example-team', 'event_id': 'event-1', 'event': {
        'type': 'message', 'channel_type': 'channel', 'channel': 'example-channel',
        'user': 'example-owner', 'ts': '1.0', 'text': 'quiet archival message',
    }}
    try:
        assert await ingress.receive(payload) is None
        assert ingress.inbound._archive(Target('slack', 'example-channel')).reader().read('1.0')['body'] == 'quiet archival message'
        assert store.db.execute('SELECT count(*) FROM inbox').fetchone()[0] == 0
        assert store.db.execute('SELECT count(*) FROM sessions').fetchone()[0] == 0
        payload['event'] = {**payload['event'], 'user': 'unadmitted-user', 'ts': '2.0'}
        assert await ingress.receive(payload) is None
        assert ingress.inbound._archive(Target('slack', 'example-channel')).reader().read('2.0') is None
    finally:
        store.close()

@pytest.mark.asyncio
@pytest.mark.parametrize('memory', [False, True])
async def test_shared_inbound_archives_original_and_admits_normalized_text_once(tmp_path, memory):
    from azimuthd.core.host.composition.ingress import Ingress
    from azimuthd.im.interaction.archive import Archive, ArchiveEvent
    from azimuthd.im.interaction.inbound import Inbound

    store = Store(':memory:' if memory else tmp_path / 'core.sqlite3')
    session = Session('example:room', Target('example', 'room'), str(tmp_path))
    core = Ingress(store, lambda *_: session)
    inbound = Inbound.for_store(core, store)
    event = ArchiveEvent('native:1', '1', 'message_new', '@assistant original')
    try:
        item = await inbound.receive(session.target, event, actor='human', admission={},
                                     text='', parts=(Part('text', text='original'),))
        replay = await inbound.receive(session.target, event, actor='human', admission={},
                                       text='', parts=(Part('text', text='original'),))
        assert item == replay == inbound.existing('native:1')['item_id']
        parts = json.loads(store.db.execute('SELECT parts FROM inbox').fetchone()[0])
        assert tuple(Part.from_dict(part) for part in parts) == (Part('text', text='original'),)
        assert inbound._archive(session.target).reader().read('1')['body'] == '@assistant original'
    finally:
        store.close()
