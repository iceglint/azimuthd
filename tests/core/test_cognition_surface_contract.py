"""Consumer contracts for durable QA retrieval and display-only milestones."""
import json
from pathlib import Path


from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.edge.ports.contracts import Part, TurnResult
from azimuthd.core.events.bus.routing import publish
from azimuthd.core.events.bus.subscriptions import change
from azimuthd.surfaces.slack.transport.provider import SlackHTTP, SlackProvider
from azimuthd.tools.history.cli import main as history
from azimuthd.tools.history.project import project
from im_protocol_fixture import wire


def test_query_recovers_a_settled_exchange_after_reopen(runtime_ledger, capsys):
    store = runtime_ledger.open()
    db = runtime_ledger.root / 'qa.sqlite3'
    question = '怎样保留蓝鲸档案？'
    answer = '蓝鲸档案在纸本目录里。'
    for room, text in [('C1', question), ('C2', '无关的蓝鲸故事')]:
        session = runtime_ledger.session(store, room, 'slack', room, '100.000001')
        item = runtime_ledger.owner_input(store, session.session_id, text)
        box = store.take_box(session.session_id)
        store.consumed(box.turn_id, [item])
        delivery = Egress(store).finish(box.turn_id, TurnResult((Part('text', text=answer),)))
        store.set_delivery(delivery, 'delivered')
    core_path = Path(store.path)
    store.close()
    project(core_path, db)
    project(core_path, db)  # replay must not duplicate public retrieval results
    assert history(['--db', str(db), 'query', '蓝鲸', '--channel', 'C1', '--human-only']) == 0
    found = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert sorted((row['kind'], row['text']) for row in found) == [
        ('final', answer), ('user', question),
    ]


async def test_milestone_push_merges_to_one_post_without_waking_a_model(runtime_ledger, wire):
    url, captured = wire
    captured["slack_parents"] = [{"channel": "C1", "ts": "100.000001", "text": "Release thread"}]
    store = runtime_ledger.open()
    session = runtime_ledger.session(store, 'reader', 'slack', 'C1', '100.000001')
    change(store, session, session, {'type': 'mission.milestone', 'sink': 'surface_display', 'coalesce': 'merge'})
    for key, summary in [('1', 'first checkpoint'), ('2', 'second checkpoint'), ('2', 'second checkpoint')]:
        publish(store, source='build', event_id=key, type='mission.milestone', subject='job',
                payload={'title': 'Release', 'summary': summary})
    delivery = Delivery(store, {'slack': SlackProvider(SlackHTTP(base_url=url))})
    try:
        await delivery.once()
    finally:
        await delivery.close()
    post, = captured['slack']
    assert (post['channel'], post['thread_ts']) == ('C1', '100.000001')
    assert 'first checkpoint' in post['text'] and post['text'].count('second checkpoint') == 1
    assert store.take_box(session.session_id) is None
