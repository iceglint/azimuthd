"""Outcome-oriented native task scenarios; only the IM wire and model are scripted."""
from pathlib import Path
import json

import pytest

from azimuthd.core.custody.outbox import Egress
from azimuthd.core.edge.ports.contracts import Part, TurnResult
from im_protocol_fixture import wire
from task_api_fixture import slack_task_host


@pytest.mark.parametrize('shared_scope,labels', [
    pytest.param(None, ('first', 'second', 'third'), id='private'),
    pytest.param('C1', ('first', 'second', 'third'), id='shared-router'),
    pytest.param('CWORK', ('readiness',), id='shared-router-listed-worker'),
])
async def test_child_results_resume_the_original_thread_once_after_retry_and_reopen(
    slack_task_host, wire, tmp_path, shared_scope, labels,
):
    """Show one joined reply after a single background check or all three finish.

    Dispatch retry must recover the same branch without a duplicate run.
    The parent's wait and completed members must survive a host reopen.
    On a shared router, listing the private worker must not change the
    audience; leaving it unlisted must not block the authorized Owner.
    """
    import asyncio
    from azimuthd.core.host.composition.worker_dispatch import Dispatcher

    shared = shared_scope is not None
    single = len(labels) == 1
    url, audience = wire
    original = '18.000001'
    request = 'Check readiness in the background' if single else 'Check three items'
    audience['slack_parents'] = [{'channel': 'C1', 'ts': original, 'text': request}]
    child_channel = 'CWORK' if shared else 'C1'
    channels = None
    confidential = 'child evidence only'
    if shared:
        router, lab = tmp_path / 'router', tmp_path / 'lab'
        router.mkdir()
        lab.mkdir()
        (lab / 'checklist').write_text(confidential)
        channels = {
            'C1': {'workspace': str(router), 'semi_public': True, 'access': 'semi_public',
                   'sandbox': 'workspace-write', 'exposure': {'allowed_c2c_fields': [f'slack:{shared_scope}']}},
            child_channel: {'workspace': str(lab), 'access': 'private'},
        }
    async with slack_task_host(url, channels=channels, max_attempts=1) as host:
        parent = await host.receive('C1', original, request)
        box = host.store.take_box(parent.session_id)
        host.store.consumed(box.turn_id, [i.item_id for i in box.items])
        async with host.client(parent, box.turn_id) as api:
            ids = []
            for label in labels:
                sent = await api.post('/v1/send', json={
                    'request_key': label, 'mode': 'c2c', 'destination': 'new_thread',
                    'completion': 'events', 'target': {'platform': 'slack', 'channel': child_channel},
                    'parts': [{'kind': 'text', 'text': label}],
                })
                assert sent.status_code == 202, sent.text
                ids.append(sent.json()['delivery_id'])
            audience['reject_next_slack_post'] = True
            while await host.delivery.once():
                pass
            rows = [(await api.get('/v1/status/' + did)).json() for did in ids]
            failed, = [row for row in rows if row['state'] != 'delivered']
            assert failed['state'] == 'delivery_failed' and failed['target_item'] is None, failed
            retried = await api.post('/v1/retry/' + failed['delivery_id'])
            assert retried.status_code == 202 and retried.json()['delivery_id'] == failed['delivery_id'], retried.text
            while await host.delivery.once():
                pass
            rows = [(await api.get('/v1/status/' + did)).json() for did in ids]
            assert all(row['state'] == 'delivered' and row['run_id'] for row in rows), rows
            assert len({row['run_id'] for row in rows}) == len(labels)
            assert len({post['ts'] for post in audience['slack'] if not post['thread_ts']}) == len(labels)
            if shared:
                assert not [post for post in audience['slack'] if post['channel'] == 'C1']
            members = [dict(types=['session.settled', 'session.failed'], source='cortex',
                            subject=row['child_session_id'], run_id=row['run_id']) for row in rows]
            wait = await api.post('/v1/subscriptions', json=dict(
                combinator='all', wait_mode='blocking', wait_key='checks', members=members))
            assert wait.status_code == 201, wait.text
            assert (await api.get('/v1/events/capabilities')).json()['event_completion'] == 1
            assert wait.json()['remaining_count'] == len(labels)
            if not shared:  # Private tree inspection is not needed to consume a projected shared result.
                tree = await api.get('/v1/events/tree', params={'root_run_id': wait.json()['run_id']})
                assert tree.status_code == 200 and tree.json()['waits'][0]['pending'] == len(labels), tree.text
                assert {m['run_id'] for m in tree.json()['waits'][0]['members']} == {r['run_id'] for r in rows}
                assert (await api.get('/v1/events/tree',
                                      params={'root_run_id': 'no-ordinary-test-run'})).status_code == 404
        Egress(host.store).finish(box.turn_id, TurnResult(disposition='no_reply'))

        def finish_child(store, index, answer):
            sid = rows[index]['child_session_id']
            session = store.session(sid)
            assert session.target.channel == child_channel
            child = store.take_box(sid)
            assert store.active_turn(sid)['run_id'] == rows[index]['run_id']
            assert labels[index] in [part.text for item in child.items for part in item.parts]
            if shared:
                evidence = Path(session.workspace) / 'checklist'
                assert evidence.read_text() == confidential
                answer = evidence.read_text() + ': ' + answer
            store.consumed(child.turn_id, [item.item_id for item in child.items])
            Egress(store).finish(child.turn_id, TurnResult((Part('text', text=answer),)))

        if not single:
            finish_child(host.store, 2, 'third: clear')
        host.store.settle_due_events()
        while await host.delivery.once():
            pass
        assert host.store.take_box(parent.session_id) is None
        if shared:
            assert not [post for post in audience['slack'] if post['channel'] == 'C1']

    async with slack_task_host(url, channels=channels) as host:
        assert host.store.take_box(parent.session_id) is None
        if single:
            finish_child(host.store, 0, 'readiness: clear')
        else:
            finish_child(host.store, 0, 'first: clear')
            host.store.settle_due_events()
            assert host.store.take_box(parent.session_id) is None
            finish_child(host.store, 1, 'second: review')

        # The model boundary is scripted, not a claim about model reasoning.
        # Let the real dispatcher take the automatic Inbox item after reopen.
        turns = []

        class Worker:
            busy = False

            async def refresh(self):
                pass

        class ScriptedWorkers:
            async def acquire(self, session, **options):
                return Worker()

            async def run(self, session, payload, *, submitted, **options):
                submitted.set()
                resumed = payload['box']
                turns.append(session.session_id)
                event, = resumed['items']
                payload = event['parts'][0]['text']
                facts = json.loads(payload)
                if shared:
                    assert all(secret not in payload for secret in (confidential, 'read_ref', child_channel))
                    assert len(facts['settled']) == len(labels) and not facts['pending']
                    assert all(fact['type'] == 'session.settled' for fact in facts['settled'])
                    answer = 'The check is complete.' if single else 'Three checks finished.'
                else:
                    answers = {item['payload']['summary'] for item in facts['settled']}
                    assert answers == {'first: clear', 'second: review', 'third: clear'}, answers
                    answer = 'Checks finished: ' + '; '.join(sorted(answers))
                host.store.consumed(resumed['turn_id'], [event['item_id']])
                Egress(host.store).finish(resumed['turn_id'], TurnResult((
                    Part('text', text=answer),)))

            async def retire_idle(self):
                pass

        dispatcher = Dispatcher(host.store, ScriptedWorkers())
        for _ in range(2):
            await dispatcher.tick()
            await asyncio.gather(*dispatcher.jobs.values())
            host.store.settle_due_events()
        while await host.delivery.once():
            pass
        replies = [m for m in audience['slack'] if
                   (m['channel'] == 'C1' if shared else m.get('thread_ts') == original)]
        assert turns == [parent.session_id]
        expected = ('The check is complete.' if single else 'Three checks finished.' if shared else
                    'Checks finished: first: clear; second: review; third: clear')
        assert [(m['channel'], m['thread_ts'], m['text']) for m in replies] == [('C1', original, expected)]
        assert host.store.take_box(parent.session_id) is None
        # E1 event-mode fanout has no parallel legacy watcher or routine
        # C2C callback, including one staged but not yet visible at the wire.
        assert not host.store.db.execute(
            'SELECT 1 FROM wakeups WHERE session_id=?', (parent.session_id,),
        ).fetchone()
        c2c_ids = {row['delivery_id'] for row in host.store.db.execute(
            "SELECT delivery_id FROM deliveries WHERE mode='c2c'"
        )}
        assert c2c_ids == set(ids)


async def owner_review_scenario(slack_task_host, wire, tmp_path, *, shared, actor, scoped_targets=None):
    """Read a private checklist in the private worker; return only its verdict."""
    review = tmp_path / 'private-workspace'
    review.mkdir()
    (review / 'checklist').write_text('private-checklist-row: ready')
    source = 'CREVIEW' if shared else 'CPERSONAL'
    root = '31.000001'
    routes = {'CWORK': {'workspace': str(review), 'access': 'private'}}
    if shared:
        shared_workspace = tmp_path / 'shared-workspace'
        shared_workspace.mkdir()
        routes[source] = {'workspace': str(shared_workspace), 'access': 'semi_public', 'semi_public': True, 'sandbox': 'workspace-write',
                          'exposure': {'allowed_c2c_fields': scoped_targets or ['slack:CWORK']}}
    url, audience = wire
    request = 'Check the private checklist; report only whether it is ready.'
    audience['slack_parents'] = [{'channel': source, 'ts': root, 'text': request}]
    async with slack_task_host(url, channels=routes) as host:
        router = await host.receive(source, root, request, actor=actor)
        router_box = host.store.take_box(router.session_id)
        host.store.consumed(router_box.turn_id, [i.item_id for i in router_box.items])
        async with host.client(router, router_box.turn_id) as router_api:
            begun = await router_api.post('/v1/send', json={
                'request_key': 'review', 'mode': 'c2c', 'destination': 'new_thread',
                'target': {'platform': 'slack', 'channel': 'CWORK'},
                'parts': [{'kind': 'text', 'text': request}],
            })
            if actor != 'U1':
                assert begun.status_code == 403, begun.text
                assert not await host.delivery.once()
                assert not audience['slack']
                return
            assert begun.status_code == 202, begun.text
            while await host.delivery.once():
                pass
            status = (await router_api.get('/v1/status/' + begun.json()['delivery_id'])).json()
            assert status['state'] == 'delivered' and status['target_item'], status
            entry = host.store.db.execute('SELECT session_id FROM inbox WHERE item_id=?',
                                          (status['target_item'],)).fetchone()
            worker = host.store.session(entry['session_id'])
            assert worker.target.channel == 'CWORK'
            if shared:
                assert not Path(worker.workspace).is_relative_to(Path(router.workspace))
            job = host.store.take_box(worker.session_id)
            assert request in [part.text for item in job.items for part in item.parts]
            # Scripted executor stands in for a model/tool decision; the file
            # and workspace selection are real. Never propagate the raw row.
            raw = (Path(worker.workspace) / 'checklist').read_text()
            verdict = 'Checklist ready.' if raw.endswith(': ready') else 'Checklist needs review.'
            target = {'platform': 'slack', 'channel': source, 'thread': root}
            async with host.client(worker, job.turn_id) as worker_api:
                if shared:
                    bypass = await worker_api.post('/v1/send', json={
                        'mode': 'display', 'request_key': 'bypass-router', 'target': target,
                        'parts': [{'kind': 'text', 'text': raw}],
                    })
                    assert bypass.status_code == 403, bypass.text
                back = await worker_api.post('/v1/send', json={
                    'mode': 'c2c', 'request_key': 'return-review', 'target': target,
                    'parts': [{'kind': 'text', 'text': verdict}],
                })
                assert back.status_code == 202, back.text
                while await host.delivery.once():
                    pass
                returned = (await worker_api.get('/v1/status/' + back.json()['delivery_id'])).json()
                assert returned['state'] == 'delivered' and returned['target_item'], returned
            Egress(host.store).finish(router_box.turn_id, TurnResult(disposition='no_reply'))
        received = host.store.take_box(router.session_id)
        assert verdict in [part.text for item in received.items for part in item.parts]
        if shared:
            assert [m for m in audience['slack'] if m['channel'] == source] == []
        host.store.consumed(received.turn_id, [i.item_id for i in received.items])
        Egress(host.store).finish(received.turn_id, TurnResult((Part('text', text=verdict),)))
        while await host.delivery.once():
            pass
        visible = [m for m in audience['slack'] if m['channel'] == source]
        assert visible and [(m['thread_ts'], m['text']) for m in visible
                            if m['text'] == 'Checklist ready.'][-1:] == [(root, 'Checklist ready.')]
        assert all(m['thread_ts'] == root and 'private-checklist-row' not in m['text'] for m in visible)
        if shared:
            assert [m['text'] for m in visible] == ['Checklist ready.']


@pytest.mark.parametrize('shared,actor,scoped_targets', [
    pytest.param(False, 'U1', None, id='private-owner'),
    pytest.param(True, 'U1', None, id='shared-owner'),
    pytest.param(True, 'U1', ['slack:CREVIEW'], id='shared-owner-local-only'),
    pytest.param(True, 'U2', ['slack:CREVIEW'], id='shared-collaborator-local-only'),
    pytest.param(True, 'U2', None, id='shared-collaborator'),
])
async def test_authorized_private_work_returns_only_the_verdict(
    slack_task_host, wire, tmp_path, shared, actor, scoped_targets,
):
    await owner_review_scenario(slack_task_host, wire, tmp_path, shared=shared, actor=actor,
                                scoped_targets=scoped_targets)


async def test_slack_clean_install_keeps_native_text_and_simple_math_readable(slack_task_host, wire, tmp_path):
    """Plain text and simple math do not require optional browser assets."""
    from dataclasses import replace

    url, audience = wire
    root = '61.000001'
    audience['slack_parents'] = [{'channel': 'C1', 'ts': root, 'text': 'Show the transition.'}]
    async with slack_task_host(url) as host:
        session = await host.receive('C1', root, 'Show the transition.')
        host.store.put_session(replace(session, config={**session.config,
            'renderer_enabled': False, 'renderer_runtime_dir': str(tmp_path / 'not-installed'),
        }))
        turn = host.store.take_box(session.session_id)
        host.store.consumed(turn.turn_id, [i.item_id for i in turn.items])
        did = Egress(host.store).finish(turn.turn_id, TurnResult((
            Part('markdown', text=r'在状态 $e$ 下通过 $\rightarrow$ 转移。'),)))
        while await host.delivery.once():
            pass
        assert host.store.delivery(did)['state'] == 'delivered'
    assert not audience['files']
    assert [(m['channel'], m['thread_ts'], m['text']) for m in audience['slack']] == [
        ('C1', root, '在状态 `e` 下通过 → 转移。')]
