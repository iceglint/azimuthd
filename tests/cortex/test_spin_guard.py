from dataclasses import asdict
import json
import time
from types import SimpleNamespace

import pytest

from cortex.contracts import Part, Session, Target
from cortex.inspect_cli import _sessions
from cortex.live_policy import LivePolicy, PolicyWriter
from cortex.policy_cli import behavior_rollback
from cortex.spin_guard import SpinGuard, SpinMonitor, projection
from cortex.store import Store
from cortex.turn_pipeline import run
from cortex.wakeups import WakeupSupervisor, arm_wakeup
from cortex_harness import CodexHarness, FallbackHarness
from cortex_harness.spin import NativeSamples, tool
from harness_test_support import discard, session


FAIL = tool('check', True, 'same failure')


def test_long_progress_and_non_destructive_default():
    g = SpinGuard()
    for i in range(500):
        g.feed({'tokens': 950, 'window': 1000, 'total': i}, {})
        assert not g.feed(tool('build', i % 8 == 0, str(i)), {})
    assert g.metrics.step_count == 500
    assert g.metrics.spin_state == 'healthy'
    actions = []
    for i in range(100):
        action = g.feed(FAIL, {})
        if action == 'steer':
            g.steered()
        actions.append(action)
    assert actions.count('steer') == 1 and 'warn' in actions and 'interrupt' not in actions
    for mode in ('observe', 'off'):
        assert not any(g.feed(FAIL, {'mode': mode}) for _ in range(30))


@pytest.mark.asyncio
async def test_degrade_without_steer():
    monitor = SpinMonitor('turn', Target('test', 'channel'), None)
    await monitor.observe(object(), [FAIL] * 8)
    assert monitor.guard.snapshot()['spin_state'] == 'spinning'
    assert not monitor.guard.accepted


def test_rollout_incremental_and_turn_scoped(tmp_path):
    path = tmp_path/'rollout'
    path.write_text('old data\n')
    native = NativeSamples(path)
    def row(kind, **data):
        return json.dumps({'type': 'event_msg' if kind == 'task_started' else 'response_item',
                           'payload': dict(type=kind, **data)}) + '\n'
    call = row('custom_tool_call', call_id='one', name='exec', input='secret')
    out = row('custom_tool_call_output', call_id='one', output=[
        {'text': '{"exit_code":0}'}, {'text': '{"value":{"exit_code":2}}'}])
    with path.open('a') as f:
        f.write(row('task_started', turn_id='foreign') + call + out +
                row('task_started', turn_id='mine') + call + out[:-1])
    assert not list(native.read('mine', '', {}))
    with path.open('a') as f:
        f.write('\n')
    sample, = native.read('mine', '', {})
    assert sample['failed'] and not sample['exact'] and 'secret' not in str(sample)
    assert not list(native.read('mine', '', {}))


def test_live_policy(tmp_path):
    policy = LivePolicy(tmp_path/'policy')
    store = Store(tmp_path/'core')
    writer = PolicyWriter(policy, store.db)
    monitor = SpinMonitor('turn', Target('test', 'one'), policy)
    writer.publish({}, expected_version=0)
    first = policy.document.read_state()[0]
    writer.publish({'test:one': {'worker_spin_guard': {'mode': 'steer_and_interrupt'}}}, expected_version=1)
    assert monitor.settings()['mode'] == 'steer_and_interrupt'
    assert not SpinMonitor('turn', Target('test', 'two'), policy).settings()
    with pytest.raises(ValueError):
        writer.publish({'test:one': {'worker_spin_guard': {'errors': True}}}, expected_version=2)
    writer.publish_document(lambda prior: json.dumps(behavior_rollback(prior.value, first.value)).encode(),
                            expected_version=2)
    assert not monitor.settings()
    store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('hard,early', [(True, False), (False, False), (True, True)])
async def test_pipeline_native_confirmation_watch_and_custody(tmp_path, hard, early):
    store = Store(tmp_path/'core')
    policy = LivePolicy(tmp_path/'policy')
    writer = PolicyWriter(policy, store.db)
    writer.publish({}, expected_version=0)
    current = session(str(tmp_path), core_db=str(store.path), tool_reuse_guard=False,
                      context_rebuild={'enabled': False}, c2c_parent_session_id='parent')
    store.put_session(current)
    store.put_session(Session('parent', Target('slack', 'private', 'parent'), str(tmp_path), 'codex'))
    store.ingest('s', 'first', (Part('text', text='begin'),))
    box = store.take_box('s')
    now = time.time()
    arm_wakeup(store, 'parent', request_key='patrol', kind='child_session',
               spec={'watch_session': 's', 'eta_seconds': 600, 'poll_seconds': 2}, now=now)
    sup = WakeupSupervisor(store)
    calls = []

    class Server:
        def __init__(self, *a, **kw):
            self.events = []
        async def start(self): pass
        async def initialize(self): pass
        async def close(self): pass

        def add(self, method, **params):
            self.events.append(dict(method=method, params=dict(threadId='native', turnId='turn', **params)))

        async def request(self, method, params, **kw):
            calls.append(method)
            if method == 'thread/start':
                return {'thread': {'id': 'native'}}
            if method == 'turn/start':
                self.add('item/completed', item=dict(type='userMessage', id='a', clientId=params['clientUserMessageId']))
                if early:
                    for i in range(24):
                        self.add('item/started', item=dict(type='commandExecution', id=str(i), command='check'))
                for i in range(24):
                    if not early:
                        self.add('item/started', item=dict(type='commandExecution', id=str(i), command='check'))
                    self.add('item/completed', item=dict(type='commandExecution', id=str(i), command='check',
                                                         exitCode=1, status='failed', aggregatedOutput='same failure'))
                return {'turn': {'id': 'turn'}}
            if method == 'turn/steer':
                assert '[spin-guard]' in params['input'][0]['text']
                self.events.insert(0, dict(method='item/completed', params=dict(threadId='native', turnId='turn',
                    item=dict(type='userMessage', id='b', clientId=params['clientUserMessageId']))))
            if method == 'turn/interrupt':
                self.events.clear()
                self.add('turn/completed', turn=dict(id='turn', status='interrupted'))
            return {}

        async def next_notification(self, **kw):
            if len(self.events) == (14 if early else 28):
                await sup.once(now=now+4)
                await sup.once(now=now+7)
                row, = _sessions(store.db, 'slack', 'private')
                assert row['worker_spin_guard']['spin_state'] == 'spinning'
                if hard:
                    writer.publish({'slack:private': {'worker_spin_guard': {'mode': 'steer_and_interrupt'}}},
                                   expected_version=1)
                store.ingest('s', 'later', (Part('text', text='next'),))
            if not self.events:
                self.add('turn/completed', turn=dict(id='turn', status='completed', items=[
                    dict(type='agentMessage', text='done', id='last')]))
            return self.events.pop(0)

    harness = FallbackHarness(current, factories={'codex': lambda: CodexHarness(server_factory=Server)})
    worker = SimpleNamespace(config={'live_policy_file': str(policy.path)}, store=store, session=current,
                             harness=harness, memory=SimpleNamespace(active=False), interrupting=set(), execution=None)
    try:
        result = await run(worker, {'box': asdict(box)}, discard)
        await sup.once(now=now+10)
        rows = store.db.execute("SELECT source_key FROM inbox WHERE session_id='parent'").fetchall()
        assert sum('child_spin_warning' in r[0] for r in rows) == 1
        assert calls.count('turn/steer') == 1 and calls.count('turn/interrupt') == int(hard and not early)
        if hard and not early:
            turn = dict(store.db.execute('SELECT * FROM turns WHERE turn_id=?', (box.turn_id,)).fetchone())
            assert turn['state'] == projection(turn)['spin_state'] == 'interrupted'
            assert 'spin_guard_repeated_failure' in turn['result']
            assert any('child_spin_interrupted' in r[0] for r in rows)
            assert store.take_box('s').items[0].parts[0].text == 'next'
        else:
            assert result['parts'][0]['text'] == 'done'
    finally:
        await harness.close()
        store.close()


@pytest.mark.parametrize('scope', ['global', 'platform', 'target'])
def test_explicit_target_required(tmp_path, scope):
    policy = LivePolicy(tmp_path/'policy', platforms=('slack',))
    block = {'worker_spin_guard': {'mode': 'steer_and_interrupt', 'errors': 7}}
    doc = dict(version=1, groups={})
    if scope == 'global':
        doc['defaults'] = block
    elif scope == 'platform':
        doc['platforms'] = {'slack': block}
    else:
        doc['groups']['slack:room'] = block
    policy.document.publish(lambda prior: json.dumps(doc).encode(), expected_version=0)
    monitor = SpinMonitor('turn', Target('slack', 'room'), policy)
    assert monitor.settings() == {'mode': 'steer_and_interrupt' if scope == 'target' else 'steer', 'errors': 7}
    policy.path.write_text('{')
    assert monitor.settings()['mode'] == 'steer'


@pytest.mark.asyncio
async def test_mixed_batch_does_not_spend_nudge():
    calls = []
    async def control(turn, action, text, current):
        calls.append(action)
        return True
    monitor = SpinMonitor('turn', Target('test', 'channel'), None)
    driver = SimpleNamespace(spin_control=control)
    await monitor.observe(driver, [FAIL]*4 + [tool('build', False, 'success')])
    assert not calls
    await monitor.observe(driver, [FAIL]*4)
    await monitor.observe(driver, [FAIL]*4)
    assert calls == ['steer']


def test_rollout_completed_after_receipt_needs_matching_native_start(tmp_path):
    path = tmp_path/'rollout'
    native = NativeSamples(path)
    for key, receipt in [('early', None), ('late', 'notice')]:
        params = dict(turnId='mine', item=dict(id=key, type='commandExecution'))
        assert not list(native.read('mine', 'item/started', params, receipt))
    with path.open('w') as f:
        print(json.dumps(dict(type='event_msg', payload=dict(type='task_started', turn_id='mine'))), file=f)
        for key in ['early', 'missing', 'late']:
            for p in (dict(type='function_call', call_id=key, name='exec_command', arguments='{"cmd":"check"}'),
                      dict(type='function_call_output', call_id=key,
                           output='Wall time: 1 seconds\nProcess exited with code 1\nOutput:\nerror')):
                print(json.dumps(dict(type='response_item', payload=p)), file=f)
    batch = list(native.read('mine', 'item/completed', {}, 'notice'))
    assert all(s['failed'] for s in batch)
    assert [s['exact'] for s in batch] == [False, False, True]
