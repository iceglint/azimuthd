from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import threading
import time

import pytest

from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.runtime.sessions.budget import ProcessBudget, SharedBudget, CapacityWait
from azimuthd.core.runtime.sessions.generation import Checkout, DirtyCheckout, UpdateError
from azimuthd.core.runtime.sessions.pool import BusyWorker, WorkerClient, WorkerError, WorkerPool


CORE = Path(__file__).resolve().parents[2] / 'src' / 'azimuthd' / 'core'


def copy_worker_bootstrap(root):
    """Copy the real launcher and its minimal import closure into a test checkout."""
    target = root / 'src' / 'azimuthd' / 'core'
    files = (
        'host/lifecycle/bootstrap.py',
        'runtime/sessions/generation.py',
        'edge/ports/components.py',
        'edge/ports/_compat_selectors.json',
    )
    (target.parent / '__init__.py').parent.mkdir(parents=True, exist_ok=True)
    (target.parent / '__init__.py').touch()
    for relative in files:
        path = target / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        parent = path.parent
        while parent != target.parent:
            (parent / '__init__.py').touch()
            parent = parent.parent
        shutil.copyfile(CORE / relative, path)


FACTORY = '''import asyncio,json,sys,os
class Handler:
 def __init__(self,context,config):
  self.context=context;self.release=asyncio.Event();self.notes=[]
  self.close_gate=asyncio.Event() if config.get('delay_close') else None
  if config.get('startup_noise'): print('x'*200000,file=sys.stderr)
 async def handle(self,method,payload,emit):
  if method=='environment': return {'managed':os.environ.get('CORTEX_MANAGED_EXECUTION'),'arenas':os.environ.get('MALLOC_ARENA_MAX')}
  if method=='release-close': self.close_gate.set();return
  if method=='steer':
   self.notes.append(payload['text']);await emit({'kind':'consumed','item_ids':[payload['id']]});return {'accepted':True}
  if method=='interrupt': self.release.set();return {'consumed':list(self.notes)}
  if method=='run':
   if payload.get('cancel'):raise asyncio.CancelledError()
   await emit({'kind':'started'})
   if payload.get('event_size'):await emit({'kind':'tool_activity','raw_meta':'x'*payload['event_size']})
   if payload.get('wait'):await self.release.wait()
   from sample import late
   from importlib.resources import files
   with self.context.image.helper_argv(sys.executable,'sample.helper') as (argv,fds):
    child=await asyncio.create_subprocess_exec(*argv,pass_fds=fds,stdout=asyncio.subprocess.PIPE)
    output=await child.stdout.read();await child.wait()
   return {'value':late.VALUE,'asset':files('sample').joinpath('prompt.md').read_text(),
           'helper':output.decode().strip(),'native':self.context.session['native_session_id'],'notes':self.notes}
 async def close(self):
  if self.close_gate is not None: await self.close_gate.wait()
'''


@pytest.mark.asyncio
async def test_cancelled_worker_run_replies_and_accepts_next_request(repo):
    root,old,new,state=repo
    pool=WorkerPool(root,state,budget=ProcessBudget())
    try:
        client=await pool.acquire(Session('cancelled',Target('test','isolated'),str(root)),factory='sample.worker:Handler')
        with pytest.raises(WorkerError) as failure:
            await client.request('run',{'cancel':True},timeout=2)
        assert failure.value.error['code']=='interrupted'
        assert not (await client.refresh())['busy']
        assert (await client.request('run',{},timeout=5))['value']=='old'
    finally:
        if 'client' in locals() and client.connected:await client.refresh()
        await pool.close()


async def test_orphan_turn_reattaches_before_replacing_idle_old_generation(repo, monkeypatch):
    from azimuthd.core.edge.ports.contracts import Part, TurnResult
    from azimuthd.core.host.composition.worker_dispatch import Dispatcher
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.host.composition.ledger import Store

    root, old, new, state = repo
    store = Store(state / 'core.db')
    session = Session('orphan', Target('test', 'isolated'), str(root))
    store.put_session(session)
    pool = WorkerPool(root, state, store=store, budget=ProcessBudget())
    factory = 'sample.worker:Handler'
    results = []
    original_run = pool.run

    async def run_and_finish(session, payload, **kwargs):
        result = await original_run(session, payload, **kwargs)
        results.append(result['value'])
        turn = payload['box']
        store.consumed(turn['turn_id'], [item['item_id'] for item in turn['items']])
        Egress(store).finish(turn['turn_id'], TurnResult((), disposition='no_reply'))

    monkeypatch.setattr(pool, 'run', run_and_finish)
    try:
        owner = await pool.acquire(session, factory=factory)
        store.ingest(session.session_id, 'orphaned', (Part('text', text='unknown effects'),))
        box = store.take_box(session.session_id)
        await pool.detach()
        await asyncio.to_thread(pool.checkout.switch, new, expected=old)
        dispatcher = Dispatcher(store, pool, factory=factory)
        await dispatcher.tick()
        assert pool.clients[session.session_id].pid == owner.pid
        assert not store.active_turn(session.session_id)
        assert store.db.execute('SELECT state FROM turns WHERE turn_id=?', (box.turn_id,)).fetchone()[0] == 'unknown'
        assert not results

        item = store.ingest(session.session_id, 'fresh', (Part('text', text='fresh input'),))
        await dispatcher.tick()
        await asyncio.wait_for(dispatcher.jobs[session.session_id], 10)
        assert results == ['new']
        assert store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()[0] == 'completed'
    finally:
        await pool.close(force=True)
        store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('sweep', ['pressure', 'stale_generation'])
async def test_timed_out_close_reconnect_cannot_run_and_reaps_original_owner(repo, monkeypatch, sweep):
    from azimuthd.core.runtime.sessions import pool as pool_module
    from azimuthd.core.host.composition.ledger import Store

    root, old, new, state = repo
    store = Store(state / 'core.db')
    pool = WorkerPool(root, state, store=store, budget=ProcessBudget())
    session = Session('closing', Target('test', 'isolated'), str(root))
    store.put_session(session)
    client = await pool.acquire(session, factory='sample.worker:Handler', config={'delay_close': True})
    observer = await WorkerClient.connect(client.socket_path, client.process, client.generation, client.token,
                                          client.binding, budget=pool.budget)
    try:
        with monkeypatch.context() as mp:
            mp.setattr(pool_module, 'WORKER_RPC_TIMEOUT', .5)
            if sweep == 'pressure':
                assert await pool.reclaim_idle() == 0
            else:
                await pool.detach()
                pool.checkout.switch(new)
                # The fixture changes sample code, not the production host
                # dependencies that drive the stale-owner discovery path.
                mp.setattr(pool, 'host_changed', lambda *args: True)
                await pool.retire_idle()
        retained = pool.clients[session.session_id]
        assert retained.token == client.token
        assert not retained.connected and not retained.pending
        assert store.db.execute('SELECT state FROM runtime_owners').fetchone()[0] == 'idle'
        assert client.process.returncode is None
        assert (await observer.refresh())['busy']
        observer.busy = False  # Exercise server-side protection, not the client's busy check.
        with pytest.raises(WorkerError) as failure:
            await observer.request('run', {}, timeout=2)
        assert failure.value.error['code'] == 'worker_busy'
        await observer.request('release-close', timeout=2)
        await asyncio.wait_for(client.process.wait(), 5)
        pool.retirement_retry.clear()  # Advance to the next maintenance attempt.
        await pool.retire_idle()
        assert session.session_id not in pool.clients
        assert store.db.execute('SELECT state FROM runtime_owners').fetchone()[0] in {'closed', 'retired'}
    finally:
        try:
            if client.process.returncode is None:
                client.process.local.kill()
                await asyncio.wait_for(client.process.wait(), 5)
        finally:
            await observer.detach()
            await pool.close(force=True)
            store.close()


def git(root, *args):
    return subprocess.check_output(['git', '-C', str(root), *args], text=True, stderr=subprocess.PIPE).strip()


@pytest.fixture(scope='module')
def _repo_template(tmp_path_factory):
    root = tmp_path_factory.mktemp('gen_tpl') / 'checkout'
    root.mkdir()
    (root / '.gitignore').write_text('__pycache__/\n')
    source = root / 'src'
    copy_worker_bootstrap(root)
    sample = source / 'sample'; sample.mkdir()
    (sample / '__init__.py').write_text('')
    (sample / 'worker.py').write_text(FACTORY)
    (sample / 'late.py').write_text('VALUE="old"\n')
    (sample / 'helper.py').write_text('from sample.late import VALUE\nprint(VALUE)\n')
    (sample / 'prompt.md').write_text('old prompt')
    git(root, 'init', '-q')
    git(root, 'config', 'user.email', 'runtime-test@localhost')
    git(root, 'config', 'user.name', 'Cortex isolated test')
    git(root, 'add', '.')
    git(root, 'commit', '-qm', 'old test generation')
    old = git(root, 'rev-parse', 'HEAD')
    (sample / 'late.py').write_text('VALUE="new"\n')
    (sample / 'prompt.md').write_text('new prompt')
    git(root, 'add', '.')
    git(root, 'commit', '-qm', 'new test generation')
    new = git(root, 'rev-parse', 'HEAD')
    git(root, 'checkout', '--detach', old)
    return root, old, new


@pytest.fixture
def repo(tmp_path, _repo_template):
    tpl, old, new = _repo_template
    root = tmp_path / 'checkout'
    shutil.copytree(tpl, root)
    return root, old, new, tmp_path / 'state'


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize(('other', 'content', 'reason'), [
    ('template.md', 'new template', 'resource/configuration change'),
    ('worker_api.py', 'def run(value):\n    return value\n', 'public Python shape changed'),
])
def test_assess_persistence_change_dominates_in_either_path_order(repo, monkeypatch, reverse, other, content, reason):
    root, _, _, state = repo
    (root / 'src/sample/store.py').write_text('SCHEMA = 2\n')
    (root / 'src/sample' / other).write_text(content)
    git(root, 'add', 'src/sample')
    git(root, 'commit', '-qm', 'change store and handoff-sensitive path')
    target = git(root, 'rev-parse', 'HEAD')
    git(root, 'checkout', '--detach', 'HEAD^')
    checkout = Checkout(root, state)
    checkout_git = checkout.git

    def git_in_order(*args, **kwargs):
        result = checkout_git(*args, **kwargs)
        if args[0] == 'diff' and reverse:
            result.stdout = '\n'.join(reversed(result.stdout.splitlines()))
        return result

    monkeypatch.setattr(checkout, 'git', git_in_order)
    assessment = checkout.assess(target)
    paths = ('src/sample/store.py', f'src/sample/{other}')
    assert assessment.changed == (paths[::-1] if reverse else paths)
    assert assessment.route == 'full_drain'
    assert any(entry.startswith(paths[0] + ': persistence compatibility') for entry in assessment.reasons)
    assert any(entry.startswith(paths[1] + ': ' + reason) for entry in assessment.reasons)


@pytest.mark.asyncio
async def test_old_turn_new_turn_deferred_import_resource_and_helper(repo):
    root, old, new, state = repo
    pool = WorkerPool(root, state, budget=ProcessBudget())
    session = Session('session-one', Target('slack', 'C1', '1.000001'), str(root), native_session_id='keep-native')
    started = asyncio.Event(); events = []
    async def on_event(event):
        events.append(event)
        if event['kind'] == 'started':
            started.set()
    try:
        first = await pool.acquire(session, factory='sample.worker:Handler')
        run = asyncio.create_task(first.request('run', {'wait': True}, on_event=on_event))
        await asyncio.wait_for(started.wait(), 10)
        await asyncio.to_thread(pool.checkout.switch, new, expected=old, compatibility='fixture has compatible wire/state')
        assert first.busy and first.generation == old
        assert await pool.acquire(session, factory='sample.worker:Handler') is first
        await first.request('steer', {'id': 'c2c-one', 'text': 'continue'})
        await first.request('interrupt', {})
        result = await asyncio.wait_for(run, 10)
        assert result == {'value': 'old', 'asset': 'old prompt', 'helper': 'old', 'native': 'keep-native', 'notes': ['continue']}
        second = await pool.acquire(session, factory='sample.worker:Handler')
        assert second.generation == new and second.pid != first.pid
        result = await second.request('run', {})
        assert result['value'] == 'new' and result['asset'] == 'new prompt' and result['helper'] == 'new'
        assert result['native'] == 'keep-native'
        assert not (state / 'releases').exists()
        assert not list(root.glob('*snapshot*'))
    finally:
        await pool.close(force=True)
    assert not pool.clients


@pytest.mark.asyncio
async def test_timeout_does_not_retire_active_worker(repo):
    root, old, new, state = repo
    pool = WorkerPool(root, state, budget=ProcessBudget())
    session = Session('session-one', Target('qq', '42'), str(root))
    try:
        first = await pool.acquire(session, factory='sample.worker:Handler')
        with pytest.raises(asyncio.TimeoutError):
            await first.request('run', {'wait': True}, timeout=.05)
        assert first.busy
        pool.checkout.switch(new)
        await pool.retire_idle()
        assert pool.clients[session.session_id] is first
        with pytest.raises(BusyWorker):
            await first.close()
        await first.request('interrupt')
        for _ in range(100):
            if not first.busy:
                break
            await asyncio.sleep(.02)
        assert not first.busy
        await pool.retire_idle()
        assert session.session_id not in pool.clients
    finally:
        await pool.close(force=True)


@pytest.mark.asyncio
async def test_idle_close_exits_with_another_ingress_connection_still_open(repo):
    root, old, new, state = repo
    pool = WorkerPool(root, state, budget=ProcessBudget())
    writer = None
    try:
        worker = await pool.acquire(Session('closing', Target('test', 'isolated'), str(root)), factory='sample.worker:Handler')
        address = '\0' + worker.socket_path[1:] if worker.socket_path.startswith('@') else worker.socket_path
        reader, writer = await asyncio.open_unix_connection(address)
        writer.write(b'{"id":"close-observer","method":"close","params":{"force":false}}\n')
        await writer.drain()
        assert json.loads(await asyncio.wait_for(reader.readline(), 3)) == {'id': 'close-observer', 'result': None}
        # ACK must be followed by real process exit without requiring the
        # original ingress to drop its independent observer connection first.
        await asyncio.wait_for(worker.process.wait(), 2)
    finally:
        if writer is not None:
            writer.close(); await writer.wait_closed()
        await pool.close(force=True)


@pytest.mark.asyncio
async def test_binding_preserved_across_pool_restart(repo, tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    root, old, new, state = repo
    store = Store(tmp_path / 'core.sqlite3')
    session = Session('bound', Target('qq', '42'), str(root), config={'home': str(tmp_path / 'native-home')})
    pool = WorkerPool(root, state, store=store, budget=ProcessBudget())
    try:
        first = await pool.acquire(session, factory='sample.worker:Handler')
        assert first.pid
        await pool.close()
        pool = WorkerPool(root, state, store=store, budget=ProcessBudget())
        with pytest.raises(WorkerError, match='binding'):
            await pool.acquire(replace(session, workspace=str(tmp_path)), factory='sample.worker:Handler')
    finally:
        await pool.close(force=True); store.close()


@pytest.mark.asyncio
async def test_acquire_rebinds_retired_session_but_protects_live_owner(repo,tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    root,_,_,state=repo
    store=Store(tmp_path/'core.db')
    session=Session('ephemeral',Target('qq','42'),str(root),
                    config={'ephemeral':True,'codex_home':str(tmp_path/'before')})
    store.put_session(session)
    pool=WorkerPool(root,state,store=store,budget=ProcessBudget())
    changed=replace(session,config={**session.config,'codex_home':str(tmp_path/'after')})
    try:
        first=await pool.acquire(session,factory='sample.worker:Handler')
        # Even with its durable binding missing, an active owner can't be
        # reattached using a different home.
        store.db.execute("DELETE FROM runtime_bindings WHERE session_id='ephemeral'")
        with pytest.raises(WorkerError,match='binding'):
            await pool.acquire(changed,factory='sample.worker:Handler')
        assert await pool.retire_session(session.session_id,cleanup_ephemeral=True)
        store.put_session(changed)
        # Simulate a pre-existing shadow from a worker pool which survived
        # runtime-row removal. Durable mode must not consult it.
        pool.bindings[session.session_id]=first.binding
        second=await asyncio.wait_for(pool.acquire(changed,factory='sample.worker:Handler'),5)
        assert second.pid!=first.pid and second.binding[1]==changed.config['codex_home']
        assert (await second.request('run',{},timeout=5))['value']=='old'
    finally:
        await pool.close(force=True);store.close()



@pytest.mark.asyncio
async def test_disconnected_worker_publishes_completion_after_sqlite_contention(repo):
    from azimuthd.core.host.composition.ledger import Store
    root, _, _, state = repo
    store = Store(state / 'core.db')
    sid = 'detached-completion'
    session = Session(sid, Target('test', 'isolated'), str(root))
    store.put_session(session)
    pool = WorkerPool(root, state, store=store, budget=ProcessBudget())
    observer = run = None
    started = asyncio.Event()
    try:
        client = await pool.acquire(session, factory='sample.worker:Handler')
        observer = await WorkerClient.connect(client.socket_path, client.process, client.generation,
                                              client.token, client.binding, budget=pool.budget)
        run = asyncio.create_task(pool.run(session, {'wait': True}, factory='sample.worker:Handler',
                                           on_event=lambda event: started.set()))
        await asyncio.wait_for(started.wait(), 5)
        req_id = client.active_request
        with closing(sqlite3.connect(store.path)) as writer:
            writer.execute('BEGIN IMMEDIATE')
            await pool.detach()
            with pytest.raises(WorkerError, match='connection lost'):
                await run
            await observer.request('interrupt', {}, timeout=2)
            assert (await observer.request('__wait__', {'request_id': req_id}, timeout=2))['value'] == 'old'
            assert not (await observer.refresh())['busy']  # SQLite did not block RPCs.
            for table in ('runtime_owners', 'workers'):
                assert store.db.execute(f'SELECT state FROM {table}').fetchone()[0] == 'running'
            writer.rollback()
        async with asyncio.timeout(3):
            while any(store.db.execute(f'SELECT state FROM {table}').fetchone()[0] != 'idle'
                      for table in ('runtime_owners', 'workers')):
                await asyncio.sleep(.02)
    finally:
        if observer:
            await observer.close(force=True)
        if run and not run.done():
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)
        await pool.close(force=True)
        store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('sweep', ['periodic_age', 'deployment', 'pressure'])
async def test_sweep_recovers_detached_running_label_and_protects_active_turn(repo, monkeypatch, sweep):
    from azimuthd.core.host.lifecycle import cli
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.host.composition.ledger import Store
    root, old, new, state = repo
    store = Store(state / 'core.db')
    first = WorkerPool(root, state, store=store, budget=ProcessBudget())
    second = WorkerPool(root, state, store=store, budget=ProcessBudget())
    sessions = [Session(sid, Target('test', 'isolated'), str(root))
                for sid in ('stale', 'ledger-active', 'rpc-active')]
    originals = []
    observer = run = None
    started = asyncio.Event()
    try:
        for session in sessions:
            store.put_session(session)
            originals.append(await first.acquire(session, factory='sample.worker:Handler'))
        stale, ledger_active, rpc_active = originals
        store.ingest('ledger-active', 'fixture', (Part('text', text='taken, not submitted'),))
        assert store.take_box('ledger-active')
        observer = await WorkerClient.connect(rpc_active.socket_path, rpc_active.process, rpc_active.generation,
                                              rpc_active.token, rpc_active.binding, budget=first.budget)
        run = asyncio.create_task(observer.request('run', {'wait': True}, on_event=lambda event: started.set()))
        await asyncio.wait_for(started.wait(), 5)
        await first.detach()
        store.db.execute("UPDATE runtime_owners SET state='running' WHERE session_id='stale'")
        store.db.execute("UPDATE workers SET state='running' WHERE session_id='stale'")
        assert not second.clients
        if sweep == 'periodic_age':
            store.db.execute("UPDATE workers SET updated=?",(time.time() - second.idle_seconds - 1,))
            assert await second.retire_idle() == ['stale']
        elif sweep == 'deployment':
            await asyncio.to_thread(first.checkout.switch, new, expected=old)
            monkeypatch.setattr(WorkerPool, 'host_changed', lambda _, before, after, *args: before != after)
            from azimuthd.core.runtime.sessions import pool as pool_module
            monkeypatch.setattr(pool_module, 'SharedBudget', ProcessBudget)
            result = await cli._retire_old_idle_workers({
                'state_dir': state, 'checkout': root, 'db': store.path,
            }, new)
            assert result == {'retired_sessions': ['stale'], 'count': 1}
        else:
            assert await second.reclaim_idle(exclude='stale') == 0
            assert await second.reclaim_idle() == 1
        assert stale.process.returncode is not None
        assert ledger_active.process.returncode is None and rpc_active.process.returncode is None
        assert (await observer.refresh())['busy']
        for table in ('runtime_owners', 'workers'):
            assert store.db.execute(f"SELECT state FROM {table} WHERE session_id='stale'").fetchone()[0] in ('closed', 'retired')
    finally:
        if observer:
            await observer.request('interrupt', {}, timeout=2)
            await asyncio.gather(run, return_exceptions=True)
            await observer.detach()
        await second.detach()
        for client in originals:
            if client.process.returncode is None:
                attached = await WorkerClient.connect(client.socket_path, client.process, client.generation,
                                                       client.token, client.binding, budget=first.budget)
                await attached.close(force=True)
        await first.detach()
        store.close()


@pytest.mark.asyncio
async def test_ingress_detach_reconnect_does_not_end_native_run(repo, tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    root, old, new, state = repo
    store = Store(tmp_path / 'core.sqlite3')
    session = Session('reconnect', Target('qq', '42'), str(root), native_session_id='same-native')
    pool = WorkerPool(root, state, store=store, budget=ProcessBudget())
    second_pool = None
    started = asyncio.Event()
    async def event(value):
        if value['kind'] == 'started': started.set()
    try:
        first = await pool.acquire(session, factory='sample.worker:Handler')
        run = asyncio.create_task(first.request('run', {'wait': True}, on_event=event))
        await asyncio.wait_for(started.wait(), 10)
        request_id, pid = first.active_request, first.pid
        await pool.detach()
        with pytest.raises(WorkerError, match='connection lost'):
            await run
        # Reopen the same core state, as a replacement ingress would do.
        other_store = Store(store.path)
        second_pool = WorkerPool(root, state, store=other_store, budget=ProcessBudget())
        # Existing launch ownership and binding need only reads. A writer on
        # another connection must not block recovery of the running RPC.
        old_timeout = other_store.db.execute('PRAGMA busy_timeout').fetchone()[0]
        with closing(sqlite3.connect(store.path)) as writer:
            writer.execute('BEGIN IMMEDIATE')
            other_store.db.execute('PRAGMA busy_timeout=0')
            try:
                attached = await second_pool.acquire(session, factory='sample.worker:Handler', attach_only=True)
            finally:
                other_store.db.execute(f'PRAGMA busy_timeout={old_timeout}')
        assert attached.pid == pid and attached.busy and attached.active_request == request_id
        pool.checkout.switch(new)
        assert await second_pool.acquire(session, factory='sample.worker:Handler') is attached
        await attached.request('steer', {'id': 'retained', 'text': 'after ingress restart'})
        result_wait = asyncio.create_task(attached.request('__wait__', {'request_id': request_id}))
        await attached.request('interrupt', {})
        result = await asyncio.wait_for(result_wait, 10)
        assert result['value'] == 'old' and result['native'] == 'same-native'
        assert result['notes'] == ['after ingress restart']
        await attached.refresh()
        assert not attached.busy
        next_worker = await second_pool.acquire(session, factory='sample.worker:Handler')
        assert next_worker.pid != pid and next_worker.generation == new
    finally:
        if second_pool:
            await second_pool.close(force=True)
            other_store.close()
        await pool.close(force=True)
        store.close()



@pytest.mark.asyncio
async def test_overlapping_ingresses_launch_one_owner_and_bound_startup_diagnostics(repo, tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    root, old, new, state = repo
    one = Store(tmp_path / 'core.sqlite3'); two = Store(one.path)
    session = Session('one-owner', Target('slack', 'C1'), str(root))
    first = WorkerPool(root, state, store=one, budget=ProcessBudget())
    second = WorkerPool(root, state, store=two, budget=ProcessBudget())
    try:
        a, b = await asyncio.gather(
            first.acquire(session, factory='sample.worker:Handler', config={'startup_noise': True}),
            second.acquire(session, factory='sample.worker:Handler', config={'startup_noise': True}))
        assert a.pid == b.pid
        assert one.db.execute('SELECT count(*) FROM runtime_owners').fetchone()[0] == 1
        assert len(list((state / 'owner-locks').glob('*.lock'))) == 1
        value = await b.request('run', {})
        assert value['value'] == 'old'
        assert not a.busy
    finally:
        await first.close(force=True); await second.close(force=True)
        one.close(); two.close()


@pytest.mark.asyncio
async def test_launch_wrapper_holding_stderr_does_not_block_ready(repo):
    root, old, new, state = repo
    class PipeWrapper(ProcessBudget):
        async def prepare(self, token, argv, cwd, env):
            # Like systemd-run --pipe --wait: the wrapper holds its own stderr
            # descriptor open until the long-lived worker exits.
            code = 'import subprocess,sys; raise SystemExit(subprocess.call(sys.argv[1:]))'
            return [sys.executable, '-c', code, *argv]
    pool = WorkerPool(root, state, budget=PipeWrapper())
    session = Session('wrapped-pipe', Target('qq', '42'), str(root))
    try:
        client = await asyncio.wait_for(pool.acquire(session, factory='sample.worker:Handler'), 5)
        result = await client.request('run', {})
        assert result['value'] == 'old'
        assert await client.request('environment') == {'managed': '0', 'arenas': '2'}
        assert client.startup_stderr_task is not None
        assert not client.startup_stderr_task.done()
    finally:
        await pool.close(force=True)


@pytest.mark.asyncio
async def test_retirement_race_preserves_run_started_by_other_connection(repo, tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    root, old, new, state = repo
    one = Store(tmp_path / 'core.sqlite3'); two = Store(one.path)
    session = Session('retirement-race', Target('qq', '42'), str(root))
    first = WorkerPool(root, state, store=one, budget=ProcessBudget())
    second = WorkerPool(root, state, store=two, budget=ProcessBudget())
    started = asyncio.Event()
    async def event(value):
        if value['kind'] == 'started': started.set()
    try:
        a = await first.acquire(session, factory='sample.worker:Handler')
        b = await second.acquire(session, factory='sample.worker:Handler')
        assert not a.busy
        run = asyncio.create_task(b.request('run', {'wait': True}, on_event=event))
        await asyncio.wait_for(started.wait(), 10)
        # a's local idle observation is stale. The server is authoritative and
        # a refused graceful retirement must not fall into a force-kill finally.
        with pytest.raises(BusyWorker, match='became active'):
            await a.close()
        assert b.busy and b.process.returncode is None
        await b.request('interrupt', {})
        assert (await run)['value'] == 'old'
    finally:
        await first.close(force=True); await second.close(force=True)
        one.close(); two.close()

def test_incomplete_transition_never_captures_mixed_source(repo):
    from azimuthd.core.runtime.sessions.generation import GenerationImage
    root, old, new, state = repo
    checkout = Checkout(root, state)
    checkout._record({'before': old, 'target': new})
    with checkout.locked():
        with pytest.raises(UpdateError, match='unfinished'):
            GenerationImage.capture(checkout)
    checkout.recover()
    with checkout.locked():
        image = GenerationImage.capture(checkout)
    assert image.generation == old and image.read_bytes('sample/prompt.md') == b'old prompt'

def test_clean_checkout_and_expected_generation(repo):
    root, old, new, state = repo
    checkout = Checkout(root, state)
    (root / 'user.txt').write_text('preserve')
    with pytest.raises(DirtyCheckout):
        checkout.switch(new)
    assert checkout.generation() == old and (root / 'user.txt').read_text() == 'preserve'
    (root / 'user.txt').unlink()
    with pytest.raises(UpdateError, match='changed'):
        checkout.switch(new, expected=new)
    assert checkout.generation() == old


def test_lock_excludes_switch_during_capture(repo):
    root, old, new, state = repo
    checkout = Checkout(root, state)
    entered, finished = threading.Event(), threading.Event()
    def switch():
        entered.set(); checkout.switch(new); finished.set()
    with checkout.locked():
        thread = threading.Thread(target=switch); thread.start()
        assert entered.wait(5)
        assert not finished.wait(.05)
        assert checkout.generation() == old
    thread.join(5)
    assert finished.is_set() and checkout.generation() == new


def test_failed_checkout_restores_tracked_sources_keeps_untracked(repo, monkeypatch):
    root, old, new, state = repo
    checkout = Checkout(root, state)
    original = checkout.git; failed = False
    def fail(*args, **kwargs):
        nonlocal failed
        if args[:2] == ('checkout', '--detach') and args[2] == new and not failed:
            failed = True
            (root / 'src/sample/late.py').write_text('partial transition')
            (root / 'external-note.txt').write_text('keep')
            raise UpdateError('injected checkout interruption')
        return original(*args, **kwargs)
    monkeypatch.setattr(checkout, 'git', fail)
    with pytest.raises(UpdateError, match='injected'):
        checkout.switch(new)
    assert checkout.generation() == old
    assert (root / 'src/sample/late.py').read_text() == 'VALUE="old"\n'
    assert (root / 'external-note.txt').read_text() == 'keep'
    assert not checkout.journal_path.exists()


def test_crash_recovery_restores_recorded_generation(repo):
    root, old, new, state = repo
    checkout = Checkout(root, state)
    checkout._record({'before': old, 'target': new})
    git(root, 'checkout', '--detach', new)
    result = checkout.recover()
    assert result['recovered'] and checkout.generation() == old
    assert (root / 'src/sample/prompt.md').read_text() == 'old prompt'
    assert checkout.recover() == {'recovered': False, 'generation': old}


@pytest.mark.asyncio
async def test_shared_budget_reuses_admission_and_no_fallback():
    class BudgetModule:
        def __init__(self): self.calls = []; self.allowed = False
        def reserve_start(self, cfg, token, diagnostics):
            self.calls.append(('reserve', token)); diagnostics['reason'] = 'test-pressure'; return self.allowed
        def launch_command(self, cfg, token, argv, cwd, env):
            self.calls.append(('launch', token)); return ['bounded', *argv]
        def release_start(self, cfg, token): self.calls.append(('release', token))
        def stop_unit(self, cfg, token): self.calls.append(('stop', token))
    module = BudgetModule(); budget = SharedBudget({'enabled': True}, module=module)
    with pytest.raises(CapacityWait):
        await budget.prepare('own-token', ['python'], '.', {})
    assert module.calls == [('reserve', 'own-token')]
    module.allowed = True
    assert await budget.prepare('own-token', ['python'], '.', {}) == ['bounded', 'python']
    await budget.started('own-token'); await budget.close('own-token')
    assert module.calls[-2:] == [('release', 'own-token'), ('stop', 'own-token')]


@pytest.mark.asyncio
async def test_same_generation_idle_worker_can_release_resources_without_losing_binding(repo,tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    root,old,new,_state=repo
    store=Store(tmp_path/'idle-core.db')
    session=Session('idle-session',Target('slack','isolated'),str(tmp_path),native_session_id='native-kept')
    pool=WorkerPool(root,tmp_path/'idle-state',store=store,budget=ProcessBudget(),idle_seconds=0)
    try:
        client=await pool.acquire(session,factory='sample.worker:Handler')
        pid=client.pid;assert client.process.returncode is None
        await pool.retire_idle()
        assert client.process.returncode is not None and not pool.clients
        restarted=await pool.acquire(session,factory='sample.worker:Handler')
        assert restarted.pid!=pid
        result=await restarted.request('run',{})
        assert result['native']=='native-kept'
    finally:
        await pool.close(force=True);store.close()


@pytest.mark.asyncio
async def test_checkout_wait_preserves_heartbeat_and_worker_start(repo, tmp_path):
    from azimuthd.core.host.composition.service import worker_heartbeat
    root, old, new, state = repo
    pool = WorkerPool(root, state, budget=ProcessBudget())
    session = Session('lock-wait', Target('slack', 'isolated'), str(root), native_session_id='keep-native')
    stop = asyncio.Event()
    heartbeat = asyncio.create_task(worker_heartbeat({'state_dir': str(state)}, stop, interval=.01))
    path = state / 'workers-health.json'
    for _ in range(100):
        if path.exists(): break
        await asyncio.sleep(.01)
    before = json.loads(path.read_text())['heartbeat']
    held, release = threading.Event(), threading.Event()
    def hold_writer():
        with pool.checkout.locked(exclusive=True):
            held.set(); release.wait(2)
    holder = threading.Thread(target=hold_writer)
    holder.start()
    assert held.wait(1)
    acquire = asyncio.create_task(pool.acquire(session, factory='sample.worker:Handler'))
    try:
        await asyncio.sleep(.08)
        assert holder.is_alive(), 'event loop stalled until the writer released its lock'
        assert not acquire.done(), 'worker loaded sources before the writer released its lock'
        assert json.loads(path.read_text())['heartbeat'] > before
        release.set()
        client = await asyncio.wait_for(acquire, 10)
        result = await client.request('run', {})
        assert result['value'] == 'old' and result['native'] == 'keep-native'
    finally:
        release.set(); holder.join(3)
        await asyncio.gather(acquire, return_exceptions=True)
        stop.set(); await heartbeat
        await pool.close(force=True)


@pytest.mark.asyncio
async def test_cancelled_checkout_wait_releases_descriptor(repo):
    import fcntl
    root, old, new, state = repo
    checkout = Checkout(root, state)
    async def reader():
        async with checkout.async_locked():
            pytest.fail('reader entered while the writer held the lock')
    with checkout.locked(exclusive=True):
        waiting = asyncio.create_task(reader())
        await asyncio.sleep(.06)
        assert not waiting.done()
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
    with checkout.lock_path.open('a+b') as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

@pytest.mark.asyncio
async def test_detached_capacity_rejection_releases_bootstrap_before_launch(repo):
    class RejectedBudget(ProcessBudget):
        detached = True
        async def prepare(self, *args, **kwargs):
            raise CapacityWait({'reason':'capacity'})
        async def failed(self,token):
            raise AssertionError('admission rejected before launch; no unit exists to stop')
    root, old, new, state = repo
    pool = WorkerPool(root, state, budget=RejectedBudget())
    try:
        with pytest.raises(CapacityWait):
            await pool.acquire(Session('rejected', Target('test','isolated'), str(root)), factory='sample.worker:Handler')
        assert list((state/'launches').iterdir()) == []
    finally:
        await pool.close(force=True)


@pytest.mark.asyncio
async def test_dispatch_hot_switch_capacity_wait_requeues_then_runs_once(repo, monkeypatch):
    from azimuthd.core.edge.ports.contracts import Part, TurnResult
    from azimuthd.core.host.composition.worker_dispatch import Dispatcher
    from azimuthd.core.custody.outbox import Egress
    from azimuthd.core.host.composition.ledger import Store

    class GateBudget(ProcessBudget):
        blocked = False

        async def prepare(self, *args, **kwargs):
            if self.blocked:
                raise CapacityWait({'reason': 'host_available_memory'})
            return await super().prepare(*args, **kwargs)

    root, old, new, state = repo
    store = Store(state / 'core.db')
    session = Session('switch', Target('test', 'isolated'), str(root))
    store.put_session(session)
    store.ingest(session.session_id, 'input', (Part('text', text='work'),))
    pool = WorkerPool(root, state, store=store, budget=GateBudget())
    factory = 'sample.worker:Handler'
    dispatcher = Dispatcher(store, pool, factory=factory)
    real_run = pool.run
    results = []

    async def run_after_switch(session, payload, **kwargs):
        if pool.checkout.generation() == old:
            await asyncio.to_thread(pool.checkout.switch, new, expected=old)
            pool.budget.blocked = True
        result = await real_run(session, payload, **kwargs)
        results.append(result['value'])
        box = payload['box']
        store.consumed(box['turn_id'], [item['item_id'] for item in box['items']])
        Egress(store).finish(box['turn_id'], TurnResult((), disposition='no_reply'))

    monkeypatch.setattr(pool, 'run', run_after_switch)
    try:
        await dispatcher.tick()
        await asyncio.wait_for(dispatcher.jobs[session.session_id], 10)
        assert not results
        assert tuple(store.db.execute('SELECT state,turn_id FROM inbox').fetchone()) == ('queued', None)
        for table in ('workers', 'runtime_owners'):
            row = store.db.execute(f'SELECT state,generation FROM {table}').fetchone()
            assert row['state'] in {'closed', 'retired'} and row['generation'] == old
        assert dispatcher.admission_waits()[0]['decision'] == {'reason': 'host_available_memory'}
        await dispatcher.tick()
        assert not dispatcher.jobs  # Existing admission backoff applies.
        pool.budget.blocked = False
        dispatcher.capacity_due[session.session_id] = 0
        await dispatcher.tick()
        await asyncio.wait_for(dispatcher.jobs[session.session_id], 10)
        assert results == ['new']
        assert store.db.execute('SELECT state FROM inbox').fetchone()[0] == 'completed'
        assert [row[0] for row in store.db.execute('SELECT state FROM turns ORDER BY started')] == ['deferred', 'completed']
        assert not store.db.execute('SELECT 1 FROM incidents').fetchone()
        assert not store.db.execute('SELECT 1 FROM deliveries').fetchone()
    finally:
        await pool.close(force=True)
        store.close()


@pytest.mark.parametrize('failure_at', ['lock', 'drain'])
async def test_run_write_boundary_is_before_drain(repo, failure_at):
    root, _, _, state = repo
    pool = WorkerPool(root, state, budget=ProcessBudget())
    try:
        client = await pool.acquire(Session('run-wire', Target('test', 'isolated'), str(root)), factory='sample.worker:Handler')
        write_started, submitted = asyncio.Event(), asyncio.Event()
        writer = client.writer

        class FailingWriter:
            def is_closing(self):
                return failure_at == 'lock'

            def write(self, frame):
                assert failure_at == 'drain' and write_started.is_set() and not submitted.is_set()
                writer.write(frame)

            async def drain(self):
                raise BrokenPipeError('drain failed after writing to the real socket')

        client.writer = FailingWriter()
        try:
            with pytest.raises(WorkerError if failure_at == 'lock' else BrokenPipeError):
                await client.request('run', {}, submitted=submitted, write_started=write_started)
        finally:
            client.writer = writer
        assert write_started.is_set() == (failure_at == 'drain')
        assert not submitted.is_set()
        if failure_at == 'drain':
            result = await client.request('__wait__', {'request_id': client.active_request}, timeout=5)
            assert result['value'] == 'old'  # The worker executed despite failed drain().
        else:
            assert not client.busy
    finally:
        await pool.close(force=True)


@pytest.mark.asyncio
async def test_stalled_rpc_activity_reader_cannot_hold_native_completion(repo):
    root,old,new,state=repo
    pool=WorkerPool(root,state,budget=ProcessBudget())
    session=Session('backpressure',Target('slack','C'),str(root))
    writer=None
    try:
        worker=await pool.acquire(session,factory='sample.worker:Handler')
        address='\0'+worker.socket_path[1:] if worker.socket_path.startswith('@') else worker.socket_path
        reader,writer=await asyncio.open_unix_connection(address)
        writer.write((json.dumps({'id':'blocked-reader','method':'run','params':{'event_size':3_000_000},'events':True})+'\n').encode())
        await writer.drain()
        # Do not read. The large event exceeds this StreamReader's buffer,
        # while another connection can still await the existing native run.
        await asyncio.sleep(.1)
        result=await asyncio.wait_for(worker.request('__wait__',{'request_id':'blocked-reader'}),4)
        assert result['value']=='old'
        assert not (await worker.refresh())['busy']
        seen=[]
        result=await worker.request('run',{'event_size':1_500_000},on_event=seen.append)
        assert result['value']=='old'
        assert seen[-1]['raw_meta']=='x'*1_500_000
        observed=[];original=worker._message
        async def record(value):observed.append(value);await original(value)
        worker._message=record
        await worker.request('run',{'event_size':1_500_000})
        assert all('event' not in value for value in observed)
    finally:
        if writer:writer.transport.abort()
        await pool.close(force=True)


async def test_killed_worker_leaves_unknown_input_and_drains_next_once(repo, monkeypatch):
    from azimuthd.core.edge.ports.contracts import Part, TurnResult
    from azimuthd.core.host.composition.worker_dispatch import Dispatcher
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.host.composition.ledger import Store

    root, _, _, state = repo
    store = Store(state / 'core.db')
    session = Session('crash', Target('mock', 'local'), str(root))
    store.put_session(session)
    first = store.ingest('crash', 'first', (Part('text', text='may have had effects'),))
    pool = WorkerPool(root, state, store=store, budget=ProcessBudget())
    dispatcher = Dispatcher(store, pool, factory='sample.worker:Handler')
    real_run = pool.run
    started = asyncio.Event()
    invocations = []
    deliveries = []

    async def run_and_record(current, payload, **kwargs):
        box = payload['box']
        items = [item['item_id'] for item in box['items']]
        invocations.append(items)
        crash = first in items

        async def on_event(event):
            if crash and event['kind'] == 'started':
                store.consumed(box['turn_id'], items)
                started.set()

        await real_run(current, {**payload, 'wait': crash}, on_event=on_event, **kwargs)
        store.consumed(box['turn_id'], items)
        deliveries.append(Egress(store).finish(box['turn_id'], TurnResult((Part('text', text='next completed'),))))

    class Terminal:
        async def send(self, _target, part, _key, _receipt, _checkpoint):
            return {'confirmed': True, 'message_id':
                    'replacement-receipt' if part.text == 'next completed' else 'crash-notice'}

    monkeypatch.setattr(pool, 'run', run_and_record)
    try:
        await dispatcher.tick()
        await asyncio.wait_for(started.wait(), 5)
        owner = pool.clients['crash']
        next_item = store.ingest('crash', 'second', (Part('text', text='next request'),))
        owner.process.local.kill()
        await asyncio.wait_for(owner.process.wait(), 5)
        await asyncio.wait_for(dispatcher.jobs['crash'], 5)
        # EOF can arrive before the process is reaped. In that ordering the
        # RPC job defers settlement until the next dispatcher tick sees death.
        if store.active_turn('crash') is not None:
            await dispatcher.tick()
        assert store.db.execute('SELECT state FROM inbox WHERE item_id=?', (first,)).fetchone()[0] == 'unknown'
        assert invocations == [[first]]
        await dispatcher.tick()
        await asyncio.wait_for(dispatcher.jobs['crash'], 5)
        assert pool.clients['crash'].pid != owner.pid
        assert invocations == [[first], [next_item]]
        assert store.db.execute('SELECT state FROM inbox WHERE item_id=?', (next_item,)).fetchone()[0] == 'completed'
        assert len(deliveries) == 1 and deliveries[0]
        runner = Delivery(store, {'mock': Terminal()})
        for _ in range(2):  # Crash notice (if projected) plus the next turn's reply.
            if not await runner.once():
                break
        row = store.delivery(deliveries[0])
        assert row['state'] == 'delivered' and row['receipts'][0]['receipt']['message_id'] == 'replacement-receipt'
    finally:
        await pool.close(force=True)
        store.close()


def test_harness_declarations_follow_worker_generation_not_mutable_checkout(repo, monkeypatch):
    from types import SimpleNamespace

    from azimuthd.core.edge.ports import harness_registry
    from azimuthd.core.runtime.sessions.generation import GenerationImage, dependencies_changed

    root, _, _, state = repo
    manifest = root / 'pyproject.toml'
    settings = '\n[project.entry-points."cortex.harnesses"]\n'
    manifest.write_text(settings + 'old_harness = "sample.worker:OLD"\n')
    git(root, 'add', 'pyproject.toml')
    git(root, 'commit', '-qm', 'first harness declaration')
    old = git(root, 'rev-parse', 'HEAD')
    checkout = Checkout(root, state)
    with checkout.locked():
        pinned = GenerationImage.capture(checkout)

    manifest.write_text(settings + 'new_harness = "sample.worker:NEW"\n')
    git(root, 'commit', '-qam', 'change harness declaration')
    new = git(root, 'rev-parse', 'HEAD')
    assert dependencies_changed(str(root), str(state), old, new, worker=True)
    assert not dependencies_changed(str(root), str(state), old, new, ('sample.worker',))

    manifest.write_text(manifest.read_text() + '# unrelated metadata\n')
    git(root, 'commit', '-qam', 'unrelated manifest edit')
    current = git(root, 'rev-parse', 'HEAD')
    assert not dependencies_changed(str(root), str(state), new, current, worker=True)
    try:
        monkeypatch.setattr(harness_registry, '__loader__', SimpleNamespace(image=pinned))
        harness_registry._extensions.cache_clear()
        assert 'old_harness' in harness_registry.names()
        assert 'new_harness' not in harness_registry.names()
    finally:
        harness_registry._extensions.cache_clear()


@pytest.mark.asyncio
async def test_old_dispatcher_reattaches_replacement_instead_of_starting_third_worker(repo):
    from azimuthd.core.host.composition.ledger import Store

    root, _, _, state = repo
    store = Store(state / 'core.db')

    class CountBudget(ProcessBudget):
        launches = 0

        async def prepare(self, *args, **kwargs):
            self.launches += 1
            return await super().prepare(*args, **kwargs)

    budget = CountBudget()
    first = WorkerPool(root, state, store=store, budget=budget)
    second = WorkerPool(root, state, store=store, budget=budget)
    session = Session('cross-dispatcher', Target('test', 'isolated'), str(root))
    store.put_session(session)
    factory = 'sample.worker:Handler'
    try:
        original = await first.acquire(session, factory=factory)
        assert await second.reclaim_idle() == 1
        replacement = await second.acquire(session, factory=factory)
        assert original.pid != replacement.pid
        assert first.clients[session.session_id].token == original.token
        attached = await first.acquire(session, factory=factory)
        assert attached.pid == replacement.pid
        assert attached.token == replacement.token
        assert budget.launches == 2
    finally:
        await first.close(force=True)
        await second.close(force=True)
        store.close()
