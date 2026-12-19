"""After native effects, only a proven-rejected steer may run next."""
import asyncio
from contextlib import ExitStack
from pathlib import Path

from azimuthd.core.custody.outbox import Delivery, Egress, OutputProcessor
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.host.composition.ledger import sqlite_busy
from azimuthd.core.host.composition.worker_dispatch import Dispatcher
from azimuthd.core.runtime.sessions.budget import ProcessBudget
from azimuthd.core.runtime.sessions.pool import WorkerPool
from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider
from im_protocol_fixture import open_wire
from runtime_ledger import RuntimeLedgerHarness
from route_test_support import install_routes


async def test_failed_background_turn_notifies_only_for_consumed_user_steer(tmp_path):
    async def run_arm(sub, accept_user):
        with ExitStack() as resources, open_wire() as (gateway, trace):
            ledger = RuntimeLedgerHarness(sub, resources)
            workspace = sub / 'work'
            workspace.mkdir()
            state = sub / 'state'
            state.mkdir()
            peer = str(Path(__file__).resolve().parents[1] / 'fixtures/cortex/lifecycle_app_server.py')
            store = ledger.open()
            store.plugin_config = {'providers': {'qq': {'owner_user_id': '74022'}}}
            routes = install_routes(store, sub, qq={'42': {
                'access': 'private', 'workspace': str(workspace),
            }})
            routes.root.update(store.plugin_config)
            session = Session('s', Target('qq', '42'), str(workspace), 'codex', config={
                'model': 'codex/default', 'codex_executable': peer, 'fallback_harnesses': [],
                'plugins_enabled': False, 'continuity': False,
            })
            store.put_session(session)
            pool = WorkerPool(None, state, store=store, budget=ProcessBudget(), startup_timeout=90)
            dispatcher = Dispatcher(store, pool)
            deliver = Delivery(store, {'qq': QQProvider(QQGateway(gateway))})
            output = OutputProcessor(store)
            transcript = workspace / 'model-effects.log'

            def events():
                return transcript.read_text().splitlines() if transcript.exists() else []

            def state_of(item):
                return store.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()[0]

            async def until(predicate):
                async with asyncio.timeout(100):
                    while not predicate():
                        try:
                            await dispatcher.tick()
                            while await output.once():
                                pass
                            while await deliver.once():
                                pass
                        except Exception as exc:
                            if not sqlite_busy(exc):
                                raise
                        await asyncio.sleep(.015)

            try:
                from azimuthd.core.storage.task_authority import turn

                original = store.ingest('s', 'background-origin',
                    (Part('text', text='Run the background check.'),), actor='74022')
                seed = store.take_box('s')
                store.consumed(seed.turn_id, [original])
                authority = turn(store.db, 's', seed.turn_id)
                Egress(store).finish(seed.turn_id, TurnResult(disposition='no_reply'))
                root = store.ingest('s', f'root-{accept_user}',
                    (Part('text', text='LIFECYCLE_BACKGROUND'),), kind='automatic', mode='queue',
                    source_context={'task_authority_id': authority.task_id})
                await until(lambda: state_of(root) == 'processing')
                accepted = None
                if accept_user:
                    accepted = store.ingest('s', 'owner', (Part('text', text='LIFECYCLE_ACCEPT'),),
                                            mode='steer', actor='74022')
                    await until(lambda: state_of(accepted) == 'processing')
                declined = store.ingest('s', f'declined-{accept_user}', (Part('text', text='LIFECYCLE_DECLINE'),),
                                        mode='steer', actor='74022')
                await until(lambda: 'rejected' in events())
                assert state_of(declined) == 'queued'
                assert store.db.execute('SELECT turn_id,box_id,error FROM inbox WHERE item_id=?', (declined,)).fetchone()[:] == (None, None, None)
                (workspace / 'fail-native-turn').touch()
                await until(lambda: any(m['content'] == 'Declined request recovered' for m in trace['qq']))
                assert state_of(root) == 'unknown' and state_of(declined) == 'completed'
                if accept_user:
                    assert state_of(accepted) == 'unknown'
                assert events() == (['LIFECYCLE_BACKGROUND']
                    + (['LIFECYCLE_ACCEPT'] if accept_user else [])
                    + ['rejected', 'LIFECYCLE_DECLINE'])
                texts = [m['content'] for m in trace['qq']]
                assert texts[-1] == 'Declined request recovered' and len(texts) == 1 + int(accept_user), texts
                if accept_user:
                    assert '故障' in texts[0] and '没法完成' in texts[0]
            finally:
                await deliver.close()
                try:
                    await dispatcher.close()
                finally:
                    await pool.close(force=True)

    async with asyncio.TaskGroup() as group:
        tasks = []
        for label, accept_user in (('no-user', False), ('accepted-user', True)):
            sub = tmp_path / label
            sub.mkdir()
            tasks.append(group.create_task(run_arm(sub, accept_user), name=label))
    for task in tasks:
        task.result()
