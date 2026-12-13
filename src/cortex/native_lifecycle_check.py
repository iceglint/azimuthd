"""Inspect original execution or an isolated fresh worker without replaying input."""
from __future__ import annotations
from cortex import paths

import argparse
import asyncio
import ast
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile

from .runtime.pool import ProcessRef, WorkerClient


async def native_history(db, session_id, native_id):
    from .contracts import session_from_dict
    from cortex_harness.app_server import AsyncJsonlAppServer
    from cortex_harness.common import environment
    with sqlite3.connect(Path(db).resolve().as_uri() + '?mode=ro', uri=True) as conn:
        value = conn.execute('SELECT data FROM sessions WHERE session_id=?', (session_id,)).fetchone()
    session = session_from_dict(json.loads(value[0]))
    cfg = session.config
    prefix = list(cfg.get('codex_prefix') or [cfg.get('codex_executable', paths.resolve_codex_executable())])
    command = list(prefix)
    for key, value in cfg.get('codex_overrides', {}).items():
        command.extend(['-c', key + '=' + json.dumps(value)])
    command.extend(['app-server', *(cfg.get('codex_raw_args') or [])])
    server = AsyncJsonlAppServer(command, cwd=session.workspace, env=environment(session))
    try:
        await server.start()
        await server.initialize()
        raw = await server.request('thread/turns/list', {
            'threadId': native_id, 'limit': 1, 'sortDirection': 'desc', 'itemsView': 'notLoaded'})
        return [{key: row.get(key) for key in ('id', 'status', 'error')}
                for row in raw.get('data', [])]
    finally:
        await server.close()


def read(db, turn_id):
    with sqlite3.connect(Path(db).resolve().as_uri() + '?mode=ro', uri=True) as conn:
        conn.row_factory = sqlite3.Row
        turn = conn.execute('SELECT * FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
        if turn is None:
            raise ValueError('original turn not found')
        owner = conn.execute('SELECT * FROM runtime_owners WHERE session_id=?',
                             (turn['session_id'],)).fetchone()
        return dict(turn), dict(owner) if owner else None


async def check(args):
    turn, owner = read(args.core_db, args.turn)
    result = {key: turn[key] for key in ('turn_id', 'session_id', 'state', 'native_session_id')}
    result['owner'] = ({key: owner[key] for key in ('pid', 'state', 'generation')} if owner else None)
    if args.native_history:
        result['latest_native_turn'] = await native_history(args.core_db, turn['session_id'],
                                                           turn['native_session_id'])
    if owner is None:
        result['worker_available'] = False
        result['meaning'] = 'No registered worker; no cancellation sent. Reconcile external jobs separately.'
        return result
    process = ProcessRef(owner['pid'], owner['birth'])
    result['owner_process_alive'] = process.returncode is None
    if not result['owner_process_alive']:
        result['worker_available'] = False
        result['meaning'] = ('Recorded owner process is gone or its PID was reused; no cancellation '
                             'sent. Native history is persisted evidence, not process liveness. '
                             'Reconcile external jobs separately.')
        return result
    try:
        client = await WorkerClient.connect(owner['socket_path'], process,
            owner['generation'], owner['token'], turn['session_id'], budget=None)
    except OSError as exc:
        result['worker_available'] = False
        result['owner_process_alive'] = process.returncode is None
        result['worker_error'] = {'type': type(exc).__name__, 'detail': str(exc)}
        result['meaning'] = ('Worker endpoint unavailable; no cancellation sent and native stop '
                             'is not established by this connection failure. Reconcile external jobs separately.')
        return result
    try:
        result['worker_available'] = True
        result['worker_busy'] = client.busy
        if args.interrupt_orphan:
            # This operation addresses ended-controller/native-live divergence,
            # not an alternative interrupt API for somebody's active turn.
            current, current_owner = read(args.core_db, args.turn)
            if (current['state'] == 'running' or client.busy or current_owner != owner):
                raise RuntimeError('execution ownership changed or still active; inspect current turn')
            result['interrupt_response'] = await client.request('interrupt', {'turn_id': args.turn},
                                                                timeout=args.timeout)
            result['meaning'] = ('Cancellation requested via original worker; verify native terminal '
                                 'and background jobs separately. Unknown input is not replayed.')
        return result
    finally:
        await client.detach()


def method_source(checkout, revision, path, owner, name):
    text = subprocess.check_output(
        ['git', '-C', str(checkout), 'show', revision + ':' + path], text=True)
    cls = next(node for node in ast.parse(text).body
               if isinstance(node, ast.ClassDef) and node.name == owner)
    method = next(node for node in cls.body
                  if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name)
    return ast.get_source_segment(text, method)


async def probe_worker(args):
    """Start the real worker handler in disposable state, without a model turn."""
    from .contracts import Session, Target
    from .runtime.budget import ProcessBudget
    from .runtime.pool import WorkerPool
    from .store import Store

    scratch = args.scratch_root.resolve()
    if not scratch.is_dir():
        raise FileNotFoundError('scratch root must already exist: ' + str(scratch))
    checkout = args.checkout.resolve()
    with tempfile.TemporaryDirectory(prefix='native-worker-probe-', dir=scratch) as directory:
        root = Path(directory)
        store = Store(root / 'core.sqlite3')
        session = Session('native-worker-probe', Target('test', 'isolated'), str(root),
                          harness=args.harness, config={'preferred_harness': args.harness,
                                                       'fallback_harnesses': []})
        store.put_session(session)
        pool = WorkerPool(checkout, root / 'state',
                          python=paths.resolve_python_executable(),
                          store=store, budget=ProcessBudget())
        client = None
        try:
            client = await pool.acquire(session, config={'db_path': str(store.path)})
            await client.refresh()
            result = {'mode': 'isolated_worker_startup', 'pid': client.pid,
                      'generation': client.generation,
                      'host_generation': client.host_generation,
                      'pipeline_generation': client.pipeline_generation,
                      'worker_busy': client.busy,
                      'core_turns_started': store.db.execute('SELECT count(*) FROM turns').fetchone()[0],
                      'source_basis': 'Git tree named by the live worker handshake',
                      'source': {
                          'Consumption.run': method_source(checkout, client.host_generation,
                              'src/cortex_harness/common.py', 'Consumption', 'run'),
                          'CodexHarness._stop_unfinished_native': method_source(checkout, client.host_generation,
                              'src/cortex_harness/codex.py', 'CodexHarness', '_stop_unfinished_native')}}
        finally:
            try:
                await pool.close()
            finally:
                store.close()
        result['worker_exited'] = client.process.returncode is not None
    result['temporary_state_removed'] = not root.exists()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--core-db', default=str(paths.resolve_core_db()))
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument('--turn')
    target.add_argument('--probe-worker', action='store_true',
                        help='start/inspect/close an isolated real worker, without model input')
    parser.add_argument('--checkout', type=Path,
                        default=paths.resolve_state_dir() / 'runtime-checkout')
    parser.add_argument('--scratch-root', type=Path, default=Path.cwd() / 'data-workspace',
                        help='existing directory for disposable probe state')
    parser.add_argument('--harness', default='codex', help='backend to construct, without starting inference')
    parser.add_argument('--interrupt-orphan', action='store_true')
    parser.add_argument('--native-history', action='store_true', help='read latest persisted native terminal via a short-lived app-server')
    parser.add_argument('--timeout', type=float, default=30, help='worker RPC wait, not a turn deadline')
    args = parser.parse_args()
    if args.probe_worker and (args.interrupt_orphan or args.native_history):
        parser.error('--interrupt-orphan and --native-history require --turn')
    print(json.dumps(asyncio.run(probe_worker(args) if args.probe_worker else check(args)),
                     ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
