#!/usr/bin/env python3
"""Rehearse an upgrade from a released wheel using isolated synthetic tasks.

Reuse the interpreter's dependencies and install both wheels into the fresh
evidence directory. All sessions and databases belong to that directory.
"""
import argparse
import asyncio
from contextlib import closing
from dataclasses import asdict, replace
import importlib.metadata
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time


SCRIPT = Path(__file__).resolve()
SESSION_IDS = ('binding', 'queued', 'unsubmitted', 'lost', 'live', 'partial')


def write_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    temporary.replace(path)


def check(condition, detail):
    if not condition:
        raise AssertionError(detail)


def snapshot(store):
    result = {name: [dict(row) for row in store.db.execute(f'SELECT * FROM {name} ORDER BY rowid')]
              for name in ('sessions', 'inbox', 'turns', 'deliveries', 'delivery_parts', 'native_leases',
                           'leases', 'outputs', 'runtime_bindings')}
    result['schema'] = [row[0] for row in store.db.execute('SELECT version FROM cortex_schema ORDER BY version')]
    return result


def same_legacy_rows(before, after):
    # New schema columns are not lost or rewritten old data. Check that each
    # originally persisted field survives byte-for-byte, in the same rows.
    return len(before) == len(after) and all(
        all(key in newer and newer[key] == value for key, value in older.items())
        for older, newer in zip(before, after)
    )


def import_origins(expected):
    expected = Path(expected).resolve()
    modules = {name: str(Path(module.__file__).resolve()) for name, module in sys.modules.items()
               if name.split('.')[0] in {'azimuthd', 'cortex', 'cortex_harness', 'cortex_slack', 'cortex_qq'}
               and getattr(module, '__file__', None)}
    escaped = {name: path for name, path in modules.items() if not Path(path).is_relative_to(expected)}
    check(not escaped, f'package imports escaped selected code root {expected}: {escaped}')
    return modules


async def until(predicate, detail, seconds=30):
    # This bounds a local handshake assertion, never a model/job execution.
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError(detail)
        await asyncio.sleep(.05)


def _uses_legacy_core():
    code = Path(os.environ['PYTHONPATH'].split(os.pathsep)[0])
    return not (code / 'azimuthd/core/__init__.py').is_file()


async def delivery_tick(outbox):
    if _uses_legacy_core():
        from cortex.store import sqlite_busy
    else:
        from azimuthd.core.host.composition.ledger import sqlite_busy

    deadline = time.monotonic() + 15
    while True:
        try:
            return await outbox.once()
        except sqlite3.OperationalError as exc:
            if not sqlite_busy(exc) or time.monotonic() >= deadline:
                raise
            await asyncio.sleep(.05)


def rehearsal_worker(*, context, config):
    """Audit real WorkerHandler imports and optionally hold its first Mock turn."""
    if _uses_legacy_core():
        from cortex.runner import WorkerHandler
        from cortex.contracts import ReadbackPending
    else:
        from azimuthd.core.host.composition.worker import WorkerHandler
        from azimuthd.core.edge.ports.contracts import ReadbackPending

    class RehearsalWorker(WorkerHandler):
        async def run(self, payload, emit):
            check(self.session.harness == 'mock', 'rehearsal worker requires the Mock harness')
            root = Path(config['upgrade_rehearsal'])
            if config.get('pause_upgrade_worker'):
                write_json(root / 'worker-started.json', {'pid': os.getpid(), 'box': payload['box']})
                while not (root / 'worker-release').exists():
                    await asyncio.sleep(.05)
            try:
                return await super().run(payload, emit)
            finally:
                write_json(root / f'worker-{os.getpid()}.json', {
                    'pid': os.getpid(), 'session_id': self.session.session_id,
                    'generation': context.generation,
                    'origins': import_origins(os.environ['PYTHONPATH'].split(os.pathsep)[0])})

    return RehearsalWorker(context=context, config=config)


class RecordingProvider:
    """Local stand-in for an IM with durable native IDs and delayed readback."""
    def __init__(self, path, *, interrupt=False, readback=True):
        self.path = Path(path)
        self.interrupt = interrupt
        self.readback = readback

    def records(self):
        return json.loads(self.path.read_text()) if self.path.exists() else []

    async def send(self, target, part, key, receipt, checkpoint):
        if _uses_legacy_core():
            from cortex.contracts import ReadbackPending
        else:
            from azimuthd.core.edge.ports.contracts import ReadbackPending

        records = self.records()
        check(not any(row['key'] == key for row in records), f'duplicate native write {key}')
        native = {'key': key, 'text': part.text, 'message_id': f'native-{len(records) + 1}'}
        records.append(native)
        write_json(self.path, records)
        result = {'message_id': native['message_id'], 'confirmed': True, 'text': part.text}
        if self.interrupt and part.text == 'partial-uncertain':
            checkpoint({'message_id': native['message_id']})
            raise ReadbackPending('synthetic_readback_delayed')
        return result

    async def inspect(self, target, part, key, receipt):
        if part.text == 'partial-uncertain' and not self.readback:
            return None
        native = next((row for row in self.records() if row['key'] == key), None)
        if native:
            return {'message_id': native['message_id'], 'confirmed': True, 'text': native['text']}
        return None


async def seed(root, expected):
    from cortex.contracts import Part, Session, Target
    from cortex.dispatch import Dispatcher
    from cortex.egress import Delivery, Egress
    from cortex.runtime.budget import ProcessBudget
    from cortex.runtime.pool import WorkerPool
    from cortex.store import Store

    state = root / 'state'
    store = Store(state / 'core.sqlite3')
    # Retired derived state can remain in an older database after upgrade.
    store.db.executescript('''
        CREATE TABLE thread_briefs (
          thread_key TEXT PRIMARY KEY, session_id TEXT NOT NULL DEFAULT '',
          conversation_id TEXT NOT NULL DEFAULT '', engine TEXT NOT NULL DEFAULT '',
          origin TEXT NOT NULL DEFAULT 'core_im', trust_scope TEXT NOT NULL DEFAULT 'unknown',
          workspace TEXT NOT NULL DEFAULT '', repo_key TEXT NOT NULL DEFAULT '',
          covered_through_turn INTEGER NOT NULL DEFAULT 0,
          source_updated_at REAL NOT NULL DEFAULT 0, brief_source TEXT NOT NULL,
          model TEXT NOT NULL DEFAULT '', summary TEXT NOT NULL DEFAULT '',
          brief_json TEXT NOT NULL, brief_text TEXT NOT NULL, updated_at REAL NOT NULL
        );
        INSERT INTO thread_briefs(thread_key,brief_source,brief_json,brief_text,updated_at)
        VALUES('legacy','snapshot','{}','retired synthetic state',1);
    ''')
    (state / 'workers').mkdir()
    pool = WorkerPool(None, state / 'workers', store=store, budget=ProcessBudget())
    config = json.loads((state / 'config.json').read_text())
    config['upgrade_rehearsal'] = str(root)
    config['pause_upgrade_worker'] = True
    dispatcher = Dispatcher(store, pool, factory='smoke_upgrade:rehearsal_worker', worker_config=config)
    run_task = None
    try:
        check(importlib.metadata.version('azimuthd') == '0.7.0', 'expected the released 0.7.0 distribution')
        check(store.schema_version == 13, 'the old release must create Schema 13')
        for name in SESSION_IDS:
            home = root / 'workspaces' / name
            home.mkdir(parents=True)
            store.put_session(Session(name, Target('mock', name, 'original-thread'), str(home), harness='mock',
                                      config={'base_instructions': 'synthetic instructions ' * 100,
                                              'fallback_harnesses': [], 'model_fallbacks': [],
                                              'model': 'default', 'owner_user_id': 'synthetic-owner'}))
        binding = store.session('binding')
        binding = replace(binding, harness='codex', native_session_id='synthetic-native-binding',
                          config={**binding.config, 'home': str(root / 'native-home'),
                                  'native_sessions': {'codex': 'synthetic-native-binding'},
                                  'model_binding': {'harness': 'codex', 'model': 'synthetic-model', 'pinned': True}})
        store.put_session(binding)
        pool._binding(binding)
        for name in ('queued', 'unsubmitted', 'lost', 'live'):
            store.ingest(name, name + '-first', (Part('text', text=name + '-first'),),
                         mode='queue', actor='synthetic-owner')
        boxes = {name: store.take_box(name) for name in ('unsubmitted', 'lost', 'live')}
        store.consumed(boxes['lost'].turn_id, (boxes['lost'].items[0].item_id,))
        for name in ('queued', 'lost', 'live'):
            store.ingest(name, name + '-next', (Part('text', text=name + '-next'),),
                         mode='queue', actor='synthetic-owner')
        store.issue_lease('live', boxes['live'].turn_id)
        await pool.acquire(store.session('live'), factory='smoke_upgrade:rehearsal_worker', config=config)
        run_task = asyncio.create_task(dispatcher.start(store.session('live'), boxes['live']))
        await until(lambda: (root / 'worker-started.json').exists(), 'old worker did not reach the pause')
        did = Egress(store).send('partial', 'partial-output', store.session('partial').target,
                                tuple(Part('text', text=value) for value in
                                      ('partial-confirmed', 'partial-uncertain', 'partial-unsent')))
        provider = RecordingProvider(root / 'native.json', interrupt=True)
        with Delivery(store, {}).owner():
            await delivery_tick(Delivery(store, {'mock': provider}))
        delivery = store.delivery(did)
        check(delivery['state'] == 'delivery_unknown', f'old partial delivery state {delivery["state"]}')
        check([row['state'] for row in delivery['receipts']] == ['delivered', 'sending', 'pending'],
              'old release did not retain the expected partial receipts')
        write_json(root / 'seed.json', {'schema': store.schema_version, 'snapshot': snapshot(store),
                                      'sessions': {name: asdict(store.session(name)) for name in SESSION_IDS},
                                      'boxes': {name: asdict(box) for name, box in boxes.items()},
                                      'partial': did, 'origins': import_origins(expected)})
        while not (root / 'finish-seed').exists():
            await asyncio.sleep(.05)
        await run_task
        write_json(root / 'old-worker-result.json', {'turn': dict(store.db.execute(
            'SELECT * FROM turns WHERE turn_id=?', (boxes['live'].turn_id,)).fetchone()),
            'origins': import_origins(expected)})
    finally:
        (root / 'worker-release').touch()
        if run_task is not None:
            await run_task
        await pool.close(force=True)
        store.close()


async def dispatch_pending(store, state):
    from azimuthd.core.host.composition.worker_dispatch import Dispatcher
    from azimuthd.core.custody.outbox import OutputProcessor
    from azimuthd.core.runtime.sessions.budget import ProcessBudget
    from azimuthd.core.runtime.sessions.pool import WorkerPool

    (state / 'current-workers').mkdir(exist_ok=True)
    pool = WorkerPool(None, state / 'current-workers', store=store, budget=ProcessBudget())
    dispatcher = Dispatcher(store, pool, factory='smoke_upgrade:rehearsal_worker',
                            worker_config={'upgrade_rehearsal': str(state.parent)})
    output = OutputProcessor(store)
    tasks = [asyncio.create_task(dispatcher.run()), asyncio.create_task(output.run())]
    try:
        def finished():
            for task in tasks:
                if task.done():
                    task.result()
                    raise AssertionError('a recovery service exited early')
            return not store.db.execute(
                "SELECT 1 FROM inbox WHERE state IN ('preparing','queued','staged','processing') LIMIT 1").fetchone()

        await until(finished, 'synthetic pending inputs did not settle')
        errors = [dict(row) for row in store.db.execute(
            "SELECT incident_key,code,detail FROM incidents WHERE resolved IS NULL")]
        check(not dispatcher.worker_failures, f'worker startup failures: {errors}')
        return errors
    finally:
        dispatcher.stop.set()
        output.stop.set()
        await asyncio.gather(*tasks)
        await dispatcher._drain_jobs()
        await pool.close(force=True)


def verify_native_outputs(records_before, records, deliveries, *, restored):
    """Check visible business results and report writes on each side of recovery."""
    check(records[:len(records_before)] == records_before, 'recovery changed existing native messages')
    metadata = {row['delivery_id']: row for row in deliveries}
    outputs = []
    business_turns = set()
    for record in records:
        delivery_id, ordinal = record['key'].rsplit(':', 1)
        delivery = metadata[delivery_id]
        request = json.loads(delivery['request'] or '{}')
        request_key = delivery['request_key']
        turn_id = request.get('source_turn_id')
        if request_key.startswith('worker-lost:'):
            kind = 'exception_notice'
            turn_id = request_key.removeprefix('worker-lost:')
        elif turn_id or request_key.startswith('turn:'):
            kind = 'business_reply'
            turn_id = turn_id or request_key.removeprefix('turn:')
            # The deterministic Mock emits one text part per business turn.
            identity = (delivery['source_session'], turn_id)
            check(identity not in business_turns, f'multiple business replies for one Mock turn {identity}')
            business_turns.add(identity)
        else:
            check(request_key == 'partial-output', f'unclassified rehearsal output {request_key}')
            kind = 'partial_output'
        outputs.append({**record, 'delivery_id': delivery_id, 'ordinal': int(ordinal),
                        'source_session': delivery['source_session'], 'request_key': request_key,
                        'source_turn_id': turn_id, 'kind': kind})
    existing = outputs[:len(records_before)]
    new = outputs[len(records_before):]
    notices = [(row['source_session'], row['source_turn_id']) for row in new
               if row['kind'] == 'exception_notice']
    check(len(notices) == len(set(notices)), 'multiple new exception notices for one turn')
    business = [row for row in outputs if row['kind'] == 'business_reply']
    new_business = [row for row in new if row['kind'] == 'business_reply']
    body_counts = {}
    for body in ('queued-first\nqueued-next', 'unsubmitted-first', 'lost-next', 'live-first', 'live-next'):
        total = sum(body in row['text'] for row in business)
        added = sum(body in row['text'] for row in new_business)
        check(total >= 1, f'business input did not reach output: {body}')
        if not restored:
            check(total == 1, f'normal upgrade produced multiple business replies: {body}')
        check(added <= 1, f'recovery produced multiple new business replies: {body}')
        body_counts[body] = {'existing': total - added, 'new': added, 'total': total}
    check(not any('lost-first' in row['text'] for row in business),
          'consumed unknown input was executed again')
    kinds = ('business_reply', 'exception_notice', 'partial_output')
    counts = {phase: {kind: sum(row['kind'] == kind for row in rows) for kind in kinds}
              for phase, rows in (('existing', existing), ('new', new), ('total', outputs))}
    return {'existing_native_outputs': existing, 'new_native_outputs': new,
            'native_write_counts': counts, 'business_body_counts': body_counts}


async def verify(root, expected, *, restored=False):
    from azimuthd.core.edge.ports.contracts import Part
    from azimuthd.core.custody.outbox import Delivery, Egress
    from azimuthd.core.runtime.sessions.budget import ProcessBudget
    from azimuthd.core.runtime.sessions.pool import WorkerPool, WorkerError
    from azimuthd.core.host.composition.ledger import Store

    state = root / ('restored' if restored else 'state')
    original = json.loads((root / 'seed.json').read_text())
    path = state / 'core.sqlite3'
    start = time.monotonic()
    live_worker = None
    store = Store(path)
    try:
        check(store.db.execute('SELECT brief_text FROM thread_briefs WHERE thread_key=?',
                               ('legacy',)).fetchone()[0] == 'retired synthetic state',
              'retired derived state prevented upgrade or was modified')
        migrated = snapshot(store)
        for table, rows in original['snapshot'].items():
            if table != 'schema':
                check(same_legacy_rows(rows, migrated[table]), f'{table} changed during migration')
        check(max(migrated['schema']) == store.schema_version, 'schema migration did not finish')
        check(store.db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok', 'SQLite integrity check')
        check(not store.db.execute('PRAGMA foreign_key_check').fetchall(), 'SQLite foreign key check')
        for name in SESSION_IDS:
            check(same_legacy_rows([original['sessions'][name]], [asdict(store.session(name))]),
                f'logical session {name} changed during migration')
        live = original['boxes']['live']['turn_id']
        lost = original['boxes']['lost']['turn_id']
        unsubmitted = original['boxes']['unsubmitted']['turn_id']
        check(store.active_turn('live')['turn_id'] == live, 'live turn identity changed')
        check(store.take_box('live') is None, 'active old turn was submitted twice')
        check(store.take_box('lost') is None, 'unknown old turn was submitted twice')
        binding = store.session('binding')
        binding_pool = WorkerPool(None, state / 'binding-check', store=store, budget=ProcessBudget())
        check(binding_pool._binding(binding) == (binding.workspace, binding.config['home']),
              'original native home binding changed')
        try:
            binding_pool._binding(replace(binding, workspace=str(root / 'wrong-workspace')))
        except WorkerError as exc:
            binding_error = exc.error
            check(binding_error['code'] == 'session_binding_mismatch', 'unexpected binding diagnostic')
        else:
            raise AssertionError('incompatible workspace silently replaced the native binding')
        await binding_pool.close()
    finally:
        store.close()
    # Reopen and compare the complete custody records before any resumption.
    store = Store(path)
    try:
        check(snapshot(store) == migrated, 'reopening changed migrated records')
        if not restored:
            (state / 'reattach-check').mkdir()
            pool = WorkerPool(None, state / 'reattach-check', store=store, budget=ProcessBudget())
            try:
                client = await pool.acquire(store.session('live'), factory='smoke_upgrade:rehearsal_worker',
                                            config={'db_path': store.path}, attach_only=True)
                check(client is not None, 'current version could not reconnect to the live old worker')
                hello = await client.refresh()
                marker = json.loads((root / 'worker-started.json').read_text())
                check(hello['busy'] and hello['active_request'], 'old worker lost its active request')
                check(client.pid == marker['pid'], 'upgrade replaced the live old worker')
                live_worker = {'original_pid': marker['pid'], 'reattached_pid': client.pid,
                               'hello': hello, 'turn_id': live}
                (root / 'worker-release').touch()
                await until(lambda: store.active_turn('live') is None, 'old worker did not complete after release')
            finally:
                await pool.detach()
        # The fixture knows that this particular box never entered a worker.
        store.defer_unsubmitted(unsubmitted)
        # Restoring Core cannot roll an IM back. Keep the same native ledger,
        # including messages confirmed after the saved database checkpoint.
        provider = RecordingProvider(root / 'native.json', readback=False)
        records_before = provider.records()
        did = original['partial']
        with Delivery(store, {}).owner():
            store.db.execute('UPDATE deliveries SET due=0 WHERE delivery_id=?', (did,))
            before = provider.records()
            await delivery_tick(Delivery(store, {'mock': provider}))
            uncertain = store.delivery(did)
            check(uncertain['state'] == 'delivery_unknown', 'unknown native part lost its recovery state')
            check(uncertain['receipts'][0]['state'] == 'delivered', 'confirmed part was downgraded')
            check(uncertain['receipts'][1]['receipt']['message_id'], 'unconfirmed native ID was lost')
            check(provider.records() == before, 'recovery wrote while native readback was unavailable')
        errors = await dispatch_pending(store, state)
        check(any(row['code'] == 'worker_lost' and row['incident_key'] == 'turn:' + lost for row in errors),
              'missing original worker-loss locator')
        row = store.db.execute('SELECT state,error FROM inbox WHERE source_key=?', ('lost-first',)).fetchone()
        check(row['state'] == 'unknown' and json.loads(row['error'])['code'] == 'worker_lost',
              'consumed input was replayed or lost its diagnostic')
        for name in ('queued', 'unsubmitted', 'lost', 'live'):
            for item in store.db.execute('SELECT * FROM inbox WHERE session_id=?', (name,)):
                uncertain_input = item['source_key'] == 'lost-first' or (restored and item['source_key'] == 'live-first')
                check(item['state'] == ('unknown' if uncertain_input else 'completed'),
                      f'{item["source_key"]} ended in {item["state"]}')
        provider.readback = True
        with Delivery(store, {}).owner():
            store.db.execute("UPDATE deliveries SET due=0 WHERE state IN ('pending','retrying','delivery_unknown')")
            while await delivery_tick(Delivery(store, {'mock': provider})):
                pass
        check(store.delivery(did)['state'] == 'delivered', 'partial output did not complete')
        check(Egress(store).send('partial', 'partial-output', store.session('partial').target,
                                 tuple(Part('text', text=value) for value in
                                       ('partial-confirmed', 'partial-uncertain', 'partial-unsent'))) == did,
              'reusing the original request key created another delivery')
        check(not store.db.execute("SELECT 1 FROM deliveries WHERE state!='delivered'").fetchone(),
              'a recovery output still has an outstanding delivery')
        check(store.delivery(did)['receipts'][0]['receipt'] ==
              json.loads(next(row['receipt'] for row in original['snapshot']['delivery_parts']
                              if row['delivery_id'] == did and row['ordinal'] == 0)),
              'confirmed receipt changed')
        records = provider.records()
        partial = [row for row in records if row['key'].startswith(did + ':')]
        check([row['text'] for row in partial] ==
              ['partial-confirmed', 'partial-uncertain', 'partial-unsent'], 'partial output order/count changed')
        check(len({row['key'] for row in records}) == len(records), 'duplicate native operation')
        deliveries = []
        if restored:
            # A rewind removes newer delivery rows, but their native messages
            # remain. Retain the earlier evidence to classify those messages.
            deliveries.extend(json.loads((root / 'upgrade-result.json').read_text())['snapshot']['deliveries'])
        deliveries.extend(dict(row) for row in store.db.execute('SELECT * FROM deliveries'))
        output_evidence = verify_native_outputs(records_before, records, deliveries, restored=restored)
        check(store.session('binding') == binding, 'native/model binding changed during resumption')
        result = {'ok': True, 'from_schema': original['schema'], 'to_schema': store.schema_version,
                  'restored': restored, 'recovery_seconds': time.monotonic() - start,
                  'native_records_before': len(records_before),
                  'new_native_writes': len(records) - len(records_before),
                  'partial_native_writes': len(partial),
                  'queued_body_count': output_evidence['business_body_counts']['queued-first\nqueued-next']['total'],
                  **output_evidence,
                  'live_worker': live_worker,
                  'binding_error': binding_error, 'unknown_delivery': uncertain,
                  'snapshot': snapshot(store), 'native_outputs': records, 'incidents': errors,
                  'origins': import_origins(expected)}
        write_json(root / ('restored-result.json' if restored else 'upgrade-result.json'), result)
    finally:
        store.close()


def backup_phase(root, expected):
    from azimuthd.core.host.lifecycle.update.config import Context
    from azimuthd.core.host.lifecycle.update.engine import backup

    path = backup(Context.load(root / 'state/config.json'), 'upgrade-rehearsal')
    check(path is not None, 'backup entry did not produce a SQLite snapshot')
    write_json(root / 'backup.json', {'path': str(path), 'origins': import_origins(expected)})


def old_restore_check(root, expected):
    from cortex.store import Store

    original = json.loads((root / 'seed.json').read_text())
    with closing(Store(root / 'restored/core.sqlite3')) as store:
        check(snapshot(store) == original['snapshot'], 'restored 0.7.0 snapshot differs from its checkpoint')
        write_json(root / 'old-restore.json', {'ok': True, 'schema': store.schema_version,
                                            'origins': import_origins(expected)})


def install(wheel, target, root):
    with (root / (target.name + '.log')).open('w') as log:
        subprocess.run([sys.executable, '-m', 'pip', 'install', '--no-index', '--disable-pip-version-check',
                        '--no-deps', '--no-compile', '--target', str(target), str(wheel)],
                       cwd=root, stdout=log, stderr=subprocess.STDOUT, check=True)


def environment(code):
    env = dict(os.environ)
    for key in ('CORTEX_API_URL', 'CORTEX_TASK_TOKEN', 'CORTEX_TASK_API_TOKEN', 'AZIMUTHD_CONFIG',
                'CORTEX_CONFIG', 'CORTEX_CONFIG_FILE'):
        env.pop(key, None)
    env.update(PYTHONPATH=os.pathsep.join((str(code), str(SCRIPT.parent))),
               PYTHONDONTWRITEBYTECODE='1', AZIMUTHD_PLUGINS='none',
               AZIMUTHD_NO_UPDATE_CHECK='1', AZIMUTHD_NO_AUTO_UPDATE='1')
    return env


def run(code, root, phase, *, log=None):
    command = [sys.executable, str(SCRIPT), '--phase', phase, '--output', str(root), '--expected', str(code)]
    return subprocess.run(command, cwd=root, env=environment(code), stdout=log,
                          stderr=subprocess.STDOUT if log else None, check=True)


def cli(code, root, *arguments):
    module = 'cortex.cli' if (Path(code) / 'cortex/cli.py').is_file() else 'azimuthd.core.host.lifecycle.cli'
    invoke = (f'import sys; from {module} import main; '
              'from smoke_upgrade import import_origins; '
              'main(sys.argv[2:]); import_origins(sys.argv[1])')
    result = subprocess.run([sys.executable, '-c', invoke, str(code), *map(str, arguments)],
                            cwd=root, env=environment(code), text=True, capture_output=True)
    with (root / 'cli.jsonl').open('a') as log:
        log.write(json.dumps({'code': str(code), 'arguments': list(map(str, arguments)),
                              'returncode': result.returncode, 'stdout': result.stdout, 'stderr': result.stderr}) + '\n')
    check(result.returncode == 0, f'CLI failed {arguments}: {result.stderr}')
    return json.loads(result.stdout)


def rehearse(args):
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()
    old = root / 'old-installed'
    install(args.old_wheel.resolve(strict=True), old, root)
    if args.current_wheel:
        current = root / 'current-installed'
        install(args.current_wheel.resolve(strict=True), current, root)
    else:
        current = (args.current_source.resolve(strict=True) / 'src')
    state = root / 'state'
    cli(old, root, 'init', '--data-dir', state, '--platform', 'mock', '--harness', 'mock',
        '--no-bundled', '--without-renderer', '--json')
    initial = cli(old, root, 'chat', '--config', state / 'config.json', '--harness', 'mock',
                  '--once', 'old-package-ping', '--json')
    check(initial['ok'] and 'old-package-ping' in initial['text'] and initial['receipts'],
          'old package native chat did not produce a confirmed output')
    routes_path = state / 'routes.json'
    routes = json.loads(routes_path.read_text())
    routes.setdefault('model_roles', {})['distill'] = {'harness': 'mock', 'model': 'retired-distill'}
    write_json(routes_path, routes)
    configuration = {name: (state / name).read_bytes() for name in ('config.json', 'routes.json')}
    with (root / 'seed.log').open('w') as seed_log:
        seed_process = subprocess.Popen([sys.executable, str(SCRIPT), '--phase', 'seed', '--output', str(root),
                                         '--expected', str(old)], cwd=root, env=environment(old),
                                        stdout=seed_log, stderr=subprocess.STDOUT)
        try:
            async def ready():
                await until(lambda: (root / 'seed.json').exists() or seed_process.poll() is not None,
                            'old fixture did not become ready')
                check(seed_process.poll() is None, f'old seed failed, see {root / "seed.log"}')
            asyncio.run(ready())
            run(current, root, 'backup')
            with (root / 'upgrade.log').open('w') as log:
                run(current, root, 'verify', log=log)
        finally:
            (root / 'worker-release').touch()
            (root / 'finish-seed').touch()
            check(seed_process.wait() == 0, f'old worker failed, see {root / "seed.log"}')
    current_chat = cli(current, root, 'chat', '--config', state / 'config.json', '--harness', 'mock',
                       '--once', 'current-package-ping', '--json')
    check(current_chat['ok'] and current_chat['receipts'], 'current chat did not return a receipt')
    check(all((state / name).read_bytes() == content for name, content in configuration.items()),
          'upgrade changed an existing configuration or route')
    restored = root / 'restored'
    restored.mkdir(mode=0o700)
    backup = Path(json.loads((root / 'backup.json').read_text())['path'])
    with closing(sqlite3.connect(backup)) as source, closing(sqlite3.connect(restored / 'core.sqlite3')) as dest:
        source.backup(dest)
    run(old, root, 'old-restore')
    with (root / 'restore.log').open('w') as log:
        run(current, root, 'restore-verify', log=log)
    result = {'ok': True, 'seconds': time.monotonic() - started, 'old_wheel': str(args.old_wheel.resolve()),
              'current': str(current), 'installed_candidate': bool(args.current_wheel),
              'upgrade': str(root / 'upgrade-result.json'), 'restore': str(root / 'restored-result.json'),
              'cli': str(root / 'cli.jsonl')}
    write_json(root / 'result.json', result)
    print(json.dumps(result, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--old-wheel', type=Path, help='Released azimuthd 0.7.0 wheel')
    candidate = parser.add_mutually_exclusive_group()
    candidate.add_argument('--current-source', type=Path, help='Candidate repository with src/')
    candidate.add_argument('--current-wheel', type=Path, help='Candidate wheel, installed without source fallback')
    parser.add_argument('--output', type=Path, required=True, help='Fresh isolated evidence directory')
    parser.add_argument('--phase', choices=('seed', 'backup', 'verify', 'old-restore', 'restore-verify'),
                        help=argparse.SUPPRESS)
    parser.add_argument('--expected', type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.phase:
        root = args.output.resolve()
        if args.phase == 'seed':
            asyncio.run(seed(root, args.expected))
        elif args.phase == 'backup':
            backup_phase(root, args.expected)
        elif args.phase == 'old-restore':
            old_restore_check(root, args.expected)
        else:
            asyncio.run(verify(root, args.expected, restored=args.phase == 'restore-verify'))
    else:
        if not args.old_wheel or not (args.current_source or args.current_wheel):
            parser.error('--old-wheel and one of --current-source/--current-wheel are required')
        rehearse(args)


if __name__ == '__main__':
    main()
