import importlib
import inspect
import os
from pathlib import Path
import subprocess
from runpy import run_path
import sys
from types import SimpleNamespace

import pytest

from azimuthd.core.runtime.sessions.generation import GenerationImage
from azimuthd.core.runtime.sessions.idle_retirement import IdleRetirement


def test_worker_shard_pins_source_and_resource_after_checkout_changes(tmp_path, monkeypatch):
    source = tmp_path / 'src'
    package = source / 'phase_b_fixture'
    package.mkdir(parents=True)
    (package / '__init__.py').touch()
    lazy = package / 'lazy.py'
    lazy.write_text('def answer():\n    return "old"\n')
    data = package / 'resource'
    data.write_bytes(b'old-data')
    unrelated = source / 'azimuthd/surfaces/slack/product/native_host.py'
    unrelated.parent.mkdir(parents=True)
    unrelated.write_text('raise RuntimeError("wrong role")\n')
    (tmp_path / "pyproject.toml").write_text('[tool.azimuthd.generation-exclude]\nworker=["azimuthd/surfaces/slack/product/native_host.py"]\n')
    checkout = SimpleNamespace(root=tmp_path, journal_path=tmp_path / 'journal', generation=lambda: 'old-commit')
    image = GenerationImage.capture(checkout, role='worker').install()
    monkeypatch.syspath_prepend(str(source))
    try:
        lazy.write_text('def answer():\n    return "new"\n')
        data.unlink()
        module = importlib.import_module('phase_b_fixture.lazy')
        assert module.answer() == 'old'
        assert 'return "old"' in inspect.getsource(module.answer)
        assert image.read_bytes('phase_b_fixture/resource') == b'old-data'
        assert 'azimuthd.surfaces.slack.product.native_host' not in image.modules
        with pytest.raises(ModuleNotFoundError, match='another Cortex process'):
            image.finder.find_spec('azimuthd.surfaces.slack.product.native_host')
    finally:
        image.uninstall()
        for name in ('phase_b_fixture.lazy', 'phase_b_fixture'):
            sys.modules.pop(name, None)


@pytest.fixture(scope='module')
def generation_checkout(tmp_path_factory):
    """Capture exactly the shipped source, independent of the outer checkout."""
    source = Path(__file__).resolve().parents[2]
    root = tmp_path_factory.mktemp('generation')
    resolve_members = run_path(str(source / 'scripts/package_members.py'))['declared_members']
    members = resolve_members(source, 'sdist')
    for name in ('pyproject.toml', *(n for n in members if n.startswith('src/'))):
        dest = root / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes((source / name).read_bytes())
    for args in [('init', '--template='), ('add', '-f', 'src', 'pyproject.toml'),
                 ('-c', 'user.name=Test', '-c', 'user.email=test@example.org',
                  '-c', 'commit.gpgsign=false', 'commit', '-m', 'generation fixture')]:
        subprocess.run(['git', '-C', str(root), *args], check=True, capture_output=True)
    return root


@pytest.mark.parametrize('backend', ['codex', 'agy', 'dsh'])
def test_source_worker_runs_native_adapter_without_heavy_imports(backend, tmp_path, generation_checkout):
    root = generation_checkout
    code = r"""
import asyncio, json, sys
from dataclasses import asdict, replace
from pathlib import Path
from azimuthd.core.runtime.sessions.generation import Checkout, GenerationImage
from azimuthd.core.host.lifecycle.bootstrap import WorkerContext
root, work, backend = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
checkout = Checkout(root, work)
with checkout.locked():
    image = GenerationImage.capture(checkout, role='worker').install()
from azimuthd.core.host.composition.worker import WorkerHandler
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.cognition.projection.prompts import build_plan_async
import azimuthd.core.host.composition.turns
from azimuthd.harnesses.common.stream_guard import StreamGuard

async def check():
    session = Session('s', Target('slack', 'private'), str(work), backend)
    ctx = WorkerContext(image.generation, asdict(session), image, work)
    worker = WorkerHandler(context=ctx, config={'db_path': str(work/'worker.sqlite')})
    try:
        for platform in ('slack', 'qq'):
            await build_plan_async(replace(worker.session, target=Target(platform, '1')), generation=image.generation)
        # QQ history projection imports the media-reference parser even for
        # an ordinary text snapshot. This was missed by the synthetic plan.
        from azimuthd.surfaces.qq.gateway.protocol.history import iter_snapshot_tagged_messages
        from azimuthd.surfaces.qq.gateway.protocol.attachments import prompt_history_media_references
        prior = {'message_id': '1', 'text': 'earlier'}
        assert iter_snapshot_tagged_messages({'recent': [prior]}) == [('history', prior)]
        assert prompt_history_media_references(prior) == []

        # Resolve and instantiate the same adapter the generation-pinned worker
        # will use. No native executable or account is needed for this contract.
        adapter = worker.harness._factory(backend)()
        try:
            if backend == 'codex':
                from azimuthd.harnesses.codex.codex import CodexHarness, AsyncJsonlAppServer
                assert type(adapter) is CodexHarness
                assert adapter.server_factory is AsyncJsonlAppServer
                guard = StreamGuard('http://127.0.0.1:1/v1', {}, direct=True)
                try:
                    await guard.start()
                finally:
                    await guard.close()
            elif backend == 'agy':
                from azimuthd.harnesses.agy.agy import AgyHarness, AgyAcpSession
                assert type(adapter) is AgyHarness
                assert adapter.core_factory is AgyAcpSession
            else:
                from azimuthd.harnesses.dsh.dsh import DshHarness, HookedDriver, DshDriver
                assert type(adapter) is DshHarness
                assert adapter.driver_factory is HookedDriver and issubclass(HookedDriver, DshDriver)
        finally:
            await adapter.close()
    finally:
        await worker.close()
    forbidden = {'aiohttp','multidict','yarl','jsonschema','rpds','yaml','fastapi','pydantic','pydantic_core','PIL'}
    assert not (forbidden & {name.partition('.')[0] for name in sys.modules}), forbidden & sys.modules.keys()
    print(json.dumps({line.split(':')[0]: int(line.split()[1])
        for line in Path('/proc/self/smaps_rollup').read_text().splitlines()
        if line.startswith(('Rss:', 'Pss:'))}))

asyncio.run(check())
"""
    result = subprocess.run([sys.executable, '-c', code, str(root), str(tmp_path), backend],
                            env={**os.environ, 'PYTHONPATH': str(root / 'src')},
                            text=True, capture_output=True, check=False)
    assert result.returncode == 0, result.stderr
    print(backend, result.stdout.strip())


def test_adaptive_window_keeps_warm_workers_and_prioritizes_expensive_idle():
    policy = IdleRetirement()
    kwargs = dict(idle_count=5, pool_ratio=.4, anon_bytes=25 * 1024**2, release_pending=False)
    assert policy.window(600, **kwargs) == (600, 'normal')
    assert policy.window(600, **(kwargs | {'idle_count': 11})) == (120, 'pool_pressure')
    assert policy.window(600, **(kwargs | {'pool_ratio': .9})) == (120, 'pool_pressure')
    assert policy.window(600, **(kwargs | {'anon_bytes': 300 * 1024**2})) == (75, 'high_anon')
    assert policy.window(600, **(kwargs | {'release_pending': True})) == (75, 'release_pending')
    assert policy.window(30, **(kwargs | {'release_pending': True})) == (30, 'release_pending')


@pytest.mark.asyncio
async def test_qq_shares_connections_without_sharing_group_state_or_auth(tmp_path):
    from azimuthd.surfaces.qq.product.media import MediaAdapter
    from azimuthd.surfaces.qq.source.transport_pool import QQTransportPool
    pool = QQTransportPool()

    def adapter(auth):
        return MediaAdapter.from_config({'base_url': 'http://localhost:1234',
                                         'headers': {'Authorization': auth}},
                                        artifact_dir=tmp_path, transport_pool=pool)
    first, second, other = adapter('a'), adapter('a'), adapter('b')
    try:
        assert first.qq.client is not second.qq.client
        assert first.qq.client._transport.entry is second.qq.client._transport.entry
        assert first.client._transport.entry is second.client._transport.entry
        assert first.qq.client._transport.entry is not other.qq.client._transport.entry
        first.qq.poll_health['successful_polls'] = 1
        first.qq.client.cookies.set('test', 'only-first')
        assert second.qq.poll_health['successful_polls'] == 0
        assert not second.qq.client.cookies
        await first.close()
        assert second.qq.client._transport.entry.users == 1
    finally:
        for instance in (first, second, other):
            await instance.close()
    assert not pool.entries


def test_qq_shared_unscoped_reader_does_not_share_source_bound_views(tmp_path):
    from azimuthd.core.host.composition.ledger import Store
    from azimuthd.surfaces.qq.product.business_store import BusinessStore, SharedUnscopedReader
    from azimuthd.surfaces.qq.product.business_migration import BusinessMigration
    core = Store(tmp_path / 'core.sqlite')
    BusinessMigration(core)
    shared = SharedUnscopedReader(core.path)
    a = BusinessStore(core.path, 'a', unscoped_reader=shared)
    b = BusinessStore(core.path, 'b', unscoped_reader=shared)
    try:
        with a._schedule_connect((), readonly=True) as first, b._schedule_connect((), readonly=True) as second:
            assert first is second
            with pytest.raises(Exception, match='no such function'):
                first.execute('select qq_origin()')
        with a._schedule_connect(()) as first, b._schedule_connect(()) as second:
            assert first is not second
            assert first.execute('select qq_origin()').fetchone()[0] == 'a'
            assert second.execute('select qq_origin()').fetchone()[0] == 'b'
    finally:
        shared.close()
        core.close()


def test_lazy_provider_does_not_eagerly_activate_or_close_unused_factory(monkeypatch):
    from azimuthd.core.host.composition.service import LazyProviders

    initialized = []
    route = object()

    def load(name):
        initialized.append(name)
        return lambda cfg, root: SimpleNamespace(route_table=None)
    monkeypatch.setattr('azimuthd.core.edge.ports.components.load', load)
    providers = LazyProviders({'providers': {'a': {'factory': 'a'}, 'b': {'factory': 'b'}}}, route)
    assert 'a' in providers and list(providers.opened()) == []
    assert providers['a'] is providers['a']
    assert providers['a'].route_table is route
    assert initialized == ['a']

@pytest.mark.asyncio
async def test_idle_sweep_preserves_presentation_watch_and_running_tools(tmp_path):
    import time
    from azimuthd.core.edge.ports.contracts import Part, Session, Target
    from azimuthd.core.runtime.sessions.budget import ProcessBudget
    from azimuthd.core.runtime.sessions.pool import WorkerPool
    from azimuthd.core.host.composition.ledger import Store

    class Budget(ProcessBudget):
        def tools_active(self, token):
            return token == 'tools'

    class Client:
        busy = False
        connected = True
        generation = 'generation'
        idle_since = time.monotonic() - 130

        def __init__(self, token):
            self.token = token
            self.pid = 1
            self.process = SimpleNamespace(returncode=None, birth='test')
            self.socket_path = 'test-socket'
            self.closed = False

        async def refresh(self):
            return {}

        async def close(self):
            self.closed = True

    store = Store(tmp_path / 'core.sqlite')
    pool = WorkerPool(None, tmp_path, store=store, budget=Budget(), idle_retirement={'warm_workers': 1})
    try:
        clients = {name: Client(name) for name in ('presenting', 'watch', 'tools', 'oldest', 'newer')}
        for name in clients:
            store.put_session(Session(name, Target('mock', name), str(tmp_path)))
        clients['oldest'].idle_since -= 50
        store.ingest('presenting', 'input', (Part('text', text='hi'),))
        box = store.take_box('presenting')
        store.db.execute("UPDATE turns SET state='presenting' WHERE turn_id=?", (box.turn_id,))
        store.db.execute("INSERT INTO wakeups(wakeup_id,session_id,request_key,kind,state,spec,due_at,created_at,updated_at) "
                         "VALUES('watch','watch','watch','systemd_unit','armed','{}',0,0,0)")
        pool.clients.update(clients)
        assert await pool.reclaim_idle() == 1
        assert clients['oldest'].closed
        assert not any(clients[name].closed for name in ('presenting', 'watch', 'tools', 'newer'))
    finally:
        store.close()


def test_worker_source_shard_initialization_uses_less_private_memory(tmp_path, generation_checkout):
    root = generation_checkout
    code = """
import json,sys
from pathlib import Path
from azimuthd.core.runtime.sessions.generation import Checkout, GenerationImage
checkout = Checkout(sys.argv[1], sys.argv[2])
with checkout.locked():
    image = GenerationImage.capture(checkout, role=sys.argv[3] or None)
print(json.dumps(dict(source=image.memory_bytes, files=len(image.files), **{
    line.split(':')[0]: int(line.split()[1])
    for line in Path('/proc/self/smaps_rollup').read_text().splitlines()
    if line.startswith(('Rss:', 'Pss:'))})))
"""
    import json
    baseline, worker = [
        json.loads(subprocess.check_output([sys.executable, '-c', code, str(root), str(tmp_path), role],
                                           env={**os.environ, 'PYTHONPATH': str(root/'src')}))
        for role in ('', 'worker')
    ]
    print('full image', baseline, 'worker image', worker)
    assert worker['files'] < baseline['files']
    assert worker['source'] < baseline['source']
    # Compare fresh interpreters on the same host, same worktree, same import
    # path; this checks the image's footprint, not the entire live worker SLO.
    assert worker['Pss'] < baseline['Pss']


def test_pinned_package_does_not_find_new_checkout_module(tmp_path, monkeypatch):
    source = tmp_path / 'src'
    package = source / 'phase_b_pin'
    package.mkdir(parents=True)
    (package / '__init__.py').write_text('from pkgutil import extend_path\n__path__ = extend_path(__path__, __name__)\n')
    external = tmp_path / 'external'
    (external / 'phase_b_pin').mkdir(parents=True)
    (external / 'phase_b_pin' / 'extension.py').write_text('VALUE = "external"\n')
    monkeypatch.syspath_prepend(str(external))
    monkeypatch.syspath_prepend(str(source))
    root = importlib.import_module('phase_b_pin')  # Bootstrap ancestor already loaded.
    old = GenerationImage(source, 'old', {'phase_b_pin/__init__.py': (package/'__init__.py').read_bytes()})
    try:
        old.install()
        (package / 'added.py').write_text('VALUE = "new"\n')
        importlib.invalidate_caches()
        with pytest.raises(ModuleNotFoundError):
            importlib.import_module('phase_b_pin.added')
        assert importlib.import_module('phase_b_pin.extension').VALUE == 'external'
        old.uninstall()
        new = GenerationImage(source, 'new', {f'phase_b_pin/{name}': (package/name).read_bytes()
                                               for name in ('__init__.py', 'added.py')})
        try:
            new.install()
            assert importlib.import_module('phase_b_pin.added').VALUE == 'new'
        finally:
            new.uninstall()
    finally:
        old.uninstall()
        for name in ('phase_b_pin.added', 'phase_b_pin.extension', root.__name__):
            sys.modules.pop(name, None)


def test_generation_helper_inherits_the_same_import_boundary(tmp_path):
    import azimuthd.core.runtime.sessions.generation as generation
    src = tmp_path / 'src'
    pkg = src / 'helper_fixture'
    pkg.mkdir(parents=True)
    tracked = Path(generation.__file__).read_bytes()
    helper = b"""try:
    import helper_fixture.added
except ModuleNotFoundError:
    print('pinned')
else:
    raise AssertionError('helper read code from the mutable checkout')
"""
    image = GenerationImage(src, 'old', {
        'cortex/runtime/generation.py': tracked, 'helper_fixture/probe.py': helper,
    })
    (pkg / 'added.py').write_text('VALUE = "new"\n')
    with image.helper_argv(sys.executable, 'helper_fixture.probe') as (argv, fds):
        assert subprocess.check_output(argv, pass_fds=fds, env={**os.environ, 'PYTHONPATH': str(src)},
                                       text=True).strip() == 'pinned'
