import asyncio
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

import pytest
import httpx

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.host.composition.route_bindings import StoredBindings
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.lifecycle.update import catalog, engine, gate, install, scheduler
from azimuthd.core.host.lifecycle.update.config import Context, Policy, no_check, no_install
from azimuthd.core.host.lifecycle.update.im_commands import parse


def ctx_at(tmp, spec=False):
    path = tmp / 'config.json'
    path.write_text(json.dumps({'state_dir': str(tmp), 'auto_update': spec}))
    path.chmod(0o600)
    return Context.load(path)


@pytest.mark.parametrize('value,enabled,notify', [(False, False, True), (True, True, True),
    ('notify', False, True), ({'notify': False}, False, False)])
def test_policy(value, enabled, notify):
    p = Policy.parse(value)
    assert (p.enabled, p.notify, p.scope, p.check_interval_hours, p.notify_cache_hours) == (
        enabled, notify, 'stable', 6, 24)


@pytest.mark.parametrize('bad', [None, 1, 'yes', {'enabled': 1}, {'notify': 'false'},
    {'extra': 1}, {'check_interval_hours': 0}, {'check_interval_hours': 169},
    {'check_interval_hours': float('nan')}, {'dsh_profiles': ['../../no']},
    {'restart_command': 'bash'}, {'restart_command': []}, {'systemd_units': ['-no.service']},
    {'restart_command': ['supervisorctl', 'restart', 'all']},
    {'npm_registry_url': 'https://user:pw@example.org'}, {'npm_registry_url': 'https://example.org/path'}])
def test_bad_policy(bad):
    with pytest.raises(ValueError):
        Policy.parse(bad)


def test_emergency_controls(monkeypatch, tmp_path):
    ctx = ctx_at(tmp_path, True)
    assert no_install() and no_check()
    assert engine.update(ctx) == {'status': 'disabled_by_env'}
    assert engine.check(ctx)['status'] == 'disabled_by_env'
    assert not (tmp_path / 'update.lock').exists()
    monkeypatch.delenv('AZIMUTHD_NO_AUTO_UPDATE')
    monkeypatch.delenv('AZIMUTHD_NO_UPDATE_CHECK')
    monkeypatch.setenv('CI', 'true')
    assert not no_check() and no_install()
    monkeypatch.setenv('CI', 'false')
    assert not no_install()


@pytest.mark.parametrize('kind,expected', [
    ('plain', 'venv'), ('checkout', 'git_checkout'), ('missing', 'git_checkout'),
    ('editable', 'git_checkout'), ('container', 'docker'), ('pipx', 'pipx'),
    ('uv', 'uv_tool'), ('pep668_venv', 'venv'), ('pep668_system', 'system_managed'), ('system', 'system_managed'),
    ('unwritable', 'unwritable'), ('missing_manager', 'installer_unavailable')])
def test_install_matrix(kind, expected, monkeypatch, tmp_path):
    from email.message import Message
    from azimuthd import core

    site = tmp_path / 'site'
    site.mkdir()
    monkeypatch.setattr(core, '__file__', str(site / 'azimuthd/core/__init__.py'))
    monkeypatch.setattr(sys, 'prefix', str(tmp_path))
    if kind in ('system', 'pep668_system'):
        monkeypatch.setattr(sys, 'base_prefix', str(tmp_path))
    monkeypatch.setattr(install.sysconfig, 'get_path', lambda field: str(site))
    monkeypatch.setattr(install.shutil, 'which', lambda n: None if kind == 'missing_manager' else n)
    headers = Message()
    headers.add_header('Provides-Extra', 'rendering')
    headers.add_header('Provides-Extra', 'slack')
    d = SimpleNamespace(version='0.2.1', metadata=headers, locate_file=lambda _: site,
                        requires=['Pillow>=12; extra == "rendering"'],
                        read_text=lambda _: '{"dir_info":{"editable":true}}' if kind == 'editable' else None)
    def distribution(name):
        if name.lower() == 'pillow':
            return SimpleNamespace(version='12.2', locate_file=lambda _: site)
        if kind == 'missing':
            raise install.metadata.PackageNotFoundError()
        return d
    monkeypatch.setattr(install.metadata, 'distribution', distribution)
    if kind in ('pipx', 'missing_manager'):
        (tmp_path / 'pipx_metadata.json').write_text('{"main_package":{"package_or_url":"azimuthd[slack]"}}')
    if kind == 'uv':
        (tmp_path / 'uv-receipt.toml').write_text('[tool]\nrequirements=[{name="azimuthd",extras=["slack"]}]\n')
    if kind == 'container':
        monkeypatch.setenv('AZIMUTHD_CONTAINER', '1')
    if kind.startswith('pep668_'):
        (site / 'EXTERNALLY-MANAGED').touch()
    if kind == 'unwritable':
        site.chmod(0o555)
    cfg = {'checkout': '/source'} if kind == 'checkout' else {'platforms': ['slack']} if kind in ('plain', 'pep668_venv') else {}
    found = install.detect_install_method(cfg)
    assert found.method == expected
    if expected in ('venv', 'uv_tool', 'pipx'):
        assert found.extras == ('rendering', 'slack')
        assert 'azimuthd[rendering,slack]==0.3.0' in install.manager_argv(found, '0.3.0', 'http://localhost/simple')


def test_version_filtering():
    releases = {v: [{'yanked': v == '9.0.0'}] for v in [
        '0.2.2', '0.3.0', '0.2.20', '2.0.0', '5.0.0rc1', '3.0.0.dev0', '7.0.0b1', '8.0.0a1', '9.0.0']}
    choices = catalog._pypi({'releases': releases})
    assert set(choices) == {'0.2.2', '0.2.20', '0.3.0', '2.0.0'}
    assert catalog.select(choices, '0.2.1', 'stable') == '2.0.0'
    assert catalog.select(choices, '0.2.1', 'minor') == '0.3.0'
    assert catalog.select(choices, '0.2.1', 'patch') == '0.2.20'
    assert catalog.select(choices, '0.2.1', 'patch', excluded=['0.2.20']) == '0.2.2'
    assert catalog.select(['1.0.0-alpha', '1.0.0+custom', '1.0.0'], '0.2.1', 'stable', npm=True) == '1.0.0'


def test_native_update_keeps_legacy_registry_and_profile_outcomes():
    from types import SimpleNamespace
    from azimuthd.core.edge.ports.harness_registry import update_adapter

    adapter = update_adapter()
    policy = SimpleNamespace(npm='https://registry.example.org', sync_dsh_plugin=False)
    ctx = SimpleNamespace(policy=policy)
    state = {}
    calls = []

    def sync(ctx, state, target):
        calls.append(target)
        return [{'profile': 'tui', 'status': 'updated'}]

    assert adapter.registry_url(policy) == 'https://registry.example.org/' + catalog.NPM_PACKAGE
    adapter.post_update(ctx, state, '0.8.0', sync=sync)
    assert calls == [] and state == {}
    policy.sync_dsh_plugin = True
    adapter.post_update(ctx, state, '0.8.0', sync=sync)
    assert calls == ['0.8.0'] and state['dsh'] == [{'profile': 'tui', 'status': 'updated'}]


def test_backup_barrier_and_busy(tmp_path):
    ctx = ctx_at(tmp_path)
    with closing(Store(ctx.db)) as store:
        s = Session('s', Target('slack', 'local'), str(tmp_path))
        store.put_session(s)
        store.ingest('s', 'event', (Part('text', text='test'),), target=s.target)
        Egress(store).send('s', 'd', s.target, (Part('text', text='test'),))
        with engine.lock(gate.admission_path(ctx.db)) as locked:
            assert locked and gate.admission_paused(ctx.db)
            with engine.lock(gate.admission_path(ctx.db)) as concurrent:
                assert concurrent is False
            assert store.take_box('s') is None
            assert store.claim_delivery() is None
            assert not engine.busy(ctx.db, barrier=True)
        box = store.take_box('s')
        assert box and engine.busy(ctx.db)
        store.db.execute("UPDATE turns SET state='completed'")
        assert not engine.busy(ctx.db)
        assert store.claim_delivery() and engine.busy(ctx.db)
        store.db.execute("UPDATE deliveries SET state='retrying'")
        assert engine.busy(ctx.db)
        for i in range(4):
            latest = engine.backup(ctx, f'1.0.{i}')
        assert oct(latest.stat().st_mode & 0o777) == '0o600'
        assert len(list(latest.parent.glob('*.bak'))) == 3
        with closing(sqlite3.connect(latest)) as copied:
            assert copied.execute("SELECT state FROM deliveries").fetchone()[0] == 'retrying'


def test_cli_config_modes_and_dry_run(monkeypatch, tmp_path, capsys):
    from azimuthd.core.host.lifecycle.cli import main
    ctx = ctx_at(tmp_path)
    monkeypatch.delenv('AZIMUTHD_NO_AUTO_UPDATE')
    monkeypatch.delenv('AZIMUTHD_NO_UPDATE_CHECK')
    monkeypatch.setenv('CI','false')
    monkeypatch.setattr(engine, 'detect_install_method', lambda _: install.Installation('venv', '0.2.1'))
    monkeypatch.setattr(engine, 'refresh', lambda c, s, **kw: s.update(
        pypi_versions=['0.2.2'], latest_pypi='0.2.2', last_check_at=12) or 'checked')
    def cli(*argv):
        main(['update', '--config', str(ctx.path), '--json', *argv])
        return json.loads(capsys.readouterr().out)
    assert cli('--dry-run')['target'] == '0.2.2'
    assert not (tmp_path / 'update-state.json').exists()
    assert cli('--enable', '--interval-hours', '12', '--scope', 'minor',
               '--restart-policy', 'manual', '--dsh-sync', 'off')['mode'] == 'auto'
    assert cli('--status')['check_interval_hours'] == 12
    assert cli('--disable')['mode'] == 'off'
    assert cli('--notify')['mode'] == 'notify'
    assert cli('--auto')['status'] == 'automatic_disabled'
    assert cli('--check')['available'] == '0.2.2'
    assert oct(ctx.path.stat().st_mode & 0o777) == '0o600'


def test_busy_and_blacklist_without_installer(monkeypatch, tmp_path):
    ctx = ctx_at(tmp_path, True)
    monkeypatch.delenv('AZIMUTHD_NO_AUTO_UPDATE')
    monkeypatch.delenv('AZIMUTHD_NO_UPDATE_CHECK')
    monkeypatch.setenv('CI','false')
    monkeypatch.setattr(sys, 'prefix', str(tmp_path))
    monkeypatch.setattr(engine, 'detect_install_method', lambda _: install.Installation('venv', '0.2.1'))
    monkeypatch.setattr(engine, '_version', lambda _: '0.2.1')
    monkeypatch.setattr(engine, 'refresh', lambda c, s, **kw: s.update(pypi_versions=['0.2.2']))
    monkeypatch.setattr(engine, 'busy', lambda *_a, **_kw: True)
    assert engine.update(ctx, automatic=True)['status'] == 'deferred_busy'
    state = engine.load_state(ctx)
    state['failed_versions'] = {'0.2.2': {}}
    engine.save_state(ctx, state)
    assert engine.update(ctx, automatic=True)['status'] == 'blocked_failed_version'
    assert engine.update(ctx, automatic=True, force=True)['status'] == 'deferred_busy'


@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['slack', 'qq'])
@pytest.mark.parametrize('visibility', ['private', 'semi_public', 'public'])
async def test_im_delivers_and_edits(platform, visibility, tmp_path, monkeypatch):
    from azimuthd.core.authority.task_authority import admit_native
    from azimuthd.plugins.preferences import profiles
    from azimuthd.surfaces.qq.product.bindings import build_session, build_subthread_session
    from azimuthd.surfaces.qq.product.configuration import parse_route
    from azimuthd.surfaces.qq.source.ingress import QQIngress
    from azimuthd.surfaces.slack.source.ingress import SlackIngress

    monkeypatch.setenv('AZIMUTHD_NO_UPDATE_CHECK', '1')
    monkeypatch.setenv('AZIMUTHD_NO_AUTO_UPDATE', '1')
    ctx = ctx_at(tmp_path, {'restart_command': ['true']})
    with closing(Store(ctx.db)) as store:
        store.plugin_config = {'providers': {platform: {'owner_user_id': '101'}}}
        channel = '74023' if platform == 'qq' else '123'
        if platform == 'qq' and visibility != 'public':
            registry = tmp_path / 'preferences.json'
            registry.write_text(json.dumps({
                'schema_version': 1, 'revision': 1, 'team_id': 'T1', 'owner_user_id': 'U1',
                'global': [], 'tags': {}, 'channels': {}, 'profiles': {},
            }))
            workspace = tmp_path / 'qq-workspace'
            workspace.mkdir()
            raw = {'db_path':str(tmp_path/'qq-state.sqlite3'), 'media_root':str(tmp_path/'media'),
                   'authorized_senders':['101'], 'bot_qq_id':'102',
                   'codex':{'executable':sys.executable}, 'bindings':{channel:{
                       'group_id':channel,'workspace':str(workspace),'env_path':str(workspace/'.venv'),
                       'access':visibility,'agent':'codex'}}}
            raw['preference_learning'] = {
                'registry_file': str(registry), 'namespace': 'T1',
                'owner_user_id': 'U1', 'qq_owner_user_id': '101',
            }
            route = {'group_id': channel, 'workspace': str(workspace), 'access': visibility,
                     'scope': 'private', 'agent': 'codex', 'configuration': raw, 'session_mode': 'persistent'}
            root = {'db_path': str(ctx.db), 'state_dir': str(tmp_path)}
            parsed = parse_route(route, root)
            main = build_session(store, route, parsed, root)
            s = build_subthread_session(store, route, parsed, root, '-123')
            for bound in (main, s):
                persisted = store.session(bound.session_id)
                assert admit_native(store, persisted, '101').allows('control.update', f'qq:{channel}')
                assert not admit_native(store, persisted, 'U1').allows('control.update', f'qq:{channel}')
                assert 'owner_user_ids' not in persisted.config
                assert profiles.for_channel(persisted.config, channel)
        else:
            target = Target(platform, channel, '1.0' if platform == 'slack' else None)
            s = Session('session', target, str(tmp_path),
                        config={'access': visibility})
            store.put_session(s)
        ingress = (SlackIngress(store, StoredBindings(store)) if platform == 'slack' else
                   QQIngress(store, StoredBindings(store)))
        ingress.update_config_path = str(ctx.path)
        captured = []

        class CaptureTransport:
            async def send(self, target, part, key, receipt, checkpoint):
                captured.append((target, part))
                return {'message_id': str(len(captured)), 'confirmed': True}

        delivery = Delivery(store, {platform: CaptureTransport()})
        count = 0

        async def message(text, actor='101'):
            nonlocal count
            count += 1
            if platform == 'slack':
                result = await ingress.receive({'event': {'type': 'message', 'text': text, 'channel': '123',
                    'ts': f'2.{count}', 'thread_ts': '1.0', 'user': actor}})
            else:
                result = await ingress.receive({'text': text, 'group_id': channel,
                    'message_id': str(count), 'sender_id': actor}, session=s)
            request_key = 'control:' + result
            before = len(captured)
            assert await delivery.once()
            [sent] = captured[before:]
            target, part = sent
            assert (target.platform, target.channel, part.kind) == (platform, channel, 'text')
            assert store.db.execute('SELECT state FROM deliveries WHERE request_key=?',
                                    (request_key,)).fetchone()[0] == 'delivered'
            return part.text

        def denied(text):
            assert '权限' in text and ('没有' in text or '未获' in text)
            assert all(fragment not in text for fragment in (
                'control_forbidden', 'Azimuthd', '安装方式', 'restart_command', str(ctx.path)))
            return True

        status = await message('/update status')
        if visibility == 'public':
            assert denied(status) and 'Azimuthd' not in status
            assert denied(await message('!update now'))
            assert denied(await message('!update on'))
            assert not Context.load(ctx.path).policy.enabled
            return
        assert 'Azimuthd' in status
        assert ('安装方式' in status) == (visibility == 'private')
        member_status = await message('/update status', '1000')
        assert 'Azimuthd' in member_status
        assert ('安装方式' in member_status) == (visibility == 'private')
        assert denied(await message('!update on', '1000'))
        assert denied(await message('!update now', '1000'))
        if platform == 'qq':
            assert denied(await message('!update on', 'U1'))
        assert not Context.load(ctx.path).policy.enabled
        assert '自动安装' in await message('！update on')
        assert '72 小时' in await message('!update every 3d')
        assert '周期' in await message('!update every 8d')
        assert 'minor' in await message('!update scope minor')
        assert 'manual' in await message('!update restart manual')
        assert '联动关' in await message('!update dsh off')
        assert '仅提醒' in await message('!update notify')
        assert '更新模式：关闭' in await message('!update off')
        assert 'disabled_by_env' in await message('!update check')
        assert '禁止更新' in await message('!update now')
        assert '更新命令' in await message('!update restart_command bad')
        assert Context.load(ctx.path).policy.restart_command == ['true']
        assert store.db.execute('SELECT count(*) FROM turns').fetchone()[0] == 0
    assert parse(' !update on') is None


@pytest.mark.asyncio
@pytest.mark.parametrize('visibility', ['private', 'semi_public', 'public'])
async def test_task_lease_status(visibility, tmp_path):
    ctx = ctx_at(tmp_path)
    with closing(Store(ctx.db)) as store:
        store.plugin_config = {'providers': {'slack': {'owner_user_id': '101'}}}
        s = Session('s', Target('slack', 'local'), str(tmp_path), config={'access': visibility})
        store.put_session(s)
        store.ingest(s.session_id, 'slack:local:1.0', (Part('text', text='check update status'),), actor='101')
        box = store.take_box(s.session_id)
        token = store.issue_lease(s.session_id, box.turn_id)
        headers = {'X-Azimuth-Task': token}
        app = create_app(store, Delivery(store, {}), run_delivery=False,
                         service_config={'_config_path': str(ctx.path)})
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            assert (await client.get('/cortex/v1/update')).status_code == 401
            assert (await client.get('/cortex/v1/update', headers={'X-Cortex-Task': token})).status_code == 401
            response = await client.get('/cortex/v1/update', headers=headers)
            canonical = await client.get('/v1/update', headers=headers)
            assert (canonical.status_code, canonical.json()) == (response.status_code, response.json())
            if visibility == 'public':
                assert response.status_code == 403 and 'current' not in response.json()
            else:
                assert response.status_code == 200
                assert ('install_method' in response.json()) == (visibility == 'private')
                assert 'pypi_index_url' not in response.json()
            assert (await client.post('/cortex/v1/update', headers=headers)).status_code == 405


@pytest.mark.asyncio
async def test_real_slack_slash_envelope_is_redacted_before_ack(tmp_path):
    from azimuthd.surfaces.slack.source.socket import event_receiver
    ctx = ctx_at(tmp_path)
    from azimuthd.surfaces.slack.source.ingress import SlackIngress
    with closing(Store(ctx.db)) as store:
        target = Target('slack', 'local')
        store.plugin_config = {'providers': {'slack': {'owner_user_id': '101'}}}
        store.put_session(Session('s', target, str(tmp_path)))
        im = SlackIngress(store, StoredBindings(store))
        im.update_config_path = str(ctx.path)
        observed = []
        async def admit(payload):
            assert not set(payload) & {'token','response_url'}
            observed.append(await im.receive(payload))
        req = SimpleNamespace(type='slash_commands', envelope_id='ack-id', payload={
            'command': '/update', 'team_id': 'test', 'channel_id': 'local', 'user_id': '101',
            'text': 'on', 'trigger_id': 'native-identifier', 'token': 'ignore', 'response_url': 'ignore'})
        client = SimpleNamespace(send_socket_mode_response=lambda response: observed.append(response.envelope_id))
        receive = event_receiver(asyncio.get_running_loop(), admit, None)
        await asyncio.wrap_future(receive(client, req))
        await asyncio.wrap_future(receive(client, req))
        assert observed[0] == observed[2] and observed[1::2] == ['ack-id', 'ack-id']
        assert store.db.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 1
        assert Context.load(ctx.path).policy.enabled


@pytest.mark.asyncio
async def test_im_now_contains_delivery_barrier(monkeypatch, tmp_path):
    from azimuthd.core.host.lifecycle.update.requests import wait_receipt
    from azimuthd.surfaces.slack.source.ingress import SlackIngress
    from azimuthd.core.host.lifecycle.update import im_commands

    ctx = ctx_at(tmp_path)
    monkeypatch.delenv('AZIMUTHD_NO_UPDATE_CHECK')
    monkeypatch.delenv('AZIMUTHD_NO_AUTO_UPDATE')
    monkeypatch.setenv('CI', 'false')
    monkeypatch.setattr(im_commands, 'detect_install_method', lambda _: install.Installation('venv', '0.2.1'))
    calls = []
    monkeypatch.setattr(scheduler, 'launch', lambda _ctx, receipt: calls.append(receipt))
    with closing(Store(ctx.db)) as store:
        store.plugin_config = {'providers': {'slack': {'owner_user_id': 'operator'}}}
        s = Session('s', Target('slack', 'local', '1.0'), str(tmp_path))
        store.put_session(s)
        im = SlackIngress(store, StoredBindings(store))
        im.update_config_path = str(ctx.path)
        item = await im.receive({'event': {'type': 'message', 'channel': 'local', 'thread_ts': '1.0',
            'ts': '1.1', 'text': '!update now', 'user': 'operator'}})
        assert calls == [('s', item)]
        waiting = asyncio.create_task(asyncio.to_thread(wait_receipt, ctx, *calls[0]))
        await asyncio.sleep(.03)
        assert not waiting.done()
        delivery = store.claim_delivery()
        store.set_delivery(delivery['delivery_id'], 'delivered')
        assert await asyncio.wait_for(waiting, 2)


def test_doctor_warning_and_offline_are_informational(tmp_path, monkeypatch):
    from azimuthd.core.host.lifecycle.update.cli import doctor_update
    ctx = ctx_at(tmp_path)
    monkeypatch.delenv('AZIMUTHD_NO_UPDATE_CHECK')
    def refresh(current, state, **_):
        state.update(pypi_versions=['99.0.0'], last_check_at=42)
        return 'checked'
    monkeypatch.setattr(engine, 'refresh', refresh)
    status, detail = doctor_update(ctx.path)
    assert status == 'warn' and '99.0.0' in detail
    monkeypatch.setattr(engine, 'refresh', lambda c, s, **_: s.update(pypi_versions=[]) or 'offline')
    assert doctor_update(ctx.path) == ('pass', 'release check: offline')


def test_scheduler_observes_opt_in_and_cadence(tmp_path, monkeypatch):
    ctx = ctx_at(tmp_path)
    monkeypatch.delenv('AZIMUTHD_NO_UPDATE_CHECK')
    monkeypatch.delenv('AZIMUTHD_NO_AUTO_UPDATE')
    monkeypatch.setenv('CI', 'false')
    calls = []
    monkeypatch.setattr(install, 'detect_install_method', lambda c: install.Installation('venv', '0.2.1'))
    monkeypatch.setattr(scheduler, 'launch', lambda c, **kw: calls.append(kw))
    updater = scheduler.AutoUpdateScheduler(ctx.path)
    updater.tick()
    assert calls == []
    from azimuthd.core.host.lifecycle.update.config import change
    change(ctx.path, {'enabled': True, 'check_interval_hours': 12})
    engine.save_state(ctx, {'last_check_at': scheduler.time.time() - 7 * 3600})
    updater.tick()
    assert calls == []
    change(ctx.path, {'check_interval_hours': 6})
    updater.tick()
    assert calls == [{'automatic': True}]
    monkeypatch.setenv('AZIMUTHD_NO_UPDATE_CHECK', '1')
    updater.tick()
    assert len(calls) == 1


@pytest.mark.parametrize('method,argv', [('uv_tool', 'uv tool dir'),
    ('pipx', 'pipx environment --value PIPX_LOCAL_VENVS')])
def test_manager_must_name_the_running_prefix(method, argv, tmp_path, monkeypatch):
    from subprocess import CompletedProcess
    owner, other = (tmp_path / name for name in ('owner', 'other'))
    for root in (owner, other):
        (root / 'azimuthd').mkdir(parents=True)
    candidate = install.Installation(method, '0.2.1')
    commands = []
    def manager(cmd, **_):
        commands.append(' '.join(cmd))
        return CompletedProcess(cmd, 0, stdout=str(other) + '\n')
    monkeypatch.setattr(install, 'run', manager)
    assert not install.manager_owns_prefix(candidate, owner / 'azimuthd')
    assert install.manager_owns_prefix(candidate, other / 'azimuthd')
    assert commands == [argv, argv]


@pytest.mark.asyncio
async def test_delayed_restart_holds_admission_until_command_exits(tmp_path, monkeypatch):
    ctx = ctx_at(tmp_path, {'restart_command': [sys.executable, '-c',
        'import time; time.sleep(1.25)']})
    monkeypatch.delenv('AZIMUTHD_NO_AUTO_UPDATE')
    monkeypatch.delenv('AZIMUTHD_NO_UPDATE_CHECK')
    monkeypatch.setenv('CI', 'false')
    with closing(Store(ctx.db)) as store:
        s = Session('s', Target('slack', 'local'), str(tmp_path))
        store.put_session(s)
        store.ingest('s', 'new', (Part('text', text='queued'),), target=s.target)
        began = asyncio.Event()
        loop = asyncio.get_running_loop()
        def do_restart():
            with engine.lock(gate.admission_path(ctx.db)) as held:
                assert held
                loop.call_soon_threadsafe(began.set)
                state = {}
                engine._restart(ctx, state, None)
                return state
        runner = asyncio.create_task(asyncio.to_thread(do_restart))
        await began.wait()
        await asyncio.sleep(1.05)
        assert not runner.done()
        assert store.take_box('s') is None
        assert (await runner)['restart_state'] == 'restart_requested'
        assert store.take_box('s') is not None


def test_late_receipt_is_queryable_but_never_installs(tmp_path):
    from azimuthd.core.host.lifecycle.update.requests import latest, register, wait_receipt
    ctx = ctx_at(tmp_path)
    assert register(ctx, 'item', ttl=0)
    with closing(Store(ctx.db)) as store:
        s = Session('s', Target('slack', 'local'), str(tmp_path))
        store.put_session(s)
        delivery = Egress(store).send(s.session_id, 'control:item', s.target, (Part('text', text='ack'),))
        store.set_delivery(delivery, 'delivered')
        assert not wait_receipt(ctx, s.session_id, 'item')
        assert latest(ctx)['status'] == 'receipt_expired'
        assert engine.view(ctx)['last_request'] == 'receipt_expired'
