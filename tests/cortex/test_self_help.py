"""Exercise the same filtered help and calibration reached from both IMs."""
import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import socket
import sys
from types import SimpleNamespace

import pytest

from cortex.api import create_app
from cortex_plugins.calibration import im_flow
from cortex_plugins.calibration.persistence import change
from cortex.contracts import Part, Session, Target
from cortex.egress import Delivery
from cortex.ingress import Ingress
from cortex_plugins.preferences import profiles
from cortex.prompts import build_plan_sync
from cortex.self_help import render, snapshot
from cortex.store import Store
from cortex_qq.configs import ControllerConfig
from cortex_qq.ingress import QQIngress
from cortex_slack.ingress import SlackIngress


def prefs(path):
    cfg = {'team_id': 'T1', 'owner_user_id': 'U1', 'profile_preferences_file': str(path)}
    profiles.initialize(path, {'schema_version': 1, 'revision': 1, 'team_id': 'T1',
                               'owner_user_id': 'U1', 'profiles': {}, 'global': [], 'tags': {}, 'channels': {}}, cfg)
    return cfg


async def catalog(_):
    return {'gpt-6.1-sol': {'backend': 'codex', 'model': 'gpt-6.1-sol'},
            'deepseek-v4-pro': {'backend': 'dsh', 'model': 'deepseek-v4-pro'},
            'claude/sonnet': {'backend': 'claude', 'model': 'sonnet'},
            'internal-lab/hidden': {'backend': 'dsh', 'model': 'internal-lab/hidden', 'provider': 'internal-lab',
                                    'endpoint': 'http://internal.invalid', 'api_key': 'secret-marker'}}, [
                'raw diagnostic: /private/absolute/path', 'unavailable: secret-marker']


@pytest.mark.parametrize('platform', ['slack', 'qq'])
@pytest.mark.parametrize('scope', ['private', 'semi_public', 'public'])
@pytest.mark.parametrize('owner', [True, False])
@pytest.mark.parametrize('list_enabled', [True, False])
async def test_help_matrix(tmp_path, platform, scope, owner, list_enabled):
    target = Target(platform, '1' if platform == 'qq' else 'C1', None if platform == 'qq' else '1.2')
    cfg = {**prefs(tmp_path / 'prefs.json'), scope: True, 'model_list_enabled': list_enabled,
           'qq_control_owners': ('22',), 'public_owner_model_switch': True, 'model': 'gpt-6.1-sol'}
    actor = ('22' if owner else '33') if platform == 'qq' else ('U1' if owner else 'U2')
    cfg['announce_tool_reuse'] = True
    plugin_dir = tmp_path / '.cortex/plugins'
    plugin_dir.mkdir(parents=True)
    (plugin_dir / 'local-cards.md').write_text('secret-marker')
    (tmp_path / 'bin').mkdir()
    cmd = tmp_path / 'bin/local-flow'
    cmd.write_text('secret-marker')
    cmd.chmod(0o755)
    session = Session('s', target, str(tmp_path), 'codex', config=cfg)
    store = Store(':memory:')
    store.put_session(session)
    for topic in ('overview', 'commands', 'models', 'integrate'):
        data = await snapshot(store, session, topic=topic, actor=actor, catalog_reader=catalog)
        serialized = json.dumps(data, ensure_ascii=False) + render(data)
        assert data['topic'] == topic
        assert not any(x in serialized for x in ('secret-marker', 'internal.invalid', '/private/absolute/path'))
        if scope != 'private':
            assert not data['presentation']['announce_tool_reuse']
            assert not any(x in serialized for x in ('local-cards', 'local-flow', 'internal-lab', '.cortex/plugins/'))
        if topic == 'commands':
            assert ('/help' in serialized) == (platform == 'qq')
            assert ('!calibrate' in serialized) == (scope != 'public')
            assert ('!m <harness>/<模型ID>' in serialized) == (
                scope != 'public' and (owner or platform == 'qq' and scope == 'private'))
        if topic == 'integrate':
            assert len(data.get('tiers', [])) == (4 if scope == 'private' else 0)
            if scope == 'private':
                assert data['workspace_tools'] == {'scripts': ['local-flow'], 'plugins': ['local-cards']}
                assert 'policy schema/explain/patch' in serialized and 'inspect target' in serialized
        if topic == 'models':
            allowed = platform == 'slack' or list_enabled
            assert data['catalog'] == (('partial' if scope == 'private' else 'available') if allowed else 'disabled')
            assert bool(data['models']) == allowed
            if allowed and scope != 'public' and (owner or platform == 'qq' and scope == 'private'):
                assert {'!m dsh/deepseek-v4-pro', '!m claude/sonnet'} <= {
                    m.get('switch_command') for m in data['models']}
    async def broken(_):
        raise RuntimeError('must not leak')
    failure = await snapshot(store, session, topic='models', actor=actor, catalog_reader=broken)
    assert failure['catalog'] == ('disabled' if platform == 'qq' and not list_enabled else 'unavailable')
    assert 'must not leak' not in str(failure)
    store.close()


def test_guide_receipt_and_exclusions(tmp_path):
    sess = Session('s', Target('qq', '22'), str(tmp_path), 'dsh', config={'model': 'deepseek-v4-pro'})
    plan = build_plan_sync(sess)
    guide = plan.get('azimuthd_self_guide')
    assert len(guide.text.encode()) <= 500
    assert 'dsh/deepseek-v4-pro' in guide.text and guide.text in plan.render_context()
    assert guide.text not in plan.render_context(continuation=True, seen=plan.receipt_blocks(task_api_variant='shell'))
    for flag in ('isolated_context', 'observation', 'hidden_c2c', 'scheduled_isolated'):
        assert not build_plan_sync(replace(sess, config={flag: True})).get('azimuthd_self_guide')
    for mode in ('minimal', 'isolated_review', 'isolated_context'):
        assert not build_plan_sync(replace(sess, config={'context_profile': mode})).get('azimuthd_self_guide')


@pytest.mark.parametrize('scope', ['public', 'semi_public'])
async def test_shared_help_ignores_hidden_rows_and_notes(tmp_path, scope):
    from cortex.contracts import ModelCommand
    from cortex.ingress.commands import ControlExecutor
    real_id = 'gpt-6.1-sol'
    visible = {real_id: {'backend': 'codex', 'model': real_id}}
    hidden = {key: {'backend': 'codex', 'model': key, 'provider': 'undisclosed'}
              for key in ('6.1-sol', real_id.upper())}
    target = Target('qq', '11')
    session = Session('qq:11', target, str(tmp_path), 'codex',
                      config={scope: True, 'qq_control_owners': ['22']})
    store = Store(':memory:')
    store.put_session(session)

    async def read(choices, notes):
        return await snapshot(store, session, actor='22', topic='models', catalog_reader=lambda _: (choices, notes))

    clean = await read(visible, [])
    for choices, notes in ((visible | hidden, []), (visible, ['undisclosed backend issue']),
                           (visible | hidden, ['undisclosed backend issue'])):
        changed = await read(choices, notes)
        assert changed == clean
        assert render(changed, full_catalog=True) == render(clean, full_catalog=True)
        assert render(changed) == render(clean)
    assert clean['models'][0]['aliases'] == []
    if scope == 'semi_public':
        selector = clean['models'][0]['switch_command'].removeprefix('!m ')
        core = ControlExecutor(store, catalog=lambda _: (visible | hidden, []))
        result = await core.execute(ModelCommand(target=target, argument=selector))
        assert result.ok and result.data['after']['model'] == real_id
    store.close()


def qq_config(tmp_path, access, opt_in):
    return ControllerConfig.model_validate({
        'db_path': str(tmp_path / 'archive.sqlite3'), 'media_root': str(tmp_path),
        'controller_python': sys.executable, 'authorized_senders': ['22', '33'], 'bot_qq_id': '99',
        'qqbot_base_url': 'http://127.0.0.1:1', 'codex': {'executable': '/bin/true'},
        'bindings': {'11': {'agent': 'codex', 'env_path': str(tmp_path / 'env'), 'group_id': '11', 'workspace': str(tmp_path), 'access': access,
                            'sandbox_mode': 'workspace-write', 'allow_member_calibration': opt_in,
                            'codex_thread_mode': 'per_request' if access == 'public' else 'persistent'}},
    }, context={'native_harness_fallback': True})


@pytest.mark.parametrize(('access', 'opt_in'), [('private', False), ('semi_public', False), ('public', True), ('public', False)])
async def test_qq_controls_and_calibration(tmp_path, monkeypatch, access, opt_in):
    root = {**prefs(tmp_path / 'prefs.json'), 'db_path': str(tmp_path / 'core.db'), 'state_dir': str(tmp_path)}
    cfg = qq_config(tmp_path, access, opt_in)
    route = {'group_id': '11', 'workspace': str(tmp_path), 'scope': access, 'agent': 'codex',
             'session_mode': 'per_request' if access == 'public' else 'persistent'}
    store = Store(root['db_path'])
    adapter = QQIngress(store, route=route, config=cfg, root=root)
    monkeypatch.setattr(im_flow, 'build_runner', lambda *a, **k: im_flow_runner)
    calls = []
    async def im_flow_runner(_system, body):
        req = json.loads(body)
        calls.append(req)
        if not req['dialogue']:
            return json.dumps({'kind': 'ask', 'axis': 'explanation_intent', 'scene': '如何交付？',
                               'options': ['直接给结果', '说清技术细节'], 'covered': []})
        return json.dumps({'kind': 'finish', 'confirmation_card_zh': '以下为草稿。',
                           'audience_profile': {'explanation_intent': [
                               {'when': 'default', 'value': 'technical_detail', 'behavior': '说明技术细节', 'turn': 1}]}})

    async def admit(mid, text, sender='22'):
        item = await adapter.receive({'group_id': '11', 'message_id': str(mid), 'sender_id': sender, 'text': text})
        row = store.db.execute('SELECT kind,control,session_id FROM inbox WHERE item_id=?', (item,)).fetchone()
        assert row['kind'] == 'control'
        await Ingress(store).resume(row['session_id'])
        delivery = store.db.execute('SELECT request,parts FROM deliveries WHERE request_key=?', ('control:' + item,)).fetchone()
        assert json.loads(delivery['request'])['reply_to_message_id'] == str(mid)
        return item, json.loads(delivery['parts'])[0]['text']

    for mid, word in enumerate(('!h', '!help commands', '/help integrate', '！help'), 1):
        assert (await admit(mid, word))[1].startswith('Azimuthd 帮助')
    if access == 'public' and not opt_in:
        for mid, word in enumerate(('!calibrate', '/calibrate status', '!calibrate reset', '!calibrate cancel'), 10):
            assert '没有启用' in (await admit(mid, word))[1]
        assert not calls
        store.close()
        return

    assert '如何交付' in (await admit(10, '！calibrate start'))[1]
    assert '如何交付' in (await admit(11, '/calibrate', '33'))[1]
    store.close()
    store = Store(root['db_path'])
    adapter = QQIngress(store, route=route, config=cfg, root=root)
    assert '确认' in (await admit(12, '我希望说清技术细节'))[1]
    assert '确认' in (await admit(13, '改成先交付再说实现'))[1]
    assert '已放弃' in (await admit(14, '/calibrate cancel', '33'))[1]
    confirm = await admit(15, '确认')
    assert '已保存' in confirm[1] and await admit(15, '确认') == confirm
    assert '技术' in (await admit(16, '!calibrate status'))[1]
    assert '没有已保存' in (await admit(17, '!calibrate status', '33'))[1]
    assert set(profiles.load(root['profile_preferences_file'], root)['users']) == {'22'}
    assert '已清空' in (await admit(18, '/calibrate reset'))[1]
    assert not profiles.load(root['profile_preferences_file'], root)['users']
    assert not store.db.execute('SELECT 1 FROM turns').fetchone()
    from cortex_qq.calibration_history import hide, message_ids
    from cortex_qq.router import lookup_session_by_message_id
    assert lookup_session_by_message_id(store, '11', '12') is None
    delivered = store.db.execute('SELECT delivery_id FROM deliveries WHERE request_key=?',
                                 ('control:' + confirm[0],)).fetchone()[0]
    store.checkpoint(delivered, 0, {'message_id': '118'}, delivered=True)
    rows = [{'message_id': mid} for mid in ('2', '12', '118')]
    filtered = hide({'recent': rows, 'after_current': rows, 'reply': {'message': rows[2]}},
                    message_ids(store.path, '11'))
    assert filtered == {'recent': rows[:1], 'after_current': rows[:1]}
    assert not message_ids(store.path, '12')
    assert [r['dialogue'][-1]['answer'] for r in calls if r['dialogue']] == ['我希望说清技术细节', '改成先交付再说实现']
    store.close()


async def test_slack_topics_without_backend(tmp_path):
    store = Store(':memory:')
    session = Session('s', Target('slack', 'C1', '1.0'), str(tmp_path), 'codex',
                      config={'codex_executable': '/nonexistent', 'owner_user_id': 'U1'})
    store.put_session(session)
    adapter = SlackIngress(store, SimpleNamespace(root={}, resolve=lambda target: session))
    for i, text in enumerate(('！help commands', '/help integrate', '!help bad')):
        item = await adapter.receive({'event': {'type': 'message', 'channel': 'C1', 'thread_ts': '1.0',
                                               'ts': f'1.{i+1}', 'text': text, 'user': 'U1'}})
        row = store.db.execute('SELECT parts FROM deliveries WHERE request_key=?', ('control:' + item,)).fetchone()
        reply = json.loads(row['parts'])[0]['text']
        assert ('!stop', '当前工作区', '帮助主题')[i] in reply
    assert not store.db.execute('SELECT 1 FROM turns').fetchone()
    store.close()


async def test_real_http_cli_and_stdio_mcp(tmp_path, monkeypatch):
    import cortex
    import httpx
    import uvicorn

    store = Store(tmp_path / 'core.db')
    cfg = {**prefs(tmp_path / 'prefs.json'), 'qq_control_owners': ['22']}
    change(cfg, '22', entry={'calibration_version': 2, 'updated_at': '2026-01-01',
                             'blocks': [], 'audience_overlay': {'explanation_intent': [
                                 {'when': 'default', 'value': 'none'}]}})
    session = Session('s', Target('qq', '11'), str(tmp_path), 'codex', config=cfg)
    store.put_session(session)
    store.ingest('s', 'test-source', (Part('text', text='please help'),), actor='22')
    turn = store.take_box('s')
    token = store.issue_lease('s', turn.turn_id)
    app = create_app(store, Delivery(store, {}), run_delivery=False, catalog=catalog)
    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    base = f'http://127.0.0.1:{sock.getsockname()[1]}'
    server = uvicorn.Server(uvicorn.Config(app, log_config=None, log_level=None))
    job = asyncio.create_task(server.serve(sockets=[sock]))
    async def process(command, body=None):
        env = {**os.environ, 'PYTHONPATH': str(Path(cortex.__file__).resolve().parents[1])}
        p = await asyncio.create_subprocess_exec(*command, env=env, stdin=asyncio.subprocess.PIPE,
                                                 stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await asyncio.wait_for(p.communicate(body), 15)
        assert p.returncode == 0, err.decode()
        return out.decode()
    try:
        async with asyncio.timeout(5):
            while not server.started:
                await asyncio.sleep(.01)
        async with httpx.AsyncClient(base_url=base, trust_env=False) as http:
            path = '/cortex/v1/help'
            assert (await http.get(path)).status_code == 401
            headers = {'X-Cortex-Task': token}
            result = await http.get(path, params={'actor': 'U1', 'session_id': 'unknown'}, headers=headers)
            assert result.json()['presentation']['mode'] == 'outcome'
            assert (await http.get(path, params={'topic': 'invalid'}, headers=headers)).status_code == 400
        monkeypatch.setenv('CORTEX_API_BASE_URL', base)
        monkeypatch.setenv('CORTEX_TASK_TOKEN', token)
        for name in ('CORTEX_TASK_HTTP_PROXY', 'CORTEX_PLUGIN_WORKSPACE'):
            monkeypatch.delenv(name, raising=False)
        installed = os.environ.get('AZIMUTH_WHEEL_BIN')
        cli = [str(Path(installed) / 'azimuth-task'), 'help'] if installed else [
            sys.executable, '-IS', '-c',
            'import sys; sys.path.insert(0, sys.argv.pop(1)); from cortex.task_cli import main; raise SystemExit(main())',
            str(Path(cortex.__file__).resolve().parents[1]), 'help']
        assert 'Azimuthd 帮助' in await process(cli)
        assert json.loads(await process([*cli, 'models', '--json']))['topic'] == 'models'

        requests = [{'id': 1, 'method': 'initialize', 'params': {'protocolVersion': '2024-11-05'}},
                    {'method': 'notifications/initialized'}, {'id': 2, 'method': 'tools/list'},
                    {'id': 3, 'method': 'tools/call', 'params': {'name': 'help', 'arguments': {'topic': 'models'}}}]
        lines = ''.join(json.dumps({'jsonrpc': '2.0', **r}) + '\n' for r in requests)
        raw = await process([sys.executable, '-m', 'cortex.task_mcp', '--database', str(store.path), '--session', 's', '--api-url', base],
                            lines.encode())
        response = {r['id']: r for r in map(json.loads, raw.splitlines())}
        assert 'help' in {tool['name'] for tool in response[2]['result']['tools']}
        assert json.loads(response[3]['result']['content'][0]['text'])['topic'] == 'models'
    finally:
        server.should_exit = True
        await job
        store.close()
