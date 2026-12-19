"""Isolated Stage 2A gate: independent expected outcomes, no real IM or model API."""
from dataclasses import replace
from pathlib import Path
import json
import shutil
import subprocess

import pytest

from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.host.lifecycle.sandbox_layout import Layout
from azimuthd.core.host.composition.ledger import Store
from azimuthd.harnesses.common.isolation import materialize, probe


def fixture(tmp_path):
    parent = tmp_path / 'groups'
    a, b = parent / '11', parent / '12'
    v1 = tmp_path / 'service-v1'
    for directory in (a, b, v1):
        directory.mkdir(parents=True)
    for ws in (a, b):
        (ws / 'data').write_text('public')
        (ws / 'AGENTS.md').write_text('managed')
        (ws / '.cortex').mkdir()
        (ws / '.cortex' / 'plugins').write_text('plugins')
    (v1 / 'rules').write_text('shared')
    (a / 'outside-link').symlink_to(b / 'data')
    layout = Layout.compile(allow_rw=[a], allow_ro=[v1],
                            ro_overlays=[a / 'AGENTS.md', a / '.cortex'], deny=[parent, b])
    return a, b, v1, layout


def require_bwrap():
    if not shutil.which('bwrap'):
        pytest.skip('bubblewrap is not installed')
    # A test may be running where namespaces are forbidden by the CI container.
    result = subprocess.run(['bwrap', '--unshare-all', '--ro-bind', '/', '/', '--',
                             '/bin/true'], capture_output=True)
    if result.returncode:
        pytest.skip('bubblewrap user namespaces unavailable: ' + result.stderr.decode())


def test_independent_two_group_truth_table(tmp_path):
    require_bwrap()
    if not shutil.which('node'):
        pytest.skip('Node.js is not installed')
    a, b, v1, layout = fixture(tmp_path)
    # Table is independent of the compiler and of both executors.
    cases = [
        (a / 'data', 'public', True),
        (a / 'AGENTS.md', 'managed', False),
        (a / '.cortex' / 'plugins', 'plugins', False),
        (v1 / 'rules', 'shared', False),
        (b / 'data', None, False),
        (b / 'absent', None, False),
        (a / 'outside-link', None, False),
    ]
    wire = tmp_path / 'tree.json'
    wire.write_text(json.dumps(layout.wire()))
    src = Path(__file__).parents[2] / 'src/azimuthd/harnesses/dsh'
    wrapper = tmp_path / 'run.sh'
    wrapper.write_bytes((src / 'dsh_sandbox_wrap.sh').read_bytes())
    wrapper.chmod(0o700)
    materialize(layout, tmp_path, str(a))
    (tmp_path / 'error.mjs').write_text(
        'export class FsError extends Error {constructor(message,code){super(message);this.code=code}}')
    (tmp_path / 'fence.mjs').write_text(
        (src / 'dsh_fence.mjs').read_text().replace('__CORTEX_FS_MODULE__', './error.mjs'))
    js = """
import {openSync, closeSync, realpathSync, readFileSync} from 'node:fs';
import {attach} from './fence.mjs';
const [wire, workspace, input] = process.argv.slice(1);
const fs = {
    resolve: async path => ({displayPath:path, targetKey:realpathSync(path)}),
    processPath: t => t.targetKey,
    readText: t => readFileSync(t.targetKey, 'utf8'),
    writeText: t => closeSync(openSync(t.targetKey, 'r+')),
};
attach({fs}, {maskFile:wire, workspace});
for (const path of JSON.parse(input)) {
  let t, read, write;
  try {t=await fs.resolve(path); read=await fs.readText(t)} catch (e) {read=e.code}
  try {await fs.writeText(t); write=true} catch {write=false}
  console.log(JSON.stringify([read,write]));
}
"""
    py = """
from pathlib import Path
import json, sys
for raw in json.loads(sys.argv[1]):
    p = Path(raw)
    try: read = p.read_text()
    except FileNotFoundError: read = 'FS_NOT_FOUND'
    try:
        with p.open('r+b'): pass
        write=True
    except OSError: write=False
    print(json.dumps([read, write]))
"""
    expected = [[data if data is not None else 'FS_NOT_FOUND', write] for _, data, write in cases]
    paths = json.dumps([str(p) for p, _, _ in cases])
    js_actual = subprocess.check_output(['node', '--input-type=module', '-e', js,
                                         str(wire), str(a), paths], cwd=tmp_path, text=True)
    shell_actual = subprocess.check_output([str(wrapper), '--', '/usr/bin/python3', '-c', py, paths], text=True)
    assert [json.loads(line) for line in js_actual.splitlines()] == expected
    assert [json.loads(line) for line in shell_actual.splitlines()] == expected
    assert probe(wrapper, a, readonly=a / 'AGENTS.md', outside=b / 'data', port=0) == {
        'read_write': True, 'read_only': True, 'cross_link': True, 'network': True}


@pytest.mark.asyncio
async def test_native_session_and_queued_output_survive_audience_copy(tmp_path):
    from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
    from azimuthd.core.cognition.projection.prompts import build_plan_async

    domain_path = tmp_path / 'audience'
    domain = PreferenceTransaction(domain_path, scopes=('11',))
    def update(text, revision):
        domain.commit([Plan((Edit(Address('11', 'guide'), text),))],
                      expected_revision=revision, reason='operator update')

    async def plan_for(session, **extra):
        plan = await build_plan_async(session)
        assert 'Audience copy' not in plan.render_turn_instructions()
        return replace(session, config={**session.config, **extra, 'prompt_plan': plan.to_dict(),
                                        'context': plan.render_context(),
                                        'turn_instructions': plan.render_turn_instructions()}), plan
    from azimuthd.harnesses.dsh.dsh import DshHarness
    dsh = shutil.which('dsh')
    if not dsh:
        pytest.skip('native DSH is not installed')
    require_bwrap()
    a, _, _, layout = fixture(tmp_path)
    session = Session('qq:11', Target('qq', '11'), str(a), harness='dsh', config={
        'public': True, 'sandbox': 'workspace-write',
        'environment': {'DEEPSEEK_API_KEY': 'non-production-placeholder'},
        'dsh_executable': dsh, 'dsh_home': str(tmp_path / 'native'),
        'dsh_public_fence': layout.wire(),
        'audience_context': {'path': str(domain_path), 'scope': '11', 'key': 'guide'}})
    update('Audience copy revision 1', 0)
    store = Store(tmp_path / 'core.sqlite3')
    harness = DshHarness()
    try:
        await harness.start(session)
        native = harness.native_session_id
        proc = harness.driver.process
        session = replace(session, native_session_id=native)
        store.put_session(session)
        outbox = Egress(store).send(session.session_id, 'durable-output', session.target,
                                    (Part('text', text='queued evidence'),))
        before = store.delivery(outbox)
        first, first_plan = await plan_for(session)
        assert 'Audience copy revision 1' in harness._prompt_payload(first, [])['prompt'][0]['text']
        seen = first_plan.receipt_blocks(task_api_variant='shell')
        update('Audience copy revision 2', 1)
        updated, updated_plan = await plan_for(session, prompt_static_seen=seen)
        await harness.start(updated)
        assert harness.native_session_id == native and harness.driver.process is proc
        wire = harness._prompt_payload(updated, [])['prompt'][0]['text']
        assert 'Audience copy revision 2' in wire and 'Audience copy revision 1' not in wire
        assert '[audience_context unchanged]' in updated_plan.render_context(
            continuation=True, seen=updated_plan.receipt_blocks(task_api_variant='shell'))
        assert store.delivery(outbox) == before
    finally:
        await harness.close()
        store.close()


@pytest.mark.asyncio
async def test_native_filesystem_worker_uses_the_projection(tmp_path):
    from azimuthd.harnesses.dsh.dsh_driver import DshDriver, _node_package_module

    dsh = shutil.which('dsh')
    if not dsh:
        pytest.skip('native DSH is not installed')
    require_bwrap()
    a, b, v1, layout = fixture(tmp_path)
    driver = DshDriver(executable=dsh, cwd=a, env={'DEEPSEEK_API_KEY': 'unused'},
                       api_key_file=None, public_fence=layout.wire(), permission_mode='workspace-write')
    patch = driver._write_patch_file()
    native_node = Path(dsh).resolve().parents[1] / 'node/bin/node'
    source = """
const [runtime, workspace, shared, other, local, cordis] = process.argv.slice(1);
const { LocalFileSystem } = await import(local);
const { Context } = await import(cordis);
const { apply } = await import(runtime + '/fence.mjs');
const shell = {execute: async spec => spec};
const fs = new LocalFileSystem(new Context(), {cwd:workspace,diffBasisMaxBytes:1024});
apply({fs, shell}, {workspace, maskFile:runtime + '/fence.json', runner:runtime + '/bwrap-wrap.sh',
             worker:runtime + '/fs-worker.mjs', mode:'workspace-write'});
const shellSpec = await shell.execute({workdir:shared + '/..', sandboxPolicy:{mode:'danger-full-access'}});
if (shellSpec.workdir !== workspace || shellSpec.sandboxPolicy.mode !== 'workspace-write' ||
    shellSpec.dshEnv.CORTEX_PUBLIC_WORKDIR !== shared.slice(0, shared.lastIndexOf('/'))) {
  throw new Error('shell policy did not preserve the projected working directory');
}
try { await shell.execute({workdir:other}); throw new Error('foreign workdir accepted'); }
catch (e) { if (e.code !== 'FS_NOT_FOUND') throw e; }
const t = await fs.resolve('data');
const read = await fs.readText(t);
const stream = await fs.streamText(t);
let chunks = '';
for await (const chunk of stream) chunks += chunk;
const version = (await fs.stat(t)).version;
await fs.writeText(t, 'rewritten', {kind:'replaceIfVersion',version});
const paths = ['AGENTS.md', shared, other + '/data', other + '/unknown', 'outside-link'];
const outputs = [];
for (const path of paths) {
   let read, write;
   try {read = await fs.readText(await fs.resolve(path))} catch (err) {read = err.code}
   try {await fs.writeText(await fs.resolve(path), 'changed'); write = true} catch {write = false}
   outputs.push([read,write]);
}
console.log(JSON.stringify([read,chunks,await fs.readText(t),outputs]));
"""
    try:
        result = subprocess.run([str(native_node), '--input-type=module', '-e', source, str(patch.parent),
                                 str(a), str(v1/'rules'), str(b),
                                 _node_package_module(dsh, '@deepseek-ai/dsh-fs-local'),
                                 _node_package_module(dsh, '@deepseek-ai/cordis')],
                                capture_output=True, text=True, timeout=15)
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == [
            'public', 'public', 'rewritten',
            [['managed', False], ['shared', False], *[['FS_NOT_FOUND', False]] * 3]]
        assert (a/'data').read_text() == 'rewritten'
        assert (a/'AGENTS.md').read_text() == 'managed'
    finally:
        await driver.close()


def test_four_distinct_qq_layers_and_atomic_bootstrap(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from azimuthd.core.host.composition.route_bindings import validate_routes_payload
    from azimuthd.surfaces.qq.product.configuration import ensure_route_dirs, parse_route
    from azimuthd.surfaces.qq.product.native_policy import dsh_public_fence

    shared = tmp_path / 'shared'
    pack = shared / 'pack-v1'
    pack.mkdir(parents=True)
    (pack/'rules').write_text('one source')
    for name in ('skills', 'plugins', 'rendering'):
        (shared/name).mkdir()
    creds = tmp_path / 'credentials/public'
    (creds / '.gemini/antigravity-cli').mkdir(parents=True)
    (creds/'auth.json').write_text('{}')
    token = creds/'.gemini/antigravity-cli/antigravity-oauth-token'
    token.write_text('synthetic-token')
    project = str(tmp_path/'private-project')
    Path(project).mkdir()
    document = {'schema_version': 3, 'model_roles': {'default': 'codex/default'},
                'defaults': {'qq': {'service_packs': {'demo': str(pack)}, 'shared_resources': {
                    name: str(shared/name) for name in ('skills', 'plugins', 'rendering')}}},
                'platforms': {'qq': {'groups': {
                    '11': {'access':'public', 'service_pack':'demo'},
                    '12': {'access':'public', 'service_pack':'demo'},
                    '13': {'access':'public', 'credential_profile':'independent'},
                    '14': {'access':'private', 'project_dir':project},
                    '15': {'access':'private', 'project_dir':project}}}}}
    root = {'state_dir': str(tmp_path), 'data_dir': str(tmp_path), 'providers': {'qq': {'bot_user_id': '98', 'owner_user_id': '99'}}}
    groups = validate_routes_payload(document, root=root)['qq']['groups']
    a, b, standalone = (groups[k] for k in ('11', '12', '13'))
    assert a['public_kind'] == b['public_kind'] == 'shared_service'
    assert standalone['public_kind'] == 'stateful' and 'service' not in standalone['_shared_views']
    assert groups['14']['project_dir'] == groups['15']['project_dir'] == project
    assert groups['14']['workspace'] != groups['15']['workspace']
    assert groups['14']['db_path'] != groups['15']['db_path']
    assert a['_shared_views'] == b['_shared_views']
    assert a['_credential_home'] == b['_credential_home'] != standalone['_credential_home']
    assert all(a[k] != b[k] for k in ('db_path','media_root','workspace','agy_home','codex_home'))
    mcp = Path(a['agy_home'])/'.gemini/config/mcp_config.json'
    mcp.parent.mkdir(parents=True)
    mcp.touch()
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(ensure_route_dirs, [a, b, a, b, standalone]))
    for route in (a, b):
        assert (Path(route['codex_home'])/'auth.json').resolve() == creds/'auth.json'
        assert (Path(route['codex_home'])/'auth.lock').resolve() == creds/'auth.lock'
        assert (Path(route['agy_home'])/'.gemini/antigravity-cli/antigravity-oauth-token').resolve() == token
        settings = Path(route['agy_home']) / '.gemini/antigravity-cli/settings.json'
        assert json.loads(settings.read_text()) == {'enableTerminalSandbox': True}
        assert not (Path(route['workspace'])/'pack-v1').exists()
        assert json.loads((Path(route['workspace'])/'.agents/mcp_config.json').read_text()) == {'mcpServers':{}}
        cfg = parse_route(route, root)
        wire = dsh_public_fence(cfg, cfg.bindings[route['group_id']], root, route=route)
        assert {'mode':'ro', 'path':str(pack)} in wire['rules']
        assert all('/credentials/' not in row['path'] for row in wire['rules'])
    assert json.loads(mcp.read_text()) == {'mcpServers':{}}
    assert not (Path(standalone['codex_home'])/'auth.json').exists()
    assert len(list(shared.rglob('rules'))) == 1
    with pytest.raises(ValueError, match='conflicting nested'):
        Layout.compile(allow_rw=[a['workspace']], deny=[Path(a['workspace'])/'secret'])


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['coordinator', 'direct', 'routed', 'per_request'])
async def test_qq_voice_confirmation_and_commit_authorization(tmp_path, monkeypatch, mode):
    import httpx
    from azimuthd.core.authority.task_authority import grant_for, set_plan
    from azimuthd.core.edge.ports.contracts import TurnResult
    from azimuthd.core.host.composition.message_app import create_app
    from azimuthd.core.custody.outbox import Delivery
    from azimuthd.core.authority.grants.files import atomic_write_json
    from azimuthd.core.host.composition.route_bindings import RouteTable
    from azimuthd.core.storage import task_authority as authority
    from azimuthd.surfaces.qq.product.bindings import build_session
    from azimuthd.surfaces.qq.product.configuration import parse_route
    from azimuthd.surfaces.qq.product.voice import record
    from azimuthd.surfaces.qq.product import task_controls

    state = tmp_path / 'core.sqlite3'
    route = {'access': 'private', **({'session_mode': mode} if mode == 'per_request'
                                    else {'qq_thread_mode': mode})}
    root = {'state_dir': str(tmp_path), 'providers': {'qq': {'owner_user_id': '99', 'bot_user_id': '98'}}}
    routes = tmp_path/'routes.json'
    atomic_write_json(routes, {'schema_version':3, 'model_roles': {'default':'codex/default'},
                              'platforms': {'qq': {'groups': {'11': route}}}})
    store = Store(state)
    table = RouteTable(routes, store=store, root=root)
    app = create_app(store, Delivery(store, {}), route_table=table, run_delivery=False)
    found = {'12': {'group_name': '文档小组'}, '13': {'group_name': '文档小组'}}
    monkeypatch.setattr('azimuthd.surfaces.qq.product.adapter.discover_routes', lambda _: found)
    checks = []
    async def health(config, current):
        checks.append(current['group_id'])
        return 'mounted'
    monkeypatch.setattr('azimuthd.surfaces.qq.product.group_routes.check_runtime', health)
    monkeypatch.setattr(task_controls.secrets, 'randbelow', lambda _: 1023)
    def voice_turn(index, voice):
        current = table.qq_group('11')
        source = f'qq:11:{index}'
        session = build_session(store, current, parse_route(current, root), root, request_key=source)
        path = str(tmp_path/'fake.wav')
        item = store.ingest(session.session_id, source, [Part('audio', path=path)],
                            target=session.target, actor='99', source_context={'source_message_id':str(index)})
        record(session, item, 0, path, voice)
        box = store.take_box(session.session_id)
        store.consumed(box.turn_id, [item])
        grant = grant_for(store, session, turn_id=box.turn_id)
        assert grant.prompt_profile.actor == 'qq:99' and grant.allows('qq.groups.create')
        return box, {'X-Azimuth-Task': store.issue_lease(session.session_id, box.turn_id)}

    def end(box):
        Egress(store).finish(box.turn_id, TurnResult(disposition='no_reply'))

    base = '/v1/qq/groups'
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://fixture') as client:
            preview = {'action':'add-group','group_name':'文档小组'}
            box, headers = voice_turn(1, '请添加文档小组')
            ambiguous = await client.post(base+'/preview', json=preview, headers=headers)
            assert ambiguous.status_code == 409, ambiguous.text
            assert ambiguous.json()['detail']['code'] == 'qq_group_name_ambiguous'
            found.pop('13')
            draft = await client.post(base+'/preview', json=preview, headers=headers)
            assert draft.status_code == 200, draft.text
            result = draft.json()
            assert result['confirmation_code'] == '1023' and not table.qq_group('12')
            end(box)
            box, headers = voice_turn(2, '一零两三')
            before = routes.read_bytes()
            # Narrow the actual signed turn after request admission, before the file editor.
            original = task_controls.edit_routes
            def revoke_then_edit(path, config, callback):
                context = store.lease(headers['X-Azimuth-Task'])
                task = authority.turn(store.db, context['session_id'], context['task_id'])
                set_plan(store, context, task.revision, {'allowed_target_fields': ['qq:11']})
                return original(path, config, callback)
            monkeypatch.setattr(task_controls, 'edit_routes', revoke_then_edit)
            apply = {'preview_id':result['preview_id']}
            denied = await client.post(base+'/apply', json=apply, headers=headers)
            assert denied.status_code == 403, denied.text
            assert not table.qq_group('12') and routes.read_bytes() == before and not checks
            end(box)
            monkeypatch.setattr(task_controls, 'edit_routes', original)
            _, headers = voice_turn(3, '一零两三')
            reply = await client.post(base+'/apply', json=apply, headers=headers)
            assert reply.status_code == 200, reply.text
            assert reply.json()['self_check'] == 'mounted' and checks == ['12']
            assert table.qq_group('12')['name'] == '文档小组'
    finally:
        store.close()


@pytest.mark.asyncio
async def test_post_commit_self_check_waits_for_current_registered_intake(monkeypatch):
    import httpx
    from azimuthd.surfaces.qq.product.group_routes import check_runtime

    returned = iter([
        {'group_id':'21','scope':'private','session_mode':'persistent','qq_thread_mode':'routed',
         'intake_registered':True,'status':'ok'},  # stale mode
        {'group_id':'21','scope':'private','session_mode':'persistent','qq_thread_mode':'direct',
         'intake_registered':False,'status':'ok'},  # attached, not yet subscribed
        {'group_id':'21','scope':'private','session_mode':'persistent','qq_thread_mode':'direct',
         'intake_registered':True,'status':'ok'},
    ])
    calls = []
    def health(request):
        calls.append((request.method, request.url.path))
        return httpx.Response(200, json=next(returned))
    original = httpx.AsyncHTTPTransport
    monkeypatch.setattr(httpx, 'AsyncHTTPTransport', lambda **_: httpx.MockTransport(health))
    try:
        result = await check_runtime({'qq_private_http_socket': '/example/host.sock'}, {
            'group_id':'21', 'scope':'private', 'session_mode':'persistent', 'qq_thread_mode':'direct'})
    finally:
        monkeypatch.setattr(httpx, 'AsyncHTTPTransport', original)
    assert result == 'mounted'
    assert calls == [('GET', '/groups/21/health')] * 3


@pytest.mark.asyncio
async def test_codex_reloads_changed_filesystem_policy_but_not_audience_copy(tmp_path):
    from azimuthd.harnesses.codex.codex import CodexHarness
    from azimuthd.core.cognition.state.memory_domain import Address, Edit, Plan, PreferenceTransaction
    from azimuthd.core.cognition.projection.prompts import build_plan_async

    domain = PreferenceTransaction(tmp_path / 'audience', scopes=('11',))
    def update(text, revision):
        domain.commit([Plan((Edit(Address('11', 'guide'), text),))],
                      expected_revision=revision, reason='operator update')
    update('Audience copy revision 1', 0)

    servers = []
    class Server:
        def __init__(self, argv, **kwargs):
            self.calls, self.argv = [], argv
            servers.append(self)
        async def start(self): pass
        async def initialize(self): pass
        async def close(self): pass
        async def request(self, method, params):
            self.calls.append((method, params))
            return {'thread': {'id': 'same-native-thread'}}

    from public_test_support import fake_native_login
    fake_native_login(tmp_path / 'codex/auth.json', {'tokens': {'access_token': 'test-codex'}})
    session = Session('qq:11', Target('qq', '11'), str(tmp_path), harness='codex',
                      native_session_id='same-native-thread', config={
                          'codex_executable': '/bin/true', 'codex_raw_args': ['-c', 'web_search="live"'],
                          'environment': {'CODEX_HOME': str(tmp_path/'codex'), 'HOME': str(tmp_path)},
                          'audience_context': {'path': str(domain.root), 'scope': '11', 'key': 'guide'},
                          'public': True})
    harness = CodexHarness(server_factory=Server)
    try:
        await harness.start(session)
        original = await build_plan_async(session)
        update('Audience copy revision 2', 1)
        changed = await build_plan_async(session)
        assert 'Audience copy revision 2' in changed.render_context(
            continuation=True, seen=original.receipt_blocks(task_api_variant='shell'))
        assert 'Audience copy revision 2' not in changed.render_turn_instructions()
        copy = replace(session, config={**session.config,
            'context': changed.render_context(), 'prompt_plan': changed.to_dict(),
            'turn_instructions': changed.render_turn_instructions()})
        await harness.start(copy)
        assert len(servers) == 1
        assert 'Audience copy' not in str(servers[0].calls) + str(servers[0].argv)
        layout = replace(copy, config={**copy.config, 'codex_raw_args': ['-c', 'web_search="disabled"']})
        await harness.start(layout)
        assert len(servers) == 2 and harness.native_session_id == session.native_session_id
        assert servers[1].calls[0][0] == 'thread/resume'
        assert 'web_search="disabled"' in servers[1].argv
    finally:
        await harness.close()


def test_private_project_switch_keeps_cwd_and_durable_native_binding(tmp_path):
    from azimuthd.core.host.composition.route_bindings import validate_routes_payload
    from azimuthd.harnesses.common.custom_provider import codex_launch_command
    from azimuthd.surfaces.qq.product.bindings import build_session
    from azimuthd.surfaces.qq.product.configuration import parse_route

    one, two = (tmp_path/'project-one', tmp_path/'project-two')
    one.mkdir()
    two.mkdir()
    root = {'state_dir': str(tmp_path), 'providers': {'qq': {'bot_user_id':'98', 'owner_user_id':'99'}}}
    declaration = {'access':'private', 'project_dir':str(one)}
    raw = {'schema_version':3, 'model_roles': {'default':'codex/default'},
           'platforms': {'qq': {'groups': {'11':declaration}}}}
    store = Store(tmp_path/'core.sqlite3')
    try:
        def refresh():
            route = validate_routes_payload(raw, root=root)['qq']['groups']['11']
            return build_session(store, route, parse_route(route, root), root)
        first = refresh()
        store.put_session(replace(first, native_session_id='keep-native-id'))
        delivery = Egress(store).send(first.session_id, 'queued', first.target, (Part('text', text='keep'),))
        before = store.delivery(delivery)
        declaration['project_dir'] = str(two)
        after = refresh()
        assert after.workspace == first.workspace and after.session_id == first.session_id
        assert after.native_session_id == 'keep-native-id'
        assert store.delivery(delivery) == before
        assert after.config['native_project_dir'] == str(two)
        assert str(two) in after.config['additional_directories']
        assert str(one) not in after.config['additional_directories']
        argv = codex_launch_command(after.config, {})
        assert 'sandbox_workspace_write.writable_roots='+json.dumps([str(two)]) in argv
    finally:
        store.close()


@pytest.mark.asyncio
async def test_private_dsh_native_project_policy_projects_only_current_additional_root(tmp_path):
    from azimuthd.harnesses.dsh.dsh_driver import DshDriver, _node_package_module
    import yaml

    dsh = shutil.which('dsh')
    if not dsh:
        pytest.skip('native DSH is not installed')
    require_bwrap()
    one, two, workspace = (tmp_path/'project-one', tmp_path/'project-two', tmp_path/'stable')
    for directory in (one, two, workspace):
        directory.mkdir()
        (directory/'marker').write_text('before')
    driver = DshDriver(executable=dsh, cwd=workspace, private_project=two, permission_mode='workspace-write',
                       env={'DEEPSEEK_API_KEY':'unused'}, api_key_file=None)
    try:
        cfg = next(row['config'] for row in yaml.safe_load(driver._write_patch_file().read_text())
                   if row.get('id') == 'sandbox-policy')
        assert cfg['workspaceRoot'] == str(workspace)
        native_node = Path(dsh).resolve().parents[1] / 'node/bin/node'
        js = """
import { spawnSync } from 'node:child_process';
const [policyModule, fsModule, sandboxModule, cordis, cfgJson, old, active] = process.argv.slice(1);
const { Context } = await import(cordis);
const { SandboxPolicyService } = await import(policyModule);
const { SandboxedFileSystem } = await import(fsModule);
const { LocalSandboxProvider } = await import(sandboxModule);
const conf = JSON.parse(cfgJson);
const ctx = new Context();
const service = new SandboxPolicyService(ctx, conf);
const policy = service.resolve();
const fs = new SandboxedFileSystem(ctx, {cwd:conf.workspaceRoot,diffBasisMaxBytes:1024});
const oldTarget = await fs.resolve(old + '/marker');
const activeTarget = await fs.resolve(active + '/marker');
if (JSON.stringify(policy.additionalWritableRoots) !== JSON.stringify([active])) {
    throw new Error('prior root unexpectedly retained');
}
// Native private tools already grant host temporary storage; the shell
// receives its own /tmp and must never inherit the previous project bind.
if (!old.startsWith('/tmp/')) {
    try {
        await fs.checkedTarget(oldTarget, policy);
        throw new Error('previous project is writable');
    } catch (error) {
        if (error.code !== 'FS_SANDBOX_DENIED') throw error;
    }
}
await fs.writeText(activeTarget, 'fs-local', {kind:'replaceIfVersion',version:(await fs.stat(activeTarget)).version},
                   undefined, policy);
const sandbox = new LocalSandboxProvider(ctx, {runnerCommand:['bwrap'],runnerFailureSignatures:['bwrap: '], probeTimeoutMs:1000});
const prepared = await sandbox.confine(['/bin/sh','-c',
    'test "$(cat "$1/marker")" = fs-local && echo bash > "$1/marker" && ! (echo wrong > "$2/marker") 2>/dev/null',
    'check', active, old], policy);
const result = spawnSync(prepared.argv[0], prepared.argv.slice(1), {encoding:'utf8'});
if (result.status !== 0) throw new Error(result.stderr || 'sandbox check failed');
"""
        modules = [_node_package_module(dsh, '@deepseek-ai/' + name) for name in (
            'dsh-sandbox-policy', 'dsh-fs-sandbox', 'dsh-sandbox-local', 'cordis')]
        out = subprocess.run([str(native_node), '--input-type=module', '-e', js, *modules,
                              json.dumps(cfg), str(one), str(two)], cwd=workspace, capture_output=True, text=True, timeout=15)
        assert out.returncode == 0, out.stderr
        assert (two/'marker').read_text() == 'bash\n' and (one/'marker').read_text() == 'before'
    finally:
        await driver.close()
