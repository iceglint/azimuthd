"""Local stream-json protocol fixture; no Claude CLI, login, or network needed."""
import asyncio
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sys
from uuid import uuid4

import pytest

from azimuthd.core.host.lifecycle.cli import main
from azimuthd.core.edge.ports.contracts import CortexError, InputBox, InputItem, ModelCommand, Part, Session, Target
from azimuthd.core.host.composition.control_actions import ControlExecutor
from azimuthd.harnesses.common.model_policy import resolve_spawn_choice
from azimuthd.core.cognition.projection.prompts import PromptBlock, PromptPlan
from azimuthd.core.host.composition.ledger import Store
from azimuthd.harnesses import default_factories
from azimuthd.harnesses.claude.claude import ClaudeHarness, mcp_servers
from azimuthd.harnesses.claude.claude_config import claude_environment

NATIVE = '3eb2a8a8-655e-4e66-8c8c-b4fd85cc2577'


def test_bash_completion_keeps_running_command_for_reuse_gate():
    from azimuthd.core.edge.ports.contracts import ToolActivityEvent
    from azimuthd.core.custody.outbox.activity import standard_event
    from azimuthd.core.runtime.turns.tool_activity import normalize_tool_activity

    cmd = "python3 -c 'import json; print(json.dumps({}))'"
    bash = ToolActivityEvent(call_id='tool-1', title='Bash', tool_name='Bash', operation='execute')
    start = standard_event(replace(bash, input={'command': cmd}))
    finish = standard_event(replace(bash, phase='completed'))
    assert finish['command'] is None
    assert normalize_tool_activity(finish, start)['command'] == cmd


FAKE = r"""
import json, os, sys, time
from pathlib import Path

args = sys.argv[1:]
if args[:2] == ['auth', 'status']:
    print(json.dumps({'loggedIn': True}))
    sys.exit()
native = '3eb2a8a8-655e-4e66-8c8c-b4fd85cc2577'
if '--session-id' in args:
    native = args[args.index('--session-id') + 1]
user = json.loads(sys.stdin.readline())
text = user['message']['content'][0]['text']

def send(kind, **fields):
    print(json.dumps(dict(type=kind, session_id=native, **fields)), flush=True)

mcp_path = args[args.index('--mcp-config') + 1] if '--mcp-config' in args else None
if mcp_path:
    Path('observed-mcp.json').write_text(Path(mcp_path).read_text())
with Path('invocations.jsonl').open('a') as file:
    file.write(json.dumps({'args': args, 'text': text}) + '\n')
if '--resume' in args and args[args.index('--resume') + 1] != native:
    print('Error: No conversation found with session ID: missing', file=sys.stderr)
    send('result', subtype='error_during_execution', is_error=True)
    sys.exit(1)
send('system', subtype='init')
if 'wait-for-interrupt' in text:
    Path('waiting').write_text(str(os.getpid()))
    time.sleep(30)
if 'crash' in text:
    sys.exit(3)
for tag, failure in [('auth-error', 'API Error: 401 invalid API key SENSITIVE_KEY'),
                     ('capacity-error', 'API Error: 429 rate limit'),
                     ('quota-error', 'API Error: 402 Insufficient Balance')]:
    if tag in text:
        send('assistant', error='api_error', message={'content': [{'type': 'text', 'text': failure}]})
        send('result', subtype='error_during_execution', is_error=True, errors=[failure])
        sys.exit(1)

def event(kind, **fields):
    send('stream_event', event={'type': kind, **fields})

def say(text):
    event('message_start')
    for chunk in [text[:3], text[3:]]:
        event('content_block_delta', index=1, delta={'type': 'text_delta', 'text': chunk})
    send('assistant', message={'content': [{'type': 'text', 'text': text}]})
    event('content_block_stop', index=1)

say('Checking the file.')
send('assistant', message={'content': [{'type': 'tool_use', 'id': 'file-op', 'name': 'Read', 'input': {'file_path': 'example'}}]})
send('user', message={'content': [{'type': 'tool_result', 'tool_use_id': 'file-op'}]})
say('SECRET_SUFFIX')
send('result', subtype='success', is_error=False, result='SECRET_SUFFIX')
if line := sys.stdin.readline():
    followup = json.loads(line)['message']['content'][0]['text']
    assert 'correction' in followup
    say('Corrected')
    send('result', subtype='success', is_error=False, result='Corrected')
"""


@pytest.fixture
def fake(tmp_path, monkeypatch):
    for key in ('ANTHROPIC_BASE_URL', 'ANTHROPIC_API_KEY', 'ANTHROPIC_AUTH_TOKEN'):
        monkeypatch.delenv(key, raising=False)
    native = tmp_path / 'native'
    native.mkdir()
    (native / '.credentials.json').write_text('{}')
    monkeypatch.setenv('CLAUDE_CONFIG_DIR', str(native))
    executable = tmp_path / 'claude'
    executable.write_text(f'#!{sys.executable}\n' + FAKE)
    executable.chmod(0o700)
    return executable


def item(text, ident='i1'):
    return InputItem(ident, 'user', 'normal', (Part('text', text=text),))


def binding(fake, **cfg):
    return Session('test', Target('cli', 'local'), str(fake.parent), 'claude',
                   config={'claude_executable': str(fake), **cfg})


def box(session, text):
    return InputBox('box', 'turn', session.session_id, (item(text),))


def calls(fake):
    return [json.loads(line) for line in (fake.parent / 'invocations.jsonl').read_text().splitlines()]


async def test_new_native_identity_is_guarded_before_claude_starts(fake):
    harness = ClaudeHarness()
    session = binding(fake)
    guarded = []

    async def bind(native):
        assert not (fake.parent / 'invocations.jsonl').exists()
        guarded.append(native)

    async def emit(event):
        pass

    harness.native_guard_bind = bind
    result = await harness.run(session, box(session, 'read the file'), emit)
    assert guarded == [result.native_session_id]
    args = calls(fake)[0]['args']
    assert args[args.index('--session-id') + 1] == guarded[0]
    await harness.close()


async def test_stream_tools_native_id_and_resume(fake):
    cls = default_factories()['claude']
    harness = cls()
    session = binding(fake)
    events = []

    async def emit(e):
        events.append(e)

    result = await harness.run(session, box(session, 'read the file'), emit)
    assert result.native_session_id == NATIVE
    assert result.parts[0].text == 'SECRET_SUFFIX'
    assert [e.kind for e in events[:2]] == ['started', 'consumed']
    assert [e.item_ids for e in events if e.kind == 'consumed'] == [('i1',)]
    assert ''.join(e.text for e in events if e.kind == 'delta') == 'Checking the file.SECRET_SUFFIX'
    assert [e.text for e in events if e.kind == 'commentary'] == ['Checking the file.']
    assert [(e.call_id, e.tool_name, e.phase) for e in events if e.kind == 'tool_activity'] == [
        ('file-op', 'Read', 'running'), ('file-op', 'Read', 'completed')]
    resumed = replace(session, native_session_id=NATIVE)
    result = await harness.run(resumed, box(resumed, 'next turn'), emit)
    assert result.native_session_id == NATIVE
    assert calls(fake)[1]['args'][-2:] == ['--resume', NATIVE]
    await harness.close()


async def test_missing_resume_restarts_before_consumption(fake):
    session = replace(binding(fake, continuation_context='Known historical result.'), native_session_id=str(uuid4()))
    events = []

    async def emit(e):
        events.append(e)

    result = await ClaudeHarness().run(session, box(session, 'continue'), emit)
    previous, rebuilt = calls(fake)
    assert previous['args'][-2:] == ['--resume', session.native_session_id]
    assert '--resume' not in rebuilt['args']
    assert 'rebuilt session' in rebuilt['text'] and 'Known historical result.' in rebuilt['text']
    assert [e.native_session_id for e in events if e.kind == 'consumed'] == [NATIVE]
    assert result.native_session_id == NATIVE


async def test_steer_is_consumed_only_on_followup_response(fake):
    harness = ClaudeHarness()
    session = binding(fake)
    events = []

    async def emit(e):
        events.append(e)
        if e.kind == 'tool_activity' and e.phase == 'running':
            await harness.steer('turn', (item('correction', 'i2'),))
            assert harness.consumed == {'i1'}

    result = await harness.run(session, box(session, 'start'), emit)
    assert result.parts[0].text == 'Corrected'
    assert [e.item_ids for e in events if e.kind == 'consumed'] == [('i1',), ('i2',)]
    assert len(calls(fake)) == 1
    with pytest.raises(CortexError, match='steer_rejected'):
        await harness.steer('turn', (item('late correction', 'i3'),))


async def test_interrupt_before_provider_receipt_and_reap(fake):
    harness = ClaudeHarness()
    session = binding(fake)
    seen = []

    async def emit(e):
        seen.append(e)

    task = asyncio.create_task(harness.run(session, box(session, 'wait-for-interrupt'), emit))
    try:
        pid_file = fake.parent / 'waiting'
        async with asyncio.timeout(5):
            while not pid_file.exists() or not pid_file.stat().st_size:
                await asyncio.sleep(.01)
        pid = int(pid_file.read_text())
        runner = harness.proc.pid
        assert not seen  # CLI init alone does not acknowledge consumption
        assert (await harness.interrupt('turn')).consumed_item_ids is None
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not Path(f'/proc/{pid}').exists() and not Path(f'/proc/{runner}').exists()
    finally:
        await harness.close()
        await asyncio.gather(task, return_exceptions=True)


async def test_close_during_audio_does_not_launch(fake):
    transcribing = asyncio.Event()

    class Transcriber:
        async def transcribe(self, _):
            transcribing.set()
            await asyncio.Future()

    harness = ClaudeHarness(transcriber=Transcriber())
    session = binding(fake)
    audio = InputItem('audio', 'user', 'normal', (Part('audio', path=str(fake)),))

    async def emit(_):
        pass

    task = asyncio.create_task(harness.run(session, InputBox('box', 'turn', 'test', (audio,)), emit))
    try:
        await asyncio.wait_for(transcribing.wait(), 3)
        await harness.close()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not (fake.parent / 'invocations.jsonl').exists()
    finally:
        await harness.close()


@pytest.mark.parametrize(('request_text', 'code', 'uncertain'), [
    ('auth-error', 'authentication_required', False),
    ('capacity-error', 'transient_capacity', False),
    ('quota-error', 'quota_exhausted', False),
    ('crash', 'process_exited', True),
])
async def test_failure_codes_without_secret(fake, request_text, code, uncertain):
    session = binding(fake, environment={'ANTHROPIC_API_KEY': 'SENSITIVE_KEY'})

    async def emit(e):
        pytest.fail(f'unexpected event: {e.kind}')

    with pytest.raises(CortexError) as fail:
        await ClaudeHarness().run(session, box(session, request_text), emit)
    assert fail.value.code == code
    assert fail.value.uncertain is uncertain
    assert 'SENSITIVE_KEY' not in str(fail.value)


async def test_redacts_split_delta_and_preserves_mcp_mount(fake):
    session = binding(fake, environment={'ANTHROPIC_API_KEY':'SECRET_SUFFIX'}, native_mcp_servers=[
        {'name': 'demo', 'command': 'demo-cmd', 'args': ['serve']}])
    events = []

    async def emit(e):
        events.append(e)

    outcome = await ClaudeHarness().run(session, box(session, 'run'), emit)
    assert outcome.parts[0].text == '[redacted]'
    assert '[redacted]' in ''.join(e.text for e in events if e.kind == 'delta')
    assert 'SECRET_SUFFIX' not in ''.join(e.text for e in events)
    observed = json.loads((fake.parent / 'observed-mcp.json').read_text())['mcpServers']['demo']
    assert observed['command'] == 'demo-cmd'
    assert observed['env']['ANTHROPIC_API_KEY'] == ''
    args = calls(fake)[0]['args']
    assert '--strict-mcp-config' in args
    assert not Path(args[args.index('--mcp-config') + 1]).exists()


def test_task_mcp_can_mount_from_source_checkout(fake):
    session = binding(fake, native_http_context={'database': 'task.sqlite3', 'session_id': 'task',
                                                'api_url': 'http://127.0.0.1:18184'})
    task = mcp_servers(session)['cortex_task']
    from azimuthd.tools.process.native_runtime import runtime_path
    if binary := runtime_path('mcp-stdio'):
        assert task['command'] == binary
        assert task['args'][0] == 'mcp-stdio'
    else:
        assert task['command'] == sys.executable
        assert task['args'][:2] == ['-I', '-B']
        assert task['args'][2:4] == ['-m', 'azimuthd.core.edge.http.task_mcp'] or Path(task['args'][2]).is_file()
    assert task['args'][-6:] == ['--database', 'task.sqlite3', '--session', 'task',
                                 '--api-url', 'http://127.0.0.1:18184']


async def test_restricted_mode_omits_shell_task_access_but_keeps_context(fake):
    plan = PromptPlan('test', 'cli', 'local', 'claude', 'test', (
        PromptBlock('task_api', 'user', 'test', 'shell lease example'),
        PromptBlock('context', 'user', 'test', 'ordinary task guidance'),
    ))
    session = binding(fake, sandbox='workspace-write', prompt_plan=plan.to_dict(),
                      native_mcp_servers=[{'name': 'demo', 'command': 'never-launched'}])

    async def emit(_):
        pass

    await ClaudeHarness().run(session, box(session, 'read'), emit)
    launch, = calls(fake)
    assert 'ordinary task guidance' in launch['text'] and 'shell lease example' not in launch['text']
    assert '--mcp-config' not in launch['args']
    assert launch['args'][launch['args'].index('--permission-mode') + 1] == 'acceptEdits'
    assert launch['args'][launch['args'].index('--tools') + 1] == 'Read,Glob,Grep,Edit,Write,NotebookEdit'


@pytest.mark.parametrize('scope', ['public', 'semi_public', 'isolated_context'])
async def test_scoped_session_never_launches(fake, scope):
    from azimuthd.core.authority.grant import FileSystem, Network, TurnGrant
    grant = (TurnGrant('private', FileSystem('host_unrestricted'), Network('direct'), isolated_credentials=True)
             if scope == 'isolated_context' else TurnGrant(scope))
    session = binding(fake, turn_grant=grant.to_dict())
    with pytest.raises(CortexError, match='host isolation'):
        await ClaudeHarness().run(session, box(session, 'nothing'), None)
    assert not (fake.parent / 'invocations.jsonl').exists()


def test_config_env_precedence_and_endpoint_keys(tmp_path):
    assert claude_environment({}, environ={'ANTHROPIC_API_KEY':'official', 'OTHER_TOKEN':'unrelated'}).get(
        'ANTHROPIC_API_KEY') == 'official'
    keyfile = tmp_path / 'keys.env'
    keyfile.write_text('DEEPSEEK_API_KEY=example-value\n')
    cfg = {'base_url': 'https://api.deepseek.com/anthropic', 'api_key_file': str(keyfile),
           'api_key_env': 'DEEPSEEK_API_KEY', 'model': 'deepseek-flash[1m]',
           'small_fast_model': 'deepseek-flash', 'no_proxy': True}
    env = claude_environment(cfg, environ={'ANTHROPIC_API_KEY':'official', 'OTHER_TOKEN':'unrelated',
                                           'NO_PROXY': 'example.org'})
    assert env['ANTHROPIC_AUTH_TOKEN'] == 'example-value'
    assert env['ANTHROPIC_DEFAULT_OPUS_MODEL'] == 'deepseek-flash[1m]'
    assert env['ANTHROPIC_DEFAULT_HAIKU_MODEL'] == 'deepseek-flash'
    assert env['NO_PROXY'] == env['no_proxy'] == 'example.org,api.deepseek.com'
    assert not {'ANTHROPIC_API_KEY', 'OTHER_TOKEN', 'DEEPSEEK_API_KEY'} & env.keys()
    with pytest.raises(ValueError, match='explicit credential'):
        claude_environment({'base_url': cfg['base_url']}, environ={'ANTHROPIC_API_KEY': 'official'})
    with pytest.raises(ValueError, match='must be an HTTPS URL'):
        claude_environment({'base_url': 'https://user:password@example.org'}, environ={})


def test_endpoint_and_key_are_selected_as_a_pair(tmp_path):
    from azimuthd.harnesses.claude.claude_config import claude_config

    file = tmp_path / 'route.env'
    file.write_text('ANTHROPIC_API_KEY=route-key\n')
    ambient = {'ANTHROPIC_BASE_URL': 'https://ambient.example.net', 'ANTHROPIC_AUTH_TOKEN': 'ambient-key'}
    env = claude_environment({'api_key_file': str(file)}, environ=ambient)
    assert 'ANTHROPIC_BASE_URL' not in env
    assert env['ANTHROPIC_API_KEY'] == 'route-key'
    ambient_route = claude_environment({}, environ=ambient)
    assert all(ambient_route[k] == v for k, v in ambient.items())
    with pytest.raises(ValueError, match='missing from the configured source'):
        claude_environment({'base_url': 'https://other.example.net',
                            'api_key_env': 'ANTHROPIC_AUTH_TOKEN'}, environ=ambient)

    cfg = {'harnesses': {'claude': {'environment': {
        'ANTHROPIC_BASE_URL': 'https://nested.example.net', 'ANTHROPIC_AUTH_TOKEN': 'nested-key',
    }}}, 'environment': {'CORTEX_SESSION_ID': 'test'}}
    inherited = claude_environment(claude_config(cfg), environ=ambient)
    assert inherited['ANTHROPIC_BASE_URL'] == 'https://nested.example.net'
    assert inherited['ANTHROPIC_AUTH_TOKEN'] == 'nested-key'
    cfg['api_key_file'] = str(file)
    overridden = claude_environment(claude_config(cfg), environ=ambient)
    assert 'ANTHROPIC_BASE_URL' not in overridden
    assert overridden['ANTHROPIC_API_KEY'] == 'route-key'


async def test_no_credential_source_never_spawns_process(fake, monkeypatch):
    (fake.parent / 'native' / '.credentials.json').unlink()

    def no_spawn(*_args, **_kwargs):
        pytest.fail('Claude process spawned without any authentication source')

    from azimuthd.harnesses.claude import claude_config
    monkeypatch.setattr(claude_config.subprocess, 'run', no_spawn)
    monkeypatch.setattr(asyncio, 'create_subprocess_exec', no_spawn)
    session = binding(fake)
    with pytest.raises(CortexError, match='No Claude login'):
        await ClaudeHarness().run(session, box(session, 'never sent'), None)


def test_init_doctor_and_local_outbox(fake, monkeypatch, capsys):
    monkeypatch.setenv('CORTEX_CLAUDE_EXECUTABLE', str(fake))
    state = fake.parent / 'state'
    config = state / 'config.json'
    main(['init', '--harness', 'claude', '--platform', 'cli', '--data-dir', str(state),
          '--api-url', 'http://127.0.0.1:1', '--json'])
    assert json.loads(capsys.readouterr().out)['preferred_harness'] == 'claude'
    main(['doctor', '--config', str(config), '--json'])
    checks = {c['id']: c for c in json.loads(capsys.readouterr().out)['checks']}
    assert checks['harness_executable']['detail'] == str(fake)
    assert checks['claude_auth']['status'] == 'pass'
    monkeypatch.setenv('ANTHROPIC_API_KEY', 'dummy-key')
    main(['doctor', '--config', str(config), '--json'])
    report = capsys.readouterr().out
    assert 'dummy-key' not in report and 'credential source configured' in report
    for question in ('first', 'second'):
        main(['chat', '--config', str(config), '--once', question, '--json'])
        result = json.loads(capsys.readouterr().out)
        assert result['ok'] and result['harness'] == 'claude' and result['receipts'][0]['confirmed']
    with closing(Store(state / 'core.sqlite3')) as store:
        assert store.session('cli:local').native_session_id == NATIVE


async def test_explicit_harness_selects_compatible_model_without_live_catalog(fake):
    session = binding(fake)
    with closing(Store(fake.parent / 'state.db')) as store:
        store.put_session(session)
        route = await resolve_spawn_choice(store, session, model='claude/deepseek-flash[1m]')
        assert route['backend'] == 'claude' and route['model'] == 'deepseek-flash[1m]'

        def reject_catalog(_):
            pytest.fail('explicit Claude route unexpectedly requested a model catalog')

        from azimuthd.core.host.composition.control_actions import ModelCliAuthority
        authority = ModelCliAuthority(store, {})
        result = await ControlExecutor(store, catalog=reject_catalog,
            model_authority=lambda target: authority.require(target, 'control.model')).execute(
            ModelCommand(target=session.target, session_id=session.session_id, argument='claude/deepseek-flash[1m]'))
        assert result.ok
        assert store.session(session.session_id).config['model_binding']['model'] == 'deepseek-flash[1m]'
