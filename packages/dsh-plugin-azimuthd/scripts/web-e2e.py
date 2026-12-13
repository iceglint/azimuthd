#!/usr/bin/env python3
"""Run isolated real DSH Web probes and the Surface acceptance suite."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from playwright.async_api import async_playwright
import httpx


async def lifecycle(action, core_action, sid, attached):
    async def wait_for(predicate):
        for _ in range(100):
            value = await action(action='state')
            if predicate(value):
                return value
            await asyncio.sleep(0.1)
        raise AssertionError('Expected lifecycle observation missing')

    before = await core_action(action='state')
    await action(action='configure', hold=True)
    await action(action='prompt', sessionId=sid, text='LONG_TURN')
    await wait_for(lambda value: any('LONG_TURN' in json.dumps(r) for r in value['requests']))
    item = await core_action(action='inbox', session_id=attached['session_id'], key='step-two', text='CORE_STEER')
    await wait_for(lambda value: item['item_id'] in json.dumps(value['indexes']))
    await core_action(action='policy', text='SURFACE_POLICY_C')
    await action(action='configure', release=True)
    await action(action='wait', sessionId=sid)
    value = await action(action='state')
    steps = [json.dumps(request) for request in value['requests']
             if request.get('purpose') != 'session-title' and 'LONG_TURN' in json.dumps(request)]
    assert len(steps) >= 2 and all('SURFACE_POLICY_B' in step and 'SURFACE_POLICY_C' not in step for step in steps), 'Policy drifted within a native turn'
    await core_action(action='policy', text='SURFACE_POLICY_B')
    after = await core_action(action='state')
    assert len(after['turns']) == len(before['turns']) + 1
    assert next(row for row in after['inbox'] if row['item_id'] == item['item_id'])['state'] == 'completed'
    assert any(row['path'].endswith('/claim') and row['status'] == 200 for row in after['calls'])

    await action(action='configure', stopSteer=True)
    await action(action='prompt', sessionId=sid, text='STOPPING')
    await action(action='wait', sessionId=sid)
    value = await action(action='state')
    assert next(e for e in value['events'] if e.get('check') == 'stopping-token')['present']

    await action(action='configure', hold=True)
    await action(action='prompt', sessionId=sid, text='TTL_RECOVERY')
    await wait_for(lambda value: any('TTL_RECOVERY' in json.dumps(r) for r in value['requests']))
    await action(action='pause')
    await asyncio.sleep(2.5)
    await action(action='pulse')
    await action(action='configure', release=True)
    await action(action='wait', sessionId=sid)
    after = await core_action(action='state')
    assert len(after['turns']) == len(before['turns']) + 3
    assert all(t['state'] == 'completed' for t in after['turns'])

    await action(action='configure', hold=True)
    await action(action='prompt', sessionId=sid, text='IDENTITY_TRANSITION')
    await wait_for(lambda value: any('IDENTITY_TRANSITION' in json.dumps(r) for r in value['requests']))
    old = (await action(action='taskAuthority', sessionId=sid, includeToken=True))['token']
    await action(action='steerNative', sessionId=sid)
    await action(action='configure', stopSteer=True)
    await action(action='configure', release=True)
    await action(action='wait', sessionId=sid)
    after = await core_action(action='state')
    identity_rows = [r for r in after['inbox'] if r['turn_id'] == after['turns'][-1]['turn_id']]
    print(json.dumps({'identity_probe_roles': [json.loads(r['source_context']).get('actor_role') for r in identity_rows]}), flush=True)
    assert any(json.loads(r['source_context']).get('actor_role') == 'collaborator' for r in identity_rows)
    assert not (await core_action(action='validate_token', token=old))['valid']

    await action(action='configure', hold=True)
    await action(action='prompt', sessionId=sid, text='CANCELLED')
    await wait_for(lambda value: any('CANCELLED' in json.dumps(r) for r in value['requests']))
    await action(action='cancel', sessionId=sid)
    await action(action='configure', release=True)
    await action(action='wait', sessionId=sid)
    after = await core_action(action='state')
    assert after['turns'][-1]['state'] == 'interrupted', after['turns']

    await action(action='configure', fail=True)
    await action(action='prompt', sessionId=sid, text='ERROR_PATH')
    await action(action='wait', sessionId=sid)
    after = await core_action(action='state')
    assert after['turns'][-1]['state'] == 'failed', after['turns']
    await core_action(action='faults', values={'begin_delay': 1})
    await action(action='prompt', sessionId=sid, text='LATE_BEGIN_CANCEL')
    await asyncio.sleep(0.1)
    await action(action='cancel', sessionId=sid)
    await action(action='wait', sessionId=sid)
    await action(action='prompt', sessionId=sid, text='AFTER_LATE_BEGIN')
    await action(action='wait', sessionId=sid)
    after = await core_action(action='state')
    assert [t['state'] for t in after['turns'][-2:]] == ['interrupted', 'completed']
    await core_action(action='faults', values={'offline': True})
    await action(action='prompt', sessionId=sid, text='LOCAL_FAIL_OPEN')
    await action(action='wait', sessionId=sid)
    value = await action(action='state')
    assert all(not turn['hasToken'] for turn in value['turns'])
    assert any('LOCAL_FAIL_OPEN' in json.dumps(r) for r in value['requests'])
    await core_action(action='faults', values={'offline': False})
    await recovery_faults(action, core_action, sid)
    return after


async def recovery_faults(action, core_action, sid):
    async def wait_for_request(marker, count=1):
        for _ in range(100):
            value = await action(action='state')
            matches = [r for r in value['requests'] if r.get('purpose') != 'session-title' and marker in json.dumps(r)]
            if len(matches) >= count:
                return
            await asyncio.sleep(0.1)
        raise AssertionError('Recovery request missing: '+marker)

    await action(action='configure', hold=True)
    await action(action='prompt', sessionId=sid, text='LOCK_CONTENTION')
    await wait_for_request('LOCK_CONTENTION')
    await action(action='pause')
    original = (await core_action(action='state'))['turns'][-1]['turn_id']
    await asyncio.sleep(2.5)
    assert (await action(action='contender', sessionId=sid))['error'] == 'native_session_busy'
    await action(action='pulse')
    await action(action='configure', release=True)
    await action(action='wait', sessionId=sid)
    assert next(t for t in (await core_action(action='state'))['turns'] if t['turn_id'] == original)['state'] == 'completed'

    for phase in ('before', 'after'):
        marker = 'CLAIM_FAILURE_'+phase
        await action(action='configure', hold=True)
        await action(action='prompt', sessionId=sid, text=marker)
        await wait_for_request(marker)
        old = (await action(action='taskAuthority', sessionId=sid, includeToken=True))['token']
        await action(action='pause')
        await core_action(action='faults', values={'claim_failure': phase})
        await action(action='steerNative', sessionId=sid)
        await action(action='configure', advance=True)
        await wait_for_request(marker, 2)
        assert not (await action(action='taskAuthority', sessionId=sid))['available']
        await core_action(action='faults', values={'claim_failure': None})
        await action(action='pulse')
        recovered = (await action(action='taskAuthority', sessionId=sid, includeToken=True))['token']
        identity = await core_action(action='validate_token', token=recovered)
        assert identity['valid'] and identity['origin'] == 'collaborator', identity
        assert not (await core_action(action='validate_token', token=old))['valid']
        snapshot = await core_action(action='state')
        rows = [r for r in snapshot['inbox'] if r['turn_id'] == snapshot['turns'][-1]['turn_id']]
        assert len(rows) == 2, rows
        await action(action='configure', release=True)
        await action(action='wait', sessionId=sid)

    await action(action='pause')
    await action(action='configure', flushOnce=True)
    await action(action='prompt', sessionId=sid, text='TERMINAL_FLUSH_FAILURE')
    await action(action='wait', sessionId=sid)
    snapshot = await core_action(action='state')
    assert snapshot['turns'][-1]['state'] == 'running', snapshot['turns'][-1]
    await action(action='pulse')
    assert (await core_action(action='state'))['turns'][-1]['state'] == 'completed'
    await action(action='prompt', sessionId=sid, text='AFTER_TERMINAL_FLUSH_RECOVERY')
    await action(action='wait', sessionId=sid)
    assert (await core_action(action='state'))['turns'][-1]['state'] == 'completed'
    print(json.dumps({'review_recovery_faults': ['lock_contention', 'claim_before_commit', 'claim_response_lost', 'terminal_flush_retry']}), flush=True)


async def tool_scenarios(action, core_action, sid, attached):
    await action(action='configure', hold=True)
    await action(action='prompt', sessionId=sid, text='TOOL_EXERCISE')
    for _ in range(100):
        state = await action(action='state')
        if any('TOOL_EXERCISE' in json.dumps(r) for r in state['requests']):
            break
        await asyncio.sleep(0.1)
    async def tool(name, args):
        return await action(action='tool', sessionId=sid, name='cortex_' + name, args=args)
    prefs = await tool('preferences', {'action': 'list'})
    assert prefs['entries']
    written = await tool('preferences', {'action': 'set', 'layer': 'global', 'key': 'probe-tool', 'text': 'TOOL_PREFERENCE'})
    assert written['change']
    assert any(entry['key'] == 'probe-tool' for entry in (await tool('preferences', {'action': 'list'}))['entries'])
    history = await tool('history', {'query': 'hello'})
    assert any('hello' in row['text'] for row in history['messages'])
    watch = await tool('watch', {'action': 'add', 'kind': 'timer', 'request_key': 'probe-watch', 'spec': {'delay_seconds': 3600, 'message': 'REMINDER'}})
    assert watch
    assert any(w['request_key'] == 'probe-watch' for w in (await tool('watch', {'action': 'list'}))['wakeups'])
    await tool('watch', {'action': 'cancel', 'request_key': 'probe-watch'})
    sent = await tool('send', {'request_key': 'probe-send', 'mode': 'display', 'parts': [{'kind': 'text', 'text': 'TOOL_SEND'}]})
    assert sent['delivery_id']
    await action(action='configure', release=True)
    await action(action='wait', sessionId=sid)
    return {'preferences': 'passed', 'history': 'passed', 'watch': 'passed', 'send': 'passed'}


async def attachment_modes(action, core_action):
    created = await action(action='create')
    sid = created['sessionId']
    await action(action='configure', hold=True)
    await action(action='prompt', sessionId=sid, text='ATTACH_MODE')
    for _ in range(100):
        state = await action(action='state')
        if any('ATTACH_MODE' in json.dumps(r) for r in state['requests']):
            break
        await asyncio.sleep(0.1)
    assert not (await action(action='taskAuthority', sessionId=sid))['available']
    attached = await action(action='tool', sessionId=sid, name='cortex_attach', args={})
    assert attached['attached']
    assert (await action(action='taskAuthority', sessionId=sid))['available']
    detached = await action(action='tool', sessionId=sid, name='cortex_detach', args={})
    assert detached['pending'] == 'native_turn_end'
    await action(action='configure', release=True)
    await action(action='wait', sessionId=sid)
    await action(action='prompt', sessionId=sid, text='DETACHED_LOCAL')
    await action(action='wait', sessionId=sid)
    state = await core_action(action='state')
    assert len(state['turns']) == 1 and state['turns'][0]['state'] == 'completed'
    return {'manual_attach': 'passed', 'deferred_detach': 'passed', 'local_after_detach': 'passed'}


async def restricted_session(action, core_action, field):
    created = await action(action='create')
    sid = created['sessionId']
    attached = await action(action='attached', sessionId=sid)
    await action(action='tool', sessionId=sid, name='cortex_detach', args={})
    await core_action(action='restrict', session_id=attached['session_id'], field=field)
    try:
        await action(action='tool', sessionId=sid, name='cortex_attach', args={})
    except RuntimeError as error:
        assert 'surface_restricted' in str(error)
    else:
        raise AssertionError('restricted session attached')
    state = await core_action(action='state')
    assert any(row['path'].endswith('/attach') and row['status'] == 403 for row in state['calls'])
    return {'field': field, 'attach': 'rejected'}


async def run(args):
    root = Path(args.output).resolve()
    root.mkdir(parents=True, exist_ok=True)
    home = root / 'dsh-home'
    profile = home / 'profiles' / 'web'
    profile.mkdir(parents=True, exist_ok=True)
    runtime = Path(args.runtime).resolve()
    scripts = Path(__file__).resolve().parent
    source = scripts.parents[2]
    core_pythonpath = os.pathsep.join((str(source / 'src'), *map(lambda path: str(path.resolve()), args.pythonpath)))
    from cortex.web_service import PATCH
    daemon_patch = root / 'dsh-web-daemon.patch.yml'
    daemon_patch.write_text(PATCH)
    patch = root / 'probe.patch.yml'
    patch.write_text('- insert:\n    - id: azimuthd-probe\n      name: ' + json.dumps(str(scripts / 'probe-host.mjs')) + '\n')
    ready = root / 'ready.json'
    env = {k: v for k, v in os.environ.items() if not k.startswith(('CORTEX_', 'DSH_', 'DEEPSEEK_', 'AGY_'))}
    env.update(DSH_HOME=str(home), DSH_RUNTIME_ROOT=str(runtime), DSH_TELEMETRY_MODE='DISABLED', DSH_PERMISSION_MODE='danger-full-access', PROBE_WORKSPACE=str(root), PROBE_READY_FILE=str(ready))
    if args.manual:
        env['PROBE_PLUGIN_CONFIG'] = json.dumps({'attachMode': 'manual'})
    if args.tier:
        env['PROBE_PLUGIN_CONFIG'] = json.dumps({'accessTier': args.tier})
    if args.bridge_environment:
        env['CORTEX_PLUGIN_WORKSPACE'] = str(root)
    env['PATH'] = str(runtime / 'node' / 'bin') + ':' + str(runtime / 'bin') + ':' + env['PATH']
    core = None
    core_log = None
    core_url = None
    if args.core:
        core_root = root / 'core'
        core_root.mkdir(exist_ok=True)
        (core_root / 'config.json').write_text(json.dumps({'data_dir': str(core_root)}))
        (core_root / 'config.json').chmod(0o600)
        core_log = (root / 'core.log').open('w')
        core_env = {**env, 'PROBE_CORE_ROOT': str(core_root), 'PYTHONPATH': core_pythonpath}
        core = subprocess.Popen([sys.executable, str(scripts / 'probe-core.py')], env=core_env, stdout=core_log, stderr=subprocess.STDOUT)
        for _ in range(60):
            if (core_root / 'core-ready.json').exists():
                break
            if core.poll() is not None:
                raise RuntimeError('Core fixture exited. See core.log')
            await asyncio.sleep(0.2)
        core_ready = json.loads((core_root / 'core-ready.json').read_text())
        core_url = core_ready['url']
        env.update(PROBE_CORE_URL=core_url, PROBE_SURFACE_TOKEN=core_ready['token_file'])
        env['CORTEX_DATA_DIR'] = str(core_root)
    log = (root / 'dsh.log').open('w')
    command = [str(runtime / 'bin' / 'dsh'), '--profile', 'web', '--patch', str(daemon_patch), '--patch', str(patch), '--no-open', '--port', '0']
    journal_id = 'azimuthd-web-probe-'+str(os.getpid()) if args.journal else None
    if journal_id:
        command = ['systemd-cat', '--identifier', journal_id, *command]
    child = subprocess.Popen(command, env=env, cwd=root, stdout=log, stderr=subprocess.STDOUT)
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            for _ in range(180):
                if ready.exists():
                    break
                if child.poll() is not None:
                    raise RuntimeError('DSH exited. See dsh.log')
                await asyncio.sleep(0.5)
            else:
                raise RuntimeError('DSH startup did not publish readiness. See dsh.log')
            urls = json.loads(ready.read_text())
            if args.tools:
                runtime_file = core_root / 'dsh-web-web.runtime.json'
                runtime_state = json.loads(runtime_file.read_text())
                assert runtime_file.stat().st_mode & 0o777 == 0o600
                assert set(runtime_state) == {'pid', 'process_start_time', 'instance_id', 'profile', 'advertised_url', 'authenticated_url'}
                assert runtime_state['pid'] == child.pid and runtime_state['authenticated_url'] == urls['authenticated_url']
                assert runtime_state['process_start_time'] == Path(f'/proc/{child.pid}/stat').read_text().rsplit(')', 1)[1].split()[19]
                cli = subprocess.run([sys.executable, '-m', 'cortex.cli', 'web-url', '--profile', 'web', '--json'],
                                     env={**env, 'PYTHONPATH': core_pythonpath}, capture_output=True, text=True)
                assert cli.returncode == 0, cli.stderr
                assert json.loads(cli.stdout)['authenticated_url'] == runtime_state['authenticated_url']
                (root / 'web-url-check.json').write_text(json.dumps({
                    'profile': 'web', 'pid': child.pid, 'mode': '0600',
                    'process_generation_verified': True, 'cli_matches_live_plugin': True,
                    'daemon_overlay': True}, indent=2))
            async def action(**body):
                response = await client.post(urls['advertised_url'] + '/__azimuthd_probe', json=body)
                if not response.is_success:
                    raise RuntimeError(response.text)
                return response.json()
            async def core_action(**body):
                response = await client.post(core_url + '/__azimuthd_probe', json=body)
                response.raise_for_status()
                return response.json()
            if args.tier or args.bridge_environment:
                tools = await action(action='toolStatus')
                assert not any(tools.values()), tools
                assert not (core_root / 'dsh-web-web.runtime.json').exists()
                assert not (await core_action(action='state'))['calls']
                (root / 'restricted.json').write_text(json.dumps({'tools': tools, 'runtime': False, 'core_calls': 0}, indent=2))
                print(json.dumps({'restricted': args.tier or 'bridge_environment', 'passed': True}))
                return
            if args.restricted:
                (root / 'restricted.json').write_text(json.dumps(await restricted_session(action, core_action, args.restricted), indent=2))
                print(json.dumps({'restricted': args.restricted, 'passed': True}))
                return
            if args.manual:
                (root / 'manual.json').write_text(json.dumps(await attachment_modes(action, core_action), indent=2))
                print(json.dumps({'manual': 'passed'}))
                return
            created = await action(action='create')
            sid = created['sessionId']
            if core_url:
                response = await client.post(core_url + '/__azimuthd_probe', json={'action': 'policy', 'text': 'SURFACE_POLICY_B'})
                response.raise_for_status()
            await action(action='prompt', sessionId=sid)
            await action(action='wait', sessionId=sid)
            async with async_playwright() as pw:
                browser = await pw.chromium.launch(headless=True, executable_path=args.browser)
                try:
                    page = await browser.new_page()
                    await page.goto(urls['authenticated_url'])
                    await page.wait_for_timeout(2000)
                    if await page.get_by_role('button', name='Continue', exact=True).count():
                        await page.get_by_role('button', name='Continue', exact=True).click()
                    await page.get_by_text('MOCK_REPLY', exact=True).first.click()
                    await page.wait_for_timeout(1000)
                    await page.screenshot(path=str(root / 'before.png'))
                    (root / 'before.txt').write_text(await page.locator('body').inner_text())
                    if core_url:
                        attached = await action(action='attached', sessionId=sid)
                        response = await client.post(core_url + '/__azimuthd_probe', json={'action': 'display', 'session_id': attached['session_id'], 'key': 'idle-display', 'text': 'AZIMUTHD_IDLE_DISPLAY_PROBE'})
                        response.raise_for_status()
                    else:
                        await action(action='display', sessionId=sid, text='AZIMUTHD_IDLE_DISPLAY_PROBE')
                    await page.wait_for_timeout(3000)
                    (root / 'after.txt').write_text(await page.locator('body').inner_text())
                    await page.screenshot(path=str(root / 'after.png'))
                    evidence = await action(action='state')
                    (root / 'events.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2))
                    assert 'AZIMUTHD_IDLE_DISPLAY_PROBE' in await page.locator('body').inner_text(), 'Idle display absent from browser'
                    assert 'MOCK_REPLY' in await page.locator('body').inner_text(), 'Display hid the previous model reply'
                    model_requests = [r for r in evidence['requests'] if r.get('purpose') != 'session-title']
                    assert len(model_requests) == 1, 'Display woke another model turn'
                    if core_url:
                        first_request = json.dumps(model_requests[0])
                        assert 'SURFACE_POLICY_B' in first_request and 'SURFACE_POLICY_A' not in first_request, 'Step 1 policy is stale'
                        state = (await client.post(core_url + '/__azimuthd_probe', json={'action': 'state'})).json()
                        (root / 'core-state.json').write_text(json.dumps(state, indent=2))
                        assert len(state['turns']) == 1 and state['turns'][0]['state'] == 'completed'
                        if args.lifecycle:
                            await lifecycle(action, core_action, sid, attached)
                            (root / 'lifecycle-core.json').write_text(json.dumps(await core_action(action='state'), indent=2))
                            (root / 'lifecycle-dsh.json').write_text(json.dumps(await action(action='state'), indent=2))
                        if args.tools:
                            (root / 'tools.json').write_text(json.dumps(await tool_scenarios(action, core_action, sid, attached), indent=2))
                finally:
                    await browser.close()
            assert '?token=' not in (root / 'dsh.log').read_text(), 'Token URL in DSH logs'
            if args.recovery:
                timings = {'seed': await action(action='seedHistory', sessionId=sid, count=10_000)}
                for count in (1, 32):
                    begin = time.monotonic()
                    deliveries = [await core_action(action='display', session_id=attached['session_id'], key=f'keys-{count}-{i}', text=f'LONG_HISTORY_KEY_{count}_{i}') for i in range(count)]
                    for _ in range(100):
                        state = await core_action(action='state')
                        completed = {d['delivery_id'] for d in state['deliveries'] if d['state'] == 'delivered'}
                        if all(d['delivery_id'] in completed for d in deliveries):
                            break
                        await asyncio.sleep(0.1)
                    assert all(d['delivery_id'] in completed for d in deliveries)
                    timings[str(count)] = {'seconds': time.monotonic() - begin}
                (root / 'long-history.json').write_text(json.dumps(timings, indent=2))
                for cut in ('before-flush', 'after-flush'):
                    await action(action='configure', cut=cut)
                    display = await core_action(action='display', session_id=attached['session_id'], key=cut, text='CUT_' + cut)
                    for _ in range(100):
                        if child.poll() is not None:
                            break
                        await asyncio.sleep(0.1)
                    assert child.poll() is not None, 'Cut did not interrupt DSH'
                    ready.unlink()
                    await asyncio.sleep(2.1)
                    child = subprocess.Popen(command, env=env, cwd=root, stdout=log, stderr=subprocess.STDOUT)
                    for _ in range(100):
                        if ready.exists():
                            break
                        await asyncio.sleep(0.1)
                    urls = json.loads(ready.read_text())
                    for _ in range(100):
                        state = await core_action(action='state')
                        row = next(d for d in state['deliveries'] if d['delivery_id'] == display['delivery_id'])
                        if row['state'] == 'delivered':
                            break
                        await asyncio.sleep(0.1)
                    if row['state'] != 'delivered':
                        (root / 'failure-state.json').write_text(json.dumps({'core': state, 'dsh': await action(action='state')}, indent=2))
                    assert row['state'] == 'delivered', row
                    native = await action(action='inspect', sessionId=sid)
                    matching = [e for e in native['events'] if e['type'] == 'user/message' and e['data']['id'] == 'azimuthd:outbox:' + display['delivery_id'] + ':0']
                    assert len(matching) == 1, (cut, len(matching))
                    (root / ('recovery-' + cut + '.json')).write_text(json.dumps({'core': state, 'matching': matching}, indent=2))
            print(json.dumps({'probe_idle_display': 'passed', 'zero_token_logs': 'passed', 'requests': len(model_requests)}))
    finally:
        child.terminate()
        try:
            child.wait(10)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        log.close()
        if core:
            core.terminate()
            core.wait(10)
            core_log.close()
        if journal_id:
            journal = subprocess.check_output(['journalctl', '--user', '--identifier', journal_id,
                                                '--no-pager', '--output', 'cat'], text=True)
            (root/'dsh-journal.log').write_text(journal)
            assert '?token=' not in journal, 'DSH journal exposed an owner URL'
            (root/'journal-check.json').write_text(json.dumps({
                'identifier': journal_id, 'bytes': len(journal.encode()),
                'owner_url_exposed': False, 'print_url': False}, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runtime', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--pythonpath', type=Path, action='append', default=[])
    parser.add_argument('--core', action='store_true')
    parser.add_argument('--browser')
    parser.add_argument('--lifecycle', action='store_true')
    parser.add_argument('--recovery', action='store_true')
    parser.add_argument('--tools', action='store_true')
    parser.add_argument('--journal', action='store_true', help='Capture real DSH stdout/stderr through the user journal')
    parser.add_argument('--manual', action='store_true')
    parser.add_argument('--tier', choices=('public', 'semi_public'))
    parser.add_argument('--bridge-environment', action='store_true')
    parser.add_argument('--restricted', choices=('public', 'semi_public', 'bridge', 'bridged'))
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
