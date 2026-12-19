#!/usr/bin/env python3
"""Run the documented installed QQ topology against loopback OneBot and Codex peers."""
import argparse
import asyncio
from contextlib import closing
import importlib.util
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import time

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
import httpx
import uvicorn

BOT, OWNER = 100000001, 100000002
PRIVATE, PUBLIC, AZ_LIKE = 100000011, 100000021, 100000022


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


async def until(check, label, seconds=20):
    try:
        async with asyncio.timeout(seconds):
            while not (result := await check()):
                await asyncio.sleep(.1)
            return result
    except TimeoutError as exc:
        raise AssertionError(f'timed out: {label}') from exc


async def run(root, fixture, renderer_runtime=None, managed=False):
    bindir = Path(sys.executable).parent
    state, home = root / 'qq-state', root / 'home'
    home.mkdir(mode=0o700)
    config = state / 'config.json'
    env = {'PATH': f'{bindir}:/usr/bin:/bin', 'HOME': str(home),
           'CORTEX_CONFIG': str(config), 'CORTEX_DATA_DIR': str(state),
           'AZIMUTHD_NO_UPDATE_CHECK': '1', 'PYTHONUNBUFFERED': '1',
           'CONTROLLER_EXECUTION_BUDGET_FILE': str(root / 'absent-budget.json')}
    executable = root / 'codex'
    executable.write_text(f'#!{sys.executable}\n' + fixture.read_text())
    executable.chmod(0o700)
    assert sys.prefix != sys.base_prefix
    assert importlib.util.find_spec('infra_incidents_sdk') is None
    assert not any((p / '.git').exists() for p in (root, *root.parents))

    ports = set()
    while len(ports) < 6:
        ports.add(port())
    bridge_port, gateway_port, core_port, private_port, public_port, renderer_port = sorted(ports)
    api = f'http://127.0.0.1:{core_port}'
    gateway = f'http://127.0.0.1:{gateway_port}'
    bc = f'http://127.0.0.1:{bridge_port}'
    app = FastAPI()
    wire = asyncio.Queue()
    bridge_closing = asyncio.Event()
    outbound = []
    reactions = []
    connections = set()

    def event(mid, group, parts, *, sent=False, timestamp=None):
        actor = BOT if sent else OWNER
        return {'post_type': 'message_sent' if sent else 'message', 'message_type': 'group',
                'time': int(time.time()) if timestamp is None else timestamp, 'message_id': mid,
                'group_id': group, 'self_id': BOT, 'user_id': actor,
                'sender': {'user_id': actor, 'nickname': 'fixture', 'role': 'owner' if not sent else 'member'},
                'message': parts}

    @app.websocket('/')
    async def ws(conn: WebSocket):
        if bridge_closing.is_set() or (managed and conn.headers.get('Authorization') != 'Bearer fixture-bridge'):
            await conn.close(code=1008)
            return
        await conn.accept()
        connections.add(conn)
        async def closed():
            while (await conn.receive())['type'] != 'websocket.disconnect':
                pass
        peer = asyncio.create_task(closed())
        try:
            await conn.send_json({'post_type': 'meta_event', 'meta_event_type': 'heartbeat', 'self_id': BOT})
            # Stop every connection, including a reconnect during teardown.
            closing = asyncio.create_task(bridge_closing.wait())
            pending = None
            try:
                while not bridge_closing.is_set():
                    pending = asyncio.create_task(wire.get())
                    done, _ = await asyncio.wait((pending, closing, peer), return_when=asyncio.FIRST_COMPLETED)
                    if closing in done or peer in done:
                        break
                    await conn.send_json(pending.result())
                if not peer.done():
                    await conn.close()
            finally:
                closing.cancel()
                peer.cancel()
                if pending is not None:
                    pending.cancel()
                await asyncio.gather(*(task for task in (closing, peer, pending) if task is not None),
                                     return_exceptions=True)
        except WebSocketDisconnect:
            pass
        finally:
            connections.discard(conn)

    @app.post('/{action}')
    async def onebot(action: str, request: Request):
        params = await request.json()
        if managed and request.headers.get('Authorization') != 'Bearer fixture-bridge':
            return {'status': 'failed', 'retcode': 100, 'data': None}
        if action == 'send_group_msg':
            mid = 1000 + len(outbound)
            sent = event(mid, params['group_id'], params['message'], sent=True)
            outbound.append(sent)
            # The first send deliberately has no self echo: the HTTP action
            # receipt alone is sufficient to index what the bridge accepted.
            if len(outbound) > 1:
                await wire.put(sent)
                await wire.put(sent)
            data = {'message_id': mid}
        elif action == 'get_group_list':
            data = [{'group_id': v, 'group_name': str(v)} for v in (PRIVATE, PUBLIC, AZ_LIKE)]
        elif action == 'get_group_member_info':
            data = {'role': 'owner'}
        elif action == 'get_login_info':
            data = {'user_id': BOT}
        elif action == 'set_msg_emoji_like':
            reactions.append(params)
            data = {}
        else:
            return {'status': 'failed', 'retcode': 100, 'data': None}
        return {'status': 'ok', 'retcode': 0, 'data': data}

    bridge = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=bridge_port,
                                          log_level='warning', lifespan='off'))
    bridge_task = asyncio.create_task(bridge.serve())
    procs = []

    def cli(*args):
        return subprocess.check_output([str(bindir / 'azimuthctl'), *args], cwd=root, env=env, text=True)

    def start(exe, *args):
        name = '-'.join(args[:2]) if exe == 'azimuthctl' and args[0] == 'render' else args[0] if exe == 'azimuthctl' else exe
        with (root / (name + '.log')).open('ab') as log:
            proc = subprocess.Popen([str(bindir / exe), *args], stdout=log, stderr=log, cwd=root, env=env)
        procs.append((name, proc))
        return proc

    async def stop(exe):
        name, proc = next(pair for pair in procs if pair[0] == exe)
        proc.terminate()
        await asyncio.to_thread(proc.wait, 8)
        assert proc.returncode in (0, -signal.SIGTERM), f'{name} shutdown returned {proc.returncode}'
        procs.remove((name, proc))

    def query(database, sql, params=()):
        with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute(sql, params)]

    try:
        initialized = json.loads(cli('init', '--data-dir', str(state), '--platform', 'qq',
                                     '--harness', 'codex', '--api-url', api, '--json'))
        save(root / 'init.json', initialized)
        cfg = json.loads(config.read_text())
        assert 'checkout' not in cfg
        cfg.update(codex_executable=str(executable), qq_private_bind=f'127.0.0.1:{private_port}',
                   qq_public_bind=f'127.0.0.1:{public_port}', worker_idle_seconds=2)
        cfg['providers'] = {'qq': {'base_url': gateway, 'bot_user_id': str(BOT), 'owner_user_id': str(OWNER),
                                   'factory': 'cortex_qq.provider:create_provider',
                                   'binding_factory': 'cortex_qq.bindings:create_bindings',
                                   'local_gateway': {'port': gateway_port, 'onebot_http_url': bc,
                                                     'onebot_ws_url': f'ws://127.0.0.1:{bridge_port}/'}}}
        if managed:
            token_file = state / 'onebot.token'
            cfg['providers']['qq']['onebot_token_file'] = str(token_file)
        if renderer_runtime:
            if managed:
                cfg.update(renderer_port=renderer_port, renderer_runtime_dir=str(renderer_runtime))
            else:
                cfg['renderer_url'] = f'http://127.0.0.1:{renderer_port}'
        save(config, cfg)
        routes = state / 'routes.json'
        route_doc = json.loads(routes.read_text())
        route_doc['platforms']['qq']['groups'] = {
            str(PRIVATE): {'name': 'research', 'access': 'private', 'authorized_senders': [str(OWNER)]},
            str(PUBLIC): {'access': 'public'}, str(AZ_LIKE): {'preset': 'az_like'},
        }
        save(routes, route_doc)
        for group in (PUBLIC, AZ_LIKE):
            codex_dir = state / 'public' / str(group) / 'codex-home'
            codex_dir.mkdir(parents=True, exist_ok=True)
            codex_dir.chmod(0o700)
            auth = codex_dir / 'auth.json'
            auth.write_text(json.dumps({'tokens': {'access_token': 'fixture-public-codex-token'}}) + '\n')
            auth.chmod(0o600)
        assert not list(state.rglob('history.sqlite3'))
        update = json.loads(cli('update', '--config', str(config), '--status', '--json'))
        save(root / 'update-status.json', update)
        assert update['install_method'] == 'venv', update
        for cmd in ('send', 'watch', 'memory', 'context'):
            cli(cmd, '--help')
        subprocess.check_call([str(bindir / 'azimuth-task'), '--help'], cwd=root, env=env,
                              stdout=subprocess.DEVNULL)
        async with httpx.AsyncClient(trust_env=False, timeout=1) as http:
            async def get(url, path='/health'):
                for name, proc in procs:
                    if proc.poll() is not None:
                        raise RuntimeError(f'{name} exited {proc.returncode}: see {root / (name + ".log")}')
                try:
                    response = await http.get(url + path)
                    if response.is_success:
                        return response.json()
                except httpx.HTTPError:
                    pass

            async def connected():
                status = await get(gateway)
                return status if status and status['onebot_ws_connected'] else None

            opt = ['--config', str(config)]
            if managed:
                assert json.loads(cli('up', *opt, '--plan', '--json'))['startup_plan'] == json.loads(
                    cli('doctor', *opt, '--json'))['startup_plan']
                start('azimuthctl', 'up', *opt, '--json')

                async def read_report(predicate):
                    lines = (root / 'up.log').read_text().splitlines()
                    reports = [json.loads(line) for line in lines if line.startswith('{') and line.endswith('}')]
                    return next((report for report in reversed(reports) if predicate(report)), None)

                blocked = await until(lambda: read_report(lambda r:
                    (r.get('first_failure') or {}).get('component') == 'qq-gateway'
                    and 'token file' in r['first_failure']['next_step']), 'missing bridge auth is explicit')
                assert not blocked['platform_states']['qq']['platform_connected'] and not outbound
                token_file.touch(mode=0o600)
                token_file.write_text('fixture-bridge')
                gateway_health = await until(connected, 'managed gateway WS connected')
                core_health = await until(lambda: get(api), 'managed Core health')
                await wire.put(event(101, PRIVATE, [{'type': 'text', 'data': {'text': '!help'}}]))
            else:
                if renderer_runtime:
                    start('azimuthctl', 'render', 'serve', *opt, '--runtime-dir', str(renderer_runtime),
                          '--port', str(renderer_port))
                    async def renderer_ready():
                        status = await get(cfg['renderer_url'])
                        return status if status and status.get('worker_ready') else None
                    await until(renderer_ready, 'installed renderer ready')
                start('azimuth-qq-gateway', *opt)
                await until(connected, 'gateway WS connected')
                # Keep the receiver down while the source takes custody, then
                # restart the source before allowing any business processing.
                queued = event(101, PRIVATE, [{'type':'text','data':{'text':'!help'}}])
                await wire.put(queued)
                async def captured():
                    reply = await http.get(gateway + '/api/messages/get',
                                           params={'chat_id': PRIVATE, 'message_id': 101})
                    return reply.is_success and reply.json().get('status') == 'ok'
                await until(captured, 'source durably captured input')
                await stop('azimuth-qq-gateway')
                async def peer_disconnected():
                    return not connections
                await until(peer_disconnected, 'old OneBot client disconnected')
                start('azimuth-qq-gateway', *opt)
                gateway_health = await until(connected, 'replacement gateway WS connected')
                start('azimuthctl', 'service', *opt)
                core_health = await until(lambda: get(api), 'Core health')
                start('azimuthctl', 'workers', *opt)
                start('azimuthctl', 'qq-private', *opt)
                start('azimuthctl', 'qq-public', *opt)
            health = {'gateway': gateway_health, 'core': core_health}
            for name, p in [('private', private_port), ('public', public_port)]:
                health[name] = await until(lambda: get(f'http://127.0.0.1:{p}'), f'{name} host health')
            assert health['private']['status'] == health['public']['status'] == 'ok', health
            save(root / 'health.json', health)

            async def confirmed(count):
                if len(outbound) < count:
                    return
                parts = query(state / 'core.sqlite3', '''
                   SELECT d.state AS delivery, p.state AS part, p.receipt
                     FROM deliveries d JOIN delivery_parts p USING (delivery_id)
                     ORDER BY d.created, p.ordinal''')
                if len(parts) >= count and all(r['part'] == 'delivered' and json.loads(r['receipt']).get('confirmed') is True for r in parts):
                    return parts

            async def inject(mid, group, text, *, reply=None, mention=False):
                parts = ([{'type': 'reply', 'data': {'id': str(reply)}}] if reply else [])
                if mention:
                    parts.append({'type': 'at', 'data': {'qq': str(BOT)}})
                parts.append({'type': 'text', 'data': {'text': text}})
                await wire.put(event(mid, group, parts))

            await until(lambda: confirmed(1), '!help confirmed')
            await inject(102, PRIVATE, 'perform the isolated test task')
            await until(lambda: confirmed(2), 'ordinary turn confirmed')
            assert any('SCOPE_OK' in str(s['message']) for s in outbound), outbound
            if not managed:
                await stop('workers')
            await inject(103, PRIVATE, 'STAGE1_STRUCTURED')
            async def reaction_seen(mid, emoji):
                return any(r['message_id'] == mid and r['emoji_id'] == str(emoji) and r['set']
                           for r in reactions)
            async def core_queued():
                return query(state / 'core.sqlite3', "SELECT state FROM inbox WHERE source_key=? AND state='queued'",
                             (f'qq:{PRIVATE}:103',))
            if not managed:
                await until(core_queued, 'inbox retained while workers are stopped')
                await until(lambda: reaction_seen(103, 128064), 'native eyes receipt')
                start('azimuthctl', 'workers', *opt)
            await until(lambda: reaction_seen(103, 373), 'native tool reaction')
            await until(lambda: confirmed(3), 'structured reply confirmed')
            await until(lambda: reaction_seen(103, 9989), 'native completion reaction')
            rendered_reply = outbound[2]['message']
            if renderer_runtime:
                assert all(part['type'] == 'image' for part in rendered_reply if part['type'] != 'reply'), rendered_reply
                assert any(part['type'] == 'image' for part in rendered_reply), rendered_reply
            else:
                plain = ''.join(part['data']['text'] for part in rendered_reply if part['type'] == 'text')
                assert all(token in plain for token in ('STRUCTURED_OK', 'list-one', 'list-two', 'code-ok')), plain
            for group in (PUBLIC, AZ_LIKE):
                count = len(outbound)
                await inject(group + 100, group, 'first public task', mention=True)
                await until(lambda: confirmed(count + 1), f'{group} mention confirmed')
                mid = outbound[count]['message_id']
                await inject(group + 200, group, 'continue same session', reply=mid)
                await until(lambda: confirmed(count + 2), f'{group} quote-only continuation confirmed')
                rows = query(state / 'core.sqlite3',
                             'SELECT session_id FROM inbox WHERE source_key IN (?,?)',
                             (f'qq:{group}:{group+100}', f'qq:{group}:{group+200}'))
                assert len(rows) == 2 and rows[0] == rows[1], rows

            receipts = await until(lambda: confirmed(7), 'all seven sends confirmed')
            await asyncio.sleep(1)
            assert len(outbound) == 7, outbound
            inbox = query(state / 'core.sqlite3', "SELECT source_key FROM inbox WHERE source_key LIKE 'qq:%'")
            assert len(inbox) == 7, inbox
            history = query(state / 'qq-gateway' / 'gateway.sqlite3',
                            'SELECT chat, mid, archive FROM messages WHERE archive=1 ORDER BY position')
            assert sorted(int(row['mid']) for row in history) == sorted(msg['message_id'] for msg in outbound), history
            if managed:
                report = await until(lambda: read_report(lambda r: r['platform_states']['qq']['delivery_verified']),
                                     'managed assessment has all three group receipts')
                assert report['platform_states']['qq']['platform_connected'] is True
                assert report['platform_states']['qq']['process_started'] is True
                assert next(r for r in report['components'] if r['component'] == 'core')['pid'] == core_health['pid']
                assert not any(any(word in str(m).lower() for word in
                               ('startup-logs/', 'not ready; run', 'token file; rerun')) for m in outbound)
                save(root / 'startup-assessment.json', report)
                bridge_closing.set()
                expired = await until(lambda: read_report(lambda r:
                    r['platform_states']['qq']['process_started'] and
                    r['platform_states']['qq']['platform_connected'] is False and
                    r['platform_states']['qq']['delivery_verified']), 'bridge disconnect only clears connection')
                assert next(r for r in expired['components'] if r['component'] == 'core')['pid'] == core_health['pid']
                assert len(outbound) == 7
                save(root / 'startup-faults.json', {'missing_token': blocked, 'closed_connection': expired})
            save(root / 'evidence.json', {'outbound': outbound, 'receipts': receipts,
                                         'inbox': inbox, 'gateway_history': history, 'reactions': reactions})
    finally:
        workers = state / 'core.sqlite3'
        for _, proc in reversed(procs):
            if proc.poll() is None:
                proc.terminate()
        for _, proc in reversed(procs):
            try:
                await asyncio.to_thread(proc.wait, 8)
            except subprocess.TimeoutExpired:
                proc.kill()
                await asyncio.to_thread(proc.wait)
        if workers.exists():
            try:
                rows = query(workers, 'SELECT pid FROM runtime_owners')
            except sqlite3.OperationalError:
                rows = []
            for row in rows:
                pid = row['pid']
                try:
                    raw = (Path('/proc') / str(pid) / 'environ').read_bytes().split(b'\0')
                    if os.fsencode(f'CORTEX_CONFIG={config}') in raw:
                        os.killpg(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                except FileNotFoundError:
                    pass
        bridge_closing.set()
        bridge.should_exit = True
        await asyncio.wait_for(bridge_task, 5)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path, help='fresh non-checkout directory for evidence')
    parser.add_argument('fixture', type=Path, help='scope_app_server.py from the test fixtures')
    parser.add_argument('--renderer-runtime', type=Path, help='prepared runtime for real Chromium render; omit for text fallback')
    parser.add_argument('--managed', action='store_true', help='Run the installed init/doctor/up path')
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    asyncio.run(run(root, args.fixture.resolve(), args.renderer_runtime, args.managed))
