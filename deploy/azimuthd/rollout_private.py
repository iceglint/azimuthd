"""One-shot authorized private QQ rollout; never restart Supervisor itself.

Uses the existing actual maintenance fence. Keeps only the changed configuration
fields and original program definition needed for target-local recovery.
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

import httpx


def atomic(path, text):
    path = Path(path)
    fd, name = tempfile.mkstemp(prefix='.cortex-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as stream: stream.write(text)
        os.chmod(name, path.stat().st_mode & 0o777 if path.exists() else 0o600)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def supervisor(*args):
    result = subprocess.run(['sudo', '-n', 'supervisorctl', '-c', '/etc/supervisor/supervisord.conf', *args],
        capture_output=True, text=True, timeout=90)
    if result.returncode and not (args[0] == 'status' and result.returncode == 3):
        raise RuntimeError(result.stdout + result.stderr)
    return result.stdout.strip()


def program_write(path, text):
    result = subprocess.run(['sudo', '-n', 'tee', str(path)], input=text, capture_output=True, text=True, timeout=10)
    if result.returncode: raise RuntimeError(result.stderr)


async def deploy(row, core, state):
    from azimuthd.surfaces.qq.product.configs import ControllerConfig
    source = Path(row['config']); config = ControllerConfig.load(source)
    if any(b.is_public for b in config.bindings.values()):
        raise ValueError('public binding is outside this private rollout')
    program = row['program']
    actual = supervisor('status', program)
    if ' RUNNING ' not in actual: return {'program': program, 'state': 'preserved_inactive', 'status': actual}
    async with httpx.AsyncClient(trust_env=False, timeout=10) as client:
        status = (await client.get(row['internal'] + '/api/maintenance/status')).json()
        if not status.get('business_idle') or not status.get('intake_ready'):
            return {'program': program, 'state': 'waiting_idle', 'reasons': status.get('busy_reasons')}
        response = await client.post(row['internal'] + '/api/maintenance/prepare', json={
            'expected_generation': status['generation'], 'expected_positions': status['inbound_positions'], 'quiet_seconds': 600})
        if response.status_code != 200:
            return {'program': program, 'state': 'waiting_gate', 'detail': response.json()}
        prepared = response.json(); token = prepared['generation']
        new = {'cortex_db': core['db_path'], 'cortex_media_dir': str(state / 'inbound-media'),
            'cortex_artifact_dir': str(state / 'artifacts' / program), 'cortex_renderer_url': core.get('renderer_url'),
            'controller_python': core['python'], 'controller_runtime_prefix': str(Path(core['python']).parent.parent),
            'controller_source_root': str(Path(core['checkout']) / 'src')}
        raw = json.loads(source.read_text())
        unit = Path('/etc/supervisor/conf.d') / (program + '.conf')
        previous = unit.read_text()
        record = {'program': program, 'config': str(source), 'at': time.time(), 'prepared': prepared,
                  'source_commit': subprocess.check_output(['git', '-C', core['checkout'], 'rev-parse', 'HEAD'], text=True).strip(),
                  'old_fields': {k: {'present': k in raw, 'value': raw.get(k)} for k in new}, 'old_program': previous}
        journal = state / (program + '-deployment.json')
        atomic(journal, json.dumps(record, indent=2))
        try:
            raw.update(new); ControllerConfig.model_validate(raw)
            atomic(source, json.dumps(raw, ensure_ascii=False, indent=2) + '\n')
            command = (f"/usr/bin/env CONTROLLER_EXECUTION_BUDGET_REQUIRED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 "
                f"QQ_AGENT_CONTROLLER_RELEASE_ID=cortex-{record['source_commit'][:12]} PYTHONPATH={core['checkout']}/src "
                f"{core['python']} -m azimuthd.core.host.lifecycle.cli host --platform qq --config {state}/config.json --host-config {source}")
            text = re.sub(r'^command\s*=.*$', 'command = ' + command, previous, flags=re.M)
            text = re.sub(r'^directory\s*=.*$', 'directory = ' + core['checkout'], text, flags=re.M)
            program_write(unit, text)
            supervisor('reread'); supervisor('update', program)
            deadline = time.monotonic() + 30
            while True:
                try:
                    current = (await client.get(row['internal'] + '/api/maintenance/status')).json()
                    if current.get('boot_id') != prepared['boot_id'] and current.get('intake_ready'): break
                except httpx.HTTPError: pass
                if time.monotonic() > deadline: raise RuntimeError('new private host did not become intake-ready')
                await asyncio.sleep(.5)
            activation = await client.post(row['internal'] + '/api/maintenance/activate', json={'expected_generation': token})
            activation.raise_for_status()
            runtime = (await client.get(row['internal'] + '/api/status')).json()
            record.update(state='active', activated_at=time.time(), activation=activation.json(), runtime=runtime)
            atomic(journal, json.dumps(record, ensure_ascii=False, indent=2))
            return {'program': program, 'state': 'active', 'boot_id': current['boot_id']}
        except BaseException as exc:
            # Recover only this target; accepted business writes are never rolled
            # back. Unrelated peers and shared dependencies remain untouched.
            current_raw = json.loads(source.read_text())
            for key, old in record['old_fields'].items():
                if old['present']: current_raw[key] = old['value']
                else: current_raw.pop(key, None)
            atomic(source, json.dumps(current_raw, ensure_ascii=False, indent=2) + '\n')
            program_write(unit, previous); supervisor('reread'); supervisor('update', program)
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                try:
                    now = (await client.get(row['internal'] + '/api/maintenance/status')).json()
                    if now.get('boot_id') != prepared['boot_id']:
                        restored = await client.post(row['internal'] + '/api/maintenance/activate',json={'expected_generation':token})
                    else:
                        restored = await client.post(row['internal'] + '/api/maintenance/abort',json={'expected_generation':token})
                    restored.raise_for_status(); break
                except httpx.HTTPError: await asyncio.sleep(.5)
            record.update(state='recovered', error=str(exc), recovered_at=time.time())
            atomic(journal,json.dumps(record,ensure_ascii=False,indent=2))
            raise


async def main():
    parser = argparse.ArgumentParser(); parser.add_argument('--state',type=Path,required=True); parser.add_argument('programs',nargs='+')
    args = parser.parse_args(); core = json.loads((args.state / 'config.json').read_text())
    inventory = {r['program']:r for r in json.loads((args.state / 'rollout-inventory.json').read_text())}
    for name in args.programs:
        row = inventory[name]
        if not row.get('eligible'): raise ValueError('target is outside recorded private deployment scope: ' + name)
        print(json.dumps(await deploy(row,core,args.state)),flush=True)


if __name__ == '__main__': asyncio.run(main())
