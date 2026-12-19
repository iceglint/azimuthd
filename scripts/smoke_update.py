#!/usr/bin/env python3
"""Exercise installed wheels and DSH tarballs against loopback registries only."""
import argparse
import hashlib
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import re
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time

PKG = 'dsh-plugin-azimuthd'
DEP = 'azimuth-update-smoke-dep'
ADDED = 'azimuth-update-smoke-added'
VERSIONS = ('0.2.1', '0.2.2', '0.2.3')
ROOT = Path(__file__).resolve().parents[1]

FAKE_DSH = """import io,json,os,pathlib,sys,tarfile,urllib.request
operation, flag, name, cmd, spec = sys.argv[1:]
assert (operation, flag, cmd) == ('plugin','--profile','add')
assert name == 'tui'
pkg, ver = spec.split('@')
origin = os.environ['npm_config_registry']
assert origin.startswith('http://127.0.0.1:')
with urllib.request.urlopen(origin + '/' + pkg) as response:
    url = json.load(response)['versions'][ver]['dist']['tarball']
assert url.startswith(origin + '/files/')
path = pathlib.Path(os.environ['DSH_HOME']) / 'profiles' / name
with urllib.request.urlopen(url) as response:
    archive = response.read()
with tarfile.open(fileobj=io.BytesIO(archive), mode='r:gz') as bundle:
    with __import__('tempfile').TemporaryDirectory(dir=path) as tmp:
        bundle.extractall(tmp, filter='data')
        destination = path / 'node_modules' / pkg
        __import__('shutil').rmtree(destination)
        pathlib.Path(tmp, 'package').rename(destination)
with open(path / 'calls.log', 'a') as f:
    f.write(spec + '\\n')
"""

IM = """import asyncio, json, sys
from pathlib import Path
from azimuthd.core.edge.ports.contracts import Session,Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.slack.source.ingress import SlackIngress
from azimuthd.core.host.composition.route_bindings import StoredBindings
async def main():
    p = Path(sys.argv[1])
    store = Store(p.parent / 'core.sqlite3')
    s = Session('s', Target('slack','local','1.0'), str(p.parent), config={'owner_user_id':'owner'})
    store.put_session(s)
    im = SlackIngress(store, StoredBindings(store))
    im.update_config_path = str(p)
    for i,text in enumerate(('!update on', '!update every 6h')):
        item = await im.receive({'event': {'type':'message','text':text,'channel':'local',
                              'thread_ts':'1.0','ts':f'2.{i}','user':'owner'}})
        row = store.db.execute('SELECT delivery_id, parts FROM deliveries WHERE request_key=?',
                               ('control:'+item,)).fetchone()
        assert '自动安装' in json.loads(row['parts'])[0]['text']
        store.set_delivery(row['delivery_id'], 'delivered')
    store.close()
asyncio.run(main())
"""


def command(argv, *, cwd, env=None, code=0):
    argv = list(map(str, argv))
    p = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=150)
    if p.returncode != code:
        raise RuntimeError(f'{argv}: exit {p.returncode}\n{p.stdout}\n{p.stderr}')
    return p.stdout.strip()


def build_smoke_dependencies(root, releases):
    fixture = root / 'dependency'
    fixture.mkdir()
    for name, version in ((DEP, '1.0.0'), (DEP, '2.0.0'), (ADDED, '1.0.0')):
        module = name.replace('-', '_')
        (fixture / (module + '.py')).write_text(f'VERSION = "{version}"\n')
        (fixture / 'pyproject.toml').write_text(
            f'[build-system]\nrequires = ["hatchling"]\nbuild-backend = "hatchling.build"\n'
            f'[project]\nname = "{name}"\nversion = "{version}"\n'
            f'[tool.hatch.build.targets.wheel]\nonly-include = ["{module}.py"]\n')
        command([sys.executable, '-m', 'build', '--wheel', '--no-isolation', '--outdir', releases], cwd=fixture)
    shutil.rmtree(fixture)


def builds(root, node):
    staging = root / 'build-source'
    staging.mkdir()
    releases = root / 'packages'
    releases.mkdir()
    build_smoke_dependencies(root, releases)
    for name in ('src', 'packages'):
        shutil.copytree(ROOT / name, staging / name,
                        ignore=shutil.ignore_patterns('__pycache__', 'node_modules', '.pytest_cache'))
    for name in ('pyproject.toml', 'README.md', 'LICENSE'):
        shutil.copyfile(ROOT / name, staging / name)
    pyproject = staging / 'pyproject.toml'
    init = staging / 'src/azimuthd/core/__init__.py'
    plugin = staging / 'packages/dsh-plugin-azimuthd'
    npm_manifest = plugin / 'package.json'
    old = pyproject.read_text(), init.read_text(), json.loads(npm_manifest.read_text())
    wheels = {}
    for v in VERSIONS:
        specs = [DEP + ('==2.0.0' if v == VERSIONS[2] else '==1.0.0')]
        if v == VERSIONS[2]:
            specs.append(ADDED + '==1.0.0')
        pyproject.write_text(re.sub(r'^version = "[^"]+"$', f'version = "{v}"', old[0], count=1, flags=re.M).replace(
            'dependencies = [', 'dependencies = [\n' + ''.join('  ' + json.dumps(spec) + ',\n' for spec in specs), 1))
        init.write_text(re.sub(r'^__version__ = "[^"]+"$', f'__version__ = "{v}"', old[1], count=1, flags=re.M))
        if v == VERSIONS[2]:
            doctor = staging / 'src/azimuthd/core/host/lifecycle/onboarding.py'
            doctor.write_text(doctor.read_text().replace(
                "    checks.sort(key=lambda c: order.index(c['id']))",
                "    add('update_status', 'fail', 'intentional smoke-test failure')\n"
                "    checks.sort(key=lambda c: order.index(c['id']))", 1))
        command([sys.executable, '-m', 'build', '--wheel', '--no-isolation', '--outdir', releases], cwd=staging)
        wheels[v] = next(releases.glob(f'azimuthd-{v}-*.whl'))
        npm_manifest.write_text(json.dumps({**old[2], 'version': v}))
        command(['npm', 'pack', '--ignore-scripts', '--pack-destination', releases], cwd=plugin,
                env={**os.environ, 'PATH': os.pathsep.join((str(node.parent), os.environ['PATH']))})
    shutil.rmtree(staging)
    return releases, wheels


def exercise(root, node, deps, releases, wheels, *, dependency_wheels=None):
    published = {'python': [VERSIONS[0]], 'npm': list(VERSIONS[:2])}

    class Registry(BaseHTTPRequestHandler):
        def do_GET(self):
            prefix = 'http://127.0.0.1:' + str(self.server.server_port) + '/files/'
            if self.path == '/pypi/azimuthd/json':
                data = json.dumps({'releases': {v: [{'yanked': False}] for v in published['python']}}).encode()
                mime = 'application/json'
            elif self.path.rstrip('/') in ('/simple/azimuthd', '/simple/' + DEP, '/simple/' + ADDED):
                package = self.path.rstrip('/').rsplit('/', 1)[1]
                available = [wheels[v] for v in published['python']] if package == 'azimuthd' else (
                    releases.glob(package.replace('-', '_') + '-*.whl'))
                links = []
                for wheel in available:
                    links.append(f'<a href="{prefix}{wheel.name}#sha256={hashlib.sha256(wheel.read_bytes()).hexdigest()}">{wheel.name}</a>')
                data = ('<html><body>' + '\n'.join(links) + '</body></html>').encode()
                mime = 'text/html'
            elif self.path == '/' + PKG:
                data = json.dumps({'versions': {v: {'version': v, 'dist': {
                    'tarball': f'{prefix}{PKG}-{v}.tgz'}} for v in published['npm']}}).encode()
                mime = 'application/json'
            elif self.path.startswith('/files/') and (releases / Path(self.path).name).is_file():
                data = (releases / Path(self.path).name).read_bytes()
                mime = 'application/octet-stream'
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type', mime)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Registry) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            run_matrix(root, node, deps, releases, published, f'http://127.0.0.1:{server.server_port}',
                       dependency_wheels=dependency_wheels)
        finally:
            server.shutdown()
            worker.join()


def run_matrix(root, node, deps, releases, published, origin, *, dependency_wheels=None):
    import sqlite3
    import tarfile

    venv = root / 'venv'
    inherited = [] if dependency_wheels is not None else ['--system-site-packages']
    command([sys.executable, '-m', 'venv', *inherited, venv], cwd=root)
    env = {k: v for k, v in os.environ.items() if not k.startswith(('CORTEX_', 'PIP_', 'AZIMUTHD_'))
           and k not in ('CI', 'PYTHONPATH', 'VIRTUAL_ENV', 'INVOCATION_ID')}
    env.update(PIP_CONFIG_FILE=os.devnull, PIP_DISABLE_PIP_VERSION_CHECK='1', PIP_NO_CACHE_DIR='1',
               AZIMUTHD_PYPI_URL=origin, AZIMUTHD_NPM_REGISTRY_URL=origin, DSH_HOME=str(root / 'dsh'),
               PATH=os.pathsep.join((str(venv / 'bin'), str(node.parent), env['PATH'])))
    python = venv / 'bin/python'
    if dependency_wheels is not None:
        # Avoid unrelated installed extensions affecting pip check and rollback
        # verification. The wheelhouse is searched only in addition to the
        # simulated registry; fixture Azimuthd releases still come from loopback.
        env['PIP_FIND_LINKS'] = str(dependency_wheels)
    command([python, '-m', 'pip', 'install', '--no-index', '--no-deps', '--force-reinstall',
             *deps], cwd=root, env=env)
    command([python, '-m', 'pip', 'install', '--index-url', origin + '/simple', 'azimuthd[rendering]==0.2.1'], cwd=root, env=env)
    dsh = venv / 'bin/dsh'
    dsh.write_text(f'#!{python}\n' + FAKE_DSH)
    dsh.chmod(0o700)
    profile = root / 'dsh/profiles/tui'
    profile.mkdir(parents=True)
    (profile / 'package.json').write_text(json.dumps({'dependencies': {PKG: '0.2.1'}}))
    modules = profile / 'node_modules'
    modules.mkdir()
    with tarfile.open(releases / f'{PKG}-0.2.1.tgz') as f:
        f.extractall(modules, filter='data')
    (modules / 'package').rename(modules / PKG)

    ctl = venv / 'bin/azimuthctl'
    data = root / 'data'
    command([ctl, 'init', '--json', '--data-dir', data, '--harness', 'mock',
             '--dsh-executable', dsh, '--api-url', 'http://127.0.0.1:1'], cwd=root, env=env)
    cfg = data / 'config.json'
    raw = json.loads(cfg.read_text())
    marker = root / 'restart.json'
    raw['auto_update'] = {'restart_command': [str(python), '-c',
        "import pathlib,sys; from importlib.metadata import version; pathlib.Path(sys.argv[1]).write_text(version('azimuthd'))", str(marker)]}
    cfg.write_text(json.dumps(raw))
    env['CORTEX_CONFIG'] = str(cfg)
    command([python, '-c', IM, cfg], cwd=root, env=env)
    applied = json.loads(cfg.read_text())['auto_update']
    assert (applied['enabled'], applied['check_interval_hours']) == (True, 6)
    published['python'].append('0.2.2')
    base = [ctl, 'update', '--config', cfg, '--json']
    with sqlite3.connect(data / 'core.sqlite3') as db:
        # Use a real on-disk running turn; no upstream model/API runs.
        db.execute("INSERT INTO turns(turn_id,session_id,box_id,state,native_session_id,started) VALUES('busy','s','busy','running',NULL,?)", (time.time(),))
    busy = json.loads(command([*base, '--auto'], cwd=root, env=env))
    assert busy['status'] == 'deferred_busy' and not marker.exists()
    print('busy:', busy, flush=True)
    with sqlite3.connect(data / 'core.sqlite3') as db:
        db.execute("UPDATE turns SET state='completed' WHERE turn_id='busy'")
    result = json.loads(command([*base, '--auto'], cwd=root, env=env))
    assert (result['status'], result['target'], result['restart_state']) == ('updated', '0.2.2', 'restart_requested'), result
    assert result['dsh'][0]['status'] == 'updated'
    for _ in range(30):
        if marker.is_file() and marker.read_text() == '0.2.2':
            break
        time.sleep(0.1)
    assert marker.read_text() == '0.2.2'
    assert command([ctl, '--version'], cwd=root, env=env) == '0.2.2'
    assert json.loads(command([ctl, 'doctor', '--config', cfg, '--json'], cwd=root, env=env))['ok']
    assert 'rendering' in json.loads(command([*base, '--status'], cwd=root, env=env))['extras']
    with sqlite3.connect(data / 'backups/core.sqlite3.pre-0.2.2.bak') as backup:
        assert backup.execute("SELECT state FROM turns WHERE turn_id='busy'").fetchone()[0] == 'completed'
    print('positive:', result, flush=True)

    published['python'].append('0.2.3')
    command([*base, '--check'], cwd=root, env=env)
    failed = json.loads(command([*base, '--auto'], cwd=root, env=env, code=1))
    assert (failed['result'], failed['target']) == ('rolled_back', '0.2.3')
    assert command([ctl, '--version'], cwd=root, env=env) == '0.2.2'
    assert command([python, '-c', f'import importlib.util as u; import {DEP.replace("-", "_")} as d; '
                    f'assert u.find_spec("{ADDED.replace("-", "_")}") is None; print(d.VERSION)'],
                   cwd=root, env=env) == '1.0.0'
    print('rollback dependencies: old dependency 1.0.0 restored; new dependency absent', flush=True)
    with sqlite3.connect(data / 'core.sqlite3') as db:
        incident = db.execute("SELECT code, detail FROM incidents WHERE incident_key='auto_update'").fetchone()
        assert incident[0] == 'verification_failed' and json.loads(incident[1])['restored']
    blocked = json.loads(command([*base, '--auto'], cwd=root, env=env))
    assert blocked['status'] == 'blocked_failed_version'
    assert json.loads((data / 'update-state.json').read_text())['failed_versions']['0.2.3']['reason'] == 'verification_failed'
    print('rollback:', failed, 'next run:', blocked['status'], flush=True)

    published['npm'].append('0.2.3')
    update = (modules / PKG / 'lib/update.js').as_uri()
    script = f"""import {{ autoUpdate }} from {json.dumps(update)};
      console.log(JSON.stringify(await autoUpdate({{ autoUpdate: true }})));"""
    npm = json.loads(command([node, '--input-type=module', '-e', script], cwd=root, env=env))
    assert (npm['status'], npm['installed']) == ('updated', '0.2.3'), npm
    script = f"""import {{ status }} from {json.dumps((modules / PKG / 'lib/runtime.js').as_uri())};
      console.log(JSON.stringify((await status({{autoUpdate:true}},{{}},new AbortController().signal)).updates));"""
    drift = json.loads(command([node, '--input-type=module', '-e', script], cwd=root, env=env))
    assert (drift['pluginVersion'], drift['coreVersion'], drift['versionDrift']) == ('0.2.3', '0.2.2', True)
    assert (drift['latestPypi'], drift['latestNpm']) == ('0.2.3','0.2.3')
    assert (profile / 'calls.log').read_text().splitlines() == [PKG+'@0.2.2', PKG+'@0.2.3']
    print('DSH plugin independent:', npm, 'reported:', drift, flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', type=Path, required=True, help='New isolated output directory')
    p.add_argument('--node', type=Path, required=True, help='Node 24 executable')
    p.add_argument('--rendering-wheels', type=Path, nargs=2, required=True,
                   help='Local markdown-it-py and Pillow wheels (installed inside the smoke venv)')
    p.add_argument('--dependency-wheels', type=Path,
                   help='Offline wheelhouse for runtime dependencies; use a clean venv instead of shared packages')
    args = p.parse_args()
    root, node = args.output.resolve(), args.node.absolute()
    root.mkdir(mode=0o700)
    exercise(root, node, [p.resolve() for p in args.rendering_wheels], *builds(root, node),
             dependency_wheels=args.dependency_wheels.resolve(strict=True) if args.dependency_wheels else None)


if __name__ == '__main__':
    main()
