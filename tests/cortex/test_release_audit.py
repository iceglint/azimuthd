from io import BytesIO
import json

import pytest
import tarfile
import runpy
from pathlib import Path
from zipfile import ZipFile

audit = runpy.run_path(str(Path(__file__).resolve().parents[2]/'scripts/release_audit.py'))


def declare(root, *members, target='sdist'):
    with (root / 'pyproject.toml').open('a') as project:
        project.write(f'\n[tool.hatch.build.targets.{target}]\nonly-include = ' + json.dumps(members) + '\n')


def test_flags_lazy_imports_and_private_deployment_text(tmp_path):
    pkg = tmp_path/'src/cortex'
    pkg.mkdir(parents=True)
    (pkg/'module.py').write_text('def bind():\n    from cortex_slack.bindings import SlackBindings\n')
    dep = tmp_path/'deploy'
    dep.mkdir()
    (dep/'unit.example').write_text('Home=/home/' 'operator/example\n')
    gh = tmp_path/'.github/workflows'
    gh.mkdir(parents=True)
    (gh/'ci.yml').write_text('run: /home/' 'operator/ci\n')
    (tmp_path/'Dockerfile').write_text('ENV X=/home/' 'operator/docker\n')
    declare(tmp_path, 'src/cortex/module.py', 'deploy/unit.example', '.github/workflows/ci.yml', 'Dockerfile')
    issues = audit['audit'](tmp_path)
    assert [(i['kind'], i['file'], i['line']) for i in issues] == [
        ('import', 'src/cortex/module.py', 2),
        ('privacy', 'deploy/unit.example', 1),
        ('privacy', '.github/workflows/ci.yml', 1),
        ('privacy', 'Dockerfile', 1),
        ('dependency_dag', 'src/cortex/module.py', 2),
        ('unshipped_import', 'src/cortex/module.py', 2),
    ]


def test_workflow_audit_rejects_plain_run_with_colon_but_accepts_block(tmp_path):
    workflows = tmp_path/'.github/workflows'
    workflows.mkdir(parents=True)
    header = 'on: push\njobs:\n  smoke:\n    runs-on: ubuntu-latest\n    steps:\n'
    command = "echo 'expected: value'"
    (workflows/'bad.yml').write_text(f'{header}      - run: {command}\n')
    (workflows/'good.yaml').write_text(f'{header}      - run: |-\n          {command}\n')
    declare(tmp_path, '.github/workflows/bad.yml', '.github/workflows/good.yaml')
    assert audit['audit'](tmp_path) == [
        {'kind': 'workflow_yaml_syntax', 'file': '.github/workflows/bad.yml', 'line': 6},
    ]


def test_workflow_audit_rejects_non_mapping_document(tmp_path):
    workflows = tmp_path/'.github/workflows'
    workflows.mkdir(parents=True)
    (workflows/'list.yaml').write_text('- not a mapping\n')
    declare(tmp_path, '.github/workflows/list.yaml')
    assert audit['audit'](tmp_path) == [
        {'kind': 'workflow_yaml_not_mapping', 'file': '.github/workflows/list.yaml', 'line': 0},
    ]


def test_verify_wheel_audits_privacy_and_unexpected_entries(tmp_path):
    (tmp_path/'src/cortex').mkdir(parents=True)
    (tmp_path/'src/cortex/data.json').write_text('{}')
    wheel = tmp_path/'azimuthd-0.1.0-py3-none-any.whl'
    with ZipFile(wheel, 'w') as zf:
        zf.writestr('cortex/data.json', '{}')
        zf.writestr('cortex/leak.py', 'PATH = "/home/' 'operator/secret"\n')
        zf.writestr('stray_top/debug.txt', 'hello\n')
        zf.writestr('azimuthd-0.1.0.dist-info/METADATA', 'Name: azimuthd\n')
    declare(tmp_path, 'src/cortex/data.json', target='wheel')
    issues = audit['verify_wheel'](tmp_path, wheel)
    assert {(i['kind'], i['file']) for i in issues} >= {
        ('privacy', 'cortex/leak.py'),
        ('wheel_unexpected_entry', 'stray_top/debug.txt'),
        ('wheel_unexpected_entry', 'cortex/leak.py'),
    }


def test_core_imports_without_adapters():
    assert audit['import_smoke'](audit['ROOT']) == []


@pytest.mark.parametrize('source', [
    'import cortex.required\n',
    'from cortex.required import value\n',
    'def load():\n    from .required import value\n',
    'from . import required\n',
    'import importlib\nvalue = importlib.import_module("cortex.required")\n',
])
def test_manifest_rejects_unshipped_import_even_when_both_targets_omit_it(tmp_path, source):
    package = tmp_path / 'src/cortex'
    package.mkdir(parents=True)
    (package / '__init__.py').write_text('')
    (package / 'consumer.py').write_text(source)
    (package / 'required.py').write_text('value = 1\n')
    members = {'src/cortex/__init__.py', 'src/cortex/consumer.py'}
    declare(tmp_path, *sorted(members))
    declare(tmp_path, *sorted(members), target='wheel')
    issues = audit['audit'](tmp_path)
    assert [(issue['kind'], issue['target']) for issue in issues] == [
        ('unshipped_import', 'cortex.required'),
    ]
    assert audit['import_closure_findings'](tmp_path, members | {'src/cortex/required.py'}) == []


def test_architecture_gate_rejects_reverse_edges_and_surface_branches(tmp_path):
    core = tmp_path/'src/cortex'
    core.mkdir(parents=True)
    (core/'dispatch.py').write_text(
        "def send(target):\n    if target.platform == 'slack':\n        return True\n")
    image = tmp_path/'src/cortex_im'
    image.mkdir(parents=True)
    (image/'inbound.py').write_text('from cortex_qq import ingress\n')
    router = tmp_path/'src/cortex_router'
    router.mkdir(parents=True)
    (router/'daemon.py').write_text('import cortex_slack\n')
    members = {
        'src/cortex/dispatch.py',
        'src/cortex_im/inbound.py',
        'src/cortex_router/daemon.py',
    }

    issues = audit['architecture_findings'](tmp_path, members)

    assert {(issue['kind'], issue['file']) for issue in issues} == {
        ('core_surface_branch', 'src/cortex/dispatch.py'),
        ('dependency_dag', 'src/cortex_im/inbound.py'),
        ('dependency_dag', 'src/cortex_router/daemon.py'),
    }


def test_architecture_gate_limits_platform_migrations_to_expiring_allowlist(tmp_path):
    path = tmp_path/'src/cortex/route_migration.py'
    path.parent.mkdir(parents=True)
    path.write_text(
        '# Retire in v0.8.0 when the legacy routes.json schemas are no longer supported.\n'
        "def migrate(platform):\n    if platform == 'slack':\n        return True\n")

    assert audit['architecture_findings'](tmp_path, {'src/cortex/route_migration.py'}) == []

    path.write_text("def migrate(platform):\n    if platform == 'slack':\n        return True\n")
    assert audit['architecture_findings'](tmp_path, {'src/cortex/route_migration.py'}) == [
        {'kind': 'migration_retirement_missing', 'file': 'src/cortex/route_migration.py', 'line': 1},
    ]


def test_repository_tree_has_zero_release_audit_findings():
    assert audit['audit'](audit['ROOT']) == []


def test_architecture_gate_checks_unlisted_modules_and_dynamic_imports(tmp_path):
    path = tmp_path / 'src/cortex/unlisted.py'
    path.parent.mkdir(parents=True)
    path.write_text("import importlib\nvalue = importlib.import_module('cortex_im.audience')\n"
                    "def selected(platform):\n    return platform == 'qq'\n")
    findings = audit['architecture_findings'](tmp_path, set())
    assert {(item['kind'], item['line']) for item in findings} == {
        ('dependency_dag', 2), ('core_surface_branch', 4)}


@pytest.mark.parametrize('source', [
    "result = platform == 'slack'\n",
    "def selected(platform):\n    return platform == 'qq'\n",
    "names = [name for name in ('qq', 'slack')]\n",
    "match platform:\n    case 'qq':\n        pass\n",
    "if 'cortex_slack.listener' in entries:\n    pass\n",
    "units = [unit for unit in ('cortex-qq-public.service',)]\n",
    "selected = b'cortex_qq.standalone.cli' in command\n",
])
def test_architecture_gate_covers_expression_and_pattern_branches(tmp_path, source):
    path = tmp_path / 'src/cortex/selector.py'
    path.parent.mkdir(parents=True)
    path.write_text(source)
    assert {item['kind'] for item in audit['architecture_findings'](tmp_path, set())} == {'core_surface_branch'}


def test_optional_external_patterns_loaded_from_export_root(tmp_path):
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    script = scripts / 'release_audit.py'
    script.write_bytes((audit['ROOT'] / 'scripts/release_audit.py').read_bytes())
    model = 'model-quartz-demo'
    sample = Path(model + '.txt')
    payload = f"MODEL_LIMITS = {{{model!r}: 314}}\n".encode()
    assert not runpy.run_path(str(script))['privacy_findings'](sample, payload)
    (scripts / 'release-private-pattern.txt').write_text(
        r'(?<![A-Za-z0-9])model-quartz-demo(?![A-Za-z0-9])')
    findings = runpy.run_path(str(script))['privacy_findings']
    assert [f['line'] for f in findings(sample, payload.upper())] == [0, 1]
    assert not findings(Path('notmodel-quartz-demonstration'),
                        b'MODEL_LIMITS = {"notmodel-quartz-demonstration": 314}')


def test_verify_sdist_rejects_missing_module_even_with_valid_pkg_info(tmp_path):
    prefix = 'azimuthd-0.2.1/'
    project = b'[project]\nname = "azimuthd"\nversion = "0.2.1"\n'
    metadata = b'Metadata-Version: 2.4\nName: azimuthd\nVersion: 0.2.1\n'
    path = 'src/cortex/example.py'
    module = b'answer = 42\n'
    (tmp_path / path).parent.mkdir(parents=True)
    (tmp_path / path).write_bytes(module)
    (tmp_path / 'pyproject.toml').write_bytes(project)
    declare(tmp_path, 'pyproject.toml', path)
    project = (tmp_path / 'pyproject.toml').read_bytes()
    sdist = tmp_path / 'azimuthd-0.2.1.tar.gz'

    def package(extra):
        with tarfile.open(sdist, 'w:gz') as tar:
            entries = {'pyproject.toml': project, 'PKG-INFO': metadata, **extra}
            for name, data in entries.items():
                item = tarfile.TarInfo(prefix + name)
                item.size = len(data)
                tar.addfile(item, BytesIO(data))
        return audit['verify_tarball'](tmp_path, sdist, sdist=True)

    assert package({path: module}) == []
    assert package({}) == [{'kind': 'sdist_missing_entry', 'file': prefix + path}]
    assert package({path: b'answer = 0\n'}) == [
        {'kind': 'sdist_content_mismatch', 'file': prefix + path},
    ]


def test_public_example_name_does_not_exempt_deployment_markers():
    path = Path('examples/plugins/independent-' 'review/PLUGIN.md')
    assert not audit['privacy_findings'](path, b'azimuth-independent-' b'review')
    assert audit['privacy_findings'](path, b'/home/' b'operator/tools/independent-' b'review')
    if audit['_external_pattern_file'].is_file():
        assert audit['privacy_findings'](path, b'#' b'independent-' b'review')
        assert audit['privacy_findings'](path, b'independent' b'_review')


def _fixture_release(root):
    """Small real archives that pass the production verifier."""
    import base64
    import hashlib
    import shutil

    scripts = root / 'scripts'
    scripts.mkdir()
    for script in ('release_audit.py', 'verify_publish_artifacts.py'):
        shutil.copyfile(audit['ROOT'] / 'scripts' / script, scripts / script)
    (root / 'pyproject.toml').write_text('[project]\nname = "azimuthd"\nversion = "1.2.3"\n')
    plugin = root / 'packages/dsh-plugin-azimuthd'
    plugin.mkdir(parents=True)
    (plugin / 'package.json').write_text(json.dumps({
        'name': 'dsh-plugin-azimuthd', 'version': '1.2.3', 'files': ['entry.js'],
        'repository': {'url': 'https://github.com/iceglint/azimuthd.git', 'directory': 'packages/dsh-plugin-azimuthd',
                       'type': 'git'},
    }))
    (plugin / 'entry.js').write_text('export {};\n')
    src = root / 'src/cortex/module.py'
    src.parent.mkdir(parents=True)
    src.write_text('VERSION = "1.2.3"\n')
    declare(root, 'src/cortex/module.py', 'pyproject.toml')
    declare(root, 'src/cortex/module.py', target='wheel')

    def pack(dst, files):
        with tarfile.open(dst, 'w:gz') as tar:
            for name, data in files.items():
                member = tarfile.TarInfo(name)
                member.size = len(data)
                tar.addfile(member, BytesIO(data))

    (root / 'pypi').mkdir()
    (root / 'npm').mkdir()
    metadata = b'Name: azimuthd\nVersion: 1.2.3\n'
    stem = 'azimuthd-1.2.3'
    info = stem + '.dist-info/'
    pack(root / 'pypi' / (stem + '.tar.gz'), {
        stem+'/PKG-INFO': metadata, stem+'/pyproject.toml': (root/'pyproject.toml').read_bytes(),
        stem+'/src/cortex/module.py': src.read_bytes(),
    })
    members = {info+'METADATA': metadata, info+'WHEEL': b'Wheel-Version: 1.0\n',
               info+'entry_points.txt': b'', info+'licenses/LICENSE': b'',
               'cortex/module.py': src.read_bytes()}
    record = ''.join(f'{n},sha256={base64.urlsafe_b64encode(hashlib.sha256(b).digest()).decode().rstrip("=")},{len(b)}\n'
                     for n, b in members.items()) + info+'RECORD,,\n'
    with ZipFile(root / 'pypi' / (stem + '-py3-none-any.whl'), 'w') as wheel:
        for name, data in members.items():
            wheel.writestr(name, data)
        wheel.writestr(info+'RECORD', record)
    pack(root / 'npm/dsh-plugin-azimuthd-1.2.3.tgz', {
        'package/'+p.name: p.read_bytes() for p in plugin.iterdir()
    })


@pytest.mark.parametrize(('event', 'target', 'state'), [
    ('release', 'all', 'missing'),
    ('workflow_dispatch', 'all', 'existing'),
    ('workflow_dispatch', 'pypi', 'changed_metadata'),
    *(( 'workflow_dispatch', target, state)
      for target in ('pypi', 'npm') for state in ('existing', 'missing', 'tampered', 'bad_readback')),
])
def test_publish_reconciles_only_selected_assets(tmp_path, event, target, state):
    import base64
    import gzip
    import hashlib
    import os
    import subprocess
    import sys
    import yaml

    jobs = yaml.safe_load((audit['ROOT'] / '.github/workflows/publish.yml').read_bytes())['jobs']
    reconcile = next(step['run'] for step in jobs['release-assets']['steps']
                     if step.get('name', '').startswith('Reconcile selected'))
    for registry in ('pypi', 'npm'):
        downstream = jobs['publish-'+registry]
        assert "needs.release-assets.result == 'success'" in downstream['if']
        assert 'skipped' not in downstream['if']
        assert any(s.get('with', {}).get('name') == 'verified-'+registry+'-dist' for s in downstream['steps'])
    build = next(step['run'] for step in jobs['build']['steps']
                 if step.get('name') == 'Build and verify distribution files')
    assert "git show -s --format=%ct 'FETCH_HEAD^{commit}'" in build
    release_source = next(step['run'] for step in jobs['build']['steps'] if step.get('id') == 'release-source')
    assert 'git checkout --detach "$commit"' in release_source

    _fixture_release(tmp_path)
    runner = tmp_path / 'runner'
    runner.mkdir()
    remote = tmp_path / 'remote'
    remote.mkdir()
    cli_path = tmp_path / 'bin'
    cli_path.mkdir()
    gh = cli_path / 'gh'
    gh.write_text(f'#!{sys.executable}\n'+'''import os, shutil, sys
from pathlib import Path
action = sys.argv[2]
remote = Path(os.environ['FAKE_RELEASE'])
with (remote.parent/'calls').open('a') as log:
    print(action, *(sys.argv[4:]), file=log)
if action == 'view':
    print(*sorted(p.name for p in remote.iterdir()), sep='\\n')
elif action == 'upload':
    src = Path(sys.argv[4])
    assert not (remote/src.name).exists()
    shutil.copyfile(src, remote/src.name)
elif action == 'download':
    name = sys.argv[sys.argv.index('--pattern')+1]
    dst = Path(sys.argv[sys.argv.index('--output')+1])
    shutil.copyfile(remote/name, dst)
    if os.environ.get('BAD_READBACK'):
        dst.write_bytes(dst.read_bytes()+b'bad')
else:
    raise AssertionError(sys.argv)
''')
    gh.chmod(0o700)
    wheel = next((tmp_path / 'pypi').glob('*.whl'))
    npm = next((tmp_path / 'npm').glob('*.tgz'))
    sdist = next((tmp_path / 'pypi').glob('*.tar.gz'))
    original_sdist = sdist.read_bytes()
    selected = [p for registry, p in (('pypi', wheel), ('npm', npm)) if target in (registry, 'all')]
    initial = {p.name: p.read_bytes() for p in (wheel, npm)}
    if target != 'all':
        # An invalid unselected attachment must be ignored, rather than downloaded or replaced.
        other = npm if selected[0] == wheel else wheel
        (remote / other.name).write_bytes(b'unselected')

    for asset in selected:
        if state == 'changed_metadata':
            with ZipFile(asset) as archive:
                entries = {name: archive.read(name) for name in archive.namelist()}
            entry = next(name for name in entries if name.endswith('/entry_points.txt'))
            record = next(name for name in entries if name.endswith('/RECORD'))
            entries[entry] = b'[console_scripts]\nexample = cortex.other:main\n'
            digest = base64.urlsafe_b64encode(hashlib.sha256(entries[entry]).digest()).decode().rstrip('=')
            entries[record] = ''.join(
                f'{entry},sha256={digest},{len(entries[entry])}\n' if line.startswith(entry+',') else line
                for line in entries[record].decode().splitlines(keepends=True)
            ).encode()
            with ZipFile(remote / asset.name, 'w') as archive:
                for name, data in entries.items():
                    archive.writestr(name, data)
            assert audit['verify_wheel'](tmp_path, remote / asset.name) == []
        elif state == 'tampered':
            # Keep a well-formed archive, with a released source member changed.
            if asset == wheel:
                with ZipFile(asset) as old, ZipFile(remote / asset.name, 'w') as changed:
                    for name in old.namelist():
                        data = old.read(name)
                        changed.writestr(name, data + b'# changed' if name == 'cortex/module.py' else data)
            else:
                with tarfile.open(asset) as old, tarfile.open(remote / asset.name, 'w:gz') as changed:
                    for member in old.getmembers():
                        data = old.extractfile(member).read()
                        if member.name == 'package/entry.js':
                            data += b'// changed'
                            member.size = len(data)
                        changed.addfile(member, BytesIO(data))
        elif state == 'existing':
            # Different compression/container bytes, identical verified members.
            if asset == npm:
                repacked = gzip.compress(gzip.decompress(asset.read_bytes()), mtime=0)
            else:
                output = BytesIO()
                with ZipFile(asset) as old, ZipFile(output, 'w') as new:
                    new.comment = b'different container bytes'
                    for member in old.infolist():
                        new.writestr(member, old.read(member))
                repacked = output.getvalue()
            assert repacked != initial[asset.name]
            (remote / asset.name).write_bytes(repacked)
    os.symlink(sys.executable, cli_path / 'python')
    env = {**os.environ, 'PATH': str(cli_path)+os.pathsep+os.environ['PATH'],
           'RUNNER_TEMP': str(runner), 'FAKE_RELEASE': str(remote), 'RELEASE_TAG': 'v1.2.3',
           'GITHUB_EVENT_NAME': event, 'GITHUB_REPOSITORY': 'fixture/fixture', 'PUBLISH_TARGET': target}
    if state == 'bad_readback':
        env['BAD_READBACK'] = '1'
    result = subprocess.run(['bash', '-eo', 'pipefail', '-c', reconcile], cwd=tmp_path,
                            env=env, capture_output=True, text=True)
    calls = (tmp_path/'calls').read_text().splitlines()
    assert (result.returncode == 0) == (state in {'missing', 'existing'}), result.stderr
    assert sdist.read_bytes() == original_sdist
    if target != 'all':
        assert all(other.name not in call for call in calls)
        assert other.read_bytes() == initial[other.name] and (remote / other.name).read_bytes() == b'unselected'
    if state in {'existing', 'tampered', 'changed_metadata'}:
        assert not any(c.startswith('upload ') for c in calls)
    if state == 'tampered':
        assert 'publish verification failed' in result.stderr
    if state == 'changed_metadata':
        assert 'execution metadata does not match' in result.stderr
    for asset in selected:
        if result.returncode == 0:
            assert asset.read_bytes() == (remote / asset.name).read_bytes()
        if state in {'missing', 'bad_readback'}:
            assert any(c.startswith('upload ') and asset.name in c for c in calls)
            assert any(c.startswith('download ') and asset.name in c for c in calls)
