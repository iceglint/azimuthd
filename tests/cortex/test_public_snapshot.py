import importlib
import json
from pathlib import Path
import tarfile
from types import SimpleNamespace

import pytest


@pytest.fixture
def exporter(monkeypatch):
    scripts = Path(__file__).resolve().parents[2] / 'scripts'
    monkeypatch.syspath_prepend(str(scripts))
    return importlib.import_module('export_public_snapshot')


@pytest.fixture
def sample(tmp_path, exporter, monkeypatch):
    source = tmp_path / 'internal'
    source.mkdir()
    contents = {
        'pyproject.toml': '[project]\nversion = "0.1.0"\n',
        # The fixture is a public source tree, including the real one-way
        # compatibility form checked by the release auditor.
        **{name: (Path(__file__).resolve().parents[2] / name).read_text()
           for name in ('src/cortex/cli.py', 'src/azimuthd/_legacy.py')},
        'src/azimuthd/core/_compat_selectors.json': json.dumps({'cortex.cli': 'azimuthd.core.cli'}),
        '.github/workflows/ci.yml': (
            'on: push\njobs:\n  smoke:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n'
        ),
    }
    files = exporter.REQUIRED | contents.keys() | {'README.zh.md', 'bin/internal-tool', 'AGENTS.md'}
    members = sorted(files - {'bin/internal-tool', 'AGENTS.md'})
    declaration = '\n[tool.hatch.build.targets.sdist]\nonly-include = ' + json.dumps(members) + '\n'
    contents['pyproject.toml'] += declaration
    for name in files:
        file = source / name
        file.parent.mkdir(exist_ok=True, parents=True)
        file.write_text(contents.get(name, 'pass\n'))
    exporter.git(source, 'init', '--template=')
    exporter.git(source, 'add', '.')
    exporter.git(source, '-c', 'user.name=Developer', '-c', 'user.email=dev@example.org',
                 '-c', 'commit.gpgSign=false', 'commit', '-m', 'Internal development')
    monkeypatch.setattr(exporter, 'ROOT', source)
    return source


def options(output, **overrides):
    return SimpleNamespace(**{
        'output': output, 'tarball': None, 'verify': False, 'init_orphan_git': False,
        'parent_repo': None, 'commit_message': None,
        'author_name': 'Release Maintainer', 'author_email': 'maintainer@example.org',
        **overrides,
    })


def test_export_contains_only_public_files_and_no_prior_history(tmp_path, exporter, sample, monkeypatch):
    out, archive = tmp_path / 'public', tmp_path / 'source.tar.gz'
    monkeypatch.setenv('GIT_AUTHOR_EMAIL', 'host@example.org')
    monkeypatch.setenv('GIT_DIR', str(sample / '.git'))
    monkeypatch.setenv('GIT_INDEX_FILE', str(sample / '.git/index'))
    result = exporter.command(options(out, tarball=archive, verify=True, init_orphan_git=True))
    assert result['ok'], result['findings']
    assert exporter.git(out, 'show', '-s', '--format=%an <%ae> / %cn <%ce>') == (
        b'Release Maintainer <maintainer@example.org> / Release Maintainer <maintainer@example.org>\n'
    )
    assert result['ok'] and result['scanned_files'] == len(exporter.REQUIRED) + 2
    assert not (out / 'bin').exists() and not (out / 'AGENTS.md').exists()
    assert exporter.git(out, 'rev-list', '--count', '--all') == b'1\n'
    assert exporter.git(out, 'remote') == b''
    assert not (out / '.git/objects/info/alternates').exists()
    with tarfile.open(archive) as tree:
        members = tree.getmembers()
        names = [m.name for m in members]
        assert all('.git' not in Path(name).parts for name in names)
        assert 'azimuthd-0.1.0/.github/workflows/ci.yml' in names
        for member in members:
            assert (member.uid, member.gid, member.uname, member.gname) == (0, 0, 'root', 'root')
    # Ensure gzip FNAME header does not embed host paths.
    assert b'/home/' not in archive.read_bytes()
    assert not exporter.verify(out)[0]


def commit(exporter, repo):
    exporter.git(repo, 'add', '-A')
    exporter.git(repo, '-c', 'user.name=Developer', '-c', 'user.email=dev@example.org',
                 '-c', 'commit.gpgSign=false', 'commit', '-m', 'Fixture revision')


@pytest.mark.parametrize('file', ['README.zh.md', '.github/workflows/ci.yml', 'src/azimuthd/core/cli.py'])
def test_any_leak_blocks_all_export_outputs(tmp_path, exporter, sample, file):
    (sample / file).write_text('# /home/' 'operator/example\n')
    commit(exporter, sample)
    out, archive = tmp_path / 'public', tmp_path / 'source.tar.gz'
    report = exporter.command(options(out, tarball=archive))
    assert report['findings'] == [{'kind': 'privacy', 'file': file, 'line': 1}]
    assert not report['ok'] and not out.exists() and not archive.exists()


def test_incremental_commit_uses_only_public_main(tmp_path, exporter, sample, monkeypatch):
    prior, updated, archive = tmp_path / 'prior', tmp_path / 'updated', tmp_path / 'next.tar.gz'
    assert exporter.command(options(prior, init_orphan_git=True))['ok']
    parent = exporter.git(prior, 'rev-parse', 'main').strip()
    exporter.git(prior, 'branch', 'not-for-export')
    exporter.git(prior, '-c', 'tag.gpgSign=false', 'tag', 'old-release')
    dev_head = exporter.git(sample, 'rev-parse', 'HEAD').strip()
    exporter.git(sample, 'rm', 'README.zh.md')
    (sample / 'README.md').write_text('Upgraded release\n')
    project = sample / 'pyproject.toml'
    project.write_text(project.read_text().replace('0.1.0', '0.2.0').replace(', "README.zh.md"', ''))
    commit(exporter, sample)
    monkeypatch.setenv('CORTEX_RELEASE_AUTHOR_NAME', 'Milestone Maintainer')
    monkeypatch.setenv('CORTEX_RELEASE_AUTHOR_EMAIL', 'milestone@example.org')
    assert exporter.command(options(updated, parent_repo=prior, commit_message='Release 0.2.0',
                                    author_name=None, author_email=None, tarball=archive))['ok']
    assert exporter.git(updated, 'rev-list', '--count', '--all') == b'2\n'
    assert exporter.git(updated, 'rev-parse', 'HEAD^').strip() == parent
    assert exporter.git(updated, 'show', '-s', '--format=%s / %ae') == b'Release 0.2.0 / milestone@example.org\n'
    assert exporter.git(updated, 'for-each-ref', '--format=%(refname)') == b'refs/heads/main\n'
    assert exporter.git(updated, 'remote') == b''
    assert not (updated / 'README.zh.md').exists()
    assert (updated / 'README.md').read_text() == 'Upgraded release\n'
    assert not (updated / '.git/objects/info/alternates').exists()
    with pytest.raises(exporter.subprocess.CalledProcessError):
        exporter.git(updated, 'cat-file', '-e', dev_head.decode())
    with tarfile.open(archive) as tree:
        assert 'azimuthd-0.2.0/README.md' in tree.getnames()
    assert exporter.command(options(updated, verify=True, parent_repo=prior))['ok']


def test_rejects_placeholder_without_writing_outputs(tmp_path, exporter, sample):
    out = tmp_path / 'public'
    with pytest.raises(ValueError, match='non-placeholder'):
        exporter.command(options(out, init_orphan_git=True, author_email='fake@example.' 'invalid'))
    assert not out.exists()


def test_rejects_development_ancestry(tmp_path, exporter, sample):
    exporter.git(sample, 'branch', '-M', 'main')
    out = tmp_path / 'public'
    with pytest.raises(ValueError, match='independent'):
        exporter.command(options(out, parent_repo=sample, commit_message='Release'))
    assert not out.exists()


def test_default_uses_commit_even_when_index_and_worktree_differ(tmp_path, exporter, sample):
    origin = (sample / 'README.md').read_bytes()
    (sample / 'README.md').write_text('Staged draft')
    exporter.git(sample, 'add', 'README.md')
    (sample / 'README.md').write_text('Working draft')
    out = tmp_path / 'committed'
    assert exporter.command(options(out))['ok']
    assert (out / 'README.md').read_bytes() == origin
    dirty = tmp_path / 'inspection'
    assert exporter.command(options(dirty, allow_dirty=True))['ok']
    assert (dirty / 'README.md').read_text() == 'Working draft'
