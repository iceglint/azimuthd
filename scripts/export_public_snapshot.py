#!/usr/bin/env python3
"""Export the tracked public allowlist, with no development Git ancestry."""
import argparse
import gzip
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import tomllib

from release_audit import (
    ROOT,
    audit,
    declared_members,
    members_for,
    uses_public_manifest,
    privacy_findings,
)

REQUIRED = {'pyproject.toml', 'LICENSE', 'README.md', 'llms.txt',
            'src/azimuthd/core/host/lifecycle/cli.py', 'src/azimuthd/_legacy.py',
            'src/azimuthd/core/edge/ports/_compat_selectors.json',
            'packages/dsh-plugin-azimuthd/package.json', 'scripts/release_audit.py'}


def git(root, *args, **identity):
    # Explicit repositories must win even when invoked under a Git hook.
    env = os.environ.copy()
    for key in (
        'GIT_DIR', 'GIT_WORK_TREE', 'GIT_COMMON_DIR', 'GIT_INDEX_FILE',
        'GIT_OBJECT_DIRECTORY', 'GIT_ALTERNATE_OBJECT_DIRECTORIES', 'GIT_NAMESPACE',
        'GIT_SHALLOW_FILE', 'GIT_QUARANTINE_PATH',
    ):
        env.pop(key, None)
    env.update(identity)
    return subprocess.run(
        ['git', '--no-replace-objects', '-C', str(root), '-c', 'core.hooksPath=/dev/null', *args],
        check=True, capture_output=True, env=env,
    ).stdout


def export(root, dest, *, ref='HEAD', allow_dirty=False):
    commit = git(root, 'rev-parse', '--verify', '--end-of-options', ref + '^{commit}').strip().decode()
    if allow_dirty:
        permitted = members_for(root)
    else:
        project = tomllib.loads(git(root, 'show', f'{commit}:pyproject.toml').decode())
        manifest = (git(root, 'show', f'{commit}:scripts/public-members.txt').decode()
                    if uses_public_manifest(project) else None)
        permitted = declared_members(project, 'sdist', manifest_text=manifest)
    if allow_dirty:
        if commit != git(root, 'rev-parse', 'HEAD').strip().decode():
            raise ValueError('--allow-dirty can only be used with the checked out commit')
        entries = ((name, None, None) for name in git(root, 'ls-files', '-z').decode().split('\0') if name)
    else:
        def tree():
            for entry in git(root, 'ls-tree', '-r', '-z', commit).decode().split('\0'):
                if entry:
                    info, name = entry.split('\t', 1)
                    mode, kind, oid = info.split()
                    if name in permitted and (kind != 'blob' or mode not in {'100644', '100755'}):
                        raise ValueError(f'public sources must be regular files: {name}')
                    yield name, mode, oid
        entries = tree()
    for name, mode, oid in entries:
        path = Path(name)
        if name not in permitted:
            continue
        target = dest / path
        target.parent.mkdir(parents=True, exist_ok=True)
        if oid is not None:
            target.write_bytes(git(root, 'cat-file', 'blob', oid))
            target.chmod(0o755 if mode == '100755' else 0o644)
        else:
            file = root / path
            if any(p.is_symlink() for p in (file, *file.parents) if p.is_relative_to(root) and p != root):
                raise ValueError(f'public sources must not use symlinks: {path}')
            if not stat.S_ISREG(file.stat().st_mode):
                raise ValueError(f'public sources must be regular files: {path}')
            shutil.copy2(file, target)
    return commit


def verify(root, *, parent=None):
    findings, files = [], set()
    permitted = members_for(root)
    for file in sorted(root.rglob('*')):
        rel = file.relative_to(root)
        if file.is_symlink():
            findings.append(dict(kind='non_regular', file=rel.as_posix()))
            continue
        if rel.parts[0] == '.git':
            continue  # Git's generated administration, not a source artifact.
        if file.is_dir():
            continue
        if not stat.S_ISREG(file.stat().st_mode):
            findings.append(dict(kind='non_regular', file=rel.as_posix()))
            continue
        files.add(rel.as_posix())
        if rel.as_posix() not in permitted:
            findings.append(dict(kind='not_allowlisted', file=rel.as_posix()))
        findings.extend(privacy_findings(rel, file.read_bytes()))
    findings.extend(dict(kind='missing', file=p) for p in sorted((REQUIRED | permitted) - files))
    if (root / '.git').exists():
        head, *parents = git(root, 'rev-list', '--parents', '-n', '1', 'HEAD').split()
        expected = [] if parent is None else [parent]
        refs = git(root, 'for-each-ref', '--format=%(objectname)').split()
        dirty = git(root, 'status', '--porcelain=v1', '--untracked-files=all')
        if parents != expected or any(ref != head for ref in refs) or dirty:
            findings.append(dict(kind='git_lineage_or_worktree_mismatch', file='.git'))
    elif parent is not None:
        findings.append(dict(kind='git_parent_missing', file='.git'))
    # The separate release audit supplies the import/DAG check; its privacy
    # pass is a subset of what has just been scanned here.
    if not findings:
        findings.extend(audit(root))
    return findings, len(files)


def author_identity(args):
    name = (args.author_name or os.getenv('AZIMUTH_RELEASE_AUTHOR_NAME', os.getenv('CORTEX_RELEASE_AUTHOR_NAME', 'iceglint'))).strip()
    email = (args.author_email or os.getenv('AZIMUTH_RELEASE_AUTHOR_EMAIL', os.getenv('CORTEX_RELEASE_AUTHOR_EMAIL', '24519404+iceglint@users.noreply.github.com'))).strip()
    local, sep, domain = email.rpartition('@')
    if (not name or any(c in name for c in '<>\r\n') or not sep or not local or not domain
            or domain.casefold().rstrip('.').endswith('.invalid')
            or '@' in local or any(c.isspace() or c in '<>' for c in email)):
        raise ValueError('A valid release author name and non-placeholder email are required')
    return name, email


def public_parent(source, parent_repo):
    """Accept only the explicitly selected public main, not development ancestry."""
    if git(parent_repo, 'rev-parse', '--is-shallow-repository').strip() != b'false':
        raise ValueError('The public parent repository must not be shallow')
    parent = git(parent_repo, 'rev-parse', '--verify', 'refs/heads/main^{commit}').strip()
    source_roots = set(git(source, 'rev-list', '--max-parents=0', 'HEAD').split())
    parent_roots = set(git(parent_repo, 'rev-list', '--max-parents=0', parent.decode()).split())
    if not parent_roots or source_roots & parent_roots:
        raise ValueError('The public parent must have history independent from the source checkout')
    return parent


def commit_snapshot(root, identity, message, *, parent_repo=None, parent=None):
    git(root, 'init', '--template=', '--initial-branch=main')
    if parent is not None:
        # Import only public main into this new object store. Use a mixed reset:
        # the next commit must reflect the staged export, not the parent's files.
        git(root, 'fetch', '--no-tags', '--no-recurse-submodules', str(parent_repo), 'refs/heads/main')
        if git(root, 'rev-parse', 'FETCH_HEAD').strip() != parent:
            raise ValueError('Public main moved during export; retry against the intended parent')
        git(root, 'reset', '--mixed', parent.decode())
    git(root, 'add', '-f', '--all')
    name, email = identity
    git(root, '-c', 'commit.gpgSign=false', 'commit', '-m', message,
        GIT_AUTHOR_NAME=name, GIT_AUTHOR_EMAIL=email,
        GIT_COMMITTER_NAME=name, GIT_COMMITTER_EMAIL=email)



def _sanitize_tarinfo(info):
    info.mtime = 0
    info.uid = 0
    info.gid = 0
    info.uname = 'root'
    info.gname = 'root'
    if info.isdir():
        info.mode = 0o755
    elif info.isreg():
        info.mode = 0o755 if (info.mode & 0o111) else 0o644
    return info


def write_tarball(root, dest):
    with (root / 'pyproject.toml').open('rb') as file:
        version = tomllib.load(file)['project']['version']
    with tempfile.NamedTemporaryFile(dir=dest.parent, suffix='.tar.gz') as temp:
        with gzip.GzipFile(filename='', mode='wb', fileobj=temp, mtime=0) as gz:
            with tarfile.open(fileobj=gz, mode='w') as archive:
                for path in sorted(root.iterdir()):
                    if path.name != '.git':
                        archive.add(
                            path,
                            arcname=f'azimuthd-{version}/{path.name}',
                            filter=_sanitize_tarinfo,
                        )
        temp.flush()
        # Exclusive creation: never replace a previously exported artifact.
        with dest.open('xb') as output:
            try:
                with open(temp.name, 'rb') as source:
                    shutil.copyfileobj(source, output)
            except BaseException:
                dest.unlink()
                raise


def command(args):
    output = args.output.resolve()
    tarball = args.tarball.resolve() if args.tarball else None
    if output == ROOT or output.is_relative_to(ROOT):
        raise ValueError('use a sibling or external export directory, not a path inside the development tree')
    if tarball and (tarball.is_relative_to(output) or tarball.is_relative_to(ROOT) or tarball.exists()):
        raise ValueError('tarball must be a new file outside the development and export trees')
    parent_repo = args.parent_repo.resolve() if args.parent_repo else None
    parent = public_parent(ROOT, parent_repo) if parent_repo else None
    commit = None
    if output.exists():
        if not args.verify or not output.is_dir() or args.init_orphan_git or tarball or args.commit_message:
            raise ValueError('use a new output path, or use --verify on an existing snapshot')
        issues, count = verify(output, parent=parent)
    else:
        make_commit = args.init_orphan_git or parent is not None
        if args.commit_message and not make_commit:
            raise ValueError('--commit-message requires a Git export mode')
        if parent is not None and not (args.commit_message or '').strip():
            raise ValueError('Incremental export requires --commit-message')
        identity = author_identity(args) if make_commit else None
        message = args.commit_message or 'Initial public release'
        if make_commit and privacy_findings(Path('commit'), '\n'.join((*identity, message)).encode()):
            raise ValueError('Release identity or commit message contains private vocabulary')
        with tempfile.TemporaryDirectory(dir=output.parent, prefix='.cortex-export-') as staging:
            root = Path(staging) / 'snapshot'
            root.mkdir()
            dirty = getattr(args, 'allow_dirty', False)
            if dirty and (make_commit or tarball):
                raise ValueError('--allow-dirty is for source inspection, not release artifacts')
            commit = export(ROOT, root, ref=getattr(args, 'ref', 'HEAD'), allow_dirty=dirty)
            issues, count = verify(root)
            if not issues and make_commit:
                commit_snapshot(root, identity, message,
                                parent_repo=parent_repo, parent=parent)
                issues, count = verify(root, parent=parent)
            if not issues:
                if tarball:
                    write_tarball(root, tarball)
                root.rename(output)
    return dict(ok=not issues, output=str(output), tarball=str(tarball) if tarball and not issues else None,
                scanned_files=count, findings=issues, source_commit=commit)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--tarball', type=Path)
    parser.add_argument('--ref', default='HEAD', help='Git commit/ref to export (default HEAD)')
    parser.add_argument('--allow-dirty', action='store_true', help='Read tracked worktree files for local inspection only')
    history = parser.add_mutually_exclusive_group()
    history.add_argument('--init-orphan-git', action='store_true')
    history.add_argument('--parent-repo', type=Path, help='local repository containing already published main')
    parser.add_argument('--commit-message', help='required for an incremental milestone')
    parser.add_argument('--author-name', help='release identity; default: AZIMUTH_RELEASE_AUTHOR_NAME or iceglint')
    parser.add_argument('--author-email', help='release identity; default: AZIMUTH_RELEASE_AUTHOR_EMAIL or iceglint noreply')
    parser.add_argument('--verify', action='store_true', help='also accept an existing snapshot for read-only verification')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args()
    try:
        result = command(args)
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        result = dict(ok=False, error=exc.stderr.decode(errors='replace').strip() if isinstance(exc, subprocess.CalledProcessError) else str(exc))
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        for finding in result.get('findings', []):
            print(f"{finding['kind']}: {finding['file']}:{finding.get('line', 0)}")
        print(result.get('error') or f"{result['scanned_files']} files scanned; {'verified' if result['ok'] else 'export refused'}")
    return int(not result['ok'])


if __name__ == '__main__':
    sys.exit(main())
