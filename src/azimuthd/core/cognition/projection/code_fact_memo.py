"""Commit-anchored code facts; working-tree state is a separate signal."""
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
import re
import subprocess


@dataclass(frozen=True)
class CodeFact:
    key: str
    anchor_commit: str
    paths: tuple[str, ...]
    fact: str
    path_scope: str = '.'


def git(repo, *argv):
    return subprocess.check_output(['git', '--no-optional-locks', '-C', repo, *argv],
                                   stderr=subprocess.PIPE).decode(errors='surrogateescape')


def diff_paths(repo, anchor, head, scope):
    return set(filter(None, git(repo, '--literal-pathspecs', 'diff', '--no-renames',
                               '--name-only', '-z', anchor, head, '--', scope).split('\0')))


def _path_valid(path):
    parsed = PurePosixPath(path)
    return bool(path) and not parsed.is_absolute() and '..' not in parsed.parts and '\0' not in path


def assess(repo, facts):
    repo = git(str(Path(repo)), 'rev-parse', '--show-toplevel').strip()
    head = git(repo, 'rev-parse', '--verify', 'HEAD^{commit}').strip()
    dirty = {line[3:] for line in git(repo, 'status', '--porcelain=v1', '-z', '--no-renames',
                  '--untracked-files=all', '--ignore-submodules=none').split('\0') if line}
    groups, result = defaultdict(list), {}
    for card in facts:
        if card.key in result:
            raise ValueError('duplicate memo key')
        result[card.key] = {'status': 'unknown', 'changed': [], 'worktree_changed': []}
        if (not card.paths or not _path_valid(card.path_scope)
                or not re.fullmatch(r'(?:[0-9a-f]{40}|[0-9a-f]{64})', card.anchor_commit)
                or any(not _path_valid(path) or not PurePosixPath(path).is_relative_to(card.path_scope)
                       for path in card.paths)):
            continue
        groups[card.anchor_commit, card.path_scope].append(card)
    for (anchor, scope), cards in groups.items():
        try:
            tracked = set(git(repo, '--literal-pathspecs', 'ls-tree', '-r', '-z', '--name-only',
                              anchor + '^{commit}', '--', scope).split('\0'))
            changed = diff_paths(repo, anchor, head, scope) if anchor != head else set()
        except subprocess.CalledProcessError:
            continue
        by_path = defaultdict(set)
        for card in cards:
            if not set(card.paths) <= tracked:
                continue
            result[card.key]['status'] = 'fresh'
            for path in card.paths:
                by_path[path].add(card.key)
        for paths, field in ((changed, 'changed'), (dirty, 'worktree_changed')):
            for path in sorted(paths & by_path.keys()):
                for key in by_path[path]:
                    result[key][field].append(path)
                    result[key]['status'] = 'stale'
    if git(repo, 'rev-parse', '--verify', 'HEAD^{commit}').strip() != head:
        raise ValueError('repository HEAD changed while reading memos')
    return result
