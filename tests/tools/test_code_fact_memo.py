import subprocess

from azimuthd.core.cognition.projection import code_fact_memo
from azimuthd.core.cognition.projection.code_fact_memo import CodeFact, assess


def test_shared_diff_and_dirty_worktree(tmp_path, monkeypatch):
    def git(*args):
        return subprocess.check_output(['git', '-C', tmp_path, *args], stderr=subprocess.PIPE).decode().strip()

    git('init')
    git('config', 'user.name', 'Test')
    git('config', 'user.email', 'test@example.invalid')
    for path in ('rename', 'delete', 'dirty', 'clean'):
        (tmp_path / path).write_text('x')
    anchors = []
    for i in range(5):
        (tmp_path / 'stamp').write_text(str(i))
        git('add', '.')
        git('commit', '-m', str(i))
        anchors.append(git('rev-parse', 'HEAD'))
    git('mv', 'rename', 'renamed')
    git('rm', 'delete')
    git('commit', '-m', 'change')
    (tmp_path / 'dirty').write_text('different')
    original = code_fact_memo.diff_paths
    calls = []
    def counted(*args):
        calls.append(args)
        return original(*args)
    monkeypatch.setattr(code_fact_memo, 'diff_paths', counted)
    facts = []
    for i in range(100):
        facts.append(CodeFact(str(i), anchors[i // 20], (('rename', 'delete', 'clean', 'dirty')[i % 4],), 'fact'))
    facts.extend((CodeFact('missing', 'a' * 40, ('clean',), 'fact'),
                  CodeFact('head_dirty', git('rev-parse', 'HEAD'), ('dirty',), 'fact'),
                  CodeFact('bad_dependency', anchors[0], ('missing',), 'fact')))
    results = assess(tmp_path, facts)
    assert len(calls) == 5
    for i in range(100):
        assert results[str(i)]['status'] == ('fresh' if i % 4 == 2 else 'stale')
    assert results['0']['changed'] == ['rename']
    assert results['1']['changed'] == ['delete']
    assert results['head_dirty']['worktree_changed'] == ['dirty']
    assert results['missing']['status'] == results['bad_dependency']['status'] == 'unknown'
