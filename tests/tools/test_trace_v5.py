"""Regression coverage for v5's on-disk and user-facing trace contracts."""
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from azimuthd.tools.history import opencode_source, trace_search, trace_view
from azimuthd.tools.inspection import cli_projector, text_tokens
from azimuthd.tools.process import local_config


@pytest.fixture
def trace_env(tmp_path):
    home = tmp_path / 'home'
    home.mkdir()
    repo = tmp_path / 'repo'
    (repo / '.git').mkdir(parents=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(('CORTEX_', 'CODEX_', 'AGY_', 'DSH_', 'XDG_', 'CLAUDE_', 'TRACE_'))}
    env.update(HOME=str(home), CODEX_HOME=str(home / '.codex'), CORTEX_DATA_DIR=str(tmp_path / 'state'),
               PYTHONPATH=str(Path(__file__).resolve().parents[2] / 'src'))
    db = tmp_path / 'trace.sqlite3'

    def run(tool, *args, status=0, extra=None, cold=False):
        argv = ['--db', str(db), *map(str, args)]
        merged_env = {**env, **(extra or {})}
        if cold:
            result = subprocess.run([sys.executable, '-c',
                                     f'from azimuthd.tools.history.{tool} import main; import sys; '
                                     'sys.exit(main(sys.argv[1:],_legacy_reader=True))',
                                     *argv],
                                    cwd=repo, env=merged_env, capture_output=True, text=True, timeout=30)
            assert result.returncode == status, (result.stdout, result.stderr)
            return result.stdout
        mod = trace_search if tool == 'trace_search' else trace_view
        old_env = os.environ.copy()
        old_cwd = Path.cwd()
        old_core = trace_search.CORE
        out_buf, err_buf = io.StringIO(), io.StringIO()
        try:
            os.environ.clear()
            os.environ.update(merged_env)
            os.chdir(repo)
            trace_search.CORE = local_config.core_db()
            cli_projector.known_owner_ids.cache_clear()
            with redirect_stdout(out_buf), redirect_stderr(err_buf):
                try:
                    code = mod.main(argv, _legacy_reader=True)
                    rc = 0 if code is None else int(code)
                except SystemExit as exc:
                    rc = exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 1)
        finally:
            os.chdir(old_cwd)
            os.environ.clear()
            os.environ.update(old_env)
            trace_search.CORE = old_core
            cli_projector.known_owner_ids.cache_clear()
        assert rc == status, (out_buf.getvalue(), err_buf.getvalue())
        return out_buf.getvalue()

    return home, repo, db, run


def codex_log(home, repo, cid, texts):
    path = home / f'.codex/sessions/2026/01/rollout-{cid}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [dict(type='session_meta', payload=dict(id=cid, cwd=str(repo)))]
    for i, (role, text) in enumerate(texts):
        rows.append(dict(type='response_item', timestamp=f'2026-01-01T00:00:{i:02}Z',
                         payload=dict(type='message', role=role, content=[dict(type='input_text', text=text)])))
    path.write_text(''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in rows))
    return path


def opencode_db(path, repo):
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as conn:
        conn.executescript('''
          CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,title TEXT,time_updated INTEGER);
          CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT,type TEXT,seq INTEGER,time_created INTEGER,time_updated INTEGER,data TEXT);
          CREATE TABLE session_part(message_id TEXT,session_id TEXT,ordinal INTEGER,type TEXT,call_id TEXT,time_created INTEGER,time_updated INTEGER,data TEXT);
        ''')
        conn.execute('INSERT INTO session_v2 VALUES(?,?,?,?)', ('ses_fixture',str(repo),'Native title',3000))
        conn.execute('INSERT INTO session_message VALUES(?,?,?,?,?,?,?)', ('msg_user','ses_fixture','user',1,1000,1000,json.dumps({'text':'记忆检索已实现'})))
        conn.execute('INSERT INTO session_message VALUES(?,?,?,?,?,?,?)', ('msg_answer','ses_fixture','assistant',2,1150,1150,'{}'))
        conn.execute('INSERT INTO session_part VALUES(?,?,?,?,?,?,?,?)', ('msg_answer','ses_fixture',0,'text',None,1150,1150,json.dumps({'text':'SQLite 索引完成'})))


def test_cjk_ngrams_and_opencode_replay_brief(trace_env):
    home, repo, db, run = trace_env
    source = home / '.local/share/opencode/opencode.db'
    opencode_db(source, repo)
    before = source.stat().st_mtime_ns
    run('trace_search', 'sync', '--all', cold=True)
    assert source.stat().st_mtime_ns == before
    result = json.loads(run('trace_search', 'threads', '记忆检索', '--json'))
    assert result['total'] == 1
    assert result['threads'][0]['conversation_id'] == 'ses_fixture'
    assert json.loads(run('trace_search','query','记忆','--all','--source-scan','--json'))['total'] == 1
    assert '记忆检索已实现' in run('trace_view', 'ses_fixture', '--turns')
    assert 'SQLite 索引完成' in run('trace_view', 'ses_fixture', '--turn', '1', '--preset', 'io')
    assert 'SQLite 索引完成' in run('trace_view', 'ses_fixture', '--brief')
    with sqlite3.connect(db) as conn:
        meta = conn.execute('SELECT origin,trust_scope,source_kind,source_locator,turn_count FROM indexed_files WHERE engine=?',('opencode',)).fetchone()
        assert meta == ('local_external','owner_private','sqlite','opencode:ses_fixture',1)
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='thread_briefs'").fetchone()
        conn.execute("CREATE TABLE thread_briefs(thread_key TEXT, brief_text TEXT)")
        conn.execute("INSERT INTO thread_briefs VALUES('opencode:ses_fixture','LEGACY_INFERRED_TEXT')")
        conn.execute("CREATE TABLE thread_briefs_fts(unusable TEXT)")
    brief = run('trace_view','ses_fixture','--brief')
    assert 'LEGACY_INFERRED_TEXT' not in brief
    assert '问: 记忆检索已实现' in brief
    assert json.loads(run('trace_search', 'threads', 'LEGACY_INFERRED_TEXT', '--json'))['total'] == 0
    title_match = json.loads(run('trace_search', 'threads', 'Native title', '--json'))
    assert title_match['total'] == 1 and title_match['threads'][0]['title_hit']
    assert '"记忆检索"' not in text_tokens.query_groups('记忆检索')[0]
    with opencode_source.connect(source) as conn:
        assert conn.execute('PRAGMA query_only').fetchone()[0] == 1
        with pytest.raises(sqlite3.OperationalError):
            conn.execute('DELETE FROM session_v2')
    with sqlite3.connect(source) as conn:
        conn.execute('UPDATE session_v2 SET time_updated=5000')
        conn.execute('INSERT INTO session_message VALUES(?,?,?,?,?,?,?)',
                     ('msg_new','ses_fixture','user',3,4000,4000,json.dumps({'text':'增量输入'})))
    assert opencode_source.can_append(str(source)+'#opencode:ses_fixture',2,3000)
    run('trace_search','sync','--all')
    with sqlite3.connect(db) as conn:
        assert conn.execute('SELECT turn_count FROM indexed_files WHERE engine=\'opencode\'').fetchone()[0] == 2
    conn.close()
    assert 'T2' in run('trace_view','ses_fixture','--brief')
    run('trace_search', 'sync', '--all', '--rebuild')
    with sqlite3.connect(db) as conn:
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='thread_briefs'").fetchone()
    assert json.loads(run('trace_search', 'threads', '记忆检索', '--json'))['total'] == 1


def test_opencode_source_scan_tool_output_and_deleted_prefix(trace_env):
    home, repo, db, run = trace_env
    source = home / '.local/share/opencode/opencode.db'
    opencode_db(source, repo)
    with sqlite3.connect(source) as conn:
        conn.execute('INSERT INTO session_part VALUES(?,?,?,?,?,?,?,?)',
                     ('msg_answer','ses_fixture',1,'tool','call',1150,1150,
                      json.dumps({'tool':'shell','callID':'call','state':{'status':'completed',
                                 'input':{},'output':'needle-in-complete-tool-output'}})))
    run('trace_search','sync','--all')
    result = json.loads(run('trace_search','query','needle-in-complete-tool-output',
                            '--all','--source-scan','--json'))
    assert result['total'] == 1
    with sqlite3.connect(source) as conn:
        conn.execute("DELETE FROM session_message WHERE id='msg_user'")
        conn.executemany('INSERT INTO session_message VALUES(?,?,?,?,?,?,?)', [
            ('new1','ses_fixture','user',3,4000,4000,json.dumps({'text':'新问题'})),
            ('new2','ses_fixture','user',4,5000,5000,json.dumps({'text':'再问'})),
        ])
        conn.execute('UPDATE session_v2 SET time_updated=5000')
    run('trace_search','sync','--all')
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM trace_entries WHERE locator LIKE 'msg_user:%'").fetchone()[0] == 0


def test_cross_turn_rank_file_index_migration_and_public_scope(trace_env):
    home, repo, db, run = trace_env
    cid = '00000000-0000-4000-8000-000000000001'
    path = codex_log(home, repo, cid, [('user','SQLite 需求'),('assistant','索引完成'),('user','检索 实现'),('assistant','交付完成')])
    with path.open('a') as stream:
        stream.write(json.dumps(dict(type='response_item', timestamp='2026-01-01T00:01:00Z',
            payload=dict(type='function_call',name='apply_patch',call_id='p',input='*** Begin Patch\n*** Update File: app.py\n@@\n-old\n+new\n*** End Patch'))) + '\n')
    run('trace_search', 'sync', '--all')
    result = json.loads(run('trace_search', 'threads', 'SQLite 检索', '--json'))
    assert result['match_mode'] == 'same_thread'
    assert result['threads'][0]['conversation_id'] == cid
    result = json.loads(run('trace_search', 'threads', 'QLit', '--json'))
    assert result['threads'][0]['conversation_id'] == cid
    result = json.loads(run('trace_search', 'threads', 'QLit absentterm', '--json'))
    assert result['match_mode'] == 'any_term'
    assert result['threads'][0]['conversation_id'] == cid
    result = json.loads(run('trace_search', 'by-file', 'app.py', '--repo', repo, '--json'))
    assert result['total'] == 1
    assert result['threads'][0]['files'][0]['op'] == 'edit'
    with sqlite3.connect(db) as conn:
        before = conn.execute('SELECT entry_id FROM trace_entries ORDER BY entry_id').fetchall()
        conn.execute("UPDATE trace_entries SET is_owner=1,actor='verified-owner' WHERE entry_id=?",before[0])
        conn.execute("UPDATE settings SET value='4' WHERE key='version'")
        conn.execute('UPDATE indexed_files SET input_revision=1')
    run('trace_search', 'sync', '--all')
    with sqlite3.connect(db) as conn:
        assert conn.execute('SELECT entry_id FROM trace_entries ORDER BY entry_id').fetchall() == before
        assert conn.execute("SELECT value FROM settings WHERE key='version'").fetchone()[0] == '5'
        assert conn.execute('SELECT is_owner,actor FROM trace_entries WHERE entry_id=?',before[0]).fetchone() == (1,'verified-owner')
    assert json.loads(run('trace_search','threads','SQLite','--json'))['total'] == 1
    public = {'AZIMUTH_HOST_OPS':'0'}
    assert json.loads(run('trace_search','threads','SQLite','--json',extra=public))['total'] == 0
    assert json.loads(run('trace_search','query','SQLite','--all','--source-scan','--json',extra=public))['total'] == 0
    run('trace_view',cid,'--turns',status=1,extra=public)
    run('trace_view','--path',path,'--turns',status=1,extra=public)


def test_classification_restricted_flags():
    from azimuthd.tools.history.trace_schema import classify
    assert classify({}, 'im')['trust_scope'] == 'unknown'
    for flag in ('public','semi_public','bridge','bridged','ephemeral','offline_classifier'):
        meta = {'platform':'qq', 'session_id':'x', flag:True}
        if flag == 'public':
            meta['is_public'] = True
        assert classify(meta)['trust_scope'] == 'restricted'


def test_file_reference_skips_unknown_home_and_invalid_path(tmp_path):
    from azimuthd.tools.inspection.index_builder import file_references
    event = {'operation':'read', 'targets':{'path':'~azimuthd-user-that-does-not-exist/file'}}
    assert list(file_references(event, str(tmp_path), str(tmp_path))) == []
    event['targets']['path'] = 'bad\x00path'
    assert list(file_references(event, str(tmp_path), str(tmp_path))) == []


def test_file_references_end_at_shell_command_boundaries(tmp_path):
    from azimuthd.tools.inspection.index_builder import file_references
    event = {'command': 'cat "a b.py"; git status; sed -n "1,20p" c.py && code-view outline d.py'}
    assert list(file_references(event, str(tmp_path), tmp_path)) == [
        ('a b.py', 'read'), ('c.py', 'read'), ('d.py', 'read')]


def test_migration_preserves_temporarily_missing_source(trace_env):
    home, repo, db, run = trace_env
    cid = '00000000-0000-4000-8000-000000000002'
    path = codex_log(home,repo,cid,[('user','保留旧记录')])
    run('trace_search','sync','--all')
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE settings SET value='4' WHERE key='version'")
        conn.execute('UPDATE indexed_files SET input_revision=1')
        conn.execute('DELETE FROM trace_tokens_fts')
    path.unlink()
    run('trace_search','sync','--all')
    with sqlite3.connect(db) as conn:
        assert conn.execute('SELECT count(*) FROM indexed_files').fetchone()[0] == 1
        assert conn.execute('SELECT count(*) FROM trace_entries').fetchone()[0] == 1
        assert conn.execute('SELECT count(*) FROM trace_tokens_fts').fetchone()[0] == 1
    assert json.loads(run('trace_search','threads','保留旧记录','--json'))['total'] == 1
    run('trace_search','sync','--all','--rebuild',status=1)
    with sqlite3.connect(db) as conn:
        assert conn.execute('SELECT count(*) FROM trace_entries').fetchone()[0] == 1


def test_repo_key_matches_shared_git_directory(trace_env):
    from azimuthd.tools.history.trace_schema import repo_info
    _,repo,_,_ = trace_env
    assert repo_info(repo) == (str(repo / '.git'),repo)
    assert repo_info(repo / 'new_file.py') == (str(repo / '.git'),repo)


def test_migration_rolls_back_when_source_disappears_after_check(trace_env, monkeypatch):
    from azimuthd.tools.inspection import index_builder
    home, repo, db, run = trace_env
    cid = '00000000-0000-4000-8000-000000000003'
    path = codex_log(home, repo, cid, [('user', '保留迁移中途离线记录')])
    run('trace_search', 'sync', '--all')
    with sqlite3.connect(db) as conn:
        before = conn.execute('SELECT entry_id FROM trace_entries').fetchall()
        conn.execute("UPDATE settings SET value='4' WHERE key='version'")
        conn.execute('DELETE FROM trace_tokens_fts')
    original = index_builder.request_for

    def disappearing(meta, *args, **kwargs):
        Path(meta['path']).unlink()
        return original(meta, *args, **kwargs)

    monkeypatch.setattr(index_builder, 'request_for', disappearing)
    monkeypatch.setattr(trace_search, 'origin_maps', lambda *args: {})
    with pytest.raises(FileNotFoundError):
        trace_search.open_index(db)
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT value FROM settings WHERE key='version'").fetchone()[0] == '4'
        assert conn.execute('SELECT entry_id FROM trace_entries').fetchall() == before
        assert conn.execute("SELECT count(*) FROM trace_fts WHERE trace_fts MATCH '迁移中途'").fetchone()[0] == 1
        assert conn.execute('SELECT count(*) FROM trace_tokens_fts').fetchone()[0] == 0


@pytest.mark.parametrize('budget', [64, 1200])
def test_brief_byte_budget_without_native_card(trace_env, budget):
    home, repo, _, run = trace_env
    cid = '00000000-0000-4000-8000-000000000004'
    codex_log(home, repo, cid, [('user', '长摘要内容' * 600), ('assistant', '已完成')])
    run('trace_search', 'sync', '--all')
    output = run('trace_view', cid, '--brief', '--max-bytes', budget)
    assert len(output.encode()) <= budget


@pytest.mark.parametrize('location', ['default', 'session_profile', 'session_harness',
                                      'session_state', 'config_profile'])
def test_managed_opencode_discovery_and_bound_replay(trace_env, location):
    home, repo, db, run = trace_env
    state = db.parent / 'state'
    state.mkdir()
    profile = state / 'opencode-profile' if location == 'default' else db.parent / 'other-profile'
    config = {}
    extra = {}
    if location == 'session_profile':
        config['opencode_profile_dir'] = str(profile)
    elif location == 'session_harness':
        config['harnesses'] = {'opencode': {'profile_dir': str(profile)}}
    elif location == 'session_state':
        config['data_dir'] = str(db.parent / 'custom-state')
        profile = Path(config['data_dir']) / 'opencode-profile'
    elif location == 'config_profile':
        config_file = db.parent / 'config.json'
        config_file.write_text(json.dumps({'harnesses': {'opencode': {'profile_dir': str(profile)}}}))
        extra['CORTEX_CONFIG'] = str(config_file)
    source = profile / 'data/opencode/opencode.db'
    opencode_db(source, repo)
    sid = 'slack:T1:C1:1.000001'
    core = state / 'core.sqlite3'
    with sqlite3.connect(core) as conn:
        conn.executescript('CREATE TABLE sessions(session_id TEXT,data TEXT);'
                           'CREATE TABLE turns(session_id TEXT,native_session_id TEXT);')
        conn.execute('INSERT INTO sessions VALUES(?,?)', (sid, json.dumps({
            'target': {'platform': 'slack', 'channel': 'C1'}, 'workspace': str(repo),
            'config': config, 'native_session_id': 'ses_fixture'})))
    stamp = source.stat().st_mtime_ns
    # Direct replay and default sync use the same managed source discovery.
    assert '记忆检索已实现' in run('trace_view', '--session', sid, '--turns', extra=extra)
    run('trace_search', 'sync', '--all', extra=extra)
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT origin,trust_scope,session_id FROM indexed_files WHERE engine='opencode'").fetchone() == (
            'core_im', 'owner_private', sid)
    assert 'SQLite 索引完成' in run('trace_view', '--session', sid, '--brief', extra=extra)
    assert source.stat().st_mtime_ns == stamp


@pytest.mark.parametrize('header', [
    '[Profile preferences unchanged (profile=test, revision=1); continue following the active preferences from earlier in this conversation.]',
    'Profile preferences — current complete snapshot.\nSQLite 检索\nEnd Profile preferences.',
    '',
])
def test_compact_runtime_blocks_preserve_actual_input(header):
    from azimuthd.tools.inspection.cli_projector import parse_input_envelope
    blocks = '\n'.join(f'[{name}]\n只读查 SQLite 表结构，跨会话检索\n[/{name}]' for name in (
        'SERVER-INFRASTRUCTURE-CONTEXT', 'SHARED-TOOLS-INDEX', 'WORKSPACE-CAPABILITIES'))
    raw = header + '\n' + blocks + '\n实际输入'
    assert parse_input_envelope(raw)[0] == '实际输入'
    compact = header + '\n[SERVER-INFRASTRUCTURE-CONTEXT unchanged; reuse earlier guidance.]\n实际输入'
    assert parse_input_envelope(compact)[0] == '实际输入'
    quoted = '请解释以下标记\n[WORKSPACE-CAPABILITIES]\nSQLite 检索\n[/WORKSPACE-CAPABILITIES]'
    assert parse_input_envelope(quoted)[0] == quoted


@pytest.mark.parametrize('snapshot_metric', ['', 'snap=8k(over) '])
@pytest.mark.parametrize('action', ['task_close', 'phase_cut', 'lead-handoff', 'lead-handoff / phase_cut'])
@pytest.mark.parametrize('provenance', ['', ' c2c_out=owner c2c_hops=32'])
def test_context_hint_is_turn_metadata(snapshot_metric, action, provenance):
    from azimuthd.tools.inspection.cli_projector import parse_input_envelope

    raw = ('[cortex-input:fixture] source=user actor=owner\nActual request\n'
           '[ctx-hint] in=120k ep_turns=3 total_turns=10 rebuilds=1 '
           f'{snapshot_metric}watches=0; phase done → {action}.{provenance}')
    assert parse_input_envelope(raw)[0] == 'Actual request'


def test_sync_refreshes_wrappers_preview_tokens_and_file_references(trace_env):
    from azimuthd.tools.inspection import cli_projector, index_builder
    home, repo, db, run = trace_env
    cid = '00000000-0000-4000-8000-000000000005'
    raw = ('[Profile preferences unchanged (profile=test, revision=1); continue earlier preferences.]\n'
           '[SERVER-INFRASTRUCTURE-CONTEXT]\nSQLite 检索\n[/SERVER-INFRASTRUCTURE-CONTEXT]\n真正问题')
    source = codex_log(home, repo, cid, [('user', raw)])
    with source.open('a') as stream:
        stream.write(json.dumps(dict(type='response_item', payload=dict(type='function_call',
            name='apply_patch', call_id='edit', input='*** Begin Patch\n*** Add File: src/cortex/example.py\n+pass\n*** End Patch'))) + '\n')
    run('trace_search', 'sync', '--all')
    with sqlite3.connect(db) as conn:
        entry_id = conn.execute("SELECT entry_id FROM trace_entries WHERE role='user'").fetchone()[0]
        file_id = conn.execute('SELECT file_id FROM indexed_files').fetchone()[0]
        conn.execute('UPDATE indexed_files SET input_revision=?,first_user_preview=?,title=?',
                     (index_builder.INPUT_REVISION - 1, raw, raw))
        conn.execute('UPDATE trace_entries SET preview=? WHERE entry_id=?', (raw, entry_id))
        conn.execute('DELETE FROM trace_tokens_fts WHERE rowid=?', (entry_id,))
        conn.execute('INSERT INTO trace_tokens_fts(rowid,user_tokens) VALUES(?,?)',
                     (entry_id, text_tokens.tokenize_for_fts(raw)))
        conn.execute('INSERT INTO session_files(file_id,relpath,op) VALUES(?,?,?)', (file_id, 'rg', 'read'))
    run('trace_search', 'sync', '--all')
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT entry_id,preview FROM trace_entries WHERE role='user'").fetchone() == (entry_id, '真正问题')
        assert conn.execute('SELECT first_user_preview,title FROM indexed_files').fetchone() == ('真正问题', '真正问题')
        assert conn.execute("SELECT count(*) FROM session_files WHERE relpath='rg'").fetchone()[0] == 0
    result = json.loads(run('trace_search', 'threads', 'SQLite 检索', '--json'))
    assert result['total'] == 0
    assert json.loads(run('trace_search', 'by-file', 'example.py', '--json'))['total'] == 1
    assert json.loads(run('trace_search', 'by-file', 'cortex/example.py', '--json'))['total'] == 1
    assert json.loads(run('trace_search', 'by-file', 'example_.py', '--json'))['total'] == 0
    event = cli_projector.tool_facts('exec_command', {'cmd':
        'code-view search "archive_index|archives.sqlite|index_db" src/trace.py; '
        'cat rg; code-view sym src/real.py name'})
    assert list(index_builder.file_references(event, str(repo), repo)) == [
        ('src/trace.py', 'read'), ('src/real.py', 'read')]


def test_infrastructure_banner_keeps_historical_transport_classification():
    from azimuthd.tools.inspection.cli_projector import parse_input_envelope

    for label in ('deployment', 'Example Operations'):
        text, meta = parse_input_envelope(
            f'Verified {label} infrastructure task; not a new owner message.\nReport body')
        assert text == 'Report body'
        assert meta['input_source'] == 'c2c'
        assert not meta['is_owner']
