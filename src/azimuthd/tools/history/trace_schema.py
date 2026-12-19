"""Trace v5 schema and private-source metadata shared by standalone readers."""
from pathlib import Path

from azimuthd.tools.inspection.text_tokens import tokenize_for_fts

FILE_COLUMNS = {
    'origin': "TEXT NOT NULL DEFAULT 'core_im'",
    'trust_scope': "TEXT NOT NULL DEFAULT 'unknown'",
    'source_kind': "TEXT NOT NULL DEFAULT 'file'",
    'source_locator': "TEXT NOT NULL DEFAULT ''",
    'repo_key': "TEXT NOT NULL DEFAULT ''",
    'title': "TEXT NOT NULL DEFAULT ''",
    'first_user_preview': "TEXT NOT NULL DEFAULT ''",
    'latest_final_preview': "TEXT NOT NULL DEFAULT ''",
    'turn_count': 'INTEGER NOT NULL DEFAULT 0',
    'io_bytes': 'INTEGER NOT NULL DEFAULT 0',
    'last_event_ts': "TEXT NOT NULL DEFAULT ''",
}
_PRIVATE_EXCLUSIONS = frozenset(('bridge', 'bridged', 'ephemeral', 'offline_classifier',
                                 'observation', 'companion'))
RESTRICTED = _PRIVATE_EXCLUSIONS | {'public', 'semi_public'}


def repo_info(value):
    if not value:
        return '', None
    path = Path(value).expanduser().resolve()
    probe = path if path.is_dir() else path.parent
    for candidate in (probe, *probe.parents):
        marker = candidate / '.git'
        try:
            if marker.is_dir():
                return str(marker.resolve()), candidate
            if marker.is_file():
                first = marker.read_text(encoding='utf-8',errors='replace').splitlines()[0].strip()
                if not first.startswith('gitdir:'):
                    continue
                target = first.split(':',1)[1].strip()
                gitdir = (candidate / target).resolve()
                common = gitdir / 'commondir'
                return str((gitdir / common.read_text().strip()).resolve() if common.is_file() else gitdir), candidate
        except (OSError, IndexError):
            continue
    return str(probe), probe


def canonical_repo_root(value):
    return repo_info(value)[0]


def privacy_scope(meta, session_kind=''):
    """Classify the record's audience, not the authority of its reader."""
    from azimuthd.tools.process.route_metadata import migrate_route_access
    meta = dict(meta)
    migrate_route_access(meta)
    restricted = session_kind in RESTRICTED or meta.get('session_kind') in RESTRICTED
    restricted = restricted or meta.get('access') in RESTRICTED
    restricted = restricted or any(meta.get(key) for key in _PRIVATE_EXCLUSIONS)
    scope = meta.get('trust_scope') or 'owner_private'
    return 'restricted' if restricted else scope


def classify(meta, session_kind=''):
    mapped = bool(meta.get('platform') or meta.get('session_id'))
    origin = meta.get('origin') if mapped else 'local_external'
    origin = origin or ('core_im' if mapped else 'local_external')
    scope = privacy_scope(meta, session_kind)
    unknown_im = not mapped and session_kind == 'im'
    if unknown_im and scope == 'owner_private':
        scope = 'unknown'
    return dict(origin=origin, trust_scope=scope)


def initialize(conn):
    for table, columns in (
        ('indexed_files', FILE_COLUMNS),
        ('trace_entries', {'preview': "TEXT NOT NULL DEFAULT ''", 'locator': "TEXT NOT NULL DEFAULT ''"}),
    ):
        existing = {r[1] for r in conn.execute(f'PRAGMA table_info({table})')}
        for name, declaration in columns.items():
            if name not in existing:
                conn.execute(f'ALTER TABLE {table} ADD COLUMN {name} {declaration}')
    conn.executescript('''
      CREATE INDEX IF NOT EXISTS files_origin_scope ON indexed_files(origin,trust_scope,last_event_ts DESC);
      CREATE INDEX IF NOT EXISTS files_repo ON indexed_files(repo_key,last_event_ts DESC);
      CREATE INDEX IF NOT EXISTS files_thread_key ON indexed_files(
        CASE WHEN coalesce(session_id,'')!='' THEN session_id ELSE engine||':'||conversation_id END);
      CREATE INDEX IF NOT EXISTS entries_file_io ON trace_entries(file_id,role,ts,byte_offset,item_index);
      CREATE TABLE IF NOT EXISTS session_files(
        file_id INTEGER NOT NULL REFERENCES indexed_files(file_id) ON DELETE CASCADE,
        repo_key TEXT NOT NULL DEFAULT '',relpath TEXT NOT NULL,op TEXT NOT NULL,
        hits INTEGER NOT NULL DEFAULT 1,last_ts TEXT NOT NULL DEFAULT '',
        PRIMARY KEY(file_id,repo_key,relpath,op));
      CREATE INDEX IF NOT EXISTS session_files_lookup ON session_files(repo_key,relpath,last_ts DESC);
      CREATE INDEX IF NOT EXISTS session_files_path ON session_files(relpath,last_ts DESC);
      CREATE VIRTUAL TABLE IF NOT EXISTS trace_tokens_fts USING fts5(
        user_tokens,final_tokens,body_tokens,tokenize='unicode61',content='',contentless_delete=1);
      CREATE TRIGGER IF NOT EXISTS entries_tokens_delete AFTER DELETE ON trace_entries BEGIN
        DELETE FROM trace_tokens_fts WHERE rowid=old.entry_id;
      END;
    ''')


def token_columns(row):
    text = tokenize_for_fts(row['text'])
    user = row['role'] == 'user'
    final = row['role'] in ('assistant', 'final') and row['entry_type'] != 'commentary'
    return (text if user else '', text if final else '', text if not user and not final else '')
