#!/usr/bin/env python3
"""Search local conversation history and inspect matching threads."""
from azimuthd.tools.process.environment import env_value, host_tools_available
from itertools import chain, groupby
from contextlib import ExitStack, closing
import argparse
from collections import Counter
from datetime import datetime, timezone
import glob
import json
import os
from pathlib import Path
import re
import shlex
import sqlite3
import sys
import time
from azimuthd.tools.inspection import json_pointer
from functools import lru_cache
from importlib import import_module

from azimuthd.tools.process.local_config import data_dir, core_db, preference_file, read_config
from azimuthd.tools.process.agy_account_paths import (
    gemini_api_account_home, private_account_home, public_account_home, read_accounts, valid_account_id,
)

CORE = core_db()
CAP = 1600
VERSION = 5
REFRESH_SECONDS = 300


@lru_cache(maxsize=None)
def _legacy_module(name):
    module = {'projector': 'inspection.cli_projector', 'index_builder': 'inspection.index_builder',
              'sources': 'history.trace_sources'}.get(name, 'history.' + name)
    return import_module('azimuthd.tools.' + module)


class ReadConnection(sqlite3.Connection):
    def __exit__(self,*args):
        try:return super().__exit__(*args)
        finally:self.close()


def ro(path):
    c = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=3,factory=ReadConnection)
    c.execute('PRAGMA query_only=ON')
    c.row_factory = sqlite3.Row
    return c


def open_index(path, tokenizer='trigram',policy=None):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    new = not path.exists()
    c = sqlite3.connect(path, timeout=30)
    os.chmod(path, 0o600)
    c.row_factory = sqlite3.Row
    c.execute('PRAGMA busy_timeout=30000')
    c.execute('PRAGMA foreign_keys=ON')
    c.execute('PRAGMA cache_size=-4096')
    c.execute('PRAGMA temp_store=FILE')
    if not new:
        saved=c.execute("SELECT value FROM settings WHERE key='version'").fetchone()
        # Keep deployed v1 readable/updatable during shadow rebuild; upgrade v2 metadata columns seamlessly.
        if saved and int(saved[0])==1:return c
        if saved and int(saved[0]) not in (2, 3, 4, VERSION):raise ValueError('unsupported index schema version')
    if new:
        c.execute('PRAGMA auto_vacuum=INCREMENTAL')
    c.execute('PRAGMA journal_mode=WAL')
    c.executescript('''
    CREATE TABLE IF NOT EXISTS indexed_files(
      file_id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL, engine TEXT,
      profile TEXT, workspace TEXT, channel_id TEXT, platform TEXT, native_home TEXT,
      conversation_id TEXT, dev INTEGER, ino INTEGER, last_size INTEGER DEFAULT 0,
      last_mtime_ns INTEGER DEFAULT 0, indexed_offset INTEGER DEFAULT 0,
      line_no INTEGER DEFAULT 0, updated_at REAL, full_cursor INTEGER DEFAULT 0,
      full_dev INTEGER,full_ino INTEGER,full_size INTEGER,full_mtime_ns INTEGER,
      invalid_lines INTEGER DEFAULT 0,session_kind TEXT DEFAULT 'im');
    CREATE TABLE IF NOT EXISTS trace_entries(
      entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
      file_id INTEGER NOT NULL REFERENCES indexed_files ON DELETE CASCADE,
      line_no INTEGER, byte_offset INTEGER, byte_len INTEGER, ts TEXT,
      step_index TEXT, entry_type TEXT, role TEXT, tool_name TEXT,call_id TEXT,
      sampled INTEGER, full_offset INTEGER,full_len INTEGER,item_index INTEGER DEFAULT 0,
      output_offset INTEGER,output_len INTEGER,output_step TEXT,output_full_offset INTEGER,
      output_full_len INTEGER,status TEXT,exit_code INTEGER,output_bytes INTEGER,pairing TEXT,
      input_source TEXT,actor TEXT,is_owner INTEGER,source_ref TEXT,
      UNIQUE(file_id,byte_offset,item_index));
    CREATE INDEX IF NOT EXISTS entries_file ON trace_entries(file_id);
    CREATE INDEX IF NOT EXISTS entries_ts ON trace_entries(ts);
    CREATE INDEX IF NOT EXISTS entries_role ON trace_entries(role,tool_name);
    CREATE INDEX IF NOT EXISTS entries_call ON trace_entries(file_id,call_id);
    CREATE INDEX IF NOT EXISTS files_scope ON indexed_files(workspace,profile,channel_id);
    CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT);
    ''')
    entry_cols = {r[1] for r in c.execute('PRAGMA table_info(trace_entries)')}
    for col, typ in (('input_source', 'TEXT'), ('actor', 'TEXT'), ('is_owner', 'INTEGER'), ('source_ref', 'TEXT')):
        if col not in entry_cols:
            c.execute(f'ALTER TABLE trace_entries ADD COLUMN {col} {typ}')
    file_cols = {r[1] for r in c.execute('PRAGMA table_info(indexed_files)')}
    if 'input_revision' not in file_cols:
        c.execute('ALTER TABLE indexed_files ADD COLUMN input_revision INTEGER NOT NULL DEFAULT 0')
    for col in ('session_id', 'thread_ts'):
        if col not in file_cols:
            c.execute(f"ALTER TABLE indexed_files ADD COLUMN {col} TEXT DEFAULT ''")
    c.execute('CREATE INDEX IF NOT EXISTS files_session ON indexed_files(session_id,thread_ts)')
    c.execute('CREATE INDEX IF NOT EXISTS files_conversation ON indexed_files(conversation_id)')
    c.execute('CREATE INDEX IF NOT EXISTS entries_owner ON trace_entries(is_owner,input_source,ts)')
    saved = c.execute("SELECT value FROM settings WHERE key='version'").fetchone()
    old_version=int(saved[0]) if saved else VERSION
    _legacy_module("trace_schema").initialize(c)
    c.execute("INSERT OR IGNORE INTO settings VALUES('version',?)", (str(VERSION),))
    c.execute("INSERT OR IGNORE INTO settings VALUES('tokenizer',?)", (tokenizer,))
    c.execute("INSERT OR IGNORE INTO settings VALUES('projection_spec',?)",((policy or _legacy_module("projector").ProjectionPolicy()).json(),))
    c.execute(f"CREATE VIRTUAL TABLE IF NOT EXISTS trace_fts USING fts5(text,tokenize='{tokenizer}',content='',contentless_delete=1)")
    c.executescript('''CREATE TRIGGER IF NOT EXISTS entries_delete AFTER DELETE ON trace_entries BEGIN
      DELETE FROM trace_fts WHERE rowid=old.entry_id; END;''')
    c.commit()
    backfill_metadata(c)
    if old_version in (2,3,4):
        # Schema DDL is recoverable while the version remains old. Projection
        # and the version switch commit together, so readers never see a
        # partially populated v5 index.
        c.execute('BEGIN IMMEDIATE')
        try:
            _legacy_module("index_builder").migrate_v5(c,sys.modules[__name__],index_policy(c))
            c.execute("UPDATE settings SET value=? WHERE key='version'",(str(VERSION),))
            c.commit()
        except BaseException:
            c.rollback()
            c.close()
            raise
    return c


def _agy_registry_path(explicit):
    default = env_value('AZIMUTH_AGY_ACCOUNTS_FILE')
    if not explicit and not default:
        _, cfg = read_config()
        if cfg.get('checkout'):
            try:
                defaults = json.loads((Path(cfg['checkout']).parent / 'deployment-defaults.json').read_text())
                default = defaults.get('CORTEX_AGY_ACCOUNTS_FILE')
            except (OSError, ValueError):
                pass
    return Path(explicit or default or (data_dir() / 'google/agy-accounts/accounts.json'))


def origin_maps(core=CORE):
    """Only project identity fields, never full config/credentials/base instructions."""
    native, channel_names, registry_paths, registries = {}, {}, {}, {}

    def registry_path(value):
        if value not in registry_paths:
            registry_paths[value] = _agy_registry_path(value)
        return registry_paths[value]

    prefs = preference_file()
    if prefs.exists():
        try:
            d = json.loads(prefs.read_text())
            channel_names = {k:v.get('name', k) for k,v in d.get('profiles', {}).items()}
        except (OSError, ValueError):
            pass
    if Path(core).exists():
        with ro(core) as c:
            signed = c.execute("SELECT 1 FROM sqlite_schema WHERE name='turn_grants'").fetchone()
            # Old offline databases predate per-turn grants. Normalize only
            # their route metadata, never import their flags as caller rights.
            legacy_metadata = '' if signed else """
              json_type(data,'$.config.public') legacy_open,
              json_type(data,'$.config.semi_public') legacy_shared,"""
            q = '''SELECT session_id,json_extract(data,'$.target.platform') platform,
              json_extract(data,'$.target.channel') channel_id,
              json_extract(data,'$.target.thread') thread_ts,
              json_extract(data,'$.workspace') workspace,
              coalesce(json_extract(data,'$.config.codex_home'),
                       json_extract(data,'$.config.environment.CODEX_HOME')) native_home,
              coalesce(nullif(json_extract(data,'$.config.agy_home'),''),
                       json_extract(data,'$.config.harnesses.agy.environment.HOME'),
                       json_extract(data,'$.config.environment.HOME')) agy_home,
              ''' + legacy_metadata + '''
              json_extract(data,'$.config.bridge') bridge,
              json_extract(data,'$.config.offline_classifier') offline_classifier,
              json_extract(data,'$.config.access') access,
              json_extract(data,'$.config.bridged') bridged,
              json_extract(data,'$.config.ephemeral') ephemeral,
              json_extract(data,'$.config.observation') observation,
              json_extract(data,'$.config.companion') companion,
              json_extract(data,'$.config.trust_scope') trust_scope,
              json_extract(data,'$.config.session_kind') session_kind,
              json_extract(data,'$.config.agy_accounts_file') agy_accounts_file,
              coalesce(json_extract(data,'$.config.dsh_home'),
                       json_extract(data,'$.config.environment.DSH_HOME')) dsh_home,
              coalesce(json_extract(data,'$.config.claude_home'),
                       json_extract(data,'$.config.harnesses.claude.environment.CLAUDE_CONFIG_DIR'),
                       json_extract(data,'$.config.environment.CLAUDE_CONFIG_DIR')) claude_home,
              coalesce(nullif(json_extract(data,'$.config.harnesses.opencode.profile_dir'),''),
                       json_extract(data,'$.config.opencode_profile_dir')) opencode_profile_dir,
              coalesce(json_extract(data,'$.config.harnesses.opencode.environment.XDG_DATA_HOME'),
                       json_extract(data,'$.config.environment.XDG_DATA_HOME')) opencode_data_home,
              coalesce(json_extract(data,'$.config.state_dir'),
                       json_extract(data,'$.config.data_dir')) state_dir,
              json_extract(data,'$.native_session_id') native_id,
              json_extract(data,'$.config.native_sessions') native_ids FROM sessions'''
            sessions = {}
            for row in c.execute(q):
                r = dict(row)
                r['thread_ts'] = r.get('thread_ts') or thread_from_session(r['session_id'])
                home = r.get('native_home') or ''
                r['profile'] = channel_names.get(r['channel_id']) or (
                    Path(r['workspace']).name if r.get('platform')=='qq' and r.get('workspace')
                    else Path(home).parent.name if home else 'unmapped')
                sessions[r['session_id']] = r
                active_id = r.pop('native_id')
                ids = json.loads(r.pop('native_ids') or '{}')
                registry = r.pop('agy_accounts_file')
                if not signed:
                    from azimuthd.tools.process.route_metadata import migrate_route_access
                    for key, column in (('public', 'legacy_open'), ('semi_public', 'legacy_shared')):
                        r[key] = r.pop(column) == 'true'
                    migrate_route_access(r)
                historical_access = r.get('access')
                r.update(_legacy_module("trace_schema").classify(r))
                for field in ('access','bridge','bridged','ephemeral','offline_classifier',
                              'observation','companion'):
                    r.pop(field,None)
                if isinstance(active_id, str) and active_id:
                    native[active_id] = r
                for key, nid in ids.items():
                    if isinstance(nid, str) and nid:
                        native[nid] = r
                        if key != 'agy:gemini-api' and not key.startswith('agy@acct:'):
                            continue
                        isolated = historical_access == 'public'
                        if signed:
                            from azimuthd.tools.process.turn_records import historical_isolation
                            attempt = c.execute('SELECT turn_id FROM turns WHERE session_id=? AND native_session_id=? '
                                                'ORDER BY started DESC,rowid DESC LIMIT 1', (r['session_id'], nid)).fetchone()
                            if attempt:
                                try:
                                    isolated = historical_isolation(c, r['session_id'], attempt[0])
                                except OSError:
                                    continue
                        if key == 'agy:gemini-api':
                            api_home = gemini_api_account_home(r['agy_home'] or Path.home(),
                                                              registry_path(registry), public=isolated)
                            native[nid] = {**r, 'agy_home': str(api_home)}
                        elif key.startswith('agy@acct:'):
                            account_id = key.removeprefix('agy@acct:')
                            if not valid_account_id(account_id):
                                continue
                            if isolated:
                                if not r['agy_home']:
                                    continue
                                alternate_home = public_account_home(r['agy_home'], account_id)
                            else:
                                if registry not in registries:
                                    path = registry_path(registry)
                                    registries[registry] = {a['id']: a for a in read_accounts(path)}
                                if account_id not in registries[registry]:
                                    continue
                                alternate_home = private_account_home(registries[registry][account_id],
                                                                      r['agy_home'] or Path.home())
                            native[nid] = {**r, 'agy_home': str(alternate_home)}
            for row in c.execute('SELECT DISTINCT session_id,native_session_id FROM turns WHERE native_session_id IS NOT NULL'):
                if row[0] in sessions:
                    native.setdefault(row[1], sessions[row[0]])
    return native


def thread_from_session(sid):
    m = re.search(r':thread:(\d+\.\d+)', sid or '')
    return m[1] if m else ''


def backfill_metadata(c, core=CORE):
    """Metadata only: never reproject or rebuild FTS for a schema upgrade."""
    start=time.monotonic();maps=origin_maps(core);updates=[]
    for row in c.execute("SELECT file_id,conversation_id FROM indexed_files WHERE session_id='' OR session_id IS NULL"):
        meta=maps.get(row['conversation_id'])
        if meta and meta.get('session_id'):
            updates.append((meta['session_id'],meta.get('thread_ts') or '',meta.get('profile') or 'unmapped',meta.get('channel_id') or '',row['file_id']))
    c.executemany('UPDATE indexed_files SET session_id=?,thread_ts=?,profile=?,channel_id=? WHERE file_id=?',updates)
    c.commit()
    return dict(updated=len(updates),seconds=round(time.monotonic()-start,6))


def resolve_channel_arg(value, db=None, prefs=None):
    if not value:return value
    name=value.lstrip('#')
    if re.fullmatch(r'[0-9]+',name):return name
    if re.fullmatch(r'C[A-Z0-9]{8,}',name,re.I) or re.fullmatch(r'C[A-Z0-9]+',name):return name.upper()
    candidates=set()
    prefs=Path(prefs or preference_file())
    if prefs.exists():
        for channel,meta in json.loads(prefs.read_text()).get('profiles',{}).items():
            if str(meta.get('name','')).casefold()==name.casefold():candidates.add(meta.get('channel_id') or channel)
    if db and Path(db).exists():
        with ro(db) as c:
            candidates.update(r[0] for r in c.execute('SELECT DISTINCT channel_id FROM indexed_files WHERE lower(profile)=lower(?) AND channel_id!=?',(name,'')))
    if len(candidates)!=1:raise ValueError('unknown or ambiguous channel name: '+value)
    return candidates.pop()


def identify(path, engine, maps):
    path = Path(path).resolve()
    if engine == 'agy':
        cid = path.parents[2].name if path.name == 'transcript.jsonl' and len(path.parents) >= 3 else path.stem
        fallback = dict(workspace='',native_home='',profile='unmapped')
    elif engine == 'claude':
        cid = path.stem
        fallback = dict(workspace='',native_home='',profile='unmapped')
        with path.open('rb') as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if isinstance(row, dict) and row.get('sessionId'):
                    cid = row['sessionId']
                    fallback['workspace'] = row.get('cwd', '')
                    break
    elif engine == 'dsh':
        cid = path.parent.name
        fallback = dict(workspace='',native_home='',profile='unmapped')
        if cid not in maps:
            with _legacy_module("sources").logical_stream(path,'dsh') as f:
                try:
                    d=json.loads(f.readline())
                    if d.get('type')=='session':
                        fallback['workspace']=d.get('cwd','')
                        cid=d.get('id',cid)
                except (OSError,ValueError):
                    pass
    else:
        m = re.search(r'([0-9a-f]{8}-[0-9a-f-]{27,})', path.name)
        cid = m[1] if m else path.stem
        home = next((v.parent for v in path.parents if v.name == 'sessions'), path.parent)
        fallback = dict(workspace='',native_home=str(home),profile=home.parent.name)
        try:
            with open(path, 'rb') as f:
                d = json.loads(f.readline())
            if d.get('type') == 'session_meta':
                fallback['workspace'] = d['payload'].get('cwd', '')
                cid = d['payload'].get('id', cid)
        except (OSError, ValueError):
            pass
    meta = {**fallback, **maps.get(cid, {})}
    result = dict(path=str(path), engine=engine, profile=meta.get('profile') or 'unmapped',
                workspace=meta.get('workspace') or '', channel_id=meta.get('channel_id') or '',
                platform=meta.get('platform') or '',native_home=meta.get('native_home') or '',
                conversation_id=cid,session_id=meta.get('session_id') or '',thread_ts=meta.get('thread_ts') or '')
    return {**result, **_legacy_module("trace_schema").classify(meta)}


def source_exists(meta):
    if meta.get('engine') == 'opencode':
        return _legacy_module("opencode_source").exists(meta['path'])
    return Path(meta['path']).is_file()


def opencode_meta(database, session, maps):
    cid=session['id']
    binding=maps.get(cid,{})
    result=dict(path=str(database)+'#opencode:'+cid,engine='opencode',
        profile=binding.get('profile','unmapped'),workspace=session['directory'],
        channel_id=binding.get('channel_id',''),platform=binding.get('platform',''),native_home='',
        conversation_id=cid,session_id=binding.get('session_id',''),thread_ts=binding.get('thread_ts',''),
        source_kind='sqlite',source_locator='opencode:'+cid,title=session.get('title') or '')
    return {**result,**_legacy_module("trace_schema").classify(binding)}


def discovered(a, cached=None):
    maps = origin_maps(a.core)
    roots = a.source_root or ()
    filters = scope(a)
    identities = [m for m in maps.values() if matches(m,{k:v for k,v in filters.items() if k in ('channel','profile','workspace')})]
    seen = set()

    def meta(path,engine,cid=None):
        if _legacy_module("sources").excluded(path,getattr(a,'exclude_root',()) or ()):
            return None
        if cid and cid in maps and not matches({**maps[cid], 'conversation_id':cid, 'engine':engine},filters):
            return None
        real = str(Path(path).resolve())
        if real in seen:
            return None
        seen.add(real)
        if cached and real in cached:
            old=cached[real]
            identity=maps.get(old['conversation_id'],{})
            result={**{k:old[k] for k in ('path','engine','profile','workspace','channel_id','platform','native_home','conversation_id','session_id','thread_ts')},
                    **{k:identity[k] for k in ('profile','workspace','channel_id','platform','native_home','session_id','thread_ts') if k in identity}}
            return {**result,**_legacy_module("trace_schema").classify(identity or result,old.get('session_kind',''))}
        return identify(real,engine,maps)

    if filters.get('engine') in (None,'codex'):
        for root in _legacy_module("sources").codex_roots(roots, identities):
            for p in root.glob('sessions/**/*.jsonl'):
                if m:=meta(p,'codex'):
                    yield m
    if filters.get('engine') in (None,'claude'):
        for p in _legacy_module("sources").claude_paths(_legacy_module("sources").claude_roots(getattr(a,'claude_root',None), identities), filters.get('conversation')):
            if m:=meta(p,'claude',p.stem):
                yield m
    if filters.get('engine') in (None,'agy'):
        for root in _legacy_module("sources").agy_roots(a.agy_root,identities):
            for p in root.glob(f'*/{_legacy_module("sources").AGY_TRACE}'):
                if m:=meta(p,'agy',p.parents[2].name):
                    yield m
    if filters.get('engine') in (None,'dsh'):
        for p in _legacy_module("sources").dsh_paths(_legacy_module("sources").dsh_roots(getattr(a,'dsh_root',None),identities),filters.get('conversation')):
            if filters.get('channel') and p.parent.name not in maps:
                continue  # A DSH filename UUID needs a Core binding to belong to this channel.
            if m:=meta(p,'dsh',p.parent.name):
                yield m
    if filters.get('engine') in (None,'opencode'):
        for database in _legacy_module("sources").opencode_databases(getattr(a,'opencode_db',None) or (),identities,a.core):
            if _legacy_module("sources").excluded(database,getattr(a,'exclude_root',()) or ()):
                continue
            for session in _legacy_module("opencode_source").sessions(database,filters.get('conversation')):
                yield opencode_meta(database,session,maps)


def scope(a):
    filters = {k:getattr(a,k,None) for k in ('workspace','profile','channel','conversation','engine')}
    # Contextual default, not a permission barrier. Explicit filters or --all override it.
    if not a.all and not any(filters.values()):
        if os.environ.get('CODEX_HOME'):
            filters['native_home'] = str(Path(os.environ['CODEX_HOME']).resolve())
        else:
            filters['workspace'] = str(Path.cwd().resolve())
    return {k:v for k,v in filters.items() if v}


def matches(meta, filters):
    aliases = {'channel':'channel_id','conversation':'conversation_id'}
    for k, v in filters.items():
        val = meta.get(aliases.get(k,k), '') or ''
        if k == 'workspace' and '/' not in v:
            if Path(val).name != v:
                return False
        elif val != v:
            return False
    return True


def text_of(value):
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return '\n'.join(text_of(v) for v in value)
    if isinstance(value, dict):
        return text_of(value.get('text', value.get('content', '')))
    return ''


def excerpt(text, cap=CAP):
    if len(text) <= cap:
        return text, 0
    # Keep both ends and a concrete error context, not a huge file echo.
    m = re.search(r'(?i)(SQLITE_[A-Z_]+|traceback|exception|error[: ]|failed|错误|失败)', text)
    err = text[max(0,m.start()-80):m.start()+220] if m else ''
    tail = text[-400:]
    head = text[:cap-len(err)-len(tail)-8]
    return (head+' … '+err+' … '+tail)[:cap], 1


def extract(d, engine, full_text=False):
    """Only one logical copy; no developer/system/reasoning/event duplicates."""
    if engine == 'claude':
        # Use the same projection as playback for text and tool blocks.
        events = _legacy_module("projector").decode_record(json.dumps(d).encode(), engine, 0, 0, _io_policy())
        if not events:
            return None
        event = next((e for e in events if e['kind'] in ('user', 'final')), events[0])
        typ = event['kind']
        role = {'user':'user', 'final':'assistant', 'tool_activity':'tool_call',
                'tool_result':'tool'}.get(typ, '')
        tool, text = event.get('tool_name',''), event.get('raw_text','') or event.get('output_text','')
        ts, step = d.get('timestamp',''), str(d.get('uuid',''))
    elif engine == 'codex':
        if d.get('type') != 'response_item':
            return None
        v = d.get('payload', {})
        typ = v.get('type', '')
        role, tool, text = v.get('role', ''), v.get('name', ''), ''
        if typ == 'message' and role in ('user', 'assistant'):
            text = text_of(v.get('content'))
            if role == 'user':
                if text.startswith('# AGENTS.md instructions for '):
                    return None
                if 'End Profile preferences.' in text:
                    text = text.split('End Profile preferences.',1)[1]
        elif typ in ('function_call','custom_tool_call'):
            role = 'tool_call'
            text = tool+' '+text_of(v.get('arguments',v.get('input', '')))
        elif typ in ('function_call_output','custom_tool_call_output'):
            role = 'tool'
            output = text_of(v.get('output', ''))
            if not full_text and not re.search(r'(?i)(error|failed|exception|traceback|SQLITE_|错误|失败)', output):
                return None
            m = re.search(r'(?i)(error|failed|exception|traceback|SQLITE_|错误|失败)', output)
            text = output if full_text else output[max(0,m.start()-100):m.start()+1000]
        else:
            return None
        ts, step = d.get('timestamp',''), str(d.get('ordinal', ''))
    else:
        typ = d.get('type','')
        ts, step = d.get('created_at',''), str(d.get('step_index',''))
        tool = d.get('tool_name', '')
        if typ == 'USER_INPUT':
            role, text = 'user', text_of(d.get('content',''))
            if 'End Profile preferences.' in text:
                text = text.split('End Profile preferences.',1)[1]
        elif typ == 'PLANNER_RESPONSE':
            role, text = 'assistant', text_of(d.get('content',''))
        elif d.get('status') == 'ERROR' or d.get('error'):
            role, text = 'tool', text_of(d.get('error',''))+' '+text_of(d.get('content',''))
        elif typ not in ('SYSTEM_MESSAGE','CHECKPOINT','CONVERSATION_HISTORY'):
            role = 'tool'
            tool = tool or typ
            text = tool+' '+text_of(d.get('content',''))
        else:
            return None
    text, sampled = (text.strip(),0) if full_text else excerpt(text.strip())
    if not text:
        return None
    return dict(ts=normalize_ts(ts),step_index=step,entry_type=typ,role=role,tool_name=tool,
                call_id=v.get('call_id','') if engine=='codex' else '',
                text=text,sampled=sampled)


def normalize_ts(s):
    if not s:
        return ''
    return datetime.fromisoformat(s.replace('Z','+00:00')).astimezone(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')


def malformed(raw,full_text=False):
    text=raw.decode('utf8','replace')
    stamp=re.search(r'"timestamp"\s*:\s*"([^"]+)"',text)
    step=re.search(r'"(?:ordinal|step_index)"\s*:\s*(\d+)',text)
    text,sampled=(text,0) if full_text else excerpt(text)
    try:ts=normalize_ts(stamp[1]) if stamp else ''
    except ValueError:ts=''
    return dict(ts=ts,step_index=step[1] if step else '',entry_type='MALFORMED_JSON',
                role='raw',tool_name='',call_id='',text=text,sampled=sampled)


def line_ranges(f, start=0):
    """Bounded 64KB line scanner, including full companion lines without decoding."""
    f.seek(start)
    pos = start
    begin = start
    while True:
        data = f.read(65536)
        if not data:
            return
        i = 0
        while True:
            j = data.find(b'\n', i)
            if j < 0:
                break
            end = pos+j+1
            yield begin, end-begin
            begin = end
            i = j+1
        pos += len(data)


def full_positions(path,start):
    positions={};end=start
    with open(path,'rb') as scanner,open(path,'rb') as reader:
        for off,n in line_ranges(scanner,start):
            try:
                at,length=json_pointer.locate(reader,off,n,'step_index')
                reader.seek(at);step=json.loads(reader.read(length))
            except (ValueError,KeyError):
                continue
            positions[str(step)]=(off,n);end=off+n
    return positions,end


def delete_missing(c, filters, *, preserve_unmigrated=False):
    removed = 0
    for row in c.execute('SELECT * FROM indexed_files').fetchall():
        if preserve_unmigrated and row['input_revision']<_legacy_module("index_builder").INPUT_REVISION:
            continue
        if matches(dict(row),filters) and not source_exists(dict(row)):
            c.execute('DELETE FROM indexed_files WHERE file_id=?',(row['file_id'],))
            removed += 1
    return removed


def _sync_v1(c, a):
    t0 = time.monotonic()
    filters = scope(a)
    report = dict(files=0,changed=0,entries_added=0,bytes_read=0,invalid_lines=0,
                  removed_files=0,rebuilt_files=0)
    # BEGIN IMMEDIATE prevents two independent CLI syncs from indexing the same append.
    c.execute('BEGIN IMMEDIATE')
    try:
        report['removed_files'] = delete_missing(c, filters)
        cached={r['path']:dict(r) for r in c.execute('SELECT * FROM indexed_files')}
        for meta in discovered(a,cached):
            if not matches(meta,filters):
                continue
            report['files'] += 1
            p = Path(meta['path'])
            try:
                stat = p.stat()
            except FileNotFoundError:
                continue
            row = c.execute('SELECT * FROM indexed_files WHERE path=?',(str(p),)).fetchone()
            full = p.with_name('transcript_full.jsonl') if meta['engine']=='agy' else None
            fs = full.stat() if full and full.exists() else None
            rebuild = bool(row and (getattr(a,'rebuild',False) or row['dev'] != stat.st_dev or row['ino'] != stat.st_ino or
                stat.st_size < row['last_size'] or (stat.st_size == row['last_size'] and stat.st_mtime_ns != row['last_mtime_ns'])))
            if row and fs and row['full_ino'] is not None:
                rebuild |= (row['full_dev'] != fs.st_dev or row['full_ino'] != fs.st_ino or fs.st_size < row['full_size'] or
                            (fs.st_size == row['full_size'] and fs.st_mtime_ns != row['full_mtime_ns']))
            if row and fs and (row['full_ino'] is None or (fs.st_size != row['full_size'] and
                    c.execute('SELECT 1 FROM trace_entries WHERE file_id=? AND full_offset IS NULL LIMIT 1',(row['file_id'],)).fetchone())):
                rebuild = True
            if rebuild:
                c.execute('DELETE FROM indexed_files WHERE file_id=?',(row['file_id'],))
                row = None
                report['rebuilt_files'] += 1
            if row is None:
                fields = list(meta)
                c.execute(f"INSERT INTO indexed_files({','.join(fields)}) VALUES({','.join('?' for _ in fields)})", tuple(meta.values()))
                row = c.execute('SELECT * FROM indexed_files WHERE path=?',(str(p),)).fetchone()
            fid = row['file_id']
            c.execute('UPDATE indexed_files SET '+','.join(k+'=?' for k in meta if k!='path')+' WHERE file_id=?',
                      tuple(v for k,v in meta.items() if k!='path')+(fid,))
            if row['last_size']==stat.st_size and row['last_mtime_ns']==stat.st_mtime_ns:
                continue
            report['changed'] += 1
            offset, lineno, full_cursor = row['indexed_offset'], row['line_no'], row['full_cursor']
            full_by_step,full_end=full_positions(full,full_cursor) if fs else ({},full_cursor)
            invalid = 0
            try:
                with p.open('rb') as f:
                    f.seek(offset)
                    while offset < stat.st_size:
                        raw = f.readline()
                        if not raw.endswith(b'\n') or offset+len(raw)>stat.st_size:
                            break
                        lineno += 1
                        fo,fl=None,None
                        try:
                            d = json.loads(raw)
                            e = extract(d, meta['engine'])
                            if meta['engine']=='agy':
                                fo,fl=full_by_step.pop(str(d.get('step_index')),(None,None))
                        except (ValueError,TypeError,AttributeError):
                            e = malformed(raw)
                            invalid += 1
                        if e:
                            if e['role']=='tool' and e['call_id']:
                                call=c.execute("SELECT tool_name FROM trace_entries WHERE file_id=? AND call_id=? AND role='tool_call' LIMIT 1",(fid,e['call_id'])).fetchone()
                                if call:
                                    e['tool_name']=call[0]
                            vals=(fid,lineno,offset,len(raw),e['ts'],e['step_index'],e['entry_type'],
                                  e['role'],e['tool_name'],e['call_id'],e['sampled'],fo,fl)
                            cur=c.execute('''INSERT INTO trace_entries(file_id,line_no,byte_offset,byte_len,
                               ts,step_index,entry_type,role,tool_name,call_id,sampled,full_offset,full_len)
                               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)''',vals)
                            c.execute('INSERT INTO trace_fts(rowid,text) VALUES(?,?)',(cur.lastrowid,e['text']))
                            report['entries_added'] += 1
                        report['bytes_read'] += len(raw)
                        offset += len(raw)
            finally:
                full_cursor=min((pos[0] for pos in full_by_step.values()),default=full_end)
            c.execute('''UPDATE indexed_files SET dev=?,ino=?,last_size=?,last_mtime_ns=?,
              indexed_offset=?,line_no=?,updated_at=?,full_cursor=?,full_dev=?,full_ino=?,
              full_size=?,full_mtime_ns=?,invalid_lines=invalid_lines+? WHERE file_id=?''',
              (stat.st_dev,stat.st_ino,stat.st_size,stat.st_mtime_ns,offset,lineno,time.time(),
               full_cursor,fs.st_dev if fs else None,fs.st_ino if fs else None,
               fs.st_size if fs else None,fs.st_mtime_ns if fs else None,invalid,fid))
            report['invalid_lines'] += invalid
        c.commit()
    except BaseException:
        c.rollback()
        raise
    report['seconds']=round(time.monotonic()-t0,6)
    return report


def version(c):
    return int(c.execute("SELECT value FROM settings WHERE key='version'").fetchone()[0])


def index_policy(c):
    r=c.execute("SELECT value FROM settings WHERE key='projection_spec'").fetchone()
    return _legacy_module("projector").ProjectionPolicy.from_json(r[0]) if r else _legacy_module("projector").ProjectionPolicy.build('audit-1600')


def sync(c,a):
    if version(c)==1:return _sync_v1(c,a)
    metadata=backfill_metadata(c,a.core)
    result=_legacy_module("index_builder").sync_v2(c,a,sys.modules[__name__])
    result['metadata_backfill']=metadata
    return result


SELECT = '''SELECT e.*,f.path,f.engine,f.profile,f.workspace,f.channel_id,f.platform,
 f.conversation_id,f.dev,f.ino,f.last_size,f.last_mtime_ns,
 f.full_dev,f.full_ino,f.full_size,f.full_mtime_ns FROM trace_entries e JOIN indexed_files f USING(file_id)'''
THREAD_SELECT = SELECT.replace(' f.conversation_id,f.dev', ' f.session_id,f.thread_ts,f.conversation_id,f.dev')


def entry_location(r, full=False):
    p = Path(r['path'])
    st = p.stat()
    if st.st_dev!=r['dev'] or st.st_ino!=r['ino'] or st.st_size<r['last_size'] or (st.st_size==r['last_size'] and st.st_mtime_ns!=r['last_mtime_ns']):
        raise ValueError('source replaced/truncated/rewritten; run sync for this scope')
    offset, length = r['byte_offset'], r['byte_len']
    if full and r['engine']=='agy':
        if r['full_offset'] is None:
            raise ValueError('full companion not indexed yet; sync after companion is available')
        p = p.with_name('transcript_full.jsonl')
        st = p.stat()
        if st.st_dev!=r['full_dev'] or st.st_ino!=r['full_ino'] or st.st_size<r['full_size'] or (st.st_size==r['full_size'] and st.st_mtime_ns!=r['full_mtime_ns']):
            raise ValueError('full companion changed; sync first')
        offset, length = r['full_offset'],r['full_len']
    if full and r['engine']=='agy':
        with open(p,'rb') as f:
            at,n=json_pointer.locate(f,offset,length,'step_index')
            f.seek(at);step=json.loads(f.read(n))
        if str(step)!=r['step_index']:
            raise ValueError('AGY compact/full step mismatch; cannot use companion pointer')
    return p,offset,length


def read_entry(r, full=False):
    if r['engine']=='opencode':
        return _legacy_module("opencode_source").read_record(r['path'],r['locator'])
    p,offset,length=entry_location(r,full)
    with _legacy_module("sources").logical_stream(p,r['engine']) as f:
        entry=json.loads(_legacy_module("sources").read_span(f,offset,length))
    if full and r['engine']=='agy' and entry.get('type')=='USER_INPUT':
        from azimuthd.tools.process.agy_native_input import restore
        events=restore([dict(kind='user',step_index=str(entry.get('step_index','')))],p)
        if events[0].get('native_input_source'):
            entry={**entry,'content':events[0]['raw_text'],
                   'native_input_source':events[0]['native_input_source']}
    return entry


def entry_text(r):
    if r['engine']=='opencode':
        policy=getattr(entry_text,'policy',_legacy_module("projector").ProjectionPolicy())
        event=_legacy_module("opencode_source").event_at(r,policy)
        return _legacy_module("projector").project(event,policy,for_index=True) if event else None
    if 'item_index' in r.keys():
        p=getattr(entry_text,'policy',_legacy_module("projector").ProjectionPolicy())
        entry_location(r) # validate source identity before reconstructing facts
        e=_legacy_module("projector").event_at(r,p)
        if not e:return None
        return _legacy_module("projector").project(e,p,for_index=True)
    p,off,n=entry_location(r)
    with p.open('rb') as f:
        f.seek(off);raw=f.read(n)
    try:return extract(json.loads(raw),r['engine'])
    except (ValueError,AttributeError,TypeError):return malformed(raw)


def where(a):
    clauses, params = [], []
    for k,v in scope(a).items():
        col={'channel':'channel_id','conversation':'conversation_id'}.get(k,k)
        if k=='workspace' and '/' not in v:
            clauses.append("(f.workspace=? OR f.workspace LIKE ? ESCAPE '\\')")
            v2=v.replace('\\','\\\\').replace('%','\\%').replace('_','\\_')
            params.extend((v,'%/'+v2))
        else:
            clauses.append('f.'+col+'=?')
            params.append(v)
    for k,col in [('role','role'),('tool','tool_name')]:
        if getattr(a,k,None):
            val=getattr(a,k)
            if k=='role' and val in ('commentary','final'):
                clauses.append('e.entry_type=?');params.append(val)
            elif k=='role' and val=='tool':clauses.append("e.role IN ('tool','tool_call')")
            else:clauses.append('e.'+col+'=?');params.append(val)
    if getattr(a,'owner_only',False):
        clauses.append("e.role='user' AND e.is_owner=1")
    if getattr(a,'input_source',None):
        clauses.append("e.role='user' AND e.input_source=?");params.append(a.input_source)
    for k,op in [('since','>='),('until','<=')]:
        if getattr(a,k,None):
            value=getattr(a,k)
            if len(value)==10:
                value += 'T00:00:00Z' if k=='since' else 'T23:59:59.999Z'
            clauses.append('e.ts'+op+'?');params.append(normalize_ts(value))
    has_v5=getattr(a,'_index_version',VERSION)>=5
    if not has_v5:
        if not external_visible(a):
            clauses.append("coalesce(f.platform,'')!=''")
        return clauses,params
    if getattr(a,'repo',None):
        clauses.append('f.repo_key=?');params.append(_legacy_module("trace_schema").canonical_repo_root(a.repo))
    if getattr(a,'origin',None):
        clauses.append('f.origin=?');params.append(a.origin)
    if getattr(a,'private_only',False):
        clauses.append("f.trust_scope='owner_private'")
    if getattr(a,'file',None):
        file_path=Path(a.file).expanduser()
        relpath=str(file_path)
        if file_path.is_absolute():
            _,root=_legacy_module("trace_schema").repo_info(getattr(a,'repo',None) or file_path)
            try:relpath=file_path.resolve().relative_to(root).as_posix()
            except ValueError:pass
        suffix=relpath.replace('\\','\\\\').replace('%','\\%').replace('_','\\_')
        clauses.append("f.file_id IN (SELECT sf.file_id FROM session_files sf WHERE "
                       "sf.relpath=? OR sf.relpath=? OR sf.relpath LIKE ? ESCAPE '\\')")
        params.extend((relpath,str(file_path.resolve()),'%/'+suffix))
    if not external_visible(a):
        clauses.append("f.origin!='local_external'")
    return clauses,params


def external_visible(a):
    # Local trace sources are host-only. The worker exports the discovery
    # projection of this turn; restricted processes have no mount for them.
    return host_tools_available()


def classifiers_visible(a):
    return bool(getattr(a,'include_classifiers',False) or getattr(a,'conversation',None))


def snippet(s,q,n=220):
    i=s.casefold().find(q.casefold()) if q else 0
    i=max(i,0)
    begin=max(0,i-70)
    value=s[begin:begin+n].replace('\n',' ')
    if q:
        value=re.sub(re.escape(q),lambda m:'【'+m[0]+'】',value,flags=re.I)
    return ('…' if begin else '')+value+('…' if begin+n<len(s) else '')


def dsh_search_record(raw,native,offset,line):
    events=_legacy_module("projector").decode_record(raw,'dsh',offset,line,_legacy_module("projector").ProjectionPolicy())
    if not events:return None
    event=events[0]
    kind=event['kind']
    e=dict(role={'final':'assistant','commentary':'assistant','tool_activity':'tool_call','tool_result':'tool'}.get(kind,kind),
           semantic_role=kind,ts=event['ts'],step_index=event['step_index'],
           tool_name=event.get('tool_name',''),call_id=event.get('call_id',''))
    if kind=='tool_result':
        # Full-source search uses the native payload, not the projected excerpt.
        message=native['data'].get('message') or {}
        e['text']=_legacy_module("projector").dsh_tool_result_text(message)
    else:
        e['text']=event.get('clean_text',event.get('raw_arguments',''))
    e.update({k:event[k] for k in ('input_source','is_owner','actor','source_ref') if k in event})
    return e


def source_query(c,a):
    """Explicit full logical-source scan, also the fallback for 1–2 characters."""
    start=time.monotonic();hits=[];total=0;scanned=0;excluded=0
    facets={k:Counter() for k in ('profile','conversation','date')}
    external=external_visible(a)
    for f in c.execute('SELECT * FROM indexed_files ORDER BY updated_at DESC').fetchall():
        if not matches(dict(f),scope(a)):
            continue
        if not external and ('origin' not in f.keys() and not f['platform'] or
                             'origin' in f.keys() and f['origin']=='local_external'):
            continue
        if getattr(a,'origin',None) and ('origin' not in f.keys() or f['origin']!=a.origin):continue
        if getattr(a,'private_only',False) and ('trust_scope' not in f.keys() or f['trust_scope']!='owner_private'):continue
        if getattr(a,'repo',None) and ('repo_key' not in f.keys() or f['repo_key']!=_legacy_module("trace_schema").canonical_repo_root(a.repo)):continue
        if getattr(a,'file',None):
            path=Path(a.file).expanduser()
            _,root=_legacy_module("trace_schema").repo_info(getattr(a,'repo',None) or path)
            try:relative=path.resolve().relative_to(root).as_posix() if path.is_absolute() else str(path)
            except ValueError:relative=str(path)
            if not c.execute('SELECT 1 FROM session_files WHERE file_id=? AND relpath IN (?,?)',
                             (f['file_id'],relative,str(path.resolve()))).fetchone():continue
        if 'session_kind' in f.keys() and f['session_kind']=='offline_classifier' and not classifiers_visible(a):
            excluded+=1;continue
        if f['engine']=='opencode':
            policy=_legacy_module("projector").ProjectionPolicy()
            for event in _legacy_module("projector").scan_events(f['path'],'opencode',policy):
                item=_legacy_module("projector").project(event,policy)
                if not item:continue
                if event['kind']=='tool_activity':
                    record=_legacy_module("opencode_source").read_record(f['path'],event['locator'])
                    part=json.loads(record['part_data'] or '{}')
                    item['text']=json.dumps(part,ensure_ascii=False)
                if a.query.casefold() not in item['text'].casefold():continue
                role=item['role'];semantic=event['kind']
                if a.role and a.role not in (role,semantic):continue
                if a.tool and a.tool!=event.get('tool_name',''):continue
                if a.owner_only and not (role=='user' and event.get('is_owner')):continue
                if a.input_source and not (role=='user' and event.get('input_source')==a.input_source):continue
                if a.since and event['ts']<normalize_ts(a.since):continue
                if a.until and event['ts']>normalize_ts(a.until+'T23:59:59.999Z' if len(a.until)==10 else a.until):continue
                total+=1;facets['profile'][f['profile']]+=1
                facets['conversation'][f['conversation_id']]+=1;facets['date'][event['ts'][:10]]+=1
                if len(hits)<a.limit:
                    row=c.execute('SELECT entry_id FROM trace_entries WHERE file_id=? AND locator=?',
                                  (f['file_id'],event['locator'])).fetchone()
                    hits.append(dict(entry_id=row[0] if row else None,ts=event['ts'],profile=f['profile'],
                        channel=f['channel_id'],conversation=f['conversation_id'],engine=f['engine'],
                        step=event['step_index'],role=role,tool=event.get('tool_name',''),sampled=False,
                        locator=event['locator'],snippet=snippet(item['text'],a.query)))
            continue
        calls={r[0]:r[1] for r in c.execute("SELECT call_id,tool_name FROM trace_entries WHERE file_id=? AND role='tool_call'",(f['file_id'],))}
        with _legacy_module("sources").logical_stream(f['path'],f['engine']) as source:
            offset=0;line=0
            for raw in source:
                line+=1;scanned+=len(raw)
                try:
                    native=json.loads(raw)
                    raw_user=''
                    if f['engine']=='codex' and native.get('type')=='response_item' and native.get('payload',{}).get('type')=='message' and native.get('payload',{}).get('role')=='user':
                        raw_user=text_of(native['payload'].get('content',''))
                    elif f['engine']=='agy' and native.get('type')=='USER_INPUT':
                        raw_user=text_of(native.get('content',''))
                    e=dsh_search_record(raw,native,offset,line) if f['engine']=='dsh' else extract(native,f['engine'],full_text=True)
                    if e and e['role']=='user' and f['engine']!='dsh':
                        clean_txt,env_meta=_legacy_module("projector").parse_input_envelope(raw_user or e['text'])
                        e['text']=clean_txt
                        e.update(env_meta)
                    if e and e['role']=='assistant' and f['engine']!='dsh':
                        e['semantic_role']='commentary' if native.get('payload',{}).get('phase')=='commentary' or native.get('tool_calls') else 'final'
                except (ValueError,AttributeError,TypeError):
                    e=malformed(raw,full_text=True)
                at=offset;offset+=len(raw)
                if not e or not e['text'] or a.query.casefold() not in e['text'].casefold():
                    continue
                if e['role']=='tool' and e['call_id']:
                    e['tool_name']=calls.get(e['call_id'],e['tool_name'])
                if a.role and e['role']!=a.role and e.get('semantic_role')!=a.role and not (a.role=='tool' and e['role']=='tool_call') or a.tool and e['tool_name']!=a.tool:
                    continue
                if getattr(a,'owner_only',False) and not (e['role']=='user' and e.get('is_owner')):
                    continue
                if getattr(a,'input_source',None) and not (e['role']=='user' and e.get('input_source')==a.input_source):
                    continue
                since=(a.since+'T00:00:00Z' if a.since and len(a.since)==10 else a.since)
                until=(a.until+'T23:59:59.999Z' if a.until and len(a.until)==10 else a.until)
                if since and e['ts']<normalize_ts(since) or until and e['ts']>normalize_ts(until):
                    continue
                total+=1
                facets['profile'][f['profile']]+=1
                facets['conversation'][f['conversation_id']]+=1
                facets['date'][e['ts'][:10]]+=1
                if len(hits)<a.limit:
                    row=c.execute('SELECT entry_id FROM trace_entries WHERE file_id=? AND byte_offset=?',(f['file_id'],at)).fetchone()
                    hit=dict(entry_id=row[0] if row else None,ts=e['ts'],profile=f['profile'],channel=f['channel_id'],
                      conversation=f['conversation_id'],engine=f['engine'],step=e['step_index'],role=e['role'],tool=e['tool_name'],
                      sampled=False,path=f['path'],line_no=line,byte_offset=at,byte_len=len(raw),
                      source_pointer=f"{f['file_id']}@{at}:{len(raw)}",snippet=snippet(e['text'],a.query))
                    if e['role']=='user':
                        hit.update(
                            input_source=e.get('input_source') or 'user',
                            actor=e.get('actor') or '',
                            is_owner=bool(e.get('is_owner')),
                            source_ref=e.get('source_ref') or '',
                            speaker=_legacy_module("projector").speaker_label({'kind':'user','input_source':e.get('input_source'),'actor':e.get('actor'),'is_owner':e.get('is_owner')}),
                        )
                    hits.append(hit)
    return dict(scope=scope(a),query=a.query,total=total,hits=hits,
        facets={k:dict(v.most_common(10)) for k,v in facets.items()} if total>a.limit else {},
        short_query_scan=bool(a.query and len(a.query)<3),source_scan=True,source_bytes_read=scanned,stale=0,excluded_classifier_files=excluded,
        search_seconds=round(time.monotonic()-start,6))


def fts_terms(q):
    """Whitespace-separated terms usable by the trigram index (>=3 characters)."""
    return [t for t in q.split() if len(t)>=3]


def fts_match(q,any_term=False):
    """Exact phrase by default; any_term ORs each >=3-char term (used when a stacked phrase finds nothing)."""
    quote=lambda t:'"'+t.replace('"','""')+'"'
    terms=fts_terms(q)
    return ' OR '.join(quote(t) for t in terms) if any_term and terms else quote(q)


def with_term_fallback(run,c,a):
    """Stacked keywords ('Object 4 敌人 意图') rarely occur as one phrase; retry with any term instead of reporting 0."""
    if c is not None and version(c)>=5 and not a.source_scan:
        from .trace_rank import search
        return search(c,a,sys.modules[__name__],thread_mode=run is threads)
    result=run(c,a)
    if result.get('total') or a.source_scan or len(a.query)<3 or len(a.query.split())<2:return result
    terms=fts_terms(a.query)
    if not terms:return result
    a._any_term=True
    try:retry=run(c,a)
    finally:a._any_term=False
    retry['fallback']=dict(reason='exact phrase matched 0',mode='any_term',terms=terms,
        skipped_short_terms=[t for t in a.query.split() if len(t)<3])
    return retry


def query(c,a):
    if version(c)>=5 and not a.source_scan:
        from .trace_rank import search
        return search(c,a,sys.modules[__name__],thread_mode=False)
    entry_text.policy=index_policy(c)
    if a.source_scan or a.query and len(a.query)<3:
        return source_query(c,a)
    start=time.monotonic()
    clauses,params=where(a)
    if version(c)>=2 and not classifiers_visible(a):clauses.append("f.session_kind!='offline_classifier'")
    q=a.query
    short=bool(q and len(q)<3)
    if q and not short:
        clauses.append('e.entry_id IN (SELECT rowid FROM trace_fts WHERE trace_fts MATCH ?)')
        params.append(fts_match(q,getattr(a,'_any_term',False)))
    sql=SELECT+(' WHERE '+' AND '.join(clauses) if clauses else '')+' ORDER BY e.ts DESC,e.entry_id DESC'
    hits=[];total=0;facets={k:Counter() for k in ('profile','conversation','date')};stale=0
    for r in c.execute(sql,params):
        e=None
        if short or len(hits)<a.limit:
            try:
                e=entry_text(r)
            except (OSError,ValueError):
                stale+=1
                continue
            if short and (not e or q.casefold() not in e['text'].casefold()):
                continue
        total+=1
        facets['profile'][r['profile']]+=1
        facets['conversation'][r['conversation_id']]+=1
        facets['date'][r['ts'][:10]]+=1
        if len(hits)<a.limit:
            hit=dict(entry_id=r['entry_id'],ts=r['ts'],profile=r['profile'],
                channel=r['channel_id'],conversation=r['conversation_id'],engine=r['engine'],
                step=r['step_index'],role=r['role'],tool=r['tool_name'],sampled=bool(r['sampled']),
                snippet=snippet(e['text'] if e else '',q))
            if r['role']=='user' and 'input_source' in r.keys():
                hit.update(
                    input_source=r['input_source'] or 'user',
                    actor=r['actor'] or '',
                    is_owner=bool(r['is_owner']),
                    source_ref=r['source_ref'] or '',
                    speaker=_legacy_module("projector").speaker_label({'kind':'user','input_source':r['input_source'],'actor':r['actor'],'is_owner':r['is_owner']}),
                )
            hits.append(hit)
    return dict(scope=scope(a),query=q,total=total,hits=hits,
                facets={k:dict(v.most_common(10)) for k,v in facets.items()} if total>a.limit else {},
                short_query_scan=short,source_scan=False,stale=stale,
                coverage=f'projection={index_policy(c).preset}; use --source-scan for full logical source text',
                excluded_classifier_files=c.execute("SELECT count(*) FROM indexed_files WHERE session_kind='offline_classifier'").fetchone()[0] if version(c)>=2 and not classifiers_visible(a) else 0,
                search_seconds=round(time.monotonic()-start,6))


def stats(c,path):
    files=c.execute('SELECT count(*),coalesce(sum(last_size),0),coalesce(sum(invalid_lines),0) FROM indexed_files').fetchone()
    entries=c.execute('SELECT count(*),coalesce(sum(sampled),0) FROM trace_entries').fetchone()
    page=c.execute('PRAGMA page_size').fetchone()[0]
    size=Path(path).stat().st_size
    return dict(version=version(c),projection_spec=json.loads(index_policy(c).json()),
                session_kinds={r[0]:r[1] for r in c.execute('SELECT session_kind,count(*) FROM indexed_files GROUP BY session_kind')} if version(c)>=2 else {},
                files=files[0],source_bytes=files[1],invalid_lines=files[2],entries=entries[0],
                sampled_entries=entries[1],db_bytes=size,wal_bytes=Path(str(path)+'-wal').stat().st_size if Path(str(path)+'-wal').exists() else 0,
                free_bytes=page*c.execute('PRAGMA freelist_count').fetchone()[0],
                merge_pending=maintenance_pending(c),
                tokenizer=c.execute("SELECT value FROM settings WHERE key='tokenizer'").fetchone()[0])


def maintenance_pending(c):
    r=c.execute("SELECT value FROM settings WHERE key='merge_pending'").fetchone()
    return bool(r and r[0]=='1')


def reclaim(c,full=True,pages=64):
    if full:
        c.execute("INSERT INTO trace_fts(trace_fts) VALUES('optimize')")
        pending=False
    else:
        before=c.total_changes
        # Negative starts the merge; positive resumes it without restarting on append.
        c.execute("INSERT INTO trace_fts(trace_fts,rank) VALUES('merge',?)",
                  (pages if maintenance_pending(c) else -pages,))
        pending=c.total_changes-before>=2
    if version(c)>=5:
        for table in ('trace_tokens_fts',):
            if full:
                c.execute(f"INSERT INTO {table}({table}) VALUES('optimize')")
            else:
                before=c.total_changes
                c.execute(f"INSERT INTO {table}({table},rank) VALUES('merge',?)",(pages if maintenance_pending(c) else -pages,))
                pending=pending or c.total_changes-before>=2
    c.execute("INSERT OR REPLACE INTO settings VALUES('merge_pending',?)",('1' if pending else '0',))
    c.commit()
    c.execute('PRAGMA incremental_vacuum'+('' if full else f'({int(pages)})')).fetchall()
    return list(c.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone())


def show(c,a):
    if '@' in a.entry:
        fid,span=a.entry.split('@',1);off,length=map(int,span.split(':',1))
        row=c.execute('SELECT * FROM indexed_files WHERE file_id=?',(int(fid),)).fetchone()
        if row is None or off<0 or length<1 or off+length>(row['indexed_offset'] if row['engine']=='dsh' else row['last_size']):
            raise ValueError('invalid source pointer')
        r={**dict(row), 'entry_id':None,'byte_offset':off,'byte_len':length,
           'full_offset':None,'full_len':None,'step_index':'','line_no':None,'role':'','tool_name':'','ts':''}
        indexed=c.execute(SELECT+' WHERE f.file_id=? AND e.byte_offset=? AND e.byte_len=?',(int(fid),off,length)).fetchone()
        if indexed is not None:r=indexed
    elif ':' in a.entry:
        cid,step=a.entry.rsplit(':',1)
        rows=c.execute(SELECT+' WHERE f.conversation_id=? AND e.step_index=?',(cid,step)).fetchall()
        if len(rows)!=1:
            raise ValueError(f'{len(rows)} entries for conversation:step; select a unique entry_id')
        r=rows[0]
    else:
        r=c.execute(SELECT+' WHERE e.entry_id=?',(int(a.entry),)).fetchone()
    if r is None:
        raise ValueError('entry not found (source may have been removed/rebuilt)')
    if not external_visible(a):
        source=c.execute('SELECT * FROM indexed_files WHERE file_id=?',(r['file_id'],)).fetchone()
        if source and (source['origin']=='local_external' if version(c)>=5 else not source['platform']):
            raise ValueError('entry not found')
    if getattr(a,'output',False):
        r=dict(r)
        if r.get('output_offset') is None:raise ValueError('this entry has no paired tool return yet')
        r.update(byte_offset=r['output_offset'],byte_len=r['output_len'],step_index=r.get('output_step',''),
                 full_offset=r.get('output_full_offset'),full_len=r.get('output_full_len'))
    if r['engine']=='opencode':
        value=read_entry(r)
        if a.field:
            for key in a.field.split('.'):
                value=value[int(key)] if isinstance(value,list) else value[key]
        print(json.dumps(value,ensure_ascii=False,indent=2))
        return
    p,off,length=entry_location(r,full=a.full)
    if a.full and not a.raw and r['engine']=='agy' and r['role']=='user':
        # --raw remains a byte-exact export; --full recovers the complete
        # original user input, not the CLI's possibly truncated full export.
        value=read_entry(r,full=True)
        if a.field:
            for key in a.field.split('.'):
                value=value[int(key)] if isinstance(value,list) else value[key]
        print(json.dumps(value,ensure_ascii=False))
        return
    if r['engine']=='dsh':
        with _legacy_module("sources").logical_stream(p,'dsh') as f:
            raw=_legacy_module("sources").read_span(f,off,length)
        from io import BytesIO
        source=BytesIO(raw);off=0
    else:
        source=p.open('rb')
    with source as f:
        if a.field:
            off,length=json_pointer.locate(f,off,length,a.field)
        if a.raw or a.full:
            f.seek(off)
            while length:
                b=f.read(min(length,65536))
                if not b:
                    raise ValueError('unexpected EOF')
                sys.stdout.buffer.write(b);length-=len(b)
            if a.field:sys.stdout.buffer.write(b'\n')
            return
        if a.field:
            v=json_pointer.preview(f,off,length)
        else:
            v=dict(entry_id=r['entry_id'],path=r['path'],line_no=r['line_no'],byte_offset=r['byte_offset'],
                   byte_len=length,role=r['role'],tool=r['tool_name'],ts=r['ts'],step=r['step_index'])
            paths=['type','content','error','truncated_fields'] if r['engine']=='agy' else ['payload.type','payload.role','payload.content','payload.input','payload.arguments','payload.output']
            for field in paths:
                try:
                    at,n=json_pointer.locate(f,off,length,field)
                    v[field]=json_pointer.preview(f,at,n)
                except (KeyError,ValueError):
                    pass
            if not any(k in v for k in paths):
                v['source_preview']=json_pointer.preview(f,off,length) if length<6400 else dict(raw_json_value_preview=f'{length} bytes; use --raw')
    print(json.dumps(v,ensure_ascii=False,indent=2))


def thread_key(r):
    return r['session_id'] or r['conversation_id']


@lru_cache(maxsize=1)
def _io_policy():
    return _legacy_module("projector").ProjectionPolicy.build('io')


def io_text(r,raw=None,agy_connection=None):
    if 'preview' in r.keys() and raw is None:
        return r['preview'] or ''
    if raw is None:entry_location(r)
    e=_legacy_module("projector").event_at(r,_io_policy(),raw=raw,agy_connection=agy_connection)
    item=_legacy_module("projector").project(e,_io_policy()) if e else None
    text=item['text'] if item else ''
    if text.strip()=='[[cortex:no-reply]]':return ''
    return text


def thread_view_command(sid,cid,excerpts):
    """Jump to the newest matched entry instead of the session tail."""
    target='--session '+shlex.quote(sid) if sid else shlex.quote(cid)
    hit=max((e for e in excerpts if e.get('entry_id')),key=lambda e:e['ts'],default=None)
    if hit:return f"trace-view {target} --preset io --around {hit['entry_id']} --context 2"
    return f"trace-view {target} --preset io --tail 20"


def io_scan(rows):
    """Read scoped I/O pointers with one stream (and AGY read connection) per file."""
    from azimuthd.tools.process.agy_native_input import database_for
    for path,group in groupby(rows,key=lambda r:r['path']):
        first=next(group);engine=first['engine']
        remaining=chain((first,),group)
        if engine=='opencode':
            for row in remaining:
                try:
                    event=_legacy_module("opencode_source").event_at(row,_io_policy())
                    projected=_legacy_module("projector").project(event,_io_policy()) if event else None
                    yield row,projected['text'] if projected else ''
                except (OSError,ValueError,sqlite3.Error):
                    yield row,None
            continue
        current=None
        try:
            entry_location(first)
            with ExitStack() as stack:
                source=stack.enter_context(_legacy_module("sources").logical_stream(path,engine))
                full=None;agy_db=None
                if engine=='agy':
                    db=database_for(path)
                    if db and db.is_file():
                        agy_db=stack.enter_context(closing(sqlite3.connect(db.resolve().as_uri()+'?mode=ro',uri=True)))
                pos=0;prior=None;raw=None
                for row in remaining:
                    current=row
                    stream=source;off,n=row['byte_offset'],row['byte_len']
                    if engine=='agy' and row['full_offset'] is not None:
                        if full is None:
                            full=stack.enter_context(Path(path).with_name('transcript_full.jsonl').open('rb'))
                        stream=full;off,n=row['full_offset'],row['full_len']
                    if prior!=(stream,off,n):
                        raw=_legacy_module("sources").read_span(stream,off-pos if engine=='dsh' else off,n)
                        pos=off+n;prior=(stream,off,n)
                    yield row,io_text(row,raw,agy_db)
                    current=None
        except (OSError,ValueError,sqlite3.Error):
            if current is not None:yield current,None
            for row in remaining:yield row,None


def ascii_boundary(query):
    if re.fullmatch(r'[A-Za-z0-9_]{1,16}', query):
        return re.compile(r'(?<![A-Za-z0-9_])'+re.escape(query)+r'(?![A-Za-z0-9_])', re.I | re.ASCII)
    return None


def short_text(text, budget):
    """Trim visual previews by UTF-8 bytes without splitting a character."""
    raw=' '.join(text.split()).encode('utf-8')
    return raw.decode() if len(raw)<=budget else raw[:budget-3].decode('utf-8','ignore')+'…'


def threads(c,a):
    """FTS pointers -> discussion cards; short terms stream only I/O pointers."""
    if version(c)>=5 and not a.source_scan:
        from .trace_rank import search
        return search(c,a,sys.modules[__name__],thread_mode=True)
    start=time.monotonic();clauses,params=where(a)
    clauses.append("e.role IN ('user','assistant','final') AND e.entry_type!='commentary'")
    if not classifiers_visible(a):clauses.append("f.session_kind!='offline_classifier'")
    scan=bool(a.source_scan or a.query and len(a.query)<3)
    if a.query and not scan:
        clauses.append('e.entry_id IN (SELECT rowid FROM trace_fts WHERE trace_fts MATCH ?)')
        params.append(fts_match(a.query,getattr(a,'_any_term',False)))
    groups={};stale=0;source_bytes=0
    boundary=ascii_boundary(a.query)
    # Read the I/O pointers of the FTS candidates only. Keep the trigram's
    # substring recall, but prefer a standalone term (especially in the question).
    sql=THREAD_SELECT+' WHERE '+' AND '.join(clauses)+' ORDER BY f.file_id,e.byte_offset,e.item_index'
    def remember(g,row,txt,rank):
        kind='user' if row['role']=='user' else 'final'
        g['rank']=max(g['rank'],rank)
        order=(rank,row['ts'],row['entry_id'])
        prior=g['representatives'].get(kind)
        if not prior or order>prior[0]:
            g['representatives'][kind]=(order,dict(row),txt)

    def record(row,txt,rank=0):
        key=thread_key(row)
        g=groups.setdefault(key,dict(count=0,max_hit_ts=row['ts'],meta=dict(row),rank=0,representatives={}))
        if (row['ts'],row['entry_id'])>(g['max_hit_ts'],g['meta']['entry_id']):
            g['max_hit_ts']=row['ts'];g['meta']=dict(row)
        g['count']+=1
        remember(g,row,txt,rank)

    if boundary and not scan:
        # User whole-word matches are strictly above answer-only matches.
        # Do not decompress native answer logs if those already fill the page.
        deferred=[]
        def users():
            for row in c.execute(sql,params):
                if row['role']=='user':yield row
                else:deferred.append(row)
        for row,txt in io_scan(users()):
            record(row,txt,2 if txt and boundary.search(txt) else 0)
        need_answer_rank=sum(g['rank']==2 for g in groups.values())<a.limit
        if need_answer_rank:
            for row,txt in io_scan(iter(deferred)):
                record(row,txt,1 if txt and boundary.search(txt) else 0)
        else:
            for row in deferred:record(row,None)
            top={key for key,_ in sorted(groups.items(),key=lambda kv:(kv[1]['rank'],kv[1]['max_hit_ts']),
                                         reverse=True)[:a.limit]}
            for row,txt in io_scan(row for row in deferred if thread_key(row) in top):
                if txt and boundary.search(txt):remember(groups[thread_key(row)],row,txt,1)
    else:
        rows=c.execute(sql,params)
        for row,txt in io_scan(rows) if scan else ((row,None) for row in rows):
            if scan:
                if txt is None:stale+=1;continue
                source_bytes+=row['byte_len']
                if a.query.casefold() not in txt.casefold():continue
            rank=(2 if row['role']=='user' else 1) if boundary and txt and boundary.search(txt) else 0
            record(row,txt,rank)
    cards=[];expanded=[];expand_left=getattr(a,'expand',0) or 0
    for key,g in sorted(groups.items(),key=lambda kv:(kv[1]['rank'],kv[1]['max_hit_ts']),reverse=True)[:a.limit]:
        meta=g['meta'];cond='f.session_id=?' if meta['session_id'] else "f.conversation_id=? AND COALESCE(f.session_id,'')=''"
        bounds=c.execute('SELECT min(e.ts),max(e.ts) FROM trace_entries e JOIN indexed_files f USING(file_id) WHERE '+cond,(key,)).fetchone()
        final=None
        def summary(row,cap):
            nonlocal stale
            if row is None:return ''
            try:return ' '.join(io_text(row).split())[:cap]
            except (OSError,ValueError):stale+=1;return '[source changed; sync and retry]'
        first_id,first=next(((row['entry_id'],text) for row in c.execute(
            THREAD_SELECT+' WHERE '+cond+" AND e.role='user' ORDER BY e.ts,e.entry_id",(key,))
            if (text:=summary(row,140))), (None,''))
        for candidate in c.execute(THREAD_SELECT+' WHERE '+cond+" AND (e.entry_type='final' OR e.role='final') ORDER BY e.ts DESC,e.entry_id DESC",(key,)):
            if summary(candidate,160):final=candidate;break
        excerpts=[]
        hit_rows=sorted(g['representatives'].values(),key=lambda ex:ex[0],reverse=True)
        # Same chronological key as trace-view. Read only I/O pointers in this thread
        # to identify the preceding user input, not full sessions or tool output.
        io_rows=list(c.execute(THREAD_SELECT+' WHERE '+cond+
            " AND e.role IN ('user','assistant','final') AND e.entry_type!='commentary'"
            ' ORDER BY e.ts,e.byte_offset,e.item_index,f.conversation_id,e.entry_id',(key,)))
        turn=0;turns={}
        for io in io_rows:
            if io['role']=='user':turn+=1
            turns[io['entry_id']]=turn
        for order,row,txt in hit_rows:
            try:txt=io_text(row) if txt is None else txt
            except (OSError,ValueError):stale+=1;continue
            excerpts.append(dict(entry_id=row['entry_id'],role='user' if row['role']=='user' else 'final',ts=row['ts'],
                turn=turns.get(row['entry_id']),text=' '.join(snippet(txt,a.query).split())))
        selected=set()
        for hit in excerpts:
            t=hit['turn']
            if t is None or t in selected or not expand_left:continue
            selected.add(t);expand_left-=1
            turn_rows=[io for io in io_rows if turns[io['entry_id']]==t]
            question=next((io for io in turn_rows if io['role']=='user'),None)
            answer=next((text for io in reversed(turn_rows)
                         if io['role'] in ('assistant','final') and (text:=summary(io,900))), '')
            expanded.append(dict(thread_key=key,turn=t,entry_id=hit['entry_id'],
                question=summary(question,600),answer=answer))
        latest=None
        if final and final['entry_id'] not in [r['entry_id'] for r in excerpts]:
            latest=dict(entry_id=final['entry_id'],text=summary(final,160),ts=final['ts'])
        sid=meta['session_id'];cid=meta['conversation_id']
        cards.append(dict(thread_key=key,session_id=sid,thread_ts=meta['thread_ts'],conversation_id=cid,
            profile=meta['profile'],channel_id=meta['channel_id'],min_ts=bounds[0],max_ts=bounds[1],
            max_hit_ts=g['max_hit_ts'],hit_count=g['count'],first_user=first,first_user_entry_id=first_id,
            matched_excerpts=excerpts,latest_final=latest,
            view_command=thread_view_command(sid,cid,excerpts),
            turns_command='trace-view '+('--session '+shlex.quote(sid) if sid else shlex.quote(cid))+' --preset io --turns'))
    return dict(query=a.query,scope=scope(a) or {'default':'all IM workspaces'},total=len(groups),threads=cards,expanded=expanded,
        short_query_scan=bool(a.query and len(a.query)<3),source_scan=scan,source_bytes_read=source_bytes,stale=stale,
        search_seconds=round(time.monotonic()-start,6),coverage='I/O only; FTS projection sampling for 3+ chars, full I/O pointer scan for short terms/--source-scan')


def print_threads(result):
    print(f"{result['total']} threads; {freshness_label(result)}; {result['total_seconds']}s")
    for card in result['threads']:
        key=card['session_id'] or card['conversation_id']
        print(f"\n{key} | {card['max_hit_ts'][:19]} | hits={card['hit_count']}")
        excerpts=card['matched_excerpts']
        first=card['first_user']
        if first and not any(ex['entry_id']==card['first_user_entry_id'] for ex in excerpts):
            print('  首问: '+short_text(first,120))
        for ex in excerpts:
            turn=f"T{ex['turn']}" if ex['turn'] is not None else 'T?'
            print(f"  {turn} #{ex['entry_id']} [{ex['role']}] {short_text(ex['text'],175)}")
    if result['threads']:
        print("回放：trace-view SESSION --preset io --turn N（或 --around ENTRY_ID）")
    for ex in result['expanded']:
        print(f"\n{ex['thread_key']} T{ex['turn']} (#{ex['entry_id']})")
        if ex['question']:print('  Q: '+short_text(ex['question'],600))
        if ex['answer']:print('  A: '+short_text(ex['answer'],900))
    if result.get('fallback'):
        fb=result['fallback'];print(f"note: exact phrase matched 0; showing threads matching any of {fb['terms']}"+(f" (terms <3 chars skipped: {fb['skipped_short_terms']})" if fb['skipped_short_terms'] else ''))
    print(result['coverage'])


def mark_full_sync(c,a):
    if a.all and not any((scope(a),a.source_root,a.agy_root,getattr(a,'dsh_root',None),Path(a.core)!=CORE)):
        c.execute("INSERT OR REPLACE INTO settings VALUES('last_full_sync',?)",(str(time.time()),))
        c.commit()


def index_freshness(c):
    row=c.execute("SELECT value FROM settings WHERE key='last_full_sync'").fetchone()
    # Existing generations have no watermark until their first refreshed sync.
    last=float(row[0]) if row else None
    return dict(age_seconds=round(max(0,time.time()-last)) if last is not None else None)


def freshness_label(result):
    info=result['index_freshness']
    age=info['age_seconds']
    return ('index age unknown' if age is None else
            f'index refreshed {age}s ago'+(' (stale)' if age>=REFRESH_SECONDS else '')) + (
            '; refresh queued' if info.get('refresh_queued') else '')


def main(argv=None, *, _legacy_reader=False):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db',default=os.environ.get('TRACE_SEARCH_DB'),
                   help='QA database (default: <data_dir>/history/qa.sqlite3)' if not _legacy_reader
                   else 'explicit legacy index path')
    p.add_argument('--include-archived', action='store_true', help=argparse.SUPPRESS)
    p.add_argument('--maintenance-pages',type=int,default=64,
                   help='incremental merge/vacuum work per sync/query; gc always fully compacts'
                   if _legacy_reader else argparse.SUPPRESS)
    sub=p.add_subparsers(dest='command',required=True)
    for name in ('sync','query','threads','by-file','show','stats','gc'):
        desc = 'Cross-workspace IM thread cards (default scope=all IM)' if name == 'threads' else None
        if not _legacy_reader:
            desc = {
                'sync': 'retired; use azimuth-history project or import',
                'gc': 'retired; no separate native index to compact',
                'by-file': 'retired; use trace-view --preset cli for recent local tool activity',
            }.get(name, desc)
        sp=sub.add_parser(name,help=desc)
        if name in ('sync','query','threads','by-file','gc'):
            sp.add_argument('--all',action='store_true',help='explicit cross-scope search/sync')
            for k in ('workspace','profile','channel','conversation','engine'):
                sp.add_argument('--'+k,choices=('codex','agy','dsh','claude','opencode') if k=='engine' else None)
            for name_, help_, repeat in (
                ('source-root', 'Codex home containing sessions/ (repeatable)', True),
                ('agy-root', 'override default AGY brain roots', False),
                ('claude-root', 'override Claude Code projects directory', False),
                ('dsh-root', 'override default DSH sessions roots', False),
                ('opencode-db', 'additional OpenCode opencode.db (repeatable)', True),
                ('exclude-root', 'exclude source directory (repeatable)', True),
            ):
                sp.add_argument('--'+name_, action='append' if repeat else 'store',
                                help=help_ if _legacy_reader else argparse.SUPPRESS)
            sp.add_argument('--core')
            sp.add_argument('--include-classifiers',action='store_true',
                            help=None if _legacy_reader else argparse.SUPPRESS)
        if name in ('query','threads','by-file'):
            sp.add_argument('--include-archived', action='store_true', help=argparse.SUPPRESS)
            sp.add_argument('--human-only', action='store_true')
            sp.add_argument('--scope', choices=('owner_private','restricted'))
            if name=='by-file':
                sp.add_argument('file',help='repository-relative or absolute file path')
                sp.set_defaults(query='',expand=0)
            else:
                sp.add_argument('query',nargs='?',default='')
                sp.add_argument('--file',help='restrict to sessions which read or edited this file'
                                if _legacy_reader else argparse.SUPPRESS)
            sp.add_argument('--repo',help='repository root or path within it')
            sp.add_argument('--origin',choices=('core_im','attached_surface','local_external'))
            sp.add_argument('--private-only',action='store_true')
            sp.add_argument('--sort',choices=('relevance','recent'),default='relevance')
            sp.add_argument('--half-life-days',type=float,default=30,help='relevance recency half-life (default 30 days)')
            for k in ('role','tool','since','until'):
                sp.add_argument('--'+k,help=argparse.SUPPRESS if k=='tool' and not _legacy_reader else None)
            sp.add_argument('--owner-only',action='store_true',help='restrict to verified owner user inputs')
            sp.add_argument('--input-source',choices=('user','c2c','provider'),help='filter user inputs by envelope source')
            sp.add_argument('--limit',type=int,default=10)
            if not _legacy_reader:
                sp.add_argument('--max-tokens',type=int,help='legacy name for a UTF-8 output byte budget')
            refresh=sp.add_mutually_exclusive_group()
            refresh.add_argument('--sync',action='store_true',
                                 help='project retained Core history before reading' if not _legacy_reader
                                 else 'synchronize the selected scope before reading')
            refresh.add_argument('--no-sync',action='store_true',help='read the existing index (default)')
            if name=='threads':
                sp.add_argument('--expand',type=int,nargs='?',const=1,default=0,metavar='N',
                                help='include question and answer for up to N top matching turns (default 1)')
            sp.add_argument('--source-scan',action='store_true',
                            help='scan full logical text including successful tool returns; slower, no 1600-char sampling'
                            if _legacy_reader else argparse.SUPPRESS)
            sp.add_argument('--json',action='store_true')
        if name=='sync':
            sp.add_argument('--background',action='store_true',help=argparse.SUPPRESS)
            sp.add_argument('--rebuild',action='store_true',help='rebuild the selected scope from current source files')
            sp.add_argument('--jobs',type=int,help='full build workers; auto for >64MiB, max 4 by default')
            if _legacy_reader:
                _legacy_module("projector").policy_arguments(sp)
        if name=='show':
            sp.add_argument('entry',help='entry_id or native_conversation:step' if _legacy_reader else 'QA event ID')
            sp.add_argument('--field',help='dot path, e.g. payload.content.0.text' if _legacy_reader else 'QA event field')
            sp.add_argument('--full',action='store_true',help='full JSON/field, AGY full companion if present'
                            if _legacy_reader else 'full QA event as JSON')
            sp.add_argument('--raw',action='store_true',help='stream source JSONL line' if _legacy_reader else argparse.SUPPRESS)
            sp.add_argument('--output',action='store_true',help='read the paired tool return line'
                            if _legacy_reader else argparse.SUPPRESS)
    a=p.parse_args(argv)
    if _legacy_reader and not a.db:
        p.error('legacy index access requires an explicit --db')
    if a.maintenance_pages<1:
        p.error('--maintenance-pages must be >=1')
    if a.command in ('query','threads','by-file') and a.limit<1:
        p.error('--limit must be >=1')
    if getattr(a,'expand',0)<0:p.error('--expand must be >=0')
    if getattr(a,'max_tokens',None) is not None and a.max_tokens<=0:p.error('--max-tokens must be positive')
    start=time.monotonic()
    try:
        if not _legacy_reader:
            from .compat import trace_search
            if a.command in ('query','threads','show','stats','by-file'):
                return trace_search(a)
            raise ValueError('legacy indexing is retired; use azimuth-history project or import')
        if hasattr(a, 'core'):
            a.core = a.core or str(CORE)
        if getattr(a,'channel',None):a.channel=resolve_channel_arg(a.channel,a.db)
        if a.command in ('threads','by-file'):a.all=True
        if a.command=='sync':
            fallback=None
            if Path(a.db).exists():
                with closing(ro(a.db)) as old:fallback=index_policy(old) if version(old)>=2 else None
            desired=_legacy_module("projector").policy_from_args(a,fallback)
            if desired.include_thinking:raise ValueError('include-thinking is a read-time trace-view option, not a persistent index policy')
            atomic=not Path(a.db).exists() or bool(a.all and a.rebuild) or bool(fallback and desired.json()!=fallback.json())
            if atomic and not a.background:
                print(json.dumps(_legacy_module("index_builder").atomic_rebuild(a,sys.modules[__name__],desired),ensure_ascii=False));return 0
            if a.background and atomic:return 0
        searching=a.command in ('query','threads','by-file')
        write=a.command in ('sync','gc') or searching and a.sync
        if not write and not Path(a.db).is_file():
            raise ValueError('index not found; initialize with trace-search sync --all')
        guard=_legacy_module("index_builder").lease(a.db,write=write,nonblocking=(searching and not write or getattr(a,'background',False)))
        guard.__enter__()
        try:
            c=open_index(a.db) if write else ro(a.db)
        except BaseException:
            guard.__exit__(None,None,None)
            raise
        try:
            a._index_version=version(c)
            if a.command=='sync':
                result=sync(c,a)
                result['checkpoint']=reclaim(c,False,a.maintenance_pages) if result['removed_files'] or result['rebuilt_files'] or result.get('input_refreshed_files') or maintenance_pending(c) else list(c.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone())
                result['merge_pending']=maintenance_pending(c)
                mark_full_sync(c,a)
            elif searching:
                report=sync(c,a) if a.sync else None
                if report and (report['removed_files'] or report['rebuilt_files'] or report.get('input_refreshed_files') or maintenance_pending(c)):
                    report['checkpoint']=reclaim(c,False,a.maintenance_pages)
                    report['merge_pending']=maintenance_pending(c)
                if report:mark_full_sync(c,a)
                # One committed generation for candidate hits, cards and watermark
                # while a background SQLite writer is committing new pointers.
                c.execute('BEGIN')
                result=with_term_fallback(threads if a.command in ('threads','by-file') else query,c,a)
                result['sync']=report
                info=result['index_freshness']=index_freshness(c)
                c.rollback()
                result['total_seconds']=round(time.monotonic()-start,6)
                if a.command in ('threads','by-file') and not a.json:
                    print_threads(result);return 0
                if not a.json:
                    print(f"{result['total']} hits; {freshness_label(result)}; scope={json.dumps(result['scope'],ensure_ascii=False)}; search={result['search_seconds']}s; total={result['total_seconds']}s")
                    for r in result['hits']:
                        role_lbl = r.get('speaker') or r['role']
                        print(f"#{r['entry_id']} {r['ts']} {r['profile']}/{r['channel']} {r['conversation']}:{r['step']} {role_lbl} {r['tool']}"+(' [sampled]' if r['sampled'] else ''))
                        print('  '+r['snippet'])
                    if result['facets']:
                        print('facets: '+json.dumps(result['facets'],ensure_ascii=False))
                    if result.get('fallback'):
                        print(f"note: exact phrase matched 0; showing hits for any of {result['fallback']['terms']}")
                    if result['hits']:
                        print('read around a hit: trace-view <conversation> --preset cli --around ENTRY_ID --context 3')
                    if result['short_query_scan']:
                        print('1–2 character query: full logical-source scan (FTS trigram minimum is 3).')
                    elif not result.get('source_scan'):
                        print(result['coverage'])
                    if result.get('excluded_classifier_files'):
                        print(f"default classifier exclusion: {result['excluded_classifier_files']} files; --include-classifiers or explicit --conversation overrides")
                    return 0
            elif a.command=='show':
                show(c,a)
                return 0
            elif a.command=='stats':
                result=stats(c,a.db)
            else:
                c.execute('BEGIN IMMEDIATE')
                n=delete_missing(c,scope(a))
                c.commit()
                checkpoint=reclaim(c)
                result=dict(removed_files=n,checkpoint=checkpoint,**stats(c,a.db))
            print(json.dumps(result,ensure_ascii=False))
        finally:
            c.close()
            guard.__exit__(None,None,None)
    except BlockingIOError:
        if getattr(a,'background',False):return 0
        print('trace-search: index is being published; retry shortly',file=sys.stderr);return 1
    except (OSError,sqlite3.Error,ValueError,KeyError) as e:
        print(f'trace-search: {e}',file=sys.stderr)
        return 1
    return 0


if __name__=='__main__':
    sys.exit(main())
