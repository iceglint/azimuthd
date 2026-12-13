"""Transactional migration of persisted implementation selectors after package moves.

Only import-selector fields change. Rollback keeps a small in-memory field receipt,
not a copy of route/session documents, and preserves unrelated concurrent updates.
"""
# Retire in v0.8.0 when persisted selector values have been converted on supported installations.
from contextlib import contextmanager,closing
from importlib.resources import files
import fcntl,json,os,sqlite3,stat,tempfile
from pathlib import Path

FIELDS={'backend','registry_backend','factory','binding_factory','inbound_control_handler',
        'context_provider','context_consumer','turn_executor','voice_recorder','voice_cache_reader','control_presenter','goal_provider','entrypoint'}
ABSENT=object()
SELECTORS={'cortex_slack.transport_service:slack':'cortex_slack.ingress:run',
           'cortex_slack.learning.profile_preferences':'cortex_plugins.preferences.profiles',
           'cortex_slack.preference_context':'cortex_plugins.preferences.profiles',
           'cortex_qq.transport_service:qq':'cortex_qq.ingress:run',
           'cortex.intake:run':'cortex.ingress.service:run'}


def patches(value,moves,path=()):
    result=[]
    if isinstance(value,dict):
        # Live ephemeral sessions still need a presenter, but the deliberately
        # compacted history-only stub must not regain execution configuration.
        platform=(value.get('target') or {}).get('platform') if isinstance(value.get('target'),dict) else None
        cfg=value.get('config')
        if (platform in ('slack','qq') and isinstance(cfg,dict) and not cfg.get('compacted')
                and 'control_presenter' not in cfg and 'inbound_control_handler' not in cfg):
            result.append((path+('config','control_presenter'),ABSENT,'cortex_'+platform+'.commands:present'))
        for key,item in value.items():
            location=path+(key,)
            if key=='inbound_control_handler' and item in ('cortex_slack.commands:handle','cortex_slack.adapter.commands:handle'):
                result.append((location,item,ABSENT))
                if 'control_presenter' not in value:result.append((path+('control_presenter',),ABSENT,'cortex_slack.commands:present'))
                continue
            if key=='turn_executor' and item=='cortex_slack.goals:GoalExecutor':
                result.append((location,item,'cortex.goals:GoalExecutor'))
                if 'goal_provider' not in value:result.append((path+('goal_provider',),ABSENT,'cortex_slack.goals:GoalPolicy'))
                continue
            if key in FIELDS and isinstance(item,str):
                module,sep,symbol=item.partition(':')
                if item in SELECTORS:result.append((location,item,SELECTORS[item]))
                elif module in moves:
                    moved=moves[module]
                    result.append((location,item,SELECTORS.get(moved,moved)+(sep+symbol if sep else '')))
            elif isinstance(item,(dict,list)):result.extend(patches(item,moves,location))
    elif isinstance(value,list):
        for index,item in enumerate(value):result.extend(patches(item,moves,path+(index,)))
    return result


def apply(value,changes,*,reverse=False):
    changed=0
    for path,old,new in changes:
        parent=value
        try:
            for key in path[:-1]:parent=parent[key]
            before,after=(new,old) if reverse else (old,new)
            current=parent.get(path[-1],ABSENT) if isinstance(parent,dict) else parent[path[-1]]
            if current==before:
                if after is ABSENT:parent.pop(path[-1],None)
                else:parent[path[-1]]=after
                changed+=1
        except (KeyError,IndexError,TypeError):continue
    return changed


@contextmanager
def locked(path):
    with path.with_suffix('.lock').open('a+') as stream:
        fcntl.flock(stream.fileno(),fcntl.LOCK_EX)
        yield


def write(path,value):
    metadata=path.stat()
    if metadata.st_uid!=os.geteuid():raise PermissionError('configuration migration requires its service owner')
    fd,name=tempfile.mkstemp(prefix='.'+path.name,dir=path.parent)
    try:
        with os.fdopen(fd,'w') as stream:
            json.dump(value,stream,ensure_ascii=False,indent=2);stream.write('\n');stream.flush()
            os.fchown(stream.fileno(),metadata.st_uid,metadata.st_gid);os.fchmod(stream.fileno(),stat.S_IMODE(metadata.st_mode));os.fsync(stream.fileno())
        os.replace(name,path)
    finally:Path(name).unlink(missing_ok=True)


class Migration:
    def __init__(self):self.documents=[];self.sessions=[];self.database=None
    def rollback(self):
        for path,changes in reversed(self.documents):
            with locked(path):
                value=json.loads(path.read_text())
                if apply(value,changes,reverse=True):write(path,value)
        if self.sessions:
            with closing(sqlite3.connect(self.database)) as db,db:
                db.execute('BEGIN IMMEDIATE')
                for sid,changes in self.sessions:
                    row=db.execute('SELECT data FROM sessions WHERE session_id=?',(sid,)).fetchone()
                    if not row:continue
                    value=json.loads(row[0])
                    if apply(value,changes,reverse=True):db.execute('UPDATE sessions SET data=? WHERE session_id=?',(json.dumps(value,ensure_ascii=False),sid))
    def summary(self):return {'documents':len(self.documents),'sessions':len(self.sessions)}


def _session_candidates(database, moves):
    # Every deployment runs migration discovery, even after all selectors have
    # converged. Scan outside of the writer and finish this snapshot before
    # attempting any row updates. Keep only IDs, not a second copy of the ledger.
    with closing(sqlite3.connect(database.resolve().as_uri()+'?mode=ro', uri=True, timeout=20)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='sessions'").fetchone():
            return []
        return [sid for sid,raw in db.execute('SELECT session_id,data FROM sessions')
                if patches(json.loads(raw),moves)]


def migrate(config,*,config_path=None):
    moves=json.loads(files('cortex.runtime').joinpath('selector_moves.json').read_text())
    migration=Migration()
    candidates=[config_path,config.get('routes_file') or Path(config['state_dir'])/'routes.json']
    candidates.extend(v.get('config_file') or v.get('legacy_config') for v in config.get('providers',{}).values())
    try:
        for path in dict.fromkeys(Path(p) for p in candidates if p):
            if not path.is_file():continue
            with locked(path):
                value=json.loads(path.read_text());changes=patches(value,moves)
                if changes:
                    apply(value,changes);write(path,value);migration.documents.append((path,changes))
        database=Path(config.get('db_path') or Path(config['state_dir'])/'core.sqlite3')
        if database.is_file():
            migration.database=database
            candidates=_session_candidates(database,moves)
            if candidates:
                changed=[]
                with closing(sqlite3.connect(database,timeout=20)) as db,db:
                    db.execute('BEGIN IMMEDIATE')
                    for sid in candidates:
                        # A running host may have updated or compacted this row
                        # after discovery. Recompute from the current value.
                        row=db.execute('SELECT data FROM sessions WHERE session_id=?',(sid,)).fetchone()
                        if not row:continue
                        value=json.loads(row[0]);changes=patches(value,moves)
                        if not changes:continue
                        apply(value,changes)
                        db.execute('UPDATE sessions SET data=? WHERE session_id=?',(json.dumps(value,ensure_ascii=False),sid))
                        changed.append((sid,changes))
                migration.sessions=changed
        return migration
    except BaseException:migration.rollback();raise
