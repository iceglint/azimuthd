"""Native identity remains shared with retained peripheral consumers."""
from contextlib import closing
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
import sqlite3
import time
from urllib.parse import quote
from azimuthd.core.edge.ports.platform_registry import behavior


@asynccontextmanager
async def admission(session):
    if not session.config.get('legacy_source') or not session.config.get('legacy_session'):
        yield;return
    path = behavior(session.target.platform, 'legacy_admission_path', session)
    if path is None:
        yield;return
    from azimuthd.core.capabilities.media.media import file_lock
    async with file_lock(path):
        yield


def pid_alive(pid, birth):
    try:
        fields=Path('/proc',str(pid),'stat').read_text().rsplit(')',1)[1].split()
        return fields[0]!='Z' and str(birth)==fields[19]
    except (OSError,TypeError):return False


def before_turn(session):
    """An old live owner finishes first; its last native binding is then reused."""
    if session.config.get('native_binding_authority')=='cortex':return False,session
    if session.config.get('ephemeral'):
        return False,replace(session,native_session_id=None)
    path=session.config.get('legacy_source')
    old=session.config.get('legacy_session')
    if not path or not old:return False,session
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=5)) as db:
        db.row_factory=sqlite3.Row
        return behavior(session.target.platform, 'legacy_before_turn', db, session, old,
                        default=(False, session))


def project(session):
    if session.config.get('ephemeral'):
        return
    path=session.config.get('legacy_source');old=session.config.get('legacy_session')
    if not path or not old or not session.native_session_id:return
    with closing(sqlite3.connect(path,timeout=5)) as db:
        behavior(session.target.platform, 'legacy_project', db, session, old)
        db.commit()


def binding_environment(environment,*,codex_home=None):
    from azimuthd.core.runtime.turns.environment import clean_persisted_environment
    env=clean_persisted_environment(dict(environment or {}),drop_default_path=True)
    home=codex_home or env.get('CODEX_HOME')
    if home:env['CODEX_HOME']=str(home)
    return env,home


def assemble_session(session_id,target,workspace,harness,native_session_id,config,*,existing=None,state_dir=None):
    from azimuthd.core.edge.ports.contracts import Session, CortexError
    config=dict(config)
    if existing is not None:
        if Path(existing.workspace).resolve()!=Path(workspace).resolve():
            raise CortexError('workspace_binding_mismatch',session_id,category='routing')
        workspace=existing.workspace
        old_home=existing.config.get('codex_home');home=config.get('codex_home')
        if old_home and home and Path(old_home).resolve()!=Path(home).resolve():
            raise CortexError('home_binding_mismatch',session_id,category='routing')
    env,home=binding_environment(config.get('environment'),codex_home=config.get('codex_home'))
    if env:config['environment']=env
    if home:config['codex_home']=str(home)
    if state_dir:config.setdefault('artifact_dir',str(Path(state_dir)/'artifacts'/session_id.replace('/','_')))
    return Session(session_id,target,str(workspace),harness,native_session_id,config)
