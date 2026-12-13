"""Best-effort native telemetry for Core turns; never changes rebuild policy."""
import asyncio
import json
import logging
import sys

from .. import paths

log = logging.getLogger(__name__)
EMPTY = dict(native_compaction_count=None, turn_compaction_delta=None,
             turn_peak_input_tokens=None, turn_last_input_tokens=None, source_kind=None)


def supports_history_projection(session):
    """Native histories understood by the shipped retrieval projector."""
    return session.harness in ('codex', 'agy', 'dsh')


def prior_cursor(previous, native_id, engine, root):
    if not previous:
        return None
    data = previous if isinstance(previous, dict) else json.loads(previous['context_decision'] or '{}')
    source = data.get('native_telemetry_source') or {}
    return (data.get('native_telemetry_cursor')
            if source == {'native_id': native_id, 'engine': engine, 'home': str(root)} else None)


def native_home(session):
    from cortex_harness.common import environment
    cfg = session.config
    if session.harness == 'agy':
        # The selected adapter's HOME includes the actual account mirror.
        return paths.resolve_agy_cli_dir({**cfg, 'environment': environment(session)})
    if session.harness == 'dsh':
        return paths.resolve_dsh_home(cfg)
    return paths.resolve_codex_home(cfg)


def missing_codex_rollout(session):
    """Check the configured local Codex home, never a different worker's home."""
    from pathlib import Path
    import re

    native_id = session.native_session_id
    if session.harness != 'codex' or not re.fullmatch(r'[0-9a-fA-F-]{36}', native_id or ''):
        return False
    home = native_home(session)
    if not (home / 'sessions').is_dir() and not any(home.glob('state_*.sqlite')):
        return False
    retrieval = str(paths.service_tools() / 'local-retrieval')
    if Path(retrieval).is_dir() and retrieval not in sys.path:
        sys.path.insert(0, retrieval)
    try:
        from native_compaction import find_native
        find_native('codex', home, native_id)
    except FileNotFoundError:
        return True
    except (ImportError, OSError, ValueError, OverflowError):
        # Leave an indeterminate local lookup to the actual thread/resume guard.
        return False
    return False


def _read(engine, root, native_id, since, cursor, opening):
    retrieval = str(paths.service_tools() / 'local-retrieval')
    if retrieval not in sys.path:
        sys.path.insert(0, retrieval)
    from native_compaction import find_native, read_native
    path, agy_db = find_native(engine, root, native_id)
    metrics, state = read_native(path, engine, since=since, cursor=cursor, agy_db=agy_db, opening=opening)
    metrics['turn_peak_input_tokens'] = metrics.pop('peak_input_tokens')
    metrics['turn_last_input_tokens'] = metrics.pop('last_input_tokens')
    return {**metrics, 'native_telemetry_cursor': state,
            'native_telemetry_source': {'native_id': native_id, 'engine': engine, 'home': str(root)}}


async def observe(session, native_id, since, *, previous=None, opening=None):
    if not native_id or session.harness not in ('codex', 'agy', 'dsh'):
        return dict(EMPTY)
    try:
        home = native_home(session)
        opened = prior_cursor(opening, native_id, session.harness, home)
        cursor = opened if opened is not None else prior_cursor(previous, native_id, session.harness, home)
        # Do not let archived files, a busy SQLite database, or a large cold
        # snapshot delay ordinary Turn delivery indefinitely.
        return await asyncio.wait_for(asyncio.to_thread(
            _read, session.harness, home, native_id, since, cursor, opened is not None), timeout=1)
    except Exception as exc:
        log.debug('native compaction observation unavailable engine=%s error=%s',
                  session.harness, type(exc).__name__)
        return dict(EMPTY)
