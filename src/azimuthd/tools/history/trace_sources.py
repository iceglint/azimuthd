"""Shared native location and logical-stream discovery for trace replay and indexing."""
from contextlib import contextmanager
import glob
import json
from pathlib import Path
import re
import subprocess

from azimuthd.tools.process.local_config import data_dir, harness_env, read_config

AGY_BRAIN = '.gemini/antigravity-cli/brain'
AGY_TRACE = '.system_generated/logs/transcript.jsonl'
_DSH_NAME = re.compile(r'session(?:\.v(\d+))?\.jsonl\.zstd')


def _roots(paths):
    return list(dict.fromkeys(Path(p).expanduser().resolve() for p in paths if p))


def configured_sources(engine):
    _, config = read_config()
    values = (config.get('trace_sources') or {}).get(engine, [])
    return [values] if isinstance(values, str) else values


def excluded(path, extra=()):
    _, config = read_config()
    values = (config.get('trace_sources') or {}).get('exclude', [])
    values = [values] if isinstance(values, str) else values
    source = Path(str(path).split('#opencode:', 1)[0]).expanduser().resolve()
    return any(source.is_relative_to(root) for root in _roots([*values, *extra]))


def agy_roots(override=None, identities=()):
    configured = (Path(m['agy_home']).expanduser() / AGY_BRAIN for m in identities if m.get('agy_home'))
    defaults = [override] if override else [Path(harness_env('agy', 'AGY_HOME') or Path.home()) / AGY_BRAIN]
    return _roots([*defaults, *configured, *configured_sources('agy')])


def dsh_roots(override=None, identities=()):
    configured = (Path(m['dsh_home']).expanduser() / 'sessions' for m in identities if m.get('dsh_home'))
    env = harness_env('dsh', 'DSH_HOME')
    defaults = [Path(env) / 'sessions' if env else None, Path.home() / '.dsh/sessions']
    return _roots([*([override] if override else defaults), *configured, *configured_sources('dsh')])


def dsh_latest(paths):
    """A v3/v4 migration can leave both snapshots; each native ID is one source."""
    chosen = {}
    for path in paths:
        m = _DSH_NAME.fullmatch(path.name)
        if m:
            prior = chosen.get(path.parent.name)
            generation = int(m[1] or 0)
            if prior is None or (prior[1].parent == path.parent and generation > prior[0]):
                chosen[path.parent.name] = (generation, path)
    return (path for _, path in chosen.values())


def dsh_paths(roots, cid=None):
    pattern = glob.escape(cid) if cid else '*'
    return dsh_latest(p for root in roots if root.is_dir()
                      for p in sorted(root.glob(f'*/{pattern}/session*.jsonl.zstd')))


@contextmanager
def logical_stream(path, engine):
    if engine != 'dsh':
        with open(path, 'rb') as f:
            yield f
        return
    with subprocess.Popen(['zstd', '-dc', '--', str(path)], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as proc:
        try:
            yield proc.stdout
        finally:
            proc.stdout.close()
            if proc.poll() is None:
                proc.terminate()


def read_span(stream, start, length):
    if start<0 or length<0:
        raise ValueError('invalid logical span')
    if stream.seekable():
        stream.seek(start)
    else:
        while start:
            chunk = stream.read(min(start, 65536))
            if not chunk:
                raise ValueError('logical offset beyond end of source')
            start -= len(chunk)
    data = stream.read(length)
    if len(data) != length:
        raise ValueError('unexpected EOF')
    return data


def codex_roots(extra=(), identities=()):
    return _roots([*extra, *configured_sources('codex'), harness_env('codex', 'CODEX_HOME'), Path.home() / '.codex',
                   *(m.get('native_home') for m in identities)])


def claude_roots(override=None, identities=()):
    if override:
        return _roots([override, *configured_sources('claude')])
    homes = [harness_env('claude', 'CLAUDE_CONFIG_DIR') or Path.home() / '.claude',
             *(m.get('claude_home') for m in identities)]
    return _roots([*(Path(h) / 'projects' for h in homes if h), *configured_sources('claude')])


def claude_paths(roots, cid=None):
    return (p for root in roots for p in sorted(root.glob(
        '*/' + (glob.escape(cid) if cid else '*') + '.jsonl')))


def infer_engine(path):
    if path.name.startswith('transcript'):
        return 'agy'
    if path.name.endswith('.jsonl.zstd'):
        return 'dsh'
    with path.open('rb') as stream:
        for line in stream:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if isinstance(row, dict) and ('sessionId' in row or 'isSidechain' in row):
                return 'claude'
            if isinstance(row, dict) and row.get('type') in ('session_meta', 'response_item'):
                break
    return 'codex'


def opencode_databases(extra=(), identities=(), core=None):
    """Discover desktop and managed Profiles using the same source paths for replay."""
    from azimuthd.tools.history.opencode_source import database_paths

    _, config = read_config()
    options = (config.get('harnesses') or {}).get('opencode') or {}
    profiles = [options.get('profile_dir'), config.get('opencode_profile_dir'),
                data_dir() / 'opencode-profile']
    if core:
        profiles.append(Path(core).resolve().parent / 'opencode-profile')
    paths = [*extra, *configured_sources('opencode')]
    for identity in identities:
        profiles.append(identity.get('opencode_profile_dir'))
        if identity.get('opencode_data_home'):
            paths.append(Path(identity['opencode_data_home']) / 'opencode/opencode.db')
        if identity.get('state_dir'):
            profiles.append(Path(identity['state_dir']) / 'opencode-profile')
    paths.extend(profile / 'data/opencode/opencode.db' for profile in _roots(profiles))
    return database_paths(paths)
