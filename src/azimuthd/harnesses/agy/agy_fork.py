"""Unattended native AGY /fork and exact cut on the independently owned child."""
import asyncio
from contextlib import closing
from fcntl import ioctl
import json
import os
from pathlib import Path
import pty
import select
import sqlite3
import struct
import subprocess
import termios
from tempfile import TemporaryDirectory
import time
from uuid import UUID

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.harnesses.agy.agy_background import blob, fields, public_response
from azimuthd.harnesses.agy.agy_launch import acp_command, launch_environment
from azimuthd.harnesses.common.common import MARKER, environment


def _fail(code, *, retryable=False):
    raise CortexError(code, category='harness', retryable=retryable)


def _read(path):
    return closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5))


def _varint(value):
    out = bytearray()
    while value > 127:
        out.append((value & 127) | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def _updated_field(payload, number, wire, replacement):
    """Preserve unknown protobuf fields; replace one known scalar only."""
    result = bytearray()
    changed = 0
    for n, w, value in fields(payload):
        result.extend(_varint(n << 3 | w))
        if n == number and w == wire:
            value = replacement
            changed += 1
        if w == 0:
            result.extend(_varint(value))
        else:
            if w == 2:
                result.extend(_varint(len(value)))
            result.extend(value)
    if changed != 1:
        _fail('fork_agy_native_field_ambiguous')
    return bytes(result)


def _user_text(payload):
    return blob(blob(payload, 19), 2).decode('utf-8')


def _at(rows, point):
    found = []
    anchored = False
    targets = set(point.get('turn_input_ids') or ())
    for idx, kind, status, fmt, payload in rows:
        if fmt not in (0, None):
            _fail('fork_agy_native_step_format_unknown')
        if kind == 14:
            text = _user_text(payload)
            markers = list(MARKER.finditer(text))
            anchored = any(m[1] in targets for m in markers)
            if point.get('input_id'):
                picks = [i for i,m in enumerate(markers) if m[1] == point['input_id']]
                if len(picks) > 1:
                    _fail('fork_native_point_ambiguous')
                if picks:
                    replacement = payload
                    if picks[0] + 1 < len(markers):
                        cut = markers[picks[0]+1].start()
                        if text[cut-2:cut] != '\n\n' or '<USER_REQUEST>' in text:
                            _fail('fork_input_not_separable')
                        nested = _updated_field(blob(payload, 19), 2, 2, text[:cut-2].encode())
                        replacement = _updated_field(payload, 19, 2, nested)
                    found.append((idx, status, payload, replacement))
        elif kind == 15 and not point.get('input_id') and anchored:
            if point.get('step_index') is not None and idx != point['step_index']:
                continue
            if public_response(payload).lstrip('\r\n').rstrip() == point.get('assistant_text'):
                found.append((idx, status, payload, payload))
    if len(found) != 1:
        _fail('fork_native_point_ambiguous' if found else 'fork_native_point_unconfirmed', retryable=not found)
    idx, status, original, replacement = found[0]
    if status != 3:
        _fail('fork_native_point_unconfirmed', retryable=True)
    return idx, original, replacement


def parent_reference(path, parent):
    try:
        with _read(path) as db:
            return next(((idx, value) for idx,value in db.execute('SELECT idx,data FROM parent_references')
                         if blob(value, 6) == parent.encode()), None)
    except (OSError, ValueError, sqlite3.Error):
        return None


def native_fork(executable, env, cwd, parent, directory, model, *, timeout=30, settings=None):
    """Own one PTY subprocess. Discover the child by native parent reference."""
    previous = set(directory.glob('*.db'))
    cwd = str(cwd)
    trusted = list(dict.fromkeys((cwd, str(Path(cwd).resolve()))))
    settings = json.dumps({**(settings or {}), 'trustedWorkspaces': trusted})
    args = [executable, '--conversation', parent, '--model', model, '--settings', settings]
    master, slave = pty.openpty()
    process = None
    try:
        ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 35, 150, 0, 0))
        process = subprocess.Popen(args, cwd=cwd, stdin=slave, stdout=slave, stderr=slave,
                                   env={**env, 'TERM':'xterm-256color'}, start_new_session=True)
        os.close(slave)
        slave = None
        deadline = time.monotonic() + timeout
        attempted = False
        output = b''
        while process.poll() is None and time.monotonic() < deadline:
            if select.select([master], [], [], .1)[0]:
                try:
                    output = (output + os.read(master, 65536))[-32768:]
                except OSError:
                    break
            if not attempted and b'? for shortcuts' in output:
                os.write(master, b'/fork\r')
                attempted = True
            if attempted:
                children = [p for p in set(directory.glob('*.db'))-previous if parent_reference(p,parent)]
                if len(children) > 1:
                    _fail('fork_agy_native_child_ambiguous')
                if children:
                    os.write(master, b'/exit\r')
                    return children[0]
        _fail('fork_agy_native_child_unconfirmed')
    finally:
        os.close(master)
        if slave is not None:
            os.close(slave)
        if process is not None and process.poll() is None:
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def trim_child(child, parent, anchor, lease_values):
    """Operate only on the real, newly forked native ID before publishing it."""
    boundary, original, replacement = anchor
    reference = parent_reference(child, parent)
    if reference is None or child.stem == parent:
        _fail('fork_agy_native_identity_mismatch')
    with closing(sqlite3.connect(child, timeout=5)) as db, db:
        entry = db.execute('SELECT step_payload FROM steps WHERE idx=?', (boundary,)).fetchone()
        if not entry or entry[0] != original:
            _fail('fork_agy_native_boundary_changed')
        idx, lineage = reference
        lineage = _updated_field(lineage, 5, 0, boundary+1)
        db.execute('DELETE FROM steps WHERE idx>?', (boundary,))
        db.execute('UPDATE steps SET step_payload=? WHERE idx=?', (replacement, boundary))
        db.execute('UPDATE parent_references SET data=? WHERE idx=?', (lineage, idx))
        # Forked generations, schedules and executor recovery must not resume
        # the parent's work; live settings are supplied by the child's ACP.
        for table in ('gen_metadata','executor_metadata','battle_mode_infos'):
            db.execute('DELETE FROM ' + table)
        for table in ('steps','trajectory_metadata_blob','parent_references'):
            columns = [c[1] for c in db.execute('PRAGMA table_info(' + table + ')') if c[2].upper()=='BLOB']
            for column in columns:
                for rowid, value in db.execute(f'SELECT rowid,{column} FROM {table} WHERE {column} IS NOT NULL'):
                    changed = value
                    for token in lease_values:
                        raw = token.encode()
                        if raw:
                            changed = changed.replace(raw,b'~'*len(raw))
                    if changed != value:
                        db.execute(f'UPDATE {table} SET {column}=? WHERE rowid=?', (changed,rowid))


def _fork(session, point, leases, env):
    cfg = session.config
    parent = str(UUID(session.native_session_id))
    directory = Path(env.get('HOME', str(Path.home()))) / '.gemini' / 'antigravity-cli' / 'conversations'
    executable = cfg.get('agy_executable') or 'agy'
    from azimuthd.harnesses.agy.gemini_api import PROVIDER, legacy_settings
    is_api = cfg.get('provider') == PROVIDER
    settings = legacy_settings(cfg['model']) if is_api else {}
    # Opening a live conversation in a second native CLI can update its config
    # even without a prompt. SQLite's read-only backup captures a coherent
    # point. A private CLI home also isolates summaries, model selections and
    # last-conversation pointers while reusing the original OAuth authority.
    with TemporaryDirectory(prefix='.cortex-fork-', dir=directory.parent) as staging:
        home = Path(staging) / 'home'
        root = home / '.gemini' / 'antigravity-cli' / 'conversations'
        root.mkdir(mode=0o700, parents=True)
        original_oauth = directory.parent / 'antigravity-oauth-token'
        managed = bool(cfg.get('_credential_account'))
        staged_oauth = root.parent / original_oauth.name
        if not is_api and original_oauth.is_file():
            if managed:
                from azimuthd.harnesses.common.auth_accounts import atomic_bytes, private_bytes
                atomic_bytes(staged_oauth, private_bytes(original_oauth))
            else:
                staged_oauth.symlink_to(original_oauth)
        if is_api:
            (root.parent / 'settings.json').write_text(json.dumps(settings))
        # These stores hold only non-authentication onboarding/UI consent
        # flags, not summaries. Reuse the existing choice in this one process.
        cache = root.parent / 'cache'
        cache.mkdir()
        for name, allowed in (
            ('onboarding.json', ('onboardingComplete','consumerOnboardingComplete','enterpriseOnboardingComplete')),
            ('nux_state.json', ('dismissed',)),
        ):
            prior = directory.parent / 'cache' / name
            if prior.is_file():
                settings_cache = json.loads(prior.read_text())
                (cache / name).write_text(json.dumps({k:settings_cache[k] for k in allowed
                    if type(settings_cache.get(k)) is bool}))
        snapshot = root / (parent + '.db')
        with _read(directory / snapshot.name) as live, closing(sqlite3.connect(snapshot)) as copy:
            live.backup(copy)
            anchor = _at(copy.execute('SELECT idx,step_type,status,step_format,step_payload FROM steps ORDER BY idx'), point)
        try:
            child = native_fork(executable, {**env,'HOME':str(home)}, session.workspace,
                                parent, root, cfg['model'], settings=settings)
        finally:
            if managed and not is_api:
                from azimuthd.harnesses.common.auth_accounts import validate_native
                refreshed = private_bytes(staged_oauth)
                validate_native(refreshed, 'agy')
                if refreshed != private_bytes(original_oauth):
                    atomic_bytes(original_oauth, refreshed)
        trim_child(child,parent,anchor,leases)
        native_id = str(UUID(child.stem))
        # Publish only the exact committed child via SQLite backup + no-overwrite link.
        publication = Path(staging) / 'child.db'
        with _read(child) as db, closing(sqlite3.connect(publication)) as copy:
            db.backup(copy)
        os.chmod(publication, 0o600)
        os.link(publication, directory / (native_id + '.db'))
        return native_id, executable


async def fork(session, point, *, lease_values=()):
    from azimuthd.harnesses.common.credential_binder import open_native_history
    async with open_native_history(session) as bound:
        return await _fork_bound(bound, point, lease_values=lease_values)


async def _fork_bound(session, point, *, lease_values):
    from azimuthd.harnesses.agy.gemini_api import GeminiApiRelay, PROVIDER
    from azimuthd.harnesses.codex.app_server import AsyncJsonlAppServer
    env = launch_environment(environment(session), projected_token=bool(
        session.config.get('_credential_account') and session.config.get('_credential_source_revision')))
    relay = None
    server = None
    try:
        if session.config.get('provider') == PROVIDER:
            relay = GeminiApiRelay(session.config)
            await relay.start()
            env = relay.child_environment(session.config, env)
        worker = asyncio.create_task(asyncio.to_thread(_fork, session, point, tuple(lease_values), env))
        try:
            child, executable = await asyncio.shield(worker)
        except asyncio.CancelledError:
            await worker
            raise
        server = AsyncJsonlAppServer(acp_command([executable, 'acp'], env),
                                     cwd=session.workspace, env=env)
        await server.start()
        await server.request('initialize', {'protocolVersion':1, 'clientCapabilities':{},
                           'clientInfo':{'name':'cortex-fork','version':'1'}})
        resumed = await server.request('session/resume', {'sessionId':child, 'cwd':session.workspace, 'mcpServers':[]})
        if resumed.get('sessionId') != child:
            _fail('fork_agy_native_identity_mismatch')
    finally:
        try:
            if server is not None:
                await server.close()
        finally:
            if relay is not None:
                await relay.close()
    return child
