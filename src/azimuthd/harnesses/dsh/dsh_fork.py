"""Bridge the exact DSH fork seed to the installed backend's native persistence."""
import asyncio
from importlib.resources import as_file, files
import json
from pathlib import Path
import shutil

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.harnesses.common.common import environment
from azimuthd.harnesses.dsh.dsh_driver import DEFAULT_DSH_EXECUTABLE, DEFAULT_DSH_HOME


async def fork(session, point, child_id, *, lease_values=()):
    cfg = session.config
    if not session.native_session_id or not cfg.get('model'):
        raise CortexError('fork_missing_native_binding', category='routing')
    binary = shutil.which(cfg.get('dsh_executable') or DEFAULT_DSH_EXECUTABLE)
    if not binary:
        raise CortexError('fork_dsh_native_storage_unavailable', category='configuration')
    release = Path(binary).resolve().parents[1]
    root = Path(cfg.get('dsh_home') or DEFAULT_DSH_HOME).resolve() / 'sessions'
    request = {'release': str(release), 'root': str(root), 'cwd': session.workspace,
               'parentId': session.native_session_id, 'childId': child_id,
               'point': point, 'leaseValues': list(lease_values)}
    with as_file(files(__package__).joinpath('dsh_fork.mjs')) as bridge:
        env = environment(session)
        process = await asyncio.create_subprocess_exec(str(release / 'node/bin/node'), str(bridge),
            cwd=session.workspace, env=env, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            body, _ = await asyncio.wait_for(process.communicate(json.dumps(request).encode()), timeout=60)
        except BaseException:
            if process.returncode is None:
                process.kill()
                await process.wait()
            raise
    if process.returncode != 0:
        raise CortexError('fork_dsh_native_storage_failed', category='harness')
    result = json.loads(body)
    if result.get('error'):
        code = result['error']
        raise CortexError(code, category='harness', retryable=code == 'fork_native_point_unconfirmed')
    if result.get('id') != child_id:
        raise CortexError('fork_native_identity_mismatch', category='harness')
    return child_id
