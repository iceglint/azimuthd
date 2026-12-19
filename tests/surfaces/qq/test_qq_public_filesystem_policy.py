"""Run the public QQ grant through the Codex task-shell filesystem projection."""
import asyncio
import shutil
from pathlib import Path

import pytest

from azimuthd.core.authority.grant import GrantContext, Principal, compile_grant
from azimuthd.core.edge.ports.contracts import Session, Target
from azimuthd.core.isolation.workspace import grant_layout, workspace_command


pytestmark = pytest.mark.skipif(shutil.which('bwrap') is None, reason='bubblewrap unavailable')


async def run_tool(tmp_path, workspace, grant, shell, *files):
    async def ignore(_reader, writer):
        writer.close()
        await writer.wait_closed()
    api, gateway = [str(tmp_path / name) for name in ('api.sock', 'gateway.sock')]
    async with await asyncio.start_unix_server(ignore, api), await asyncio.start_unix_server(ignore, gateway):
        command = workspace_command(grant, grant_layout(grant, workspace), workspace,
                                    ['/bin/sh', '-ec', shell, 'check', *map(str, files)],
                                    api=api, gateway=gateway)
        proc = await asyncio.create_subprocess_exec(*command, stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=15)
    assert proc.returncode == 0, stderr.decode()
    assert stdout == b'verified'


def public_grant(*, catalog=None):
    context = (GrantContext(route={'exposure': {'asset_scopes': ['shared']}},
                            asset_roots={'shared': str(catalog)}) if catalog else GrantContext())
    return compile_grant(Principal('qq:99'), 'qq:11', 'public', context)


async def test_public_codex_projection_has_no_host_read_baseline(tmp_path):
    ws, home, peer, service = (tmp_path / name for name in ('workspace', 'home', 'peer', 'service'))
    for path in (ws, home, peer, service):
        path.mkdir()
    for path in (home, peer):
        (path / 'data').write_text('synthetic private data')
    (ws / 'AGENTS.md').write_text('managed\n')
    (service / 'rules').write_text('shared\n')
    await run_tool(tmp_path, ws, public_grant(catalog=service), r"""
      echo ok > marker
      test "$(cat AGENTS.md)" = managed
      test "$(cat "$1/rules")" = shared
      if (echo changed >> AGENTS.md) 2>/dev/null; then exit 2; fi
      if (echo changed >> "$1/rules") 2>/dev/null; then exit 3; fi
      test ! -e "$2/data"
      test ! -e "$3/data"
      printf 'verified'
    """, service, home, peer)
    assert (ws / 'marker').read_text() == 'ok\n'


async def test_managed_codex_public_projection_keeps_workspace_and_hides_entire_vault(tmp_path):
    from azimuthd.harnesses.common.auth_accounts import Accounts
    from azimuthd.harnesses.common.credential_binder import bind_session

    ws, old, state = (tmp_path / name for name in ('workspace', 'old', 'state'))
    ws.mkdir()
    old.mkdir()
    grant = public_grant()
    cfg = {'state_dir': str(state), 'access': 'public', 'account': 'fixture',
           'codex_home': str(old), 'turn_grant': grant.to_dict()}
    Accounts(cfg).store('fixture', 'codex', native=b'{"tokens":{"access_token":"synthetic"}}')
    (state / 'credential-locks' / 'marker').write_text('synthetic')
    bound = bind_session(Session('fixture', Target('qq', '11'), str(ws), 'codex', config=cfg))
    private = [Path(bound.config['codex_home']) / 'auth.json', state / 'credentials/fixture/auth.json',
               state / 'credential-locks/marker', state / 'accounts.json']
    assert all(path.is_file() for path in private)
    await run_tool(tmp_path, ws, grant, r"""
      echo verified > marker
      test "$(cat marker)" = verified
      for path do
        if cat "$path" 2>/dev/null; then exit 9; fi
      done
      printf 'verified'
    """, *private)
    assert (ws / 'marker').read_text().strip() == 'verified'
