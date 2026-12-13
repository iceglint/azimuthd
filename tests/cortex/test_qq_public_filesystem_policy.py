"""Exercise the emitted public permission profile with the installed Codex sandbox."""
import os
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from cortex_qq.native_policy import public_codex


def test_public_codex_projection_has_no_host_read_baseline(tmp_path, monkeypatch):
    from cortex_harness.isolation import codex_runtime_executable
    launcher = os.environ.get('CORTEX_TEST_CODEX_NATIVE') or shutil.which('codex')
    executable = codex_runtime_executable(launcher) if launcher else None
    if not executable:
        pytest.skip('Codex executable not available')
    monkeypatch.setenv('CORTEX_DISABLE_CLOUD_SELF_IP_PROBE', '1')
    monkeypatch.setenv('CORTEX_SELF_IPS', '127.0.0.1')
    ws, home, peer, service = (tmp_path / name for name in ('workspace', 'home', 'peer', 'service'))
    for path in (ws, home, peer, service):
        path.mkdir()
    for path in (home, peer):
        (path / 'data').write_text('secret')
    (ws / 'AGENTS.md').write_text('managed\n')
    (service / 'rules').write_text('shared\n')
    cfg = public_codex(None, SimpleNamespace(workspace=ws, group_id='11', service_ingress=None),
                       {'codex_sandbox_executable': str(executable)}, codex_home=home, route={'_shared_views': {'service': str(service)}})
    check = r"""
      set -e
      echo ok > marker
      test "$(cat AGENTS.md)" = managed
      test "$(cat "$1/rules")" = shared
      ! (echo changed >> AGENTS.md) 2>/dev/null
      ! (echo changed >> "$1/rules") 2>/dev/null
      ! test -e "$2/data"
      ! test -e "$3/data"
      ! test -e "$3/missing"
      printf 'verified'
    """
    env = {**os.environ, 'CODEX_HOME': str(home)}
    out = subprocess.run([str(executable), 'sandbox', '-C', str(ws), '-P', cfg['codex_permission_profile'],
                          *cfg['codex_raw_args'], '--', '/bin/sh', '-c', check, 'check',
                          str(service), str(home), str(peer)], text=True, capture_output=True,
                         timeout=15, env=env)
    assert out.returncode == 0, out.stderr
    assert out.stdout == 'verified' and (ws/'marker').read_text() == 'ok\n'
