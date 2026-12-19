"""Isolation facts for tests using fake native executors in public sessions."""
from pathlib import Path
import json

from azimuthd.core.host.lifecycle.sandbox_layout import Layout


def fake_native_login(path, payload):
    """Stage a fixture login without touching the developer's native account."""
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    path.write_text(json.dumps(payload))
    path.chmod(0o600)


def isolated_execution_config(workspace, *, credentials=False):
    workspace = Path(workspace).absolute()
    if credentials:
        fake_native_login(workspace / 'codex-home/auth.json', {'tokens': {'access_token': 'test-codex'}})
        fake_native_login(workspace / 'agy-home/.gemini/antigravity-cli/antigravity-oauth-token', {'token': 'test-agy'})
    filesystem = {':minimal': 'read', str(workspace): 'write', str(workspace/'codex-home'): 'none'}
    permissions = '{' + ','.join(json.dumps(key)+'='+json.dumps(value) for key, value in filesystem.items()) + '}'
    return {'sandbox': 'workspace-write', 'codex_permission_profile': 'test-public',
            'codex_home': str(workspace/'codex-home'),
            'codex_raw_args': ['-c', 'permissions.test-public.filesystem='+permissions],
            'agy_home': str(workspace/'agy-home'),
            'dsh_public_fence': Layout.compile(allow_rw=[workspace]).wire()}
