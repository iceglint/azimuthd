"""Isolation facts for tests using fake native executors in public sessions."""
from pathlib import Path
import json

from cortex.sandbox_layout import Layout


def isolated_execution_config(workspace):
    workspace = Path(workspace).absolute()
    filesystem = {':minimal': 'read', str(workspace): 'write', str(workspace/'codex-home'): 'none'}
    permissions = '{' + ','.join(json.dumps(key)+'='+json.dumps(value) for key, value in filesystem.items()) + '}'
    return {'sandbox': 'workspace-write', 'codex_permission_profile': 'test-public',
            'codex_home': str(workspace/'codex-home'),
            'codex_raw_args': ['-c', 'permissions.test-public.filesystem='+permissions],
            'agy_home': str(workspace/'agy-home'),
            'dsh_public_fence': Layout.compile(allow_rw=[workspace]).wire()}
