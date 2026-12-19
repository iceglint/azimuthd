"""Real Linux execution of the same filesystem projection and shell wrapper as DSH."""
from importlib.resources import files
import shutil
import subprocess

import pytest

from azimuthd.core.host.lifecycle.sandbox_layout import Layout
from azimuthd.harnesses.common.isolation import materialize


@pytest.fixture
def sandbox(tmp_path):
    assert shutil.which('bwrap'), 'bubblewrap must be installed; this is a required test'
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    readonly = workspace / 'readonly'
    readonly.write_text('managed data')
    denied = tmp_path / 'outside'
    denied.mkdir()
    canary = denied / 'host-only'
    canary.write_text('synthetic host-only data')
    layout = Layout.compile(allow_rw=[workspace], ro_overlays=[readonly], deny=[denied])
    wrapper = tmp_path / 'wrapper'
    wrapper.write_bytes(files('azimuthd.harnesses.dsh').joinpath('dsh_sandbox_wrap.sh').read_bytes())
    wrapper.chmod(0o700)
    materialize(layout, tmp_path, str(workspace))

    def run(script, *args):
        proc = subprocess.run([str(wrapper), '--', '/usr/bin/python3', '-I', '-c', script, *map(str, args)],
                              capture_output=True, text=True, timeout=10)
        assert proc.returncode == 0, f'bwrap execution failed: {proc.stderr}'
        return proc.stdout.strip()

    # The same wrapper must execute successfully *and* project a new root:
    # a pass-through executable or empty/stub launch cannot satisfy both.
    assert run("from pathlib import Path; import sys; assert not Path(sys.argv[1]).exists(); "
               "assert Path.cwd() == Path(sys.argv[2]); print('sandbox-active')",
               canary, workspace) == 'sandbox-active'
    return run, workspace, readonly, canary


def test_read_only_overlay_is_readable_not_writeable(sandbox):
    run, workspace, readonly, _ = sandbox
    assert run("""
from pathlib import Path
import errno
assert Path('readonly').read_text() == 'managed data'
try:
    Path('readonly').write_text('unexpected')
except OSError as exc:
    assert exc.errno in (errno.EROFS, errno.EACCES, errno.EPERM)
else:
    raise AssertionError('read-only bind became writable')
Path('writable').write_text('allowed')
print('readonly-enforced')
""") == 'readonly-enforced'
    assert readonly.read_text() == 'managed data'
    assert (workspace / 'writable').read_text() == 'allowed'


def test_outside_write_is_rejected_and_leaves_host_unchanged(sandbox):
    run, _, _, canary = sandbox
    sibling = canary.with_name('must-not-be-created')
    assert run("""
from pathlib import Path
import errno
import sys
try:
    Path(sys.argv[1]).write_text('unexpected')
except OSError as exc:
    assert exc.errno in (errno.ENOENT, errno.EROFS, errno.EACCES, errno.EPERM)
else:
    raise AssertionError('write outside the projection succeeded')
print('outside-write-blocked')
""", sibling) == 'outside-write-blocked'
    assert not sibling.exists()


def test_host_paths_and_environment_are_not_visible(sandbox, monkeypatch):
    run, _, _, canary = sandbox
    monkeypatch.setenv('TEST_HOST_SECRET', 'synthetic')
    assert run("""
from pathlib import Path
import os
import sys
assert not os.getenv('TEST_HOST_SECRET')
assert not Path('/proc/self').exists()
assert not Path(sys.argv[1]).exists()
print('host-isolated')
""", canary) == 'host-isolated'


def test_child_process_stays_in_same_filesystem_projection(sandbox):
    run, workspace, _, canary = sandbox
    symlink = workspace / 'outside-link'
    symlink.symlink_to(canary)
    assert run("""
import subprocess
import sys
from pathlib import Path
assert Path(sys.argv[1]).is_symlink()
code = '''
from pathlib import Path
import sys
path = Path(sys.argv[1])
assert not path.exists()
try:
    path.write_text("unexpected")
except FileNotFoundError:
    pass
else:
    raise AssertionError("child wrote through an outside link")
print("child-isolated")
'''
subprocess.run([sys.executable, '-I', '-c', code, sys.argv[1]], check=True)
""", symlink) == 'child-isolated'
    assert canary.read_text() == 'synthetic host-only data'
