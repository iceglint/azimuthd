"""Exercise backend selection in separate launcher environments."""
import os
from pathlib import Path
import subprocess
import sys

import pytest


def launch(directory, backend, *, path='', binary=''):
    env = dict(os.environ, AZIMUTH_RT_BACKEND=backend, AZIMUTH_RT_PATH=str(binary),
               PATH=path, PYTHONPATH=str(Path(__file__).resolve().parents[2] / 'src'))
    return subprocess.run(
        [sys.executable, '-P', '-c', 'from azimuthd.tools.process.native_runtime import runtime_path; '
         'print(runtime_path("socket-bridge"))'],
        cwd=directory, env=env, capture_output=True, text=True, timeout=10)


def test_missing_binary_falls_back_only_when_optional(tmp_path):
    auto = launch(tmp_path, 'auto')
    assert auto.returncode == 0 and auto.stdout.strip() == 'None' and not auto.stderr
    explicit = launch(tmp_path, 'rust')
    assert explicit.returncode != 0 and 'azimuth-rt not found' in explicit.stderr


@pytest.mark.skipif(not sys.platform.startswith('linux'), reason='Linux sidecar')
def test_incompatible_binary_and_disabled_backend(tmp_path):
    # A real executable whose zero exit status is not our protocol.
    binary = Path('/bin/true')
    disabled = launch(tmp_path, 'python', binary=binary)
    assert disabled.returncode == 0 and disabled.stdout.strip() == 'None' and not disabled.stderr
    auto = launch(tmp_path, 'auto', binary=binary)
    assert auto.returncode == 0 and auto.stdout.strip() == 'None' and 'incompatible' in auto.stderr
    explicit = launch(tmp_path, 'rust', binary=binary)
    assert explicit.returncode != 0 and 'incompatible' in explicit.stderr


def test_installed_sidecar_discovery_and_removal(tmp_path):
    from azimuthd.tools.process.native_runtime import runtime_path

    binary = runtime_path('socket-bridge')
    if binary is None:
        pytest.skip('run with the optional native backend for discovery coverage')
    entry = tmp_path / 'azimuth-rt'
    entry.symlink_to(binary)
    for backend in ('auto', 'rust'):
        result = launch(tmp_path, backend, path=str(tmp_path))
        assert result.returncode == 0 and result.stdout.strip() == binary
    entry.unlink()
    assert launch(tmp_path, 'auto', path=str(tmp_path)).stdout.strip() == 'None'
    assert launch(tmp_path, 'rust', path=str(tmp_path)).returncode != 0
