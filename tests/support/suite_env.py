"""Keep shared provider cooldown coordination inside each test's state root."""
from pathlib import Path
import os
import sys

import pytest

# Host .pth files can put an installed extension ahead of the candidate tree.
# Prefer checked-out extension sources for integration tests, like pytest's src entry.
root = Path(__file__).resolve().parents[2]
extension_sources = [str(path) for path in sorted((root / 'extensions').glob('*/src')) if path.is_dir()]
sys.path[:0] = extension_sources


@pytest.fixture(autouse=True)
def candidate_subprocess_imports(monkeypatch):
    """Fixture subprocesses must not load host-installed modules or extensions."""
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join((str(root / 'src'), *extension_sources)),
                       prepend=os.pathsep)


@pytest.fixture(autouse=True)
def isolated_provider_availability(monkeypatch, tmp_path):
    monkeypatch.setenv("AZIMUTHD_NO_UPDATE_CHECK", "1")
    monkeypatch.setenv("AZIMUTHD_NO_AUTO_UPDATE", "1")
    monkeypatch.setenv('SLACK_PROVIDER_FAILOVER_STATE', str(tmp_path / 'provider-availability.json'))
    # 账号登记表属于宿主机状态；测试不得读取生产登记。
    monkeypatch.setenv('CORTEX_AGY_ACCOUNTS_FILE', str(tmp_path / 'agy-accounts.json'))
