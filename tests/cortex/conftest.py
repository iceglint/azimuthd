"""Keep shared provider cooldown coordination inside each test's state root."""
import pytest


@pytest.fixture(autouse=True)
def isolated_provider_availability(monkeypatch, tmp_path):
    monkeypatch.setenv("AZIMUTHD_NO_UPDATE_CHECK", "1")
    monkeypatch.setenv("AZIMUTHD_NO_AUTO_UPDATE", "1")
    monkeypatch.setenv('SLACK_PROVIDER_FAILOVER_STATE', str(tmp_path / 'provider-availability.json'))
    # 账号登记表属于宿主机状态；测试不得读取生产登记。
    monkeypatch.setenv('CORTEX_AGY_ACCOUNTS_FILE', str(tmp_path / 'agy-accounts.json'))
