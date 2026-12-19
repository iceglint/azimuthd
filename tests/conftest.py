from __future__ import annotations

import json
import os
from pathlib import Path

import sys

import pytest

# Keep plain helper imports working in both the source tree and a clean export.
_TEST_ROOT = Path(__file__).resolve().parent
sys.path[:0] = [str(_TEST_ROOT / name) for name in (
    'support', 'contracts', 'core', 'harnesses', 'integration', 'legacy',
    'plugins', 'tools', 'surfaces/qq', 'surfaces/slack', 'site_operations',
)]
from suite_env import candidate_subprocess_imports, isolated_provider_availability
from runtime_ledger import runtime_ledger

from azimuthd.surfaces.qq.product.configs import ControllerConfig


@pytest.fixture(autouse=True)
def private_test_files():
    """Fixture files should match the test runner's private service umask."""
    previous = os.umask(0o077)
    try:
        yield
    finally:
        os.umask(previous)


@pytest.fixture(autouse=True)
def isolated_task_environment(monkeypatch):
    """Run tests outside the launching Cortex turn, including child CLIs."""
    for prefix in ("AZIMUTH", "CORTEX"):
        for suffix in (
            "API_BASE_URL", "API_URL", "SESSION_ID", "TASK_TOKEN", "SERVICE_TOKEN",
            "CORE_DB", "PLUGIN_WORKSPACE", "TASK_HTTP_PROXY", "MANAGED_EXECUTION",
            "PUBLIC_SESSION", "SEMI_PUBLIC_SESSION",
        ):
            monkeypatch.delenv(f"{prefix}_{suffix}", raising=False)


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    config = {
        "qqbot_base_url": "http://qqbot.test",
        "internal_host": "127.0.0.1",
        "internal_port": 19131,
        "internal_base_url": "http://127.0.0.1:19131",
        "db_path": str(tmp_path / "state" / "audit.db"),
        "media_root": str(tmp_path / "state" / "media"),
        "controller_python": "/usr/bin/python3",
        "bot_qq_id": "74018",
        "authorized_senders": ["74022"],
        "bindings": {
            "74005": {
                "agent": "agy",
                "workspace": str(tmp_path / "agy-workspace"),
                "env_path": str(tmp_path / "agy-env"),
            },
            "74023": {
                "agent": "codex",
                "workspace": str(tmp_path / "codex-workspace"),
                "env_path": str(tmp_path / "codex-env"),
            },
        },
        "codex": {"executable": "/usr/bin/codex", "turn_timeout_seconds": 60},
        "agy": {
            "executable": "/usr/bin/agy",
            "project_id": "agy-controller-project",
            "print_timeout_seconds": 50,
            "process_timeout_seconds": 60,
        },
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return path


@pytest.fixture
def config(config_path: Path) -> ControllerConfig:
    return ControllerConfig.load(config_path)
