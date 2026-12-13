from __future__ import annotations

import json
from pathlib import Path

import pytest

from cortex_qq.configs import ControllerConfig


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
