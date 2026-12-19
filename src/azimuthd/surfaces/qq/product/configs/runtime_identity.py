from __future__ import annotations

from pathlib import Path
import site
import sys
from typing import Any

import azimuthd.surfaces.qq as qq_package

from azimuthd.core.runtime.turns.environment import current_host_environment
from azimuthd.surfaces.qq.product.configs.runtime import ControllerConfig


def controller_runtime_identity(config: ControllerConfig) -> dict[str, Any]:
    """Compare the running process with the configured shared runtime identity."""

    environment = current_host_environment()
    expected_prefix = config.controller_runtime_prefix
    expected_source = config.controller_source_root
    actual_executable = Path(sys.executable).resolve()
    actual_prefix = Path(sys.prefix).resolve()
    actual_package = Path(qq_package.__file__).resolve()
    checks: dict[str, bool] = {
        "configured": expected_prefix is not None and expected_source is not None,
        "executable": actual_executable == config.controller_python.resolve(),
    }
    if expected_prefix is not None and expected_source is not None:
        expected_package = (expected_source / "azimuthd/surfaces/qq").resolve()
        checks.update(
            {
                "prefix": actual_prefix == expected_prefix.resolve(),
                "source": expected_package in actual_package.parents,
                "user_site_disabled": site.ENABLE_USER_SITE is False,
                "pythonpath": environment.get("PYTHONPATH") == str(expected_source),
            }
        )
    return {
        "ready": all(checks.values()),
        "checks": checks,
        "actual": {
            "executable": str(actual_executable),
            "prefix": str(actual_prefix),
            "package": str(actual_package),
            "user_site_enabled": site.ENABLE_USER_SITE,
            "pythonpath": environment.get("PYTHONPATH"),
        },
        "expected": {
            "executable": str(config.controller_python.resolve()),
            "prefix": str(expected_prefix) if expected_prefix is not None else None,
            "source": str(expected_source) if expected_source is not None else None,
        },
    }
