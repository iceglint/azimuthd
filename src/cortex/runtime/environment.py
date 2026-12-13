from __future__ import annotations

from collections.abc import Mapping
import os

# Retain secret filtering for historical host environment variable names.
LEGACY_SECRET_ENV_PREFIXES = ('QQ_AGENT_',)


def current_host_environment() -> dict[str, str]:
    """Return a detached snapshot of the Controller's host environment."""

    return dict(os.environ)


def inherited_host_environment(
    overrides: Mapping[str, str] | None = None,
    *,
    source: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a child environment while preserving the current inheritance policy.

    The first configs migration deliberately keeps full inheritance.  Centralizing
    it here makes the later allow-list change explicit and independently testable.
    """

    environment = dict(source) if source is not None else current_host_environment()
    if overrides is not None:
        environment.update(overrides)
    return environment
