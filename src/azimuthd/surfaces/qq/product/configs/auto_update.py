"""Persistent self-update policy and shared configuration writer lock."""
from contextlib import contextmanager, asynccontextmanager
import asyncio
import fcntl
from pathlib import Path

from pydantic import Field
from azimuthd.surfaces.qq.product.configs.base import AbsolutePath, ExecutablePath, FrozenConfigModel


class AutoUpdateConfig(FrozenConfigModel):
    enabled: bool = False
    debug: bool = False
    revision: int = Field(default=0, ge=0)
    poll_interval_seconds: float = Field(default=60, ge=1)
    repository: str | None = None
    descriptor_asset: str = 'controller-release.json'
    state_dir: AbsolutePath | None = None
    supervisor_program: str | None = None
    descriptor_path: AbsolutePath | None = None
    installer_spec: AbsolutePath | None = None
    supervisor_conf: AbsolutePath | None = None
    # Executable identity includes the venv symlink spelling, not its target.
    target_python: ExecutablePath | None = None
    maintenance_url: str | None = None
    debug_outbound_base_url: str | None = None


@contextmanager
def config_writer_lock(path: Path):
    with path.with_suffix(path.suffix + '.lock').open('a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


@asynccontextmanager
async def async_config_writer_lock(path: Path):
    # Never block the HTTP loop while a runner holds the file lock across prepare.
    with path.with_suffix(path.suffix + '.lock').open('a') as handle:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                await asyncio.sleep(0.025)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
