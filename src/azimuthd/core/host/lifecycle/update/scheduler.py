"""Low-frequency policy reload and detached update execution."""
import asyncio
import logging
import os
import subprocess
import sys
import time

from azimuthd.core.host.lifecycle.update.config import Context, no_check, no_install
from azimuthd.tools.process.environment import discard_env

log = logging.getLogger(__name__)


def launch(ctx, *, automatic=False, receipt=None, source_pid=None):
    args = [sys.executable, '-m', 'azimuthd.core.host.lifecycle.cli', 'update', '--config', str(ctx.path), '--json',
            '--source-pid', str(source_pid if source_pid is not None else os.getpid())]
    if automatic:
        args += ['--auto']
    if receipt:
        args += ['--after-receipt', *receipt]
    # No inherited IO/task token and no handle to the asyncio event loop. The
    # updater has its own package/state locks and stores its own final result.
    env = dict(os.environ)
    for key in ('AZIMUTH_TASK_TOKEN', 'AZIMUTH_SESSION_ID', 'AZIMUTH_SERVICE_TOKEN'):
        discard_env(env, key)
    return subprocess.Popen(args, cwd='/', stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, start_new_session=True, env=env)


class AutoUpdateScheduler:
    def __init__(self, path, *, gateway=False):
        self.path = path
        self.gateway = gateway
        self.child = None
        self.retry_at = 0
        self.mtime = None
        self.ctx = None
        self.eligible = False

    def tick(self):
        if no_check() or no_install() or not self.path:
            return
        if self.child and self.child.poll() is None:
            return
        try:
            mtime = self.path.stat().st_mtime_ns
            if mtime != self.mtime:
                self.ctx = Context.load(self.path)
                self.mtime = mtime
                self.eligible = False
                if self.ctx.policy.enabled and not self.ctx.raw.get('checkout'):
                    from azimuthd.core.host.lifecycle.update.install import detect_install_method, SUPPORTED
                    self.eligible = detect_install_method(self.ctx.raw).method in SUPPORTED
                self.retry_at = 0
            if not self.eligible or time.monotonic() < self.retry_at:
                return
            ctx = self.ctx
            if self.gateway and not (ctx.policy.restart_command or ctx.policy.systemd_units):
                # A gateway isn't responsible for restarting Core (and the
                # independently durable OneBot listener isn't a restart target).
                return
            from azimuthd.core.host.lifecycle.update.engine import load_state, busy
            state = load_state(ctx)
            due = time.time() - state.get('last_check_at', 0) >= ctx.policy.check_interval_hours * 3600
            if (due or state.get('last_result') == 'deferred_busy') and not busy(ctx.db):
                self.child = launch(ctx, automatic=True)
                self.retry_at = time.monotonic() + 60
        except (OSError, ValueError, TypeError, RuntimeError):
            log.warning('Automatic update eligibility check unavailable')

    async def run(self, stop):
        while not stop.is_set():
            await asyncio.to_thread(self.tick)
            try:
                await asyncio.wait_for(stop.wait(), timeout=30)
            except TimeoutError:
                pass
