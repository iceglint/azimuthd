"""Stop an owned process group and await its exit."""
import asyncio
import os
from pathlib import Path
import signal


async def stop_process(proc):
    if proc.returncode is None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            # Termination grace only, not a login/network deadline.
            await asyncio.wait_for(proc.wait(), 2)
        except TimeoutError:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await proc.wait()


def boot_process_birth(pid):
    try:
        return (Path('/proc/sys/kernel/random/boot_id').read_text().strip() + ':' +
                Path('/proc').joinpath(str(pid), 'stat').read_text().rsplit(')', 1)[1].split()[19])
    except (OSError, IndexError): return ''


def boot_process_alive(pid, started):
    try:
        stat = Path('/proc').joinpath(str(pid), 'stat').read_text().rsplit(')', 1)[1].split()
        return stat[0] != 'Z' and bool(started) and boot_process_birth(pid) == started
    except OSError: return False
