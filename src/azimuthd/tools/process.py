"""Stop an owned process group and await its exit."""
import asyncio
import os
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
