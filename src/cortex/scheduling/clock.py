"""In-process clock loop; source ledgers still own cadence and due decisions."""
import asyncio


async def run_clock(tick, *, interval, failed, stop=None):
    """Wait after work (no catch-up burst) and leave cancellation observable."""
    while stop is None or not stop.is_set():
        try:
            await tick()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failed(exc)
        if stop is None:
            await asyncio.sleep(interval)
        else:
            try:
                await asyncio.wait_for(stop.wait(), interval)
            except TimeoutError:
                pass
