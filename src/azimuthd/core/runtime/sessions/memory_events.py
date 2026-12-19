"""Async wakeups from hierarchical cgroup v2 memory.events, with a poll fallback."""
import asyncio
import os
from pathlib import Path
import select


class MemoryEventWake:
    """One kernfs watch for the pool; events are hints, not growth evidence."""

    def __init__(self, stop):
        self.stop = stop
        self.ready = asyncio.Event()
        self.path = self.poll = self.fd = self.loop = None
        self.last_tick = float('-inf')

    def watch(self, path):
        path = Path(path)
        if self.path == path:
            return
        self.close()
        try:
            self.loop = asyncio.get_running_loop()
            self.fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
            self.poll = select.epoll()
            os.pread(self.fd, 4096, 0)  # acknowledge the initial snapshot
            self.poll.register(self.fd, select.EPOLLPRI | select.EPOLLERR)
            self.loop.add_reader(self.poll.fileno(), self._read)
            self.path = path
        except OSError:
            self.close()

    def _read(self):
        try:
            if self.poll.poll(0):
                if not os.pread(self.fd, 4096, 0):
                    self.close()
                self.ready.set()
        except OSError:
            self.close()

    async def wait(self, delay):
        # Coalesce high/low/max event storms without a tight busy loop.
        # Preserve the periodic scan for new groups, lost events and plain RAM growth.
        signal = asyncio.create_task(self.ready.wait())
        stop = asyncio.create_task(self.stop.wait())
        try:
            await asyncio.wait((signal, stop), timeout=delay, return_when=asyncio.FIRST_COMPLETED)
            if self.ready.is_set() and not self.stop.is_set():
                now = asyncio.get_running_loop().time
                remaining = min(.01, delay) - (now() - self.last_tick)
                if remaining > 0:
                    await asyncio.sleep(remaining)
                self.last_tick = now()
        finally:
            self.ready.clear()
            signal.cancel()
            stop.cancel()
            await asyncio.gather(signal, stop, return_exceptions=True)

    def close(self):
        if self.poll is not None:
            self.loop.remove_reader(self.poll.fileno())
            self.poll.close()
        if self.fd is not None:
            os.close(self.fd)
        self.path = self.poll = self.fd = self.loop = None
