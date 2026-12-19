"""Lease-scoped tool subprocesses with resumable byte-stream reads."""
import asyncio
import base64
from dataclasses import dataclass
import math
import os
import signal
from tempfile import TemporaryFile
from uuid import uuid4


@dataclass
class Execution:
    owner: tuple[str, str]
    process: asyncio.subprocess.Process
    streams: tuple
    monitor: asyncio.Task | None = None


class WorkspaceExecutions:
    def __init__(self, authorize):
        self.authorize = authorize
        self.jobs = {}

    @staticmethod
    def owner(lease):
        return lease['task_id'], lease['token']

    async def start(self, argv, lease, *, pass_fds=()):
        streams = (TemporaryFile(), TemporaryFile())
        try:
            process = await asyncio.create_subprocess_exec(
                *argv, stdin=asyncio.subprocess.DEVNULL, stdout=streams[0], stderr=streams[1],
                start_new_session=True, pass_fds=pass_fds,
            )
        except BaseException:
            for stream in streams:
                stream.close()
            raise
        key = uuid4().hex
        job = self.jobs[key] = Execution(self.owner(lease), process, streams)
        job.monitor = asyncio.create_task(self._monitor(key, job))
        return key

    async def _monitor(self, key, job):
        try:
            while await asyncio.to_thread(self.authorize, job.owner):
                await asyncio.sleep(1)
        finally:
            await self._discard(key, job)

    async def _discard(self, key, job):
        if self.jobs.pop(key, None) is not job:
            return
        if job.monitor and job.monitor is not asyncio.current_task():
            job.monitor.cancel()
        for stream in job.streams:
            stream.close()
        await self._stop(job)

    @staticmethod
    async def _stop(job):
        # Kill the group even if the original process has exited: the sandbox
        # and its descendants are tied to the same execution lifetime.
        if job.process.returncode is not None:
            return
        try:
            os.killpg(job.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await job.process.wait()

    async def close(self):
        await asyncio.gather(*(self._discard(key, job) for key, job in list(self.jobs.items())))

    async def snapshot(self, key, lease, *, wait_seconds, stdout_offset, stderr_offset, read_bytes, cancel):
        job = self.jobs.get(key)
        if job is None or job.owner != self.owner(lease):
            raise ValueError('Unknown workspace execution in this task')
        if not math.isfinite(wait_seconds) or wait_seconds < 0:
            raise ValueError('wait_seconds must be finite and nonnegative')
        if min(stdout_offset, stderr_offset) < 0 or not 1 <= read_bytes <= 65536:
            raise ValueError('Expected nonnegative offsets and a read_bytes value from 1 to 65536')
        if cancel:
            await self._stop(job)
        elif wait_seconds and job.process.returncode is None:
            try:
                await asyncio.wait_for(job.process.wait(), min(wait_seconds, 30))
            except TimeoutError:
                pass
        if not await asyncio.to_thread(self.authorize, job.owner) or self.jobs.get(key) is not job:
            await self._discard(key, job)
            raise ValueError('Workspace execution authority has ended')

        result = {'exec_id': key, 'exit_code': job.process.returncode,
                  'state': 'running' if job.process.returncode is None else 'completed'}
        for name, stream, offset in zip(('stdout', 'stderr'), job.streams, (stdout_offset, stderr_offset)):
            size = os.fstat(stream.fileno()).st_size
            data = os.pread(stream.fileno(), min(read_bytes, max(0, size - offset)), offset)
            end = offset + len(data)
            try:
                content, encoding = data.decode('utf-8'), 'utf-8'
            except UnicodeDecodeError:
                content, encoding = base64.b64encode(data).decode('ascii'), 'base64'
            result[name] = content
            result[name + '_range'] = dict(start=offset, end=end, total_bytes=size, encoding=encoding,
                                          truncated=offset != 0 or end < size)
        return result
