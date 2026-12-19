"""Shared child environment and standalone fallback under isolated Python."""

import asyncio
from contextlib import AsyncExitStack
import os
import sys

API_PORT = 17671
PROXY_PORT = 17672


def environment(api_url, proxy_url):
    env = {"AZIMUTH_TASK_API_URL": api_url, "AZIMUTH_PUBLISHED_INGRESS": proxy_url}
    for key in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        env[key] = env[key.upper()] = "127.0.0.1" if key == "no_proxy" else proxy_url
    return env


def local_environment():
    return environment(f"http://127.0.0.1:{API_PORT}", f"http://127.0.0.1:{PROXY_PORT}")


async def copy(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()
    writer.write_eof()


async def relay(path, reader, writer):
    try:
        peer, remote = await asyncio.open_unix_connection(path)
        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(copy(peer, writer))
                tasks.create_task(copy(reader, remote))
        finally:
            remote.close()
    except* OSError:
        pass
    finally:
        writer.close()


async def run(api, proxy, *command):
    async with AsyncExitStack() as stack:
        for path, port in ((api, API_PORT), (proxy, PROXY_PORT)):
            async with asyncio.timeout(5):
                _, check = await asyncio.open_unix_connection(path)
                check.close()
                await check.wait_closed()
                server = await asyncio.start_server(
                    lambda r, w, p=path: relay(p, r, w), "127.0.0.1", port
                )
                await stack.enter_async_context(server)
        process = await asyncio.create_subprocess_exec(
            *command, env={**os.environ, **local_environment()}
        )
        try:
            return await process.wait()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()


if __name__ == "__main__":
    sys.exit(asyncio.run(run(*sys.argv[1:])))
