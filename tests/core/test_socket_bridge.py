"""Run with AZIMUTH_RT_BACKEND=python and rust against real sandbox processes."""
import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
import shutil
import tempfile

import pytest

from azimuthd.core.authority.grant import GrantContext, Principal, compile_grant
from azimuthd.core.isolation.socket_bridge import local_environment
from azimuthd.core.isolation.workspace import grant_layout, workspace_command
from azimuthd.tools.process.native_runtime import runtime_path


pytestmark = pytest.mark.skipif(not shutil.which("bwrap"), reason="needs bubblewrap")


def sandbox(root, *command):
    grant = compile_grant(Principal("test:member"), "test:room", "public", GrantContext())
    return workspace_command(
        grant, grant_layout(grant, root), root, list(command),
        api=root / "api", gateway=root / "gateway",
        environment={"http_proxy": "bad", "AZIMUTH_TASK_API_URL": "bad", "LABEL": "雪"},
    )


@asynccontextmanager
async def sockets(api, gateway):
    # Keep UDS names short even when pytest's base directory is deeply nested.
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory)
        async with (
            await asyncio.start_unix_server(api, root / "api"),
            await asyncio.start_unix_server(gateway, root / "gateway"),
        ):
            yield root


async def execute(argv):
    child = await asyncio.create_subprocess_exec(*argv, stdout=-1, stderr=-1)
    try:
        out, err = await asyncio.wait_for(child.communicate(), 30)
        return child.returncode, out, err
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()


async def test_both_half_closes_and_slow_reader():
    trailer = asyncio.get_running_loop().create_future()

    async def api(reader, writer):
        data = await reader.read()
        if data:  # The bridge probes both listeners before starting the tool.
            writer.write(data[::-1])
            await writer.drain()
            await trailer  # Keep the command alive until the other FIN reaches us.
        writer.close()

    async def gateway(reader, writer):
        if await reader.read(1) == b"?":
            writer.write(b"ready")
            writer.write_eof()
            trailer.set_result(await reader.read())
        writer.close()

    client = """
import json, os, socket, sys
print(json.dumps(dict(os.environ)))
assert sys.argv[1:] == ["雪", "--not-an-option"]
payload = bytes(range(256)) * 16384
with socket.create_connection(("127.0.0.1", 17671)) as api:
    api.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
    api.sendall(payload)
    api.shutdown(socket.SHUT_WR)
    # Start but don't drain the large reply until the other port responds.
    assert api.recv(1, socket.MSG_PEEK) == payload[-1:]
    with socket.create_connection(("127.0.0.1", 17672)) as proxy:
        proxy.sendall(b"?")
        assert proxy.makefile("rb").read() == b"ready"
        proxy.sendall(b"after FIN")
        proxy.shutdown(socket.SHUT_WR)
    assert api.makefile("rb").read() == payload[::-1]
sys.exit(37)
"""
    async with sockets(api, gateway) as root:
        argv = sandbox(root, "/usr/bin/python3", "-I", "-S", "-c", client, "雪", "--not-an-option")
        status, out, err = await execute(argv)
    assert status == 37, err
    env = json.loads(out)
    assert local_environment().items() <= env.items()
    assert env["AZIMUTH_TASK_API_URL"] == "http://127.0.0.1:17671"
    assert env["AZIMUTH_PUBLISHED_INGRESS"] == "http://127.0.0.1:17672"
    assert not {"CORTEX_API_BASE_URL", "AZIMUTH_API_BASE_URL", "CORTEX_PUBLISHED_INGRESS"} & env.keys()
    assert env["LABEL"] == "雪" and "AZIMUTH_RT_PATH" not in env
    assert await asyncio.wait_for(trailer, 5) == b"after FIN"


async def discard(reader, writer):
    writer.close()


async def test_missing_peer_does_not_start_command():
    async with sockets(discard, discard) as root:
        (root / "gateway").unlink()
        # An existing non-socket passes the bind but not the startup probe.
        (root / "gateway").touch()
        status, out, _ = await execute(sandbox(root, "/bin/echo", "ran"))
        assert status != 0 and not out


@pytest.mark.parametrize("kill_parent", [False, True])
async def test_no_remaining_tool_tree(kill_parent):
    # Both child and grandchild inherit stdout. EOF requires every writer to exit.
    command = """
(sleep 120 & echo ready; wait) &
read line
"""
    async with sockets(discard, discard) as root:
        child = await asyncio.create_subprocess_exec(
            *sandbox(root, "/bin/sh", "-c", command), stdin=-1, stdout=-1, stderr=-1,
        )
        try:
            assert await asyncio.wait_for(child.stdout.readline(), 15) == b"ready\n"
            if kill_parent:
                child.kill()  # bwrap monitor, outside the sandbox PID namespace
            else:
                child.stdin.write(b"exit\n")
            assert await asyncio.wait_for(child.stdout.read(), 10) == b""
            assert await child.wait() == (-9 if kill_parent else 0)
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()


async def test_native_parent_death_while_namespace_stays_alive():
    if not runtime_path("socket-bridge"):
        pytest.skip("native bridge process supervision")
    # Keep bwrap's init alive so namespace teardown cannot hide a missed
    # parent-death signal or a surviving tool grandchild.
    observer = """
import subprocess, sys
parent = subprocess.Popen(
    ["/bin/sh", "-c", '"$@" & wait', "parent", *sys.argv[1:]], stdout=-1,
)
assert parent.stdout.readline() == b"ready\\n"
parent.kill()
parent.communicate(timeout=10)
"""
    async with sockets(discard, discard) as root:
        argv = sandbox(root, "/bin/sh", "-c", "sleep 120 & echo ready; wait")
        pos = argv.index("--") + 1
        argv[pos:pos] = ["/usr/bin/python3", "-I", "-S", "-c", observer]
        status, _, err = await execute(argv)
        assert status == 0, err


async def test_static_bridge_without_usr():
    runtime = runtime_path("socket-bridge")
    busybox = shutil.which("busybox")
    if not runtime or not busybox or not shutil.which("file"):
        pytest.skip("requires the native runtime and static BusyBox")
    for binary in (runtime, busybox):
        proc = await asyncio.create_subprocess_exec("file", "-Lb", binary, stdout=-1)
        if b"static" not in (await proc.communicate())[0]:
            pytest.skip("minimal sandbox requires static executables")

    async def reply(reader, writer):
        if data := await reader.read():
            writer.write(data.upper())
            await writer.drain()
        writer.close()

    async with sockets(reply, reply) as root:
        command = """
test ! -e /usr || exit 1
echo api | /busybox nc -w 3 127.0.0.1 17671
echo gateway | /busybox nc -w 3 127.0.0.1 17672
"""
        argv = sandbox(root, "/busybox", "sh", "-c", command)
        assert "/usr/bin/python3" not in argv and "/run/exposure/bridge.py" not in argv
        # Keep the real network mounts, environment, launcher and argv.
        minimal = [
            argv[0], "--unshare-all", "--die-with-parent", "--clearenv",
            "--ro-bind", busybox, "/busybox", *argv[argv.index("--unshare-net"):],
        ]
        status, out, err = await execute(minimal)
        assert (status, out) == (0, b"API\nGATEWAY\n"), err
