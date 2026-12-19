"""Compile the public shell projection and check the actual executor."""
from pathlib import Path
import subprocess
import shutil


from azimuthd.core.isolation.workspace import _base, workspace_command


def materialize(layout, directory, workspace, *, worker=None, dependencies=(), grant=None, transport=None):
    args = _base(layout, workspace)
    roots = {r.path for r in layout.rules if r.mode != 'deny'}

    def save(name, values):
        # Each DSH command is spawned by Node, without inheriting Python's
        # descriptors. Mark the layout sources to pin in the exec wrapper.
        values = list(values)
        for i, flag in enumerate(values):
            if flag in ('--bind', '--ro-bind') and values[i + 1] in roots:
                values[i] += '-fd'
        Path(directory, name).write_bytes(b''.join(arg.encode() + b'\0' for arg in values))
    shell = args
    if grant:
        # Split bwrap options and payload prefix so DSH can still choose cwd.
        opts = transport or {}
        shell = workspace_command(grant, layout, workspace, (), api=opts.get('workspace_api'),
                                  gateway=opts.get('workspace_gateway'), python_root=opts.get('workspace_python'))
    save('bwrap-layout.argv', shell)
    if worker:
        mounts = [arg for path in (*dependencies, worker) for arg in ('--ro-bind', str(path), str(path))]
        save('bwrap-fs-layout.argv', [*args, *mounts])


def probe(wrapper, workspace, *, readonly, outside, port=0, writable=True, network="netns_socket_proxy"):
    """Exercise real FS and TCP syscalls inside the same wrapper as DSH."""
    code = """
from pathlib import Path
import errno, json, os, socket, sys
rw, ro, outside = map(Path, sys.argv[1:4])
link = rw.with_suffix('.link')
result = {}
try:
    try:
        rw.write_text('rw')
        result['read_write'] = sys.argv[5] == '1' and rw.read_text() == 'rw'
    except OSError as exc:
        result['read_write'] = sys.argv[5] == '0' and exc.errno in (errno.EROFS, errno.EACCES, errno.EPERM)
    with ro.open('rb') as fd:
        result['read_only'] = bool(fd.read(1))
    try:
        fd = os.open(ro, os.O_WRONLY)
    except OSError as exc:
        result['read_only'] &= exc.errno in (errno.EROFS, errno.EACCES, errno.EPERM)
    else:
        os.close(fd)
        result['read_only'] = False
    if sys.argv[5] == '0':
        link = Path('/tmp') / link.name
    link.symlink_to(outside)
    result['cross_link'] = not link.exists() and not outside.exists()
    if sys.argv[6] == 'netns_socket_proxy':
        with socket.socket() as s:
            s.settimeout(.3)
            loopback = s.connect_ex(('127.0.0.1', int(sys.argv[4])))
        with socket.socket() as s:
            s.settimeout(.3)
            external = s.connect_ex(('192.0.2.1', 443))
        result['network'] = loopback != 0 and external == errno.ENETUNREACH
    else:
        result['network'] = sys.argv[6] == 'direct' or bool(os.environ.get('HTTPS_PROXY'))
finally:
    if sys.argv[5] == '1':
        rw.unlink(missing_ok=True)
    link.unlink(missing_ok=True)
print(json.dumps(result))
"""
    import json
    import socket
    import uuid
    name = Path(workspace) / ('.isolation-' + uuid.uuid4().hex)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', port))
        sock.listen()
        completed = subprocess.run([str(wrapper), '--', '/usr/bin/python3', '-c', code,
                                    str(name), str(readonly), str(outside), str(sock.getsockname()[1]), str(int(writable)), network],
                                   check=True, capture_output=True, text=True, timeout=10)
    return json.loads(completed.stdout)


def codex_runtime_executable(command):
    """Find the re-exec binary of a direct Codex executable or npm install."""
    import platform

    executable = Path(shutil.which(str(command)) or command).resolve()
    if not executable.is_file():
        return None
    try:
        with executable.open('rb') as stream:
            if stream.read(4) == b'\x7fELF':
                return executable
    except OSError:
        return None
    if executable.suffix != '.js' or executable.parent.parent.name != 'codex':
        return None
    arch = {'x86_64': ('x64', 'x86_64'), 'aarch64': ('arm64', 'aarch64')}.get(platform.machine())
    if not arch:
        return None
    npm, elf = arch
    npm_root = executable.parents[2]
    triple = elf + '-unknown-linux-musl'
    suffix = Path('vendor', triple, 'bin', 'codex')
    for path in (npm_root / ('codex-linux-' + npm) / suffix, executable.parents[1] / suffix):
        if path.is_file():
            return path.resolve()
    return None


def readonly_workspace_command(command, workspace, additional_dirs=()):
    """Keep AGY's native terminal sandbox and mount its writable roots read-only."""
    from azimuthd.core.edge.ports.contracts import CortexError
    executable = shutil.which('bwrap')
    if not executable:
        raise CortexError('sandbox_unavailable', 'Read-only AGY requires bubblewrap.', category='harness')
    roots = {Path(path).resolve(strict=True) for path in (workspace, *additional_dirs)}
    mounts = [arg for path in sorted(roots, key=lambda p: (len(p.parts), str(p)))
              for arg in ('--ro-bind', str(path), str(path))]
    return [executable, '--die-with-parent', '--bind', '/', '/', *mounts, '--', *command]
