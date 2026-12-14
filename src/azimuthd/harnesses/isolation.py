"""Compile the public shell projection and check the actual executor."""
from pathlib import Path
import subprocess
import shutil


def materialize(layout, directory, workspace, *, worker=None, dependencies=()):
    # Runtime substrate only: no inherited HOME, /etc, /proc, host /tmp,
    # credentials, services, or host network interfaces.
    executable = shutil.which('bwrap')
    if executable is None:
        raise ValueError('public sandbox requires bubblewrap')
    args = [str(Path(executable).resolve()), '--unshare-all', '--die-with-parent', '--new-session', '--clearenv',
            '--setenv', 'PATH', '/usr/bin:/bin', '--setenv', 'HOME', workspace,
            '--setenv', 'LANG', 'C.UTF-8', '--tmpfs', '/tmp', '--dev', '/dev']
    for path in ('/usr', '/bin', '/sbin', '/lib', '/lib64'):
        source = Path(path)
        if source.is_symlink():
            args.extend(('--symlink', str(source.readlink()), path))
        elif source.is_dir():
            args.extend(('--ro-bind', path, path))
    args.extend(layout.bwrap_mounts())
    args.extend(('--chdir', workspace))
    def save(name, values):
        Path(directory, name).write_bytes(b''.join(arg.encode() + b'\0' for arg in values))
    save('bwrap-layout.argv', args)
    if worker:
        mounts = [arg for path in (*dependencies, worker) for arg in ('--ro-bind', str(path), str(path))]
        save('bwrap-fs-layout.argv', [*args, *mounts])


def probe(wrapper, workspace, *, readonly, outside, port=0, writable=True):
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
    with socket.socket() as s:
        s.settimeout(.3)
        loopback = s.connect_ex(('127.0.0.1', int(sys.argv[4])))
    with socket.socket() as s:
        s.settimeout(.3)
        external = s.connect_ex(('192.0.2.1', 443))
    result['network'] = loopback != 0 and external == errno.ENETUNREACH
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
                                    str(name), str(readonly), str(outside), str(sock.getsockname()[1]), str(int(writable))],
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
