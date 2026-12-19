"""Compile the positive filesystem and filtered network tool launch."""
import os
from pathlib import Path
import shutil


def _base(layout, workspace, *, python_root=None, pin=None):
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
    for path in ('/etc/ld.so.cache', '/etc/fonts'):
        if Path(path).exists():
            args.extend(('--ro-bind', path, path))
    # Recreate Debian selectors for already mounted runtime objects only.
    alternatives = Path('/etc/alternatives')
    if alternatives.is_dir():
        for link in sorted(alternatives.iterdir()):
            if not link.is_symlink():
                continue
            try:
                target = link.resolve(strict=True)
            except (OSError, RuntimeError):  # Broken link or cycle on older Python.
                continue
            if target.is_relative_to('/usr') and not target.is_relative_to('/usr/share/man'):
                args.extend(('--symlink', str(target), str(link)))
    if python_root:
        root = Path(python_root)
        if (root.anchor != '/' or not root.name or root.resolve(strict=True) != root
                or not (root / 'bin/python3').is_file()):
            raise ValueError('expected a dedicated canonical sandbox Python root')
        args.extend(('--ro-bind', str(root), '/opt/sandbox-python',
                     '--setenv', 'PATH', '/opt/sandbox-python/bin:/usr/bin:/bin',
                     '--setenv', 'MPLCONFIGDIR', '/tmp/matplotlib'))
    if pin:
        from azimuthd.core.authority.grants.files.authority import open_nofollow
        for rule in layout.rules:
            if rule.mode == 'deny':
                continue
            flag = '--bind-fd' if rule.mode == 'rw' else '--ro-bind-fd'
            args.extend((flag, pin(open_nofollow(Path(rule.path))), rule.path))
    else:
        args.extend(layout.bwrap_mounts())
    args.extend(('--chdir', workspace))
    return args


def grant_layout(grant, workspace, *, data_root=None, readonly=False):
    """Project only the bound workspace and roots in this signed turn."""
    from azimuthd.core.isolation.layout import Layout

    if grant.fs.mode == 'host_unrestricted':
        raise ValueError('unrestricted sessions have no workspace layout')
    root = Path(workspace)
    writable = [root, *map(Path, grant.fs.rw_roots)]
    if data_root and (root / 'data-workspace').resolve() == Path(data_root):
        writable.append(Path(data_root))
    reads = set(map(Path, grant.fs.ro_roots))
    if readonly or grant.fs.mode == 'bwrap_ro':
        return Layout.compile(allow_ro=[*reads, *writable])
    # Writable workspace metadata is read by the host at next launch.
    overlays = set()
    for name in ('AGENTS.md', '.agents', '.cortex', '.qq-attachments', '.qq-history-images'):
        item = root / name
        if item.exists() and not item.is_symlink():
            overlays.add(item)
    overlays.update(p for p in reads if p.parent in writable)
    return Layout.compile(allow_rw=writable, allow_ro=reads - overlays, ro_overlays=overlays)


def workspace_command(grant, layout, workspace, command, *, api, gateway, environment=None,
                      python_root=None, generated=None, pin=None):
    """Build argv for a restricted *tool*, not its host-side model client.

    Pass ready socket paths (netns) or trusted scoped origins (filtered).
    Only pass explicitly published child variables, never the host environment.
    """
    from azimuthd.core.isolation import socket_bridge
    from azimuthd.tools.process.native_runtime import runtime_path

    mode = grant.network.egress_mode
    if grant.fs.mode == 'host_unrestricted':
        raise ValueError('use the native launcher for unrestricted profiles')
    args = _base(layout, str(workspace), python_root=python_root, pin=pin)
    if generated:
        args.extend(_image_mounts(Path(workspace), generated, pin))
    env = dict(environment or {})
    env['AZIMUTH_HOST_OPS'] = str(int(grant.allows('host_ops')))
    if Path('/etc/ssl/certs').is_dir():
        args.extend(('--ro-bind', '/etc/ssl/certs', '/etc/ssl/certs'))
    if mode == 'netns_socket_proxy':
        args.append('--unshare-net')
        for path, name in ((api, 'api.sock'), (gateway, 'gateway.sock')):
            args.extend(('--ro-bind', str(path), '/run/exposure/' + name))
        args.extend(('--setenv', 'SSL_CERT_FILE', '/etc/ssl/certs/ca-certificates.crt'))
        if runtime := runtime_path('socket-bridge'):
            args.extend(('--ro-bind', runtime, '/run/exposure/azimuth-rt'))
            bridge = ['/run/exposure/azimuth-rt', 'socket-bridge']
            # The bridge inherits only the compiled sandbox environment.
            env.update(socket_bridge.local_environment())
        else:
            args.extend(('--ro-bind', socket_bridge.__file__, '/run/exposure/bridge.py'))
            bridge = ['/usr/bin/python3', '-I', '-S', '/run/exposure/bridge.py']
        command = [*bridge, '/run/exposure/api.sock', '/run/exposure/gateway.sock', *command]
    else:
        args.append('--share-net')
        if mode == 'filtered_proxy':
            env.update(socket_bridge.environment(api, gateway))
        elif api:
            env['AZIMUTH_TASK_API_URL'] = api
    for key, value in env.items():
        args.extend(('--setenv', key, value))
    return [*args, '--', *command]


def _image_mounts(workspace, generated, pin):
    from azimuthd.core.authority.grants.files.authority import generated_image, generated_name, open_nofollow

    dest = workspace / '.session-generated'
    if dest.is_symlink() or (dest.exists() and not dest.is_dir()):
        raise ValueError('invalid generated image mount point')
    args = ['--tmpfs', str(dest)]
    try:
        directory = open_nofollow(generated, directory=True)
    except OSError:
        # A conversation without generated content gets an empty, sealed view.
        directory = None
    if directory is not None:
        try:
            for name in os.listdir(directory):
                if not generated_name(name):
                    continue
                try:
                    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
                except OSError:
                    continue
                try:
                    if generated_image(fd):
                        args.extend(('--ro-bind-fd', pin(fd), str(dest / name)))
                        fd = None
                finally:
                    if fd is not None:
                        os.close(fd)
        finally:
            os.close(directory)
    # Do not create an empty mount point in unrelated turns (including
    # workspaces whose complete root has been bound read-only).
    if len(args) == 2 and not dest.exists():
        return []
    return [*args, '--remount-ro', str(dest)]
