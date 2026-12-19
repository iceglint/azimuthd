#!/usr/bin/python3 -IS
"""Standalone DSH runner; keep the existing launcher resource name."""
import os
from pathlib import Path
import sys


def pin(path):
    # The workspace can change after materialization. Walk it one
    # component at a time without following a replacement symlink.
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    for part in Path(path).parts[1:]:
        child = os.open(part, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=fd)
        os.close(fd)
        fd = child
    os.set_inheritable(fd, True)
    return str(fd)


# Discard DSH's default host-root projection, retaining only the command.
worker = sys.argv[1:2] == ['--fs-worker']
file = 'bwrap-fs-layout.argv' if worker else 'bwrap-layout.argv'
try:
    command = sys.argv[sys.argv.index('--') + 1:]
    data = Path(__file__).with_name(file).read_bytes()
    if not command or not data.endswith(b'\0'):
        raise ValueError('missing compiled layout or command')
    args = [os.fsdecode(arg) for arg in data[:-1].split(b'\0')]
    for i, flag in enumerate(args):
        if flag == '--':
            break
        if flag in ('--bind-fd', '--ro-bind-fd'):
            args[i + 1] = pin(args[i + 1])
        elif flag == '--chdir' and not worker and os.environ.get('CORTEX_PUBLIC_WORKDIR'):
            args[i + 1] = os.environ['CORTEX_PUBLIC_WORKDIR']
    else:
        args.append('--')
    os.execv(args[0], args + command)
except (OSError, ValueError) as exc:
    print(f'bwrap: {exc}', file=sys.stderr)
    sys.exit(125)
