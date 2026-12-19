"""Standalone Linux subreaper for Claude Code and its detached tool children."""
import ctypes
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

PR_SET_PDEATHSIG = 1
PR_SET_CHILD_SUBREAPER = 36
stopping = False


def stop(*_):
    global stopping
    stopping = True


def reap():
    """Sweep adopted children, including descendants that called setsid()."""
    children = Path(f'/proc/self/task/{os.getpid()}/children')
    deadline = time.monotonic() + 0.25
    while True:
        try:
            while os.waitpid(-1, os.WNOHANG)[0]:
                pass
        except ChildProcessError:
            return
        sig = signal.SIGTERM if time.monotonic() < deadline else signal.SIGKILL
        for child in children.read_text().split():
            try:
                os.kill(int(child), sig)
            except ProcessLookupError:
                pass
        time.sleep(0.02)


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    prctl = ctypes.CDLL(None).prctl
    if (prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
            or prctl(PR_SET_PDEATHSIG, signal.SIGTERM, 0, 0, 0)):
        return 125
    if os.getppid() != int(sys.argv[1]) or stopping:
        return 130
    try:
        proc = subprocess.Popen(sys.argv[2:], start_new_session=True)
    except FileNotFoundError:
        print('Claude executable unavailable', file=sys.stderr)
        return 127
    except OSError:
        return 126
    try:
        while not stopping:
            code = proc.poll()
            if code is not None:
                return code
            time.sleep(0.025)
        return 130
    finally:
        # A separate Claude process group permits normal group signalling,
        # while the subreaper also owns descendants after that leader exits.
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        reap()
        proc.returncode = proc.returncode if proc.returncode is not None else 130


if __name__ == '__main__':
    raise SystemExit(main())
