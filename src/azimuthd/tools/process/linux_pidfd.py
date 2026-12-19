"""Linux process identity handles, independent of Python's optional wrappers."""
from __future__ import annotations

import ctypes
import errno
from functools import cache, partial
import os
import platform
import sys


@cache
def _libc():
    return ctypes.CDLL(None, use_errno=True)


@cache
def _function(name: str):
    if sys.platform != "linux":
        raise OSError(errno.ENOSYS, "pidfd requires Linux")
    libc = _libc()
    function = getattr(libc, name, None)
    if function is not None:
        function.restype = ctypes.c_int
        function.argtypes = {
            "pidfd_open": (ctypes.c_int, ctypes.c_uint),
            "pidfd_send_signal": (
                ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_uint
            ),
        }[name]
        return function

    # Kernel UAPI: x86/syscall_64.tbl and asm-generic/unistd.h (aarch64).
    # Reject x32/other ABIs instead of guessing their syscall numbers.
    if (
        platform.machine() not in {"x86_64", "aarch64"}
        or ctypes.sizeof(ctypes.c_void_p) != 8
        or ctypes.sizeof(ctypes.c_long) != 8
    ):
        raise OSError(errno.ENOSYS, f"libc lacks {name}; unsupported syscall ABI")
    syscall = libc.syscall
    syscall.restype = ctypes.c_long
    syscall.argtypes = (ctypes.c_long,)
    number = {"pidfd_open": 434, "pidfd_send_signal": 424}[name]
    return partial(syscall, number)


def _checked(result: int) -> int:
    if result < 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))
    return result


def pidfd_open(pid: int) -> int:
    """Pin a process identity; the caller owns and must close the returned fd."""
    return _checked(_function("pidfd_open")(ctypes.c_int(pid), ctypes.c_uint(0)))


def pidfd_send_signal(fd: int, sig: int) -> None:
    """Signal the pinned process, preserving errno (including ESRCH) for callers."""
    _checked(_function("pidfd_send_signal")(
        ctypes.c_int(fd), ctypes.c_int(sig), ctypes.c_void_p(), ctypes.c_uint(0)
    ))
