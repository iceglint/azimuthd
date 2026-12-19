"""Run a command unchanged and show a compact summary of its complete log."""
import argparse
from collections import deque
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import time

from azimuthd.tools.inspection.compact_output import add_output, nonnegative, write


ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
FAIL = re.compile(r"\b(?:FAIL(?:ED|URE)?|Traceback)\b|\b(?:error|\w+(?:Error|Exception))\s*:", re.I)
PYTEST_OK = re.compile(r"^(?:=+\s*)?\d+\s+(?:passed|skipped|xfailed)\b.*\bin\s+[\d.]+s(?:\s*=+)?$")


def scan_log(handle, tail, budget):
    endings = deque(maxlen=tail)
    failure, pytest_summary = [], []
    capture_summary = False
    count = 0
    # A build can emit an enormous single line. Count it once and retain
    # only the useful prefix when the requested view is bounded.
    limit = max(budget + 1, 4096) if budget else -1
    while raw := handle.readline(limit):
        count += 1
        truncated = limit > 0 and len(raw) == limit and not raw.endswith(b"\n")
        if truncated:
            while rest := handle.readline(65536):
                if rest.endswith(b"\n"):
                    break
        line = ANSI.sub("", raw.decode("utf-8", errors="replace").rstrip("\r\n"))
        if truncated:
            line += " …"
        endings.append(line)
        if (not failure and tail and FAIL.search(line)) or 0 < len(failure) < min(12, tail):
            failure.append(line)
        if re.match(r"^[_=\s]*short test summary info\b", line, re.I):
            capture_summary = True
        if capture_summary and len(pytest_summary) < tail:
            pytest_summary.append(line)
    return count, list(endings), failure[:tail], pytest_summary


def open_log(path):
    if path is None:
        return tempfile.NamedTemporaryFile(
            mode="w+b", prefix=f"run-compact-{os.getpid()}-", suffix=".log",
            dir="/tmp", delete=False)
    # Open without following a final symlink, without blocking on FIFOs,
    # and check the opened inode before truncating.
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("--log must be a regular file")
        os.ftruncate(fd, 0)
        return os.fdopen(fd, "w+b")
    except BaseException:
        os.close(fd)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path)
    parser.add_argument("--tail", type=nonnegative, default=40)
    add_output(parser, 6000, json=False)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command or args.command[0] != "--" or len(args.command) == 1:
        parser.error("provide a command after --")
    try:
        log = open_log(args.log)
    except (OSError, ValueError) as exc:
        write(f"run-compact: {exc}\n", args.max_bytes)
        return 2
    with log:
        start = time.monotonic()
        try:
            code = subprocess.run(args.command[1:], stdout=log, stderr=subprocess.STDOUT).returncode
        except OSError as exc:
            code = 127 if isinstance(exc, FileNotFoundError) else 126
            log.write(f"run-compact: error: {exc}\n".encode("utf-8", errors="backslashreplace"))
            log.flush()
        except KeyboardInterrupt:
            code = 130
        elapsed = time.monotonic() - start
        size = os.fstat(log.fileno()).st_size
        log.seek(0)
        lines, tail, first_error, summary = scan_log(log, args.tail, args.max_bytes)
        path = os.path.abspath(log.name if args.log is None else args.log)
    code = code if code >= 0 else 128 - code
    headline = (f"exit_code={code}  wall_seconds={elapsed:.3f}\n"
                f"log_path={path}\nlog_bytes={size}  log_lines={lines}\n")
    if code == 0:
        tail = tail[-8:]
        pytest_summary = next((line for line in reversed(tail) if PYTEST_OK.match(line)), None)
        sections = [pytest_summary] if pytest_summary else tail
    elif summary:
        sections = summary + (["-- first error --", *first_error] if first_error else [])
    else:
        sections = first_error or tail
    detail = "\n".join(sections)
    output = headline + (detail + "\n" if detail else "")
    if args.max_bytes and len(output.encode("utf-8", errors="backslashreplace")) > args.max_bytes:
        suffix = "\n… summary truncated; see log_path.\n"
        if len((headline + suffix).encode("utf-8", errors="backslashreplace")) <= args.max_bytes:
            allowed = args.max_bytes - len(suffix.encode("utf-8"))
            prefix = output.encode("utf-8", errors="backslashreplace")[:allowed].decode("utf-8", "ignore")
            output = prefix.rstrip("\n") + suffix
    write(output, args.max_bytes)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
