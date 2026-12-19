"""Reconcile execution-unit process placement without restarting a live harness."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class _Process:
    parent: int
    birth: int
    exe: Path
    argv: tuple[str, ...]


def _stat(path):
    fields = (path / 'stat').read_text().rsplit(')', 1)[1].split()
    return int(fields[1]), int(fields[19])  # PPID, kernel start time


def _process(path):
    try:
        parent, birth = _stat(path)
        argv = tuple(os.fsdecode(arg) for arg in (path / 'cmdline').read_bytes().rstrip(b'\x00').split(b'\x00'))
    except (OSError, IndexError, ValueError):
        return None
    try:
        exe = (path / 'exe').readlink()
    except OSError:
        exe = Path()
    return _Process(parent, birth, exe, argv)


def _codex_app_server(args):
    # Core places -c KEY=VALUE overrides before the subcommand.
    while args[:1] == ('-c',) and len(args) >= 2:
        args = args[2:]
    return args[:1] == ('app-server',)


def _codex_binary(proc):
    return proc.exe.name == 'codex' and _codex_app_server(proc.argv[1:])


def _codex_wrapper(proc):
    return (proc.exe.name == 'node' and len(proc.argv) > 2 and _codex_app_server(proc.argv[2:])
            and Path(proc.argv[1]).name in {'codex', 'codex.js'})


def _acp_harness(proc):
    return ((proc.exe.name == 'agy' and proc.argv[1:2] == ('acp',))
            or (proc.exe.name == 'node' and proc.argv[2:4] == ('--profile', 'acp')
                and Path(proc.argv[1]).parts[-4:] == ('@deepseek-ai', 'dsh', 'lib', 'bin.js')))


def _task_mcp(proc):
    if proc.argv[1:2] == ('mcp-stdio',):
        # /proc still names the old image after an atomic replacement.
        exe = Path(str(proc.exe).removesuffix(' (deleted)'))
        if exe.name != 'azimuth-rt':
            from azimuthd.tools.process.native_runtime import runtime_file
            try:
                if exe != runtime_file():
                    return False
            except (OSError, RuntimeError):
                return False
        return {'--database', '--session', '--api-url'}.issubset(proc.argv[2:])
    if not proc.exe.name.startswith('python'):
        return False
    argv = tuple(arg for arg in proc.argv[1:] if arg not in {'-I', '-B'})
    if len(argv) >= 2 and argv[0] == '-m' and argv[1] in ('azimuthd.core.edge.http.task_mcp', 'cortex.task_mcp'):
        args = argv[2:]
    elif argv and Path(argv[0]).name == 'cortex-task-mcp.py':
        args = argv[1:]
    else:
        return False
    return {'--database', '--session', '--api-url'}.issubset(args)


def _host_processes(processes, worker_pid, host):
    direct = {pid for pid, proc in processes.items() if proc.parent == worker_pid}
    wrappers = {pid for pid in direct if _codex_wrapper(processes[pid])}
    codex = {pid for pid, proc in processes.items()
             if (pid in direct or proc.parent in wrappers) and _codex_binary(proc)}
    code_mode = {
        pid for pid, proc in processes.items()
        if proc.parent in codex and proc.exe.parent == processes[proc.parent].exe.parent
        and proc.exe.name == 'codex-code-mode-host' and proc.argv[1:2] == ('--listen',)
    }
    # Keep direct launchers, including custom harnesses, as before. Only
    # recognized launchers are eligible to move back from the tools plane.
    acp = {pid for pid in direct if _acp_harness(processes[pid])}
    mcp_parents = (direct & host) | codex | code_mode | acp
    mcp = {pid for pid, proc in processes.items() if proc.parent in mcp_parents and _task_mcp(proc)}
    return {worker_pid} | (direct & host) | wrappers | codex | code_mode | acp | mcp


def sweep_host_tool_descendants(group: Path, worker_pid: int, *, proc_root=Path('/proc')) -> int:
    """Place tool descendants and repair old misclassified hosts in this unit."""
    if not isinstance(worker_pid, int) or worker_pid <= 0:
        return 0
    host_procs = group / 'host' / 'cgroup.procs'
    tools_procs = group / 'tools' / 'cgroup.procs'
    try:
        host = {int(pid) for pid in host_procs.read_text().split()}
        tools = {int(pid) for pid in tools_procs.read_text().split()}
    except (OSError, ValueError):
        return 0
    if worker_pid not in host:
        return 0
    processes = {}
    for pid in (host | tools) - {worker_pid}:
        if (proc := _process(proc_root / str(pid))) is not None:
            processes[pid] = proc
    protected = _host_processes(processes, worker_pid, host)
    moved = 0
    for pid, proc in processes.items():
        path = proc_root / str(pid)
        try:
            if pid in protected:
                adj = path / 'oom_score_adj'
                if (pid in tools or adj.read_text().strip() == '300') and _stat(path) == (proc.parent, proc.birth):
                    # The unit's inherited OOMScoreAdjust=-300 is the
                    # unprivileged lower bound, even after a tool raised it.
                    adj.write_text('-300\n')
                    if pid in tools:
                        host_procs.write_text(f'{pid}\n')
            elif pid in host and _stat(path) == (proc.parent, proc.birth):
                tools_procs.write_text(f'{pid}\n')
                moved += 1
                (path / 'oom_score_adj').write_text('300\n')
        except (OSError, IndexError, ValueError):
            # Short-lived tools and concurrent exits are normal.
            continue
    return moved
