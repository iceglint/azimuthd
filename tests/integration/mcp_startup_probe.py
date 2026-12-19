"""Measure cold process startup through tools/list, not just process creation.

Run with PYTHONPATH=src and the same AZIMUTH_RT_* settings as the harness.
"""
import argparse
import json
from pathlib import Path
import statistics
import subprocess
import tempfile
import time


def measure(command):
    # Linux reports CPU time and runnable-queue delay separately per thread.
    # Keep these diagnostics outside the timed protocol exchange.
    caller = Path('/proc/thread-self/schedstat')
    before = int(caller.read_text().split()[1]) if caller.exists() else 0
    start = time.perf_counter_ns()
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            proc.stdin.write(b'{"jsonrpc":"2.0","id":1,"method":"initialize"}\n')
            proc.stdin.flush()
            assert json.loads(proc.stdout.readline())['result']['serverInfo']['name'] == 'cortex_task'
            initialized = time.perf_counter_ns()
            proc.stdin.write(b'{"jsonrpc":"2.0","method":"notifications/initialized"}\n'
                             b'{"jsonrpc":"2.0","id":2,"method":"tools/list"}\n')
            proc.stdin.flush()
            tools = json.loads(proc.stdout.readline())['result']['tools']
            ready = time.perf_counter_ns()
            after = int(caller.read_text().split()[1]) if caller.exists() else 0
            assert {'help', 'request'} <= {tool['name'] for tool in tools}
            status = Path(f'/proc/{proc.pid}/status').read_text().splitlines()
            rss = next(int(line.split()[1]) for line in status if line.startswith('VmRSS:'))
            cpu = delay = 0
            for task in Path(f'/proc/{proc.pid}/task').glob('*/schedstat'):
                try:
                    run, queued, _ = map(int, task.read_text().split())
                except FileNotFoundError:
                    continue
                cpu += run
                delay += queued
            proc.stdin.close()
            assert proc.wait(timeout=10) == 0
            return ((initialized - start) / 1e6, (ready - start) / 1e6, rss,
                    cpu / 1e6, delay / 1e6, (after - before) / 1e6)
        finally:
            if proc.poll() is None:
                proc.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rounds', type=int, default=10)
    parser.add_argument('--export-tools', type=Path, help='save the synthetic fixture for binary-only replay')
    parser.add_argument('--replay', type=Path, help='replay the fixture with ./azimuth-rt')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as scratch:
        database = str(Path(scratch) / 'core.sqlite3')
        url = 'http://127.0.0.1:1'
        prepare = time.perf_counter()
        if args.replay:
            command = ['./azimuth-rt', 'mcp-stdio', '--tools', args.replay.read_text(),
                       '--database', database, '--session', 'probe', '--api-url', url]
        else:
            from azimuthd.harnesses.common.common import task_mcp_command
            prepare = time.perf_counter()
            spec = task_mcp_command(dict(database=database, session_id='probe', api_url=url))
            command = [spec['command'], *spec['args']]
        print('command_prepare_ms', (time.perf_counter() - prepare) * 1000)
        if args.export_tools:
            args.export_tools.write_text(command[command.index('--tools') + 1])
        rows = [measure(command) for _ in range(args.rounds)]
        metrics = ('initialize_ms', 'initialize_list_ms', 'rss_kib', 'child_cpu_ms',
                   'child_thread_queue_sum_ms', 'caller_queue_ms')
        for name, values in zip(metrics, zip(*rows)):
            print(name, 'median', statistics.median(values), 'max', max(values), 'samples', values)


if __name__ == '__main__':
    main()
