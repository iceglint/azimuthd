"""Bounded, process-identifiable runtime snapshots for local service probes."""
import asyncio
import json
import os
from pathlib import Path
import time


def write_snapshot(config, name, **state):
    path = Path(config['state_dir']) / (name + '-health.json')
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps({'service': 'cortex-' + name,
        'pid': os.getpid(), 'heartbeat': time.time(),
        'loaded_generation': config.get('_loaded_generation'), **state}))
    temporary.replace(path)


async def heartbeat(config, stop, name, *, interval=5):
    while not stop.is_set():
        write_snapshot(config, name, running=True)
        try: await asyncio.wait_for(stop.wait(), interval)
        except asyncio.TimeoutError: pass
