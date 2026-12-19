"""Stable source launcher; no Core runtime, generation image or Store import."""
import argparse
import asyncio
import fcntl
import importlib
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('platform', choices=('qq', 'slack'))
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--preflight', action='store_true', help='validate Slack listener inputs without connecting')
    args = parser.parse_args()
    root = json.loads(args.config.read_text())
    if args.preflight:
        if args.platform != 'slack':
            parser.error('--preflight is available for the Slack listener')
        preflight = importlib.import_module('azimuthd.surfaces.' + args.platform + '.product.settings').preflight
        try:
            print(f'Slack listener preflight passed: {preflight(root)}')
        except (ValueError, OSError, KeyError) as exc:
            parser.error(str(exc))
        return
    # Capture version and eagerly load the small, source-only dependency graph
    # under the same checkout lock. Later Core checkout switches do not reload
    # the running source process or read its implementation from disk again.
    if not root.get('checkout'):
        from importlib.metadata import version
        root['_loaded_generation'] = {'package_version': version('azimuthd')}
        module = importlib.import_module('azimuthd.surfaces.' + args.platform + '.source.listener')
    else:
        with (Path(root['state_dir']) / 'checkout.lock').open('a+') as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
            commit = subprocess.check_output(['git', '-C', root['checkout'], 'rev-parse', 'HEAD'], text=True).strip()
            dirty = bool(subprocess.check_output(['git', '-C', root['checkout'], 'status', '--porcelain'], text=True).strip())
            root['_loaded_generation'] = {'git_commit': commit, 'worktree_dirty': dirty}
            module = importlib.import_module('azimuthd.surfaces.' + args.platform + '.source.listener')
    asyncio.run(module.run(root))


if __name__ == '__main__':
    main()
