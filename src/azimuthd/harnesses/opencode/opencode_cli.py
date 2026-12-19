"""Status, model discovery and native login in the Azimuthd-managed Profile."""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import subprocess

from azimuthd.core.edge.ports.contracts import CortexError, Session, Target
from azimuthd.harnesses.opencode.opencode import catalog
from azimuthd.harnesses.opencode.opencode_profile import executable, managed_environment, profile_dir, profile_initialized

NOTICE = ('Google AI Plan requires OAuth reconnection every 7 days. Gemini API Unpaid Services '
          'terms apply. Prompts, code, tool calls and responses may be used to improve Google products and models.')


def main(argv=None):
    parser = argparse.ArgumentParser(prog='azimuthctl opencode', description=__doc__)
    parser.add_argument('action', choices=('status', 'models', 'login'))
    parser.add_argument('--config', type=Path)
    parser.add_argument('--profile-dir', type=Path)
    parser.add_argument('--executable')
    args, extra = parser.parse_known_args(argv)
    if extra and args.action != 'login':
        parser.error('unrecognized arguments: ' + ' '.join(extra))
    if args.config:
        from azimuthd.core.host.lifecycle.daemon import load_config
        cfg = load_config(args.config)
    else:
        from azimuthd.core.edge.ports import paths
        cfg = {'state_dir': str(paths.resolve_state_dir())}
    if args.profile_dir:
        cfg['opencode_profile_dir'] = str(args.profile_dir)
    if args.executable:
        cfg['opencode_executable'] = args.executable
    session = Session('opencode-profile', Target('cli', 'local'), str(Path.cwd()), 'opencode', config=cfg)
    try:
        if args.action == 'login':
            print(NOTICE)
            print('Opening native OpenCode login in the managed Profile. Complete authorization in this terminal.')
            return subprocess.call([executable(cfg), '--standalone', 'auth', 'login', *extra],
                                   env=managed_environment(session, server=False))
        initialized = profile_initialized(cfg)
        choices = asyncio.run(catalog(session)) if initialized else {}
        providers = sorted({route['provider'] for route in choices.values()})
        result = {'profile_dir': str(profile_dir(cfg)), 'initialized': initialized, 'providers': providers}
        if args.action == 'models':
            from azimuthd.harnesses.common.model_policy import model_shorthands
            result['models'] = choices
            result['aliases'] = model_shorthands(choices)
        if 'google-ai-plan' in providers:
            result['notice'] = NOTICE
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (CortexError, OSError, TimeoutError):
        print('OpenCode Profile unavailable. Check the executable and managed Profile configuration.')
        return 1
