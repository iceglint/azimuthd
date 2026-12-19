"""Use actual subprocess peers for native account, family and backend fallback."""
import asyncio
from dataclasses import replace
import json
import sys

import pytest

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.harnesses import FallbackHarness
from test_agy_acp_continuity import MODEL, SECONDARY, PEER, discard, launch, run, transcript

P, S, P_ALT, S_ALT = (f'{who}:{model}' for model in (MODEL, SECONDARY) for who in ('primary', 'second'))
CODEX = PEER.with_name('codex_custody_app_server.py')


def account_homes(root):
    homes = {}
    for ident in ('primary', 'second'):
        home = root / ident
        cli = home / '.gemini' / 'antigravity-cli'
        cli.mkdir(parents=True)
        (cli / 'antigravity-oauth-token').write_text(json.dumps({'token': ident}))
        homes[ident] = {'home': str(home)}
    cli = root / 'primary' / '.gemini'
    (cli / 'antigravity-cli' / 'settings.json').write_text('{"showTips": false}')
    (cli / 'config').mkdir()
    (cli / 'config' / 'mcp_config.json').write_text('{"mcpServers": {}}')
    accounts = root / 'accounts.json'
    accounts.write_text(json.dumps({'accounts': homes}))
    return accounts


ROUTE_CASES = [
    ('agy', 'no-cross-backend', [P], [P, S], []),
    ('agy', 'two', [P, S, P_ALT], [P, S, P_ALT, S_ALT], [SECONDARY]),
    ('agy', 'no-family', [P, S], [P, S, 'dsh'], ['deepseek-flash']),
    ('agy', 'one', [P], [P, P_ALT], [SECONDARY]),
    ('agy', 'one', [P, P_ALT], [P, P_ALT, 'dsh'], [SECONDARY, 'deepseek-flash']),
    ('agy', 'one', {P: 'HTTP 401 invalid_grant'}, [P, 'dsh'], ['deepseek-flash']),
    ('agy', 'two', [P, S, P_ALT, S_ALT, 'dsh'], [P, S, P_ALT, S_ALT, 'dsh', 'codex'],
     [SECONDARY, 'deepseek-flash', 'default']),
    ('codex', 'one', ['codex'], ['codex', P], [MODEL]),
    ('codex', 'two', ['codex', P], ['codex', P, S], [MODEL]),
    ('codex', 'one', ['codex', P], ['codex', P, P_ALT], [MODEL, SECONDARY]),
    ('codex', 'two', ['codex', P, S, P_ALT, S_ALT],
     ['codex', P, S, P_ALT, S_ALT, 'dsh'], [MODEL, SECONDARY, 'deepseek-flash']),
]


async def test_fallback_stops_only_on_an_available_route(tmp_path):
    async with asyncio.TaskGroup() as group:
        tasks = []
        for idx, spec in enumerate(ROUTE_CASES):
            sub = tmp_path / f'route-{idx}'
            sub.mkdir()
            tasks.append(group.create_task(_check_route(sub, *spec), name=f'route-{idx}'))
    for task in tasks:
        task.result()


async def _check_route(tmp_path, primary, accounts, failures, routes, notices):
    failures = dict.fromkeys(failures, 'quota') if isinstance(failures, list) else failures
    registry = account_homes(tmp_path)
    if accounts == 'one':
        registry.unlink()
    (tmp_path / 'scenario.json').write_text(json.dumps({'scenario': 'routes', 'failures': failures}))
    (tmp_path / 'mode.txt').write_text('quota' if 'codex' in failures else 'history')
    config = {'model': MODEL, 'agy_family_fallback_model': '' if accounts == 'no-family' else SECONDARY}
    plan = ([{'harness': 'agy', 'model': MODEL}] if primary == 'codex' else []) + (
        [] if accounts in {'no-family', 'no-cross-backend'} else [{'harness': 'agy', 'model': SECONDARY}])
    if accounts != 'no-cross-backend':
        plan += [{'harness': 'dsh', 'model': 'deepseek-flash'}]
        if primary != 'codex' and routes[-1] == 'codex':
            plan += [{'harness': 'codex', 'model': 'default'}]
    old_state = tmp_path / 'provider-state.json'
    legacy = b'{"providers":{"agy":{"until":4102444800}}}'
    clean = routes == ['codex', P]
    if not clean:
        old_state.write_bytes(legacy)
    current = launch(tmp_path, tmp_path / 'primary', preferred_harness=primary,
                     model=MODEL if primary == 'agy' else 'default', provider_failover_state=str(old_state),
                     agy_accounts_file=str(registry), no_fallback=accounts == 'no-cross-backend',
                     **({'fallback_harnesses': ['agy']} if clean else {'model_fallbacks': plan}),
                     harnesses={'agy': config,
                        'codex': {'codex_prefix': [sys.executable, str(CODEX)]},
                        'dsh': {'dsh_executable': str(PEER), 'environment': {'DEEPSEEK_API_KEY': 'test-key',
                                                                          'HOME': str(tmp_path / 'primary')}}})
    current = replace(current, harness=primary)
    events = []

    async def emit(event):
        events.append(event)

    runner = FallbackHarness(current)
    try:
        outcome = await run(runner, current, 'Answer once', emit)
    finally:
        await runner.close()
    expected = ['Recorded the first result'] if routes[-1] == 'codex' else ['Finished via ' + routes[-1]]
    assert [p.text for p in outcome.parts] == expected
    wire = [frame for frame in transcript(tmp_path) if frame['method'] == 'session/prompt']
    seen = [f"{entry['account']}:{entry['model']}" if entry['backend'] == 'agy' else 'dsh' for entry in wire]
    assert seen == [route for route in routes if route != 'codex']
    if 'codex' in routes:
        assert (tmp_path / 'native.log').read_text().splitlines() == ['thread/start', 'turn/start']
    assert [e.data['to_model'] for e in events if e.data.get('phase') == 'fallback'] == notices
    if clean:
        assert not old_state.exists() and not old_state.with_suffix('.json.lock').exists()
    else:
        assert old_state.read_bytes() == legacy
    if routes[-1] == S:
        from azimuthd.harnesses.agy.agy_accounts import materialized_home
        configured = materialized_home({'id': 'second', 'home': str(tmp_path / 'second')}, tmp_path / 'primary')
        agy = '.gemini/antigravity-cli'
        assert (configured / agy / 'settings.json').read_text() == '{"showTips": false}'
        assert (configured / '.gemini/config/mcp_config.json').read_text() == '{"mcpServers": {}}'
        assert json.loads((configured / agy / 'antigravity-oauth-token').read_text())['token'] == 'second'
        assert not (configured / agy / 'conversations').is_symlink()
