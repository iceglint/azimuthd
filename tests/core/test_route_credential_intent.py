"""A credential source is selected for a route, not installed into every process."""
import asyncio
from pathlib import Path
import sys

import pytest

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.harnesses.codex.codex import CodexHarness
from azimuthd.harnesses.common.availability import classify_provider_error
from azimuthd.harnesses.common.common import environment
from azimuthd.harnesses.dsh.dsh_driver import failure_code
from harness_test_support import box, discard, session

PEER = Path(__file__).resolve().parents[1] / 'fixtures' / 'cortex' / 'route_credentials_peer.py'


async def test_codex_launch_receives_only_the_selected_route_credential(tmp_path):
    cases = [
        ('deepseek-flash', '', True, 'file'),
        ('deepseek-flash', 'explicit-test-value', True, 'explicit'),
        ('gpt-catalog-fixture', '', True, 'absent'),
        ('deepseek-flash', '', False, 'local_credentials_missing'),
    ]

    async def check(sub, model, explicit, create_file, expected):
        sub.mkdir()
        key_file = sub / 'provider.env'
        if create_file:
            key_file.write_text("export DEEPSEEK_API_KEY='file-test-value'\n")
        current = session(str(sub), model=model, dsh_api_key_file=str(key_file),
                          codex_prefix=[sys.executable, str(PEER)], codex_home=str(sub / 'codex'),
                          environment={'DEEPSEEK_API_KEY': explicit, 'OPENAI_API_KEY': ''},
                          turn_timeout=5, startup_timeout=5)
        harness = CodexHarness()
        try:
            if not create_file:
                with pytest.raises(CortexError) as raised:
                    await harness.run(current, box(), discard)
                assert raised.value.code == expected
                assert classify_provider_error('codex', raised.value)[0]
            else:
                result = await harness.run(current, box(), discard)
                assert result.parts[0].text == expected
            assert current.config['environment']['DEEPSEEK_API_KEY'] == explicit
        finally:
            await harness.close()

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(check(tmp_path / f'case-{idx}', *spec))
                 for idx, spec in enumerate(cases)]
    for task in tasks:
        task.result()


def test_dsh_launch_environment_uses_configured_file(tmp_path):
    key_file = tmp_path / 'provider.env'
    key_file.write_text("export DEEPSEEK_API_KEY='file-test-value'\n")
    current = session(str(tmp_path), backend='dsh', model='deepseek-v4-pro',
                      deepseek_api_key_file=str(key_file), environment={'DEEPSEEK_API_KEY': ''})
    assert environment(current, shared_python_env=None)['DEEPSEEK_API_KEY'] == 'file-test-value'
    assert 'file-test-value' not in str(current.config)


def test_dsh_missing_key_is_not_an_upstream_authentication_error():
    assert failure_code('Missing environment variable: `DEEPSEEK_API_KEY`.') == 'local_credentials_missing'
