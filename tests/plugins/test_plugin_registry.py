import json
from contextlib import closing
from importlib.metadata import EntryPoint
import sys

import httpx
from fastapi import APIRouter

from azimuthd.core.host.lifecycle import cli
from azimuthd.core.capabilities.plugins import plugin_registry
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import ContextSection, Session, Target
from azimuthd.core.custody.outbox.delivery import Delivery
from azimuthd.core.host.composition.event_sdk import EventClient
from azimuthd.core.cognition.projection.prompts import build_plan_sync
from azimuthd.core.host.composition.ledger import Store


def test_core_cli_with_no_plugin_load(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv('AZIMUTHD_PLUGINS', 'none')
    monkeypatch.setattr(plugin_registry, '_load',
                        lambda _: (_ for _ in ()).throw(AssertionError('loaded a disabled plugin')))
    root = tmp_path / 'standalone'
    cli.main(['init', '--data-dir', str(root), '--api-url', 'http://127.0.0.1:1', '--json'])
    assert json.loads(capsys.readouterr().out)['ok']
    assert not (root / 'profile-preferences.json').exists()
    cfg = root / 'config.json'
    cli.main(['doctor', '--config', str(cfg), '--json'])
    assert json.loads(capsys.readouterr().out)['ok']
    cli.main(['chat', '--config', str(cfg), '--once', 'ping'])
    assert 'ping' in capsys.readouterr().out


async def test_core_without_site_plugin_has_no_integration_routes(tmp_path, monkeypatch):
    monkeypatch.setenv('AZIMUTHD_PLUGINS', 'none')
    with closing(Store(tmp_path / 'state.db')) as store:
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            for route in ('integrate', 'integration'):
                assert (await client.get(f'/cortex/v1/{route}/status/job')).status_code == 404


async def test_same_discovered_plugin_mounts_context_cli_http_control_and_event(tmp_path, monkeypatch, capsys):
    observations = []
    router = APIRouter()

    @router.get('/probe')
    async def probe():
        return {'status': 'mounted'}

    def cli_hook(sub):
        sub.add_parser('probe').set_defaults(handler=lambda _: {'status': 'invoked'}, json=True)

    control_handler = object()
    plugin = plugin_registry.Plugin(
        cli=cli_hook, http=lambda api: router,
        context=lambda session, request: plugin_registry.ContextContribution((
            ContextSection('example', 'plugin text', 'fixture', static_key='sample'),
        )),
        controls={str: control_handler},
        event=lambda config, store, row: observations.append(row['event_id']),
    )

    monkeypatch.setattr(sys.modules[__name__], 'PROBE_PLUGIN', plugin, raising=False)
    entry = EntryPoint('probe', f'{__name__}:PROBE_PLUGIN', plugin_registry.GROUP)
    monkeypatch.setattr(plugin_registry, '_discover', lambda: {'probe': entry})
    cli.main(['probe'])
    assert json.loads(capsys.readouterr().out) == {'status': 'invoked'}
    with closing(Store(tmp_path / 'state.db')) as store:
        session = Session('example', Target('mock', 'local'), str(tmp_path), 'mock')
        assert build_plan_sync(session).get('sample').text == 'plugin text'
        assert plugin_registry.control({}, str) is control_handler
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            assert (await client.get('/probe')).json() == {'status': 'mounted'}
        events = EventClient(store=store)
        for _ in range(2):
            events.publish('plugin.sample', 'subject', {}, event_id='deduplicated')
        assert observations == ['deduplicated']
