"""Defensive contract tests; no external network or deployment access."""
from pathlib import Path
from types import SimpleNamespace
import json
from dataclasses import asdict
import shutil
import wave

import httpx
import pytest

from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.capabilities.media.media import MediaAdapter, existing_part
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.edge.http.task_mcp import TaskTools
from azimuthd.core.authority.grant import TurnGrant
from azimuthd.core.authority.task_authority import grant_for
from azimuthd.core.exposure.profile import PUBLIC, profile_from_grant
from route_test_support import install_routes


class Platform:
    async def history(self, target, **kwargs):
        return {'channel': target.channel}

    async def media(self, target, reference):
        return {'channel': target.channel, 'reference': reference}


@pytest.mark.asyncio
async def test_session_read_and_discover_edges(tmp_path):
    store = Store(tmp_path / 'state.db')
    sessions = {
        'source': Target('qq', '1'),
        'allowed': Target('slack', 'C1'),
        'denied': Target('slack', 'C2'),
        'listed': Target('slack', 'C3'),
        'sibling': Target('qq', '1', 'other'),
    }
    expected = 'qq:1'
    remote = {'slack:C1', 'slack:C3'}
    actions = frozenset({'read', 'discover', 'cross_session'})

    class ScopedReads:
        def compile(self, principal, field, audience, context):
            assert principal.verified and principal.actor == 'qq:42' and field == expected
            return TurnGrant(audience, api_surfaces=PUBLIC | {'c2c_send'},
                             allowed_actions=actions, target_fields={expected} | remote,
                             field_actions={expected: actions - {'cross_session'}})

    store.policy_compiler = ScopedReads()
    for sid, target in sessions.items():
        # Keep the explicitly authorized private read, but only a shared
        # authorized peer is discoverable from this shared source.
        access = 'semi_public' if sid in {'source', 'listed'} else 'private'
        store.put_session(Session(sid, target, str(tmp_path), config={'access': access}))
    app = create_app(store, Delivery(store, {'qq': Platform(), 'slack': Platform()}), run_delivery=False)
    store.ingest('source', 'native-read', (Part('text', text='read allowed history'),), actor='42')
    turn = store.take_box('source')
    auth = {'X-Azimuth-Task': store.issue_lease('source', turn.turn_id)}
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test', headers=auth) as c:
            for endpoint in ['history', 'media']:
                for sid in ['source', 'allowed', 'listed']:
                    response = await c.get('/cortex/v1/' + endpoint, params={'session_id': sid, 'reference': '123'})
                    assert response.status_code == 200 and response.json()['channel'] == sessions[sid].channel
                excluded = [await c.get('/cortex/v1/' + endpoint,
                                        params={'session_id': sid, 'reference': '123'})
                            for sid in ['denied', 'sibling', 'missing']]
                assert all(r.status_code == 404 and r.json() == excluded[-1].json() for r in excluded)
            response = await c.get('/cortex/v1/media', params={'reference': '{"kind":"image"}'})
            assert response.status_code == 400 and response.json()['error']['code'] == 'invalid_media_reference'
            response = await c.get('/cortex/v1/targets')
            assert {v['session_id'] for v in response.json()['targets']} == {'source', 'listed'}
            for query in ['allowed', 'denied', 'missing']:
                assert (await c.get('/cortex/v1/targets', params={'query': query})).json() == {'targets': []}
    finally:
        store.close()


@pytest.mark.asyncio
async def test_semi_public_coordinator_without_target_grant(tmp_path):
    """A coordinator route and worker markers do not confer target-field authority."""
    store = Store(tmp_path / 'state.db')
    coordinator = {'access': 'semi_public', 'qq_thread_mode': 'coordinator',
                   'coordinator_slack_channel': 'C1'}
    marker = {'coordinator_slack_worker': True, 'coordinator_qq_group': '1'}
    sessions = {
        'root': (Target('qq', '1'), coordinator),
        'sibling': (Target('qq', '1', '10'), coordinator),
        'channel': (Target('slack', 'C1'), {}),
        'child': (Target('slack', 'C1', '1.000001'), {**marker, 'c2c_parent_session_id': 'root'}),
        'grandchild': (Target('slack', 'C1', '1.000002'), {**marker, 'c2c_parent_session_id': 'child'}),
        'private': (Target('slack', 'C1', '1.000003'), {'c2c_parent_session_id': 'root'}),
        'foreign': (Target('slack', 'C1', '1.000004'), {**marker, 'coordinator_qq_group': '2'}),
        'unbound': (Target('slack', 'C2', '1.000005'), marker),
        'other_qq': (Target('qq', '2'), {}),
    }
    for sid, (target, config) in sessions.items():
        store.put_session(Session(sid, target, str(tmp_path), config=config))
    routes = install_routes(store, tmp_path, qq={'1': {'workspace': str(tmp_path), 'access': 'semi_public'}})
    authority_config = {'authority_policy': {'rules': [
        {'user': 'qq:42', 'field': 'qq:1', 'level': 'member'},
    ]}}
    app = create_app(store, Delivery(store, {'qq': Platform(), 'slack': Platform()}),
                     route_table=routes, service_config=authority_config, run_delivery=False)
    store.ingest('root', 'native-input', (Part('text', text='dispatch work'),), actor='42', target=sessions['root'][0])
    turn = store.take_box('root')
    root = store.session('root')
    grant = grant_for(store, root, turn_id=turn.turn_id)
    scoped = app.state.build_scoped_app(profile_from_grant(grant), binding=root)
    auth = {'X-Azimuth-Task': store.issue_lease('root', turn.turn_id)}
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(scoped), base_url='http://test', headers=auth) as c:
            async def send(sid, mode='c2c'):
                target = sessions[sid][0] if sid in sessions else Target('slack', 'C1', '1.000006')
                return await c.post('/cortex/v1/send', json={
                    'request_key': mode + '-' + sid, 'mode': mode,
                    'target': {'platform': target.platform, 'channel': target.channel, 'thread': target.thread},
                    'parts': [{'kind': 'text', 'text': 'test'}],
                })

            for sid in ['channel', 'child', 'grandchild', 'private', 'foreign', 'unbound', 'other_qq', 'missing']:
                result = await send(sid)
                assert result.status_code == 403, result.text
                assert result.json()['detail']['code'] == 'task_context_access'
            assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
            assert (await send('sibling')).status_code == 202
            assert (await send('sibling', 'display')).status_code == 202
            for sid in ['channel', 'child']:
                assert (await send(sid, 'display')).status_code == 403
            for endpoint in ['history', 'media']:
                for sid in ['channel', 'child', 'sibling']:
                    assert (await c.get('/cortex/v1/' + endpoint,
                                        params={'session_id': sid, 'reference': '123'})).status_code == 404
            assert {v['session_id'] for v in (await c.get('/cortex/v1/targets')).json()['targets']} == {'root'}
    finally:
        store.close()


@pytest.mark.asyncio
async def test_admin_route_identity_is_not_a_task_lease(tmp_path):
    token_file = tmp_path / 'admin.token'
    token_file.write_text('isolated-admin')
    token_file.chmod(0o600)
    store = Store(tmp_path / 'state.db')
    routes = SimpleNamespace(reload=lambda **kwargs: None, summary=lambda: {'loaded': True})
    app = create_app(store, Delivery(store, {}), service_config={'admin_token_file': str(token_file)},
                     route_table=routes, run_delivery=False)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as c:
            url = '/cortex/v1/routes/reload'
            assert (await c.post(url)).status_code == 403
            assert (await c.post(url, headers={'X-Cortex-Admin': 'isolated-admin'})).json()['loaded']
            token_file.chmod(0o644)
            assert (await c.post(url, headers={'X-Cortex-Admin': 'isolated-admin'})).status_code == 403
    finally:
        store.close()


def test_harness_environment_keeps_provider_and_network_settings(tmp_path, monkeypatch):
    from azimuthd.harnesses.common.common import environment
    secret_names = ['SLACK_APP_TOKEN', 'slack_signing_secret', 'QQ_BOT_ACCESS_TOKEN', 'ONEBOT_ACCESS_TOKEN',
                    'CORTEX_ADMIN_TOKEN_FILE', 'CORTEX_SERVICE_TOKEN']
    for name in secret_names:
        monkeypatch.setenv(name, 'adapter-only')
    monkeypatch.setenv('HTTPS_PROXY', 'http://proxy.example')
    session = Session('s', Target('local', 's'), str(tmp_path), 'codex', config={
        'provider': 'relay',
        'custom_providers': {'relay': {'api_key_env': 'RELAY_KEY', 'wire_api': 'responses',
                                        'base_url': 'http://relay.example/v1'}},
        'environment': {'RELAY_KEY': 'test-provider-key', 'SLACK_BOT_TOKEN': 'stale-session-token'},
    })
    env = environment(session, shared_python_env=None)
    assert not (set(env) & {*secret_names, 'SLACK_BOT_TOKEN'})
    assert (env['RELAY_KEY'], env['HTTPS_PROXY']) == ('test-provider-key', 'http://proxy.example')


def test_http_custom_provider_is_configured_and_warns_without_values():
    from azimuthd.harnesses.common.custom_provider import cleartext_diagnostics, codex_custom_overrides
    cfg = {'provider': 'relay', 'custom_providers': {'relay': {
        'api_key_env': 'RELAY_KEY', 'base_url': 'http://relay.example/v1', 'wire_api': 'responses',
    }}}
    env = {'RELAY_KEY': 'test-provider-key'}
    assert codex_custom_overrides(cfg, env)['model_providers.relay.base_url'] == 'http://relay.example/v1'
    warning, = cleartext_diagnostics(cfg, env)
    assert 'http://relay.example' in warning and '/v1' not in warning and env['RELAY_KEY'] not in warning
    cfg['custom_providers']['relay']['base_url'] = 'https://relay.example/v1'
    assert not list(cleartext_diagnostics(cfg, env))


def test_cache_resolution_checks_real_path_and_mcp_honors_byte_budget(tmp_path):
    directory = tmp_path / 'cache'
    directory.mkdir()
    image = directory / 'cached.png'
    image.write_bytes(b'image bytes')
    sibling = tmp_path / 'separate.png'
    sibling.write_bytes(b'other')
    alias = directory / 'alias.png'
    alias.symlink_to(sibling)
    assert existing_part({'path': str(alias)}, {}, roots=[directory]) is None
    part = existing_part({'path': str(image)}, {}, roots=[directory])
    with pytest.raises(ValueError, match='mcp_image_max_bytes'):
        TaskTools.image_content({'path': part.path}, 5)
    assert TaskTools.image_content({'path': part.path}, 11).mimeType == 'image/png'


@pytest.mark.asyncio
async def test_qq_policy_resolves_platform_selectors_and_checks_network_destinations(tmp_path):
    from azimuthd.surfaces.qq.product.media import MediaAdapter as QQMediaAdapter
    session = Session('s', Target('qq', '1'), str(tmp_path))
    adapter = QQMediaAdapter('qq', tmp_path, config={'media_gateway_urls': ['http://127.0.0.1:9010']})
    try:
        with pytest.raises(CortexError, match='invalid_media_reference'):
            await adapter.references(session, {'kind': 'image'})
        dest, _, _ = await adapter._download_destination('http://127.0.0.1:9010')
        assert dest.port == 9010
        with pytest.raises(CortexError, match='media_destination_forbidden'):
            await adapter._download_destination('http://127.0.0.1:9011')
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_download_over_budget_cleans_up_and_can_be_raised(tmp_path):
    class Adapter(MediaAdapter):
        def _identity(self, session, ref):
            return self.directory / 'media'

        async def resolve(self, session, ref):
            return {'url': 'https://media.example/sample.png', 'kind': 'image'}

        def _legacy_lookup(self, session, ref):
            return None

    class ImageStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'a' * 4
            yield b'b' * 4

    def respond(request):
        return httpx.Response(200, headers={'content-type': 'image/png'}, stream=ImageStream())

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        cfg = {'download_max_bytes': 6}
        adapter = Adapter('slack', tmp_path, config=cfg, client=client)
        session = Session('s', Target('slack', 'C1'), str(tmp_path))
        with pytest.raises(CortexError, match='task_transfer_limit'):
            await adapter.prepare(session, [{}])
        assert not list(tmp_path.rglob('.download-*')) and not list(tmp_path.rglob('result.json'))
        cfg['download_max_bytes'] = 8
        part, = await adapter.prepare(session, [{}])
        assert Path(part.path).read_bytes() == b'aaaabbbb'


@pytest.mark.skipif(shutil.which('ffmpeg') is None, reason='requires local ffmpeg')
def test_whisper_bounds_decoded_pcm_on_real_audio(tmp_path):
    np = pytest.importorskip('numpy')
    from azimuthd.harnesses.voice.local_whisper_worker import AudioBudgetExceeded, decode_samples
    audio = tmp_path / 'tone.wav'
    with wave.open(str(audio), 'wb') as output:
        output.setparams((1, 2, 16000, 0, 'NONE', 'not compressed'))
        output.writeframes(b'\0\0' * 1600)
    with pytest.raises(AudioBudgetExceeded):
        decode_samples(audio, 1000, np)
    assert len(decode_samples(audio, 1600, np)) == 1600


@pytest.mark.asyncio
async def test_publisher_write_is_configuration_scoped(tmp_path):
    store = Store(tmp_path / 'publisher.db')
    primary = Target('slack', 'C1')
    alternate = Target('slack', 'C2')
    for target in (primary, alternate):
        store.put_session(Session(target.channel, target, str(tmp_path), config={'access': 'private'}))
    config = {
        'services': {'publisher': {'credential': 'fixture-publisher', 'delegate': 'automation:notice',
                                   'workspace': str(tmp_path), 'default_target': asdict(primary)}},
        'authority_policy': {'subjects': {'automation:notice': {
            'allowed_actions': ['c2c_send'], 'target_fields': ['slack:C1'],
            'send_limits': [{'field': 'slack:C1', 'mode': 'c2c', 'address': 'new_thread',
                             'key_prefix': 'notice:'}],
        }}},
    }
    class CapturePublisher:
        def conversation_target(self, target, receipt):
            return Target(target.platform, target.channel, '10.000001')

        async def send(self, target, part, key, receipt, checkpoint):
            assert target.platform == 'slack' and target.channel == 'C1'
            return {'confirmed': True, 'message_id': '10.000001'}

    delivery = Delivery(store, {'slack': CapturePublisher()})
    app = create_app(store, delivery, service_config=config, run_delivery=False)
    auth = {'X-Azimuth-Service': 'fixture-publisher'}
    body = {'request_key': 'notice:day', 'mode': 'c2c', 'destination': 'new_thread',
            'target': asdict(primary), 'parts': [{'kind': 'text', 'text': 'ready'}]}
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app, client=('127.0.0.1', 1)),
                                     base_url='http://test', headers=auth) as c:
            for patch in ({'target': asdict(alternate)}, {'model': 'alternate'}, {'request_key': 'other:day'}):
                denied = await c.post('/v1/send', json=body | patch)
                assert denied.status_code == 403, denied.text
            assert store.db.execute('SELECT count(*) FROM deliveries').fetchone()[0] == 0
            accepted = await c.post('/v1/send', json=body)
            assert accepted.status_code == 202, accepted.text
            row = store.delivery(accepted.json()['delivery_id'])
            assert Target(**row['target']) == primary
            assert row['parts'][0]['text'] == 'ready'
            assert json.loads(row['request'])['caller_service'] == 'publisher'
            assert await delivery.once()
            settled = store.delivery(row['delivery_id'])
            assert settled['state'] == 'delivered', settled['error']
            assert Target(**settled['target']) == Target('slack', 'C1', '10.000001')
            inbound = store.db.execute('SELECT parts,source_context FROM inbox WHERE item_id=?',
                                       (settled['target_item'],)).fetchone()
            assert [piece['text'] for piece in json.loads(inbound['parts'])][-1] == 'ready'
            assert json.loads(inbound['source_context'])['caller_service'] == 'publisher'
    finally:
        store.close()


@pytest.mark.parametrize('location', ['inside', 'outside', 'escaping_symlink'])
async def test_slack_legacy_materialization_respects_media_roots(tmp_path, location):
    from azimuthd.surfaces.slack.product.media import MediaAdapter as SlackMediaAdapter

    archive = tmp_path / 'image-inputs'
    archive.mkdir()
    original = (archive if location == 'inside' else tmp_path) / 'record.ogg'
    original.write_bytes(b'legacy audio')
    path = original
    if location == 'escaping_symlink':
        path = archive / 'record-link.ogg'
        path.symlink_to(original)
    # A neighboring DB must not authorize its entire parent as a media root.
    config = {'legacy_db': str(tmp_path / 'legacy.sqlite3')}
    session = Session('s', Target('slack', 'C1'), str(tmp_path))
    async def files_info(method, *, file):
        return {'file': {'url_private_download': 'https://media.example/audio'}}
    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda _: httpx.Response(200, content=b'fresh audio', headers={'Content-Type': 'audio/ogg'})
    )) as client:
        adapter = SlackMediaAdapter('slack', tmp_path / 'inbound-media', config=config,
                                    slack=files_info, client=client)
        ref = {'kind': 'audio', 'file_id': 'F1', 'local_audio': str(path)}
        cached = adapter._legacy_lookup(session, ref)
        assert (cached is not None) == (location == 'inside')
        part = await adapter.materialize(session, ref)
        assert Path(part.path).read_bytes() == (b'legacy audio' if location == 'inside' else b'fresh audio')
        if location != 'inside':
            assert Path(part.path).is_relative_to(adapter.directory)
