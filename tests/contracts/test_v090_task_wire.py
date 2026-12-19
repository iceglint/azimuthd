import asyncio
from contextlib import closing
import json
import os
from pathlib import Path

import httpx
import pytest

from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.edge.ports.task_wire import CREDENTIAL_KINDS
from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.host.composition.message_app import create_app
from azimuthd.core.host.composition.route_bindings import StoredBindings
from azimuthd.surfaces.qq.product.progress_box import _SENSITIVE_TOKEN_RE


@pytest.mark.asyncio
async def test_history_path_alias_requires_canonical_task_credential(tmp_path):
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        store.put_session(Session('native', Target('mock', 'local'), str(tmp_path)))
        store.ingest('native', 'original-input', (Part('text', text='发生什么了？'),))
        token = store.issue_lease('native', store.take_box('native').turn_id)
        class LocalHistory:
            async def history(self, target, **_):
                return {'messages': [{'text': '发生什么了？'}]}

        app = create_app(store, Delivery(store, {'mock': LocalHistory()}), run_delivery=False,
                         session_bindings=StoredBindings(store))
        transport = httpx.ASGITransport(app=app, client=('127.0.0.1', 1))
        async with httpx.AsyncClient(transport=transport, base_url='http://core') as client:
            payload = {'messages': [{'text': '发生什么了？'}]}
            for path in ('/v1/history', '/cortex/v1/history'):
                accepted = await client.get(path, headers={'X-Azimuth-Task': token})
                assert accepted.status_code == 200, accepted.text
                assert accepted.json() == payload
                old_only = await client.get(path, headers={'X-Cortex-Task': token})
                assert old_only.status_code == 401, old_only.text
                both = await client.get(path, headers={
                    'X-Azimuth-Task': token, 'X-Cortex-Task': 'invalid-old'})
                assert both.status_code == 200 and both.json() == payload
                denied = await client.get(path, headers={
                    'X-Azimuth-Task': 'invalid-new', 'X-Cortex-Task': token})
                assert denied.status_code == 401, denied.text
            schema = (await client.get('/openapi.json')).json()
            assert '/v1/history' in schema['paths'] and '/cortex/v1/history' not in schema['paths']
            params = schema['paths']['/v1/history']['get']['parameters']
            assert [arg['name'] for arg in params if arg['in'] == 'header'] == ['X-Azimuth-Task']
            for path in ('/v1/docs', '/cortex/v1/docs'):
                anonymous = await client.get(path)
                old_only = await client.get(path, headers={'X-Cortex-Task': token})
                assert anonymous.status_code == old_only.status_code == 200
                assert anonymous.text == old_only.text
                assert 'X-Azimuth-Task' in anonymous.text and '/v1/send' not in anonymous.text
                docs = await client.get(path, headers={'X-Azimuth-Task': token})
                assert docs.status_code == 200, docs.text
                assert 'POST /v1/send' in docs.text and 'GET /v1/history' in docs.text

        wheel_bin = os.environ.get('AZIMUTH_WHEEL_BIN')
        if wheel_bin:
            from azimuthd.core.exposure.surface_mount import listen

            async with listen(app) as origin:
                env = {k: v for k, v in os.environ.items()
                       if not k.startswith(('CORTEX_', 'AZIMUTH_')) and k != 'PYTHONPATH'}
                fixture_env = {**env, 'AZIMUTH_TASK_API_URL': origin, 'AZIMUTH_TASK_TOKEN': token}
                for command in ('azimuth-task', 'cortex-task'):
                    process = await asyncio.create_subprocess_exec(
                        str(Path(wheel_bin) / command), 'history', '--limit', '1',
                        env=fixture_env, stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE)
                    out, err = await asyncio.wait_for(process.communicate(), timeout=10)
                    assert process.returncode == 0, err.decode()
                    assert json.loads(out)['messages'][0]['text'] == '发生什么了？'


@pytest.mark.parametrize('kind', CREDENTIAL_KINDS)
def test_both_header_spellings_are_redacted(kind):
    value = f'X-Azimuth-{kind}: sentinel-new X-Cortex-{kind}: sentinel-old'
    assert _SENSITIVE_TOKEN_RE.sub('[redacted]', value) == '[redacted] [redacted]'


@pytest.mark.asyncio
async def test_site_router_with_legacy_path_keeps_dependencies(monkeypatch, tmp_path):
    from fastapi import APIRouter, Depends, HTTPException, Request
    from azimuthd.core.capabilities.plugins import plugin_registry

    def require_site_token(request: Request):
        if request.headers.get('X-Azimuth-Service') != 'site-only':
            raise HTTPException(403)
    extensions = APIRouter()
    site = APIRouter(dependencies=[Depends(require_site_token)])

    @site.get('/v1/example/{name}')
    def example(name: str):
        return {'site': name}

    extensions.include_router(site, prefix='/cortex')
    callbacks = plugin_registry.callbacks
    def fixture_callbacks(cfg, hook, *, entrypoint=None):
        if hook == 'http' and entrypoint is None:
            return [lambda _: extensions]
        return callbacks(cfg, hook, entrypoint=entrypoint)
    monkeypatch.setattr(plugin_registry, 'callbacks', fixture_callbacks)
    with closing(Store(tmp_path / 'core.sqlite3')) as store:
        app = create_app(store, Delivery(store, {}), run_delivery=False)
        # The installed FastAPI version may include routers lazily.
        transport = httpx.ASGITransport(app=app, root_path='/mount')
        async with httpx.AsyncClient(transport=transport, base_url='http://core/mount') as client:
            for path in ('v1/example/probe', 'cortex/v1/example/probe'):
                response = await client.get(path)
                assert response.status_code == 403, response.text
                response = await client.get(path, headers={'X-Azimuth-Service': 'site-only'})
                assert response.json() == {'site': 'probe'}
                response = await client.get(path, headers={'X-Cortex-Service': 'site-only'})
                assert response.status_code == 403, response.text
            schema = (await client.get('openapi.json')).json()
            assert '/v1/example/{name}' in schema['paths']
            assert '/cortex/v1/example/{name}' not in schema['paths']
