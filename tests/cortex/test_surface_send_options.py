import httpx
import pytest

from cortex.api import create_app
from cortex.contracts import Part, Session, Target
from cortex.egress import Delivery, Egress
from cortex.store import Store


def test_surface_preserves_v042_positional_constructor_and_reference_contract():
    from cortex.contracts import Reference
    from cortex.egress.audience import Reference as LegacyReference
    from cortex.platform_registry import PlatformAdapter, SurfaceAdapter

    validate, bind = object(), object()
    adapter = PlatformAdapter('example', validate, bind)
    assert isinstance(adapter, SurfaceAdapter)
    assert adapter.validate_routes is validate
    assert adapter.bind_root is bind
    assert LegacyReference is Reference


@pytest.mark.asyncio
async def test_prepared_markdown_image_retains_implicit_reply_suppression(tmp_path):
    class Provider:
        async def send(self, target, part, key, receipt, checkpoint):
            assert 'reply_to_message_id' not in receipt
            return {'confirmed': True, 'message_id': key}

    store = Store(tmp_path / 'core.sqlite3')
    target = Target('qq', '12', '34')
    store.put_session(Session('source', target, str(tmp_path)))
    image = tmp_path / '.qq-image-delivery' / 'page.png'
    image.parent.mkdir()
    image.write_bytes(b'prepared')
    try:
        identifier = Egress(store).send(
            'source', 'prepared-card', target, (Part('image', path=str(image)),), prepared=True,
            request={'reply_to_message_id': '34', 'implicit_reply_to': True})
        await Delivery(store, {'qq': Provider()}).once()
        assert store.delivery(identifier)['state'] == 'delivered'
    finally:
        store.close()


@pytest.mark.asyncio
async def test_foreign_legacy_send_option_is_rejected_before_delivery_admission(tmp_path):
    store = Store(tmp_path / 'core.sqlite3')
    session = Session('slack:C1', Target('slack', 'C1'), str(tmp_path))
    store.put_session(session)
    token = store.issue_lease(session.session_id, 'send-options')
    app = create_app(store, Delivery(store, {}), run_delivery=False)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url='http://test',
        ) as client:
            response = await client.post(
                '/cortex/v1/send',
                headers={'X-Cortex-Task': token},
                json={
                    'request_key': 'foreign-qq-forward',
                    'qq_forward': True,
                    'parts': [{'kind': 'text', 'text': 'must not be admitted'}],
                },
            )

        assert response.status_code == 422
        assert response.json()['detail']['code'] == 'qq_forward_requires_qq_target'
        assert store.db.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0] == 0
    finally:
        store.close()


@pytest.mark.asyncio
async def test_send_keeps_legacy_extra_fields_and_inactive_foreign_option_compatible(tmp_path):
    store = Store(tmp_path / 'core.sqlite3')
    session = Session('slack:C1', Target('slack', 'C1'), str(tmp_path))
    store.put_session(session)
    token = store.issue_lease(session.session_id, 'send-options')
    app = create_app(store, Delivery(store, {}), run_delivery=False)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url='http://test',
        ) as client:
            response = await client.post(
                '/cortex/v1/send',
                headers={'X-Cortex-Task': token},
                json={
                    'request_key': 'legacy-extension',
                    'qq_forward': False,
                    'legacy_extension_hint': 'kept-compatible',
                    'parts': [{'kind': 'text', 'text': 'accepted'}],
                },
            )

        assert response.status_code == 202, response.text
        assert store.db.execute('SELECT COUNT(*) FROM deliveries').fetchone()[0] == 1
    finally:
        store.close()
