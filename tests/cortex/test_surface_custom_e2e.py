"""A non-IM Surface runs through inbound admission, a Turn and delivery receipt."""
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from cortex.contracts import HarnessEvent, IngressContext, MessageRequest, Part, Session, Target, TurnResult
from cortex.egress import Delivery
from cortex.egress.output import OutputProcessor
from cortex.ingress.service import Ingress
from cortex.platform_registry import PlatformAdapter, register
from cortex.store import Store
from cortex.turn_pipeline import run as run_turn


@pytest.mark.asyncio
async def test_non_im_surface_runs_inbound_turn_and_receipt(tmp_path, monkeypatch):
    from cortex import platform_registry

    monkeypatch.setattr(platform_registry, '_registry', dict(platform_registry._registry))
    register(PlatformAdapter('example'))

    store = Store(tmp_path / 'core.sqlite3')
    target = Target('example', 'room', 'thread')
    session = Session('example:room:thread', target, str(tmp_path), 'mock', config={
        'tool_reuse_guard': False,
        'infrastructure_guide': str(tmp_path / 'missing-guide.md'),
    })
    intake_service = Ingress(store, lambda *_: session)
    accepted = await intake_service.submit(
        MessageRequest(target=target, parts=(Part('text', text='hello'),)),
        context=IngressContext(source_key='example:request:1', actor='human'),
    )
    item_id = accepted.item_id
    box = store.take_box(session.session_id)
    assert box and box.items[0].item_id == item_id

    class Harness:
        active = None

        async def run(self, current, current_box, emit):
            await emit(HarnessEvent('consumed', item_ids=tuple(item.item_id for item in current_box.items)))
            return TurnResult((Part('text', text='turn completed: hello'),))

        async def close(self):
            pass

    worker = SimpleNamespace(
        store=store,
        config={},
        harness=Harness(),
        interrupting=set(),
        execution=None,
        memory=SimpleNamespace(active=False),
        generation='surface-test',
        session=None,
    )

    async def emit(_event):
        return None

    await run_turn(worker, {'box': asdict(box)}, emit)
    assert await OutputProcessor(store).once()

    visible = {}

    class Transport:
        async def send(self, destination, part, key, receipt, checkpoint):
            visible[key] = (destination, part.text)
            return {'confirmed': True, 'message_id': 'receipt-1'}

        async def inspect(self, destination, part, key, receipt):
            return {'confirmed': True, 'message_id': 'receipt-1'} if key in visible else None

    assert await Delivery(store, {'example': Transport()}).once()
    delivery = store.db.execute('SELECT * FROM deliveries').fetchone()
    assert delivery['state'] == 'delivered'
    assert tuple(visible.values()) == ((target, 'turn completed: hello'),)
    receipts = store.delivery(delivery['delivery_id'])['receipts']
    assert receipts[0]['receipt']['message_id'] == 'receipt-1'
    store.close()
