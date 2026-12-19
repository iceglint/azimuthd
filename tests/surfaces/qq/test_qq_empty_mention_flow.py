"""Generic bare/quoted @ through native admission, context and QQ HTTP delivery."""
from azimuthd.core.custody.outbox import Egress
import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import pytest

from azimuthd.core.edge.ports.contracts import Part, TurnResult
from azimuthd.core.cognition.projection.context import for_session_bundle
from azimuthd.core.custody.outbox import Delivery
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.qq.source.ingress import QQIngress
from azimuthd.surfaces.qq.source.ingress import QQIngress, QQReliableIntake
from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider
from route_test_support import route_config
from im_protocol_fixture import open_wire, wire


async def exercise(config, tmp_path, wire, monkeypatch, *, public, backend=None):
    base, records = wire
    route, cfg, root = route_config(config, tmp_path, public=public, agent=backend or 'codex')
    core = Store(root['db_path']); gateway = QQGateway(base)
    provider = QQProvider(gateway)
    ingress = QQIngress(core, None, bot_user_id=cfg.bot_qq_id)
    admission = QQIngress(core,None,route=route,config=cfg,root=root,prepare_immediately=False,bot_user_id=cfg.bot_qq_id)
    gid = route['group_id']
    incoming = {'group_id': gid, 'message_id': '-77', 'sender_id': '74022', 'content': '',
        'metadata': {'reply_to': '66', 'parts': [{'type': 'reply', 'id': '66'},
                                                {'type': 'at', 'qq': cfg.bot_qq_id}]}}
    records['reliable'].append(incoming)
    intake = QQReliableIntake(gateway, admission, consumer_id='isolated', group_id=gid, channel='isolated')
    harness = None
    try:
        # A private route still rejects non-authorized actors before creating input.
        if not public:
            assert await admission.receive({**incoming, 'sender_id': '42'}) is None
        item = await intake.once()
        assert item and records['acks'] and not records['reliable']
        assert await admission.receive(incoming) == item
        row = core.db.execute('SELECT session_id FROM inbox WHERE item_id=?', (item,)).fetchone()
        session = core.session(row[0]); box = core.take_box(session.session_id)
        assert not session.config.get('group_behavior')
        assert box.items[0].source_context['metadata']['reply_to'] == '66'
        question = {'message_id': '66', 'group_id': gid, 'sender_id': '74022',
                    'sender_nickname': '提问者', 'role': 'user', 'text': '32加27等于多少？', 'parts': []}
        async def snapshot(settings, group):
            assert settings['source_message_id'] == '-77' and group == gid
            return {'schema': 'qq-controller-context.v1', 'context_status': 'complete',
                'recent': [], 'current': {'message_id': '-77', 'sender_id': '74022', 'text': ''},
                'reply': {'state': 'outside_window', 'target_message_id': '66', 'message': question}}
        from azimuthd.surfaces.qq.product import context, history
        monkeypatch.setattr(context, '_fetch_qq_snapshot', snapshot)
        async def read(*args, **kwargs): return []
        monkeypatch.setattr(history, 'read', read)
        session = replace(session, config={**session.config, 'context_provider': 'cortex_qq.context:sections'})
        text, instructions = await for_session_bundle(session, box=box)
        assert question['text'] in text and 'quoted:' in text and '-77' in (text + instructions)
        if public:
            trusted = json.loads(instructions.split('\n', 1)[1].split('\n\n', 1)[0])
            assert trusted['sender']['structured_at'] is True
        if backend:
            from azimuthd.harnesses import AgyHarness, CodexHarness
            Path(session.workspace).mkdir(parents=True, exist_ok=True)
            settings = dict(session.config)
            settings.update(context=text, developer_instructions='\n\n'.join(filter(None,
                (settings.get('developer_instructions'), instructions))), turn_timeout=120, startup_timeout=60)
            if backend == 'agy':
                settings.update(agy_executable=os.getenv('CORTEX_AGY_EXECUTABLE', 'agy'),
                    environment={'HOME': os.environ.get('CORTEX_AGY_HOME', str(Path.home()))})
                settings.pop('harnesses', None)
                settings['model'] = os.environ.get('CORTEX_AGY_MODEL', 'gemini-3.8-flash-low')
                harness = AgyHarness()
            else:
                settings.update(codex_executable=os.getenv('CORTEX_CODEX_EXECUTABLE', 'codex'),
                    codex_home=os.environ.get('CODEX_HOME', str(Path.home()/'.codex')),
                    model='gpt-6.1-sol', effort='low')
                settings.pop('harnesses', None)
                harness = CodexHarness()
            session = replace(session, config=settings)
            async def emit(event):
                if event.kind == 'consumed': core.consumed(box.turn_id, event.item_ids)
            result = await asyncio.wait_for(harness.run(session, box, emit), 160)
            assert any('59' in part.text or '五十九' in part.text for part in result.parts), result
        else:
            core.consumed(box.turn_id, [item])
            result = TurnResult((Part('text', text='32加27等于59。'),))
        did = Egress(core).finish(box.turn_id, result)
        delivery = Delivery(core, {'qq': provider})
        assert await delivery.once()
        receipt = core.delivery(did)
        assert receipt['state'] == 'delivered' and receipt['receipts'][0]['receipt']['confirmed'], receipt
        assert len(records['qq']) == 1 and '59' in records['qq'][0]['content']
        assert records['qq'][0]['chat_id'] == gid
        if public: assert records['qq'][0]['reply_to'] == '-77'
        assert core.db.execute('SELECT state FROM inbox WHERE item_id=?', (item,)).fetchone()[0] == 'completed'
        print(json.dumps({'public': public, 'backend': backend or 'fixture', 'admitted': True,
            'quoted_context': True, 'native_id': result.native_session_id, 'http_delivery': 'confirmed'}, ensure_ascii=False))
    finally:
        if harness: await harness.close()
        await provider.close(); core.close()


@pytest.mark.asyncio
async def test_empty_mention_admission_context_http_delivery(config, tmp_path, monkeypatch):
    from azimuthd.surfaces.qq.product.configs import ControllerConfig

    async def run_scope(public):
        scope = 'public' if public else 'private'
        root = tmp_path / scope
        root.mkdir()
        values = config.model_dump(mode='json')
        values['bindings']['74023']['workspace'] = str(root / 'workspace')
        isolated_config = ControllerConfig.model_validate(values)
        with open_wire() as endpoint:
            await exercise(isolated_config, root, endpoint, monkeypatch, public=public)

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(run_scope(public), name='public' if public else 'private')
                 for public in (False, True)]
    for task in tasks:
        task.result()


@pytest.mark.asyncio
@pytest.mark.skipif(os.environ.get('CORTEX_EMPTY_MENTION_NATIVE') != '1', reason='explicit real native acceptance')
@pytest.mark.parametrize(('public', 'backend'), [(True, 'agy'), (False, 'codex')])
async def test_empty_mention_real_native_reply(config, tmp_path, wire, monkeypatch, public, backend):
    await exercise(config, tmp_path, wire, monkeypatch, public=public, backend=backend)
