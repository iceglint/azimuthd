"""An explicit folded card stays folded through unknown outcome and Core reopen."""
import base64
from contextlib import closing
import time

from fastapi import FastAPI, Request
from fastapi.responses import Response
import pytest

from azimuthd.core.custody.outbox import Delivery, Egress
from azimuthd.core.edge.ports.contracts import Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.qq.product.provider import QQGateway, QQProvider
from qq_renderer_peer import png, qq_renderer
from test_qq_local_gateway import serve


@pytest.mark.asyncio
@pytest.mark.parametrize('becomes_visible', [True, False])
async def test_folded_card_reopens_without_another_write_or_unfolding(tmp_path, qq_renderer, becomes_visible):
    bridge = FastAPI()
    target = Target('qq', '12')
    filename = tmp_path / 'core.sqlite3'
    media = tmp_path / 'example.png'
    media.write_bytes(png('white'))
    text = '只在转发卡片里显示的正文'
    writes = []
    visible = False
    row = {'message_id': -7, 'group_id': 12, 'user_id': 88, 'message_seq': 17,
           'message': [{'type': 'forward', 'data': {'id': 'card-1'}}]}

    def ok(data):
        return {'status': 'ok', 'retcode': 0, 'data': data}

    @bridge.post('/get_login_info')
    async def login():
        return ok({'user_id': 88, 'nickname': 'Test bot'})

    @bridge.post('/send_group_forward_msg')
    async def write(request: Request):
        writes.append(('card', await request.json()))
        row['time'] = int(time.time())
        # Upstream received the request. A failed HTTP reply says nothing
        # about whether the card was accepted by QQ.
        return Response(status_code=502)

    @bridge.post('/api/outbound/send')
    async def write_plain(request: Request):
        writes.append(('main-chat', await request.json()))
        return Response(status_code=502)

    @bridge.post('/get_group_msg_history')
    async def history():
        return ok({'messages': [row] if visible else []})

    @bridge.post('/get_msg')
    async def get(request: Request):
        return ok(row if visible and (await request.json())['message_id'] == -7 else None)

    @bridge.post('/get_forward_msg')
    async def read(request: Request):
        assert (await request.json())['message_id'] == 'card-1'
        return ok({'messages': [{'user_id': 88, 'message': node['data']['content']} for node in writes[0][1]['messages']]})

    def provider(url):
        qq = QQProvider(QQGateway(url), napcat_base_url=url, bot_user_id='88')
        qq.root_config = {'renderer_url': qq_renderer.url}
        return qq

    async with serve(lambda _: bridge) as url:
        with closing(Store(filename)) as store:
            qq = provider(url)
            try:
                store.put_session(Session('original', target, str(tmp_path)))
                did = Egress(store).send(
                    'original', 'folded', target, (Part('text', text=text), Part('image', path=str(media))),
                    request={'qq_forward': True, 'qq_forward_meta': {'summary': '展开查看'}},
                )
                assert await Delivery(store, {'qq': qq}).once()
                initial = store.delivery(did)
                assert initial['state'] == 'delivery_unknown', initial['error']
            finally:
                await qq.close()
        assert [kind for kind, _ in writes] == ['card']
        card = writes[0][1]
        assert (card['group_id'], card['summary']) == (12, '展开查看')
        contents = [node['data']['content'] for node in card['messages']]
        assert contents[0] == [{'type': 'text', 'data': {'text': text}}]
        assert len(contents) == 2 and contents[1][0]['type'] == 'image'
        assert base64.b64decode(contents[1][0]['data']['file'].removeprefix('base64://')) == media.read_bytes()

        visible = becomes_visible
        with closing(Store(filename)) as store:
            qq = provider(url)
            try:
                assert store.retry_delivery(did)
                assert await Delivery(store, {'qq': qq}).once()
                result = store.delivery(did)
                assert result['state'] == ('delivered' if visible else 'delivery_unknown')
                if visible:
                    assert result['receipts'][0]['receipt']['message_id'] == '-7'
            finally:
                await qq.close()
        assert [kind for kind, _ in writes] == ['card']
        assert not qq_renderer.requests
