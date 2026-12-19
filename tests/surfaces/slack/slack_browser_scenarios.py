"""Run explicitly with pytest and an isolated optional renderer asset directory.

The ordinary test suite does not provision Node/Chromium. This scenario fails
if the runtime requested for the image arm is missing or the wire does not
receive real images. No live Slack or renderer daemon is needed.
"""
from dataclasses import replace
from io import BytesIO
import json
import os
from pathlib import Path

from PIL import Image

from azimuthd.core.capabilities.media.rendering.runtime import inspect
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.edge.ports.contracts import Part, TurnResult
from task_api_fixture import slack_task_host
from im_protocol_fixture import wire


BEFORE = '前置段落：在状态 $e$ 下通过 $\\rightarrow$ 转移。'
DISPLAY = r'$$\mathcal{L} = -\log \sigma(x)$$'
PARAGRAPH = r'含二维分式的段落：似然比 $\frac{\pi_\theta(y \mid x)}{\pi_{\text{ref}}(y \mid x)}$ 作为权重。'
AFTER = '末尾段落：超参 $\\beta = 0.1$ 保持原生 Markdown。'
ROOT = '62.000001'
REQUEST = 'Show the calculation.'
NATIVE_BEFORE = '前置段落：在状态 `e` 下通过 → 转移。'
NATIVE_AFTER = '末尾段落：超参 `β = 0.1` 保持原生 Markdown。'


async def queue_math(host, audience, tmp_path, renderer, text, **config):
    audience['slack_parents'] = [{'channel': 'C1', 'ts': ROOT, 'text': REQUEST}]
    session = await host.receive('C1', ROOT, REQUEST)
    host.store.put_session(replace(session, config={**session.config,
        'renderer_enabled': False, 'renderer_runtime_dir': str(renderer),
        'artifact_dir': str(tmp_path / 'artifacts'), **config,
    }))
    turn = host.store.take_box(session.session_id)
    host.store.consumed(turn.turn_id, [item.item_id for item in turn.items])
    return Egress(host.store).finish(turn.turn_id, TurnResult((Part('markdown', text=text),)))


async def drain_math(host, did):
    while await host.delivery.once():
        pass
    row = host.store.delivery(did)
    assert row['state'] == 'delivered', row['error']


def wire_text(audience):
    posted = []
    for message in audience['slack']:
        assert (message['channel'], message['thread_ts']) == ('C1', ROOT)
        # Slack displays blocks when present; checking only the fallback text
        # would miss a formula omitted from the actual visible message.
        if blocks := message.get('blocks'):
            body = [block['text'] for block in blocks]
            posted.append('\n'.join(text if isinstance(text, str) else text['text'] for text in body).strip())
        else:
            posted.append(message['text'].strip())
    return posted


def wire_attempts(audience):
    return [(path, request) for path, request in audience['calls'] if path in {
        '/chat.postMessage', '/files.completeUploadExternal'}]


async def deliver_math(slack_task_host, wire, tmp_path, renderer, text):
    url, audience = wire
    async with slack_task_host(url) as host:
        did = await queue_math(host, audience, tmp_path, renderer, text)
        await drain_math(host, did)
    return audience


async def test_optional_browser_delivers_math_but_keeps_surrounding_prose_native(slack_task_host, wire, tmp_path):
    """Only the display formula and its 2-D paragraph become images, in place."""
    runtime = Path(os.environ['AZIMUTH_TEST_RENDER_RUNTIME'])
    info = inspect(runtime)
    assert info['ready'], info
    bad = r'$$\left( x + \bogusmacro{y}$$'
    audience = await deliver_math(slack_task_host, wire, tmp_path, runtime,
                                  '\n\n'.join((BEFORE, DISPLAY, PARAGRAPH, bad, AFTER)))
    first, last = wire_text(audience)
    assert first == NATIVE_BEFORE
    assert bad[2:-2] in last and last.endswith(NATIVE_AFTER)
    attempts = wire_attempts(audience)
    calls = [path for path, _ in attempts]
    assert calls == ['/chat.postMessage', '/files.completeUploadExternal',
                     '/files.completeUploadExternal', '/chat.postMessage']
    assert len(audience['files']) == 2
    for file in audience['files'].values():
        assert set(file['shares']['private']) == {'C1'}
        assert file['shares']['private']['C1'][0]['thread_ts'] == ROOT
        with Image.open(BytesIO(file['bytes'])) as image:
            image.load()
            assert image.format == 'PNG' and image.width > 1 and image.height > 1
            lo, hi = image.convert('L').getextrema()
            assert lo < hi, 'blank layout'
        (tmp_path / (file['id'] + '.png')).write_bytes(file['bytes'])
    (tmp_path / 'wire.json').write_text(json.dumps(attempts, ensure_ascii=False, indent=2))
