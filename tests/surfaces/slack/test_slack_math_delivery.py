"""A renderer outage may cost image layout, never the user's calculation."""
import asyncio
import os
import shlex

import pytest

from azimuthd.surfaces.slack.product.math import paragraph
from azimuthd.surfaces.slack.product.math.service import RenderError
from azimuthd.surfaces.slack.transport.provider import SlackProvider
from formula_job import formula_job
from im_protocol_fixture import wire
from slack_browser_scenarios import (
    AFTER, BEFORE, DISPLAY, NATIVE_AFTER, NATIVE_BEFORE, PARAGRAPH, ROOT,
    drain_math, queue_math, wire_attempts, wire_text,
)
from task_api_fixture import slack_task_host


REPORT = '\n\n'.join((BEFORE, DISPLAY, PARAGRAPH, AFTER))
PARAGRAPH_TEXT = tuple(PARAGRAPH.split('$'))
FRACTION = PARAGRAPH_TEXT[1]


def assert_in_order(text, *values):
    # Whitespace and segmentation can change; no term (or formula operand)
    # may disappear, move out of position, or be delivered twice.
    assert all(text.count(value) == 1 for value in values), text
    offsets = [text.index(value) for value in values]
    assert offsets == sorted(offsets), text


async def test_clean_install_without_browser_delivers_readable_math(slack_task_host, wire, tmp_path):
    url, audience = wire
    missing = tmp_path / 'not-installed'
    async with slack_task_host(url) as host:
        did = await queue_math(host, audience, tmp_path, missing, REPORT,
                               formula_runtime={'node': str(missing / 'node'),
                                                'chromium': str(missing / 'chromium')})
        await drain_math(host, did)
    assert not audience['files']
    assert_in_order('\n'.join(wire_text(audience)), NATIVE_BEFORE, DISPLAY[2:-2],
                    *PARAGRAPH_TEXT, NATIVE_AFTER)


@pytest.mark.parametrize('retry', [False, True], ids=['partial', 'transport-retry'])
async def test_slack_math_keeps_successful_image_when_only_paragraph_fails(
        slack_task_host, wire, tmp_path, monkeypatch, formula_job, retry):
    url, audience = wire

    async def failed_paragraph(*args, **kwargs):
        raise RenderError('paragraph_renderer_failed')

    monkeypatch.setattr(paragraph, 'render_job', failed_paragraph)
    if retry:
        send = SlackProvider.call

        async def reject_tail(self, method, **params):
            if method == 'chat.postMessage' and FRACTION in params.get('text', '') and not any(
                    path == '/chat.postMessage' and FRACTION in request['text']
                    for path, request in wire_attempts(audience)):
                # Reject at the receiver, not in presentation or Outbox.
                audience['reject_next_slack_post'] = True
            return await send(self, method, **params)

        monkeypatch.setattr(SlackProvider, 'call', reject_tail)

    async with slack_task_host(url, max_attempts=1) as host:
        did = await queue_math(host, audience, tmp_path, tmp_path / 'runtime', REPORT)
        if retry:
            while await host.delivery.once():
                pass
            failed = host.store.delivery(did)
            assert failed['state'] == 'delivery_failed' and failed['error']['operation'] == 'send'
            assert wire_text(audience) == [NATIVE_BEFORE]
            assert len(audience['files']) == 1
            assert host.store.retry_delivery(did)
        else:
            await drain_math(host, did)
    if retry:
        async with slack_task_host(url, max_attempts=1) as host:
            await drain_math(host, did)

    first, tail = wire_text(audience)
    assert first == NATIVE_BEFORE
    assert_in_order(tail, *PARAGRAPH_TEXT, NATIVE_AFTER)
    saved, = audience['files'].values()
    share, = saved['shares']['private']['C1']
    assert set(saved['shares']['private']) == {'C1'} and share['thread_ts'] == ROOT
    before, image, *tail_attempts = wire_attempts(audience)
    assert before[0] == '/chat.postMessage'
    assert image[0] == '/files.completeUploadExternal'
    assert image[1]['files'][0]['id'] == saved['id']
    assert [(path, post['text'].strip()) for path, post in tail_attempts] == [
        ('/chat.postMessage', tail)] * (2 if retry else 1)
    assert [f['latex'] for job in formula_job for f in job['formulas']] == [DISPLAY[2:-2]]


@pytest.mark.parametrize('cancel', [False, True], ids=['timeout', 'cancel'])
async def test_slack_math_renderer_stall_does_not_lose_text_or_swallow_cancellation(
        slack_task_host, wire, tmp_path, cancel):
    url, audience = wire
    # Use the actual subprocess boundary but no optional browser. The executable
    # announces when it has started, then blocks until the product terminates it.
    started = tmp_path / 'pid'
    node = tmp_path / 'stall-node'
    node.write_text(f"#!/bin/sh\nprintf '%s\\n' \"$$\" > {shlex.quote(str(started))}\nexec /bin/sleep 60\n")
    node.chmod(0o700)
    async with slack_task_host(url) as host:
        did = await queue_math(host, audience, tmp_path, tmp_path / 'runtime',
                               '\n\n'.join((BEFORE, PARAGRAPH, AFTER)),
                               formula_runtime={'node': str(node), 'chromium': str(node),
                                                'timeout_seconds': 10 if cancel else 0.5})
        if cancel:
            worker = asyncio.create_task(host.delivery.once())
            try:
                async with asyncio.timeout(5):
                    while not started.exists() or not started.read_text().strip():
                        await asyncio.sleep(0.01)
            finally:
                worker.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await worker
            assert not audience['slack']
        else:
            await drain_math(host, did)
            assert_in_order('\n'.join(wire_text(audience)), NATIVE_BEFORE, *PARAGRAPH_TEXT, NATIVE_AFTER)
    assert not audience['files']
    with pytest.raises(ProcessLookupError):
        os.kill(int(started.read_text()), 0)
