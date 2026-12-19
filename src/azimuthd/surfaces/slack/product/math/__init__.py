"""Automatic math presentation, outside the model protocol and original history."""
import asyncio
import hashlib
import json
import logging
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from azimuthd.surfaces.slack.product.rendering import renderer

from azimuthd.surfaces.slack.product.math.detection import detect, normalize, verify_explicit_coverage
from azimuthd.surfaces.slack.product.math.config import image_threshold
from azimuthd.surfaces.slack.product.math.formula import render_formulas
from azimuthd.surfaces.slack.product.math.layout import MAX_IMAGES_PER_PART, Paragraph, pack, units
from azimuthd.surfaces.slack.product.math.paragraph import render_paragraphs
from azimuthd.surfaces.slack.product.math.service import RenderError, cache_pages, render

VERSION = '2026-11-01-math-full-constraints-v18'
UPLOAD_PART_SECONDS = 90
LOG = logging.getLogger(__name__)


def incident_reason(value):
    """Public, content-free classifications for the incident collector."""
    known = {'formula_invalid', 'formula_too_wide', 'formula_too_tall', 'formula_limit',
             'formula_image_pixel_budget', 'paragraph_too_tall', 'paragraph_too_wide',
             'paragraph_text_overflow', 'unverified_paragraph_math', 'unverified_paragraph_text',
             'unverified_math_coverage',
             'source_limit', 'paragraph_limit', 'formula_runtime_unavailable',
             'invalid_formula_manifest', 'unverified_render', 'invalid_formula_png',
             'render_failed', 'markdown_page_limit', 'markdown_block_cannot_fit',
             'daily_report_page_limit', 'daily_report_block_cannot_fit',
             'string_too_large', 'markdown_too_large', 'daily_report_too_large',
             'payload_too_large', 'request_too_large', 'archive_too_large', 'input_too_large',
             'busy', 'render_timeout', 'worker_unavailable',
             'invalid_archive', 'invalid_page', 'page_too_large', 'invalid_png',
             'unexpected_archive_entry', 'invalid_service_url',
             'unverified_paragraph', 'unverified_formula', 'formula_image_too_large',
             'formula_renderer_failed', 'paragraph_renderer_failed', 'unsupported_image_reference',
             'formula_renderer_io',
             'invalid_resource_reference', 'unused_resource', 'upload_budget_exhausted',
             'upload_unknown', 'upload_failed', 'file_not_ready', 'invalid_blocks',
             'TimeoutError', 'ConnectTimeout', 'ConnectError', 'ReadTimeout', 'WriteTimeout',
             'SlackApiError', 'OSError', 'ValueError', 'invalid_math_presentation', 'invalid_inline_mode'}
    if isinstance(value, str) and value in known:
        return value
    return 'math_processing_failed'


def install(db):
    db.executescript('''
    create table if not exists math_uploads(
      delivery_key text, page integer, status text not null, file_id text,
      primary key(delivery_key,page));
    create table if not exists math_payloads(
      delivery_key text primary key, payload text not null, reason text);
    ''')
    db.commit()


def settings(cfg, channel=None):
    value = cfg.get('math_rendering', {})
    enabled = value.get('enabled') is True
    if 'channels' in value and channel is not None:
        enabled = enabled and channel in value['channels']
    return {**value, 'enabled': enabled}


def displayed_pages(blocks, pages=None):
    """Count visible occurrences, not unique assets or formulas.

    Before rendering, each image position contributes a one-page lower bound.
    Afterwards, use the same whole-unit failure rule as layout.pack.
    """
    count = 0
    for block in blocks:
        indices = [s['index'] for s in block['segments'] if s['kind'] == 'formula']
        if pages is None:
            count += len(indices)
        elif not any(isinstance(pages[i], RenderError) for i in indices):
            count += sum(len(pages[i]) if isinstance(pages[i], list) else 1 for i in indices)
    return count


async def full_document(config, text, formulas):
    pages = await asyncio.wait_for(render(config.get('service_url', 'http://127.0.0.1:37561'),
        normalize(text, formulas), len(formulas)), timeout=55)
    images = cache_pages(config['artifact_dir'], pages)
    if len(images) <= MAX_IMAGES_PER_PART:
        return [renderer.part(0, len(text), mode='math_images') | {'images': images}], images
    parts = []
    for offset in range(0, len(images), MAX_IMAGES_PER_PART):
        chunk = images[offset:offset + MAX_IMAGES_PER_PART]
        base = (renderer.part(0, len(text), mode='math_images') if offset == 0
                else renderer.part(len(text), len(text), mode='math_images') | {'fallback_start': 0})
        parts.append(base | {'images': chunk, 'page_offset': offset, 'total_pages': len(images)})
    return parts, images


async def mixed_document(config, text, formulas, ledger, key):
    blocks, assets = units(text, formulas, inline_mode=config.get('inline_mode', 'paragraphs'))
    threshold = image_threshold(config)
    attempted = False
    failure = None

    async def choose_full(count, kind):
        nonlocal attempted, failure
        if attempted or not threshold or count < threshold:
            return None
        attempted = True
        event = {'delivery_key': key, 'threshold': threshold, 'mixed_images': count,
                 'count_kind': kind}
        try:
            result = await full_document(config, text, formulas)
        except Exception as exc:
            failure = str(exc) if isinstance(exc, RenderError) else type(exc).__name__
            ledger.audit('math.presentation', {**event, 'selected': 'mixed', 'reason': failure})
            # Existing incident intake consumes this even when mixed delivery succeeds.
            ledger.audit('math.fallback', {'delivery_key': key, 'stage': 'render',
                'presentation': 'full', 'reason': failure, 'fallback': 'mixed'})
            return None
        ledger.audit('math.presentation', {**event, 'selected': 'full',
                                          'pages': len(result[1])})
        return result

    selected = await choose_full(displayed_pages(blocks), 'lower_bound')
    if selected is not None:
        return *selected, failure
    pages = await asyncio.wait_for(render_assets(config, assets), 45) if assets else []
    if pages and all(isinstance(page, RenderError) for page in pages):
        raise pages[0]
    selected = await choose_full(displayed_pages(blocks, pages), 'pages')
    if selected is not None:
        return *selected, failure
    images, upload_index = [], 0
    for page in pages:
        if isinstance(page, RenderError):
            images.append({'fallback_reason': str(page)})
            continue
        group = cache_pages(config['artifact_dir'], page if isinstance(page, list) else [page])
        for item in group:
            item['upload_index'] = upload_index
            upload_index += 1
        images.append(group[0] if len(group) == 1 else {'pages': group})
    return pack(blocks, assets, images), images, failure


async def prepare(cfg, ledger, task, key, text):
    db = ledger.db
    # Existing boundaries, including legacy confirmed messages, never change.
    if (db.execute('select 1 from render_plans where delivery_key=?', (key,)).fetchone()
            or db.execute('select 1 from deliveries where event_id=?', (key,)).fetchone()):
        return renderer.prepare(db, key, text)
    config = settings(cfg, task['channel'])
    if not config['enabled']:
        return renderer.prepare(db, key, text)
    reason = None
    try:
        full_failure = None
        formulas = detect(text)
        verify_explicit_coverage(text, formulas)
        if not formulas:
            return renderer.prepare(db, key, text)
        if config.get('presentation', 'mixed') == 'full':
            # Explicit compatibility mode; UTF-8 byte ceiling (512 KiB) is enforced in service.render.
            plan, images = await full_document(config, text, formulas)
        else:
            if config.get('presentation', 'mixed') != 'mixed':
                raise RenderError('invalid_math_presentation')
            plan, images, full_failure = await mixed_document(config, text, formulas, ledger, key)
        db.execute('insert into render_plans values(?,?,?,?)',
                   (key, hashlib.sha256(text.encode()).hexdigest(), VERSION, json.dumps(plan)))
        db.commit()
        for index, part in enumerate(plan):
            if full_failure:
                renderer.record_fallback(db, key, index, 'math:' + full_failure)
            for failure in part.get('math_fallbacks', []):
                renderer.record_fallback(db, key, index, 'math:' + failure['reason'])
                ledger.audit('math.fallback', {'delivery_key': key, 'stage': 'render',
                    'part': index, 'asset': failure['asset'], 'reason': failure['reason'],
                    'partial': True})
        ledger.audit('math.prepared', {'delivery_key': key, 'formulas': len(formulas),
                                     'pages': sum(len(image.get('pages', [image])) for image in images
                                                  if 'fallback_reason' not in image),
                                     'parts': len(plan), 'version': VERSION})
        return plan
    except Exception as exc:
        reason = str(exc) if isinstance(exc, RenderError) else type(exc).__name__
    plan = renderer.prepare(db, key, text)
    for index in range(len(plan)):
        renderer.record_fallback(db, key, index, 'math:' + reason)
    ledger.audit('math.fallback', {'delivery_key': key, 'stage': 'render', 'reason': reason})
    return plan


async def render_assets(config, assets, *, local_errors=None, optional=False):
    pages = [None] * len(assets)
    if local_errors is None:
        local_errors = {'formula_invalid', 'formula_too_wide', 'formula_too_tall', 'formula_limit',
                    'formula_image_pixel_budget',
                    'paragraph_too_tall', 'paragraph_too_wide', 'paragraph_text_overflow',
                    'unverified_paragraph_math', 'unverified_paragraph_text',
                    'unsupported_image_reference', 'invalid_resource_reference', 'unused_resource'}

    async def batch(render, indices):
        try:
            rendered = await render(config, [assets[i] for i in indices])
            if len(rendered) != len(indices):
                raise RenderError('unverified_render')
            for index, page in zip(indices, rendered):
                pages[index] = page
        except RenderError as exc:
            # A source-specific rejection can be isolated by splitting. Do
            # not multiply a browser outage/timeout by rerunning every
            # subset. Only the failed job loses its unverified images.
            if config.get('inline_mode', 'paragraphs') == 'paragraphs' and str(exc) in local_errors:
                if len(indices) == 1:
                    pages[indices[0]] = exc
                    return
                midpoint = len(indices) // 2
                await batch(render, indices[:midpoint])
                await batch(render, indices[midpoint:])
            elif optional:
                if str(exc) != 'formula_runtime_unavailable':
                    LOG.warning("Slack math %s batch fell back to text: %s",
                                render.__name__, incident_reason(str(exc)))
                for index in indices:
                    pages[index] = exc
            else:
                raise

    for paragraph in (False, True):
        indices = [i for i, asset in enumerate(assets) if isinstance(asset, Paragraph) == paragraph]
        for offset in range(0, len(indices), 20):
            await batch(render_paragraphs if paragraph else render_formulas, indices[offset:offset + 20])
    return pages


async def upload_bytes(url, raw, *, proxy=None):
    parsed = urlsplit(url)
    # The signed URL comes from Slack, never from model text. No bot token is
    # sent to this host or included in logs/cache.
    if (parsed.scheme != 'https' or parsed.hostname not in ('files.slack.com', 'files-origin.slack.com')
            or parsed.username or parsed.password or parsed.port not in (None, 443)):
        raise RenderError('invalid_upload_url')
    # Use the same trusted transport route as Slack's API client. Some hosts
    # require its configured proxy; avoid inheriting unrelated HTTP environment.
    async with httpx.AsyncClient(timeout=httpx.Timeout(20, connect=5, pool=5), proxy=proxy,
                                trust_env=False, follow_redirects=False) as client:
        response = await client.post(url, content=raw, headers={'Content-Type': 'application/octet-stream'})
        response.raise_for_status()


async def wait_ready(web, file_id, page):
    # Slack can acknowledge completion before it knows the image MIME/dimensions.
    # Poll the allocated ID; never allocate/upload again while processing.
    for attempt in range(7):
        result = await asyncio.to_thread(web.files_info, file=file_id)
        info = result.get('file', {})
        if (result.get('ok') and info.get('id') == file_id and info.get('mimetype') == 'image/png'
                and info.get('original_w') == page['width'] and info.get('original_h') == page['height']):
            return
        if attempt < 6:
            await asyncio.sleep(min(2, 0.5 * (attempt + 1)))
    raise RenderError('image_processing_not_ready')


async def upload_page(web, ledger, key, index, page):
    db = ledger.db
    old = db.execute('select status,file_id from math_uploads where delivery_key=? and page=?',
                     (key, index)).fetchone()
    if old:
        if old[0] == 'complete':
            return old[1]
        # An incomplete upload is never reissued. It was not shared to a
        # channel, so returning the original text is safe even if completion
        # timed out after Slack accepted the private file.
        raise RenderError('upload_unresolved')
    raw = Path(page['path']).read_bytes()
    if len(raw) > 8 * 1024 * 1024 or hashlib.sha256(raw).hexdigest() != page['sha256']:
        raise RenderError('cache_hash_mismatch')
    db.execute('insert into math_uploads values(?,?,?,?)', (key, index, 'starting', None))
    db.commit()
    stage = 'allocation'
    try:
        result = await asyncio.to_thread(web.files_getUploadURLExternal,
            filename=f'math-{page["sha256"][:16]}-{index + 1}.png', length=len(raw),
            alt_txt=page.get('label', f'数学公式及说明，第 {index + 1} 页'))
        file_id = result.get('file_id')
        if not result.get('ok') or not isinstance(file_id, str) or not file_id.startswith('F'):
            raise RenderError('unconfirmed_upload_allocation')
        db.execute('update math_uploads set status=?,file_id=? where delivery_key=? and page=?',
                   ('uploading', file_id, key, index)); db.commit()
        stage = 'bytes'
        for attempt in range(3):
            try:
                await upload_bytes(result['upload_url'], raw,
                    proxy=getattr(web, '_math_upload_proxy', getattr(web, 'proxy', None)))
                break
            except (httpx.ConnectTimeout, httpx.ConnectError) as exc:
                # The connection was never established: no POST body was sent.
                # Reuse the same allocated URL/file; never allocate another file.
                if attempt == 2:
                    raise
                ledger.audit('math.upload_retry', {'delivery_key': key, 'asset': index,
                    'attempt': attempt + 1, 'next_attempt': attempt + 2,
                    'reason': type(exc).__name__, 'stage': 'connect'})
                await asyncio.sleep(0.3 * (attempt + 1))
        db.execute('update math_uploads set status=? where delivery_key=? and page=?',
                   ('completing', key, index)); db.commit()
        stage = 'completion'
        # Omit channel_id: publishing is exclusively the adapter's subsequent
        # chat.postMessage. This avoids an extra file-share message in the thread.
        result = await asyncio.to_thread(web.files_completeUploadExternal,
            files=[{'id': file_id, 'title': page.get('label', f'数学公式 · 第 {index + 1} 页')}])
        if not result.get('ok') or not any(f.get('id') == file_id for f in result.get('files', [])):
            raise RenderError('unconfirmed_upload_completion')
        db.execute('update math_uploads set status=? where delivery_key=? and page=?',
                   ('processing', key, index)); db.commit()
        stage = 'readiness'
        await wait_ready(web, file_id, page)
        db.execute('update math_uploads set status=? where delivery_key=? and page=?',
                   ('complete', key, index)); db.commit()
        return file_id
    except asyncio.CancelledError:
        db.execute('update math_uploads set status=? where delivery_key=? and page=?',
                   ('unknown', key, index)); db.commit()
        ledger.audit('math.upload_failed', {'delivery_key': key, 'asset': index,
                                           'stage': stage, 'reason': 'cancelled', 'status': 'unknown'})
        raise
    except Exception as exc:
        from slack_sdk.errors import SlackApiError
        status = 'failed' if isinstance(exc, (SlackApiError, httpx.ConnectTimeout, httpx.ConnectError)) else 'unknown'
        db.execute('update math_uploads set status=? where delivery_key=? and page=?',
                   (status, key, index)); db.commit()
        ledger.audit('math.upload_failed', {'delivery_key': key, 'asset': index,
            'stage': stage, 'reason': str(exc) if isinstance(exc, RenderError) else type(exc).__name__,
            'status': status})
        raise


def payload_key(key, index, part):
    if part['mode'] == 'math_mixed':
        return json.dumps(['math_mixed', key, index])
    return key if index == 0 else json.dumps(['math_images', key, index])


async def payload(web, ledger, key, index, text, part):
    if part['mode'] not in ('math_images', 'math_mixed'):
        return renderer.payload(text, part)
    saved_key = payload_key(key, index, part)
    old = ledger.db.execute('select payload from math_payloads where delivery_key=?', (saved_key,)).fetchone()
    if old:
        return json.loads(old[0])
    reason = None
    fallback_part = {**part, 'start': part.get('fallback_start', part['start'])}
    try:
        blocks = []
        if part['mode'] == 'math_images':
            page_offset = part.get('page_offset', 0)
            total_pages = part.get('total_pages', len(part['images']))
            async with asyncio.timeout(UPLOAD_PART_SECONDS):
                for offset, page in enumerate(part['images']):
                    page_index = page_offset + offset
                    file_id = await upload_page(web, ledger, key, page_index, page)
                    blocks.append({'type': 'image', 'slack_file': {'id': file_id},
                                   'alt_text': f'数学公式及说明，第 {page_index + 1}/{total_pages} 页'})
        else:
            deadline = asyncio.get_running_loop().time() + UPLOAD_PART_SECONDS
            for segment in part['segments']:
                if segment['kind'] == 'markdown':
                    blocks.append({'type': 'markdown', 'text': segment['text']})
                elif segment['kind'] == 'plain':
                    blocks.append({'type': 'section', 'text': {'type': 'plain_text', 'text': segment['text']}})
                else:
                    page = segment['image']
                    try:
                        if asyncio.get_running_loop().time() >= deadline:
                            raise RenderError('upload_budget_exhausted')
                        async with asyncio.timeout_at(deadline):
                            image_blocks = []
                            group = page.get('pages', [page])
                            for item in group:
                                file_id = await upload_page(web, ledger, key, item['upload_index'],
                                                            {**item, 'label': page['label']})
                                alt = page.get('alt_text',
                                    (page['label'] + '，LaTeX：' + page.get('latex', ''))[:2000])
                                image = {'type': 'image', 'slack_file': {'id': file_id},
                                         'alt_text': alt}
                                if page.get('show_title', True):
                                    image['title'] = {'type': 'plain_text', 'text': page['label']}
                                image_blocks.append(image)
                    except Exception as exc:
                        # Old layouts have no complete per-image source; keep
                        # their original full-part fallback rather than guess.
                        if 'source' not in segment:
                            raise
                        failure = str(exc) if isinstance(exc, RenderError) else type(exc).__name__
                        reason = reason or failure
                        renderer.record_fallback(ledger.db, key, index, 'math_upload:' + failure)
                        ledger.audit('math.fallback', {'delivery_key': key, 'stage': 'upload',
                            'part': index, 'asset': page['upload_index'], 'reason': failure,
                            'partial': True})
                        blocks.append({'type': 'markdown', 'text': segment['source']})
                        continue
                    blocks.extend(image_blocks)
        if (reason and (not any(b['type'] == 'image' for b in blocks)
                        or sum(len(b['text']) for b in blocks if b['type'] == 'markdown')
                           > renderer.MAX_MARKDOWN_CHARS)):
            value = renderer.payload(text, fallback_part, fallback=True)
        else:
            value = {'text': text[part['start']:part['end']], 'blocks': blocks}
    except Exception as exc:
        reason = str(exc) if isinstance(exc, RenderError) else type(exc).__name__
        value = renderer.payload(text, fallback_part, fallback=True)
        renderer.record_fallback(ledger.db, key, index, 'math_upload:' + reason)
        ledger.audit('math.fallback', {'delivery_key': key, 'stage': 'upload', 'reason': reason})
    ledger.db.execute('insert into math_payloads values(?,?,?)', (saved_key, json.dumps(value), reason))
    ledger.db.commit()
    return value


def rejected(ledger, key, text, part, *, index=0):
    """Persist a definite invalid_blocks fallback before its one safe text send."""
    if part['mode'] in ('math_images', 'math_mixed'):
        ledger.db.execute('update math_payloads set payload=?,reason=? where delivery_key=?',
                         (json.dumps(renderer.payload(text,
                             {**part, 'start': part.get('fallback_start', part['start'])}, fallback=True)), 'invalid_blocks',
                          payload_key(key, index, part)))
        ledger.db.commit()
