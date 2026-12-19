from __future__ import annotations
import time
from dataclasses import replace
from pathlib import Path
from azimuthd.core.edge.ports.contracts import CortexError, Part, ReadbackPending, Target
from azimuthd.core.edge.ports.native_progress import NativeWriteRejected, ResumeDelivery
from azimuthd.core.edge.ports.transport import ProviderTransform, error, invoke
from azimuthd.core.authority.grants.files.media_transport import source
from azimuthd.core.authority.grants.files.authority import FileError, PlatformRejected
from azimuthd.surfaces.slack.product.presentation import Presentation, prepare_parts
from azimuthd.surfaces.slack.transport.web_transport import SlackHTTP

_LAYOUT_REJECTIONS = {'slack:invalid_blocks', 'slack:msg_blocks_too_long', 'slack:msg_too_long'}
_AMBIGUOUS_SLACK_WRITES = {'slack:internal_error', 'slack:fatal_error', 'slack:service_unavailable'}

def legacy_target(target):
    return {'platform':'slack','channel':target.channel,'thread_ts':target.thread}

def _compact_history_message(message):
    fields = ('ts', 'user', 'bot_id', 'thread_ts', 'reply_count', 'text')
    item = {k: message[k] for k in fields if k in message
            and (k not in {'bot_id', 'reply_count'} or message[k])}
    if message.get('blocks') or message.get('attachments'):
        from azimuthd.surfaces.slack.product.history.core import compact_history_text
        if text := compact_history_text(message):
            item['text'] = text
    for key, selected in (
        ('files', ('id', 'name', 'mimetype', 'size')),
        ('reactions', ('name', 'count')),
    ):
        if message.get(key):
            item[key] = [{k: value[k] for k in selected if k in value}
                         for value in message[key] if isinstance(value, dict)]
    return item


class AsyncSlackFiles:
    """Reuse the existing stream/share/readback algorithm with async wire calls."""
    def __new__(cls, call, *, proxy=None):
        from azimuthd.surfaces.slack.transport.file_transport import SlackFiles
        class Bound(SlackFiles):
            async def call(self, method, **kwargs):
                return await call(method.replace('_', '.', 1), **kwargs)
        return Bound(None, proxy=proxy)


def in_slack_target(message, target):
    thread = message.get('thread_ts') or None
    return thread == target.thread if target.thread else thread in (None, message.get('ts'))


class SlackProvider(ProviderTransform):
    from azimuthd.core.edge.ports.managed_transport import send_managed
    presentation_prepare=staticmethod(prepare_parts)

    @staticmethod
    def normalize_target(target: Target) -> Target:
        """The legacy C2C 'main' destination means no native thread timestamp."""
        return replace(target, thread=None) if target.thread in {'', 'main'} else target

    def conversation_target(self, target: Target, receipt: dict) -> Target:
        """Translate the confirmed native root message into a Cortex address."""
        messages=receipt.get('messages',[])
        if len(messages)!=1 or not messages[0].get('ts'):
            raise CortexError('c2c_thread_root_missing',category='routing',retryable=True)
        return Target(target.platform,target.channel,messages[0]['ts'])

    def __init__(self, web, *, file_backend=None, proxy=None, presentation=None, media_reader=None):
        self.web = web
        self.presentation = presentation or Presentation()
        self.files = file_backend or AsyncSlackFiles(self.call, proxy=proxy)
        self.media_reader = media_reader

    async def call(self, method, **payload):
        try:
            if callable(self.web):
                result = await invoke(self.web, method, **payload)
            else:
                result = await invoke(getattr(self.web, method.replace('.', '_')), **payload)
            if not result.get('ok', True):
                raise CortexError('slack:' + str(result.get('error')), category='delivery', retryable=True)
            return result
        except Exception as exc:
            failure = error(exc, writing=method.startswith(('chat.post', 'files.complete'))
                            or method == 'chat.update')
            if failure is exc:
                raise
            raise failure from exc

    async def _history_page(self, target, *, cursor=None, limit=100, **read_options):
        target = self.normalize_target(target)
        method = 'conversations.replies' if target.thread else 'conversations.history'
        return await self.call(method, channel=target.channel, ts=target.thread, cursor=cursor, limit=limit, **read_options)

    @staticmethod
    def _history_result(body):
        return {'messages': body.get('messages', []),
                'next_cursor': body.get('response_metadata', {}).get('next_cursor') or None,
                'has_more': bool(body.get('has_more'))}

    async def history(self, target, *, cursor=None, limit=100, **read_options):
        return self._history_result(await self._history_page(target, cursor=cursor, limit=limit, **read_options))

    async def history_view(self, session, *, view=None, cursor=None, limit=100, before=None, around=None, **options):
        from azimuthd.surfaces.slack.product.history.task_view import task_history

        norm = str(view or 'compact').strip().lower()
        if norm not in {'compact', 'meta', 'raw', 'pure'}:
            raise CortexError('slack_invalid_history_view', f'Unsupported Slack history view: {view!r}', category='history')
        return await task_history(self, session, view=norm, cursor=cursor, limit=limit,
                                  before=before, around=around, **options)

    @staticmethod
    def _delivery_error(exc, receipts):
        """A rejected read cannot erase an acknowledged platform write."""
        failure = error(exc)
        if isinstance(failure, (NativeWriteRejected, ReadbackPending)):
            return failure
        if isinstance(failure, CortexError) and any(
                r.get('messages') or SlackProvider._file_share_started(r) for r in receipts):
            return CortexError(failure.code, failure.detail, category=failure.category,
                               retryable=failure.retryable, uncertain=True,
                               retry_after=failure.retry_after)
        return failure

    async def validate_target(self, target, *, receipts=()):
        """Verify a native parent before Outbox writes any part to its thread.

        Slack can accept chat.postMessage with a nonexistent thread_ts as a
        channel message. Core session bindings are not proof of native existence.
        Do not guess a different channel or silently fall back to its main view.
        """
        target = self.normalize_target(target)
        if not target.thread:
            return
        try:
            body = await self.call('conversations.replies', channel=target.channel,
                                   ts=target.thread, limit=1)
            # A parent with no replies need not have a thread_ts field yet.
            if not any(m.get('ts') == target.thread
                       and (m.get('thread_ts') or m.get('ts')) == target.thread
                       for m in body.get('messages', [])):
                raise CortexError('slack:thread_not_found', category='routing')
        except Exception as exc:
            raise self._delivery_error(exc, receipts) from exc

    async def media(self, target, reference):
        if self.media_reader:
            return await invoke(self.media_reader, target, reference)
        file = (await self.call('files.info', file=reference)).get('file')
        if not isinstance(file, dict):
            raise CortexError('slack_media_not_found', category='media')
        # Metadata is read from its original platform source. Actual task-bound
        # download resolves through the injected existing media service.
        return {'reference': reference, 'file': file, 'source': 'slack.files.info'}

    def _part_text(self, part):
        return self.presentation.slack_layout(part)[0]

    def _initial_layout(self, part):
        return self.presentation.slack_layout(part)[1]

    @staticmethod
    def _default_text_budget(receipt, index):
        from azimuthd.surfaces.slack.product.rendering import renderer
        return (renderer.SLACK_FALLBACK_TEXT_UTF8_BUDGET
                if receipt.get('replace_message_id') and index == 0
                else renderer.SLACK_POST_TEXT_UTF8_BUDGET)

    def _payloads(self, part, receipt):
        if receipt.get('reconcile_only_after_post'):
            return [{'text':part.text, 'unfurl_links':False, 'unfurl_media':False}]
        # Repeat the already-materialized legacy wire segment, not a new
        # presentation/split under today's renderer. Migration supplies only
        # source-owned text/blocks/mrkdwn/client_msg_id for this part.
        payload = receipt.get('legacy_payload')
        if isinstance(payload, dict):
            return [payload]
        if receipt.get('slack_layout'):
            from azimuthd.surfaces.slack.product.rendering.renderer import payload
            text = self._part_text(part)
            return [payload(text, item, default_budget=self._default_text_budget(receipt, idx))
                    for idx, item in enumerate(receipt['slack_layout'])]
        return self.presentation.slack_payloads(part, replace=bool(receipt.get('replace_message_id')))

    @staticmethod
    def _split_span(text, start, end):
        mid = start + max(1, (end - start) // 2)
        nl = text.rfind('\n', start + 1, min(mid + 1, end - 1))
        if nl > start:
            return nl + 1
        nl_after = text.find('\n', mid, end - 1)
        if nl_after != -1:
            return nl_after + 1
        return mid

    def _adapt_rejected_layout(self, part, receipt, index, payload, error_code):
        """Adapt only a definitely rejected, unsent segment; keep source offsets.

        Slack expands a Markdown block into native blocks (50-block limit) and
        applies HTML escaping + bare-URL autolinking to top-level text (4 KB
        chat.update limit). Shrink Block Kit fallback text first on msg_too_long,
        then split segments cleanly without truncating source or replaying sent parts.
        """
        if part.kind not in {'text', 'markdown', 'diff'} or receipt.get('legacy_payload'):
            return None
        from azimuthd.surfaces.slack.product.rendering import renderer
        text = self._part_text(part)
        layout = list(receipt['slack_layout']) if receipt.get('slack_layout') else self._initial_layout(part)
        if index >= len(layout):
            return None
        item = layout[index]
        default_budget = self._default_text_budget(receipt, index)
        if renderer.payload(text, item, default_budget=default_budget) != payload:
            return None
        start, end = item['start'], item['end']

        if error_code == 'slack:msg_too_long':
            if payload.get('blocks') and item['mode'] in {'markdown', 'diff_container'}:
                cur = renderer.slack_canonical_utf8_len(payload.get('text', ''))
                prev_budget = item.get('text_budget', default_budget)
                next_budget = max(renderer.MIN_FALLBACK_TEXT_UTF8_BUDGET, min(prev_budget, cur) // 2)
                if cur > renderer.MIN_FALLBACK_TEXT_UTF8_BUDGET and next_budget < prev_budget:
                    shrunk = {**item, 'text_budget': next_budget}
                    if renderer.payload(text, shrunk, default_budget=default_budget) != payload:
                        return [*layout[:index], shrunk, *layout[index + 1:]]
            if end - start <= 1:
                return None
            if item['mode'] == 'markdown' and not item.get('prefix') and not item.get('suffix'):
                pieces = renderer.layout(text[start:end], max_chars=max(1, (end - start) // 2))
                pieces = [{**p, 'start': p['start'] + start, 'end': p['end'] + start} for p in pieces]
                if len(pieces) == 1 and pieces[0]['start'] == start and pieces[0]['end'] == end and pieces[0]['mode'] == item['mode']:
                    mid = self._split_span(text, start, end)
                    pieces = [renderer.part(start, mid, mode='plain', reason='slack_msg_too_long'),
                              renderer.part(mid, end, mode='plain', reason='slack_msg_too_long')]
            elif item['mode'] == 'markdown':
                mid = self._split_span(text, start, end)
                lead = item.get('prefix', '')
                tail = item.get('suffix', '')
                close_marker = tail or ('\n```\n' if lead.lstrip().startswith('```') else '')
                open_marker = lead or (close_marker.lstrip('\n') if close_marker else '')
                if open_marker and close_marker and len(open_marker) + len(close_marker) < max(1, (end - start) // 2):
                    pieces = [
                        renderer.part(start, mid, mode='markdown', prefix=lead, suffix=close_marker, reason='slack_msg_too_long'),
                        renderer.part(mid, end, mode='markdown', prefix=open_marker, suffix=tail, reason='slack_msg_too_long'),
                    ]
                else:
                    pieces = [renderer.part(start, mid, mode='plain', reason='slack_msg_too_long'),
                              renderer.part(mid, end, mode='plain', reason='slack_msg_too_long')]
            else:
                mid = self._split_span(text, start, end)
                pieces = [renderer.part(start, mid, mode='plain', reason='slack_msg_too_long'),
                          renderer.part(mid, end, mode='plain', reason='slack_msg_too_long')]
            return [*layout[:index], *pieces, *layout[index + 1:]]

        if error_code in {'slack:invalid_blocks', 'slack:msg_blocks_too_long'}:
            if item['mode'] == 'markdown' and not item.get('prefix') and not item.get('suffix'):
                if end - start > 1:
                    pieces = renderer.layout(text[start:end], max_chars=max(1, (end - start) // 2))
                    pieces = [{**p, 'start': p['start'] + start, 'end': p['end'] + start} for p in pieces]
                    if len(pieces) == 1 and pieces[0]['start'] == start and pieces[0]['end'] == end and pieces[0]['mode'] == item['mode']:
                        pieces = renderer.plain_parts(start, end, 'slack_markdown_rejected')
                else:
                    pieces = renderer.plain_parts(start, end, 'slack_markdown_rejected')
                return [*layout[:index], *pieces, *layout[index + 1:]]
            if item['mode'] in {'markdown', 'diff_container'}:
                pieces = renderer.plain_parts(start, end, 'slack_blocks_rejected')
                return [*layout[:index], *pieces, *layout[index + 1:]]
        return None

    @staticmethod
    def _visible_content(message,payload,record,*,tagged=False,legacy=False):
        from azimuthd.surfaces.slack.product.text_equivalence import normalize
        actual=message.get('text','')
        if record.get('canonical_text') is not None:
            return normalize(actual,payload.get('text',''))==normalize(record['canonical_text'],payload.get('text',''))
        if normalize(actual,payload.get('text',''))==normalize(payload.get('text',''),payload.get('text','')) and actual:
            return True
        if legacy and payload.get('blocks') and actual:
            from markdown_it import MarkdownIt
            import re
            tokens=MarkdownIt().parse(payload.get('text',''))
            plain=' '.join(token.content for token in tokens if token.type in {'inline','fence','code_block'})
            if re.sub(r'\s+',' ',normalize(actual)).strip()==re.sub(r'\s+',' ',normalize(plain)).strip():return True
        # Slack transforms links/emoji and rich-block accessibility text.
        # A positive source-owned ts or our exact metadata key/segment, in the
        # exact target, identifies that actual visible platform message.
        # https://docs.slack.dev/messaging/formatting-message-text/
        return bool(payload.get('blocks') and message.get('blocks')==payload['blocks'])

    @staticmethod
    def _segment_target(target, receipt, index):
        root = receipt.get('replace_message_id')
        return replace(target, thread=root) if root and index and not target.thread else target

    async def _text_inspect(self, target, part, key, receipt):
        payloads = self._payloads(part, receipt)
        records = {int(r['segment']): dict(r) for r in receipt.get('messages', [])}
        tracked = 'slack_segment_write' in receipt
        pending = receipt.get('slack_segment_write', {}).get('pending')
        replace_id = receipt.get('replace_message_id')
        options = {'include_all_metadata': True} if pending is not None or not tracked else {}
        pages = {}
        for index, payload in enumerate(payloads):
            row = records.get(index, {})
            if tracked and pending is None and not row.get('ts'):
                # Earlier segments matched actual history. The durable write
                # cursor proves no request is outstanding for this suffix.
                return ResumeDelivery({**receipt, 'messages': list(records.values())})
            segment_target = self._segment_target(target, receipt, index)
            expected_ts = row.get('ts') or (replace_id if index == 0 else None)

            def matches(message):
                meta = message.get('metadata') or {}
                tag = meta.get('event_payload') or {}
                same_tag = (meta.get('event_type') == 'cortex_delivery'
                            and tag.get('key') == key and tag.get('segment') == index)
                if expected_ts:
                    if message.get('ts') != expected_ts:
                        return False
                    # A replacement's pre-existing timestamp alone does not
                    # prove that an unacknowledged edit got applied.
                    if not row.get('ts') and not same_tag:
                        return False
                elif not same_tag:
                    return False
                is_edit_root = index == 0 and replace_id and replace_id == segment_target.thread == message.get('ts')
                return ((is_edit_root or in_slack_target(message, segment_target))
                        and self._visible_content(message, payload, row, tagged=same_tag,
                                                  legacy=bool(receipt.get('legacy_payload'))))

            if segment_target not in pages and not (replace_id and index == 0):
                pages[segment_target] = await self.history(segment_target, limit=100, **options)
            page = pages.get(segment_target, {})
            match = next((m for m in page.get('messages', []) if matches(m)), None)
            if match is None and expected_ts:
                # A busy channel may have moved this message outside one page.
                body = await self._history_page(segment_target, oldest=expected_ts, latest=expected_ts,
                                                inclusive=True, limit=1, **options)
                match = next((m for m in body.get('messages', []) if matches(m)), None)
            elif match is None and index == pending:
                # Thread replies are paginated oldest-first. A pending segment
                # cannot precede the acknowledged prefix, so begin there.
                prior_ts = records.get(index - 1, {}).get('ts')
                cursor = None if prior_ts else page.get('next_cursor')
                while prior_ts or cursor:
                    page = await self.history(segment_target, cursor=cursor, limit=100,
                                              oldest=prior_ts, **options)
                    match = next((m for m in page['messages'] if matches(m)), None)
                    next_cursor = page['next_cursor']
                    if match or not next_cursor or next_cursor == cursor:
                        break
                    cursor = next_cursor
            if match is None:
                if tracked and row.get('ts') and pending is None:
                    raise ReadbackPending('native_write_outcome_unknown', 'Slack checkpoint not yet visible')
                return None
            records[index] = {**row, 'segment': index, 'ts': match['ts'], 'channel': target.channel}
            if index == pending:
                pending = None
                receipt = {**receipt, 'slack_segment_write': {'pending': None}}
        if pending is not None:
            return None
        return {**receipt, 'messages': list(records.values()), 'status': 'confirmed', 'confirmed': True}

    async def inspect(self, target, part, key, receipt):
        target = self.normalize_target(target)
        try:
            if receipt.get('replace_message_id') or part.kind in {'text', 'markdown', 'diff'}:
                return await self._text_inspect(target, part, key, receipt)
            pre_share = (receipt.get('target') == legacy_target(target)
                         and receipt.get('stage') in {'allocation', 'bytes'}
                         and not self._file_share_started(receipt)
                         and not receipt.get('ok')
                         and receipt.get('status') != 'confirmed')
            if receipt.get('file_id'):
                if pre_share:
                    result, unshared = await self.files.readback(receipt)
                    if unshared:
                        return ResumeDelivery(receipt)
                    return {**result, 'confirmed': True} if result else None
                result = await self.files.inspect(receipt)
                if result:
                    return {**result, 'confirmed': True}
            if pre_share and receipt['stage'] == 'allocation':
                # No ID reached the durable checkpoint before the bytes call.
                return ResumeDelivery(receipt)
            if self._file_share_started(receipt):
                raise ReadbackPending('native_write_outcome_unknown', 'Slack file share not yet visible')
            return None
        except Exception as exc:
            failure = self._delivery_error(exc, (receipt,))
            if failure is exc:
                raise
            raise failure from exc

    @staticmethod
    def _file_share_started(receipt):
        return receipt.get('stage') == 'sharing' or any(
            receipt.get(field) for field in ('platform_accepted', 'confirmed', 'share_ts'))

    async def _text_send(self, target, part, key, receipt, checkpoint):
        replace_id = receipt.get('replace_message_id')
        tracked = 'slack_segment_write' in receipt
        if receipt.get('slack_segment_write', {}).get('pending') is not None:
            raise ReadbackPending('native_write_outcome_unknown')
        records = {int(row['segment']): dict(row) for row in receipt.get('messages', [])}
        if not (receipt.get('slack_layout') or receipt.get('legacy_payload')
                or receipt.get('reconcile_only_after_post') or records):
            receipt = {**receipt, 'slack_layout': self._initial_layout(part)}
        payloads = self._payloads(part, receipt)
        index = 0
        while index < len(payloads):
            payload = payloads[index]
            segment_target = self._segment_target(target, receipt, index)
            if index in records:
                if tracked or replace_id:
                    # Tracked retries reached this point only after the Outbox
                    # reconfirmed the prefix. Do not touch acknowledged writes.
                    index += 1
                    continue
                # Preserve the pre-cursor behavior for old receipts without an
                # Outbox readback guard (including direct callers).
                row = records[index]
                body = await self._history_page(segment_target, oldest=row['ts'], latest=row['ts'],
                                                inclusive=True, limit=1)
                if any(m.get('ts') == row['ts'] and in_slack_target(m, segment_target)
                       and self._visible_content(m, payload, row, legacy=bool(receipt.get('legacy_payload')))
                       for m in body.get('messages', [])):
                    index += 1
                    continue
                del records[index]
            receipt = {**receipt, 'stage': 'message', 'sent_at': receipt.get('sent_at', time.time()),
                       'messages': list(records.values()), 'slack_segment_write': {'pending': index}}
            receipt.pop('fork_post_rejected', None)
            checkpoint(receipt)
            metadata = {'event_type': 'cortex_delivery', 'event_payload': {'key': key, 'segment': index}}
            updating = bool(replace_id and index == 0)
            try:
                if updating:
                    from azimuthd.core.edge.ports.managed_transport import before_write
                    before_write()
                    posted = await self.call('chat.update', channel=target.channel, ts=replace_id,
                                             metadata=metadata, **payload)
                else:
                    from azimuthd.core.edge.ports.managed_transport import before_write
                    before_write()
                    posted = await self.call('chat.postMessage', channel=target.channel,
                                             thread_ts=segment_target.thread, metadata=metadata,
                                             **({**payload, 'unfurl_links': False, 'unfurl_media': False}
                                                if receipt.get('no_unfurl') else payload))
            except CortexError as exc:
                if exc.uncertain or exc.code in _AMBIGUOUS_SLACK_WRITES:
                    raise ReadbackPending('native_write_outcome_unknown', str(exc),
                                          retry_after=exc.retry_after) from exc
                layout = (self._adapt_rejected_layout(part, receipt, index, payload, exc.code)
                          if exc.code in _LAYOUT_REJECTIONS else None)
                receipt = {**receipt, 'slack_segment_write': {'pending': None}}
                if receipt.get('reconcile_only_after_post'):
                    receipt['fork_post_rejected'] = True
                if layout is not None:
                    receipt['slack_layout'] = layout
                checkpoint(receipt)
                if layout is not None:
                    payloads = self._payloads(part, receipt)
                    continue
                raise NativeWriteRejected(exc.code, exc.detail, category=exc.category,
                                          retryable=exc.retryable, retry_after=exc.retry_after) from exc
            ts = posted.get('ts') or (replace_id if updating else None)
            if not ts:
                raise ReadbackPending('native_write_outcome_unknown', 'Slack response missing message timestamp')
            records[index] = {'segment': index, 'ts': ts, 'channel': target.channel}
            canonical = (posted.get('message') or {}).get('text')
            if canonical is None and replace_id:
                canonical = posted.get('text')
            if canonical is not None and canonical != payload.get('text'):
                records[index]['canonical_text'] = canonical
            receipt = {**receipt, 'messages': list(records.values()), 'slack_segment_write': {'pending': None}}
            checkpoint(receipt)
            index += 1
        confirmed = await self.inspect(target, part, key, receipt)
        if isinstance(confirmed, dict):
            return confirmed
        raise ReadbackPending('native_write_outcome_unknown', 'Slack message not observed')

    async def send(self, target, part, key, receipt, checkpoint):
        target = self.normalize_target(target)
        if target.platform != 'slack':
            raise CortexError('wrong_provider', category='configuration')
        if receipt.get('replace_message_id') or part.kind in {'text', 'markdown', 'diff'}:
            return await self._text_send(target, part, key, receipt, checkpoint)
        try:
            # Presentation must already have been expanded into standard image
            # parts by the shared Outbox planner. This preserves per-page resume.
            with source(part.path) as (path, size):
                receipt = {**receipt, 'target': legacy_target(target), 'name': part.name or Path(part.path).name,
                           'size': size, 'kind': part.kind}
                checkpoint(receipt)
                result = await self.files.upload(path, receipt, '', checkpoint)
                return {**result, 'confirmed': True}
        except Exception as exc:
            failure = self._delivery_error(error(exc, writing=True), (receipt,))
            if failure is exc:
                raise
            raise failure from exc

    async def close(self):
        close_files = getattr(self.files, 'close', None)
        if close_files:
            await invoke(close_files)
        close = getattr(self.web, 'close', None)
        if close:
            await invoke(close)



def create_provider(cfg,root):
    from azimuthd.surfaces.slack.product.media import MediaAdapter
    media=MediaAdapter.from_config(cfg,artifact_dir=str(Path(root['state_dir'])/'inbound-media'))
    web=SlackHTTP(media.slack_token,base_url=cfg.get('base_url','https://slack.com/api'),proxy=cfg.get('proxy'))
    result=SlackProvider(web,proxy=cfg.get('proxy'),media_reader=media.get_callback())
    result.media_adapter=media;result.root_config=root;return result
