"""Registered qqbot stickers use a different wire contract from canonical Parts."""
import json
import time

import httpx

from azimuthd.core.edge.ports.contracts import CortexError, ReadbackPending, signed_message_id
from azimuthd.core.edge.ports.transport import error, invoke

from azimuthd.surfaces.qq.product.forward_recovery import call


async def post(gateway, group, key, reply_to):
    request = {'group_id': int(group), 'key': key}
    if reply_to:
        request['reply_message_id'] = int(reply_to)
    from azimuthd.core.edge.ports.managed_transport import before_write
    before_write()
    response = await gateway.client.post(
        gateway.base_url + '/api/stickers/send', headers=gateway.headers or None, json=request,
    )
    try:
        body = response.json()
    except ValueError:
        body = response.text
    detail = json.dumps({'http_status': response.status_code, 'response': body}, ensure_ascii=False)
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        failure = error(exc, writing=True)
        failure.detail = detail
        raise failure from exc
    if isinstance(body, dict):
        # OneBot IDs can be negative, but never zero or booleans.
        mid = signed_message_id(body.get('message_id'))
        if (body.get('status') == 'ok' and mid
                and str(body.get('group_id')) == str(group)
                and body.get('key') == key
                and body.get('reply_message_id') == request.get('reply_message_id')):
            return mid
    raise CortexError('qq_sticker_invalid_receipt', detail, category='delivery',
                      retryable=True, uncertain=True)


async def inspect(provider, target, receipt):
    mid = receipt.get('message_id')
    if not mid:
        return None
    reply = str(receipt.get('reply_to_message_id') or '')
    if provider.napcat_base_url or provider.files:
        # /api/stickers/send dispatches through BaseBot, which does not
        # synchronously write the Gateway message log. Check native QQ.
        row = await call(provider, target, 'get_msg', {'message_id': int(mid)}, missing_ok=True)
        if not row:
            return None
        parts = row.get('message') or []
        if (str(row.get('group_id')) != target.channel
                or int(row.get('message_seq') or 0) <= 0
                or [str(p.get('data', {}).get('id')) for p in parts if p.get('type') == 'reply']
                != ([reply] if reply else [])
                or not any(p.get('type') in {'image', 'face', 'mface'} for p in parts)):
            return None
    else:
        row = await invoke(provider.qq.message_by_id, target.channel, mid)
        if (not row or str(row.get('chat_id')) != target.channel
                or str(row.get('reply_to') or '') != reply):
            return None
    if str(row.get('message_id')) != str(mid):
        return None
    return {**receipt, 'confirmed': True, 'status': 'confirmed'}


async def send(provider, target, sticker, receipt, checkpoint):
    if receipt.get('message_id'):
        # The Outbox has already attempted readback. Never reissue the POST
        # just because the native message is not observable yet.
        raise ReadbackPending('qq_sticker_not_observed')
    if receipt.get('sticker_post_started'):
        # No idempotency key or reliable way to identify a lost receipt.
        raise CortexError('qq_sticker_outcome_unknown', category='delivery', uncertain=True)

    receipt = {**receipt, 'kind': 'sticker', 'sent_at': time.time()}
    checkpoint({**receipt, 'sticker_post_started': True})
    try:
        mid = await post(provider.qq, target.channel, sticker, receipt.get('reply_to_message_id'))
    except (CortexError, httpx.RequestError) as exc:
        failure = error(exc, writing=True)
        if failure.uncertain:
            # No recoverable message ID; preserve the original transport error.
            failure.retryable = False
        else:
            checkpoint(receipt)
        if failure is exc:
            raise
        raise failure from exc
    receipt = {**receipt, 'message_id': mid}
    checkpoint(receipt)
    # Outbox performs the same readback on the initial attempt and on recovery.
    return receipt
