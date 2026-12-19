"""Plan A: reference-only OneBot transport for the semantic QQ Outbox."""
import json
import time

from azimuthd.core.edge.ports.contracts import CortexError, ReadbackPending, signed_message_id
from azimuthd.core.edge.ports.transport import error
from azimuthd.surfaces.qq.product.forward_recovery import _forward_id_from_row, _resolve_login, call
from azimuthd.surfaces.qq.product.native_forward import identity
from azimuthd.surfaces.qq.product.operations import FORWARD_PART_PREFIX
from azimuthd.surfaces.qq.gateway.outbound_rejection import GroupSendTemporarilyRejected


def body(part):
    if part.source.startswith(FORWARD_PART_PREFIX):
        return json.loads(part.source[len(FORWARD_PART_PREFIX):])
    return None


def _originals(target, spec):
    expected = spec['originals']
    if (spec['target_group_id'] != target.channel or not expected
            or len({x['group_id'] for x in expected}) != 1):
        raise CortexError('qq_quote_target_mismatch', category='configuration')
    return expected


async def inspect(provider, target, spec, receipt):
    expected = _originals(target, spec)
    mid = receipt.get('message_id')
    if not receipt.get('quote_wire_started') or not mid:
        # Without an ID returned by this exact wire action, identical cards
        # posted by independent requests cannot identify this delivery.
        return None
    async def matches(row):
        meta = identity(row)
        if (not meta or meta['group_id'] != target.channel or meta['sender_id'] != own
                or not meta['message_id'] or meta['seq'] <= 0 or meta['time'] < receipt['sent_at'] - 2):
            return False
        fid = _forward_id_from_row(row)
        if not fid:
            return False
        from azimuthd.surfaces.qq.product.forward_recovery import read_forward
        card = await read_forward(provider, target, row, fid)
        nodes = (card or {}).get('messages')
        return isinstance(nodes, list) and [identity(node) for node in nodes] == expected

    try:
        own = str((await _resolve_login(provider, target))['user_id'])
        row = await call(provider, target, 'get_msg', {'message_id': int(mid)}, missing_ok=True)
        if row and signed_message_id(row.get('message_id')) == mid and await matches(row):
            return {**receipt, 'confirmed': True, 'status': 'confirmed'}
    except Exception as exc:
        failure = error(exc)
        if failure.retryable:
            raise ReadbackPending(failure.code, failure.detail, retry_after=failure.retry_after) from exc
        raise
    return None


async def send(provider, target, spec, receipt, checkpoint):
    expected = _originals(target, spec)
    if receipt.get('quote_wire_started') and not receipt.get('message_id'):
        # Includes recovery of receipts left by the old Outbox or a crash.
        raise CortexError('qq_quote_outcome_unknown', 'Forward started without an attributable message ID',
                          category='delivery', uncertain=True)
    if not receipt.get('quote_wire_started'):
        # The delivery may have queued for a while; fail closed if the ID no
        # longer resolves to the same original before the one allowed write.
        for ref in expected:
            row = await call(provider, target, 'get_msg', {'message_id': int(ref['message_id'])}, missing_ok=True)
            if (identity(row) != ref or row.get('message_type') != 'group'
                    or not isinstance(row.get('message'), list)
                    or any(p.get('type') == 'forward' for p in row['message'])):
                raise CortexError('qq_quote_original_unavailable', category='delivery')
        before_wire = receipt
        receipt = {**receipt, 'stage': 'message', 'quote_wire_started': True, 'sent_at': time.time()}
        checkpoint(receipt)
        try:
            posted = await call(provider, target, 'send_group_forward_msg', {
                'group_id': int(target.channel),
                'messages': [{'type': 'node', 'data': {'id': row['message_id']}} for row in expected],
            })
        except Exception as exc:
            failure = error(exc, writing=True)
            if isinstance(failure, GroupSendTemporarilyRejected) or failure.code == 'qq_recovery_connect':
                checkpoint(before_wire)
                raise
            if failure.code == 'qq:DeliveryRejectedError':
                raise CortexError('qq_quote_rejected', failure.detail, category='delivery') from exc
            # This OneBot action offers no request ID to look up the outcome.
            # Keep the POST error itself as the terminal diagnostic.
            raise CortexError(failure.code, failure.detail or str(exc), category='delivery',
                              uncertain=failure.uncertain or failure.retryable) from exc
        mid = signed_message_id(posted.get('message_id')) if isinstance(posted, dict) else ''
        if not mid:
            raise CortexError('qq_quote_outcome_unknown', 'OneBot returned no valid forward message ID',
                              category='delivery', uncertain=True)
        receipt = {**receipt, 'message_id': mid}
        checkpoint(receipt)

    if result := await inspect(provider, target, spec, receipt):
        return result
    raise ReadbackPending('qq_quote_awaiting_readback')
