"""Confirmed group rejection evidence shared by gateway and direct OneBot sends."""
import re

from azimuthd.core.edge.ports.contracts import CortexError


class GroupSendTemporarilyRejected(CortexError):
    """OneBot explicitly refused this attempt; no message was accepted."""

    def __init__(self, detail):
        super().__init__('qq_group_send_temporarily_rejected', detail, category='delivery',
                         retryable=True, uncertain=False)


def group_send_temporarily_rejected(body):
    if not isinstance(body, dict):
        return False
    native = body.get('error_detail', body)
    if (not isinstance(native, dict) or native.get('status') != 'failed'
            or native.get('retcode') != 100 or 'data' not in native or native['data'] is not None):
        return False
    wording = native.get('wording')
    return isinstance(wording, str) and wording.startswith('send group message rejected: result=120 err=')


def group_membership_rejected(body):
    if not isinstance(body, dict):
        return False
    # Legacy IM Relay wrapped the full NapCat response under error_detail
    # while incorrectly naming the outer result "unknown".
    native = body.get('error_detail', body)
    if (not isinstance(native, dict) or native.get('status') != 'failed'
            or native.get('retcode') != 100):
        return False
    wording = native.get('wording')
    return (isinstance(wording, str) and '已被移出该群' in wording
            and re.search(r'\bresult=110\b', wording) is not None)
