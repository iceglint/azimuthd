"""Protocol-neutral IM reply triggers, safe for standalone source listeners."""


def reply_trigger(*, all_messages=False, mentioned=False, direct=False):
    return bool(all_messages or mentioned or direct)
