def fetch_thread_starter(web, target):
    # In mentions mode, the real root may never have been admitted to Core.
    # Use the bot's exact top-level channel history entry, not the first reply.
    from azimuthd.surfaces.slack.product.history.core import is_human
    data = web.conversations_history(channel=target.channel, oldest=target.thread, latest=target.thread,
                                     inclusive=True, limit=1)
    if not data.get('ok'):
        raise RuntimeError('thread root metadata unavailable')
    return next((row['user'] for row in data.get('messages', ())
                 if row.get('ts') == target.thread and row.get('thread_ts') in (None, target.thread)
                 and is_human(row) and not row.get('app_id') and not row.get('hidden')
                 and row.get('subtype') in (None, '', 'file_share', 'me_message')), None)
