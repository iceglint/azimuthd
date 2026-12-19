"""Credential-safe CLI sharing the model-independent query implementation."""
import argparse
from datetime import datetime
import json
import logging
from pathlib import Path
import sys
import time
from zoneinfo import ZoneInfo

from azimuthd.surfaces.slack.product.history.core import Budget, Reader, build_context, search_result, timestamp
from azimuthd.surfaces.slack.product.history import store

from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT
ADAPTER = RUNTIME_ROOT


def time_arg(value):
    try:
        timestamp(value)
        return value
    except ValueError:
        dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZoneInfo('Asia/Shanghai'))
        return f'{dt.timestamp():.6f}'


def parser():
    p = argparse.ArgumentParser(description='Read Slack history or preview the exact history context window.')
    p.add_argument('command', choices=['history', 'thread', 'search', 'context', 'trace'])
    p.add_argument('--channel', required=True)
    p.add_argument('--after', type=time_arg)
    p.add_argument('--before', type=time_arg)
    p.add_argument('--thread-ts')
    p.add_argument('--cursor', help='Resume a history/thread API page; retain earlier pages when combining results.')
    p.add_argument('--include-threads', action='store_true')
    p.add_argument('--query')
    p.add_argument('--author')
    p.add_argument('--n', type=int)
    p.add_argument('--max-pages', type=int, default=10)
    p.add_argument('--max-messages', type=int, default=500)
    p.add_argument('--seconds', type=float, default=30)
    p.add_argument('--max-chars', type=int, default=40000)
    p.add_argument('--limit', type=int, default=50)
    p.add_argument('--event-id')
    p.add_argument('--message-ts')
    p.add_argument('--links', action='store_true', help='Fetch canonical permalinks for returned messages (extra API calls).')
    p.add_argument('--format', choices=['json', 'text'], default='json')
    return p


def execute(args):
    from azimuthd.surfaces.slack.product.ops.slack_actions import connect
    from azimuthd.surfaces.slack.product.ops.session_policies import policy_for_channel, DEFAULT_PATH as POLICIES_PATH
    if args.limit <= 0:
        raise ValueError('limit must be positive')
    if args.command == 'thread' and not args.thread_ts:
        raise ValueError('thread requires --thread-ts')
    if args.command == 'search' and not args.query:
        raise ValueError('search requires --query')
    if args.command == 'context' and not args.before:
        raise ValueError('context requires --before set to the current request timestamp')
    if args.command == 'trace' and bool(args.event_id) == bool(args.message_ts):
        raise ValueError('trace requires exactly one of --event-id or --message-ts')
    if args.n is not None and (args.command != 'context' or args.n <= 0):
        raise ValueError('--n is a positive context-only round limit')
    if args.cursor and (args.command not in ('history', 'thread') or args.include_threads):
        raise ValueError('--cursor supports history or thread without --include-threads')
    budget = Budget(args.max_pages, args.max_messages, args.seconds)
    if args.command == 'trace':
        # Local diagnostics must remain usable when Slack is unavailable.
        import re
        if not re.fullmatch(r'[CG][A-Z0-9]+', args.channel):
            raise ValueError('trace requires a channel ID')
        with store.readonly(ADAPTER / 'state.sqlite3') as db:
            return store.trace(db, args.channel, event_id=args.event_id, message_ts=args.message_ts)
    api = connect()
    channel = api.resolve(args.channel)
    if not channel.get('is_member'):
        raise ValueError('bot must be a channel member')
    before = args.before or f'{time.time():.6f}'
    anchor, seen = None, set()
    after = args.after
    include_threads = args.include_threads
    root = args.thread_ts
    if args.command == 'context':
        p = policy_for_channel(channel['id'], api.cfg.get('session_policies_file', POLICIES_PATH))
        scope = 'thread' if root else p['scope']
        include_threads = scope == 'channel'
        with store.readonly(ADAPTER / 'state.sqlite3') as db:
            anchor = store.find_anchor(db, channel['id'], before, scope, root or '')
            # A preview shows the same already-submitted suppression as the live session.
            from azimuthd.surfaces.slack.product.ops.session_policies import session_key
            key = session_key(api.cfg['team_id'], channel['id'], root or '', p, float(before))
            binding = db.execute('select thread_id from sessions where conversation=?', (key,)).fetchone()
            if binding:
                seen = store.seen_records(db, binding[0])
        if anchor:
            after = anchor['reply_ts']
    reader = Reader(api.web, api.cfg['team_id'], budget)
    result = reader.fetch(channel['id'], before=before, after=after,
                          thread_ts=root, include_threads=include_threads, cursor=args.cursor)
    from azimuthd.surfaces.slack.product.audio.integration import enrich
    with store.readonly(ADAPTER / 'state.sqlite3') as db:
        result = enrich(db, result)
    if args.command == 'context':
        from azimuthd.surfaces.slack.product.interactions.context import read_context
        questionnaires, questionnaire_gaps = read_context(api.cfg, channel['id'], before, scope, root or '')
        result = build_context(result, request_ts=before, anchor=anchor, n=args.n,
                               max_chars=args.max_chars, seen=seen, own_user=api.cfg['bot_user_id'],
                               questionnaires=questionnaires, questionnaire_gaps=questionnaire_gaps)
        result['scope'] = scope
        result['anchor_missing'] = anchor is None
    elif args.command == 'search':
        result = search_result(result, args.query, args.author)
    elif args.author:
        result['messages'] = [m for m in result['messages'] if m['author_id'] == args.author]
    key = 'matches' if args.command == 'search' else 'messages'
    items = result[key]
    # Context preview must not silently apply the CLI's independent row limit.
    if args.command != 'context' and len(items) > args.limit:
        result[key] = items[-args.limit:]
        result['output_truncated'] = True
        first = result[key][0]['message'] if key == 'matches' else result[key][0]
        result['continue_before'] = first['ts']
        result['coverage']['complete'] = False
    else:
        result['output_truncated'] = False
    if args.links:
        for item in result[key]:
            msg = item['message'] if key == 'matches' else item
            try:
                link = reader.call('chat_getPermalink', channel=msg['channel_id'], message_ts=msg['ts'])
                msg['permalink'] = link['permalink']
            except Exception:
                msg['permalink_unavailable'] = True
        result['coverage']['api_calls'] = reader.pages
    return {'ok': True, 'command': args.command, 'timezone': 'Asia/Shanghai', **result}


def main(argv=None):
    logging.disable(logging.CRITICAL)
    args = parser().parse_args(argv)
    try:
        result = execute(args)
    except Exception as exc:
        # Never echo credential-bearing SDK exception strings.
        result = {'ok': False, 'error': getattr(exc, 'result', None) or type(exc).__name__}
        if isinstance(exc, ValueError):
            result['detail'] = str(exc)
    if args.format == 'json' or not result.get('ok') or args.command == 'trace':
        print(json.dumps(result, ensure_ascii=False))
    else:
        for row in result.get('matches', result.get('messages', [])):
            msg = row.get('message', row)
            when = datetime.fromtimestamp(float(msg['ts']), ZoneInfo('Asia/Shanghai')).isoformat()
            print(f"{when} {msg['author_id']} [{msg['ts']}] {msg['text']}")
            if msg.get('permalink'):
                print(msg['permalink'])
        print('Coverage: ' + json.dumps(result.get('coverage', {}), ensure_ascii=False))
    return 0 if result.get('ok') else 1


if __name__ == '__main__':
    raise SystemExit(main())
