"""Lightweight terminal interface to the existing current-task API."""
from azimuthd.tools.process.environment import env_value
import argparse
from functools import partial
import json
import os
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import build_opener, HTTPRedirectHandler, ProxyHandler, Request

from azimuthd.core.edge.ports.contracts import TASK_HELP_TOPICS
from azimuthd.core.authority.identity.task_identity import resolve_task_token


class Parser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, allow_abbrev=False, **kwargs)

    def error(self, message):
        raise TaskError('invalid_arguments', None, message, 2)


class TaskError(Exception):
    def __init__(self, kind, status, detail, code):
        self.data = {'error': kind, 'http_status': status, 'detail': detail}
        self.code = code


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def json_args(parser, *, required=False):
    group = parser.add_mutually_exclusive_group(required=required)
    group.add_argument('--json', help='JSON object')
    group.add_argument('--stdin', action='store_true', help='Read JSON from stdin')


def payload(args):
    raw = sys.stdin.read() if args.stdin else args.json
    data = json.loads(raw) if raw is not None else {}
    if not isinstance(data, dict):
        raise ValueError('JSON payload must be an object')
    return data


def segment(value):
    if not value or value in {'.', '..'} or '/' in value or '\\' in value:
        raise ValueError('Expected a single path component')
    return quote(value, safe='')


def decoded(body):
    text = body.decode(errors='replace')
    try:
        return json.loads(text)
    except ValueError:
        return text


def get_result(path, *, base, token, method='GET', query=None, body=None, timeout=150):
    credential = resolve_task_token(token or os.environ.get('AZIMUTH_TASK_TOKEN', ''))
    if not credential:
        raise ValueError('No active task lease; provide --token or call from the current task')
    params = urlencode({k: v for k, v in (query or {}).items() if v is not None})
    url = base.rstrip('/') + path + ('?' + params if params else '')
    req = Request(url, method=method, data=None if body is None else json.dumps(body).encode())
    req.add_unredirected_header('X-Azimuth-Task', credential)
    if body is not None:
        req.add_header('Content-Type', 'application/json')
    if env_value('AZIMUTH_TASK_HTTP_PROXY') == 'managed':
        proxy = urlsplit(os.environ.get('http_proxy') or os.environ.get('HTTP_PROXY') or '')
        if not proxy.netloc:
            raise ValueError('native managed proxy is unavailable')
        req.set_proxy(proxy.netloc, proxy.scheme)
    try:
        with build_opener(ProxyHandler({}), NoRedirect()).open(req, timeout=timeout) as response:
            result = decoded(response.read())
            if isinstance(result, dict) and result.get('logged_in') is False:
                raise TaskError('not_logged_in', response.status, result, 3)
            return result
    except HTTPError as exc:
        with exc:
            raise TaskError('http_error', exc.code, decoded(exc.read()), 3 if exc.code >= 500 else 2) from None
    except (URLError, OSError) as exc:
        raise TaskError('transport_error', None, str(getattr(exc, 'reason', exc)), 3) from None


def event_request(request, action, spec):
    prefix = '/v1/'
    if action in ('health','capabilities'):
        return request(prefix + 'events/' + action)
    if action == 'read-ref':
        return request(prefix + 'events/read_ref', query=spec)
    if action == 'waitpoint':
        return request(prefix + 'waitpoints', method='POST', body=spec)
    return request(prefix + 'events/' + action, method='POST', body=spec,
                   timeout=86400 if action == 'wait' else 150)


def main(argv=None):
    class HistoryOutput(str):
        pass

    def invoke():
        parser = Parser(prog='cortex-task' if os.path.basename(sys.argv[0]) == 'cortex-task' else 'azimuth-task', description='Call the current task API. Output is JSON.')
        parser.add_argument('--token', default=None, help='Override the current task lease')
        sub = parser.add_subparsers(dest='command', required=True)
        h = sub.add_parser('history', help='Read current or authorized session history')
        h.add_argument('--session', dest='session_id')
        h.add_argument('--cursor')
        h.add_argument('--limit', type=int)
        h.add_argument('--view', choices=('meta', 'meta-full', 'pure', 'compact', 'raw'))
        h.add_argument('--before')
        h.add_argument('--around')
        h.add_argument('--after')
        h.add_argument('--query')
        h.add_argument('--regex')
        h.add_argument('--sender')
        h.add_argument('--message', dest='message_id')
        h.add_argument('--context', type=int)
        h.add_argument('--max-bytes', type=int)
        for flag in ('human-only', 'include-activity', 'full', 'text'):
            h.add_argument('--' + flag, action='store_true', default=None)

        asset = sub.add_parser('asset', help='Search host-projected assets or issue/revoke a handle')
        asset.add_argument('action', choices=('search','inspect','issue','revoke'))
        asset.add_argument('--query')
        json_args(asset)
        delegate = sub.add_parser('delegate', help='Act on an explicitly granted route')
        delegate.add_argument('action', help='Registered operation, e.g. policy.read, policy.write, '
                                            'overlay.read, overlay.write, history.read, schedules.manage')
        json_args(delegate)
        m = sub.add_parser('media', help='Fetch referenced media and return its registered local path')
        m.add_argument('reference')
        m.add_argument('--session', dest='session_id')
        t = sub.add_parser('targets', help='Find authorized targets')
        t.add_argument('--query')
        move = sub.add_parser('transfer-input', help='Move the current native user input without rewriting it')
        move.add_argument('--request-key', required=True)
        move.add_argument('--item-id', help='Omit only for a turn with one eligible user input')
        address = move.add_mutually_exclusive_group(required=True)
        address.add_argument('--target-session-id')
        address.add_argument('--target-channel', help='Slack channel; requires --destination new_thread')
        move.add_argument('--destination', choices=['new_thread'])
        move.add_argument('--routing-note', help='Audit-only annotation, never user text')
        sub.add_parser('update-status', help='Read Azimuthd update state').add_argument('--json', action='store_true')
        sub.add_parser('docs', help='Read the action and API contract')
        help_cmd = sub.add_parser('help', help='Read this conversation’s current Azimuthd help')
        help_cmd.add_argument('topic', nargs='?', default='overview', choices=TASK_HELP_TOPICS)
        help_cmd.add_argument('--json', action='store_true')

        sub.add_parser('subthreads', help='Read same-group QQ coordinator background milestones')
        from azimuthd.core.edge.ports.platform_registry import adapters
        for adapter in adapters(discover=True):
            if adapter.onboarding:
                adapter.onboarding('task_cli_options', sub, json_args)
        op = sub.add_parser('op', help='Call an adapter operation; read docs for its schema',
                            description='Call a task-bound adapter operation (e.g. QQ forward.search or forward.quote). '
                                        'Run azimuth-task docs or azimuth-task op catalog for schemas.')
        op.add_argument('name')
        json_args(op)
        s = sub.add_parser('status', help='Read delivery state (accepted is not delivered)')
        s.add_argument('delivery_id')
        s.add_argument('--version', type=int)
        s.add_argument('--wait', type=float)
        r = sub.add_parser('retry', help='Retry the same authorized failed delivery')
        r.add_argument('delivery_id')
        sub.add_parser('subscriptions', help='List subscriptions you can manage in this channel/group')
        create = sub.add_parser('subscribe', help='Create an event subscription; see docs')
        json_args(create)
        update = sub.add_parser('subscription-update', help='Replace an event subscription configuration')
        update.add_argument('id')
        json_args(update)
        delete = sub.add_parser('subscription-cancel', help='Cancel a subscription you can manage')
        delete.add_argument('id')
        events = sub.add_parser('events', help='Use task-bound event controls').add_subparsers(
            dest='event_action', required=True)
        for name in ('wait', 'ack', 'waitpoint', 'health', 'capabilities', 'read-ref'):
            action = events.add_parser(name)
            if name not in ('health','capabilities'):
                json_args(action, required=True)
        # Permit the lease option before or after the action.
        for action in (*sub.choices.values(), *events.choices.values()):
            action.add_argument('--token', default=argparse.SUPPRESS, help='Override the current task lease')
        # URL-safe leases may start with '-'; argparse would misread such a
        # value as another option even when the shell passed it verbatim.
        words = iter(sys.argv[1:] if argv is None else argv)
        normalized = []
        for word in words:
            if word == '--token':
                value = next(words, None)
                word = word if value is None else f'--token={value}'
            normalized.append(word)
        args = parser.parse_args(normalized)
        api = os.environ.get('AZIMUTH_TASK_API_URL') or 'http://127.0.0.1:18184'
        parsed = urlsplit(api)
        if (parsed.scheme not in {'http', 'https'} or not parsed.hostname or parsed.username or parsed.password
                or parsed.query or parsed.fragment or parsed.path not in {'', '/'}):
            raise ValueError('Invalid configured task API origin')
        request = partial(get_result, base=api, token=args.token)
        cmd = args.command
        prefix = '/v1/'
        if cmd == 'help':
            data = request(prefix + 'help', query={'topic': args.topic, 'format': 'json' if args.json else 'text'})
            return data if args.json else HistoryOutput(data)
        if cmd == 'history':
            from azimuthd.core.edge.ports.history_query import encode, text_page
            data = request(prefix + cmd, query={k: v for k, v in vars(args).items()
                                               if k not in {'token', 'command', 'text'}})
            return HistoryOutput(text_page(data) if args.text else encode(data))
        if cmd in ('media', 'targets'):
            return request(prefix + cmd, query={k: v for k, v in vars(args).items() if k not in {'token', 'command'}})
        if cmd == 'transfer-input':
            return request(prefix + cmd, method='POST', body={
                k: v for k, v in vars(args).items() if k not in {'token', 'command'} and v is not None})
        if cmd in ('asset','delegate'):
            body = payload(args)
            if getattr(args,'query',None) is not None:
                body['query'] = args.query
            return request(prefix + ('assets/' if cmd == 'asset' else 'delegate/') + segment(args.action),
                           method='POST',body=body)
        if cmd == 'op':
            return request(prefix + 'operation', method='POST', body={'operation': args.name, 'payload': payload(args)})
        if cmd == 'update-status':
            return request(prefix + 'update')
        if cmd == 'subthreads':
            return request(prefix + 'subthreads')
        if handler := getattr(args, 'surface_handler', None):
            return handler(args, request)
        if cmd == 'status':
            return request(prefix + 'status/' + segment(args.delivery_id), query={'version': args.version, 'wait': args.wait})
        if cmd == 'retry':
            return request(prefix + 'retry/' + segment(args.delivery_id), method='POST')
        if cmd == 'events':
            return event_request(request, args.event_action, {} if args.event_action in ('health','capabilities') else payload(args))
        if cmd == 'subscriptions':
            return request(prefix + 'subscriptions')
        if cmd == 'subscribe':
            return request(prefix + 'subscriptions', method='POST', body=payload(args))
        if cmd == 'subscription-update':
            return request(prefix + 'subscriptions/' + segment(args.id), method='PUT', body=payload(args))
        if cmd == 'subscription-cancel':
            return request(prefix + 'subscriptions/' + segment(args.id), method='DELETE')
        return request(prefix + 'docs')
    try:
        result = invoke()
        print(result if isinstance(result, HistoryOutput) else json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except TaskError as exc:
        print(json.dumps(exc.data, ensure_ascii=False), file=sys.stderr)
        return exc.code
    except (OSError, ValueError) as exc:
        print(json.dumps({'error':'invalid_input', 'http_status':None, 'detail':str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
