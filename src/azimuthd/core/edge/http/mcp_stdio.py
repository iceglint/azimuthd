"""Small stdlib MCP stdio server for Cortex's typed transport tools.

No SDK imports on the subprocess startup path. The supported annotation subset
is explicit: unsupported types fail registration rather than advertise a lie.
"""
import asyncio
from dataclasses import asdict, dataclass
import inspect
import json
import os
import select
import sys
import threading
import types
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints


@dataclass
class TextContent:
    type: str
    text: str


@dataclass
class ImageContent:
    type: str
    data: str
    mimeType: str


@dataclass
class CallToolResult:
    content: list
    isError: bool = False


def type_schema(annotation):
    if annotation in (Any, inspect.Parameter.empty):
        return {}
    if annotation is type(None):
        return {'type': 'null'}
    origin, args = get_origin(annotation), get_args(annotation)
    if origin in (Union, types.UnionType):
        return {'anyOf': [type_schema(a) for a in args]}
    if origin is Literal:
        result = type_schema(type(args[0]))
        result['enum' if len(args) > 1 else 'const'] = list(args) if len(args) > 1 else args[0]
        return result
    if annotation is list or origin is list:
        return {'type': 'array', 'items': type_schema(args[0]) if args else {}}
    if annotation is dict or origin is dict:
        return {'type': 'object', 'additionalProperties': type_schema(args[1]) if args else True}
    primitive = {str: 'string', int: 'integer', float: 'number', bool: 'boolean'}
    if annotation in primitive:
        return {'type': primitive[annotation]}
    raise TypeError(f'Unsupported MCP annotation: {annotation!r}')


def input_schema(fn):
    hints = get_type_hints(fn)
    properties, required = {}, []
    for name, param in inspect.signature(fn).parameters.items():
        schema = type_schema(hints.get(name, param.annotation))
        schema['title'] = name.title().replace('_', ' ')
        if param.default is inspect.Parameter.empty:
            required.append(name)
        else:
            schema['default'] = param.default
        properties[name] = schema
    result = {'properties': properties, 'title': fn.__name__ + 'Arguments', 'type': 'object'}
    if required:
        result['required'] = required
    return result


def validate(value, schema):
    """Validate the advertised subset before invoking side-effecting tools."""
    if 'anyOf' in schema:
        for candidate in schema['anyOf']:
            try:
                validate(value, candidate)
                return
            except ValueError:
                pass
        raise ValueError('Argument does not match any allowed type')
    typ = schema.get('type')
    valid = {'string': lambda: isinstance(value, str),
             'integer': lambda: type(value) is int,
             'number': lambda: type(value) in (int, float),
             'boolean': lambda: type(value) is bool,
             'object': lambda: isinstance(value, dict),
             'array': lambda: isinstance(value, list),
             'null': lambda: value is None}
    if typ and not valid[typ]():
        raise ValueError(f'Expected {typ}')
    if 'enum' in schema and value not in schema['enum']:
        raise ValueError('Argument is not an allowed enum value')
    if 'const' in schema and value != schema['const']:
        raise ValueError('Argument is not the required constant')
    if typ == 'array':
        for item in value:
            validate(item, schema['items'])
    if typ == 'object' and isinstance(schema.get('additionalProperties'), dict):
        for item in value.values():
            validate(item, schema['additionalProperties'])


class StdioMCP:
    def __init__(self, name):
        self.name = name
        self.tools = {}

    def tool(self):
        def register(fn):
            self.tools[fn.__name__] = (fn, {
                'name': fn.__name__, 'description': fn.__doc__ or '',
                'inputSchema': input_schema(fn),
            })
            if get_type_hints(fn).get('return') is str:
                self.tools[fn.__name__][1]['outputSchema'] = {
                    'properties': {'result': {'title': 'Result', 'type': 'string'}},
                    'required': ['result'], 'title': fn.__name__ + 'Output', 'type': 'object'}
            return fn
        return register

    async def call(self, params):
        try:
            fn, descriptor = self.tools[params['name']]
            arguments = params.get('arguments', {})
            if arguments is None:
                arguments = {}
            if not isinstance(arguments, dict):
                raise ValueError('arguments must be an object')
            # FastMCP's argument model ignores additional fields. The schema
            # likewise does not forbid them; preserve that existing contract.
            arguments = {k: v for k, v in arguments.items()
                         if k in descriptor['inputSchema']['properties']}
            inspect.signature(fn).bind(**arguments)
            for name, value in arguments.items():
                validate(value, descriptor['inputSchema']['properties'][name])
            if inspect.iscoroutinefunction(fn):
                value = await fn(**arguments)
            else:
                value = await asyncio.to_thread(fn, **arguments)
                # A synchronous Surface tool can forward to async request().
                if inspect.isawaitable(value):
                    value = await value
            if isinstance(value, CallToolResult):
                return asdict(value)
            if isinstance(value, (ImageContent, TextContent)):
                return {'content': [asdict(value)], 'isError': False}
            result = {'content': [{'type': 'text', 'text': value if isinstance(value, str)
                                   else json.dumps(value, ensure_ascii=False)}], 'isError': False}
            if 'outputSchema' in descriptor:
                result['structuredContent'] = {'result': value}
            return result
        except Exception as exc:
            return {'content': [{'type': 'text', 'text': str(exc)}], 'isError': True}

    async def dispatch(self, message):
        if not isinstance(message, dict) or message.get('jsonrpc') != '2.0' or not isinstance(message.get('method'), str):
            return {'jsonrpc': '2.0', 'id': message.get('id') if isinstance(message, dict) else None,
                    'error': {'code': -32600, 'message': 'Invalid Request'}}
        if 'id' not in message:
            return None
        method, params = message['method'], message.get('params', {})
        response = {'jsonrpc': '2.0', 'id': message['id']}
        if not isinstance(params, dict):
            response['error'] = {'code': -32602, 'message': 'Invalid params'}
        elif method == 'initialize':
            version = params.get('protocolVersion')
            supported = ('2024-11-05', '2025-03-26', '2025-06-18', '2025-11-25')
            response['result'] = {'protocolVersion': version if version in supported else supported[-1],
                                  'capabilities': {'tools': {}},
                                  'serverInfo': {'name': self.name, 'version': '1.0'}}
        elif method == 'ping':
            response['result'] = {}
        elif method == 'tools/list':
            response['result'] = {'tools': [desc for _, desc in self.tools.values()]}
        elif method == 'tools/call':
            response['result'] = await self.call(params)
        else:
            response['error'] = {'code': -32601, 'message': 'Method not found'}
        return response

    async def serve(self, *, readiness_socket=None):
        lines = asyncio.Queue()
        loop = asyncio.get_running_loop()
        listed = False
        disconnected = threading.Event()
        if readiness_socket:
            pipes = select.poll()
            for fd in (sys.stdin.fileno(), sys.stdout.fileno()):
                pipes.register(fd, select.POLLHUP | select.POLLERR)

        def readiness(_reader, writer):
            # Only attest to a successful tool listing on this very stdio
            # connection. No tools, credentials or business data on this socket.
            if listed and not disconnected.is_set() and not pipes.poll(0):
                writer.write(b'1')
            writer.close()

        listener = (await asyncio.start_unix_server(readiness, path=readiness_socket)
                    if readiness_socket else None)

        def read():
            # Dedicated reader: slow synchronous tool calls cannot starve stdin
            # in asyncio's worker pool. Regular-file stdin also works, with no
            # StreamReader line-length ceiling on large JSON request bodies.
            # Don't hold the interpreter's buffered stdin lock if a writer
            # error stops the loop before the harness closes its input.
            with open(sys.stdin.fileno(), 'rb', closefd=False) as pipe:
                while True:
                    line = pipe.readline()
                    if not line:
                        disconnected.set()
                    if loop.is_closed():
                        return
                    loop.call_soon_threadsafe(lines.put_nowait, line)
                    if not line:
                        return

        threading.Thread(target=read, daemon=True, name='mcp-stdin').start()

        async def handle(line):
            nonlocal listed
            request = None
            try:
                request = json.loads(line)
            except (ValueError, UnicodeError):
                response = {'jsonrpc': '2.0', 'id': None,
                            'error': {'code': -32700, 'message': 'Parse error'}}
            else:
                response = await self.dispatch(request)
            if response is not None:
                # One event loop owns stdout; no await inside the frame write.
                sys.stdout.write(json.dumps(response, ensure_ascii=False) + '\n')
                sys.stdout.flush()
                if (listener and isinstance(request, dict) and request.get('method') == 'tools/list'
                        and response.get('result', {}).get('tools')):
                    listed = True

        try:
            async with asyncio.TaskGroup() as calls:
                try:
                    while line := await lines.get():
                        calls.create_task(handle(line))
                finally:
                    # Revoke attachment before the group drains outstanding
                    # calls on EOF. A broken writer cancels them instead.
                    if listener:
                        listener.close()
                        await listener.wait_closed()
        except* BrokenPipeError:
            # Don't let CPython's final flush replace the exit status with 120.
            with open(os.devnull, 'wb') as sink:
                os.dup2(sink.fileno(), sys.stdout.fileno())
            raise SystemExit(1) from None

    def run(self, transport='stdio'):
        if transport != 'stdio':
            raise ValueError('Only stdio is supported')
        try:
            asyncio.run(self.serve())
        except (BrokenPipeError, KeyboardInterrupt):
            pass
