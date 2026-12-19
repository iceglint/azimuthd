"""Deterministic native HTTP/SSE boundary for the common SPI conformance suite."""
import asyncio
import json
from types import SimpleNamespace

import httpx

from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.harnesses.opencode.opencode import permissions


class OpenCodeWire:
    def __init__(self, owner, mode):
        self.owner, self.mode = owner, mode
        self.native = 'native'
        self.submitted = asyncio.Event()
        self.active = self.closed = False
        self.rows = []
        self.sequence = 0
        self.permissions = []

    async def start(self, session):
        permissions(session.config)
        if self.mode != 'ok' and self.mode in ('recoverable', 'invalid'):
            raise CortexError('transport_error' if self.mode == 'recoverable' else 'validation_error',
                              category='harness', retryable=self.mode == 'recoverable')
        self.owner.proc = SimpleNamespace(returncode=None)
        self.owner.client = httpx.AsyncClient(base_url='http://fixture/api/', transport=httpx.MockTransport(self.handle))

    def push(self, kind, **data):
        self.sequence += 1
        self.owner.events.put_nowait({'id': str(self.sequence), 'type': kind, 'data': {'sessionID': self.native, **data}})

    def handle(self, request):
        path = request.url.path.removeprefix('/api/')
        data = {}
        if path == 'provider':
            data = [{'id':'mock'}]
        elif path == 'model':
            data = [{'providerID':'mock', 'id':'probe', 'enabled':True, 'variants':[]}]
        elif path == 'session':
            data = {'id': self.native}
        elif path.endswith('/prompt'):
            body = json.loads(request.content)
            self.submitted.set()
            self.active = True
            self.rows.insert(0, {'type':'user', 'id':body['id']})
            self.push('session.inbox.delivered', inboxID=body['id'])
            if self.mode == 'ok':
                self.push('session.text.delta', delta='checking')
                self.push('session.tool.success', id='tool')
                self.rows[:0] = [{'type':'idle','id':'idle','outcome':'succeeded'},
                                {'type':'assistant', 'id':'assistant','model':body['model'],
                                 'content':[{'type':'text','text':'done'}]}]
                self.active = False
        elif path.endswith('/interrupt'):
            self.rows.insert(0, {'type':'idle','id':'idle','outcome':'interrupted'})
            self.active = False
        elif path.endswith('/message'):
            data = self.rows
        elif path.endswith(('/inbox', '/permission')):
            data = []
        elif path == 'session/native':
            if request.method == 'PATCH':
                self.permissions = json.loads(request.content)['permissions']
            data = {'id': self.native, 'permissions': self.permissions}
        return httpx.Response(200, json={'data':data})

    async def close(self):
        self.closed = True
        self.active = False
        if self.owner.client:
            await self.owner.client.aclose()
            self.owner.client = None
        self.owner.proc = None
