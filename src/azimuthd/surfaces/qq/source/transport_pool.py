"""Share connections, not authorization, cookies, or intake bookkeeping."""
from dataclasses import dataclass

import httpx


@dataclass
class _Entry:
    transport: httpx.AsyncHTTPTransport
    users: int = 0


class _Lease(httpx.AsyncBaseTransport):
    def __init__(self, pool, key, entry):
        self.pool, self.key, self.entry = pool, key, entry

    async def handle_async_request(self, request):
        return await self.entry.transport.handle_async_request(request)

    async def aclose(self):
        entry, self.entry = self.entry, None
        if entry is not None:
            entry.users -= 1
            if not entry.users:
                del self.pool[self.key]
                await entry.transport.aclose()


class QQTransportPool:
    """One native host only; a route release cannot close another route's pool."""
    def __init__(self):
        self.entries = {}

    def client(self, kind, base_url, headers, **settings):
        key = kind, base_url.rstrip('/'), tuple(sorted((k.lower(), v) for k, v in headers.items()))
        entry = self.entries.get(key)
        if entry is None:
            entry = self.entries[key] = _Entry(httpx.AsyncHTTPTransport(trust_env=False))
        entry.users += 1
        return httpx.AsyncClient(transport=_Lease(self.entries, key, entry), trust_env=False, **settings)
