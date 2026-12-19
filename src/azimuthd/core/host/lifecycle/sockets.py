"""Private backend listening sockets, passed explicitly to ASGI servers."""
from contextlib import contextmanager
from pathlib import Path
import socket


class LocalUnixTransport:
    """Keep the existing local-adapter contract on a private 0600 UDS.

    Uvicorn reports client=None for Unix sockets. These sockets are reachable
    only locally (owner UID), behind the loopback-only router; no caller-supplied
    X-Forwarded header is trusted to create this identity.
    """
    def __init__(self, app):self.app=app

    async def __call__(self, scope, receive, send):
        if scope['type']=='http' and scope.get('client') is None:
            scope={**scope,'client':('127.0.0.1',0),'cortex_private_uds':True}
        await self.app(scope,receive,send)


async def suspend_router(config, group):
    if config.get('router_config'):
        import httpx
        from azimuthd.core.edge.http.admin_auth import headers
        import json
        router = json.loads(Path(config['router_config']).read_text())
        url = config.get('router_admin_url') or config.get('api_base_url', 'http://127.0.0.1:18184')
        async with httpx.AsyncClient(trust_env=False,timeout=10) as client:
            result=await client.post(url+'/_router/suspend', json={'group':group}, headers=headers(router))
            result.raise_for_status()
            if not result.json().get('ok'):raise RuntimeError('router suspend was not acknowledged')


@contextmanager
def private_listener(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        with socket.socket(socket.AF_UNIX) as probe:
            try: probe.connect(str(path))
            except ConnectionRefusedError: path.unlink()
            else: raise RuntimeError('backend socket already active: ' + str(path))
    listener = socket.socket(socket.AF_UNIX)
    try:
        listener.bind(str(path)); path.chmod(0o600)
        inode = path.stat().st_ino
        listener.listen(2048); listener.setblocking(False)
        yield listener
    finally:
        listener.close()
        try:
            if path.stat().st_ino == inode: path.unlink()
        except FileNotFoundError: pass


@contextmanager
def tcp_listener(host, port):
    with socket.create_server((host, port), family=socket.AF_INET6 if ':' in host else socket.AF_INET) as listener:
        listener.setblocking(False)
        yield listener
