"""Task API adapter for the asset protocol; authentication belongs to assembly."""
from contextlib import ExitStack

from anyio import CancelScope
from fastapi import HTTPException, Request
from fastapi.responses import StreamingResponse
from starlette.concurrency import run_in_threadpool

from azimuthd.core.edge.ports.media_errors import FileError


def mount(app, assets, authorize):
    """`authorize(Request)` resolves the bound grant and source field."""

    @app.post('/v1/assets/{operation}')
    async def assets_api(operation: str, body: dict, request: Request):
        # The lease is on Core's SQLite event-loop thread; only the backend
        # exchange may use a worker thread.
        grant, field = authorize(request)
        try:
            if operation == 'search':
                items = await run_in_threadpool(assets.search, grant, field, body.get('query', ''))
                return {'items': items}
            if operation == 'inspect':
                return await run_in_threadpool(asset_response, assets, grant, field, body['handle'], preview_text=True)
            if operation == 'issue':
                ref = await run_in_threadpool(assets.issue, grant, field, **body)
                return {'handle': str(ref)}
            if operation == 'revoke':
                await run_in_threadpool(assets.revoke, grant, field, **body)
                return {'revoked': True}
        except (TypeError, KeyError):
            raise HTTPException(422, detail={'code': 'invalid_asset_request'}) from None
        except FileError as exc:
            raise HTTPException(exc.status, detail={'code': exc.code}) from None
        raise HTTPException(404, detail={'code': 'unknown_asset_operation'})


def asset_response(assets, grant, field, handle, *, preview_text=False):
    """Resolve before sending headers, then read directly from the provider stream."""
    stack = ExitStack()
    try:
        opened = stack.enter_context(assets.open_stream(grant, field, handle))
        info = opened.info
        if preview_text and info.media_type.startswith('text/'):
            limit = 16384
            # BinaryIO is permitted to return partial reads.
            text = bytearray()
            while len(text) < min(limit, info.size_bytes):
                chunk = opened.stream.read(min(limit, info.size_bytes) - len(text))
                if not chunk:
                    raise FileError('asset_stream_length_changed', 502)
                text.extend(chunk)
            stack.close()
            return {'text': text.decode('utf-8', 'replace'), 'truncated': info.size_bytes > limit}

        return _AssetResponse(opened.chunks(), media_type=info.media_type,
                              headers={'Content-Length': str(info.size_bytes)}, stack=stack)
    except FileError as exc:
        stack.close()
        raise HTTPException(exc.status, detail={'code': exc.code}) from None
    except BaseException:
        stack.close()
        raise


class _AssetResponse(StreamingResponse):
    def __init__(self, *args, stack, **kwargs):
        super().__init__(*args, **kwargs)
        self._stack = stack

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with CancelScope(shield=True):
                await run_in_threadpool(self._stack.close)
