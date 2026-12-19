"""Loopback grant endpoint shared by native launch and transport tests."""
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response

from azimuthd.core.edge.http.grant_view import register_grant_view
from azimuthd.core.exposure.surface_mount import listen


@asynccontextmanager
async def task_edge(store, upstream=None, *, strip_mount=None):
    """Validate requests on the real signed grant view before stand-in transport."""
    app = FastAPI()

    def lease(token):
        try:
            return store.lease(token)
        except PermissionError as exc:
            raise HTTPException(401, detail=str(exc)) from None

    register_grant_view(app, store, lease)
    if upstream:
        @app.api_route('/{path:path}', methods=['GET', 'POST'])
        async def capture(path: str, request: Request):
            lease(request.headers.get('X-Azimuth-Task'))
            if strip_mount and path.startswith(strip_mount + '/'):
                path = path.removeprefix(strip_mount + '/')
            async with httpx.AsyncClient(trust_env=False, timeout=60) as client:
                response = await client.request(
                    request.method, upstream + '/' + path + ('?' + request.url.query if request.url.query else ''),
                    content=await request.body(), headers={
                        k: v for k, v in request.headers.items()
                        if k in ('content-type', 'x-azimuth-task')
                    })
            return Response(response.content, status_code=response.status_code,
                            media_type=response.headers.get('content-type'))
    async with listen(app) as origin:
        yield origin
