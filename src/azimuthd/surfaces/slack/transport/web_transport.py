"""Render-free Slack Web API transport shared by inbound and outbound paths."""
import json

import httpx

from azimuthd.core.edge.ports.contracts import CortexError


class SlackHTTP:
    """Async Web API transport, injectable for isolated HTTP integration tests."""
    def __init__(self, token='', *, client=None, base_url='https://slack.com/api', proxy=None):
        self.owned = client is None
        self.client = client or httpx.AsyncClient(timeout=30, trust_env=False, proxy=proxy,
                                                  headers={'Authorization': 'Bearer ' + token} if token else None)
        self.base_url = base_url.rstrip('/')

    async def __call__(self, method, **payload):
        payload={k:v for k,v in payload.items() if v is not None}
        url=self.base_url+'/'+method
        # Match the official WebClient's wire contract. Read endpoints parse
        # query parameters; upload allocation/completion use form parameters.
        if method in {'conversations.replies','conversations.history','conversations.info','conversations.list','files.info'}:
            result=await self.client.get(url,params=payload)
        elif method in {'files.getUploadURLExternal','files.completeUploadExternal'}:
            form={k:json.dumps(v) if isinstance(v,(dict,list)) else str(v) for k,v in payload.items()}
            result=await self.client.post(url,data=form)
        else:
            result=await self.client.post(url,json=payload)
        result.raise_for_status()
        body = result.json()
        if not body.get('ok'):
            code = str(body.get('error', 'unknown'))
            detail='; '.join((body.get('response_metadata') or {}).get('messages') or [])
            raise CortexError('slack:' + code, detail, category='delivery',
                              retryable=code in {'ratelimited', 'internal_error', 'fatal_error', 'service_unavailable'},
                              uncertain=False, retry_after=float(result.headers.get('retry-after', 1)))
        return body

    async def close(self):
        if self.owned:
            await self.client.aclose()
