from __future__ import annotations
import asyncio,json,re,time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs,urlsplit
import httpx
from azimuthd.core.authority.grants.files.authority import FileError, PlatformRejected
from azimuthd.core.authority.grants.files.transport import display_name, failure_diagnostics
from azimuthd.core.edge.ports.transport import PREWRITE_ERRORS


def file_share_buckets(file):
    """Decode Slack files.info share metadata by channel, in wire precedence."""
    shares = file.get('shares')
    if not isinstance(shares, dict):
        return
    grouping_order = ('public', 'private')
    buckets = [(kind, channels) for kind, channels in shares.items()
               if kind in grouping_order and isinstance(channels, dict)]
    for _, channels in sorted(buckets, key=lambda pair: grouping_order.index(pair[0])):
        yield channels


class SlackWeb:
    """Small Web API transport using the host's already shared httpx runtime."""
    def __init__(self, token, *, proxy=None):
        self.client = httpx.Client(proxy=proxy, timeout=30, trust_env=False,
                                   headers={"Authorization": "Bearer " + token})

    def __getattr__(self, method):
        def call(**kwargs):
            args = {k: v for k, v in kwargs.items() if v is not None}
            url = "https://slack.com/api/" + method.replace("_", ".", 1)
            if method == 'files_completeUploadExternal':
                args['files'] = json.dumps(args['files'])
                result = self.client.post(url, data=args)
            else:
                result = self.client.get(url, params=args)
            result.raise_for_status()
            return result.json()
        return call

class SlackFiles:
    def __init__(self, web, *, proxy=None):
        self.web, self.proxy = web, proxy
        self._upload_client = None

    def upload_client(self):
        if self._upload_client is None:
            # TLS establishment must not inherit the large body-transfer timeout.
            # Retain healthy connections across pages instead of handshaking for
            # every file; do not change DNS, SNI or configured proxy routing.
            self._upload_client = httpx.AsyncClient(proxy=self.proxy,
                timeout=httpx.Timeout(120, connect=10), trust_env=False,
                limits=httpx.Limits(keepalive_expiry=30))
        return self._upload_client

    async def close(self):
        if self._upload_client is not None:
            await self._upload_client.aclose()
            self._upload_client = None

    async def call(self, method, **kwargs):
        response = await asyncio.to_thread(getattr(self.web, method), **kwargs)
        if not response.get("ok"):
            raise FileError("slack:" + str(response.get("error")), 502)
        return response

    async def target(self, raw, *, context=None):
        if isinstance(raw, str):
            match = re.fullmatch(r"https://[^/]+/archives/([A-Z0-9]+)/p(\d{10})(\d{6})(?:\?.*)?", raw)
            query = parse_qs(urlsplit(raw).query) if match else {}
            raw = ({"channel": match[1], "thread_ts": query.get('thread_ts', [match[2] + "." + match[3]])[0]}
                   if match else {"channel": raw})
        allowed = {"platform", "channel", "thread_ts", "permalink"}
        if not isinstance(raw, dict) or set(raw) - allowed:
            raise FileError("invalid_slack_target")
        if raw.get("permalink"):
            return await self.target(raw["permalink"])
        channel = str(raw.get("channel") or "").lstrip("#")
        if not re.fullmatch(r"[CGD][A-Z0-9]+", channel):
            cursor = None
            found = None
            while True:
                page = await self.call("conversations_list", types="public_channel,private_channel",
                                       exclude_archived=True, limit=200, cursor=cursor)
                found = next((c["id"] for c in page.get("channels", []) if c.get("name") == channel), found)
                cursor = page.get("response_metadata", {}).get("next_cursor")
                if not cursor:
                    break
            if found is None:
                raise FileError("slack_channel_not_found", 404)
            channel = found
        info = (await self.call("conversations_info", channel=channel))["channel"]
        if info.get("is_archived"):
            raise FileError("slack_channel_archived", 409)
        thread = raw.get("thread_ts") or None
        if thread:
            if not re.fullmatch(r"\d+\.\d{6}", str(thread)):
                raise FileError("invalid_thread_ts")
            messages = (await self.call("conversations_replies", channel=channel, ts=thread, limit=1)).get("messages", [])
            if not messages or messages[0].get("ts") != thread or messages[0].get('thread_ts', thread) != thread:
                raise FileError("slack_thread_not_found", 404)
        return {"platform": "slack", "channel": channel, "thread_ts": thread}

    async def inspect(self, receipt):
        confirmed, _ = await self.readback(receipt)
        return confirmed

    async def readback(self, receipt):
        """Return (confirmed share, positive evidence of no share)."""
        try:
            file = (await self.call("files_info", file=receipt["file_id"]))["file"]
        except Exception as exc:
            # Slack discards unfinished external uploads. A deleted ID is a
            # definite absence, not an inspection outage; allow the existing
            # sender to allocate a new ID for this unconfirmed part.
            if (getattr(exc, "code", None) == "slack:file_deleted"
                    and not (receipt.get("ok") or receipt.get("confirmed")
                             or receipt.get("status") == "confirmed")):
                return None, True
            exc.delivery_context = {"stage": "readback", "operation": "files.info"}
            raise
        if file.get("file_access") == "check_file_info":
            return None, False
        # The allocated file ID identifies this upload. Slack can strip image
        # metadata, so its stored size need not equal the uploaded byte count.
        target = receipt["target"]
        for channels in file_share_buckets(file):
            for share in channels.get(target["channel"]) or ():
                if (share.get("thread_ts") or None) == target.get("thread_ts"):
                    return {**receipt, "ok": True, "status": "confirmed", "share_ts": share.get("ts"),
                            "platform_size": file.get("size")}, False
        # An omitted share map or a share in another destination is not
        # evidence of absence. Treat limited file objects conservatively.
        shares = file.get("shares")
        unshared = (file.get("id") == receipt["file_id"]
                    and isinstance(shares, dict) and not any(shares.values())
                    and not any(file.get(field) for field in ("channels", "groups", "ims")))
        return None, unshared

    async def upload(self, source, receipt, comment, checkpoint):
        try:
            return await self._upload(source, receipt, comment, checkpoint)
        except Exception as exc:
            # The checkpoint carries only safe operation names and counters,
            # never the signed upload URL. Preserve any more specific context.
            exc.delivery_context = {**{k: receipt[k] for k in
                ("stage", "operation", "upload_attempt", "readback_attempt", "upload_network") if k in receipt},
                **getattr(exc, "delivery_context", {})}
            raise

    async def _upload(self, source, receipt, comment, checkpoint):
        # Mutate the caller-owned working receipt so outer failures retain the
        # exact stage even when allocation/bytes failed before a return value.
        for field in ("file_id", "upload_attempt", "readback_attempt", "upload_network"):
            receipt.pop(field, None)
        receipt.update(stage="allocation", operation="files.getUploadURLExternal")
        checkpoint(dict(receipt))
        from azimuthd.core.edge.ports.managed_transport import before_write
        before_write()
        allocation = await self.call("files_getUploadURLExternal", filename=receipt["name"], length=receipt["size"])
        receipt.update(file_id=allocation["file_id"], stage="bytes", operation="upload_bytes")
        for attempt in range(3):
            receipt["upload_attempt"] = attempt + 1
            started = time.monotonic()
            network = {"host": urlsplit(allocation["upload_url"]).hostname,
                       "route": "proxy" if self.proxy else "direct"}
            receipt["upload_network"] = network
            checkpoint(dict(receipt))

            def phase(name):
                network["phase"] = name
                network["elapsed_ms"] = round((time.monotonic() - started) * 1000)
                checkpoint(dict(receipt))

            async def trace(event, info):
                # Never persist arbitrary trace info: it includes the signed
                # request URL/headers. Write only selected phase transitions.
                if event == "connection.connect_tcp.started" or event.endswith(".start_tls.started"):
                    phase("tls" if "start_tls" in event else "tcp")
                elif event == "connection.connect_tcp.complete":
                    peer = info["return_value"].get_extra_info("server_addr")
                    if peer:
                        network["peer"] = list(peer)
                elif event.endswith(".send_request_body.started"):
                    phase("request_body")
                elif event.endswith(".receive_response_headers.started"):
                    phase("response_headers")

            try:
                async def chunks():
                    with source.open("rb") as handle:
                        while chunk := handle.read(64 * 1024):
                            yield chunk
                from azimuthd.core.edge.ports.managed_transport import before_write
                before_write()
                response = await self.upload_client().post(allocation["upload_url"], content=chunks(),
                    headers={"Content-Type": "application/octet-stream", "Content-Length": str(receipt["size"])},
                    extensions={"trace": trace})
                response.raise_for_status()
                stream = response.extensions.get("network_stream")
                peer = stream.get_extra_info("server_addr") if stream else None
                if peer:
                    network["peer"] = list(peer)
                phase("response")
                break
            except PREWRITE_ERRORS:
                checkpoint(dict(receipt))
                if attempt == 2:
                    raise
                await asyncio.sleep(.3 * (attempt + 1))
        receipt.update(stage="sharing", operation="files.completeUploadExternal")
        checkpoint(dict(receipt))
        target = receipt["target"]
        from azimuthd.core.edge.ports.managed_transport import before_write
        before_write()
        await self.call("files_completeUploadExternal", files=[{"id": receipt["file_id"], "title": receipt["name"]}],
                        channel_id=target["channel"], thread_ts=target.get("thread_ts"), initial_comment=comment or None)
        receipt["platform_accepted"] = True
        checkpoint(dict(receipt))
        for attempt in range(12):
            receipt.update(operation="files.info", readback_attempt=attempt + 1)
            confirmed = await self.inspect(receipt)
            if confirmed:
                return confirmed
            await asyncio.sleep(min(1 + attempt, 3))
        raise FileError("slack_share_not_confirmed", 502)
