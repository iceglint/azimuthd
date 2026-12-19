"""Optional BYO OneBot v11 gateway. No Core / hosted gateway startup changes."""
from __future__ import annotations

import argparse
import asyncio
import base64
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import hmac
import inspect
import ipaddress
import json
import logging
import os
from pathlib import Path
import re
import secrets
import sqlite3
import time
from urllib.parse import urlsplit

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response
import httpx
import uvicorn
import websockets

from azimuthd.surfaces.qq.gateway.endpoints import onebot_http_url, onebot_ws_url
from azimuthd.surfaces.qq.gateway.local_gateway_media import GatewayError, Media, http_url, image_type, limited, origin, voice_wav
from azimuthd.surfaces.qq.gateway.local_gateway_store import Inbox
from azimuthd.surfaces.qq.source.onebot_ws import OneBotWsIngress, parse_onebot_parts

log = logging.getLogger(__name__)
MEDIA_LIMIT = 16 * 1024 * 1024
MEDIA_TIMEOUT = 15
JSON_LIMIT = 1024 * 1024
MEDIA_PARTS = {"image", "image_url", "qq_record", "voice", "attachment"}
CQ_CODE = re.compile(r"\[CQ:([a-zA-Z0-9_]+)((?:,[^\]\r\n]*)?)\]")


def identifier(value, *, signed=False):
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise GatewayError(422, "invalid_id")
    text = str(value)
    if not re.fullmatch(r"-?[0-9]{1,19}" if signed else r"[0-9]{1,19}", text):
        raise GatewayError(422, "invalid_id")
    number = int(text)
    if number == 0 or not -(2**63) <= number < 2**63:
        raise GatewayError(422, "invalid_id")
    return str(number)


def normalize_chat(raw):
    if isinstance(raw, str) and raw.startswith("private:"):
        return "private:" + identifier(raw.removeprefix("private:"))
    return identifier(raw)


def message_id(raw, *, archive=False):
    if archive and isinstance(raw, str) and raw.startswith("qq-notice:"):
        return string(raw)
    return identifier(raw, signed=True)


def normalize_message(event):
    raw = event.get("message")
    if not isinstance(raw, str):
        return event

    def decode(value):
        return value.replace("&#91;", "[").replace("&#93;", "]").replace("&amp;", "&")

    segments, end = [], 0
    for match in CQ_CODE.finditer(raw):
        if match.start() > end:
            segments.append({"type": "text", "data": {"text": decode(raw[end:match.start()])}})
        data = {}
        for item in match[2].split(",")[1:]:
            key, sep, value = item.partition("=")
            if sep:
                data[key] = decode(value.replace("&#44;", ","))
        segments.append({"type": match[1], "data": data})
        end = match.end()
    if end < len(raw):
        segments.append({"type": "text", "data": {"text": decode(raw[end:])}})
    return {**event, "message": segments}


def string(raw):
    if not isinstance(raw, str) or not raw.strip() or len(raw) > 256:
        raise GatewayError(422, "invalid_string")
    return raw


def list_of_strings(raw):
    if not isinstance(raw, list) or any(not isinstance(v, str) for v in raw):
        raise GatewayError(422, "invalid_list")
    return sorted(set(raw))


def auth(token):
    return {"Authorization": "Bearer " + token} if token else {}


def loopback(host):
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def object_file(path):
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path.name} must contain a JSON object")
    return data


def route_groups(routes, root_reply_window=None, bindings=None):
    from azimuthd.core.policy.routes.route_view import expand_routes
    from copy import deepcopy
    routes = deepcopy(routes)
    section = routes.get("platforms", {}).get("qq", routes.get("qq", {}))
    expand_routes(routes, {'route_trust_bindings': bindings or {}}, 'qq', section, 'groups')
    from azimuthd.surfaces.qq.product.route_policy import DEFAULT_PUBLIC_REPLY_WINDOW, declared_access, declared_reply_window

    groups = routes.get("platforms", {}).get("qq", routes.get("qq", {})).get("groups", {})

    def reply_window(gid, route):
        from azimuthd.surfaces.qq.product.route_policy import materialize_legacy
        materialize_legacy(route,routes.get('schema_version') in (3,'3'))
        binding = ((route.get('configuration') or {}).get('bindings') or {}).get(str(gid), {})
        if route.get("archive_only") is True or declared_access(route, binding) != 'public':
            return 0
        window = declared_reply_window(route, binding, az_like=route.get('preset') == 'az_like')
        if window is None:
            window = binding.get('qq_public_reply_reuse_seconds')
        if window is None:
            window = DEFAULT_PUBLIC_REPLY_WINDOW if root_reply_window is None else root_reply_window
        return int(window)

    return {identifier(k): {
        "reply_window": reply_window(k, v),
        "archive_only": v.get("archive_only") is True,
        **({"archive_expected_self_id": identifier(v.get("archive_expected_self_id"))}
           if v.get("archive_only") is True else {}),
    } for k, v in groups.items() if v.get("enabled", True) or v.get("archive_only") is True}


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    onebot_http: str
    onebot_ws: str
    onebot_token: str = field(default="", repr=False)
    gateway_token: str = field(default="", repr=False)
    host: str = "127.0.0.1"
    port: int = 9088
    base_url: str = "http://127.0.0.1:9088"
    bot_user_id: str = ""
    groups: dict = field(default_factory=dict)
    private_users: frozenset = frozenset()
    media_roots: tuple = ()
    media_origins: frozenset = frozenset()
    media_limit: int = MEDIA_LIMIT
    media_timeout: float = MEDIA_TIMEOUT
    routes_file: Path | None = None
    root_reply_window: int | None = None
    trust_bindings: dict = field(default_factory=dict)

    @classmethod
    def load(cls, file):
        file = file.absolute()

        def path(value):
            return file.parent / Path(value).expanduser()

        root = object_file(file)
        qq = root.get("providers", {}).get("qq", {})
        settings = qq.get("local_gateway", {})
        data = path(root.get("data_dir") or root.get("state_dir") or ".")
        routes_file = path(root.get("routes_file") or root.get("routes_path") or data / "routes.json")
        root_reply_window = root.get("qq_public_reply_reuse_seconds")
        groups = route_groups(object_file(routes_file), root_reply_window, root.get('route_trust_bindings')) if routes_file.exists() else {}

        def token_at(value):
            if not value:
                return ""
            token = path(value).read_text(encoding="utf-8").strip()
            if not token or any(not 33 <= ord(c) <= 126 for c in token):
                raise ValueError("invalid token file contents")
            return token

        host = settings.get("host", "127.0.0.1")
        port = settings.get("port", 9088)
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError("Gateway port must be an integer from 1 to 65535")
        host = str(ipaddress.ip_address(host))
        gateway_token = token_at(settings.get("token_file"))
        if not loopback(host) and not gateway_token:
            raise ValueError("non-loopback Gateway binds require local_gateway.token_file")
        if not loopback(host) and not qq.get("base_url"):
            raise ValueError("set providers.qq.base_url to the client-facing URL for a non-loopback bind")
        display_host = f"[{host}]" if ":" in host else host
        base = http_url(qq.get("base_url") or f"http://{display_host}:{port}", base=True)
        if base.path != "/":
            raise ValueError("the client-facing Gateway base URL must not include a path")
        onebot_http = http_url(settings.get("onebot_http_url") or qq.get("napcat_base_url") or onebot_http_url(), base=True)
        ws = settings.get("onebot_ws_url") or qq.get("onebot_ws_url") or onebot_ws_url()
        parsed_ws = urlsplit(ws)
        if (parsed_ws.scheme not in {"ws", "wss"} or not parsed_ws.hostname
                or parsed_ws.username is not None or parsed_ws.query or parsed_ws.fragment
                or "\\" in ws or any(ord(c) <= 32 for c in ws)):
            raise ValueError("use a ws(s) URL without credentials, query or fragment")
        _ = parsed_ws.port
        roots = tuple(path(v).resolve(strict=True) for v in settings.get("media_roots", []))
        if any(not p.is_dir() or p == Path("/") for p in roots):
            raise ValueError("media_roots must be dedicated directories, not the filesystem root")
        origins = set()
        for value in settings.get("media_origins", []):
            url = http_url(value, base=True)
            if url.path != "/":
                raise ValueError("media_origins accepts scheme://host[:port], not a path")
            origins.add(origin(url))
        return cls(
            data_dir=path(settings.get("data_dir") or data / "qq-gateway"),
            onebot_http=str(onebot_http).rstrip("/"), onebot_ws=ws,
            onebot_token=token_at(settings.get("onebot_token_file") or qq.get("onebot_token_file")),
            gateway_token=gateway_token, host=host, port=port, base_url=str(base).rstrip("/"),
            groups=groups, bot_user_id=str(qq.get("bot_user_id") or qq.get("bot_qq_id") or ""),
            routes_file=routes_file, root_reply_window=root_reply_window, trust_bindings=root.get('route_trust_bindings', {}),
            private_users=frozenset(identifier(v) for v in settings.get("private_users", [])),
            media_roots=roots, media_origins=frozenset(origins),
        )


class OneBot:
    ACTIONS = {"get_group_list", "send_group_msg", "get_msg", "get_record",
               "get_image", "get_group_member_info", "get_forward_msg",
               "get_login_info", "get_group_msg_history", "send_group_forward_msg",
               "set_msg_emoji_like"}

    def __init__(self, client, settings):
        self.client, self.settings = client, settings

    async def call(self, action, params=None, *, limit=JSON_LIMIT):
        if action not in self.ACTIONS:
            raise ValueError("not a supported OneBot action")
        try:
            async with asyncio.timeout(self.settings.media_timeout):
                async with self.client.stream(
                    "POST", f"{self.settings.onebot_http}/{action}", json=params or {},
                    headers={**auth(self.settings.onebot_token), "Accept-Encoding": "identity"},
                ) as response:
                    if response.status_code in {401, 403}:
                        raise GatewayError(502, "onebot_auth_failed")
                    if response.status_code == 404 and action in {"get_msg", "get_forward_msg"}:
                        raise GatewayError(404, "forward_source_not_found")
                    if response.status_code == 404 and action == "set_msg_emoji_like":
                        raise GatewayError(501, "onebot_action_unavailable")
                    if response.status_code == 404 and action in {"get_group_msg_history", "send_group_forward_msg"}:
                        raise GatewayError(502, "onebot_action_unavailable")
                    if response.status_code != 200:
                        raise GatewayError(502, "onebot_http_failed")
                    payload = json.loads(await limited(response, limit))
        except (httpx.TimeoutException, TimeoutError) as exc:
            raise GatewayError(504, "onebot_timeout") from exc
        except (httpx.HTTPError, ValueError) as exc:
            raise GatewayError(502, "onebot_response_invalid") from exc
        if not isinstance(payload, dict):
            raise GatewayError(502, "onebot_response_invalid")
        if action == "set_msg_emoji_like":
            # The provider distinguishes idempotent and missing-target replies
            # by the original OneBot envelope, not a translated error string.
            return payload
        if payload.get("status") == "failed" and type(payload.get("retcode")) is int and payload["retcode"]:
            raise GatewayError(502, "onebot_rejected")
        if payload.get("status") != "ok" or payload.get("retcode") != 0:
            raise GatewayError(502, "onebot_response_invalid")
        return payload.get("data")


class Source(OneBotWsIngress):
    """Reuse the listener's parsing, ordered retries and WS reconnect lifecycle."""
    keep_image_file = True

    def __init__(self, settings, client, onebot, inbox):
        self.settings, self.onebot, self.inbox = settings, onebot, inbox
        super().__init__(
            ws_url=settings.onebot_ws, qqbot_url=settings.base_url, napcat_url=settings.onebot_http,
            access_token=settings.onebot_token, onebot_implementation="onebot",
            bot_user_ids={settings.bot_user_id} if settings.bot_user_id else None,
            http_client=client, connect_fn=self._connect,
        )
        self._groups = settings.groups
        self._routes_version = None
        self._set_archive_groups()

    def _set_archive_groups(self):
        self.archive_groups = {int(key): value for key, value in self._groups.items() if value.get("archive_only")}

    def groups(self):
        path = self.settings.routes_file
        if path is None:
            return self._groups
        try:
            stat = path.stat()
            version = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
            if version != self._routes_version:
                self._routes_version = version
                self._groups = route_groups(object_file(path), self.settings.root_reply_window, self.settings.trust_bindings)
                self._set_archive_groups()
        except FileNotFoundError:
            self._routes_version = None
        except (OSError, TypeError, ValueError, GatewayError):
            log.warning("Invalid QQ route update; keeping the last valid collection table")
        return self._groups

    @staticmethod
    def _connect(*args, **kwargs):
        if "proxy" in inspect.signature(websockets.connect).parameters:
            kwargs["proxy"] = None
        return websockets.connect(*args, **kwargs)

    async def _napcat_post(self, action, payload):
        return await self.onebot.call(action, payload)

    async def _enrich_native_text_parts(self, parts, message_id):
        # Standard OneBot provides binary get_record, not bridge-specific ASR.
        return parts

    async def _get_group_member_role(self, *, role_hint, group_id, sender_id):
        if role_hint or group_id is None or sender_id is None:
            return role_hint
        try:
            data = await self.onebot.call("get_group_member_info", {"group_id": group_id, "user_id": sender_id})
            return data.get("role", "") if isinstance(data, dict) else ""
        except GatewayError:
            return ""

    async def handle_event(self, event):
        if not isinstance(event, dict) or (
            self.settings.bot_user_id and event.get("self_id") is not None
            and str(event["self_id"]) != self.settings.bot_user_id
        ):
            return
        groups = self.groups()
        if event.get("post_type") in {"message", "message_sent"}:
            try:
                if event.get("message_type") == "group" and identifier(event.get("group_id")) not in groups:
                    return
                message_id(event.get("message_id"))
            except GatewayError:
                return
        event = normalize_message(event)
        if (event.get("post_type") == "message_sent" and event.get("message_type") == "group"
                and int(event["group_id"]) not in self.archive_groups):
            bot = self.settings.bot_user_id or str(event.get("self_id") or "")
            sender = str(event.get("user_id") or (event.get("sender") or {}).get("user_id") or bot)
            if bot and sender == bot:
                await asyncio.to_thread(self.inbox.record, outgoing_row(
                    str(event["group_id"]), message_id(event["message_id"]), bot,
                    event.get("message"), event.get("time") or time.time()), archive=True)
            return
        await super().handle_event(event)


def outgoing_row(chat, mid, sender, wire, timestamp):
    # Keep the visible projection, not uploaded base64 data. Media lookup
    # can obtain the native locator by message ID when it is requested.
    wire = [seg for seg in wire if isinstance(seg, dict)] if isinstance(wire, list) else []
    scrubbed = [{"type": seg["type"], "data": {"file": "native-placeholder"}}
                if seg.get("type") == "image" else
                {"type": "record", "data": {}} if seg.get("type") == "record" else seg
                for seg in wire]
    parts, at_list, fallback = parse_onebot_parts({"message": scrubbed}, keep_image_file=True)
    for part in parts:
        if part.get("file_id") == "native-placeholder":
            part.pop("file_id")

    meta = {"parts": parts, "at_list": at_list, "source": "onebot_outbound"}
    if reply := next((p["id"] for p in parts if p["type"] == "reply"), None):
        meta["reply_to"] = reply
    visible = "".join(str((seg.get("data") or {}).get("text") or "") for seg in wire if seg.get("type") == "text")
    return row_for({"chat_id": chat, "message_id": mid, "sender_id": sender,
                    "timestamp": timestamp, "content": visible or fallback, "metadata": meta}, archive=True)



def public_row(row):
    if row is None:
        return None
    # URLs/file locators from the bridge are private inputs to the media proxy.
    # A client must not fall back to downloading these values directly.
    metadata = dict(row["metadata"])
    if "parts" in metadata:
        metadata["parts"] = [
            {k: v for k, v in part.items()
             if k not in {"url", "image_url", "file_id", "record_locator", "local_audio",
                          "local_path", "path", "file", "qq_image"}}
            if part.get("type") in MEDIA_PARTS else part for part in metadata["parts"]
        ]
    content = row["content"]
    if isinstance(content, list):
        content = [{k: v for k, v in part.items() if k in {"type", "text"}}
                   for part in content if isinstance(part, dict)]
        for part in content:
            if part.get("type") in MEDIA_PARTS:
                part.update(type="text", text="[图片]" if part.get("type") in {"image", "image_url"} else "[附件]")
    return {**row, "metadata": metadata, "content": content}


async def body(request, limit=JSON_LIMIT):
    data = bytearray()
    try:
        async with asyncio.timeout(15):
            async for chunk in request.stream():
                if len(data) + len(chunk) > limit:
                    raise GatewayError(413, "request_too_large")
                data.extend(chunk)
    except TimeoutError as exc:
        raise GatewayError(408, "request_timeout") from exc
    try:
        result = json.loads(data)
    except (ValueError, UnicodeError) as exc:
        raise GatewayError(400, "invalid_json") from exc
    if not isinstance(result, dict):
        raise GatewayError(422, "invalid_request")
    return result


def row_for(input_row, *, archive=False):
    meta = input_row.get("metadata", {})
    if (not isinstance(meta, dict) or not isinstance(meta.get("parts", []), list)
            or any(not isinstance(p, dict) for p in meta.get("parts", []))
            or not isinstance(meta.get("at_list", []), list)):
        raise GatewayError(422, "invalid_metadata")
    when = input_row.get("timestamp", time.time())
    if type(when) not in {int, float} or not 0 < when < float("inf"):
        raise GatewayError(422, "invalid_timestamp")
    content = input_row.get("content", "")
    if not isinstance(content, (str, list)):
        raise GatewayError(422, "invalid_content")
    chat = normalize_chat(input_row.get("chat_id"))
    return {
        "chat_id": chat, "message_id": message_id(input_row.get("message_id"), archive=archive),
        "sender_id": str(input_row.get("sender_id") or ""), "sender_name": str(input_row.get("sender_name") or ""),
        "timestamp": when, "content": content, "metadata": meta,
        "message_type": input_row.get("message_type") or ("private" if chat.startswith("private:") else "group"),
    }


def media_part(row, index, kind):
    parts = [p for p in row["metadata"].get("parts", []) if p.get("type") in MEDIA_PARTS]
    if not 1 <= index <= len(parts):
        raise GatewayError(404, "media_not_found")
    part = parts[index - 1]
    kinds = {"record": {"qq_record", "voice"}, "image": {"image", "image_url"}}
    if part.get("type") not in kinds[kind]:
        raise GatewayError(404, "media_not_found")
    return part


async def materialize(onebot, media, row, index, kind):
    part = media_part(row, index, kind)
    name = part.get("record_locator" if kind == "record" else "file_id")
    if not name and not part.get("url"):
        raw = await onebot.call("get_msg", {"message_id": int(row["message_id"])})
        if (not isinstance(raw, dict) or str(raw.get("message_id")) != row["message_id"]
                or str(raw.get("group_id", row["chat_id"])) != row["chat_id"]
                or raw.get("message_type") != "group"):
            raise GatewayError(404, "message_not_found")
        parsed, _, _ = parse_onebot_parts(normalize_message(raw), keep_image_file=True)
        part = media_part({"metadata": {"parts": parsed}}, index, kind)
        name = part.get("record_locator" if kind == "record" else "file_id")
    # Only standard opaque basenames go to an action. Never pass paths/URLs
    # through to a bridge action that might apply its own unsafe resolution.
    if isinstance(name, str) and re.fullmatch(r"[\w.{}() -]{1,255}", name) and name not in {".", ".."}:
        try:
            data = await onebot.call(
                "get_record" if kind == "record" else "get_image",
                {"file": name, **({"out_format": "wav"} if kind == "record" else {})},
            )
        except GatewayError as exc:
            if exc.code != "onebot_rejected" or not part.get("url"):
                raise
        else:
            source = (data.get("url") or data.get("file")) if isinstance(data, dict) else None
            if isinstance(source, str) and source:
                try:
                    return await media.read(source)
                except GatewayError as exc:
                    if exc.code not in {"media_path_not_allowed", "media_path_not_found"} or not part.get("url"):
                        raise
    source = part.get("url") or name
    if not isinstance(source, str) or not source:
        raise GatewayError(404, "media_not_found")
    return await media.read(source)


async def segments(raw, media):
    if isinstance(raw, str):
        raw = [{"type": "text", "text": raw}]
    if not isinstance(raw, list) or not raw:
        raise GatewayError(422, "invalid_message")
    result, total_bytes = [], 0
    for part in raw:
        if not isinstance(part, dict):
            raise GatewayError(422, "invalid_segment")
        kind = part.get("type")
        data = part.get("data") if isinstance(part.get("data"), dict) else part
        if kind == "text" and isinstance(data.get("text"), str):
            payload = {"text": data["text"]}
        elif kind == "at":
            payload = {"qq": identifier(data.get("qq") or data.get("user_id"))}
        elif kind == "reply":
            payload = {"id": identifier(data.get("id") or data.get("message_id"), signed=True)}
        elif kind in {"face", "qq_face"}:
            kind = "face"
            face = str(data.get("id", ""))
            if not re.fullmatch(r"[0-9]{1,9}", face):
                raise GatewayError(422, "invalid_face_id")
            payload = {"id": face}
        elif kind in {"image", "image_url", "image_base64", "record", "voice", "record_base64"}:
            if kind.endswith("_base64"):
                value = "base64://" + string_base64(part.get("data"))
            else:
                value = data.get("file") or data.get("url")
                if not value and isinstance(data.get("image_url"), dict):
                    value = data["image_url"].get("url")
            if not isinstance(value, str) or not value:
                raise GatewayError(422, "invalid_media")
            if value.startswith("base64://"):
                try:
                    binary = base64.b64decode(value.removeprefix("base64://"), validate=True)
                except ValueError as exc:
                    raise GatewayError(422, "invalid_base64") from exc
            else:
                binary = await media.read(value)
            total_bytes += len(binary)
            if total_bytes > media.limit:
                raise GatewayError(413, "media_too_large")
            kind = "image" if kind.startswith("image") else "record"
            payload = {"file": "base64://" + base64.b64encode(binary).decode("ascii")}
        else:
            raise GatewayError(422, "unsupported_segment")
        result.append({"type": kind, "data": payload})
    return result


def string_base64(value):
    if not isinstance(value, str) or not value:
        raise GatewayError(422, "invalid_base64")
    return value


def create_app(settings: Settings, *, update_config_path=None):
    @asynccontextmanager
    async def lifespan(app):
        app.state.inbox = await asyncio.to_thread(Inbox, settings.data_dir)
        app.state.updated = asyncio.Event()
        app.state.group_lock = asyncio.Lock()
        app.state.group_refresh = float("-inf")
        async with (
            httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=settings.media_timeout) as upstream,
            httpx.AsyncClient(trust_env=False, follow_redirects=False,
                              limits=httpx.Limits(max_keepalive_connections=0)) as downloads,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url=settings.base_url,
                headers=auth(settings.gateway_token),
            ) as internal,
        ):
            app.state.onebot = OneBot(upstream, settings)
            app.state.media = Media(downloads, settings.media_roots, settings.media_origins,
                                    settings.media_limit, settings.media_timeout)
            app.state.source = Source(settings, internal, app.state.onebot, app.state.inbox)
            stop = asyncio.Event()
            source_task = asyncio.create_task(app.state.source.run(stop), name="local-onebot-source")
            update_task = None
            if update_config_path is not None:
                from azimuthd.core.host.lifecycle.update.scheduler import AutoUpdateScheduler
                update_task = asyncio.create_task(AutoUpdateScheduler(update_config_path, gateway=True).run(stop))
            try:
                yield
            finally:
                stop.set()
                await asyncio.gather(source_task, *([update_task] if update_task else []))

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    # Image resolver callers accept a URL only. Use a short-lived, per-media
    # capability so they never have to put the Gateway/OneBot token in that URL.
    capability_key = secrets.token_bytes(32)

    def signature(chat, mid, index, expires):
        return hmac.digest(capability_key, f"{chat}:{mid}:{index}:{expires}".encode(), "sha256").hex()

    client_host = http_url(settings.base_url).host
    accepted_hosts = {client_host, settings.host}
    if loopback(settings.host):
        accepted_hosts.update({"localhost", "127.0.0.1", "::1"})

    @app.middleware("http")
    async def protect(request, call_next):
        try:
            hostname = urlsplit("//" + request.headers.get("host", "")).hostname
        except ValueError:
            hostname = None
        if hostname not in accepted_hosts:
            return JSONResponse({"detail": "invalid_host"}, status_code=400)
        if request.method == "POST" and request.headers.get("content-type", "").split(";", 1)[0] != "application/json":
            return JSONResponse({"detail": "json_required"}, status_code=415)
        if request.url.path != "/health" and not (
            request.method == "GET" and request.url.path == "/api/controller-bridge/image"
        ):
            received = request.headers.get("authorization", "").encode("latin-1")
            if settings.gateway_token and not secrets.compare_digest(received, auth(settings.gateway_token)["Authorization"].encode()):
                return JSONResponse({"detail": "gateway_unauthorized"}, status_code=401,
                                    headers={"WWW-Authenticate": "Bearer"})
        return await call_next(request)

    @app.exception_handler(GatewayError)
    async def gateway_error(_request, exc):
        return JSONResponse({"detail": exc.code}, status_code=exc.status)

    @app.exception_handler(KeyError)
    async def unknown_consumer(_request, _exc):
        return JSONResponse({"detail": "consumer_not_found"}, status_code=404)

    @app.get("/health")
    async def health():
        source = app.state.source
        return {"status": "ok", "pid": os.getpid(), "onebot_ws_connected": source.connected,
                "recording_degraded": bool(source._recording_failures)}

    @app.get("/api/groups")
    async def groups():
        async with app.state.group_lock:
            if time.monotonic() - app.state.group_refresh >= 30:
                try:
                    rows = await app.state.onebot.call("get_group_list")
                    if not isinstance(rows, list):
                        raise GatewayError(502, "onebot_group_list_invalid")
                    discovery = {
                        identifier(r.get("group_id")): {"group_name": str(r.get("group_name", "")),
                                                       "member_count": r.get("member_count")}
                        for r in rows if isinstance(r, dict)
                    }
                    await asyncio.to_thread(app.state.inbox.groups, discovery)
                except GatewayError:
                    # Do not replace good cached membership with an outage.
                    pass
                app.state.group_refresh = time.monotonic()
        saved = await asyncio.to_thread(app.state.inbox.groups)
        configured = app.state.source.groups()
        return {"status": "ok", "groups": {
            gid: {**saved.get(gid, {}), "controller_owned": gid in configured,
                  "archive_only": configured.get(gid, {}).get("archive_only", False)}
            for gid in sorted(saved.keys() | configured.keys())
        }}

    @app.get("/api/inbound/channels")
    async def channels():
        return {"channels": [*sorted(app.state.source.groups()), *[f"private:{user}" for user in sorted(settings.private_users)]]}

    async def record(request, archive):
        row = row_for(await body(request), archive=archive)
        status = await asyncio.to_thread(app.state.inbox.record, row, archive=archive)
        if status == "recorded" and not archive:
            app.state.updated.set()
            app.state.updated = asyncio.Event()
        return {"status": status, "archive_only": archive}

    @app.post("/api/inbound/record")
    async def record_live(request: Request):
        return await record(request, False)

    @app.post("/api/inbound/archive")
    async def record_archive(request: Request):
        return await record(request, True)

    @app.post("/api/reliable/subscribe")
    async def subscribe(request: Request):
        payload = await body(request)
        identity = string(payload.get("consumer_id"))
        modes = list_of_strings(payload.get("modes") or ["all"])
        if not set(modes) <= {"all", "at", "admin_at"}:
            raise GatewayError(422, "invalid_subscription_modes")
        actors = list_of_strings(payload.get("actors", []))
        if not actors and settings.bot_user_id:
            actors = [settings.bot_user_id]
        filters = json.dumps([sorted(set(values)) for values in (modes, actors, list_of_strings(payload.get("admin_ids", [])))])
        if not await asyncio.to_thread(app.state.inbox.subscribe, identity, normalize_chat(payload.get("chat_id")),
                                       string(payload.get("channel")), filters):
            raise GatewayError(409, "consumer_binding_conflict")
        return {"status": "ok", "consumer_id": identity}

    @app.post("/api/reliable/poll")
    async def poll(request: Request):
        payload = await body(request)
        identity = string(payload.get("consumer_id"))
        timeout = payload.get("timeout", 0)
        if type(timeout) not in {int, float} or not 0 <= timeout <= 60:
            raise GatewayError(422, "invalid_poll_timeout")
        deadline = time.monotonic() + timeout
        while True:
            updated = app.state.updated
            source = getattr(app.state, "source", None)
            routes = source.groups() if source is not None else settings.groups
            bot = settings.bot_user_id or getattr(source, "self_id", None)
            current = await asyncio.to_thread(app.state.inbox.poll, identity, groups=routes, bot=bot,
                                              probe_self_quote=payload.get("probe_self_quote") is True)
            if current:
                position, row = current
                probe = row.pop("_self_quote_probe", False)
                return {"status": "event", "consumer_id": identity, "position": position,
                        "message": public_row(row),
                        **({"self_quote_probe": True} if probe else {})}
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                await asyncio.wait_for(updated.wait(), remaining)
            except TimeoutError:
                break
        return {"status": "timeout", "consumer_id": identity}

    @app.post("/api/reliable/ack")
    async def ack(request: Request):
        payload = await body(request)
        identity = string(payload.get("consumer_id"))
        position = payload.get("position")
        if type(position) is not int or not 0 < position < 2**63:
            raise GatewayError(422, "invalid_position")
        mid = identifier(payload.get("message_id"), signed=True)
        if not await asyncio.to_thread(app.state.inbox.ack, identity, position, mid):
            raise GatewayError(409, "ack_does_not_match_pending")
        return {"status": "acknowledged", "consumer_id": identity, "acknowledged_position": position}

    @app.post("/api/reliable/checkpoint")
    async def checkpoint(request: Request):
        payload = await body(request)
        positions = await asyncio.to_thread(app.state.inbox.checkpoints, list_of_strings(payload.get("consumer_ids")))
        expected = payload.get("expected_positions")
        if expected is not None and expected != positions:
            raise GatewayError(409, "checkpoint_mismatch")
        return {"status": "ok", "positions": positions}

    async def find(chat, mid):
        return await asyncio.to_thread(app.state.inbox.message, normalize_chat(chat), message_id(mid, archive=True))

    async def recover_group_send(chat, mid):
        # Called only for the native ID checkpointed from an accepted send.
        # This action never writes to OneBot. Validate identity before writing
        # anything into the local archive, even if a bridge answers loosely.
        source = app.state.source
        bot = settings.bot_user_id or source.self_id
        if not bot or chat not in source.groups():
            return None
        try:
            native = await app.state.onebot.call("get_msg", {"message_id": int(mid)})
        except GatewayError as exc:
            if exc.code in {"forward_source_not_found", "onebot_rejected"}:
                return None
            raise
        if not isinstance(native, dict) or native.get("message_type") != "group":
            return None
        sender = native.get("sender")
        actor = str(native.get("user_id") or (sender.get("user_id") if isinstance(sender, dict) else "") or "")
        if (str(native.get("message_id")) != mid or str(native.get("group_id")) != chat
                or actor != bot):
            return None
        native = normalize_message(native)
        row = outgoing_row(chat, mid, bot, native.get("message"), native.get("time") or time.time())
        try:
            await asyncio.to_thread(app.state.inbox.record, row, archive=True)
        except sqlite3.Error as exc:
            raise GatewayError(503, "gateway_history_write_failed") from exc
        return await find(chat, mid)

    @app.get("/api/messages/get")
    async def get_message(chat_id: str, message_id: str, recover_outbound: bool = False):
        row = await find(chat_id, message_id)
        if row is None and recover_outbound:
            row = await recover_group_send(identifier(chat_id), identifier(message_id, signed=True))
        return {"status": "ok", "message": public_row(row)} if row else {"status": "not_found"}

    @app.get("/api/messages/query")
    async def query(chat_id: str, offset: int = Query(0, ge=0, lt=2**63), limit: int = Query(50, ge=1, le=500),
                    since: float | None = None, until: float | None = None):
        rows = await asyncio.to_thread(app.state.inbox.history, normalize_chat(chat_id), limit + 1, offset, since, until)
        return {"status": "ok", "messages": [public_row(row) for row in rows[:limit]],
                "has_more": len(rows) > limit, "count": min(len(rows), limit)}

    @app.get("/api/controller-bridge/context")
    async def context(group_id: str, current_message_id: str, before: int = Query(10, ge=0, le=100)):
        gid, mid = identifier(group_id), identifier(current_message_id, signed=True)
        current = await find(gid, mid)
        if current:
            recent = await asyncio.to_thread(app.state.inbox.history, gid, before, before_mid=mid)
            reply_to = current["metadata"].get("reply_to")
            try:
                reply = await find(gid, reply_to) if reply_to else None
            except GatewayError:
                reply = None
        else:
            recent, reply, reply_to = [], None, None
        return {"schema": "qq-controller-context.v1", "group_id": int(gid), "current_message_id": int(mid),
                "context_status": ("complete" if not reply_to or reply else "partial") if current else "unavailable",
                "recent": [public_row(row) for row in reversed(recent)], "current": public_row(current),
                "reply": {"message": public_row(reply)} if reply else None}

    async def send(gid, raw):
        group = int(identifier(gid))
        wire = await segments(raw, app.state.media)
        try:
            data = await app.state.onebot.call("send_group_msg", {"group_id": group, "message": wire})
            try:
                mid = identifier(data.get("message_id") if isinstance(data, dict) else None, signed=True)
            except GatewayError as exc:
                raise GatewayError(502, "onebot_receipt_missing") from exc
        except GatewayError as exc:
            outcome = "failed" if exc.code in {"onebot_rejected", "onebot_auth_failed"} else "unknown"
            return JSONResponse({"status": outcome, "outcome": outcome, "delivery_outcome": outcome,
                                 "error_kind": exc.code}, status_code=exc.status)
        history_recorded = True
        try:
            bot = settings.bot_user_id or app.state.source.self_id or ""
            await asyncio.to_thread(app.state.inbox.record,
                                    outgoing_row(str(group), mid, bot, wire, time.time()), archive=True)
        except sqlite3.Error:
            log.exception("OneBot accepted group send but local history write failed")
            history_recorded = False
        return {"status": "ok", "outcome": "confirmed", "target": {"type": "group", "id": group},
                "message_id": int(mid), "history_recorded": history_recorded}

    @app.post("/api/outbound/send")
    async def outbound(request: Request):
        payload = await body(request, 2 * settings.media_limit + JSON_LIMIT)
        target = payload.get("target")
        if not isinstance(target, dict) or target.get("type") != "group":
            raise GatewayError(422, "expected_group_target")
        return await send(target.get("id"), payload.get("message"))

    @app.post("/api/delivery/reaction")
    async def reaction(request: Request):
        payload = await body(request)
        mid = message_id(payload.get("source_message_id"))
        emoji = int(identifier(payload.get("emoji_id")))
        setting = payload.get("set_reaction", True)
        if type(setting) is not bool:
            raise GatewayError(422, "invalid_set_reaction")

        chats = await asyncio.to_thread(app.state.inbox.message_chats, mid)
        if not chats:
            try:
                data = await app.state.onebot.call("get_msg", {"message_id": int(mid)})
            except GatewayError as exc:
                if exc.code == "forward_source_not_found":
                    raise GatewayError(422, "reaction_target_missing") from exc
                # Rejected/failed lookup does not prove this anchor is gone.
                # Keep the upstream failure retryable without writing anything.
                raise
            if not isinstance(data, dict):
                raise GatewayError(422, "reaction_target_unknown")
            if data.get("message_id") is not None and message_id(data["message_id"]) != mid:
                raise GatewayError(422, "reaction_target_unknown")
            if data.get("message_type") == "group":
                chats = [identifier(data.get("group_id"))]
            elif data.get("message_type") == "private":
                sender = data.get("sender")
                sender_id = identifier(sender.get("user_id") if isinstance(sender, dict) else None)
                if settings.bot_user_id and sender_id == settings.bot_user_id:
                    sender_id = identifier(data.get("target_id"))
                chats = ["private:" + sender_id]
        if len(chats) != 1:
            raise GatewayError(422, "reaction_target_unknown")
        chat = chats[0]
        if chat.startswith("private:"):
            route = {} if chat.removeprefix("private:") in settings.private_users else None
        else:
            route = app.state.source.groups().get(chat)
        if route is None:
            raise GatewayError(403, "reaction_target_not_configured")

        action = {"type": "set_reaction", "status": "error", "message_id": mid, "emoji_id": emoji}
        if route.get("archive_only"):
            return JSONResponse({"status": "error", "gateway_action": {
                "type": "set_reaction", "status": "skipped", "reason": "archive_only"}}, status_code=403)
        try:
            native = await app.state.onebot.call("set_msg_emoji_like", {
                "message_id": int(mid), "emoji_id": str(emoji), "set": setting})
        except GatewayError as exc:
            return JSONResponse({"status": "error", "gateway_action": {
                **action, "reason": exc.code}}, status_code=exc.status)
        data = native.get("data")
        ok = (native.get("status") == "ok" and native.get("retcode") == 0
              and (data is None or isinstance(data, dict) and data.get("result") in (None, 0)))
        if not ok:
            return JSONResponse({"status": "error", "gateway_action": {
                **action, "response": native}}, status_code=502)
        return {"status": "ok", "gateway_action": {**action, "status": "ok"}}

    @app.post("/api/send_group")
    async def send_group(request: Request):
        payload = await body(request, 2 * settings.media_limit + JSON_LIMIT)
        return await send(payload.get("group_id"), payload.get("message"))

    @app.post("/api/groups/{group_id}/forward/{action}")
    async def forward_call(group_id: str, action: str, request: Request):
        gid = identifier(group_id)
        route = app.state.source.groups().get(gid)
        if route is None or route.get("archive_only"):
            raise GatewayError(404, "group_not_configured")
        payload = await body(request, 2 * settings.media_limit + JSON_LIMIT)
        from azimuthd.surfaces.qq.gateway.local_gateway_forward import call_forward
        try:
            data = await call_forward(app.state.onebot, action, payload, gid, settings.media_limit)
        except GatewayError as exc:
            if (action in {"get_msg", "get_forward_msg"}
                    and exc.code in {"forward_source_not_found", "onebot_rejected", "onebot_auth_failed"}):
                raise GatewayError(404, "forward_source_not_found") from None
            # Definite bridge rejection is distinguishable from ambiguous
            # transport failure so existing recovery never blindly resends.
            if exc.code in {"onebot_rejected", "onebot_auth_failed", "onebot_action_unavailable"}:
                return {"status": "failed", "retcode": -1, "message": exc.code}
            raise
        return {"status": "ok", "retcode": 0, "data": data}

    async def lookup_media(gid, mid, index, kind):
        if type(index) is not int or index < 1:
            raise GatewayError(422, "invalid_media_index")
        row = await find(identifier(gid), mid)
        if row is None:
            raise GatewayError(404, "message_not_found")
        media_part(row, index, kind)
        return row

    @app.post("/api/controller-bridge/voice")
    async def voice(request: Request):
        payload = await body(request)
        index = payload.get("media_index", 1)
        row = await lookup_media(payload.get("group_id"), payload.get("source_message_id"), index, "record")
        data = await materialize(app.state.onebot, app.state.media, row, index, "record")
        wav = await voice_wav(data, settings.media_limit, settings.media_timeout, settings.data_dir)
        return Response(wav, media_type="audio/wav", headers={"Cache-Control": "no-store"})

    @app.post("/api/controller-bridge/attachments/resolve")
    async def resolve(request: Request):
        payload = await body(request)
        if payload.get("kind") != "image":
            raise GatewayError(415, "attachment_kind_unsupported")
        index = payload.get("attachment_index", 1)
        row = await lookup_media(payload.get("group_id"), payload.get("source_message_id"), index, "image")
        gid, mid = row["chat_id"], row["message_id"]
        expires = int(time.time()) + 300
        tag = signature(gid, mid, index, expires)
        return {"status": "ok", "url": f"{settings.base_url}/api/controller-bridge/image"
                                       f"?group_id={gid}&message_id={mid}&index={index}&expires={expires}&sig={tag}"}

    @app.get("/api/controller-bridge/image")
    async def image(group_id: str, message_id: str, index: int, expires: int, sig: str):
        if expires < time.time() or not secrets.compare_digest(
            sig.encode(), signature(group_id, message_id, index, expires).encode()
        ):
            raise GatewayError(401, "invalid_media_capability")
        row = await lookup_media(group_id, message_id, index, "image")
        data = await materialize(app.state.onebot, app.state.media, row, index, "image")
        return Response(data, media_type=image_type(data), headers={
            "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff",
        })

    return app


def main(argv=None):
    parser = argparse.ArgumentParser(prog="azimuth-qq-gateway", description=__doc__)
    parser.add_argument("--config", required=True, type=Path, help="Azimuthd config.json (reads adjacent routes.json)")
    args = parser.parse_args(argv)
    try:
        settings = Settings.load(args.config)
    except (OSError, ValueError, TypeError, AttributeError, GatewayError, httpx.InvalidURL) as exc:
        parser.error(f"cannot load QQ Gateway configuration: {exc}")
    if not loopback(settings.host):
        log.warning("QQ Gateway is listening outside loopback; restrict network access and use TLS termination")
    uvicorn.run(create_app(settings, update_config_path=args.config.absolute()), host=settings.host, port=settings.port, access_log=False, proxy_headers=False)


if __name__ == "__main__":
    main()
