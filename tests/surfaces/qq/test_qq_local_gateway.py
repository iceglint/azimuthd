"""Exercise the installed adapter contract across real loopback HTTP and WS."""
import asyncio
import base64
from contextlib import asynccontextmanager, closing
from dataclasses import replace
import io
import json
from pathlib import Path
import re
import socket
import stat
from types import SimpleNamespace
import wave

from fastapi import FastAPI, Request, WebSocket
from fastapi.responses import JSONResponse, RedirectResponse, Response, StreamingResponse
import httpx
import pytest
import uvicorn

from azimuthd.core.host.composition.route_bindings import validate_routes_payload
from azimuthd.core.edge.ports.contracts import CortexError, Part, Session, Target
from azimuthd.core.host.composition.ledger import Store
from azimuthd.surfaces.qq.product.activity import QQActivity
from azimuthd.surfaces.qq.product.configuration import parse_route
from azimuthd.surfaces.qq.gateway.local_gateway import Settings, create_app, main
from azimuthd.surfaces.qq.gateway.local_gateway_media import GatewayError, Media, origin, http_url, voice_wav
from azimuthd.surfaces.qq.gateway.local_gateway_store import Inbox
from azimuthd.surfaces.qq.product.media import MediaAdapter
from azimuthd.surfaces.qq.gateway.protocol.attachments import AttachmentService, AttachmentUnavailable
from azimuthd.surfaces.qq.product.provider import QQGateway

BOT, GROUP, OTHER = 100000001, 100000011, 100000012
ONEBOT_AUTH = "Bearer bridge-fixture"
GATEWAY_AUTH = {"Authorization": "Bearer gateway-fixture"}
PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jv1cAAAAASUVORK5CYII=")


def wav():
    output = io.BytesIO()
    with wave.open(output, "wb") as file:
        file.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        file.writeframes(bytes(960))
    return output.getvalue()


async def wait_for(async_fn):
    async with asyncio.timeout(5):
        while not await async_fn():
            await asyncio.sleep(0.01)


@asynccontextmanager
async def serve(app_factory):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        server = uvicorn.Server(uvicorn.Config(app_factory(url), access_log=False, log_level="error"))
        task = asyncio.create_task(server.serve(sockets=[sock]))

        async def ready():
            if task.done():
                task.result()
                raise RuntimeError("loopback server exited before startup")
            return server.started

        try:
            await wait_for(ready)
            yield url
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, 6)


def event(mid, message, group=GROUP):
    return {"post_type": "message", "message_type": "group", "self_id": BOT,
            "group_id": group, "message_id": mid, "time": 1700000000,
            "user_id": 100000003, "sender": {"nickname": "fixture", "role": "admin"}, "message": message}


async def test_real_loopback_reaction_receipts_policy_and_reply(tmp_path):
    mock = FastAPI()
    writes, lookups = [], []
    archive = OTHER + 1
    data = {1: None, 2: {}, 3: {"result": 0}, 8: {"result": 42, "extra": "upstream"}}
    wording = {
        4: "OIDB error 65002 on 0x9082_1: 已经设置过该表情",
        5: "OIDB error 65003 on 0x9082_2: 未设置过该表情",
        6: "OIDB error 65018 on 0x9082_1: 群消息不存在",
    }

    @mock.websocket("/ws")
    async def ws(conn: WebSocket):
        await conn.accept()
        await conn.receive()

    @mock.post("/get_msg")
    async def get_msg(request: Request):
        mid = (await request.json())["message_id"]
        lookups.append(mid)
        if mid == 91:
            return Response(status_code=404)
        if mid == 94 and lookups.count(mid) == 1:
            return {"status": "failed", "retcode": 100, "wording": "temporarily busy"}
        return {"status": "ok", "retcode": 0, "data": {
            "message_id": mid, "message_type": "group",
            "group_id": {90: OTHER, 92: archive}.get(mid, GROUP)}}

    @mock.post("/set_msg_emoji_like")
    async def emoji(request: Request):
        payload = await request.json()
        writes.append(payload)
        assert type(payload["message_id"]) is int and type(payload["emoji_id"]) is str
        assert type(payload["set"]) is bool
        reaction = int(payload["emoji_id"])
        if reaction == 7 or (reaction == 128064 and payload["message_id"] == 13):
            return Response(status_code=404)
        if reaction == 128064:
            return {"status": "ok", "retcode": 0, "data": None}
        if reaction in wording:
            return {"status": "failed", "retcode": 100, "wording": wording[reaction], "data": None}
        return {"status": "ok", "retcode": 0, "data": data[reaction]}

    @mock.post("/send_group_msg")
    async def send_message(request: Request):
        assert (await request.json())["message"] == [{"type": "text", "data": {"text": "normal reply"}}]
        return {"status": "ok", "retcode": 0, "data": {"message_id": 123}}

    async with serve(lambda _: mock) as upstream:
        def app(url):
            return create_app(Settings(tmp_path / "gateway", upstream,
                upstream.replace("http:", "ws:") + "/ws", base_url=url, bot_user_id=str(BOT),
                groups={str(GROUP): {}, str(archive): {"archive_only": True}}))
        async with serve(app) as url, httpx.AsyncClient(trust_env=False) as client:
            gateway = QQGateway(url, client=client)
            Inbox(tmp_path / "gateway").record({"chat_id": str(GROUP), "message_id": "-15"}, archive=False)
            assert (await gateway.set_reaction(-15, 1))["status"] == "ok"
            assert lookups == []
            assert (await gateway.set_reaction(13, 2, set_reaction=False))["status"] == "ok"
            assert writes[-1] == {"message_id": 13, "emoji_id": "2", "set": False}
            assert (await gateway.set_reaction(13, 3))["status"] == "ok"
            assert (await gateway.set_reaction(13, 4))["confirmation_basis"] == "native_already_set"
            assert (await gateway.set_reaction(13, 5, set_reaction=False))["confirmation_basis"] == "native_already_absent"
            with pytest.raises(CortexError) as missing:
                await gateway.set_reaction(13, 6)
            assert missing.value.code == "qq_reaction_target_missing"
            with pytest.raises(httpx.HTTPStatusError) as rejected:
                await gateway.set_reaction(13, 8)
            assert rejected.value.response.json()["gateway_action"]["response"] == {
                "status": "ok", "retcode": 0, "data": data[8]}
            with pytest.raises(CortexError) as unsupported:
                await gateway.set_reaction(13, 7)
            assert unsupported.value.code == "qq_reaction_unsupported" and not unsupported.value.retryable
            call_count = len(writes)
            for mid, code in [(90, 403), (91, 422), (92, 403)]:
                response = await client.post(url + "/api/delivery/reaction",
                    json={"source_message_id": mid, "emoji_id": 1})
                assert response.status_code == code
                if mid == 92:
                    assert response.json()["gateway_action"] == {
                        "type": "set_reaction", "status": "skipped", "reason": "archive_only"}
            assert len(writes) == call_count
            for override in [{"source_message_id": True}, {"emoji_id": 0}, {"set_reaction": "false"}]:
                assert (await client.post(url + "/api/delivery/reaction",
                    json={"source_message_id": 13, "emoji_id": 1, **override})).status_code == 422

            from azimuthd.surfaces.qq.product.provider import QQProvider
            with closing(Store(tmp_path / "core.db")) as store:
                session = Session("q", Target("qq", str(GROUP)), str(tmp_path))
                store.put_session(session)
                item = store.ingest("q", f"qq:{GROUP}:13", (Part("text", text="hello"),))
                sink = QQActivity(store, QQProvider(gateway), {str(GROUP): {}})
                sink.watch(item)
                await sink.once()
                await sink.once()
                assert len(writes) == call_count + 1
                assert store.take_box("q").items[0].item_id == item
                for mid in (91, 94):
                    tracked = store.ingest("q", f"qq:{GROUP}:{mid}", (Part("text", text="hello"),))
                    sink.watch(tracked)
                with pytest.raises(httpx.HTTPStatusError) as busy:
                    await sink.once()
                assert busy.value.response.status_code == 502
                assert len(writes) == call_count + 1
                missing_checks = lookups.count(91)
                assert missing_checks == 2  # Explicit lookup plus the indicator's first attempt.
                receipt = await client.post(url + "/api/send_group", json={"group_id": GROUP,
                    "message": [{"type": "text", "data": {"text": "normal reply"}}]})
                assert receipt.json()["message_id"] == 123
                await asyncio.sleep(1.05)  # Normal indicator retry backoff.
                await sink.once()
                assert lookups.count(91) == missing_checks
                assert lookups.count(94) == 2
                assert writes[-1] == {"message_id": 94, "emoji_id": "128064", "set": True}


@pytest.mark.asyncio
async def test_real_loopback_onebot_gateway_restart_and_media(tmp_path):
    mock = FastAPI()
    calls, ws_tokens = [], []
    events = asyncio.Queue()
    directory = tmp_path / "bridge-cache"
    directory.mkdir()
    clip = directory / "clip.wav"
    clip.write_bytes(wav())
    image = directory / "image.png"
    image.write_bytes(PNG)
    outside = tmp_path / "outside.wav"
    outside.write_bytes(wav())
    (directory / "symlink.wav").symlink_to(outside)
    too_big = directory / "too-big.wav"
    too_big.write_bytes(bytes(4097))
    paths = {
        "voice.silk": str(clip), "large.silk": str(too_big), "escape.silk": str(outside),
        "link.silk": str(directory / "symlink.wav"), "evil.silk": "http://192.0.2.1/denied",
        "invalid.silk": "file:///etc/denied", "url.silk": "/blob", "redirect.silk": "/redirect",
        "stream.silk": "/stream",
    }
    mock_base = ""

    @mock.websocket("/events")
    async def ws(conn: WebSocket):
        ws_tokens.append(conn.headers.get("Authorization"))
        if ws_tokens[-1] != ONEBOT_AUTH:
            await conn.close()
            return
        await conn.accept()
        receiver = asyncio.create_task(conn.receive())
        try:
            while True:
                emitted = asyncio.create_task(events.get())
                done, _ = await asyncio.wait((receiver, emitted), return_when=asyncio.FIRST_COMPLETED)
                if receiver in done:
                    emitted.cancel()
                    await asyncio.gather(emitted, return_exceptions=True)
                    break
                await conn.send_json(emitted.result())
        finally:
            receiver.cancel()
            await asyncio.gather(receiver, return_exceptions=True)

    @mock.get("/blob")
    async def blob(request: Request):
        assert "Authorization" not in request.headers
        return Response(wav(), media_type="audio/wav")

    @mock.get("/redirect")
    async def redirect():
        return RedirectResponse(mock_base + "/blob")

    @mock.get("/stream")
    async def stream():
        async def chunks():
            for _ in range(8):
                yield bytes(1024)
        return StreamingResponse(chunks())

    @mock.post("/{action}")
    async def onebot(action: str, request: Request):
        if request.headers.get("Authorization") != ONEBOT_AUTH:
            return JSONResponse({"status": "failed"}, status_code=401)
        body = await request.json()
        calls.append((action, body))
        if action == "get_group_list":
            data = [{"group_id": GROUP, "group_name": "fixture"}, {"group_id": OTHER, "group_name": "discovered"}]
        elif action == "send_group_msg":
            if body["message"][0]["data"].get("text") == "reject":
                return {"status": "failed", "retcode": 100, "data": None}
            if body["message"][0]["data"].get("text") == "ambiguous":
                return {"status": "ok", "retcode": 0, "data": {}}
            data = {"message_id": -800}
        elif action == "get_record":
            assert body["out_format"] == "wav"
            result = paths[body["file"]]
            data = {"file": mock_base + result if result in {"/blob", "/redirect", "/stream"} else result}
        elif action == "get_image":
            assert body == {"file": "image.png"}
            data = {"file": str(image)}
        else:
            pytest.fail(f"unexpected OneBot action {action}")
        return {"status": "ok", "retcode": 0, "data": data}

    async with serve(lambda _: mock) as mock_base:
        config = tmp_path / "config.json"
        bridge_token = tmp_path / "onebot.token"
        bridge_token.write_text("bridge-fixture\n")
        gateway_token = tmp_path / "gateway.token"
        gateway_token.write_text("gateway-fixture\n")
        (tmp_path / "routes.json").write_text(json.dumps({"platforms": {"qq": {"groups": {
            str(GROUP): {"scope": "private", "workspace": str(tmp_path)},
        }}}}))
        config.write_text(json.dumps({"providers": {"qq": {
            "bot_user_id": str(BOT), "onebot_token_file": "onebot.token",
            "local_gateway": {"onebot_http_url": mock_base, "onebot_ws_url": f"ws{mock_base[4:]}/events",
                              "token_file": "gateway.token", "media_roots": ["bridge-cache"],
                              "media_origins": [mock_base]},
        }}}))
        cfg = Settings.load(config)
        assert (cfg.host, cfg.port, cfg.base_url) == ("127.0.0.1", 9088, "http://127.0.0.1:9088")
        assert cfg.data_dir == tmp_path / "qq-gateway"
        cfg = replace(cfg, media_limit=4096)

        def gateway(url):
            return create_app(replace(cfg, base_url=url))

        async with serve(gateway) as url, httpx.AsyncClient(base_url=url, trust_env=False) as http:
            assert (await http.get("/health")).json()["status"] == "ok"
            assert (await http.get("/api/groups")).status_code == 401
            assert (await http.get("/health", headers={"Host": "untrusted.invalid"})).status_code == 400
            assert (await http.get("/api/groups", headers=GATEWAY_AUTH)).json()["groups"][str(OTHER)]["group_name"] == "discovered"
            http.headers.update(GATEWAY_AUTH)
            assert (await http.get("/api/inbound/channels")).json()["channels"] == [str(GROUP)]
            await events.put(event(999, "unbound", OTHER))
            await events.put(event(-10, "previous"))
            await events.put(event(-11, f"[CQ:reply,id=-10][CQ:at,qq={BOT}] hello &amp; world"))
            await events.put(event(-11, "duplicate ignored"))
            start = asyncio.get_running_loop().time()
            qq = QQGateway(url, client=http, headers=GATEWAY_AUTH)
            await qq.reliable_subscribe("mentions", GROUP, "lane", modes=["at"], actors=[str(BOT)])
            first = await qq.reliable_poll("mentions", 3)
            assert asyncio.get_running_loop().time() - start < 3
            assert first["status"] == "event" and first["message"]["message_id"] == "-11"
            assert first["message"]["metadata"]["parts"] == [
                {"type": "reply", "id": "-10"}, {"type": "at", "qq": str(BOT)},
                {"type": "text", "text": "hello & world"},
            ]
            assert (await qq.message_by_id(OTHER, 999)) is None
            receipt = await qq.send_canonical_group(GROUP, [
                {"type": "reply", "message_id": "-11"}, {"type": "at", "qq": "100000003"},
                {"type": "text", "text": "answer"}, {"type": "image_base64", "data": base64.b64encode(PNG).decode()},
                {"type": "record", "data": {"file": "base64://" + base64.b64encode(wav()).decode()}},
            ])
            assert receipt["message_id"] == -800 and receipt["target"] == {"type": "group", "id": GROUP}
            action, send_payload = calls[-1]
            assert action == "send_group_msg"
            assert [p["type"] for p in send_payload["message"]] == ["reply", "at", "text", "image", "record"]
            assert send_payload["message"][0]["data"] == {"id": "-11"}
            for text, want in (("reject", "failed"), ("ambiguous", "unknown")):
                response = await http.post("/api/outbound/send", json={"target": {"type": "group", "id": GROUP}, "message": text})
                assert response.json()["outcome"] == want
            assert len([1 for action, _ in calls if action == "send_group_msg"]) == 3

            for i, name in enumerate(paths, 20):
                await events.put(event(i, [{"type": "record", "data": {"file": name}}]))
            await events.put(event(100, [{"type": "image", "data": {"file": "image.png"}}]))

            async def image_recorded():
                return await qq.message_by_id(GROUP, 100)
            await wait_for(image_recorded)
            assert (await image_recorded())["metadata"]["parts"] == [{"type": "image_url"}]
            async def voice(mid):
                return await http.post("/api/controller-bridge/voice", json={
                    "group_id": GROUP, "source_message_id": mid, "media_index": 1})
            good = await voice(20)
            assert (good.status_code, good.headers["content-type"], good.content) == (200, "audio/wav", wav())
            checks = [(21, 413, "media_too_large"), (22, 403, "media_path_not_allowed"),
                      (23, 403, "media_path_not_allowed"), (24, 403, "media_url_not_allowed"),
                      (25, 403, "media_url_not_allowed"), (27, 502, "media_fetch_failed"), (28, 413, "media_too_large")]
            for mid, status, code in checks:
                response = await voice(mid)
                assert (response.status_code, response.json()["detail"]) == (status, code)
            assert (await voice(26)).content == wav()
            assert (await http.post("/api/controller-bridge/voice", json={
                "group_id": OTHER, "source_message_id": 20, "media_index": 1})).status_code == 404
            resolved = await http.post("/api/controller-bridge/attachments/resolve", json={
                "group_id": GROUP, "source_message_id": 100, "attachment_index": 1,
                "kind": "image", "url": "http://192.0.2.1/ignored",
            })
            image_url = resolved.json()["url"]
            async with httpx.AsyncClient(trust_env=False) as bare:
                image_response = await bare.get(image_url)
                assert (image_response.status_code, image_response.content) == (200, PNG)
                assert (await bare.get(image_url.replace("message_id=100", "message_id=101"))).status_code == 401
            adapter = MediaAdapter("qq", tmp_path / "consumer-media", qq=qq)
            session = SimpleNamespace(config={}, target=SimpleNamespace(channel=str(GROUP)))
            try:
                for mid, data in ((100, PNG), (20, wav())):
                    ref, = await adapter.references(session, str(mid))
                    downloaded = await adapter.materialize(session, ref)
                    assert Path(downloaded.path).read_bytes() == data
            finally:
                await adapter.close()
            assert (await voice(20)).status_code == 200
            context = await qq.controller_context(GROUP, -11, before=1)
            assert context["reply"]["message"]["message_id"] == "-10"
            assert len(ws_tokens) == 1 and ws_tokens[0] == ONEBOT_AUTH

        async with serve(gateway) as url, httpx.AsyncClient(base_url=url, headers=GATEWAY_AUTH, trust_env=False) as http:
            qq = QQGateway(url, client=http, headers=GATEWAY_AUTH)
            # Widen with the same identity after restart. The pending event
            # survives and the old skipped prefix must not replay.
            await qq.reliable_subscribe("mentions", GROUP, "lane", modes=["all"])
            assert await qq.reliable_poll("mentions", 0) == first
            pos = first["position"]
            assert (await http.post("/api/reliable/ack", json={"consumer_id": "mentions", "position": pos,
                                                            "message_id": "-10"})).status_code == 409
            assert await qq.reliable_ack("mentions", pos, "-11") == await qq.reliable_ack("mentions", pos, "-11")
            following = await qq.reliable_poll("mentions", 0)
            assert following["position"] > pos and following["message"]["message_id"] == "20"
            # Tightening with a pending position must not invalidate its ACK.
            await qq.reliable_subscribe("mentions", GROUP, "lane", modes=["at"], actors=[str(BOT)])
            assert await qq.reliable_poll("mentions", 0) == following
            await qq.reliable_ack("mentions", following["position"], "20")
            assert (await qq.reliable_poll("mentions", 0))["status"] == "timeout"
            checkpoint = await http.post("/api/reliable/checkpoint", json={
                "consumer_ids": ["mentions"], "expected_positions": {"mentions": following["position"]}})
            assert checkpoint.json() == {"status": "ok", "positions": {"mentions": following["position"]}}
            original = {"chat_id": GROUP, "message_id": 102, "content": "archived"}
            assert (await http.post("/api/inbound/archive", json=original)).json()["archive_only"] is True
            await qq.reliable_subscribe("second", GROUP, "independent")
            seen = []
            while (polled := await qq.reliable_poll("second", 0))["status"] == "event":
                seen.append(polled["message"]["message_id"])
                await qq.reliable_ack("second", polled["position"], seen[-1])
            assert seen == ["-10", "-11", *map(str, range(20, 29)), "100"]
            assert (await qq.message_by_id(GROUP, 102))["content"] == "archived"
            assert (await http.post("/api/inbound/record", json={**original, "content": "live"})).json()["status"] == "recorded"
            assert (await qq.reliable_poll("second", 0))["message"]["message_id"] == "102"
        assert stat.S_IMODE(cfg.data_dir.stat().st_mode) == 0o700
        db_path = cfg.data_dir / "gateway.sqlite3"
        assert stat.S_IMODE(db_path.stat().st_mode) == 0o600
        with Inbox(cfg.data_dir).db() as db:
            assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def test_cli_help_and_explicit_bind(tmp_path, capsys):
    with pytest.raises(SystemExit) as caught:
        main(["--help"])
    assert caught.value.code == 0 and "--config" in capsys.readouterr().out
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"providers": {"qq": {"local_gateway": {"host": "0.0.0.0"}}}}))
    with pytest.raises(ValueError, match="require.*token_file"):
        Settings.load(config)


def test_documented_routes_and_cross_links(tmp_path):
    docs = Path(__file__).resolve().parents[3] / "docs"
    examples = []
    for doc, other in (("qq-adapter.md", "qq-adapter.zh.md"), ("qq-adapter.zh.md", "qq-adapter.md")):
        content = (docs / doc).read_text(encoding="utf-8")
        assert f"]({other})" in content
        blocks = {}
        for raw in re.findall(r"^```json[ \t]*\n(.*?)^```[ \t]*$", content, re.M | re.S):
            example = json.loads(raw)
            assert isinstance(example, dict) and example, doc
            if "providers" in example:
                kind = "config"
            elif "fast_provider_access" in example:
                kind = "fast_access"
            else:
                assert all(isinstance(group, dict) for group in example.values()), (doc, example)
                access_levels = {group.get("access") for group in example.values()}
                assert access_levels in ({"private"}, {"public"}), (doc, example)
                kind = next(iter(access_levels))
            assert kind not in blocks, (doc, kind)
            blocks[kind] = example
        assert set(blocks) == {"config", "private", "public", "fast_access"}, doc
        config = blocks["config"]
        public_id = "100000022"
        public = blocks["public"]
        routes = {'schema_version': 3, 'platforms': {'qq': {'groups': {
            **blocks["private"],
            **public,
            public_id: {**public[public_id], **blocks["fast_access"]},
        }}}}
        root = {**config, 'data_dir': str(tmp_path), 'state_dir': str(tmp_path)}
        groups = validate_routes_payload(routes, root=root)["qq"]["groups"]
        assert groups[public_id]["fast_provider_access"] == blocks["fast_access"]["fast_provider_access"]

        # Exercise the same admission helper as public fast, substituting a
        # fixture file for the illustrative path. No live credentials are read.
        from azimuthd.surfaces.qq.product.fast_role import public_provider_access
        grants = groups[public_id]["fast_provider_access"]
        assert grants.keys() == {"deepseek-official"}
        grant = grants["deepseek-official"]
        assert grant.keys() == {"api_key_file", "base_url"}
        assert Path(grant["api_key_file"]).is_absolute()
        fixture_file = tmp_path / "group-only.env"
        fixture_file.touch()
        assert public_provider_access({"fast_provider_access": {
            "deepseek-official": {**grant, "api_key_file": str(fixture_file)},
        }}, "deepseek-official") == (str(fixture_file), grant["base_url"].rstrip("/"))
        route = groups[str(GROUP)]
        parsed = parse_route(route, root)
        assert parsed.qqbot_base_url == config["providers"]["qq"]["base_url"]
        assert parsed.napcat_base_url is None
        assert parsed.reliable_consumer_ids[str(GROUP)] == route["reliable_consumer_id"]
        assert parsed.bindings[str(GROUP)].qq_thread_mode == 'coordinator'
        assert groups['100000022']['qq_text_forward_threshold'] == 450
        examples.append(blocks)
    assert examples[0] == examples[1]


async def test_dns_cannot_send_media_requests_to_private_addresses(monkeypatch):
    async def private_resolution(*_args, **_kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 80))]
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", private_resolution)

    def never(_request):
        pytest.fail("private DNS result reached the HTTP transport")
    async with httpx.AsyncClient(transport=httpx.MockTransport(never), trust_env=False) as http:
        media = Media(http, (), {origin(http_url("http://media.invalid"))}, 1000, 1)
        with pytest.raises(GatewayError, match="media_url_not_allowed"):
            await media.read("http://media.invalid/voice.wav")


async def test_silk_dependency_missing_has_explicit_error(tmp_path, monkeypatch):
    monkeypatch.setattr("azimuthd.core.authority.grants.files.silk.importlib.util.find_spec", lambda _: None)
    with pytest.raises(GatewayError, match="silk_decoder_unavailable"):
        await voice_wav(b"\x02#!SILK_V3", 4096, 1, tmp_path)


async def test_optional_pilk_decodes_real_silk_to_pcm_wav(tmp_path):
    pilk = pytest.importorskip("pilk")
    pcm, silk = tmp_path / "sample.pcm", tmp_path / "sample.silk"
    pcm.write_bytes(bytes(2880))
    pilk.encode(str(pcm), str(silk), pcm_rate=24000, tencent=True)
    output = await voice_wav(silk.read_bytes(), 16000, 5, tmp_path)
    with wave.open(io.BytesIO(output), "rb") as decoded:
        assert (decoded.getframerate(), decoded.getsampwidth(), decoded.getnchannels()) == (24000, 2, 1)
        assert decoded.getnframes() > 0


async def test_silk_normalizes_both_fetched_and_cached_history_bytes(tmp_path, monkeypatch):
    pilk = pytest.importorskip("pilk")
    pcm, mislabeled = tmp_path / "sample.pcm", tmp_path / "cache.mp3"
    pcm.write_bytes(bytes(2400 * 2))
    pilk.encode(str(pcm), str(mislabeled), pcm_rate=24000, tencent=True)
    service = AttachmentService(SimpleNamespace(attachment_min_free_bytes=0), None)
    monkeypatch.setattr(service, "_owned_roots", lambda binding: (tmp_path, tmp_path))
    monkeypatch.setattr(service, "_binding_for_task", lambda task: None)
    calls = []

    async def source(*args, **kwargs):
        calls.append(kwargs)
        return mislabeled.read_bytes(), "audio/mpeg"

    monkeypatch.setattr(service, "_fetch_voice_content", source)
    identity = dict(source_group_id="1", source_message_id="2", media_index=1, part={}, limit=16000)
    for kwargs in ({}, {"cached_silk": mislabeled}):
        media, mime = await service._voice_content({}, **identity, **kwargs)
        assert mime == "audio/wav"
        with wave.open(io.BytesIO(media), "rb") as decoded:
            assert decoded.getframerate() == 24000 and decoded.getnframes() > 0
    assert len(calls) == 1
    mislabeled.write_bytes(b"\x02#!SILK_V3")
    with pytest.raises(AttachmentUnavailable, match="silk_decode_failed"):
        await service._voice_content({}, **identity, cached_silk=mislabeled)


def test_public_at_consumer_only_admits_recent_same_group_bot_quotes(tmp_path):
    inbox = Inbox(tmp_path / 'gateway')
    chat, bot = str(GROUP), str(BOT)
    assert inbox.subscribe('consumer', chat, chat, json.dumps([['at'], [bot], []]))

    def add(mid, when, *, archive=False, sender='234', reply=None, group=chat):
        inbox.record({'chat_id': group, 'message_id': str(mid), 'sender_id': sender,
                      'timestamp': when, 'metadata': {'reply_to': reply}}, archive=archive)

    # An ordinary message, a quote of a human, a cross-chat quote and an old
    # quote all stay outside the Inbox subscription.
    add(1, 1000, archive=True, sender=bot)
    add(2, 1000, archive=True)
    add(3, 1000, archive=True, sender=bot, group=str(OTHER))
    add(4, 1001)
    add(5, 1002, reply='2')
    add(6, 1003, reply='3')
    add(7, 1901, reply='1')
    assert inbox.poll('consumer', groups={chat: {'reply_window': 900}}, bot=bot) is None
    add(8, 1901, archive=True, sender=bot)
    add(9, 2801, reply='8')
    position, message = inbox.poll('consumer', groups={chat: {'reply_window': 900}}, bot=bot)
    assert message['message_id'] == '9'
    assert inbox.ack('consumer', position, '9')
    assert inbox.poll('consumer', groups={chat: {'reply_window': 900}}, bot=bot) is None


def test_gateway_infers_public_preset_and_honors_explicit_reply_window():
    from azimuthd.surfaces.qq.gateway.local_gateway import route_groups
    groups = route_groups({'schema_version': 3, 'platforms': {'qq': {'groups': {
        '1': {'preset': 'az_like'},
        '2': {'access': 'public', 'reply_reuse_seconds': 0},
        '3': {'access': 'public', 'qq_public_reply_reuse_seconds': None},
        '4': {'access': 'private', 'reply_reuse_seconds': 900},
    }}}}, root_reply_window=120)
    assert {group: spec['reply_window'] for group, spec in groups.items()} == {
        '1': 900, '2': 0, '3': 120, '4': 0,
    }


async def test_accepted_group_send_recovers_archive_by_native_id_without_resend(tmp_path, monkeypatch):
    import sqlite3
    from azimuthd.core.edge.ports.contracts import ReadbackPending
    from azimuthd.surfaces.qq.product.provider import QQProvider

    mock = FastAPI()
    sent, lookups = [], []
    readable = False

    @mock.websocket("/ws")
    async def ws(conn: WebSocket):
        await conn.accept()
        await conn.receive()  # No message_sent echo.

    @mock.post("/send_group_msg")
    async def send(request: Request):
        sent.append(await request.json())
        return {"status": "ok", "retcode": 0, "data": {"message_id": -321}}

    @mock.post("/get_msg")
    async def get_msg(request: Request):
        lookups.append((await request.json())["message_id"])
        if not readable:
            # Return the accepted ID, but for the wrong group. This is not
            # sufficient proof and must not populate the original group's archive.
            group = OTHER
        else:
            group = GROUP
        return {"status": "ok", "retcode": 0, "data": {
            "message_id": -321, "message_type": "group", "group_id": group,
            "sender": {"user_id": BOT}, "message": sent[0]["message"]}}

    record = Inbox.record
    failed = False

    def fail_initial_archive(self, row, *, archive):
        nonlocal failed
        if archive and row["message_id"] == "-321" and not failed:
            failed = True
            raise sqlite3.OperationalError("injected history write failure")
        return record(self, row, archive=archive)

    monkeypatch.setattr(Inbox, "record", fail_initial_archive)
    async with serve(lambda _: mock) as upstream:
        def gateway(url):
            return create_app(Settings(tmp_path / "gateway", upstream,
                 upstream.replace("http:", "ws:") + "/ws", base_url=url,
                 bot_user_id=str(BOT), groups={str(GROUP): {}}))

        async with serve(gateway) as url, httpx.AsyncClient(trust_env=False) as client:
            qq = QQGateway(url, client=client)
            provider = QQProvider(qq, bot_user_id=str(BOT))
            target, part = Target("qq", str(GROUP)), Part("text", text="archive retry")
            checkpoints = []
            with pytest.raises(ReadbackPending):
                await provider.send(target, part, "stable", {}, checkpoints.append)
            assert failed and len(sent) == 1
            assert checkpoints[-1]["messages"] == [
                {"segment": 0, "message_id": "-321", "history_pending": True}]
            assert await qq.message_by_id(GROUP, "-321") is None
            with pytest.raises(ReadbackPending):
                await provider.send(target, part, "stable", checkpoints[-1], checkpoints.append)
            assert len(sent) == 1
            readable = True
            result = await provider.inspect(target, part, "stable", checkpoints[-1])
            assert result["confirmed"] is True and result["messages"] == [
                {"segment": 0, "message_id": "-321"}]
            assert (await qq.message_by_id(GROUP, "-321"))["content"] == "archive retry"
            assert lookups == [-321, -321, -321]
            with Inbox(tmp_path / "gateway").db() as db:
                assert [tuple(r) for r in db.execute("SELECT chat,mid,archive FROM messages")] == [
                    (str(GROUP), "-321", 1)]


def test_self_quote_probe_only_for_original_native_same_sender_at_and_survives_repoll(tmp_path):
    from azimuthd.surfaces.qq.gateway.local_gateway_store import Inbox

    db = Inbox(tmp_path/'queue')
    bot, chat = str(BOT), str(GROUP)

    def record(mid, sender, ts, metadata):
        db.record({'chat_id': chat, 'message_id': str(mid), 'sender_id': sender,
                   'timestamp': ts, 'content': 'payload', 'metadata': metadata}, archive=False)

    db.subscribe('route', chat, 'lane', json.dumps([['at'], [bot], []]))
    record(1, 'member', 20, {'at_list': [bot]})
    pos, row = db.poll('route', groups={chat: {'reply_window': 30}}, bot=bot, probe_self_quote=True)
    assert row['message_id'] == '1' and '_self_quote_probe' not in row
    assert db.ack('route', pos, '1')
    record(2, 'other', 21, {'reply_to': '1'})
    record(3, 'member', 51, {'reply_to': '1'})  # outside the window
    record(4, 'member', 22, {'reply_to': '1'})
    options = {'groups': {chat: {'reply_window': 30}}, 'bot': bot, 'probe_self_quote': True}
    pos, row = db.poll('route', **options)
    assert row['message_id'] == '4' and row['_self_quote_probe'] is True
    assert db.poll('route', **{**options, 'probe_self_quote': False}) is None
    assert Inbox(tmp_path/'queue').poll('route', **options) == (pos, row)
    assert db.ack('route', pos, '4')
    assert db.poll('route', **options) is None
