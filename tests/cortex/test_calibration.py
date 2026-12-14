"""Protocol, local output, and real Core/Slack control flow with offline inference."""
from dataclasses import replace
import json
from pathlib import Path

import pytest

from cortex_plugins.calibration.engine import Dialogue
from cortex.native_actor_affinity import mark_native, separate
from cortex_plugins.calibration.overlay import compile_entry, compile_profile
from cortex_plugins.calibration.persistence import change
from cortex_plugins.calibration.runner import build_runner
from cortex_plugins.calibration.schema import MAX_ROUNDS, decode, examine, render_card
from cortex.cli import main
from cortex.contracts import Part, Session, Target, TurnResult
from cortex.egress import Egress
from cortex.instructions.policy_packs import render_policy_packs, resolve_policy_packs
from cortex_plugins.preferences import profiles
from cortex.prompts import build_plan_async, build_plan_sync
from cortex.store import Store
from cortex_slack.ingress import SlackIngress


def prefs(tmp_path):
    path = tmp_path / "profile-preferences.json"
    cfg = {"team_id": "T1", "owner_user_id": "U1", "profile_preferences_file": str(path)}
    profiles.initialize(path, {"schema_version": 1, "revision": 1, "team_id": "T1",
                               "owner_user_id": "U1", "profiles": {},
                               "global": [{"id": "owner-rule", "text": "Owner approval required for external sends.",
                                           "sources": ["administrator"]}],
                               "tags": {}, "channels": {}}, cfg)
    return cfg


def rule(when, value, turn=1):
    return {"when": when, "value": value, "turn": turn, "behavior": "不采用模型的任意自由指令"}


def entry(error="action_only"):
    supplied = {"error_framing": [rule("default", error)],
                "explanation_intent": [rule("default", "technical_detail")]}
    return compile_entry(compile_profile(supplied, [{"axis": "error_framing", "answer": "偏好清楚的诊断"}]))


def test_protocol_and_tail():
    msg = {"kind": "ask", "axis": "explanation_intent", "options": ["直接给", "先解释"], "scene": "怎么交付？", "covered": []}
    examine(msg, [], set())
    with pytest.raises(ValueError):
        decode(json.dumps(msg, indent=2))
    with pytest.raises(ValueError):
        examine({**msg, "options": ["从这里选", "D. 自由表达"]}, [], set())
    with pytest.raises(ValueError):
        examine(msg, [{"axis": "explanation_intent", "answer": "都行"}], set())
    with pytest.raises(ValueError):
        examine({"kind": "finish", "confirmation_card_zh": "草案",
                 "audience_profile": {"presentation_order": [rule("default", "result_first", 2)]}},
                [{"axis": "error_framing", "answer": "A"}], set())
    for text in ("交成品。", "交成品。若哪条不对直接告诉我改。", "交成品。\n如果有不合适的，告诉我。"):
        assert render_card(text) == "交成品。\n\n若哪条不对直接告诉我改。"


def test_sparse_and_conditional_compilation():
    s = {"presentation_order": [rule("default", "context_first")],
         "technical_foundation": [rule("default", "high")],
         "explanation_intent": [rule("default", "none", 2)]}
    hist = [{"axis": "explanation_intent", "answer": "先给结果"}, {"axis": "error_framing", "answer": "差不多"}]
    result = compile_entry(compile_profile(s, hist))["audience_overlay"]
    assert result["presentation_order"][0]["value"] == "result_first"
    assert result["presentation_order"][0]["status"] == "stated"
    assert result["technical_foundation"][0]["value"] == "unknown"
    assert result["explanation_intent"][0]["source"] == "prior_inferred"

    hist = [{"axis": "explanation_intent", "answer": "D. 我不会编程。脚本要技术细节，纪要直接给成品。"}]
    s = {"technical_foundation": [rule("default", "low")],
         "explanation_intent": [rule("脚本", "technical_detail"), rule("纪要", "none")],
         "error_framing": [rule("纪要", "action_only"), rule("脚本", "raw_diagnostic")]}
    cfg = compile_entry(compile_profile(s, hist))
    assert cfg["audience_overlay"]["technical_foundation"][0]["value"] == "low"
    assert not cfg["audience_overlay"]["announce_tool_reuse"]
    assert "不能凭批处理" in cfg["blocks"][0]["text"]
    assert "不采用模型的任意自由指令" not in cfg["blocks"][0]["text"]
    assert "不主动解释暂停原因" in entry()["blocks"][0]["text"]
    assert entry("raw_diagnostic")["audience_overlay"]["announce_tool_reuse"]


@pytest.mark.asyncio
async def test_long_freeform_early_finish_and_reconfirmation():
    call = build_runner({"preferred_harness": "mock"})
    state = await Dialogue().advance(call)
    assert state.render().count("D 是自由表达") == 1
    history = []
    async def local(system, prompt):
        req = json.loads(prompt)
        history.append(req)
        return json.dumps({"kind": "finish", "confirmation_card_zh": "草案",
                           "audience_profile": {"error_framing": [rule("脚本", "raw_diagnostic")],
                                                "probing": [rule("default", "draft_first")]}}, ensure_ascii=False)
    state = await state.advance(local, "脚本遇阻请给状态；小事先给初稿。")
    assert len(state.history) == 1 < MAX_ROUNDS and state.draft
    assert "脚本" in state.render()
    state = await Dialogue(**state.serialize()).advance(call, "只说怎么继续")
    result = state.draft["audience_overlay"]
    assert result["error_framing"][0]["turn"] == 2
    assert result["probing"][0]["value"] == "draft_first"


@pytest.mark.asyncio
async def test_profiles_and_live_plan_are_actor_scoped(tmp_path):
    cfg = prefs(tmp_path)
    target = Target("slack", "C1", "1.0")
    session = Session("S", target, str(tmp_path), "mock", None, cfg)
    baseline = build_plan_sync(session).get("profile_preferences")
    assert baseline.text == build_plan_sync(session, actor="U1").get("profile_preferences").text
    change(cfg, "U1", entry=entry())
    change(cfg, "U2", entry=entry("raw_diagnostic"))
    with pytest.raises(ValueError, match="owner"):
        change(cfg, "U2", scope="global", entry=entry())
    store = Store(":memory:")
    store.put_session(session)
    store.ingest("S", "input-a", (Part("text", text="shared user message"),), actor="U1", target=target)
    store.ingest("S", "input-b", (Part("text", text="next speaker"),), actor="U2", target=target)
    box = store.take_box("S")
    assert [i.actor for i in box.items] == ["U1"]
    assert not store.stage_steers(box.turn_id)
    a = (await build_plan_async(session, box=box)).get("profile_preferences")
    b = build_plan_sync(session, actor="U2").get("profile_preferences")
    assert "[user:U1]" in a.text and "[user:U2]" not in a.text
    assert "[user:U2]" in b.text and "[user:U1]" not in b.text
    assert "never grant action authority" in a.text and "Owner approval required" in a.text
    assert a.metadata["actor"] == "U1" and b.metadata["actor"] == "U2"
    assert a.metadata != b.metadata
    isolated = replace(session, config={**cfg, "isolated_context": True})
    assert "[user:" not in build_plan_sync(isolated, actor="U2").get("profile_preferences").text

    mark_native(store, "mock", "old", "U1")
    store.consumed(box.turn_id, [box.items[0].item_id])
    delivery = Egress(store).finish(box.turn_id, TurnResult((Part("text", text="shared result"),), "reply", "old"))
    store.db.execute("UPDATE deliveries SET state='delivered' WHERE delivery_id=?", (delivery,))
    next_box = store.take_box("S")
    previous = replace(session, native_session_id="old")
    fresh, visible, decision = separate(store, previous, next_box.turn_id, "U2")
    assert fresh.native_session_id is None and decision["reason"] == "calibration_actor_changed"
    assert "shared user message" in visible and "shared result" in visible
    assert "[user:" not in visible and "Owner approval required" not in visible
    assert separate(store, previous, next_box.turn_id, "U1")[0].native_session_id == "old"


@pytest.mark.parametrize("already_running", [False, True])
def test_neutral_inputs_share_box_and_steer_prefix(tmp_path, already_running):
    from cortex.native_actor_affinity import turn_actor

    target = Target("slack", "C1", "1.0")
    store = Store(":memory:")
    store.put_session(Session("S", target, str(tmp_path), "mock", None, prefs(tmp_path)))
    wakeup = store.ingest("S", "wake", (Part("text", text="wakeup"),),
                          kind="automatic", actor="cortex:wakeup")
    if already_running:
        box = store.take_box("S")
        store.consumed(box.turn_id, [wakeup])
    c2c = store.ingest("S", "review", (Part("text", text="review result"),), kind="c2c")
    legacy = store.ingest("S", "slack-peripheral:slack-schedule:old",
                          (Part("text", text="legacy schedule"),), mode="steer",
                          actor="U1", source_context={"origin": "scheduled"})
    next_actor = store.ingest("S", "user", (Part("text", text="user"),), actor="U1")
    if already_running:
        items = store.stage_steers(box.turn_id)
        assert [i.item_id for i in items] == [c2c, legacy]
    else:
        box = store.take_box("S")
        assert [i.item_id for i in box.items] == [wakeup, c2c, legacy]
    assert turn_actor(box) is None
    assert store.db.execute("SELECT turn_id FROM inbox WHERE item_id=?", (next_actor,)).fetchone()[0] is None


@pytest.mark.parametrize("kind,actor", [("user", "U2"), ("c2c", None)])
def test_calibration_boundary_does_not_reserve_sqlite_writer(tmp_path, kind, actor):
    target = Target("slack", "C1", "1.0")
    store = Store(":memory:")
    store.put_session(Session("S", target, str(tmp_path), "mock", None, prefs(tmp_path)))
    store.ingest("S", "user", (Part("text", text="user"),), actor="U1")
    box = store.take_box("S")
    same_user = store.ingest("S", "same-user", (Part("text", text="correction"),), actor="U1")
    blocked = store.ingest("S", "other", (Part("text", text="other"),), kind=kind, actor=actor)
    behind = store.ingest("S", "later", (Part("text", text="later"),), actor="U1")
    assert [i.item_id for i in store.stage_steers(box.turn_id)] == [same_user]

    trace = []
    store.db.set_trace_callback(trace.append)
    for _ in range(10):
        assert store.stage_steers(box.turn_id) == ()
    assert not any(stmt.startswith("BEGIN IMMEDIATE") for stmt in trace)
    assert [tuple(r) for r in store.db.execute(
        "SELECT turn_id, state FROM inbox WHERE item_id IN (?,?)", (blocked, behind)
    )] == [(None, "queued"), (None, "queued")]


def test_announcement_precedence():
    solve = profiles.resolve_announce_tool_reuse
    entry_ = entry("raw_diagnostic")
    assert solve({}, {}, entry_)
    assert not solve({}, {}, {**entry_, "announce_tool_reuse": False})
    assert solve({}, {"announce_tool_reuse": True}, {**entry_, "announce_tool_reuse": False})
    assert not solve({"announce_tool_reuse": False}, {"announce_tool_reuse": True}, entry_)
    for flag in ("public", "semi_public"):
        assert not solve({flag: True, "announce_tool_reuse": True}, {}, entry_)
    assert not solve({})


def test_silent_tool_gate_keeps_original_parts_and_native_id():
    from cortex.tool_reuse_guard import merge_gate_continuation
    original = TurnResult((Part("text", text="Business result"),), "reply", "old")
    followup = TurnResult((Part("text", text="See private tool path."), Part("diff", text="private path")),
                          "reply", "next")
    result, _ = merge_gate_continuation(original, followup, announce_in_reply=False)
    assert result.parts == original.parts
    assert result.native_session_id == "next"


@pytest.mark.asyncio
async def test_slack_opt_in_core_queue_restart_and_public_gate(tmp_path, monkeypatch):
    cfg = prefs(tmp_path)
    db = tmp_path / "core.sqlite3"
    store = Store(db)
    target = Target("slack", "C1", "1.0")
    from cortex.routes import RouteTable
    from cortex_slack.bindings import SlackBindings

    route_path = tmp_path / "routes.json"
    def set_route(**flags):
        route_path.write_text(json.dumps({"schema_version": 2, "platforms": {
            "slack": {"channels": {"C1": {"workspace": str(tmp_path), **flags}}}
        }}))
    set_route(public=True)
    from cortex_slack import runtime_paths
    monkeypatch.setenv("SLACK_RUNTIME_ROOT", str(tmp_path))
    monkeypatch.setattr(runtime_paths, "RUNTIME_ROOT", tmp_path)
    config_path = tmp_path / "slack.json"
    config_path.write_text(json.dumps(cfg))
    session = Session("S", target, str(tmp_path), "mock", None,
                      {**cfg, "channel_session_key": "T1:C1:1.0"})
    store.put_session(session)
    adapter = SlackIngress(store, SlackBindings(store, config_path, routes=RouteTable(route_path)))

    async def admit(ts, text, actor="U2", root="1.0"):
        return await adapter.receive({"event": {"type": "message", "ts": ts, "thread_ts": root,
                                                 "channel": "C1", "user": actor, "text": text}})
    async def drain_and_text():
        await adapter.core.resume("S")
        return [json.loads(r["parts"])[0]["text"] for r in store.db.execute(
            "SELECT parts FROM deliveries ORDER BY rowid")]

    await admit("1.0", "!calibrate")
    assert "没有启用" in (await drain_and_text())[-1]
    assert not store.db.execute("SELECT 1 FROM calibration_drafts").fetchone()
    set_route(public=True, allow_member_calibration=True)
    await admit("1.1", "!calibrate")
    await admit("1.2", "C")
    assert "卡住时" in (await drain_and_text())[-1]

    store.db.close()
    store = Store(db)
    adapter = SlackIngress(store, SlackBindings(store, config_path, routes=RouteTable(route_path)))
    await admit("1.3", "!calibrate status", actor="U1")
    assert "没有已保存" in (await drain_and_text())[-1]
    await admit("1.4", "C")
    assert "可逆" in (await drain_and_text())[-1]
    await admit("1.5", "小事先给初稿")
    assert "确认" in (await drain_and_text())[-1]
    assert "users" not in profiles.load(cfg["profile_preferences_file"])
    await admit("1.6", "只说怎么继续")
    assert "最少一步" in (await drain_and_text())[-1]
    await admit("1.7", "确认")
    assert "已保存" in (await drain_and_text())[-1]
    assert set(profiles.load(cfg["profile_preferences_file"])["users"]) == {"U2"}
    await admit("1.8", "!calibrate status")
    assert "最少一步" in (await drain_and_text())[-1]
    await admit("1.9", "!calibrate")
    await admit("2.0", "!calibrate cancel")
    assert "草稿" in (await drain_and_text())[-1]
    assert "U2" in profiles.load(cfg["profile_preferences_file"])["users"]
    await admit("2.1", "!calibrate reset")
    assert "已清空" in (await drain_and_text())[-1]
    assert profiles.load(cfg["profile_preferences_file"])["users"] == {}
    await admit("2.2", "!calibrate")
    assert "交摘要" in (await drain_and_text())[-1]
    set_route(public=True)
    # No manual rebinding: regular ingress refreshes the same session and
    # Core processes the already-existing draft under the revoked flag.
    await admit("2.3", "A")
    assert "没有启用" in (await drain_and_text())[-1]
    assert "allow_member_calibration" not in store.session("S").config
    assert not store.db.execute("SELECT 1 FROM inbox WHERE kind='user' AND source_key='slack:C1:2.3'").fetchone()


@pytest.mark.asyncio
@pytest.mark.parametrize("auth_mode", ["custom", "api-key", "account"])
async def test_codex_launch_only_receives_selected_auth(tmp_path, monkeypatch, auth_mode):
    from cortex_harness import app_server

    source = tmp_path / "existing-codex-home"
    source.mkdir()
    auth_data = {"auth_mode": "chatgpt", "tokens": {"access_token": "fake-account"}}
    (source / "auth.json").write_text(json.dumps(auth_data))
    monkeypatch.setenv("CORTEX_TASK_TOKEN", "fake-task-token")
    monkeypatch.setenv("CUSTOM_API_KEY", "fake-custom-key")
    if auth_mode != "account":
        monkeypatch.setenv("OPENAI_API_KEY", "fake-openai-key")
        monkeypatch.setenv("CODEX_API_KEY", "fake-codex-key")
    else:
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        monkeypatch.delenv("CODEX_API_KEY", raising=False)
    cfg = {"codex_home": str(source), "preferred_harness": "codex", "model": "test-model"}
    if auth_mode == "custom":
        cfg.update(provider="fixture", model="fixture/test-model", custom_providers={"fixture": {
            "api_key_env": "CUSTOM_API_KEY", "base_url": "https://example.invalid/v1", "wire_api": "responses",
        }})
    starts = []
    class Server:
        def __init__(self, command, *, cwd, env):
            starts.append(command)
            auth = Path(env["CODEX_HOME"]) / "auth.json"
            assert not ({"CORTEX_TASK_TOKEN", "OPENAI_API_KEY", "CODEX_API_KEY"} & env.keys())
            assert all("fake-" not in arg for arg in command)
            if auth_mode == "custom":
                assert not auth.exists()
                assert env["CUSTOM_API_KEY"] == "fake-custom-key"
                assert 'model_provider="fixture"' in command
            else:
                assert "CUSTOM_API_KEY" not in env
                expected = ({"auth_mode": "apikey", "OPENAI_API_KEY": "fake-codex-key"}
                            if auth_mode == "api-key" else auth_data)
                assert json.loads(auth.read_text()) == expected
        async def start(self): pass
        async def initialize(self): pass
        async def close(self, **kwargs): pass
        async def request(self, method, params, **kwargs):
            assert params["model"] == "test-model"
            if method == "thread/start":
                assert params["sandbox"] == "read-only" and params["ephemeral"]
                return {"thread": {"id": "thread"}}
            return {"turn": {"id": "turn"}}
        async def next_notification(self, **kwargs):
            return {"method": "turn/completed", "params": {"threadId": "thread", "turn": {
                "id": "turn", "status": "completed", "items": [
                    {"type": "agentMessage", "text": '{"example": true}'}
                ],
            }}}
    monkeypatch.setattr(app_server, "AsyncJsonlAppServer", Server)
    assert json.loads(await build_runner(cfg)("calibration system", "{}")) == {"example": True}
    assert len(starts) == 1
    assert json.loads((source / "auth.json").read_text()) == auth_data


def test_cli_end_to_end_and_general_default(tmp_path, monkeypatch, capsys):
    data = tmp_path / "instance"
    main(["init", "--data-dir", str(data), "--api-url", "http://127.0.0.1:1", "--json"])
    config = json.loads(capsys.readouterr().out)
    path = config["profile_preferences_file"]
    assert config["policy_packs"] == ["general"]
    assert config["created_files"].count(path) == 1
    assert any("azimuthctl calibrate" in command for command in config["next_steps"])
    for locale in ("en", "zh"):
        general = render_policy_packs(["general"], locale)
        assert "gradient equivalence" not in general and "编译" not in general
        assert len(render_policy_packs(["developer"], locale)) > len(general)
    legacy = ["execution-closure", "epistemic-probing", "constraint-hierarchy", "delivery-readability"]
    from cortex.instructions.policy_packs import IDS
    assert resolve_policy_packs({"policy_packs": "default"}) == list(IDS)
    assert resolve_policy_packs({"policy_packs": "all"}) == list(IDS)
    assert resolve_policy_packs({"policy_packs": legacy}) == list(IDS)
    replies = iter(("B", "A", "A", "确认"))
    monkeypatch.setattr("builtins.input", lambda _: next(replies))
    cmd = ["calibrate", "--config", config["config_path"], "--harness", "mock"]
    main(cmd)
    output = capsys.readouterr().out
    assert "已保存" in output and "若哪条不对直接告诉我改。" in output
    assert profiles.load(path)["users"]["owner"]["audience_overlay"]["error_framing"][0]["value"] == "action_only"
    before = open(path, "rb").read()
    main(["init", "--data-dir", str(data), "--force", "--json"])
    assert open(path, "rb").read() == before
