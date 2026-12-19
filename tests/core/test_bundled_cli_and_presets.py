"""Portable fixtures also exercise installed console entry points from a clean wheel."""
import ast
from dataclasses import replace
from pathlib import Path
import json
import os
import shutil
import sqlite3
import subprocess
import sys

import pytest

from azimuthd.core.authority.grant import GrantContext, Principal, compile_grant
from azimuthd.core.capabilities.plugins.plugin_support import manifest_inventory
from azimuthd.core.edge.ports.contracts import Part, Session, Target, TurnResult
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.capabilities.plugins.plugins.registry import Registry
from azimuthd.plugins.preferences.profiles import for_channel, resolve_announce_tool_reuse
from azimuthd.core.host.composition.ledger import Store


TOOLS = {"code-view", "data-peek", "run-compact", "ro-sql", "safe-rm",
         "doc-view", "trace-view", "trace-search", "markdown-images"}


@pytest.fixture
def command(tmp_path):
    root = Path(__file__).resolve().parents[2]
    scripts = os.environ.get("AZIMUTH_WHEEL_BIN")
    home = tmp_path / "home"
    home.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("CORTEX_", "AZIMUTH_", "TRACE_", "XDG_", "AGY_", "DSH_", "CODEX_", "CLAUDE_"))}
    env.update(HOME=str(home), TMPDIR=str(scratch), CORTEX_DATA_DIR=str(tmp_path / "state"),
               CODEX_HOME=str(home / ".codex"), DSH_HOME=str(home / ".dsh"),
               CLAUDE_CONFIG_DIR=str(home / ".claude"), PYTHONPATH=str(root / "src"))
    if scripts:
        env.pop("PYTHONPATH")
        env["PATH"] = f"{scripts}:{env['PATH']}"

    def run(name, *args, status=0, extra=None):
        if scripts:
            cmd = [str(Path(scripts) / name)]
        elif name == "azimuth-history":
            cmd = [sys.executable, "-m", "azimuthd.tools.history.cli"]
        elif name == "azimuthctl":
            cmd = [sys.executable, "-m", "azimuthd.core.host.lifecycle.cli"]
        else:
            symbol = name.removeprefix('azimuth-').replace('-', '_')
            package = 'azimuthd.tools.process.entrypoints' if name.startswith('azimuth-') else 'azimuthd._legacy'
            cmd = [sys.executable, "-c", f"from {package} import {symbol}; raise SystemExit({symbol}())"]
        # Bound hangs, not cold controller import speed on a shared test host.
        result = subprocess.run([*cmd, *map(str, args)], cwd=tmp_path, capture_output=True,
                                env={**env, **(extra or {})}, text=True, timeout=60 if name == "azimuthctl" else 15)
        assert result.returncode == status, (name, args, result.returncode, result.stdout, result.stderr)
        return result.stdout + result.stderr

    return run


def _grant(access, actor="slack:guest", *, exposure=None, plugins_dir=None):
    inventory = manifest_inventory()
    names = set(inventory["plugins"])
    if plugins_dir:
        registry = Registry.scan(plugins_dir, include_bundled=False)
        names.update(form.selector for plugin in registry.manifests for form in registry.forms(plugin))
    context = GrantContext(route={"access": access, "exposure": exposure or {}},
                           plugins=frozenset(names), public_plugins=frozenset(inventory["public_plugins"]))
    return compile_grant(Principal(actor), "slack:CEXAMPLE", access, context)


def test_default_catalog_and_no_reverse_dependency():
    import azimuthd.tools as azimuthd_tools

    registry = Registry.scan()
    assert set(registry.catalog([_grant("private", "owner")])) == TOOLS
    for access in ("semi_public", "public"):
        catalog = registry.catalog([_grant(access)])
        assert set(catalog) == {"markdown-images"}
        assert sorted(v["invocation"] for v in catalog["markdown-images"]["commands"]) == [
            "azimuth-md-render health", "azimuth-md-render render", "md-render health", "md-render render",
        ]
    for file in Path(azimuthd_tools.__file__).parent.glob("*.py"):
        for node in ast.walk(ast.parse(file.read_text())):
            imported = ([n.name for n in node.names] if isinstance(node, ast.Import)
                        else [node.module] if isinstance(node, ast.ImportFrom) and not node.level else [])
            assert not any((name or "").split(".")[0].startswith("cortex") for name in imported), file


def test_plugin_cli_projection(tmp_path, command):
    assert set(json.loads(command("azimuthctl", "plugins", "list", "--json"))) == TOOLS
    assert json.loads(command("azimuthctl", "plugins", "list", "--no-bundled", "--json")) == {}
    src = tmp_path / "custom" / "example"
    src.mkdir(parents=True)
    (src / "plugin.json").write_text(json.dumps({"name":"example","command":"example","access":"public"}))
    options = ("--plugins-dir", src.parent)
    assert set(json.loads(command("azimuthctl", "plugins", "list", *options, "--json"))) == TOOLS | {"example"}
    grant = _grant("private", "owner", exposure={"plugins": {"remove": ["trace-view"]}}, plugins_dir=src.parent)
    grant_file = tmp_path / "projection.json"
    grant_file.write_text(json.dumps(grant.to_dict()))
    options += ("--grant-file", grant_file, "--workspace", tmp_path)
    command("azimuthctl", "plugins", "sync", *options)
    index = (tmp_path / ".cortex/plugins/INDEX.md").read_text()
    assert "trace-view" not in index and "example" in index and "trace-search" in index
    assert json.loads(command("azimuthctl", "plugins", "verify", *options, "--json"))["verified"]


def test_six_local_cli(tmp_path, command):
    file = tmp_path / "sample.py"
    file.write_text("def greeting():\n    return 'hello'\n")
    assert "greeting" in command("code-view", "outline", file)
    assert "return 'hello'" in command("azimuth-code-view", "sym", file, "greeting")
    rows = tmp_path / "rows.jsonl"
    rows.write_text('{"tag":"alpha","n":1}\n{"tag":"beta","n":2}\n')
    assert "tag" in command("data-peek", "schema", rows)
    logfile = tmp_path / "full.log"
    assert "exit_code=0" in command("run-compact", "--log", logfile, "--", sys.executable, "-c", "print('complete log')")
    assert logfile.read_text() == "complete log\n"
    notes = tmp_path / "notes.md"
    notes.write_text("# Heading\n\nA readable note.\n")
    assert "A readable note." in command("doc-view", "read", notes, "--section", "Heading")
    if os.environ.get("AZIMUTH_WHEEL_BIN"):
        pdf = tmp_path / "optional.pdf"
        pdf.touch()
        assert "azimuthd[docs]" in command("doc-view", "outline", pdf, status=1)
        for name in TOOLS:
            alias = "azimuth-md-render" if name == "markdown-images" else "azimuth-" + name
            assert "usage:" in command(alias, "--help")
    from azimuthd.harnesses.common.common import task_environment
    public_env = {}
    task_environment({"turn_grant": _grant("public").to_dict()}, public_env)
    assert "Operation unavailable" in command("ro-sql", "--help", status=1,
                                              extra={"AZIMUTH_HOST_OPS": public_env["AZIMUTH_HOST_OPS"]})
    scratch = tmp_path / "data-workspace"
    scratch.mkdir()
    database = scratch / "fixture.sqlite3"
    with sqlite3.connect(database) as conn:
        conn.execute("CREATE TABLE example (n INTEGER)")
        conn.execute("INSERT INTO example VALUES (42)")
    assert "42" in command("ro-sql", database, "SELECT n FROM example")
    assert "CREATE TABLE" in command("ro-sql", database, "--schema")
    denied = command("ro-sql", database, "DELETE FROM example", status=1)
    assert "not authorized" in denied
    marker = scratch / "remove-me.log"
    marker.write_text("temporary")
    command("safe-rm", "--workspace", tmp_path, "--dry-run", marker)
    assert marker.is_file()
    command("safe-rm", "--workspace", tmp_path, marker)
    assert not marker.exists()
    git = scratch / ".git"
    git.mkdir()
    link = scratch / "link"
    link.symlink_to(notes)
    for path in (file, database, git, link):
        assert "refused" in command("safe-rm", "--workspace", tmp_path, path, status=2)
    assert file.exists() and database.exists() and git.exists() and notes.exists()


def test_optional_pdf_read_and_render(tmp_path, command):
    if os.environ.get("AZIMUTH_WHEEL_BIN"):
        pytest.skip("base wheel without the PDF extra is covered by the missing-dependency check")
    pymupdf = pytest.importorskip("pymupdf")
    fixture = tmp_path / "sample.pdf"
    with pymupdf.open() as pdf:
        pdf.new_page().insert_text((50, 50), "First portable page")
        pdf.new_page().insert_text((50, 50), "Second portable page")
        pdf.save(fixture)
    output = command("doc-view", "read", fixture, "--pages", "2")
    assert "Second portable page" in output and "First portable page" not in output
    png = tmp_path / "page.png"
    command("doc-view", "render", fixture, "--page", "1", "-o", png)
    assert png.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")


def _rows(rows):
    return "".join(json.dumps(item) + "\n" for item in rows)


def _record_turn(core, workspace, sid, engine, native, token, access="private"):
    core.put_session(Session(sid, Target("slack", "CEXAMPLE", thread=f"{len(sid)}.001"),
                             str(workspace), engine, native, {"access": access}))
    item = core.ingest(sid, "slack:CEXAMPLE:1700000000.000001",
                       (Part("text", text=f"{token} question"),), actor="test-human")
    box = core.take_box(sid)
    core.consumed(box.turn_id, (item,))
    delivery = Egress(core).finish(box.turn_id, TurnResult(
        (Part("text", text=f"{token} answer"),), native_session_id=native))
    core.set_delivery(delivery, "delivered")


def test_trace_replay_and_search_four_formats(tmp_path, command):
    state = tmp_path / "state"
    state.mkdir()
    home = tmp_path / "home"
    stamp = "2026-01-01T12:00:00Z"
    base = "00000000-0000-4000-8000-00000000000"
    contents = {}
    codex, agy, dsh, claude = (base + str(i) for i in range(1, 5))
    contents["codex"] = (codex, home / f".codex/sessions/2026/01/rollout-{codex}.jsonl", [
        {"type":"session_meta","timestamp":stamp,"payload":{"id":codex,"cwd":str(tmp_path)}},
        *[{"type":"response_item","timestamp":stamp,"payload":{"type":"message","role":role,
           "content":[{"type":"input_text" if role == "user" else "output_text","text":f"needlec0dex {role}"}]}}
          for role in ("user","assistant")],
    ])
    contents["agy"] = (agy, home / f".gemini/antigravity-cli/brain/{agy}/.system_generated/logs/transcript.jsonl", [
        {"type":name,"created_at":stamp,"step_index":i,"content":f"needleantigravity {name}"}
        for i,name in enumerate(("USER_INPUT","PLANNER_RESPONSE"),1)
    ])
    if shutil.which("zstd"):
        contents["dsh"] = (dsh, home / f".dsh/sessions/project/{dsh}/session.v4.jsonl.zstd", [
            {"type":"session","id":dsh,"cwd":str(tmp_path)},
            *[{"type":f"{role}/message","timestamp":stamp,"data":{"step":i,
                "message":{"content":[{"type":"text","text":f"needledeepseek {role}"}]}}}
              for i,role in enumerate(("user","assistant"),1)],
        ])
    contents["claude"] = (claude, home / f".claude/projects/project/{claude}.jsonl", [
        {"type":role,"uuid":str(i),"sessionId":claude,"cwd":str(tmp_path),"timestamp":stamp,
         "message":{"role":role,"content":[{"type":"text","text":f"needleclaude {role}"}]}}
        for i,role in enumerate(("user","assistant"),1)
    ])
    tokens = {"codex":"needlec0dex","agy":"needleantigravity","dsh":"needledeepseek","claude":"needleclaude"}
    core = Store(state / "core.sqlite3")
    for engine, (native, file, rows) in contents.items():
        _record_turn(core, tmp_path, "test-" + engine, engine, native, tokens[engine])
        file.parent.mkdir(parents=True)
        if engine == "dsh":
            file.write_bytes(subprocess.check_output(["zstd", "-q", "-c"], input=_rows(rows).encode()))
        else:
            file.write_text(_rows(rows))
    core.close()
    command("azimuth-history", "project", "--backfill")
    for engine in contents:
        assert tokens[engine] in command("trace-view", "--session", "test-" + engine, "--preset", "io", "--turn", "1")
    assert "test-codex" in command("trace-view", "--channel", "CEXAMPLE", "--list")
    assert "needle" in command("trace-view", "--channel", "CEXAMPLE", "--prev", "--preset", "io")
    result = json.loads(command("azimuth-history","import","--source","all"))
    assert result["managed_skipped"] >= len(contents)
    assert (state / "history/qa.sqlite3").is_file()
    for engine in contents:
        hits = json.loads(command("trace-search", "query", tokens[engine], "--engine", engine, "--json"))
        assert hits["hits"], (engine, hits)
    assert tokens["codex"] in command("trace-search", "threads", tokens["codex"], "--expand")


def test_dream_presets_offline_and_private(tmp_path, command):
    state = tmp_path / "state"
    workspace = tmp_path / "workspace"
    cfg = state / "dreaming.json"
    options = ("--config", cfg, "--json")
    api = "http://127.0.0.1:1"
    preview = json.loads(command("azimuthctl", "init", "--workspace", workspace, "--enable-dreaming",
                                 "--dream-preset", "starter", "--api-url", api, "--dry-run", "--json"))
    assert preview["created_files"] == [] and not state.exists() and not workspace.exists()
    command("azimuthctl", "init", "--workspace", workspace, "--enable-dreaming",
            "--dream-preset", "starter", "--api-url", api)
    doctor = json.loads(command("azimuthctl", "doctor", "--config", state / "config.json", "--json"))
    assert next(c for c in doctor["checks"] if c["id"] == "plugin_projection")["status"] == "pass"
    assert not (state / "core.sqlite3").exists()
    catalog = json.loads(command("azimuthctl", "dream", "presets", "--json"))
    assert len(catalog["presets"]) == 5
    configured = json.loads(cfg.read_text())["jobs"]
    assert [j["id"] for j in configured] == catalog["starter"]
    assert all(not ({"target","api_url"} & j.keys()) for j in configured)
    assert json.loads(command("azimuthctl", "dream", "plan", "session-digest", *options))["reason"] == "no_delta"
    assert json.loads(command("azimuthctl", "dream", "plan", "workspace-tidy", *options))["reason"] == "no_delta"
    subprocess.run(["git", "init", "-q", workspace], check=True)
    (workspace / "README.md").write_text("# Project\n")
    subprocess.run(["git", "-C", workspace, "add", "README.md"], check=True)
    subprocess.run(["git", "-C", workspace, "-c", "user.email=test@example.test",
                    "-c", "user.name=Example", "commit", "-qm", "Initial"], check=True)
    (state / "group-history.jsonl").write_text('{"text":"group sample"}\n')
    core = Store(state / "core.sqlite3")
    _record_turn(core, workspace, "private", "mock", "a", "private")
    _record_turn(core, workspace, "untrusted-public", "mock", "b", "public", access="public")
    _record_turn(core, workspace, "untrusted-semi", "mock", "c", "semi", access="semi_public")
    core.close()
    for job in catalog["starter"]:
        assert json.loads(command("azimuthctl", "dream", "plan", job, *options))["count"] == 1
        result = json.loads(command("azimuthctl", "dream", "run", job, *options, "--dry-run"))
        assert result["status"] == "dry_run" and len(result["request"]["items"]) == 1
        if job in {"session-digest","preference-grooming"}:
            assert result["request"]["items"][0]["session_id"] == "private"
    output = state / "opt-in.json"
    args = ("dream", "init", "--preset", "tool-reuse-harvest", "--output", output)
    assert not json.loads(command("azimuthctl", *args, "--json"))["scheduled"]
    command("azimuthctl", *args, status=1)
    assert json.loads(command("azimuthctl", "dream", "run", "tool-reuse-harvest", "--config", output,
                              "--dry-run", "--json"))["status"] == "dry_run"
    assert not list((state / ".dream-state").rglob("*.json"))  # no cursor/receipt from preview


def _rule(value, when="default", status="stated"):
    return {"when":when,"status":status,"value":value,"behavior":"fixture"}


def test_announce_precedence_and_audience_fallback(tmp_path):
    channel, actor = "CEXAMPLE", "speaker"
    overlay = {"explanation_intent":[_rule("technical_detail")],
               "error_framing":[_rule("raw_diagnostic")],
               "technical_foundation":[_rule("unknown",status="inferred")]}
    user = {"audience_overlay":overlay}
    profile = {"name":"Example","aliases":[],"tags":[]}
    snap = {"schema_version":1,"revision":1,"team_id":"test","owner_user_id":"owner",
            "global":[],"profiles":{channel:profile},"users":{actor:user},"tags":{},"channels":{}}
    prefs = tmp_path / "profile-preferences.json"
    cfg = {"profile_preferences_file":str(prefs),"team_id":"test","owner_user_id":"owner"}

    def check(**extra):
        prefs.write_text(json.dumps(snap))
        return for_channel({**cfg, **extra}, channel, actor=actor)["announce_tool_reuse"]
    assert check()
    assert not resolve_announce_tool_reuse({})
    assert not for_channel(cfg, channel, actor="somebody-else")["announce_tool_reuse"]
    for key, bad in (
        ("technical_foundation",[_rule("low")]),
        ("technical_foundation",[_rule("high"),_rule("low",when="engineering")]),
        ("explanation_intent",[_rule("action_only")]),
        ("explanation_intent",[_rule("technical_detail",when="engineering")]),
        ("explanation_intent",[_rule("technical_detail"),_rule("action_only",when="operations")]),
        ("error_framing",[_rule("raw_diagnostic",status="inferred")]),
        ("error_framing",[_rule("friendly")]),
        ("ambiguous_domain_fallback",None),
    ):
        saved = user["audience_overlay"]
        user["audience_overlay"] = {**overlay, key:bad}
        assert not check(), (key,bad)
        user["audience_overlay"] = saved
    overlay["announce_tool_reuse"] = False
    assert not check()  # exported bool takes precedence over the fallback
    user["announce_tool_reuse"] = True
    assert check()
    profile["announce_tool_reuse"] = False
    assert not check()
    assert check(announce_tool_reuse=True)
    assert not check(access="public", announce_tool_reuse=True)
    assert not check(access="semi_public", announce_tool_reuse=True)
    assert not check(announce_tool_reuse="true")
    profile["announce_tool_reuse"] = True
    assert not check(announce_tool_reuse=False)


def test_private_new_session_discovers_previous_tool_without_host_guide(tmp_path):
    from azimuthd.core.capabilities.plugins.plugins.projection import sync
    from azimuthd.core.cognition.projection.prompts import build_plan_sync
    from azimuthd.core.runtime.turns.tool_reuse_guard import merge_gate_continuation

    grant = _grant("private", "owner")
    session = Session("new", Target("slack", "CEXAMPLE"), str(tmp_path), "codex", None,
                      {"infrastructure_guide": str(tmp_path / "absent"), "turn_grant": grant.to_dict()})
    sync(tmp_path, Registry.scan().catalog([grant]))
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    existing = bin_dir / "summarize-metrics"
    existing.write_text("#!/bin/sh\n# 用途：Summarize the latest metrics\n")
    existing.chmod(0o755)
    plan = build_plan_sync(session)
    assert plan.get("plugin_index_hint").included
    assert str(existing) in plan.get("infrastructure_workspace").text
    orig = TurnResult((Part("text", " one\n\n\n"), Part("markdown", "**two** ")))
    follow = TurnResult((Part("markdown", f"[[cortex:append-note]]\n{existing}"),
                         Part("diff", text="secret patch")), native_session_id="new-native")
    merged, _ = merge_gate_continuation(orig, follow, announce_in_reply=False)
    assert merged == replace(orig, native_session_id="new-native")


@pytest.mark.parametrize("source", ["alias", "data_dir", "state_dir", "local_config"])
def test_safe_rm_protects_resolved_state(tmp_path, command, source):
    state = tmp_path / "scratch/state"
    scratch = state / "tmp"
    scratch.mkdir(parents=True)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    env = {"CORTEX_DATA_DIR": ""}
    if source == "alias":
        env["CORTEX_STATE_DIR"] = str(state)
    elif source == "local_config":
        file = tmp_path / "cortex-data/config.json"
        file.parent.mkdir()
        file.write_text(json.dumps({"data_dir":"../scratch/state"}))
    else:
        file = tmp_path / "config.json"
        file.write_text(json.dumps({source:"scratch/state"}))
        env["CORTEX_CONFIG"] = str(file)
    regular = state / "settings.txt"
    temporary = scratch / "session.txt"
    regular.write_text("retain")
    temporary.write_text("remove")
    options = ("--workspace", workspace)
    assert "refused" in command("safe-rm", *options, regular, extra=env, status=2)
    assert regular.read_text() == "retain"
    command("safe-rm", *options, "--dry-run", temporary, extra=env)
    assert sorted(p.name for p in scratch.iterdir()) == ["session.txt"]
    command("safe-rm", *options, temporary, extra=env)
    assert not list(scratch.iterdir())


@pytest.mark.parametrize("config", ["{broken", '{"data_dir": []}', None])
def test_safe_rm_invalid_config_refuses_before_mutation(tmp_path, command, config):
    target = tmp_path / "scratch/temporary.txt"
    target.write_text("keep on config error")
    file = tmp_path / "invalid.json"
    if config is not None:
        file.write_text(config)
    assert "refused" in command("safe-rm", "--workspace", tmp_path, target, status=2,
                                extra={"CORTEX_CONFIG": str(file)})
    assert list(target.parent.iterdir()) == [target]


@pytest.mark.parametrize("replacement", ["sqlite", "symlink"])
def test_safe_rm_revalidates_replacement_after_rename(tmp_path, monkeypatch, capsys, replacement):
    # This test hooks the exact rename syscall in the source implementation;
    # the CLI subprocess cases above run against the installed wheel as well.
    from azimuthd.tools.process import safe_rm

    monkeypatch.delenv("CORTEX_CONFIG", raising=False)
    monkeypatch.setenv("CORTEX_DATA_DIR", str(tmp_path / "state"))
    scratch = tmp_path / "data-workspace"
    scratch.mkdir()
    target = scratch / "victim.txt"
    target.write_text("ordinary scratch")
    protected = scratch / "replacement"
    if replacement == "sqlite":
        with sqlite3.connect(protected) as db:
            db.execute("CREATE TABLE preserved (v)")
            db.execute("INSERT INTO preserved VALUES (42)")
    else:
        link_target = tmp_path / "outside.txt"
        link_target.write_text("retain")
        protected.symlink_to(link_target)

    rename = os.rename

    def swap_before_rename(src, dst, *, src_dir_fd=None, dst_dir_fd=None):
        if src == target.name:
            rename(target, scratch / "initial")
            rename(protected, target)
        return rename(src, dst, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

    monkeypatch.setattr(safe_rm.os, "rename", swap_before_rename)
    assert safe_rm.main(["--workspace", str(tmp_path), str(target)]) == 2
    assert "retained" in capsys.readouterr().err
    stage, = scratch.glob(".safe-rm-*")
    assert stage.stat().st_mode & 0o777 == 0o700
    saved = stage / target.name
    if replacement == "sqlite":
        with sqlite3.connect(saved) as db:
            assert db.execute("SELECT v FROM preserved").fetchone() == (42,)
    else:
        assert saved.is_symlink() and saved.resolve().read_text() == "retain"


def test_safe_rm_recursive_keeps_link_target_and_cleans_staging(tmp_path, command):
    scratch = tmp_path / "data-workspace"
    nested = scratch / "tree/nested"
    nested.mkdir(parents=True)
    keep = tmp_path / "outside.txt"
    keep.write_text("retain")
    (nested / "note.txt").write_text("temporary")
    (nested / "link").symlink_to(keep)
    command("safe-rm", "--workspace", tmp_path, "--recursive", nested.parent)
    assert not list(scratch.iterdir())
    assert keep.read_text() == "retain"
