import json

import pytest

from azimuthd.core.authority.grant import GrantContext, Principal, compile_grant
from azimuthd.core.capabilities.plugins.plugins.manifest import Manifest
from azimuthd.core.capabilities.plugins.plugins.registry import Registry
from azimuthd.core.capabilities.plugins.plugins.projection import sync, verify
from azimuthd.core.host.lifecycle.cli import main


def plugin(root, **kwargs):
    p = root / "tools" / "notes" / "plugin.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(dict(name="notes", command="notes", access="public", **kwargs)))
    return p


def compiled(audience, *, plugins, public=(), exposure=None, actor="owner", route_plugins=()):
    route = {"access": audience}
    if exposure is not None:
        route["exposure"] = exposure
    return compile_grant(
        Principal(actor, verified=True), "slack:fixture", audience,
        GrantContext(route=route, plugins=frozenset(plugins), public_plugins=frozenset(public),
                     route_plugins=frozenset(route_plugins)),
    )


def test_intersection_and_runtime_authorization(tmp_path):
    plugin(
        tmp_path,
        aliases=["n"],
        operations={
            "find": {"subcommand": "search", "access": "public"},
            "modify": {"subcommand": "edit", "access": "private"},
        },
    )
    reg = Registry.scan(tmp_path / "tools")
    plugins = {"notes:find", "notes:modify"}
    private = compiled("private", plugins=plugins)
    public = compiled("public", plugins=plugins, public={"notes:find"})
    catalog = reg.catalog([private, public])
    assert [r["invocation"] for r in catalog["notes"]["commands"]] == ["notes search", "n search"]

    # Aliases are normalized to the exact same authorized operation.
    assert reg.authorize("n", ["search"], grant=public).name == "notes"
    for cmd, args in [("n", ["edit"]), ("notes", []), ("notes", ["edit"]), ("unknown", [])]:
        with pytest.raises(PermissionError, match="^Operation unavailable$"):
            reg.authorize(cmd, args, grant=public)
    assert reg.authorize("notes", ["edit"], grant=private).name == "notes"
    sync(tmp_path, reg.catalog([private]))
    sync(tmp_path, catalog)
    assert verify(tmp_path, catalog)
    card = tmp_path / ".cortex/plugins/notes.md"
    assert "edit" not in card.read_text()
    sync(tmp_path, {})
    assert not card.exists()


def test_scoped_exact_operation_and_removal_wins():
    manifest = Manifest(
        name="x", command="get", access="scoped",
        operations={"read": {"subcommand": "read", "access": "public"}},
    )
    registry = Registry([manifest])
    inventory = dict(plugins={"x:read"}, route_plugins={"x:read"})
    granted = compiled("public", **inventory, exposure={"plugins": ["x:read"]})
    parent_only = compiled("public", **inventory, exposure={"plugins": ["x"]})
    default = compiled("public", **inventory)
    removed = compiled("private", **inventory, exposure={"plugins": {"remove": ["x:read"]}})
    assert registry.authorize("get", ["read"], grant=granted)
    for grant in (parent_only, default, removed):
        assert not registry.catalog([grant])
        with pytest.raises(PermissionError, match="Operation unavailable"):
            registry.authorize("get", ["read"], grant=grant)


@pytest.mark.parametrize("doc", ["../outside", "/tmp/outside", "link"])
def test_doc_confined(tmp_path, doc):
    p = plugin(tmp_path, doc=doc)
    (p.parent / "link").symlink_to(p.parents[2] / "outside")
    (p.parents[2] / "outside").touch()
    with pytest.raises((OSError, ValueError)):
        Registry.scan(tmp_path / "tools")


def test_semi_public_and_private_grant_boundaries(tmp_path):
    private_plain = Manifest(name="vault", command="vault", access="private")
    mixed = Manifest(
        name="notes", command="notes", access="public",
        operations={
            "find": {"subcommand": "search", "access": "public"},
            "modify": {"subcommand": "edit", "access": "private"},
        },
    )
    reg = Registry([private_plain, mixed])
    inventory = dict(plugins={"vault", "notes:find", "notes:modify"}, public={"notes:find"})
    private = compiled("private", **inventory)
    semi_member = compiled("semi_public", **inventory, actor="slack:member")
    semi_owner = compiled("semi_public", **inventory)
    public = compiled("public", **inventory)
    semi_cat = reg.catalog([semi_member])
    assert "vault" not in semi_cat
    assert [r["invocation"] for r in semi_cat["notes"]["commands"]] == ["notes search"]

    shared_cat = reg.catalog([private, semi_member])
    assert shared_cat == semi_cat
    sync(tmp_path, shared_cat)
    assert verify(tmp_path, shared_cat)
    assert "vault" not in (tmp_path / ".cortex/plugins/INDEX.md").read_text()
    assert "edit" not in (tmp_path / ".cortex/plugins/notes.md").read_text()

    for grant in (public, semi_member):
        with pytest.raises(PermissionError, match="^Operation unavailable$"):
            reg.authorize("vault", [], grant=grant)
        with pytest.raises(PermissionError, match="^Operation unavailable$"):
            reg.authorize("notes", ["edit"], grant=grant)
        assert reg.authorize("notes", ["search"], grant=grant).name == "notes"

    for grant in (private, semi_owner):
        assert reg.authorize("vault", [], grant=grant).name == "vault"
        assert reg.authorize("notes", ["edit"], grant=grant).name == "notes"


def test_cli_standalone_and_compiled_card_projection(tmp_path, capsys, monkeypatch):
    for key in ("AZIMUTH_TASK_API_URL", "AZIMUTH_TASK_TOKEN", "AZIMUTH_SESSION_ID"):
        monkeypatch.delenv(key, raising=False)
    plugin(tmp_path)
    tools = str(tmp_path / "tools")
    main(["plugins", "list", "--plugins-dir", tools, "--json"])
    assert "notes" in json.loads(capsys.readouterr().out)
    grant = compiled("public", plugins={"notes"}, public={"notes"})
    grant_file = tmp_path / "shared.json"
    grant_file.write_text(json.dumps(grant.to_dict()))
    args = ["--plugins-dir", tools, "--workspace", str(tmp_path), "--grant-file", str(grant_file), "--json"]
    for action in ("list", "sync", "verify"):
        main(["plugins", action, *args])
    assert "verified" in capsys.readouterr().out
    assert verify(tmp_path, Registry.scan(tools).catalog([grant]))

    # A bridge's working directory has no authority to repair a missing token.
    monkeypatch.setenv("AZIMUTH_PLUGIN_WORKSPACE", str(tmp_path))
    monkeypatch.setenv("AZIMUTH_SESSION_ID", "previous-session")
    with pytest.raises(SystemExit) as exc:
        main(["plugins", "list", "--plugins-dir", tools, "--json"])
    assert exc.value.code


def test_semi_public_workspace_grants_retain_explicit_route_exceptions(tmp_path):
    from azimuthd.core.capabilities.plugins.plugins.projection import cards
    from azimuthd.core.host.lifecycle.plugin_cli import workspace_grants
    from azimuthd.core.policy.routes.routes import validate_routes_payload

    ws_semi = tmp_path / "ws_semi"
    ws_pub = tmp_path / "ws_pub"
    ws_default = tmp_path / "ws_default"
    for path in (ws_semi, ws_pub, ws_default):
        path.mkdir()
    plugins_dir = tmp_path / "core_plugins"
    for name, access in (("pub-tool", "public"), ("priv-tool", "private"), ("semi-exc", "scoped")):
        pdir = plugins_dir / name
        pdir.mkdir(parents=True)
        (pdir / "plugin.json").write_text(json.dumps({"name": name, "command": name, "access": access}))

    reg = Registry.scan(plugins_dir, include_bundled=False)
    routes_doc = {
        "schema_version": 2,
        "defaults": {"workspace": str(ws_default)},
        "platforms": {
            "qq": {
                "owner_user_id": "10001",
                "groups": {
                    "88888": {
                        "access": "semi_public",
                        "workspace": str(ws_semi),
                        "enabled": True,
                        "exposure": {"plugins": {"add": ["semi-exc"]}},
                    },
                    "77777": {
                        "access": "public",
                        "workspace": str(ws_pub),
                        "enabled": True,
                        "exposure": {"plugins": {"add": ["semi-exc"]}},
                    },
                },
            },
        },
    }
    norm = validate_routes_payload(routes_doc, root={"qq_owner_user_id": "10001"})
    semi_cards = sorted(cards(reg.catalog(workspace_grants(reg, norm, ws_semi, base=tmp_path))).keys())
    pub_cards = sorted(cards(reg.catalog(workspace_grants(reg, norm, ws_pub, base=tmp_path))).keys())
    assert semi_cards == ["INDEX.md", "pub-tool.md", "semi-exc.md"]
    assert pub_cards == ["INDEX.md", "pub-tool.md"]
    assert "priv-tool.md" not in semi_cards and "priv-tool.md" not in pub_cards
