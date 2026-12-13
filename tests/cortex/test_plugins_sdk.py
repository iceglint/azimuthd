import json
from pathlib import Path
import subprocess
from types import SimpleNamespace
import pytest

from cortex.plugins.manifest import Manifest
from cortex.plugins.registry import Registry
from cortex.plugins.projection import sync, verify
from cortex.plugins.isolation import PolicyEvaluator, is_public_or_bridge_context
from cortex.cli import main






def plugin(root, **kwargs):
    p = root / "tools" / "notes" / "plugin.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(
        json.dumps(dict(name="notes", command="notes", access="public", **kwargs))
    )
    return p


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
    private, public = ("owner", "private"), ("guest", "public")
    catalog = reg.catalog([private, public])
    assert [r["invocation"] for r in catalog["notes"]["commands"]] == ["notes search"]

    def check(cmd, args, tier):
        return reg.authorize(cmd, args, access_tier=tier, controller_id="guest")

    for cmd, args in [
        ("n", ["search"]),
        ("notes", []),
        ("notes", ["edit"]),
        ("unknown", []),
    ]:
        with pytest.raises(PermissionError, match="^Operation unavailable$"):
            check(cmd, args, "public")
    assert check("notes", ["edit"], "private").name == "notes"
    sync(tmp_path, reg.catalog([private]))
    sync(tmp_path, catalog)
    assert verify(tmp_path, catalog)
    card = tmp_path / ".cortex/plugins/notes.md"
    assert "edit" not in card.read_text()
    sync(tmp_path, {})
    assert not card.exists()


def test_scoped_and_deny_wins():
    manifest = Manifest(
        name="x",
        command="get",
        access="scoped",
        operations={"read": {"subcommand": "read", "access": "public"}},
    )
    policy = PolicyEvaluator(
        controllers={
            "granted": {"allow": ["x:read"]},
            "denied": {"allow": ["x"], "deny": ["x:read"]},
        }
    )
    registry = Registry([manifest], policy)
    assert registry.catalog([("granted", "public")])
    for identity in ("denied", "unknown"):
        assert not registry.catalog([(identity, "private")])


@pytest.mark.parametrize("doc", ["../outside", "/tmp/outside", "link"])
def test_doc_confined(tmp_path, doc):
    p = plugin(tmp_path, doc=doc)
    (p.parent / "link").symlink_to(p.parents[2] / "outside")
    (p.parents[2] / "outside").touch()
    with pytest.raises((OSError, ValueError)):
        Registry.scan(tmp_path / "tools")


def test_semi_public_and_private_grant_boundaries(tmp_path):
    private_plain = Manifest(
        name="vault",
        command="vault",
        access="private",
        allowed_controllers=("guest",),
    )
    mixed = Manifest(
        name="notes",
        command="notes",
        access="public",
        operations={
            "find": {"subcommand": "search", "access": "public"},
            "modify": {"subcommand": "edit", "access": "private"},
        },
    )
    policy = PolicyEvaluator(
        controllers={"guest": {"allow": ["vault", "notes:modify"]}}
    )
    reg = Registry([private_plain, mixed], policy)

    # semi_public is strictly non-private: private plugins and private subcommands are excluded.
    semi_cat = reg.catalog([("guest", "semi_public")])
    assert "vault" not in semi_cat
    assert [r["invocation"] for r in semi_cat["notes"]["commands"]] == ["notes search"]

    # Shared workspace intersection with semi_public must not leak private tools into projection.
    shared_cat = reg.catalog([("owner", "private"), ("guest", "semi_public")])
    assert "vault" not in shared_cat
    assert [r["invocation"] for r in shared_cat["notes"]["commands"]] == ["notes search"]
    sync(tmp_path, shared_cat)
    assert verify(tmp_path, shared_cat)
    assert "vault" not in (tmp_path / ".cortex/plugins/INDEX.md").read_text()
    assert "edit" not in (tmp_path / ".cortex/plugins/notes.md").read_text()

    # Controller grants cannot promote access="private" into public or semi_public.
    for tier in ("public", "semi_public"):
        with pytest.raises(PermissionError, match="^Operation unavailable$"):
            reg.authorize("vault", [], access_tier=tier, controller_id="guest")
        with pytest.raises(PermissionError, match="^Operation unavailable$"):
            reg.authorize("notes", ["edit"], access_tier=tier, controller_id="guest")
        assert reg.authorize("notes", ["search"], access_tier=tier, controller_id="guest").name == "notes"

    # Private tier retains full access.
    assert reg.authorize("vault", [], access_tier="private", controller_id="guest").name == "vault"
    assert reg.authorize("notes", ["edit"], access_tier="private", controller_id="guest").name == "notes"


def test_bridge_and_cli(tmp_path, capsys):
    assert not is_public_or_bridge_context({})
    assert is_public_or_bridge_context({"CORTEX_PUBLIC_SESSION": "1"})
    assert is_public_or_bridge_context({"CORTEX_SEMI_PUBLIC_SESSION": "1"})
    assert is_public_or_bridge_context({"CORTEX_PLUGIN_WORKSPACE": "work"})
    plugin(tmp_path)
    flags = [
        "--workspace",
        str(tmp_path),
        "--plugins-dir",
        str(tmp_path / "tools"),
        "--controller-id",
        "guest",
        "--access-tier",
        "public",
        "--json",
    ]
    for action in ("list", "sync", "verify"):
        main(["plugins", action, *flags])
    assert "verified" in capsys.readouterr().out
    assert verify(
        tmp_path, Registry.scan(tmp_path / "tools").catalog([("guest", "public")])
    )
