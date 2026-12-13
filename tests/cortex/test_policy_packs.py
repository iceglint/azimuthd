from pathlib import Path

import pytest

from cortex.instructions.policy_packs import (
    inherited_selection,
    list_policy_packs,
    resolve_policy_packs,
    render_policy_packs,
)
from cortex_plugins.preferences import profiles
from cortex.prompts import build_plan_sync
from cortex.contracts import Session, Target
from cortex.instruction_admission import validate_manifest_path


def test_pack_admission_manifest_for_distribution():
    root = Path(__file__).resolve().parents[2] / "src/cortex/instructions/packs"
    assert validate_manifest_path(root, root / "admission.json")["status"] == "valid"


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ({}, []),
        ({"engineering_methodology": True}, ["engineering-playbook"]),
        ({"engineering_methodology": True, "policy_packs": "none"}, []),
        ({"policy_packs": ["delivery-readability"]}, ["delivery-readability"]),
    ],
)
def test_selection(config, expected):
    assert resolve_policy_packs(config) == expected


def test_default_and_overrides():
    packs = list_policy_packs()
    assert resolve_policy_packs({"policy_packs": "default"}) == [
        p.id for p in packs if p.default_enabled
    ]
    assert set(resolve_policy_packs({"policy_packs": "all"})) == {p.id for p in packs if p.default_enabled}
    ids = resolve_policy_packs(
        {
            "policy_packs": {
                "disable": ["constraint-hierarchy"],
                "enable": ["engineering-playbook"],
            }
        }
    )
    assert "constraint-hierarchy" not in ids and "engineering-playbook" in ids
    for p in packs:
        assert render_policy_packs([p.id]) == p.content
        zh = render_policy_packs([p.id], locale="zh")
        assert zh and zh != p.content
        assert "slack://" not in p.content and "slack://" not in zh


@pytest.mark.parametrize("value", ["bad", {"oops": []}, ["bad"], 1])
def test_invalid(value):
    with pytest.raises(ValueError):
        resolve_policy_packs({"policy_packs": value})


@pytest.mark.parametrize(("locale", "opening", "safeguards"), [
    ("en", "Evaluate safeguards, cutoffs and savings by end-to-end expected cost to real completion",
     (
         "over destructive auto-cleanup triggered by transient control-plane faults or recoverable local errors.",
         "Pre-run time estimates and review-exemption heuristics are intake guides, never runtime kill switches: "
         "never wrap progressing workloads in wall-clock timeouts or read a taskbook time estimate as authority "
         "for destructive mid-run termination.",
         "Design volatile remote jobs for anytime preemption (per-unit atomic persistence inside synced output "
         "roots with incremental sync) so reclamation never discards completed units; never delete "
         "unconfirmed-artifact recovery disks without salvage, and escalate mid-run aborts of healthy jobs or "
         "abandonment of unconfirmed disks to the coordinator or owner.",
     )),
    ("zh", "评估防损、截断与节省措施须按“直至真实交付完成”的端到端总期望核算",
     ("不以破坏性自动清理一刀切毁态。",)),
])
def test_constraint_hierarchy_safeguards_are_in_rendered_plan(tmp_path, locale, opening, safeguards):
    session = Session("sample", Target("slack", "C1"), str(tmp_path), config={
        "policy_packs": ["constraint-hierarchy"], "policy_pack_locale": locale,
    })
    plan = build_plan_sync(session, generation="worktree")
    pack_text = plan.get("policy_packs").text
    assert pack_text in plan.render_context()
    [paragraph] = [line for line in pack_text.splitlines() if line.startswith(opening)]
    for safeguard in safeguards:
        assert safeguard in paragraph
    assert paragraph.endswith(safeguards[-1])


def test_inherited_selection_and_audience_boundaries(tmp_path):
    assert inherited_selection([{"scope": "channel", "blocks": [{"id": "policy-pack-selection", "text": "zh: execution-closure"}]}]) == ("en", [])
    assert inherited_selection([{"scope": "global", "blocks": [{"id": "policy-pack-selection", "text": "zh: execution-closure delivery-readability"}]}]) == (
        "zh",
        ["execution-closure", "delivery-readability"],
    )
    with pytest.raises(ValueError):
        inherited_selection([{"scope": "global", "blocks": [{"id": "policy-pack-selection", "text": "fr: execution-closure"}]}])
    with pytest.raises(ValueError):
        render_policy_packs(["execution-closure"], locale="fr")

    prefs_path = tmp_path / "profile-preferences.json"
    data = {
        "schema_version": 1,
        "revision": 1,
        "team_id": "T1",
        "owner_user_id": "U1",
        "profiles": {
            "CPRIV": {"name": "priv", "aliases": [], "tags": []},
            "CISO": {"name": "iso", "aliases": [], "tags": [], "inherit_global": False, "isolated_context": True},
            "CISOINHERIT": {"name": "iso-inherit", "aliases": [], "tags": [], "isolated_context": True},
        },
        "global": [
            {"id": "policy-pack-selection", "text": "zh: execution-closure epistemic-probing", "sources": ["T1:CPRIV:1"]},
            {"id": "general-note", "text": "keep general note", "sources": ["T1:CPRIV:2"]},
        ],
        "tags": {},
        "channels": {
            "CPRIV": [{"id": "priv-channel-rule", "text": "keep priv channel rule", "sources": ["T1:CPRIV:3"]}],
            "CISOINHERIT": [{"id": "iso-channel-rule", "text": "keep iso channel rule", "sources": ["T1:CISOINHERIT:1"]}],
        },
    }
    cfg = {"profile_preferences_file": str(prefs_path), "team_id": "T1", "owner_user_id": "U1"}
    profiles.initialize(prefs_path, data, cfg)

    priv_session = Session(
        "slack:T1:CPRIV:1",
        Target("slack", "CPRIV"),
        str(tmp_path),
        config={**cfg, "engineering_methodology": True},
    )
    plan = build_plan_sync(priv_session, generation="worktree")
    by_id = {b.id: b for b in plan.blocks}
    assert "engineering_methodology" not in by_id
    assert by_id["policy_packs"].included
    assert "# 实质完成" in by_id["policy_packs"].text
    assert "# 事实与提问" in by_id["policy_packs"].text

    # Route-level locale override beats global default locale.
    en_session = Session(
        "slack:T1:CPRIV:2",
        Target("slack", "CPRIV"),
        str(tmp_path),
        config={**cfg, "policy_pack_locale": "en"},
    )
    en_plan = build_plan_sync(en_session, generation="worktree")
    assert "# 实质完成" not in {b.id: b for b in en_plan.blocks}["policy_packs"].text

    # Restricted sessions never inherit the private selector. Semi-public gets
    # independent release defaults; public and isolated get no packs.
    forbidden = ("policy-pack-selection", "execution-closure", "epistemic-probing", "# 实质完成", "# 事实与提问")
    for extra, chan, expected_channel_rule in (
        ({}, "CISO", None),
        ({}, "CISOINHERIT", "keep iso channel rule"),
        ({"isolated_context": True}, "CPRIV", "keep priv channel rule"),
        ({"semi_public": True}, "CPRIV", "keep priv channel rule"),
        ({"public": True}, "CPRIV", "keep priv channel rule"),
    ):
        restricted_session = Session(
            f"slack:T1:{chan}:r",
            Target("slack", chan),
            str(tmp_path),
            config={**cfg, **extra},
        )
        r_plan = build_plan_sync(restricted_session, generation="worktree")
        r_blocks = {b.id: b for b in r_plan.blocks}
        if extra.get("semi_public"):
            assert r_blocks["policy_packs"].reason == ', '.join(p.id for p in list_policy_packs() if p.default_enabled)
        else:
            assert "policy_packs" not in r_blocks
        rendered = r_plan.render_context()
        for token in forbidden:
            assert token not in rendered, f"leaked {token!r} for chan={chan} extra={extra}"
        if expected_channel_rule:
            assert expected_channel_rule in rendered


def test_coldstart_rules_are_admitted_in_both_languages():
    from pathlib import Path
    from cortex.instruction_admission import validate_manifest_path

    pack_root = Path(__file__).resolve().parents[2] / "src" / "cortex" / "instructions" / "packs"
    assert validate_manifest_path(pack_root, pack_root / "admission.json")["status"] == "valid"
    english = render_policy_packs(["general", "epistemic-probing"])
    chinese = render_policy_packs(["general", "epistemic-probing"], locale="zh")
    assert "start without assuming domain knowledge" in english and "record a clear habitual answer" in english
    assert "先不假设对方有领域基础" in chinese and "一句短问兼顾本次选择与平时做法" in chinese
