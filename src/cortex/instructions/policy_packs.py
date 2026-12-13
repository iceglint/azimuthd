"""Opt-in, distribution-owned guidance (never an authority grant)."""

from dataclasses import dataclass
from ..context import admitted_text


@dataclass(frozen=True)
class PolicyPack:
    id: str
    title: str
    summary: str
    default_enabled: bool
    carrier: str
    content: str
    audiences: tuple[str, ...] = ('private', 'semi_public')


_SUMMARIES = {
    "execution-closure": "Verify the substantive outcome at the delivery surface.",
    "epistemic-probing": "Resolve facts and ask discriminating questions.",
    "constraint-hierarchy": "Separate invariants from adjustable implementation choices.",
    "delivery-readability": "Deliver readable results in the correct thread.",
}


_LEGACY_DEFAULTS = tuple(_SUMMARIES)
_SUMMARIES.update({
    "general": "Evidence, judgment and usable delivery for any kind of work.",
    "developer": "Software and experimental work practices, explicitly enabled.",
})
# Short, distribution-owned guidance with no host/tool or private route context.
_PUBLIC_PACKS = frozenset({'general'})


def list_policy_packs():
    packs = []
    for key, summary in _SUMMARIES.items():
        content = admitted_text("cortex.instructions.packs", key + ".md")
        packs.append(
            PolicyPack(
                key,
                key.replace("-", " ").title(),
                summary,
                key in _LEGACY_DEFAULTS,
                "controller_stable",
                content,
                ('private', 'semi_public', 'public', 'isolated') if key in _PUBLIC_PACKS
                else ('private', 'semi_public'),
            )
        )
    return packs


def _ids(values):
    if not isinstance(values, list) or not all(
        isinstance(v, str) and (v in _SUMMARIES or v == "engineering-playbook")
        for v in values
    ):
        raise ValueError("expected a list of known policy pack IDs")
    return list(dict.fromkeys(values))


def resolve_policy_packs(config):
    """Return ordered IDs. The default set is opt-in; explicit selections win."""
    defaults = list(_LEGACY_DEFAULTS)
    if "policy_packs" not in config:
        return (
            ["engineering-playbook"]
            if config.get("engineering_methodology") in (True, "enabled", "prerelease")
            else []
        )
    value = config["policy_packs"]
    if value == "default":
        return defaults
    if value == "all":
        return defaults
    if value == "none":
        return []
    if isinstance(value, dict):
        if value.keys() - {"enable", "disable"}:
            raise ValueError("unknown policy pack option")
        allow = defaults + _ids(value.get("enable", []))
        deny = _ids(value.get("disable", []))
        return [v for v in dict.fromkeys(allow) if v not in deny]
    return _ids(value)


def prompt_selection(config, isolated_profile, inherited_ids, inherited_locale, *, audience=None):
    """Final audience gate, before parsing any route-supplied selection."""
    if isolated_profile or config.get("public") or audience in ('public', 'isolated'):
        if "policy_packs" not in config:
            return [], "en"
        try:
            selected = [key for key in resolve_policy_packs(config) if key in _PUBLIC_PACKS]
        except ValueError:
            # Malformed configuration cannot opt a public/isolated turn into
            # any guidance. Read-only config diagnostics still validate it.
            return [], "en"
        return selected, str(config.get("policy_pack_locale") or "en") if selected else "en"
    locale = config.get("policy_pack_locale")
    if "policy_packs" in config:
        return resolve_policy_packs(config), str(locale or "en")
    if config.get("semi_public"):
        return resolve_policy_packs({"policy_packs": "default"}), str(locale or "en")
    return inherited_ids, str(locale or inherited_locale)


_ANCHORS = {
    "execution-closure": (
        "close the loop; fill same-task follow-up gaps; bounded task-bound reminders only",
        "验终端；补齐同任务追问缺口；只用任务绑定的有界提醒",
    ),
    "delivery-readability": ("readable summary first, raw artifacts on demand", "先给易读摘要，原始工件按需"),
    "epistemic-probing": ("verify the path and resolve consequential forks", "核实路径，澄清关键分歧"),
    "constraint-hierarchy": ("separate invariants from adjustable choices", "区分硬约束与可调选择"),
    "engineering-playbook": ("follow generic engineering standards", "沿用通用工程规范"),
    "general": ("check evidence, respect scope, verify the usable result", "核实事实、守住范围、验证可用结果"),
    "developer": ("check software and experimental work against real behavior", "用真实行为验证研发工作"),
}


def continuation_anchor(pack_ids, locale):
    return "[" + "; ".join(f"{key}: {_ANCHORS[key][locale == 'zh']}" for key in pack_ids) + "]"


def inherited_selection(layers):
    """A global reference is resolved only after profile inheritance and audience selection."""
    for layer in layers:
        if layer.get("scope") != "global":
            continue
        for block in layer.get("blocks") or ():
            if block.get("id") == "policy-pack-selection":
                locale, sep, names = str(block.get("text") or "").partition(":")
                locale = locale.strip()
                if not sep or locale not in ("en", "zh") or not names.split():
                    raise ValueError("expected locale: pack IDs")
                return locale, _ids(names.split())
    return "en", []


def _render_one(key, locale, generation=None):
    if key == "engineering-playbook":
        return admitted_text("cortex.instructions", "engineering-playbook.md", generation=generation)
    filename = f"{key}.zh.md" if locale == "zh" else f"{key}.md"
    return admitted_text("cortex.instructions.packs", filename, generation=generation)


def render_policy_packs(pack_ids, locale="en", *, generation=None):
    if locale not in ("en", "zh"):
        raise ValueError("unsupported policy pack locale")
    return "\n\n".join(_render_one(key, locale, generation=generation) for key in _ids(pack_ids))


def register(sub):
    parser = sub.add_parser("packs")
    actions = parser.add_subparsers(dest="action", required=True)
    for name in ("list", "render"):
        action = actions.add_parser(name)
        if name == "render":
            action.add_argument("pack_ids", nargs="+")
            action.add_argument("--locale", choices=("en", "zh"), default="en")
        action.add_argument("--json", action="store_true")
        action.set_defaults(handler=_command)


def _command(args):
    if args.action == "render":
        return render_policy_packs(args.pack_ids, locale=getattr(args, "locale", "en"))
    from dataclasses import asdict

    return [
        {k: v for k, v in asdict(p).items() if k != "content"}
        for p in list_policy_packs()
    ]
