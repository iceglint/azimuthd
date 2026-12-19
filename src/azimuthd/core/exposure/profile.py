"""Host-compiled exposure; never read overrides from a writable workspace."""

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Literal

Mode = Literal["direct", "filtered_proxy", "netns_socket_proxy"]
PUBLIC = frozenset({"self_chat", "assets"})
SHARED = PUBLIC | {"self_schedule", "c2c_send", "context_ctl", "wakeups"}
ALL = SHARED | {"memory", "cross_field_manage", "host_ops", "service_admin"}
PRESETS = {
    "private_full": (ALL, "direct"),
    "semi_public_default": (SHARED, "filtered_proxy"),
    "public_strict": (PUBLIC, "netns_socket_proxy"),
}
ACCESS = {
    "private": "private_full",
    "semi_public": "semi_public_default",
    "public": "public_strict",
}


def _strings(values):
    if not isinstance(values, (list, tuple, set, frozenset)) or not all(
        isinstance(v, str) and v and v.isprintable() and v == v.strip() for v in values
    ):
        raise ValueError("expected a collection of identifiers")
    return frozenset(values)


@dataclass(frozen=True)
class ExposureProfile:
    name: str
    api_surfaces: frozenset[str]
    service_mounts: frozenset[str]
    plugins: frozenset[str]
    fs_ro_roots: tuple[str, ...]
    egress_mode: Mode
    allowed_c2c_fields: frozenset[str] | None = None

    allowed_management_fields: frozenset[str] | None = None
    asset_scopes: frozenset[str] = frozenset()
    service_routes: tuple[tuple[str, str], ...] = ()

    def __post_init__(self):
        for key in ("api_surfaces", "service_mounts", "plugins", "asset_scopes", "allowed_c2c_fields", "allowed_management_fields"):
            values = getattr(self, key)
            if key.startswith("allowed_") and values is None:
                continue
            object.__setattr__(self, key, _strings(values))
        if not self.api_surfaces <= ALL or self.egress_mode not in {
            mode for _, mode in PRESETS.values()
        }:
            raise ValueError("unknown surface or egress mode")
        for plugin in self.plugins | self.service_mounts:
            if not re.fullmatch(r"[\w.-]+(?::[\w.-]+)?", plugin, re.ASCII):
                raise ValueError("invalid plugin")
        for value in (self.asset_scopes - {'*'}) | {self.name}:
            if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*", value):
                raise ValueError("invalid name")
        roots = tuple(sorted(_strings(self.fs_ro_roots)))
        for root in roots:
            p = Path(root)
            if p.anchor != "/" or not p.name or str(p.resolve()) != root:
                raise ValueError("expected canonical named absolute read-only root")
        object.__setattr__(self, "fs_ro_roots", roots)
        if self.allowed_c2c_fields == frozenset():
            object.__setattr__(self, "api_surfaces", self.api_surfaces - {"c2c_send"})
        if "c2c_send" not in self.api_surfaces:
            object.__setattr__(self, "allowed_c2c_fields", frozenset())

    def visible_targets(self, visible_fields=None):
        allowed = self.allowed_c2c_fields
        if visible_fields is None:
            return allowed
        visible = _strings(visible_fields)
        return visible if allowed is None else visible & allowed


def compile_profile(
    access,
    config=None,
    *,
    plugins=(),
    service_mounts=(),
    ro_roots=(),
    extra_surfaces=(),
    public_plugins=(),
    public_mounts=(),
    target_fields=None,
):
    """access and ceilings are trusted host inputs. Config replaces a collection
    or uses {add: [...], remove: [...]}. Restricted defaults expose only public items.
    """
    if access not in ACCESS:
        raise ValueError("invalid workspace access")
    if config is not None and not isinstance(config, dict):
        raise ValueError("exposure requires an object")
    cfg = dict(config or {})
    scopes = _strings(cfg.pop("asset_scopes", ()))
    if '*' in scopes:
        raise ValueError("route asset namespaces must be explicit")
    preset = cfg.pop("preset", ACCESS[access])
    if preset not in PRESETS or list(PRESETS).index(preset) < list(PRESETS).index(
        ACCESS[access]
    ):
        raise ValueError("cannot relax workspace preset")
    groups, mode = PRESETS[preset]
    name = cfg.pop("name", preset)
    selected = cfg.pop("egress_mode", mode)
    if (
        selected != mode
        and selected != "netns_socket_proxy"
        and not (mode == "direct" and selected == "filtered_proxy")
    ):
        raise ValueError("cannot relax egress")

    def choose(key, default, ceiling):
        raw = cfg.pop(key, default)
        if isinstance(raw, dict):
            if raw.keys() - {"add", "remove"}:
                raise ValueError(key)
            add, remove = (_strings(raw.get(k, ())) for k in ("add", "remove"))
            if not (add | remove) <= ceiling or add & remove:
                raise ValueError(key)
            raw = (_strings(default) | add) - remove
        result = _strings(raw)
        if not result <= ceiling:
            raise ValueError(key)
        return result

    private = preset == "private_full"
    strict = preset == "public_strict"
    ceiling = groups | _strings(extra_surfaces)
    if not private:
        ceiling -= {"service_admin", "host_ops"}
    if strict:
        ceiling = PUBLIC
    routes = choose("api_surfaces", groups, ceiling)

    def resources(key, available, public):
        available, public = _strings(available), _strings(public)
        return choose(
            key,
            available if private else public & available,
            available & public if strict else available,
        )

    tools = resources("plugins", plugins, public_plugins)
    services = resources("service_mounts", service_mounts, public_mounts)
    roots = choose("fs_ro_roots", (), _strings(ro_roots))
    cfg_targets = cfg.get("allowed_c2c_fields")
    targets = cfg.pop("allowed_c2c_fields", target_fields)
    if targets is not None:
        targets = _strings(targets)
    if target_fields is not None and (
        targets is None or not targets <= _strings(target_fields)
    ):
        raise ValueError("targets exceed host ceiling")
    management = cfg.pop("allowed_management_fields", None)
    if management is not None:
        management = _strings(management)
    if cfg or (strict and (cfg_targets or management)):
        raise ValueError("invalid exposure configuration")
    return ExposureProfile(
        name, routes, services, tools, tuple(roots), selected, targets, management, scopes,
        tuple((name, name) for name in sorted(services) if ':' not in name),
    )


def profile_from_grant(grant):
    """No policy evaluation in the transport projection."""
    return ExposureProfile(
        "turn", grant.api_surfaces, grant.services, grant.plugins, grant.fs.ro_roots,
        grant.network.egress_mode, grant.target_fields, grant.management_fields, grant.asset_scopes,
        grant.service_routes,
    )


def validate_exposure(access, route):
    """Validate the declaration before reload; actual availability is bound at admission."""
    config = route.get('exposure', {})
    if not isinstance(config, dict):
        raise ValueError('exposure requires an object')

    def declarations(key):
        value = config.get(key, ())
        if isinstance(value, dict):
            return _strings(value.get('add', ())) | _strings(value.get('remove', ()))
        return _strings(value)

    tools, services = declarations('plugins'), declarations('service_mounts')
    return compile_profile(access, config, plugins=tools, public_plugins=tools,
                           service_mounts=services, public_mounts=services,
                           extra_surfaces={'cross_field_manage'} if 'allowed_management_fields' in config else (),
                           ro_roots=route.get('exposure_ro_roots', ()))


def published(profile, path):
    """Match transport prefixes; a data-only capability has no matching URL."""
    from azimuthd.core.capabilities.plugins.plugin_support import service_path
    try:
        request = service_path(path)
    except ValueError:
        return False
    candidates = [(len(prefix), key) for key, prefix in profile.service_routes
                  if request == '/' + prefix or request.startswith('/' + prefix + '/')]
    return bool(candidates) and max(candidates)[1] in profile.service_mounts
