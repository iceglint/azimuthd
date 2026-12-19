"""Shared immutable authority values. No Surface, HTTP or storage dependencies."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, replace
from types import MappingProxyType

from azimuthd.core.policy.routes.route_view import configured_field_access

LEVEL_ORDER = ("none", "read", "member", "admin", "full")


def level_at_least(actual: str, required: str) -> bool:
    return (actual in LEVEL_ORDER and required in LEVEL_ORDER
            and LEVEL_ORDER.index(actual) >= LEVEL_ORDER.index(required))


def actor_key(platform: str, native_id: str) -> str:
    return f"{platform}:{native_id}"


@dataclass(frozen=True)
class Field:
    access: str = "private"
    workspace: str = ""
    tags: tuple[str, ...] = ()

    def __post_init__(self):
        if self.access not in ("private", "semi_public", "public"):
            raise ValueError("invalid_field_access")
        object.__setattr__(self, "tags", tuple(self.tags))


@dataclass(frozen=True)
class TaskAuthority:
    task_id: str
    origin_actor: str
    origin_field: str
    writer_session_id: str
    revision: int = 1
    determined_level: str = "none"
    allowed_target_fields: tuple[str, ...] | None = None
    intent_summary: str = ""
    source_message_refs: tuple[str, ...] = ()

    def __post_init__(self):
        if self.revision < 1 or self.determined_level not in LEVEL_ORDER:
            raise ValueError("invalid_task_authority")
        for name in ("allowed_target_fields", "source_message_refs"):
            value = getattr(self, name)
            if value is not None:
                if not isinstance(value, (tuple, list)) or not all(isinstance(v, str) and v for v in value):
                    raise ValueError("invalid_task_authority")
                object.__setattr__(self, name, tuple(dict.fromkeys(value)))


    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, value):
        return cls(**value)


@dataclass(frozen=True)
class FieldPolicy:
    rules: Mapping[tuple[str, str], str] = field(default_factory=dict)
    aliases: Mapping[str, str] = field(default_factory=dict)
    fields: Mapping[str, Field] = field(default_factory=dict)
    personal: bool = True
    field_aliases: Mapping[str, str] = field(default_factory=dict)
    operation_rules: tuple = ()
    physical_public_fields: frozenset[str] = frozenset()
    origin_rules: tuple = ()
    _unbound: FieldPolicy | None = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        aliases = dict(self.aliases)
        field_aliases = dict(self.field_aliases)
        rules = {}
        if self.personal:
            rules["owner", "*"] = "full"
        for (actor, domain), level in self.rules.items():
            if level not in LEVEL_ORDER or not actor or not domain or actor.startswith("service:"):
                raise ValueError("invalid_field_rule")
            rules[aliases.get(actor, actor), field_aliases.get(domain, domain)] = level
        if any(k.startswith("service:") or v.startswith("service:") for k, v in aliases.items()):
            raise ValueError("invalid_actor_alias")
        operation_rules = []
        covered = set()
        for who, domain, level, ops in self.operation_rules:
            if level not in LEVEL_ORDER or not who or not domain or who.startswith("service:"):
                raise ValueError("invalid_field_rule")
            canonical = aliases.get(who, who), field_aliases.get(domain, domain)
            operation_rules.append((*canonical, level, ops))
            covered.add(canonical)
        for key, level in rules.items():
            if key not in covered:
                operation_rules.append((*key, level, None))
        object.__setattr__(self, "rules", MappingProxyType(rules))
        object.__setattr__(self, "aliases", MappingProxyType(aliases))
        object.__setattr__(self, "fields", MappingProxyType(dict(self.fields)))
        object.__setattr__(self, "field_aliases", MappingProxyType(field_aliases))
        object.__setattr__(self, "operation_rules", tuple(operation_rules))

    def actor(self, actor: str) -> str:
        return self.aliases.get(actor, actor)

    def _inherited_operations(self, actor: str, domain: str) -> tuple[tuple[str, str, str, frozenset[str] | None], ...]:
        """Effective tag/* operation rules before inserting an exact rule for (actor, domain)."""
        actor, domain = self.actor(actor), self.field_key(domain)
        if (actor, domain) in self.rules or domain == "*" or domain.startswith("tag:"):
            return ()
        tags = {f"tag:{tag}" for tag in self.fields[domain].tags} if domain in self.fields else set()
        for domains in (tags, {"*"}):
            matched = [(level, ops) for who, target, level, ops in self.operation_rules
                       if who == actor and target in domains]
            if matched:
                return tuple((actor, domain, level, ops) for level, ops in matched)
        return ()

    def for_origin(self, origin_field: str | None) -> FieldPolicy:
        """Select by physical task origin, before resolving any destination aliases."""
        base = self._unbound or self
        selected = tuple(
            (base.actor(actor), base.field_key(domain), level, ops)
            for origin, (actor, domain, level, ops) in base.origin_rules
            if origin == origin_field
        )
        if not selected:
            return base

        def _apply(cur: FieldPolicy, tier_rules: tuple) -> FieldPolicy:
            if not tier_rules:
                return cur
            levels = dict(cur.rules)
            extra = []
            seeded_fields: set[tuple[str, str]] = set()
            for actor, domain, level, ops in tier_rules:
                key = actor, domain
                if domain.startswith("tag:") and key not in cur.rules and (actor, "*") in cur.rules:
                    tag = domain[4:]
                    for f_name, meta in cur.fields.items():
                        f_key = actor, f_name
                        if (tag in meta.tags and f_key not in cur.rules and f_key not in seeded_fields
                                and not any((actor, f"tag:{t}") in cur.rules for t in meta.tags)):
                            seeded_fields.add(f_key)
                            levels[f_key] = cur.resolve_level(actor, f_name)
                            extra.extend(cur._inherited_operations(actor, f_name))
                if domain.startswith("tag:"):
                    tag = domain[4:]
                    for f_actor, f_name in seeded_fields:
                        if f_actor == actor and tag in cur.fields[f_name].tags:
                            levels[f_actor, f_name] = max(levels[f_actor, f_name], level, key=LEVEL_ORDER.index)
                            extra.append((f_actor, f_name, level, ops))
                if not domain.startswith("tag:") and domain != "*" and key not in cur.rules and key not in seeded_fields:
                    seeded_fields.add(key)
                    extra.extend(cur._inherited_operations(actor, domain))
                if domain == "*" or domain.startswith("tag:"):
                    prior = levels.get(key, "none")
                else:
                    prior = levels[key] if key in levels else cur.resolve_level(actor, domain)
                levels[key] = max(prior, level, key=LEVEL_ORDER.index)
                extra.append((actor, domain, level, ops))
            return replace(cur, rules=levels, operation_rules=cur.operation_rules + tuple(extra))

        cur = _apply(base, tuple(r for r in selected if r[1] == "*"))
        cur = _apply(cur, tuple(r for r in selected if r[1].startswith("tag:")))
        cur = _apply(cur, tuple(r for r in selected if r[1] != "*" and not r[1].startswith("tag:")))
        return replace(cur, _unbound=base)

    def resolve_level(self, actor: str, field: str) -> str:
        actor = self.actor(actor)
        field = self.field_key(field)
        if (actor, field) in self.rules:
            return self.rules[actor, field]
        tags = self.fields.get(field, Field()).tags
        levels = [self.rules[actor, f"tag:{tag}"] for tag in tags
                  if (actor, f"tag:{tag}") in self.rules]
        return max(levels, key=LEVEL_ORDER.index) if levels else self.rules.get((actor, "*"), "none")

    def allows(self, actor: str, field: str, required: str) -> bool:
        return level_at_least(self.resolve_level(actor, field), required)

    def unrestricted(self, actor: str, field: str, required: str) -> bool:
        """Only a rule without an operation list grants the general role."""
        return self.operation_allowed(actor, field, None, required_level=required)

    def operation_allowed(self, actor, target_field, operation, *, required_level="read"):
        """An operation and its required level must be granted by the same effective rule."""
        actor, target = self.actor(actor), self.field_key(target_field)
        if not self.allows(actor, target, required_level):
            return False
        tags = {f"tag:{tag}" for tag in self.fields[target].tags} if target in self.fields else set()
        for domains in ({target}, tags, {"*"}):
            matched = [(level, ops) for who, domain, level, ops in self.operation_rules
                       if who == actor and domain in domains]
            if matched:
                return any(level_at_least(level, required_level) and (ops is None or operation in ops)
                           for level, ops in matched)
        return True

    def field_access(self, field: str) -> str:
        value = self.fields.get(self.field_key(field))
        return value.access if value else "public"

    def field_key(self, field: str) -> str:
        return self.field_aliases.get(field, field)

    def visible_fields(self, actor: str, min_level: str = "read") -> frozenset[str]:
        return frozenset(name for name in self.fields if self.allows(actor, name, min_level))

    @classmethod
    def from_runtime_config(cls, routes_cfg, policy_cfg=None):
        """Compile host-declared policy; no transcript or arbitrary role-name elevation.

        Route owners are local to their field. Only the installation owner
        (or explicit aliases) maps to the personal wildcard.
        """
        cfg = policy_cfg or {}
        personal = cfg.get("personal", True)
        fields, rules, aliases = {}, {}, {}
        field_aliases = dict(cfg.get("field_aliases", {}))
        role_levels = {"owner": "full", "admin": "admin", "member": "member",
                       "collaborator": "member", "read": "read", **cfg.get("role_levels", {})}
        defaults = routes_cfg.get("defaults") or {}
        for platform, section in routes_cfg.get("platforms", {}).items():
            if personal:
                for native in (*section.get("owner_user_ids", ()), section.get("owner_user_id")):
                    if native:
                        aliases[actor_key(platform, native)] = "owner"
            for key, entry in {**section.get("groups", {}), **section.get("channels", {}), **section.get("routes", {})}.items():
                if not entry.get("enabled", True):
                    continue
                entry = {**routes_cfg.get("common_defaults", {}), **defaults,
                         **defaults.get(platform, {}), **routes_cfg.get("platform_defaults", {}).get(platform, {}),
                         **entry}
                name = actor_key(platform, key)
                if entry.get("field"):
                    field_aliases[name] = entry["field"]
                access = configured_field_access(entry)
                fields[name] = Field(access, entry.get("workspace", ""), tuple(entry.get("tags") or ()))
                for actor in entry.get("authorized_senders") or ():
                    rules[actor_key(platform, actor), name] = "member"
                # A local owner declaration is not an alias for other domains.
                for actor in (*entry.get("owner_user_ids", ()), entry.get("owner_user_id"), entry.get(f"{platform}_owner_user_id")):
                    if actor is not None:
                        rules[actor_key(platform, actor), name] = "full"
                for actor, roles in (entry.get("actor_roles") or {}).items():
                    ident = actor_key(platform, actor)
                    roles = {r.removeprefix("role:") for r in roles}
                    levels = [role_levels[r] for r in roles
                              if r in role_levels and r != "owner"]
                    if levels:
                        rules[ident, name] = max([rules.get((ident, name), "none"), *levels],
                                                 key=LEVEL_ORDER.index)

        physical_public_fields = frozenset(name for name, meta in fields.items() if meta.access == "public")
        for name, spec in cfg.get("fields", {}).items():
            original = fields.get(name, Field())
            fields[name] = Field(spec.get("access", original.access), spec.get("workspace", original.workspace),
                                 tuple(spec.get("tags", original.tags)))
        # A declared canonical field wins over the runtime metadata of its
        # transport aliases (e.g. a private worker transport for a shared room).
        fields = {field_aliases.get(name, name): meta for name, meta in fields.items()} | {
            name: fields[name] for name in cfg.get("fields", {})}
        aliases.update(cfg.get("aliases", {}))
        operations, unrestricted, origins = [], {}, []
        for rule in cfg.get("rules", ()):
            actor = rule["user"]
            domain = field_aliases.get(rule["field"], rule["field"])
            canonical = aliases.get(actor, actor)
            level = rule["level"]
            if not canonical or canonical.startswith("service:") or not domain or level not in LEVEL_ORDER:
                raise ValueError("invalid_field_rule")
            names = rule.get("operations")
            if "origin_field" in rule:
                origin = rule["origin_field"]
                parts = origin.split(":") if isinstance(origin, str) else []
                if (names is None or len(parts) != 2 or not all(parts) or parts[0] in ("field", "tag")
                        or "*" in origin or not origin.isprintable() or any(p.strip() != p for p in parts)):
                    raise ValueError("invalid_operation_origin")
            if names is None:
                # A replacement role supersedes the previous general role.
                unrestricted[canonical, domain] = level
                continue
            if not isinstance(names, (list, tuple)) or not all(isinstance(n, str) and n for n in names):
                raise ValueError("invalid_field_operations")
            entry = canonical, domain, level, frozenset(names)
            if "origin_field" in rule:
                origins.append((rule["origin_field"], entry))
            else:
                operations.append(entry)
        operations.extend((who, domain, level, None) for (who, domain), level in unrestricted.items())
        # Exact policy entries replace compatibility roles. The maximum is
        # only the level ceiling; each operation still needs its own rule.
        explicit = {}
        for who, domain, level, _ in operations:
            key = who, domain
            explicit[key] = max(explicit.get(key, "none"), level, key=LEVEL_ORDER.index)
        v2 = cls(explicit, aliases, fields, personal, field_aliases, tuple(operations),
                 physical_public_fields, tuple(origins))
        compat = {}
        for (who, domain), level in rules.items():
            key = aliases.get(who, who), field_aliases.get(domain, domain)
            if not key[0] or key[0].startswith("service:") or not key[1] or level not in LEVEL_ORDER:
                raise ValueError("invalid_field_rule")
            compat[key] = max(compat.get(key, "none"), level, key=LEVEL_ORDER.index)
        # Compatibility rules never narrow an explicit unrestricted wildcard or
        # tag grant, and retained compatibility roles participate in operation_rules.
        merged = dict(explicit)
        for (who, domain), compat_level in compat.items():
            if (who, domain) in explicit or v2.unrestricted(who, domain, compat_level):
                continue
            operations.append((who, domain, compat_level, None))
            for entry in v2._inherited_operations(who, domain):
                if entry[3] is not None and not level_at_least(compat_level, entry[2]):
                    operations.append(entry)
            merged[who, domain] = max(v2.resolve_level(who, domain), compat_level, key=LEVEL_ORDER.index)
        return cls(merged, aliases, fields, personal, field_aliases, tuple(operations),
                   physical_public_fields, tuple(origins))


class FieldAuthorityDenied(PermissionError):
    def __init__(self, target_field: str, required_level: str):
        self.detail = {"code": "field_authority_denied", "target_field": target_field,
                       "required_level": required_level}
        super().__init__(self.detail["code"])
