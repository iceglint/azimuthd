"""Policy primitives independent of either manifest format and of CLI dependencies."""
import os


def is_public_or_bridge_context(env=None):
    env = os.environ if env is None else env
    return (
        env.get("CORTEX_PUBLIC_SESSION") == "1"
        or env.get("CORTEX_SEMI_PUBLIC_SESSION") == "1"
        or bool(env.get("CORTEX_PLUGIN_WORKSPACE"))
    )


def permits_access(access, tier, levels, grant, *, minimum=None, operation_grant=False,
                   operation_denied=False, allow_tier_override=False):
    """Intersect the manifest floor, explicit grants/denies and operation floor."""
    def meets(level):
        return grant or operation_grant if level == "scoped" else (
            level in levels and levels[tier] >= levels[level]
        )

    return (
        tier in levels
        and not operation_denied
        and (meets(access) or ((access == "scoped" or allow_tier_override) and
                              (grant or operation_grant)))
        and (minimum is None or meets(minimum))
    )
