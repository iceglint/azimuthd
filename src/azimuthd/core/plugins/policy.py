"""Policy primitives independent of either manifest format and of CLI dependencies."""
import os
from azimuthd.tools.environment import env_value


def is_public_or_bridge_context(env=None):
    env = os.environ if env is None else env
    return (
        env_value("AZIMUTH_PUBLIC_SESSION", environ=env) == "1"
        or env_value("AZIMUTH_SEMI_PUBLIC_SESSION", environ=env) == "1"
        or bool(env_value("AZIMUTH_PLUGIN_WORKSPACE", environ=env))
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
