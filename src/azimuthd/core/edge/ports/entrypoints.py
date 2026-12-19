"""0.8 entry-point namespace compatibility."""

def declared(group, entry_points):
    return {**entry_points.get('cortex.' + group, {}), **entry_points.get('azimuthd.' + group, {})}


def installed(group, discover):
    """Prefer the canonical spelling for a distribution that declares both.

    Keep different distributions visible to the caller's conflict policy.
    """
    canonical = list(discover(group='azimuthd.' + group))
    def identity(ep):
        return (getattr(ep.dist, 'name', None), ep.name)
    migrated = {identity(ep) for ep in canonical}
    return [ep for ep in discover(group='cortex.' + group) if identity(ep) not in migrated] + canonical
