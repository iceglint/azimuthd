"""Room defaults and presentation within the host's audience ceiling."""

from types import MappingProxyType
from typing import get_args

from azimuthd.core.authority.grant import Disclosure, activity_ceiling

_RANK = get_args(Disclosure)
_DEFAULTS = MappingProxyType({
    'private': 'raw_live',
    'semi_public': 'summarized',
    'public': 'off',
})


def resolve_disclosure(audience: str, requested: str | None = None, *,
                       private_default: Disclosure | None = None) -> Disclosure:
    """Resolve a room setting, never an actor privilege or caller-provided ceiling."""
    ceiling = activity_ceiling(audience)
    default = (private_default or _DEFAULTS['private']) if audience == 'private' else _DEFAULTS.get(audience, 'off')
    # An explicit invalid setting does not accidentally opt in to raw output.
    mode = default if requested is None else requested if requested in _RANK else 'off'
    return _RANK[min(_RANK.index(mode), _RANK.index(ceiling))]
