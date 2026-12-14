"""Reserved native quote operations and Surface-owned outbox namespaces."""
from azimuthd.core.platform_registry import adapters, behavior

FORWARD_OPERATIONS = frozenset({'forward.search', 'forward.quote'})
FORWARD_DENIED = 'forward_not_authorized'


def native_quote_prefix(value):
    for adapter in adapters(discover=True):
        prefix = behavior(adapter.name, 'native_quote_prefix')
        if prefix and value.startswith(prefix):
            return prefix
    return None
