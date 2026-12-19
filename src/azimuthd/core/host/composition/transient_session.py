"""Run a transient route preview in an isolated in-memory ledger."""
from azimuthd.core.host.composition.ledger import Store


def build_transient_session(builder, *args, **kwargs):
    from contextlib import closing

    with closing(Store(':memory:')) as temporary:
        return builder(temporary, *args, **kwargs)
