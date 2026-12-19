"""A silent host runner; candidate production and compression rules are external."""
from azimuthd.core.cognition.state.memory_domain import split_plan


class LocalDreamingRunner:
    def __init__(self, domain, *, writable):
        self.domain = domain
        self.writable = frozenset(writable) & domain.scopes

    def apply(self, plans, *, event_key, expected_revision, source='dreaming', actor=None):
        if not event_key:
            raise ValueError('stable source event key required')
        # The caller flattens target, subsumption and retirement into one
        # indivisible plan. No operation can omit scope or bypass this writer.
        accepted, review = split_plan(plans, readable=self.domain.scopes, writable=self.writable)
        revision = self.domain._commit(accepted, expected_revision=expected_revision,
                                       reason='local run', event_key=event_key, review=review,
                                       source=source, actor=actor)
        self.domain.export_audit()
        return revision
