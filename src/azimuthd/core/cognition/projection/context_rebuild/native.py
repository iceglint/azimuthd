"""Harness-supplied native context observations."""
from azimuthd.core.edge.ports.harness_registry import native_context

EMPTY = dict(native_compaction_count=None, turn_compaction_delta=None,
             turn_peak_input_tokens=None, turn_last_input_tokens=None, source_kind=None)




def supports_history_projection(session):
    return native_context().supports_history_projection(session)


def native_home(session):
    return native_context().native_home(session)


def missing_codex_rollout(session):
    return native_context().missing_codex_rollout(session)


async def observe(session, native_id, since, *, previous=None, opening=None):
    return await native_context().observe(session, native_id, since, previous=previous, opening=opening)
