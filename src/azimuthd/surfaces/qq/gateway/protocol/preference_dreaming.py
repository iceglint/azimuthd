"""Optional, host-side Dreaming consolidation for profiles-v1 member trials.

The caller chooses equivalent fragments and contradictions from that member's
evidence. This module does not infer equivalence from a key or run a schedule.
It is not part of the task-bound operations surface.
"""
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path

from azimuthd.surfaces.qq.gateway.protocol.personal_preferences import evidence
from azimuthd.surfaces.qq.gateway.protocol.profile_store import Profile, ProfileConflict, ProfileError, enabled, locked, read_profile, save

AXES = ('delivery_format', 'explanation_depth', 'blocker_presentation')


def consolidate(
    workspace: Path,
    sender: str,
    *,
    expected_revision: int,
    equivalent: Mapping[str, Sequence[str]],
    contradicted: Iterable[str] = (),
    stale_before: float | None = None,
) -> Profile:
    """Apply an evidence-reviewed plan for one member under the profile lock.

    An equivalence group must describe the same preference *and situation*, not
    just the same axis. The planner can omit any axis. An expiry policy supplies
    its own cutoff rather than changing the lifetime of foreground preferences.
    """
    if not enabled(workspace):
        raise ProfileError('Member preference consolidation requires profiles-v1.')
    if set(equivalent) - set(AXES):
        raise ProfileError('Unknown consolidation axis.')
    used: set[str] = set()
    for axis, keys in equivalent.items():
        members = set(keys) | {axis}
        if used & members:
            raise ProfileError('A preference may belong to only one consolidation group.')
        used.update(members)

    contradicted = set(contradicted)
    with locked(workspace):
        current = read_profile(workspace, sender)
        if current.revision != expected_revision:
            raise ProfileConflict(f'Expected revision {expected_revision}, current {current.revision}; re-read and review.')
        prefs = dict(current.preferences)

        def trial(key: str) -> bool:
            row = prefs.get(key, {})
            return row.get('source_kind') == 'probed_in_task' and row.get('confidence') == 'provisional'

        for key in list(prefs):
            stamp = prefs[key].get('updated_at')
            if trial(key) and (key in contradicted or (
                stale_before is not None and isinstance(stamp, (int, float)) and stamp < stale_before
            )):
                del prefs[key]

        for axis, keys in equivalent.items():
            keyset = set(keys)
            if axis in current.removed_preferences:
                continue  # A prior user removal is not undone by background learning.
            if axis in prefs and (axis not in keyset or not trial(axis)):
                continue  # Do not overwrite a preference not under review, or any confirmed row.
            fragments = [key for key in sorted(keyset) if trial(key)]
            if not fragments:
                continue
            fragments.sort(key=lambda key: prefs[key].get('updated_at', 0))
            latest = prefs[fragments[-1]]
            sources = {}
            for key in fragments:
                sources.update(evidence(prefs[key]))
            main_id = str(latest['source']['message_id'])
            sources.pop(main_id, None)
            for key in fragments:
                del prefs[key]
            prefs[axis] = {**latest, 'confidence': 'confirmed' if sources else 'provisional'}
            if sources:
                prefs[axis]['prior_evidence'] = sources

        if prefs == current.preferences:
            return current
        updated = replace(current, preferences=prefs, revision=current.revision + 1)
        save(workspace, updated)
        return updated
